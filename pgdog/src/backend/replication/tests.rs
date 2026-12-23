#![allow(clippy::large_futures)]

use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use pgdog_config::{ConfigAndUsers, Database, ShardedTableConfig, User};
use tokio_util::sync::CancellationToken;

use super::logical::Error;
use super::logical::controller::{Raw, ReshardingController};
use super::logical::publisher::Table;
use super::logical::publisher::replication_progress::ReplicationProgress;
use super::logical::resharding_state::ReshardingState;
use super::logical::run::copy::CopyMarkers;
use super::logical::run::replication::prepare_replication;
use super::logical::run::{ReplicateOptions, ReshardOptions, ReshardingCommand, RunMode};
use crate::{
    api::{
        ReshardingError,
        copy_data::{CopyDataTask, TableDataSyncTask},
        replication::{ReplicationClusterStop, ReplicationClusterTask, ReplicationTask},
        resharding::ReshardTask,
        run_task,
        schema_sync::{SchemaSyncPhase, SchemaSyncTask},
        task::{TaskError, TaskId, TaskWaiter},
        tasks_storage,
    },
    backend::{
        Cluster, ConnectReason, Error as BackendError, Server, ServerOptions, databases,
        pool::{Address, Guard, LbRequest},
        schema::sync::SchemaSyncError,
        server::test::test_server,
    },
    config::{config, set},
    util::{sql::quote_literal, sync::WorkerPool},
};
use pgdog_stats::{
    ReplicationStatus, ReshardStatus, ReshardingId, TaskDefinitionKind, TaskProgress, TaskStatus,
};

mod copy_data;
mod replication;
mod schema_sync;
mod validation;

async fn setup_replication_test(
    admin: &mut Server,
    schema: &str,
    destination: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut test_config = ConfigAndUsers::new_test();
    test_config.config.replication.pg_dump_path = config().config.replication.pg_dump_path.clone();
    for database in [schema, destination] {
        reset_test_database(admin, database).await?;
        test_config.config.databases.push(Database {
            name: database.into(),
            host: "127.0.0.1".into(),
            port: 5432,
            ..Default::default()
        });
        let mut user = User::new("pgdog", "pgdog", database);
        user.schema_admin = true;
        test_config.users.users.push(user);
        for table in ["parents", "children"] {
            test_config.config.sharded_tables.push(ShardedTableConfig {
                database: database.into(),
                name: Some(table.into()),
                schema: Some(schema.into()),
                column: "tenant_id".into(),
                ..Default::default()
            });
        }
    }
    set(test_config)?;
    databases::init();
    Ok(())
}

fn start_replication(state: &ReshardingState) -> (TaskWaiter<(), Error>, ReplicationClusterStop) {
    let progress = ReplicationProgress::new(state.clusters().source.shards().len());
    let (cluster, stop) = ReplicationClusterTask::new(state.clone(), progress);

    (run_task(cluster), stop)
}

async fn drain_replication(task: TaskWaiter<(), Error>) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(60), task).await??;
    Ok(())
}

async fn wait_for_slot(
    server: &mut Server,
    slot_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let target: String = server
        .fetch_one("SELECT pg_current_wal_lsn()::text")
        .await?
        .ok_or_else(|| Error::MissingData)?;
    let query = format!(
        "SELECT 1::bigint FROM pg_replication_slots \
         WHERE slot_name = '{slot_name}' \
         AND confirmed_flush_lsn >= '{target}'::pg_lsn"
    );

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let row: Option<i64> = server.fetch_one(&query).await?;
            if row == Some(1) {
                return Ok::<_, Box<dyn std::error::Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

async fn replicate_until_caught_up(
    run: ReshardingController,
    slot_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut server = run
        .state()
        .clusters()
        .source
        .primary(0, &LbRequest::default())
        .await?;
    let (task, stop) = start_replication(run.state());

    let caught_up = wait_for_slot(&mut server, &format!("{slot_name}_0")).await;

    stop.stop(None);
    let drained = drain_replication(task).await;
    let cleaned = run.close().await;
    drained?;
    caught_up?;
    cleaned?;
    Ok(())
}

fn reshard_controller(
    schema: &str,
    destination: &str,
    mode: RunMode,
) -> Result<ReshardingController<Raw>, Error> {
    ReshardingController::builder()
        .source(schema)
        .destination(destination)
        .publication(schema)
        .maybe_replication_slot(Some(schema.into()))
        .mode(mode)
        .build()
}

async fn open_copy_run(
    schema: &str,
    destination: &str,
    mode: RunMode,
) -> Result<ReshardingController, Error> {
    let command = ReshardingCommand::Reshard(ReshardOptions {
        skip_schema_sync: true,
        ..Default::default()
    });
    let run = reshard_controller(schema, destination, mode)?
        .lock(command)
        .await?;
    run.claim(pgdog_stats::TaskId::new(1)).await?;
    Ok(run)
}

async fn copy_table(
    source: &Cluster,
    dest: &Cluster,
    table: &Table,
    address: &Address,
) -> Result<Table, Box<dyn std::error::Error>> {
    let run = ReshardingId::generate();
    CopyMarkers::new(dest, run).await?;
    let pool = Arc::new(WorkerPool::new(
        vec![address.clone()],
        NonZeroUsize::new(1).unwrap(),
    )?);
    let table = run_task(
        TableDataSyncTask::builder()
            .pool(pool)
            .table(table.clone())
            .source(source.clone())
            .dest(dest.clone())
            .format(config().config.general.resharding_copy_format)
            .source_shard(0)
            .run(run)
            .build(),
    )
    .await?;
    Ok(table)
}

fn subtree_progress(root: TaskId) -> Vec<(String, TaskProgress)> {
    let mut states = vec![];
    tasks_storage().for_each(|task| {
        if task.root_id == root {
            let state = task.state();
            states.push((task.id, state.definition.name.to_string(), state.progress));
        }
    });
    states.sort_by_key(|(id, _, _)| *id);
    states
        .into_iter()
        .map(|(_, name, progress)| (name, progress))
        .collect()
}

fn subtree_definitions(root: TaskId) -> Vec<TaskDefinitionKind> {
    let mut definitions = vec![];
    tasks_storage().for_each(|task| {
        if task.root_id == root && task.id != root {
            definitions.push((task.id, task.state().definition.kind.clone()));
        }
    });
    definitions.sort_by_key(|(id, _)| *id);
    definitions.into_iter().map(|(_, kind)| kind).collect()
}

fn progress_of(states: &[(String, TaskProgress)], name: &str) -> Vec<TaskProgress> {
    states
        .iter()
        .filter(|(task, _)| task == name)
        .map(|(_, progress)| progress.clone())
        .collect()
}

async fn create_tables(
    schema: &str,
    destination: &str,
    main_rows: u64,
) -> Result<(Guard, Guard), Box<dyn std::error::Error>> {
    let source = databases::databases().schema_owner(schema)?;
    let dest = databases::databases().schema_owner(destination)?;
    let mut source_server = source.primary(0, &LbRequest::default()).await?;
    source_server
        .execute(format!(
            "CREATE SCHEMA {schema}; \
             CREATE TABLE {schema}.main (id BIGINT PRIMARY KEY, payload TEXT); \
             INSERT INTO {schema}.main \
             SELECT g, (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 32)) \
             FROM generate_series(1, {main_rows}) g; \
             CREATE TABLE {schema}.small (id BIGINT PRIMARY KEY); \
             INSERT INTO {schema}.small SELECT g FROM generate_series(1, 10) g; \
             CREATE PUBLICATION {schema} FOR TABLE {schema}.main, {schema}.small"
        ))
        .await?;
    let mut dest_server = dest.primary(0, &LbRequest::default()).await?;
    dest_server
        .execute(format!(
            "CREATE SCHEMA {schema}; \
             CREATE TABLE {schema}.main (id BIGINT PRIMARY KEY, payload TEXT); \
             CREATE TABLE {schema}.small (id BIGINT PRIMARY KEY)"
        ))
        .await?;
    Ok((source_server, dest_server))
}

async fn reset_test_database(
    admin: &mut Server,
    database: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    match admin
        .execute(format!("CREATE DATABASE {database} TEMPLATE template0"))
        .await
    {
        Ok(_) => return Ok(()),
        Err(BackendError::ExecutionError(error)) if error.code == "42P04" => {}
        Err(error) => return Err(error.into()),
    }

    admin
        .fetch_all::<String>(format!(
            "SELECT pg_terminate_backend(pid)::text FROM pg_stat_activity \
             WHERE datname = '{database}' AND pid <> pg_backend_pid()"
        ))
        .await?;
    rollback_test_prepared_transactions(admin, database).await?;
    drop_test_slots(admin, database).await?;

    let mut server = Server::connect(
        &Address {
            database_name: database.into(),
            ..Address::new_test()
        },
        ServerOptions::default(),
        ConnectReason::Resharding,
        Default::default(),
    )
    .await?;
    server
        .execute(
            "DO $$ DECLARE item record; BEGIN \
             FOR item IN SELECT pubname FROM pg_publication LOOP \
             EXECUTE format('DROP PUBLICATION %I', item.pubname); END LOOP; \
             FOR item IN SELECT nspname FROM pg_namespace \
             WHERE nspname !~ '^pg_' AND nspname <> 'information_schema' LOOP \
             EXECUTE format('DROP SCHEMA %I CASCADE', item.nspname); END LOOP; \
             END $$; \
             CREATE SCHEMA public",
        )
        .await?;
    Ok(())
}

async fn rollback_test_prepared_transactions(
    admin: &mut Server,
    database: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let names: Vec<String> = admin
        .fetch_all(format!(
            "SELECT gid FROM pg_prepared_xacts WHERE database = '{database}'"
        ))
        .await?;
    if names.is_empty() {
        return Ok(());
    }
    let mut server = Server::connect(
        &Address {
            database_name: database.into(),
            ..Address::new_test()
        },
        ServerOptions::default(),
        ConnectReason::Resharding,
        Default::default(),
    )
    .await?;
    for name in names {
        server
            .execute(format!("ROLLBACK PREPARED {}", quote_literal(&name)))
            .await?;
    }
    Ok(())
}

async fn drop_test_slots(
    admin: &mut Server,
    database: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let slots: Vec<String> = admin
        .fetch_all(format!(
            "SELECT slot_name::text FROM pg_replication_slots WHERE database = '{database}'"
        ))
        .await?;
    if slots.is_empty() {
        return Ok(());
    }
    let mut server = Server::connect(
        &Address {
            database_name: database.into(),
            ..Address::new_test()
        },
        ServerOptions::new_replication(),
        ConnectReason::Resharding,
        Default::default(),
    )
    .await?;
    for slot in slots {
        match tokio::time::timeout(
            Duration::from_secs(10),
            server.execute(format!("DROP_REPLICATION_SLOT {slot} WAIT")),
        )
        .await?
        {
            Ok(_) => {}
            Err(BackendError::ExecutionError(error)) if error.code == "42704" => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn cleanup_replication_test(
    admin: &mut Server,
    original_config: &ConfigAndUsers,
    test_databases: [&str; 2],
) -> Result<(), Box<dyn std::error::Error>> {
    set(original_config.clone())?;
    databases::reload_from_existing();
    for database in test_databases {
        reset_test_database(admin, database).await?;
    }
    Ok(())
}

#[tokio::test]
async fn wait_for_replication_finishes_with_unrelated_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "unrelated_writes_test";
    let destination = "unrelated_writes_test_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let dest = databases::databases().schema_owner(destination)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.main (id BIGINT PRIMARY KEY); \
                 CREATE TABLE {schema}.noise (id BIGINT, payload TEXT); \
                 CREATE PUBLICATION {schema} FOR TABLE {schema}.main"
            ))
            .await?;
        let mut dest_server = dest.primary(0, &LbRequest::default()).await?;
        dest_server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.main (id BIGINT PRIMARY KEY)"
            ))
            .await?;

        let run = reshard_controller(schema, destination, RunMode::default())?
            .lock(ReshardingCommand::Replicate(ReplicateOptions::default()))
            .await?;
        let state = run.state();
        state.create_slots(&CancellationToken::new()).await?;
        prepare_replication(state, &CancellationToken::new())
            .await?;
        let (task, stop) = start_replication(state);
        let result = async {
            server
                .execute(format!(
                    "INSERT INTO {schema}.noise \
                     SELECT g, (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 64)) \
                     FROM generate_series(1, 5000) g"
                ))
                .await?;
            wait_for_slot(&mut server, &format!("{schema}_0")).await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        }
        .await;

        stop.stop(None);
        let drained = drain_replication(task).await;
        let cleaned = run.close().await;
        drained?;
        result?;
        cleaned?;
        Ok::<_, Box<dyn std::error::Error>>(())
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;
    result
}

// Verify the case when the data related to fk update happened during tables
// copy. We can hit the constraint violations when between the related
// tables copies the updates to fk rows happened. Since we copy the table
// with specific snapshot at the moment of copy start and we doesn't start
// copying at the same moment, we can get the snapshots related to different
// moment of times and they could diverge in cross relations.
// Hitting the error
// `insert or update on table \"children\" violates foreign key constraint \"children_parent_fk\"",
// detail: Some("Key (parent_id)=(1) is not present in table \"parents\"`
#[tokio::test]
async fn test_replication_fk_conflicts_after_delete_during_copy()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "fk_replication_test".to_owned();
    let destination = format!("{schema}_dest");
    let parent = format!("{schema}.parents");
    let child = format!("{schema}.children");
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, &schema, &destination).await?;
        let source = databases::databases().schema_owner(&schema)?;
        let mut source_server = source.primary(0, &LbRequest::default()).await?;

        // create the tables tied by fk and put some data there
        source_server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {parent} (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL); \
                 CREATE TABLE {child} (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, \
                 parent_id BIGINT, CONSTRAINT children_parent_fk \
                 FOREIGN KEY (parent_id) REFERENCES {parent}(id)); \
                 INSERT INTO {parent} VALUES (1, 1), (2, 1), (3, 1); \
                 INSERT INTO {child} VALUES (1, 1, 1), (2, 1, 2), (3, 1, 3); \
                 CREATE PUBLICATION {schema} FOR TABLE {parent}, {child}"
            ))
            .await?;

        // reproduce the flow ran by pgdog - schema sync, data copy, replication.
        let schema_sync = SchemaSyncTask::builder()
            .databases(pgdog_stats::Databases {
                source: schema.clone(),
                destination: destination.clone(),
            })
            .publication(schema.clone());
        // copy initial schema
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Pre).build()).await?;
        let source = databases::databases().schema_owner(&schema)?;
        let dest = databases::databases().schema_owner(&destination)?;
        let cancel = CancellationToken::new();
        let run = reshard_controller(&schema, &destination, RunMode::default())?
            .lock(ReshardingCommand::Replicate(ReplicateOptions::default()))
            .await?;
        let state = run.state();
        let (child_table, parent_table) = {
            state.sync_tables().await?;
            state.create_slots(&cancel).await?;
            let tables = state.tables();
            let tables = tables.get(&0).ok_or_else(|| Error::MissingData)?;
            let child_table = tables
                .iter()
                .find(|table| table.table.name == "children")
                .ok_or_else(|| Error::MissingData)?
                .clone();
            let parent_table = tables
                .iter()
                .find(|table| table.table.name == "parents")
                .ok_or_else(|| Error::MissingData)?
                .clone();

            (child_table, parent_table)
        };
        // copy the child table first, so it won't have updates we'll do during copy
        let child_table = copy_table(&source, &dest, &child_table, source_server.addr()).await?;

        // update the fk related data, so it would be present
        // only in parent table snapshot
        source_server
            .execute(format!(
                "BEGIN; \
                 DELETE FROM {child} WHERE id = 1; \
                 DELETE FROM {parent} WHERE id = 1; \
                 COMMIT"
            ))
            .await?;

        // add another pair, then clear the reference and delete its parent
        source_server
            .execute(format!(
                "BEGIN; \
                 INSERT INTO {parent} VALUES (4, 1); \
                 INSERT INTO {child} VALUES (4, 1, 4); \
                 COMMIT"
            ))
            .await?;
        source_server
            .execute(format!(
                "BEGIN; \
                 UPDATE {child} SET parent_id = NULL WHERE id = 4; \
                 DELETE FROM {parent} WHERE id = 4; \
                 COMMIT"
            ))
            .await?;

        // and now start the copy of parent table.
        // that should have an updated snapshot already with the queries
        // executed above.
        let parent_table = copy_table(&source, &dest, &parent_table, source_server.addr()).await?;
        state.set_tables([(0, vec![child_table, parent_table])].into());
        drop(source_server);
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Post).build()).await?;
        // run the replication and wait for all data to be copied
        replicate_until_caught_up(run, &schema).await?;
        run_task(schema_sync.phase(SchemaSyncPhase::Cutover).build()).await?;
        Ok::<_, Box<dyn std::error::Error>>(dest)
    }
    .await;

    let validation = async {
        let dest = result?;
        let mut server = dest.primary(0, &LbRequest::default()).await?;
        let parents: Vec<i64> = server
            .fetch_all(format!("SELECT id FROM {parent} ORDER BY id"))
            .await?;
        let children: Vec<i64> = server
            .fetch_all(format!("SELECT id FROM {child} ORDER BY id"))
            .await?;
        let parent_ids: Vec<String> = server
            .fetch_all(format!(
                "SELECT COALESCE(parent_id::text, 'null') FROM {child} ORDER BY id"
            ))
            .await?;
        Ok::<_, Box<dyn std::error::Error>>((parents, children, parent_ids))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [&schema, &destination]).await?;
    let (parents, children, parent_ids) = validation?;
    assert_eq!(parents, [2, 3]);
    assert_eq!(children, [2, 3, 4]);
    assert_eq!(parent_ids, ["2", "3", "null"]);
    Ok(())
}

// Verify the case when the source tables have fk constraints
// and that during the copy this constraints doesn't fire if
// the other table data is not yet present on the destination.
#[tokio::test]
async fn test_replication_fk_constraints_after_copy_child_before_parent()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "fk_copy_test";
    let destination = "fk_copy_test_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;

        // create the tables tied by fk and put some data there
        server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.parents (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL); \
                 CREATE TABLE {schema}.children (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, \
                 parent_id BIGINT REFERENCES {schema}.parents(id)); \
                 INSERT INTO {schema}.parents VALUES (1, 1); \
                 INSERT INTO {schema}.children VALUES (1, 1, 1); \
                 CREATE PUBLICATION {schema} FOR TABLE {schema}.parents, {schema}.children"
            ))
            .await?;
        let schema_sync = SchemaSyncTask::builder()
            .databases(pgdog_stats::Databases {
                source: schema.into(),
                destination: destination.into(),
            })
            .publication(schema.to_owned());

        // copy initial schema
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Pre).build()).await?;
        let source = databases::databases().schema_owner(schema)?;
        let dest = databases::databases().schema_owner(destination)?;
        let cancel = CancellationToken::new();
        let run = reshard_controller(schema, destination, RunMode::default())?
            .lock(ReshardingCommand::Replicate(ReplicateOptions::default()))
            .await?;
        let state = run.state();
        let (child, parent) = {
            state.sync_tables().await?;
            state.create_slots(&cancel).await?;
            let tables = state.tables();
            let tables = tables.get(&0).ok_or_else(|| Error::MissingData)?;
            let child = tables
                .iter()
                .find(|table| table.table.name == "children")
                .ok_or_else(|| Error::MissingData)?
                .clone();
            let parent = tables
                .iter()
                .find(|table| table.table.name == "parents")
                .ok_or_else(|| Error::MissingData)?
                .clone();

            (child, parent)
        };
        // copy the child table first, while the parent data is not yet present
        let child = copy_table(&source, &dest, &child, server.addr()).await?;

        // and now copy the parent table
        let parent = copy_table(&source, &dest, &parent, server.addr()).await?;
        state.set_tables([(0, vec![child, parent])].into());

        // add rows after copy so replication must deliver them
        server
            .execute(format!(
                "BEGIN; \
                 INSERT INTO {schema}.parents VALUES (2, 1); \
                 INSERT INTO {schema}.children VALUES (2, 1, 2); \
                 COMMIT"
            ))
            .await?;
        drop(server);

        run_task(schema_sync.clone().phase(SchemaSyncPhase::Post).build()).await?;
        replicate_until_caught_up(run, schema).await?;
        run_task(schema_sync.phase(SchemaSyncPhase::Cutover).build()).await?;
        Ok::<_, Box<dyn std::error::Error>>(dest)
    }
    .await;

    // check that both tables have the copied rows and the fk still points to the parent
    let validation = async {
        let dest = result?;
        let mut server = dest.primary(0, &LbRequest::default()).await?;
        let parents: Vec<String> = server
            .fetch_all(format!(
                "SELECT id || ':' || tenant_id FROM {schema}.parents ORDER BY id"
            ))
            .await?;
        let children: Vec<String> = server
            .fetch_all(format!(
                "SELECT id || ':' || tenant_id || ':' || parent_id \
                 FROM {schema}.children ORDER BY id"
            ))
            .await?;
        Ok::<_, Box<dyn std::error::Error>>((parents, children))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;
    let (parents, children) = validation?;
    assert_eq!(parents, ["1:1", "2:1"]);
    assert_eq!(children, ["1:1:1", "2:1:2"]);
    Ok(())
}

// Almost the same like [`test_replication_fk_conflicts_after_update_during_copy`] test, but
// this one uses the user trigger instead of FK. The user trigger should not fail during
// the replication for the fame reason as FK for the mentioned test.
#[tokio::test]
async fn test_replication_copy_custom_parent_trigger() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "trigger_copy_test";
    let destination = "trigger_copy_test_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        // create valid source data with a trigger instead of a foreign key
        server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.parents (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL); \
                 CREATE TABLE {schema}.children (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, \
                 parent_id BIGINT); \
                 CREATE FUNCTION {schema}.check_parent() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN \
                     IF NEW.parent_id IS NOT NULL AND NOT EXISTS \
                         (SELECT 1 FROM {schema}.parents WHERE id = NEW.parent_id) THEN \
                         RAISE EXCEPTION 'parent is missing' USING ERRCODE = '23503'; \
                     END IF; \
                     RETURN NEW; \
                 END; $$; \
                 CREATE TRIGGER children_parent_check BEFORE INSERT OR UPDATE \
                 ON {schema}.children FOR EACH ROW EXECUTE FUNCTION {schema}.check_parent(); \
                 INSERT INTO {schema}.parents VALUES (1, 1); \
                 INSERT INTO {schema}.children VALUES (1, 1, 1); \
                 CREATE PUBLICATION {schema} FOR TABLE {schema}.parents, {schema}.children"
            ))
            .await?;

        // copy the schema and trigger before copying any rows
        let schema_sync = SchemaSyncTask::builder()
            .databases(pgdog_stats::Databases {
                source: schema.into(),
                destination: destination.into(),
            })
            .publication(schema.to_owned());
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Pre).build()).await?;
        let source = databases::databases().schema_owner(schema)?;
        let dest = databases::databases().schema_owner(destination)?;
        let cancel = CancellationToken::new();
        let run = reshard_controller(schema, destination, RunMode::default())?
            .lock(ReshardingCommand::Replicate(ReplicateOptions::default()))
            .await?;
        let state = run.state();
        let (child, parent) = {
            state.sync_tables().await?;
            state.create_slots(&cancel).await?;
            let tables = state.tables();
            let tables = tables.get(&0).ok_or_else(|| Error::MissingData)?;
            let child = tables
                .iter()
                .find(|table| table.table.name == "children")
                .ok_or_else(|| Error::MissingData)?
                .clone();
            let parent = tables
                .iter()
                .find(|table| table.table.name == "parents")
                .ok_or_else(|| Error::MissingData)?
                .clone();

            (child, parent)
        };
        // copy the child first, while its parent is still missing
        let child = copy_table(&source, &dest, &child, server.addr()).await?;
        let parent = copy_table(&source, &dest, &parent, server.addr()).await?;
        state.set_tables([(0, vec![child, parent])].into());

        // add rows after copy so replication must deliver them
        server
            .execute(format!(
                "BEGIN; \
                 INSERT INTO {schema}.parents VALUES (2, 1); \
                 INSERT INTO {schema}.children VALUES (2, 1, 2); \
                 COMMIT"
            ))
            .await?;
        drop(server);
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Post).build()).await?;
        replicate_until_caught_up(run, schema).await?;
        run_task(schema_sync.phase(SchemaSyncPhase::Cutover).build()).await?;
        Ok::<_, Box<dyn std::error::Error>>(dest)
    }
    .await;

    let validation = async {
        let dest = result?;
        // check the copied parent and the child's reference
        let mut server = dest.primary(0, &LbRequest::default()).await?;
        let parents: Vec<i64> = server
            .fetch_all(format!("SELECT id FROM {schema}.parents ORDER BY id"))
            .await?;
        let children: Vec<i64> = server
            .fetch_all(format!(
                "SELECT parent_id FROM {schema}.children ORDER BY id"
            ))
            .await?;
        Ok::<_, Box<dyn std::error::Error>>((parents, children))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;
    let (parents, children) = validation?;
    assert_eq!(parents, [1, 2]);
    assert_eq!(children, [1, 2]);
    Ok(())
}

async fn source_slots(
    server: &mut Server,
    prefix: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let slots: Vec<String> = server
        .fetch_all(format!(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE '{prefix}%'"
        ))
        .await?;
    Ok(slots)
}

async fn block_copy(
    server: &mut Server,
    schema: &str,
    table: &str,
    key: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    server
        .execute(format!(
            "CREATE FUNCTION {schema}.block_{table}() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_advisory_xact_lock_shared({key}); RETURN NEW; END $$; \
             CREATE TRIGGER block_copy BEFORE INSERT ON {schema}.{table} \
             FOR EACH ROW EXECUTE FUNCTION {schema}.block_{table}(); \
             ALTER TABLE {schema}.{table} ENABLE ALWAYS TRIGGER block_copy"
        ))
        .await?;
    server
        .execute(format!("SELECT pg_advisory_lock({key})"))
        .await?;
    Ok(())
}

async fn wait_for_blocked_copies(
    server: &mut Server,
    count: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let waiting: Option<i64> = server
                .fetch_one(
                    "SELECT count(*) FROM pg_locks \
                     WHERE locktype = 'advisory' AND NOT granted \
                     AND database = (SELECT oid FROM pg_database \
                     WHERE datname = current_database())"
                        .to_string(),
                )
                .await?;
            if waiting.is_some_and(|waiting| waiting >= count) {
                return Ok::<_, Box<dyn std::error::Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

async fn wait_for_active_source_slot(
    server: &mut Server,
    prefix: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let active: Option<String> = server
                .fetch_one(format!(
                    "SELECT slot_name FROM pg_replication_slots \
                     WHERE active AND slot_name LIKE '{prefix}%'"
                ))
                .await?;
            if active.is_some() {
                return Ok::<_, Box<dyn std::error::Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

fn reshard_status(id: TaskId) -> Option<ReshardStatus> {
    let mut found = None;

    tasks_storage().try_for_each(|task| {
        if task.id != id {
            return ControlFlow::Continue(());
        }
        if let TaskStatus::Reshard(status) = task.state().status {
            found = Some(status);
        }
        ControlFlow::Break(())
    });

    found
}

async fn wait_for_reshard_status(
    id: TaskId,
    expected: ReshardStatus,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if reshard_status(id) == Some(expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;

    Ok(())
}

async fn copy_data_task(
    schema: &str,
    destination: &str,
) -> Result<(TaskWaiter<(), ReshardingError>, ReshardingState), Box<dyn std::error::Error>> {
    let options = ReshardOptions {
        skip_schema_sync: true,
        ..Default::default()
    };
    let run = reshard_controller(schema, destination, RunMode::default())?
        .lock(ReshardingCommand::Reshard(options))
        .await?;
    let state = run.state().clone();

    let task = run_task(ReshardTask::builder().run(run).options(options).build());

    Ok((task, state))
}

#[tokio::test]
async fn copy_data_cancelled_during_copy_removes_its_slots()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_cancel_copy";
    let destination = "copy_data_cancel_copy_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (mut server, mut dest_server) = create_tables(schema, destination, 50_000).await?;
        block_copy(&mut dest_server, schema, "main", 1).await?;

        let (task, _state) = copy_data_task(schema, destination).await?;
        let id = task.id();

        wait_for_blocked_copies(&mut dest_server, 1).await?;
        let slots = source_slots(&mut server, schema).await?;

        tasks_storage().cancel_task(id);
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;
        dest_server.execute("SELECT pg_advisory_unlock(1)").await?;
        let leftover = source_slots(&mut server, schema).await?;

        Ok::<_, Box<dyn std::error::Error>>((slots, outcome, leftover))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (slots, outcome, leftover) = result?;
    assert!(!slots.is_empty(), "the copy must run with its slots");
    assert!(
        outcome.is_err(),
        "a cancelled copy must not report success: {outcome:?}"
    );
    assert_eq!(leftover, Vec::<String>::new());

    Ok(())
}

#[tokio::test]
async fn copy_data_cancelled_during_replication_removes_its_slots()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_cancel_repl";
    let destination = "copy_data_cancel_repl_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (mut server, mut dest_server) = create_tables(schema, destination, 10).await?;

        let (task, _state) = copy_data_task(schema, destination).await?;
        let id = task.id();

        wait_for_reshard_status(
            id,
            ReshardStatus::Replication {
                stage: ReplicationStatus::Replicating,
            },
        )
        .await?;
        wait_for_active_source_slot(&mut server, schema).await?;

        tasks_storage().cancel_task(id);
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;
        let leftover = source_slots(&mut server, schema).await?;

        let copied: Option<i64> = dest_server
            .fetch_one(format!("SELECT count(*) FROM {schema}.main"))
            .await?;

        Ok::<_, Box<dyn std::error::Error>>((outcome, leftover, copied))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (outcome, leftover, copied) = result?;
    assert!(
        outcome.is_err(),
        "a cancelled replication must not report success: {outcome:?}"
    );
    assert_eq!(leftover, Vec::<String>::new());
    assert_eq!(copied, Some(10));

    Ok(())
}

#[tokio::test]
async fn post_data_fails_when_index_rejects_copied_rows() -> Result<(), Box<dyn std::error::Error>>
{
    let schema = "copy_data_index_error";
    let destination = "copy_data_index_error_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.items (id BIGINT PRIMARY KEY, val TEXT NOT NULL); \
                 CREATE UNIQUE INDEX items_val_idx ON {schema}.items (val); \
                 CREATE PUBLICATION {schema} FOR TABLE {schema}.items"
            ))
            .await?;
        drop(server);

        let schema_sync = SchemaSyncTask::builder()
            .databases(reshard_controller(schema, destination, RunMode::default())?.databases())
            .publication(schema.into());
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Pre).build()).await?;

        let source = databases::databases().schema_owner(schema)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        server
            .execute(format!(
                "DROP INDEX {schema}.items_val_idx; \
                 INSERT INTO {schema}.items (id, val) VALUES (1, 'same'), (2, 'same')"
            ))
            .await?;
        drop(server);

        let run = open_copy_run(schema, destination, RunMode::default()).await?;
        run_task(
            CopyDataTask::builder()
                .state(run.state().clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await?;
        let post_data = run_task(schema_sync.phase(SchemaSyncPhase::Post).build()).await;
        let clusters = run.state().clusters();
        run.close().await?;

        let mut server = clusters
            .destination
            .primary(0, &LbRequest::default())
            .await?;
        let rows: Vec<i64> = server
            .fetch_all(format!("SELECT id FROM {schema}.items ORDER BY id"))
            .await?;
        Ok::<_, Box<dyn std::error::Error>>((rows, post_data))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;
    let (rows, post_data) = result?;
    assert_eq!(rows, [1, 2]);
    assert!(
        matches!(
            &post_data,
            Err(TaskError::Failed(SchemaSyncError::Backend(BackendError::ExecutionError(error))))
                if error.code == "23505"
        ),
        "post-data did not report the unique index error: {post_data:?}"
    );
    Ok(())
}

#[tokio::test]
async fn tables_only_copies_and_replicates_one_table() -> Result<(), Box<dyn std::error::Error>> {
    crate::logger();
    let schema = "tables_only_e2e";
    let destination = "tables_only_e2e_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let dest = databases::databases().schema_owner(destination)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        server
            .execute(format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.main (id BIGSERIAL PRIMARY KEY, payload TEXT); \
                 CREATE INDEX main_payload_idx ON {schema}.main (payload); \
                 CREATE TABLE {schema}.other (id BIGINT PRIMARY KEY); \
                 INSERT INTO {schema}.main (payload) SELECT 'row' FROM generate_series(1, 10); \
                 CREATE PUBLICATION {schema} FOR TABLE {schema}.main"
            ))
            .await?;
        let mut dest_server = dest.primary(0, &LbRequest::default()).await?;

        let options = ReshardOptions {
            tables_only: true,
            ..Default::default()
        };
        let run = reshard_controller(schema, destination, RunMode::default())?
            .lock(ReshardingCommand::Reshard(options))
            .await?;
        let task = run_task(ReshardTask::builder().run(run).options(options).build());
        let id = task.id();

        wait_for_reshard_status(
            id,
            ReshardStatus::Replication {
                stage: ReplicationStatus::Replicating,
            },
        )
        .await?;
        wait_for_active_source_slot(&mut server, schema).await?;
        let cutover_accepted = ReplicationTask::trigger_cutover(Some(id));

        server
            .execute(format!(
                "INSERT INTO {schema}.main (payload) SELECT 'live' FROM generate_series(1, 5)"
            ))
            .await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let count: Option<i64> = dest_server
                    .fetch_one(format!("SELECT count(*) FROM {schema}.main"))
                    .await?;
                if count == Some(15) {
                    return Ok::<_, Box<dyn std::error::Error>>(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await??;

        tasks_storage().cancel_task(id);
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;

        let leftover_slots = source_slots(&mut server, schema).await?;
        let source_rows: Option<i64> = server
            .fetch_one(format!("SELECT count(*) FROM {schema}.main"))
            .await?;
        let next_id: Option<i64> = dest_server
            .fetch_one(format!(
                "INSERT INTO {schema}.main (payload) VALUES ('after') RETURNING id"
            ))
            .await?;
        let other_on_dest: Option<i64> = dest_server
            .fetch_one(format!(
                "SELECT count(*) FROM pg_tables WHERE schemaname = '{schema}' AND tablename = 'other'"
            ))
            .await?;
        let index_on_dest: Option<i64> = dest_server
            .fetch_one(format!(
                "SELECT count(*) FROM pg_indexes WHERE schemaname = '{schema}' AND indexname = 'main_payload_idx'"
            ))
            .await?;

        Ok::<_, Box<dyn std::error::Error>>((
            outcome.is_err(),
            cutover_accepted,
            leftover_slots,
            source_rows,
            next_id,
            other_on_dest,
            index_on_dest,
        ))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (
        stopped,
        cutover_accepted,
        leftover_slots,
        source_rows,
        next_id,
        other_on_dest,
        index_on_dest,
    ) = result?;
    assert!(stopped, "a stopped copy reports as cancelled");
    assert!(!cutover_accepted, "copying some tables must never cut over");
    assert_eq!(leftover_slots, Vec::<String>::new());
    assert_eq!(source_rows, Some(15), "the source table is left in place");
    assert_eq!(
        next_id,
        Some(16),
        "the destination sequence follows the data"
    );
    assert_eq!(other_on_dest, Some(0), "only the moved table is copied");
    assert_eq!(
        index_on_dest,
        Some(1),
        "post-data schema sync adds the table's indexes"
    );

    Ok(())
}

fn replication_status(id: TaskId) -> Option<ReplicationStatus> {
    let mut found = None;
    tasks_storage().try_for_each(|task| {
        if task.id != id {
            return ControlFlow::Continue(());
        }
        if let TaskStatus::Replication(status) = task.state().status {
            found = Some(status);
        }
        ControlFlow::Break(())
    });
    found
}

async fn wait_for_replication_status(
    id: TaskId,
    expected: ReplicationStatus,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(60), async {
        while replication_status(id) != Some(expected) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}
