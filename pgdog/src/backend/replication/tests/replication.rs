use super::*;
use crate::api::replication::{CutoverMode, ReplicationOptions, ReplicationTask};
use crate::backend::replication::logical::ResumeRefusal;
use crate::backend::replication::logical::run::Stage;
use pgdog_stats::{CommandKind, ReshardingDirection, SyncState};

const RESUMABLE: RunMode = RunMode::Run {
    cleanup_on_cancel: false,
};

async fn stored_stages(server: &mut Server) -> Result<Vec<String>, BackendError> {
    server.fetch_all("SELECT stage FROM pgdog.resharding").await
}

#[tokio::test]
async fn unlocked_record_on_the_source_is_refused_until_abort()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "replication_row_on_source";
    let destination = "replication_row_on_source_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        create_tables(schema, destination, 10).await?;
        open_copy_run(schema, destination, RESUMABLE)
            .await?
            .stop()
            .await?;

        databases::cutover(schema, destination).await?;
        let mut state_server = connect_database(destination).await?;

        let started = open_copy_run(schema, destination, RESUMABLE)
            .await
            .map(drop);
        let forward = open_copy_run(schema, destination, RunMode::Resume)
            .await
            .map(drop);
        state_server
            .execute("UPDATE pgdog.resharding SET stage = 'reverse_replication'")
            .await?;
        let reverse = open_copy_run(schema, destination, RunMode::Resume)
            .await
            .map(drop);

        reshard_controller(schema, destination, RunMode::Abort)?
            .abort_run(CommandKind::Reshard)
            .await?;
        let rows = stored_stages(&mut state_server).await?;

        Ok::<_, Box<dyn std::error::Error>>((started, forward, reverse, rows))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (started, forward, reverse, rows) = result?;
    assert!(
        matches!(started, Err(Error::ReshardingExists { .. })),
        "{started:?}"
    );
    for (resumed, expected) in [
        (forward, ResumeRefusal::RecordOnSource),
        (reverse, ResumeRefusal::ReversePhase),
    ] {
        assert!(
            matches!(&resumed, Err(Error::ReshardingNotResumable { reason, .. }) if *reason == expected),
            "{resumed:?}"
        );
    }
    assert_eq!(rows, Vec::<String>::new());
    Ok(())
}

#[tokio::test]
async fn records_on_both_clusters_are_refused() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "replication_row_on_both";
    let destination = "replication_row_on_both_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        create_tables(schema, destination, 10).await?;
        open_copy_run(schema, destination, RESUMABLE)
            .await?
            .stop()
            .await?;

        let mut dest_server = connect_database(destination).await?;
        let mut server = connect_database(schema).await?;
        let rows: Vec<String> = dest_server
            .fetch_all("SELECT row_to_json(r)::text FROM pgdog.resharding r")
            .await?;
        let row = rows.first().ok_or_else(|| Error::MissingData)?;
        server
            .execute(include_str!("../logical/run/resharding.sql"))
            .await?;
        server
            .execute(format!(
                "INSERT INTO pgdog.resharding \
                 SELECT * FROM json_populate_record(NULL::pgdog.resharding, {})",
                quote_literal(row)
            ))
            .await?;

        let started = open_copy_run(schema, destination, RESUMABLE)
            .await
            .map(drop);
        let resumed = open_copy_run(schema, destination, RunMode::Resume)
            .await
            .map(drop);
        let aborted = reshard_controller(schema, destination, RunMode::Abort)?
            .abort_run(CommandKind::Reshard)
            .await
            .map(drop);
        let rows = [
            stored_stages(&mut server).await?.len(),
            stored_stages(&mut dest_server).await?.len(),
        ];

        Ok::<_, Box<dyn std::error::Error>>(([started, resumed, aborted], rows))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (refused, rows) = result?;
    for result in refused {
        assert!(
            matches!(result, Err(Error::ReshardingRecordOnBothClusters(_))),
            "{result:?}"
        );
    }
    assert_eq!(rows, [1, 1], "a refused command deletes no row");
    Ok(())
}

#[tokio::test]
async fn stopped_replication_reports_every_stream_as_cancelled()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "replication_task_stop";
    let destination = "replication_task_stop_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (mut server, _dest_server) = create_tables(schema, destination, 10).await?;
        let run = open_copy_run(schema, destination, RunMode::default()).await?;
        let state = run.state();
        run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await?;

        let task = run_task(
            ReplicationTask::builder()
                .options(
                    ReplicationOptions::builder()
                        .schema_sync(
                            SchemaSyncTask::builder()
                                .publication_tables_only(false)
                                .databases(state.databases())
                                .publication(schema.to_owned()),
                        )
                        .validate(false)
                        .build(),
                )
                .run(run)
                .build(),
        );
        let id = task.id();
        wait_for_active_source_slot(&mut server, schema).await?;

        tasks_storage().cancel_task(id);
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;
        let states = subtree_progress(id);
        let leftover = source_slots(&mut server, schema).await?;

        Ok::<_, Box<dyn std::error::Error>>((outcome, states, leftover))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (outcome, states, leftover) = result?;
    assert!(
        matches!(outcome, Err(TaskError::Failed(Error::ReplicationAborted))),
        "{outcome:?}"
    );
    assert_eq!(leftover, Vec::<String>::new());
    for name in ["replication", "replication_cluster", "replication_shard"] {
        let progress = progress_of(&states, name);
        assert!(
            !progress.is_empty() && progress.iter().all(|p| *p == TaskProgress::Cancelled),
            "every stopped {name} task must report as cancelled: {states:?}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn replication_refuses_a_table_without_copy() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "replication_uncopied";
    let destination = "replication_uncopied_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (mut server, _dest_server) = create_tables(schema, destination, 10).await?;
        let run = open_copy_run(schema, destination, RunMode::default()).await?;
        let state = run.state();
        run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await?;

        server
            .execute(format!(
                "CREATE TABLE {schema}.late (id BIGINT PRIMARY KEY); \
                 INSERT INTO {schema}.late VALUES (1); \
                 ALTER PUBLICATION {schema} ADD TABLE {schema}.late"
            ))
            .await?;
        let prepared = prepare_replication(state, &CancellationToken::new()).await;
        let stage = state.run().record().stage;

        server
            .execute(format!(
                "ALTER PUBLICATION {schema} DROP TABLE {schema}.late"
            ))
            .await?;
        prepare_replication(state, &CancellationToken::new()).await?;
        let started_stage = state.run().record().stage;
        server
            .execute(format!(
                "ALTER PUBLICATION {schema} ADD TABLE {schema}.late"
            ))
            .await?;
        let restarted = prepare_replication(state, &CancellationToken::new()).await;
        run.close().await?;

        Ok::<_, Box<dyn std::error::Error>>((prepared, stage, started_stage, restarted))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (prepared, stage, started_stage, restarted) = result?;
    for refused in [&prepared, &restarted] {
        assert!(
            matches!(refused, Err(Error::ReplicationWithoutCopy { tables }) if tables.len() == 1),
            "{refused:?}"
        );
    }
    assert_eq!(started_stage, Stage::Replication);
    assert_ne!(
        stage,
        Stage::Replication,
        "the run stays in the copy, so a resume copies the table"
    );

    Ok(())
}

#[tokio::test]
async fn cutover_and_rollback_swap_the_direction() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "replication_direction";
    let destination = "replication_direction_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (_server, mut dest_server) = create_tables(schema, destination, 10).await?;
        dest_server
            .execute(format!(
                "CREATE PUBLICATION {schema} FOR TABLE {schema}.main, {schema}.small"
            ))
            .await?;
        let run = open_copy_run(schema, destination, RunMode::default()).await?;
        let state = run.state();
        run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await?;

        let task = run_task(
            ReplicationTask::builder()
                .options(
                    ReplicationOptions::builder()
                        .schema_sync(
                            SchemaSyncTask::builder()
                                .publication_tables_only(false)
                                .databases(state.databases())
                                .publication(schema.to_owned()),
                        )
                        .validate(false)
                        .cutover(CutoverMode::Auto)
                        .build(),
                )
                .run(run)
                .build(),
        );
        let id = task.id();

        let mut state_server = connect_database(destination).await?;
        let stages = async {
            wait_for_replication_status(id, ReplicationStatus::ReverseReplicating).await?;
            let reverse = stored_stages(&mut state_server).await?;
            if !ReplicationTask::trigger_cutover(Some(id)) {
                return Err("the rollback cutover was not triggered".into());
            }
            wait_for_replication_status(id, ReplicationStatus::Replicating).await?;
            let replication = stored_stages(&mut state_server).await?;
            Ok::<_, Box<dyn std::error::Error>>([reverse, replication])
        }
        .await;

        tasks_storage().cancel_task(id);
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;
        let stages = stages?;
        let leftover_rows = stored_stages(&mut state_server).await?;
        let leftover_slots = source_slots(&mut state_server, schema).await?;
        Ok::<_, Box<dyn std::error::Error>>((
            stages,
            leftover_rows,
            leftover_slots,
            subtree_definitions(id),
            outcome,
        ))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (stages, leftover_rows, leftover_slots, definitions, outcome) = result?;
    assert_eq!(stages, [["reverse_replication"], ["replication"]]);
    assert_eq!(leftover_rows, Vec::<String>::new());
    assert_eq!(leftover_slots, Vec::<String>::new());
    let mut replication: Vec<_> = definitions
        .iter()
        .filter_map(|definition| match definition {
            TaskDefinitionKind::ReplicationCluster(cluster) => Some(cluster.direction),
            _ => None,
        })
        .collect();
    replication.dedup();
    let schema_sync: Vec<_> = definitions
        .iter()
        .filter_map(|definition| match definition {
            TaskDefinitionKind::SchemaSync(sync) => Some((sync.sync_state, sync.direction)),
            _ => None,
        })
        .collect();

    assert_eq!(
        replication,
        [
            ReshardingDirection::Forward,
            ReshardingDirection::Reverse,
            ReshardingDirection::Forward,
        ]
    );
    assert_eq!(
        schema_sync,
        [
            (SyncState::Cutover, ReshardingDirection::Forward),
            (SyncState::Cutover, ReshardingDirection::Reverse),
        ]
    );
    assert!(
        matches!(outcome, Err(TaskError::Failed(Error::ReplicationAborted))),
        "{outcome:?}"
    );
    Ok(())
}
