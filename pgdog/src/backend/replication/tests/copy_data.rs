use pgdog_postgres_types::Oid;

use super::*;
use crate::backend::replication::logical::run::copy::{CopyMarker, CopyMarkers, PartId, PartKey};
use crate::backend::replication::publisher::Lsn;

#[tokio::test]
async fn failed_table_copy_fails_copy_data_and_cancels_the_other_copies()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_table_error";
    let destination = "copy_data_table_error_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let mut parallel = (*config()).clone();
        parallel.config.general.resharding_parallel_copies = 2;
        set(parallel)?;
        databases::init()?;

        let (_server, mut dest_server) = create_tables(schema, destination, 50_000).await?;
        dest_server
            .execute_checked(format!(
                "ALTER TABLE {schema}.small ADD COLUMN extra BIGINT NOT NULL"
            ))
            .await?;
        block_copy(&mut dest_server, schema, "main", 1).await?;
        block_copy(&mut dest_server, schema, "small", 2).await?;

        let state = ReshardingState::builder()
            .source(schema)
            .destination(destination)
            .publication(schema)
            .maybe_replication_slot(Some(schema.into()))
            .build()?;
        open_copy_run(&state).await?;
        let task = run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        );
        let id = task.id();
        wait_for_blocked_copies(&mut dest_server, 2).await?;
        dest_server
            .execute_checked("SELECT pg_advisory_unlock(2)")
            .await?;
        let outcome = tokio::time::timeout(Duration::from_secs(90), task).await?;
        dest_server
            .execute_checked("SELECT pg_advisory_unlock(1)")
            .await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            while !subtree_progress(id)
                .iter()
                .all(|(_, progress)| progress.is_terminal())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let states = subtree_progress(id);
        state.cancel_run().await?;

        Ok::<_, Box<dyn std::error::Error>>((outcome, states))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (outcome, states) = result?;
    assert!(matches!(outcome, Err(TaskError::Failed(_))), "{outcome:?}");
    assert!(
        matches!(
            progress_of(&states, "copy_data").as_slice(),
            [TaskProgress::Error { .. }]
        ),
        "copy_data must report the failure of its table copy: {states:?}"
    );
    let copies = progress_of(&states, "table_copy");
    assert_eq!(copies.len(), 2, "{states:?}");
    assert!(
        copies
            .iter()
            .any(|progress| matches!(progress, TaskProgress::Error { .. })),
        "{states:?}"
    );
    assert!(copies.contains(&TaskProgress::Cancelled), "{states:?}");

    Ok(())
}

#[tokio::test]
async fn copy_into_non_empty_destination_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_not_empty";
    let destination = "copy_data_not_empty_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (mut server, mut dest_server) = create_tables(schema, destination, 10).await?;
        dest_server
            .execute_checked(format!("INSERT INTO {schema}.small VALUES (1)"))
            .await?;

        let state = ReshardingState::builder()
            .source(schema)
            .destination(destination)
            .publication(schema)
            .maybe_replication_slot(Some(schema.into()))
            .build()?;
        open_copy_run(&state).await?;
        let outcome = run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await;
        let slots = source_slots(&mut server, schema).await?;
        state.complete_run().await?;

        Ok::<_, Box<dyn std::error::Error>>((outcome, slots))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (outcome, slots) = result?;
    assert!(
        matches!(
            &outcome,
            Err(TaskError::Failed(Error::DestinationNotEmpty { tables }))
                if tables.len() == 1 && tables[0].contains("small")
        ),
        "{outcome:?}"
    );
    assert_eq!(slots, Vec::<String>::new(), "no slot before the refusal");

    Ok(())
}

#[tokio::test]
async fn copy_skips_parts_with_markers() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_skip_done";
    let destination = "copy_data_skip_done_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (_server, mut dest_server) = create_tables(schema, destination, 100).await?;

        let state = ReshardingState::builder()
            .source(schema)
            .destination(destination)
            .publication(schema)
            .maybe_replication_slot(Some(schema.into()))
            .build()?;
        open_copy_run(&state).await?;
        state.sync_tables().await?;
        let run = state.prepare_copy().await?.run;
        let small = state
            .tables()
            .remove(&0)
            .and_then(|tables| tables.into_iter().find(|table| table.table.name == "small"))
            .expect("publication holds the small table");
        let marker = CopyMarker {
            run,
            part: PartKey::new(&small, 0),
            lsn: Lsn::from_u64(0x1_0000_0028),
        };
        dest_server
            .execute_checked(format!(
                "BEGIN; INSERT INTO {schema}.small VALUES (1); {}; COMMIT",
                marker.insert()
            ))
            .await?;

        run_task(
            CopyDataTask::builder()
                .state(state.clone())
                .format(config().config.general.resharding_copy_format)
                .build(),
        )
        .await?;
        let small_lsn = state
            .tables()
            .remove(&0)
            .and_then(|tables| tables.into_iter().find(|table| table.table.name == "small"))
            .map(|table| table.lsn);
        let small_rows: Vec<i64> = dest_server
            .fetch_all(format!("SELECT COUNT(*)::BIGINT FROM {schema}.small"))
            .await?;
        let main_rows: Vec<i64> = dest_server
            .fetch_all(format!("SELECT COUNT(*)::BIGINT FROM {schema}.main"))
            .await?;
        state.complete_run().await?;

        Ok::<_, Box<dyn std::error::Error>>((small_lsn, small_rows, main_rows, marker.lsn))
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let (small_lsn, small_rows, main_rows, marker_lsn) = result?;
    assert_eq!(
        small_lsn,
        Some(marker_lsn),
        "a done part keeps its marker LSN"
    );
    assert_eq!(small_rows, [1], "a done part is not copied again");
    assert_eq!(main_rows, [100], "a part without a marker is copied");

    Ok(())
}

#[tokio::test]
async fn copy_refuses_a_copied_part_outside_the_publication()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = "copy_data_publication_changed";
    let destination = "copy_data_publication_changed_dest";
    let original_config = config();
    let mut admin = test_server().await;
    let result = async {
        setup_replication_test(&mut admin, schema, destination).await?;
        let (_server, _dest_server) = create_tables(schema, destination, 10).await?;

        let state = ReshardingState::builder()
            .source(schema)
            .destination(destination)
            .publication(schema)
            .maybe_replication_slot(Some(schema.into()))
            .build()?;
        open_copy_run(&state).await?;
        state.sync_tables().await?;
        let run = state.prepare_copy().await?.run;
        let gone = CopyMarker {
            run,
            part: PartKey {
                id: PartId {
                    source_shard: 0,
                    oid: Oid(1),
                },
                schema: schema.into(),
                name: "gone".into(),
            },
            lsn: Lsn::from_u64(0x1_0000_0028),
        };
        let dest = databases::databases().schema_owner(destination)?;
        CopyMarkers::connect(&dest, run).await?;
        dest.primary(0, &LbRequest::default())
            .await?
            .execute_checked(gone.insert())
            .await?;

        let outcome = state.prepare_copy().await.map(|_| ());
        state.complete_run().await?;

        Ok::<_, Box<dyn std::error::Error>>(outcome)
    }
    .await;

    cleanup_replication_test(&mut admin, &original_config, [schema, destination]).await?;

    let outcome = result?;
    assert!(
        matches!(
            &outcome,
            Err(Error::ReshardingPublicationChanged { parts, .. })
                if parts.len() == 1 && parts[0].contains("gone")
        ),
        "{outcome:?}"
    );

    Ok(())
}
