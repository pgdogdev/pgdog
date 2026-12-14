use std::panic::AssertUnwindSafe;

use futures::FutureExt;

use super::*;
use crate::api::schema_sync::SchemaSyncBuilder;

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct PostData {
    schema: String,
    destination: String,
    schema_sync: SchemaSyncBuilder,
}

impl PostData {
    async fn run(&self) -> Result<(), TaskError<SchemaSyncError>> {
        run_task(
            self.schema_sync
                .clone()
                .phase(SchemaSyncPhase::Post)
                .build(),
        )
        .await
    }

    async fn destination(&self) -> Result<Guard, Box<dyn std::error::Error>> {
        Ok(databases::databases()
            .schema_owner(&self.destination)?
            .primary(0, &LbRequest::default())
            .await?)
    }

    async fn index_oids(&self, indexes: &[&str]) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
        let mut server = self.destination().await?;
        let mut oids = vec![];
        for index in indexes {
            let oid: Vec<i64> = server
                .fetch_all(format!(
                    "SELECT '{}.{index}'::regclass::oid::bigint",
                    self.schema
                ))
                .await?;
            oids.extend(oid);
        }
        Ok(oids)
    }

    async fn is_valid(&self, index: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        Ok(self
            .destination()
            .await?
            .fetch_all(format!(
                "SELECT indisvalid::text FROM pg_index WHERE indexrelid = '{}.{index}'::regclass",
                self.schema
            ))
            .await?)
    }
}

async fn with_post_data(
    schema: &str,
    source_ddl: &str,
    test: impl AsyncFnOnce(&PostData) -> TestResult,
) -> TestResult {
    let destination = format!("{schema}_dest");
    let original_config = config();
    let mut admin = test_server().await;
    let result = AssertUnwindSafe(async {
        setup_replication_test(&mut admin, schema, &destination).await?;
        let source = databases::databases().schema_owner(schema)?;
        let mut server = source.primary(0, &LbRequest::default()).await?;
        server
            .execute_checked(format!(
                "CREATE SCHEMA {schema}; {source_ddl}; CREATE PUBLICATION {schema} FOR TABLE {schema}.items"
            ))
            .await?;
        drop(server);

        let state = ReshardingState::builder()
            .source(schema)
            .destination(&destination)
            .publication(schema)
            .maybe_replication_slot(Some(schema.into()))
            .build()?;
        let schema_sync = SchemaSyncTask::builder()
            .publication_tables_only(false)
            .databases(state.databases())
            .publication(schema.into());
        run_task(schema_sync.clone().phase(SchemaSyncPhase::Pre).build()).await?;

        let post_data = PostData {
            schema: schema.into(),
            destination: destination.clone(),
            schema_sync,
        };
        test(&post_data).await
    })
    .catch_unwind()
    .await;
    cleanup_replication_test(&mut admin, &original_config, [schema, &destination]).await?;
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

#[tokio::test]
async fn post_data_rerun_rebuilds_only_invalid_indexes() -> TestResult {
    let schema = "post_data_rerun_invalid";
    with_post_data(
        schema,
        &format!(
            "CREATE TABLE {schema}.items (id BIGINT PRIMARY KEY, val TEXT NOT NULL, n INT); \
             CREATE INDEX items_n_idx ON {schema}.items (n); \
             CREATE UNIQUE INDEX items_val_idx ON {schema}.items (val)"
        ),
        async |post_data| {
            post_data
                .destination()
                .await?
                .execute_checked(format!(
                    "INSERT INTO {schema}.items VALUES (1, 'same', 1), (2, 'same', 2)"
                ))
                .await?;

            let failed = post_data.run().await;
            assert!(
                matches!(
                    &failed,
                    Err(TaskError::Failed(SchemaSyncError::Backend(BackendError::ExecutionError(error))))
                        if error.code == "23505"
                ),
                "post-data did not report the unique index error: {failed:?}"
            );
            assert_eq!(post_data.is_valid("items_val_idx").await?, ["false"]);
            let kept = post_data.index_oids(&["items_n_idx"]).await?;

            post_data
                .destination()
                .await?
                .execute_checked(format!("DELETE FROM {schema}.items WHERE id = 2"))
                .await?;
            let rerun = post_data.run().await;
            assert!(rerun.is_ok(), "post-data rerun failed: {rerun:?}");
            assert_eq!(post_data.is_valid("items_val_idx").await?, ["true"]);
            assert_eq!(post_data.index_oids(&["items_n_idx"]).await?, kept);
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn post_data_rerun_keeps_partitioned_indexes() -> TestResult {
    let schema = "post_data_rerun_part";
    with_post_data(
        schema,
        &format!(
            "CREATE TABLE {schema}.items (id BIGINT NOT NULL, val TEXT) PARTITION BY RANGE (id); \
             CREATE TABLE {schema}.items_a PARTITION OF {schema}.items FOR VALUES FROM (0) TO (100); \
             CREATE TABLE {schema}.items_b PARTITION OF {schema}.items FOR VALUES FROM (100) TO (200); \
             CREATE INDEX items_val_idx ON {schema}.items (val)"
        ),
        async |post_data| {
            let indexes = ["items_val_idx", "items_a_val_idx", "items_b_val_idx"];
            post_data.run().await?;
            let before = post_data.index_oids(&indexes).await?;
            assert_eq!(before.len(), 3);

            let rerun = post_data.run().await;
            assert!(rerun.is_ok(), "post-data rerun failed: {rerun:?}");
            let invalid: Vec<i64> = post_data
                .destination()
                .await?
                .fetch_all(format!(
                    "SELECT count(*)::bigint FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
                     WHERE c.relnamespace = '{schema}'::regnamespace AND NOT i.indisvalid"
                ))
                .await?;
            assert_eq!(invalid, [0]);
            assert_eq!(post_data.index_oids(&indexes).await?, before);
            Ok(())
        },
    )
    .await
}
