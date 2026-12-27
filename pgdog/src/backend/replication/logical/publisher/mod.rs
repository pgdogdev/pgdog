pub(crate) mod non_identity_columns_presence;
pub(crate) use non_identity_columns_presence::*;

pub(crate) mod replication_slot;
pub(crate) use replication_slot::*;
pub(crate) mod copy;
pub(crate) mod cutover_policy;
pub(crate) mod queries;
pub(crate) mod replication_progress;
pub(crate) mod replication_stream;
pub(crate) mod resharding_replicas;
pub(crate) mod table;
pub(crate) use queries::*;
pub(crate) use resharding_replicas::*;
pub(crate) use table::*;

#[cfg(test)]
pub(crate) mod test {

    use crate::backend::{Server, server::test::test_replication_server};

    pub(crate) struct PublicationTest {
        pub(crate) server: Server,
        pub(crate) publication: String,
        pub(crate) tables: Vec<String>,
    }

    impl PublicationTest {
        pub(crate) async fn cleanup(&mut self) {
            let drop_publication = format!("DROP PUBLICATION IF EXISTS {}", self.publication);
            self.server.execute_checked(drop_publication).await.unwrap();

            for table in self.tables.iter().rev() {
                let drop_table = format!("DROP TABLE IF EXISTS {}", table);
                self.server.execute_checked(drop_table).await.unwrap();
            }
        }
    }

    pub(crate) async fn setup_publication() -> PublicationTest {
        let mut server = test_replication_server().await;

        server.execute_checked("CREATE TABLE IF NOT EXISTS publication_test_one (id BIGSERIAL PRIMARY KEY, email VARCHAR NOT NULL)").await.unwrap();
        server.execute_checked("CREATE TABLE IF NOT EXISTS publication_test_two (id BIGSERIAL PRIMARY KEY, fk_id BIGINT NOT NULL)").await.unwrap();

        for i in 0..25 {
            server
                .execute_checked(format!(
                    "INSERT INTO publication_test_one (email) VALUES ('test_{}@test.com')",
                    i
                ))
                .await
                .unwrap();

            server
                .execute_checked(format!(
                    "INSERT INTO publication_test_two (fk_id) VALUES ({})",
                    i
                ))
                .await
                .unwrap();
        }
        server
            .execute_checked("DROP PUBLICATION IF EXISTS publication_test")
            .await
            .unwrap();
        server.execute_checked("CREATE PUBLICATION publication_test FOR TABLE publication_test_one, publication_test_two").await.unwrap();

        PublicationTest {
            server,
            publication: "publication_test".into(),
            tables: vec!["publication_test_one".into(), "publication_test_two".into()],
        }
    }

    pub(crate) async fn setup_publication_tables(
        publication: &str,
        tables: &[&str],
    ) -> PublicationTest {
        let mut test = PublicationTest {
            server: test_replication_server().await,
            publication: publication.to_owned(),
            tables: tables.iter().map(|table| table.to_string()).collect(),
        };

        test.cleanup().await;

        for table in &test.tables {
            let create_table =
                format!("CREATE TABLE {} (id BIGINT PRIMARY KEY, value TEXT)", table);
            test.server.execute_checked(create_table).await.unwrap();
        }

        let create_publication = format!(
            "CREATE PUBLICATION {} FOR TABLE {}",
            test.publication,
            test.tables.join(", ")
        );
        test.server
            .execute_checked(create_publication)
            .await
            .unwrap();

        test
    }

    /// Test wrapper for setting up a publication table with a specific kind of
    /// identity column, if we wanted to test out how different types interact
    /// with our functionality.
    ///
    /// Also performs a 10,000 row INSERT, so we have some data to test with
    /// (e.g., how ctid ranges are generated)
    pub(crate) async fn setup_publication_table_with_data_type_identity_col(
        publication: &str,
        table: &str,
        data_type: &str,
    ) -> PublicationTest {
        let mut test = PublicationTest {
            server: test_replication_server().await,
            publication: publication.to_owned(),
            tables: vec![table.to_owned()],
        };

        test.cleanup().await;

        test.server
            .execute_checked(format!(
                "CREATE TABLE {} (id {data_type}, value TEXT)",
                table
            ))
            .await
            .unwrap();

        test.server
            .execute_checked(format!(
                "INSERT INTO {table} (value) SELECT 'some random text' FROM generate_series(1, 100000)"
            ))
            .await
            .unwrap();

        test.server
            .execute_checked(format!(
                "CREATE PUBLICATION {} FOR TABLE {}",
                test.publication,
                test.tables.join(", "),
            ))
            .await
            .unwrap();

        test
    }
}
