use crate::frontend::router::parser::TransactionMarkers;
use crate::parameters::ParameterStore;
use crate::{frontend::ClientRequest, net::FrontendPid};

use super::{super::lb::TRANSACTION_MARKERS, Error, Guard, TransactionEnd, TransactionEndServer};
use std::{
    mem,
    ops::{Deref, DerefMut},
};

/// Postgres connection with link state,
/// allowing the calls to [`Self::link_client`] to be idempotent.
#[derive(Debug)]
pub(crate) struct LinkedServer {
    // Postgres connection.
    pub(super) server: Guard,
    // Shard number.
    pub(super) shard: usize,
    // Parameters were sync'ed.
    pub(super) linked: bool,
    // Transaction identifiers currently tracked on this connection.
    pub(super) transaction_markers: TransactionMarkers,
}

impl LinkedServer {
    /// Link server to client. This is idempotent.
    pub(super) async fn link_client(
        &mut self,
        id: FrontendPid,
        params: &ParameterStore,
        transaction_stmt: Option<&str>,
    ) -> Result<usize, Error> {
        if self.linked {
            return Ok(0);
        }

        let params = self
            .server
            .link_client(id, params, transaction_stmt)
            .await?;

        self.linked = true;

        Ok(params)
    }

    pub(super) async fn send(&mut self, client_request: &ClientRequest) -> Result<(), Error> {
        self.transaction_markers
            .check_and_save(client_request.route());
        self.server.send(client_request).await
    }

    pub(super) async fn end_transaction(
        &mut self,
        rollback: bool,
    ) -> Result<TransactionEnd, Error> {
        let mut end =
            TransactionEndServer::send(self, rollback, !self.transaction_markers.is_empty())
                .await?;
        let transaction_markers = mem::take(&mut self.transaction_markers);

        if let Some(lsn) = end.lsn.take() {
            let database_name = self.server.pool.addr().name.clone();
            let shard = self.shard;

            TRANSACTION_MARKERS
                .record_markers(
                    transaction_markers.iter().cloned(),
                    database_name,
                    shard,
                    lsn,
                )
                .await?;
        }

        Ok(end.into())
    }
}

impl Deref for LinkedServer {
    type Target = Guard;

    fn deref(&self) -> &Self::Target {
        &self.server
    }
}

impl DerefMut for LinkedServer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.server
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use crate::frontend::router::Route;
    use crate::{backend::Pool, net::Parameter, parameters::Parameters};
    use pgdog_util::SharedStr;

    pub(crate) struct TestLinkedServer {
        pub(crate) server: Option<LinkedServer>,
        pool: Pool,
    }

    impl Drop for TestLinkedServer {
        fn drop(&mut self) {
            self.pool.shutdown();
        }
    }

    impl Deref for TestLinkedServer {
        type Target = LinkedServer;

        fn deref(&self) -> &Self::Target {
            self.server.as_ref().unwrap()
        }
    }

    impl DerefMut for TestLinkedServer {
        fn deref_mut(&mut self) -> &mut Self::Target {
            self.server.as_mut().unwrap()
        }
    }

    impl TestLinkedServer {
        pub(crate) async fn new(shard: usize) -> TestLinkedServer {
            let pool = Pool::new_test();
            pool.launch();

            let server = pool.get_test().await.unwrap();

            let server = LinkedServer {
                server,
                shard,
                linked: false,
                transaction_markers: Default::default(),
            };

            TestLinkedServer {
                pool,
                server: Some(server),
            }
        }
    }

    async fn begin_with_markers(markers: &[SharedStr]) -> Result<TestLinkedServer, Error> {
        let mut link = TestLinkedServer::new(1).await;
        link.execute("BEGIN; SELECT 1").await?;
        for marker in markers {
            assert!(
                TRANSACTION_MARKERS
                    .marked(marker, &link.pool.addr().name, link.shard)
                    .is_none()
            );
        }
        let mut route = Route::default();
        route.transaction_marker = Some(markers.to_vec().into());
        link.transaction_markers.check_and_save(&route);
        Ok(link)
    }

    #[tokio::test]
    async fn test_commit_registers_and_clears_markers() -> Result<(), Error> {
        let markers = ["commit-user".into(), "commit-order".into()];
        let mut link = begin_with_markers(&markers).await?;

        let end = link.end_transaction(false).await?;
        assert!(end.error.is_none(), "{:?}", end.error);
        assert!(link.transaction_markers.is_empty());

        let db = &link.pool.addr().name;

        for marker in markers {
            let lsn = TRANSACTION_MARKERS
                .marked(&marker, db, link.shard)
                .expect("commit should register each marker");
            assert!(lsn.lsn > 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_rollback_clears_markers_without_registering_them() -> Result<(), Error> {
        let markers = ["rollback-user".into(), "rollback-order".into()];
        let mut link = begin_with_markers(&markers).await?;

        let end = link.end_transaction(true).await?;
        assert!(end.error.is_none(), "{:?}", end.error);
        assert!(link.transaction_markers.is_empty());

        for marker in &markers {
            assert_eq!(
                TRANSACTION_MARKERS.marked(marker, &link.pool.addr().name, link.shard),
                None
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_link_client_idempotent() {
        let mut link = TestLinkedServer::new(0).await;

        let pid = FrontendPid::new();
        let params = Parameters::from(vec![Parameter::from((
            "application_name".to_string(),
            "test_link_client_idempotent".to_string(),
        ))]);
        let params = ParameterStore::new(params);

        let linked = link.link_client(pid, &params, None).await.unwrap();

        assert_eq!(linked, 1);

        let linked = link.link_client(pid, &params, None).await.unwrap();

        assert_eq!(linked, 0);
    }
}
