use crate::backend::server::{ClientLinkRequest, ClientLinkResult};

use super::Guard;
use std::ops::{Deref, DerefMut};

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
}

impl LinkedServer {
    /// Link server to client. This is idempotent.
    pub(super) async fn link_client(
        &mut self,
        request: ClientLinkRequest<'_>,
    ) -> Result<ClientLinkResult, super::Error> {
        if self.linked {
            return Ok(ClientLinkResult::default());
        }

        let result = self.server.link_client(request).await?;

        self.linked = true;

        Ok(result)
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
    use crate::{
        backend::Pool,
        net::{FrontendPid, Parameter},
        parameters::{ParameterStore, Parameters},
    };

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
            };

            TestLinkedServer {
                pool,
                server: Some(server),
            }
        }
    }

    #[tokio::test]
    async fn test_link_client_idempotent() {
        let mut link = TestLinkedServer::new(0).await;

        let params = Parameters::from(vec![Parameter::from((
            "application_name".to_string(),
            "test_link_client_idempotent".to_string(),
        ))]);
        let params = ParameterStore::new(params);
        let request = ClientLinkRequest::new(FrontendPid::new(), &params);

        let linked = link.link_client(request).await.unwrap();

        assert_eq!(linked.executed_stmts, 1);
        assert!(linked.lsn.is_none());

        let linked = link.link_client(request).await.unwrap();

        assert_eq!(linked.executed_stmts, 0);
        assert!(linked.lsn.is_none());
    }
}
