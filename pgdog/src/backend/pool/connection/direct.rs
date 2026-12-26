use crate::{
    backend::server::{ClientLinkRequest, ClientLinkResult},
    frontend::BufferedQuery,
};
use std::ops::{Deref, DerefMut};

use super::*;

/// Direct-to-shard (single server) connection binding.
#[derive(Debug)]
pub(crate) struct DirectBinding {
    // Postgres server connection.
    pub(super) server: LinkedServer,
    // Transaction start statement. Used for upgrades to `MultiShard` binding,
    // making it start a transaction on newly connected servers.
    pub(super) transaction_stmt: Option<BufferedQuery>,
    // Read/write intent.
    pub(super) is_read: bool,
}

impl DirectBinding {
    /// Create new direct-to-shard binding.
    pub(super) fn new(
        server: Guard,
        shard: usize,
        transaction_stmt: Option<BufferedQuery>,
        is_read: bool,
    ) -> Self {
        Self {
            server: LinkedServer {
                server,
                shard,
                linked: false,
            },
            transaction_stmt,
            is_read,
        }
    }

    /// Link client to server. This is idempotent.
    pub(super) async fn link_client(
        &mut self,
        request: ClientLinkRequest<'_>,
    ) -> Result<ClientLinkResult, Error> {
        let request = request.with_transaction_start(self.transaction_stmt.as_deref());
        self.server.link_client(request).await
    }
}

impl Deref for DirectBinding {
    type Target = LinkedServer;

    fn deref(&self) -> &Self::Target {
        &self.server
    }
}

impl DerefMut for DirectBinding {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.server
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::linked_server::test::TestLinkedServer;
    use super::*;
    use crate::{net::FrontendPid, parameters::ParameterStore};

    pub(crate) struct TestDirectBinding {
        pub(crate) binding: Option<DirectBinding>,
        #[allow(unused)] // For its `Drop` trait.
        link: TestLinkedServer,
    }

    impl TestDirectBinding {
        pub(crate) async fn new(in_transaction: bool, shard: usize) -> Self {
            let mut link = TestLinkedServer::new(shard).await;
            let server = link.server.take().unwrap();

            let binding = DirectBinding {
                server,
                transaction_stmt: if in_transaction {
                    Some(BufferedQuery::Query(Query::new("BEGIN")))
                } else {
                    None
                },
                is_read: false,
            };

            Self {
                binding: Some(binding),
                link,
            }
        }
    }

    #[tokio::test]
    async fn test_link() {
        let mut binding = TestDirectBinding::new(true, 0)
            .await
            .binding
            .take()
            .unwrap();

        let params = ParameterStore::default();
        let request = ClientLinkRequest::new(FrontendPid::new(), &params);
        let result = binding.link_client(request).await.unwrap();

        assert_eq!(result.executed_stmts, 1, "only BEGIN is executed");
        assert!(result.lsn.is_none());
        assert!(binding.server.in_transaction());
        assert!(binding.server.in_sync());
    }
}
