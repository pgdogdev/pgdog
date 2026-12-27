use std::future::poll_fn;
use std::pin::pin;
use std::slice::{Iter, IterMut};
use std::task::Poll;
use std::time::Duration;

use futures::future::{join_all, try_join_all};

use crate::backend::{
    Error,
    server::{ClientLinkRequest, ClientLinkResult},
};
use crate::frontend::client::query_engine::{
    TwoPcPhase, TwoPcTransaction, statement::phase_control,
};
use crate::frontend::{
    BufferedQuery, ClientRequest,
    router::{CopyRow, Route, parser::Shard},
};
use crate::net::{Bind, Message, ProtocolMessage};
use crate::util::safe_sleep;

use super::{
    super::{Guard, LinkedServer, buffer::having::HavingInputs},
    MultiShard,
    describe::describe_portals,
};

/// Handle talking to multiple servers for cross-shard queries.
#[derive(Debug)]
pub(crate) struct MultiBinding {
    // Actual server connections.
    pub(super) servers: Vec<LinkedServer>,
    // Handle all the cross-shard complexity: aggregates, sorting, deduping server messages, etc.
    pub(super) state: Box<MultiShard>,
    // Transaction statement, e.g., `BEGIN`, `BEGIN READ ONLY`, etc.
    pub(in crate::backend::pool::connection) transaction_stmt: Option<BufferedQuery>,
    // Is the transaction read-only (replicas) or write (primary)?
    pub(in crate::backend::pool::connection) is_read: bool,
    pub(super) pending_error: Option<Error>,
}

impl MultiBinding {
    /// Iterate over the connected servers.
    pub(crate) fn iter(&self) -> Iter<'_, LinkedServer> {
        self.servers.iter()
    }

    /// Mutably iterate over the connected servers.
    pub(crate) fn iter_mut(&mut self) -> IterMut<'_, LinkedServer> {
        self.servers.iter_mut()
    }

    /// Returns true when binding is not connected to any servers.
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of connected servers.
    pub(crate) fn len(&self) -> usize {
        self.servers.len()
    }

    /// Sort servers in shard number order.
    pub(super) fn sort(&mut self) {
        self.servers.sort_by_key(|server| server.shard);
    }

    /// Get currently connected shard numbers for this multi-shard binding.
    pub(crate) fn connected_shards(&self) -> impl Iterator<Item = usize> + Clone {
        self.servers.iter().map(|server| server.shard)
    }

    /// Create new multi-shard binding.
    ///
    /// # Arguments
    ///
    /// - `servers`: Postgres connections.
    /// - `shard_indices: Which server is which shard.
    /// - `route`: Statement execution plan.
    /// - `transaction_stmt`: `BEGIN`, `BEGIN READ ONLY`, etc.
    /// - `is_read`: Are we reading from a replica or writing to a primary?
    ///
    pub(crate) fn new(
        servers: Vec<Guard>,
        shard_indices: Vec<usize>,
        route: &Route,
        transaction_stmt: Option<BufferedQuery>,
        is_read: bool,
    ) -> Self {
        debug_assert_eq!(servers.len(), shard_indices.len());

        Self {
            state: Box::new(MultiShard::new(servers.len(), route)),
            servers: servers
                .into_iter()
                .zip(shard_indices)
                .map(|(server, shard)| LinkedServer {
                    server,
                    shard,
                    linked: false,
                })
                .collect(),
            transaction_stmt,
            is_read,
            pending_error: None,
        }
    }

    /// Given the execution plan in `route` and the total number of configured `shards`,
    /// do we have all the necessary connections to serve this request?
    pub(crate) fn required_shards_connected(&self, route: &Route, shards: usize) -> bool {
        match route.shard() {
            Shard::Direct(shard) => self
                .servers
                .iter()
                .find(|server| server.shard == *shard)
                .is_some(),
            Shard::All => self.servers.len() == shards,
            Shard::Multi(shards) => shards
                .iter()
                .all(|shard| self.servers.iter().any(|server| server.shard == *shard)),
        }
    }

    /// Idempotently link the client to the connected servers. This sycnrhonizes parameters and
    /// starts a transaction on each server, if necessary.
    ///
    /// Each server is handled in parallel, so this is quick.
    ///
    pub(crate) async fn link_client(
        &mut self,
        request: ClientLinkRequest<'_>,
    ) -> Result<ClientLinkResult, Error> {
        let request = request.with_transaction_start(self.transaction_stmt.as_deref());

        let futures = self
            .servers
            .iter_mut()
            .filter(|server| !server.linked)
            .map(|server| server.link_client(request));
        let mut result = ClientLinkResult::default();
        for shard in join_all(futures).await {
            let shard = shard?;
            result.executed_stmts = result.executed_stmts.max(shard.executed_stmts);
        }

        Ok(result)
    }

    /// Reset cross-shard state after a query finished executing.
    fn query_complete(&mut self) {
        self.state.query_complete();
    }

    pub(in crate::backend::pool::connection) fn take_having_inputs(
        &mut self,
    ) -> Option<HavingInputs> {
        self.state.take_having_inputs()
    }

    /// Handle a [`Bind`] message received from the client. In cross-shard
    /// pipelines, we need to make sure we track these to know which parameters
    /// to decode for a given statement.
    pub(in crate::backend::pool::connection) fn bind(&mut self, bind: &Bind) {
        self.state.push_bind(bind);
    }

    /// See `Connection::set_binds`.
    pub(in crate::backend::pool::connection) fn set_binds<'a>(
        &mut self,
        binds: impl Iterator<Item = &'a Bind>,
    ) {
        self.state.set_binds(binds);
    }

    /// Indicates that the backend(s) have more messages for the client
    /// so it should continue to pull them from the connection (until this returns false).
    pub(in crate::backend::pool::connection) fn has_more_messages(&self) -> bool {
        self.state.has_more_messages()
            || self.servers.iter().any(|server| server.has_more_messages())
            || self.pending_error.is_some()
    }

    async fn drain_pending(&mut self) -> Result<(), Error> {
        let futures = self.servers.iter_mut().map(|server| server.drain_pending());
        try_join_all(futures).await?;
        Ok(())
    }

    /// End transaction on all shards concurrently.
    pub(in crate::backend::pool::connection) async fn end_transaction(
        &mut self,
        rollback: bool,
    ) -> Result<(), Error> {
        let futures = self
            .servers
            .iter_mut()
            .map(|server| server.end_transaction(false, rollback))
            .collect::<Vec<_>>();

        for future in join_all(futures).await {
            future?;
        }

        Ok(())
    }

    /// Read 1 message from one of the shards, in the right order.
    ///
    /// This handles everything, incl. sorting, aggregation, etc. When no server
    /// owes a response, wait for a message any server sends without a request,
    /// e.g., a FATAL error before Postgres closes the connection.
    pub(crate) async fn read(&mut self) -> Result<Message, Error> {
        loop {
            // If we couldn't calculate some kind of cross-shard response,
            // e.g., the aggregate the user requested is not supported,
            // we drain the servers, abort the request, and return the error.
            if self.pending_error.is_some() {
                self.drain_pending().await?;
                if let Some(err) = self.pending_error.take() {
                    return Err(err);
                }
            }

            // Return all sorted data rows if any.
            if let Some(message) = self.state.get_server_message() {
                return Ok(message);
            }

            let mut read = false;

            for server in &mut self.servers {
                if !server.has_more_messages() {
                    continue;
                }

                let message = server.read().await?;
                read = true;

                match self.state.handle_server_message(message) {
                    Ok(message) => {
                        if let Some(message) = message {
                            return Ok(message);
                        }
                    }
                    Err(err) => {
                        if err.is_unsupported() {
                            self.pending_error = Some(err.into());
                            break;
                        } else {
                            return Err(err.into());
                        }
                    }
                }
            }

            if !read {
                break;
            }
        }

        self.query_complete();

        self.read_any().await
    }

    async fn read_any(&mut self) -> Result<Message, Error> {
        if self.servers.is_empty() {
            loop {
                safe_sleep(Duration::MAX).await;
            }
        }

        poll_fn(|cx| {
            for server in self.servers.iter_mut() {
                if let Poll::Ready(message) = pin!(server.read()).poll(cx) {
                    return Poll::Ready(message);
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Send client request to the shard(s) it should go to.
    pub(crate) async fn send(&mut self, client_request: &ClientRequest) -> Result<(), Error> {
        let route = client_request.route();
        let shards_sent = match route.shard() {
            Shard::Direct(_) => 1,
            Shard::Multi(shards) => shards.len(),
            Shard::All => self.servers.len(),
        };

        // We decode the rows we merge, so we need their columns.
        let described = MultiShard::buffers(shards_sent, route)
            .then(|| describe_portals(client_request))
            .flatten();
        let request = described
            .as_ref()
            .map_or(client_request, |(request, _)| request);

        let mut futures = Vec::new();

        for server in self.servers.iter_mut() {
            // Map positional index to actual shard number.
            // When only a subset of shards is connected (Shard::Multi binding),
            // positional indices don't match actual shard numbers.
            let shard = server.shard;
            let send = match route.shard() {
                Shard::Direct(s) => *s == shard,
                Shard::Multi(shards) => shards.contains(&shard),
                Shard::All => true,
            };

            if send {
                futures.push(server.send(request));
            }
        }

        let results = join_all(futures).await;

        for result in results {
            result?;
        }

        // For Sync-only requests, update shards count but don't reset counters.
        // Sync needs correct shards for ReadyForQuery counting, but we must
        // preserve buffered CommandComplete from previous queries.
        if client_request.is_sync_only() {
            self.state.update_shards(shards_sent);
        } else {
            self.state.update(shards_sent, route);
            if let Some((_, describes)) = described {
                self.state.set_describes(describes);
            }
        }

        Ok(())
    }

    /// Send a message the reply for which we will ignore to the shard(s) it needs to go to.
    pub(crate) async fn send_ignore(
        &mut self,
        message: &ProtocolMessage,
        route: &Route,
    ) -> Result<(), Error> {
        if self.servers.is_empty() {
            return Ok(());
        }

        let mut futures = Vec::new();
        for server in self.servers.iter_mut() {
            let shard = server.shard;
            let send = match route.shard() {
                Shard::Direct(s) => *s == shard,
                Shard::Multi(shards) => shards.contains(&shard),
                Shard::All => true,
            };
            if send {
                futures.push(server.send_ignore(message));
            }
        }
        let results = join_all(futures).await;

        for result in results {
            result?;
        }

        Ok(())
    }

    /// Send COPY rows to all shards.
    pub(crate) async fn send_copy(&mut self, rows: Vec<CopyRow>) -> Result<(), Error> {
        for row in rows {
            for server in self.servers.iter_mut() {
                let shard = server.shard;
                match row.shard() {
                    Shard::Direct(row_shard) => {
                        if shard == *row_shard {
                            server
                                .send_one(&ProtocolMessage::from(row.message()))
                                .await?;
                        }
                    }

                    Shard::All => {
                        server
                            .send_one(&ProtocolMessage::from(row.message()))
                            .await?;
                    }

                    Shard::Multi(multi) => {
                        if multi.contains(&shard) {
                            server
                                .send_one(&ProtocolMessage::from(row.message()))
                                .await?;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Execute a 2pc exchange on all shards, given the 2pc transaction phase.
    pub(crate) async fn two_pc(
        &mut self,
        transaction: TwoPcTransaction,
        phase: TwoPcPhase,
        ignore_missing: bool,
    ) -> Result<(), Error> {
        let mut futures = Vec::new();
        for (idx, server) in self.servers.iter_mut().enumerate() {
            let query = phase_control(transaction, server.shard, phase);
            futures.push(async move {
                server.execute_checked(query).await?;
                Ok(idx)
            });
        }

        let results = join_all(futures).await;

        for result in results.into_iter() {
            match result {
                Err(Error::ExecutionError(err)) => {
                    if !(ignore_missing && err.code == "42704") {
                        return Err(Error::ExecutionError(err));
                    }
                }
                Err(err) => return Err(err),
                Ok(idx) => {
                    if phase == TwoPcPhase::Phase2 {
                        self.servers[idx].stats_mut().transaction_2pc();
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod test {
    use std::ops::{Deref, DerefMut};

    use tokio::time::timeout;

    use crate::frontend::router::parser::ShardWithPriority;
    use crate::net::{FrontendPid, Parameter, Protocol, Query};
    use crate::parameters::{ParameterStore, Parameters};

    use super::super::super::linked_server::test::TestLinkedServer;
    use super::super::test::having_route;
    use super::*;

    pub(crate) struct TestMultiBinding {
        pub(crate) binding: MultiBinding,
        #[allow(unused)] // For the `Drop` trait.
        links: Vec<TestLinkedServer>,
    }

    impl Deref for TestMultiBinding {
        type Target = MultiBinding;

        fn deref(&self) -> &Self::Target {
            &self.binding
        }
    }

    impl DerefMut for TestMultiBinding {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.binding
        }
    }

    impl TestMultiBinding {
        pub(crate) async fn new(shards: usize, is_read: bool, in_transaction: bool) -> Self {
            let mut links = vec![];

            for shard in 0..shards {
                let link = TestLinkedServer::new(shard).await;
                links.push(link);
            }

            let servers = links
                .iter_mut()
                .map(|link| link.server.take().unwrap())
                .collect();

            let route = if is_read {
                Route::read(ShardWithPriority::new_table(Shard::All))
            } else {
                Route::write(ShardWithPriority::new_table(Shard::All))
            };

            let binding = MultiBinding {
                servers,
                state: MultiShard::new(shards, &route).boxed(),
                transaction_stmt: if in_transaction {
                    Some(BufferedQuery::Query(Query::new("BEGIN")))
                } else {
                    None
                },
                is_read,
                pending_error: None,
            };

            Self { binding, links }
        }
    }

    #[tokio::test]
    async fn test_multi_binding() {
        let mut binding = TestMultiBinding::new(5, false, true).await;

        assert!(
            binding
                .servers
                .iter()
                .all(|server| !server.in_transaction()),
            "creating a binding does not start transaction"
        );

        assert_eq!(
            vec![0, 1, 2, 3, 4],
            binding.connected_shards().collect::<Vec<_>>(),
        );

        let params = Parameters::from(vec![Parameter::from((
            "application_name".to_string(),
            "test_multi_binding".to_string(),
        ))]);
        let params = ParameterStore::new(params);
        let request = ClientLinkRequest::new(FrontendPid::new(), &params);

        let result = binding.link_client(request).await.unwrap();
        assert_eq!(
            result.executed_stmts, 2,
            "each shard executes SET application_name and BEGIN"
        );
        assert!(
            binding.servers.iter().all(|server| server.in_transaction()),
            "link_client starts transaction"
        );
        assert!(
            binding.servers.iter().all(|server| server.in_sync()),
            "link_client leaves all servers in-sync"
        );
        let result = binding.link_client(request).await.unwrap();
        assert_eq!(result.executed_stmts, 0, "link_client is idempotent");

        assert!(
            binding.required_shards_connected(
                &Route::read(ShardWithPriority::new_table(Shard::All)),
                5
            ),
            "cross-shard query has coverage"
        );

        assert!(
            !binding.required_shards_connected(
                &Route::read(ShardWithPriority::new_table(Shard::All)),
                6
            ),
            "cross-shard query with more shards does not have coverage"
        );

        for shard in 0..5 {
            assert!(
                binding.required_shards_connected(
                    &Route::read(ShardWithPriority::new_table(Shard::Direct(shard))),
                    5
                ),
                "direct-to-shard has coverage"
            );
        }

        assert!(
            !binding.required_shards_connected(
                &Route::read(ShardWithPriority::new_table(Shard::Direct(5))),
                5
            ),
            "direct-to-shard with less shards does not have coverage"
        );
    }

    #[tokio::test]
    async fn test_read_returns_unsupported_error_after_cancelled_drain() {
        let mut binding = TestMultiBinding::new(2, true, false).await;
        let mut request = ClientRequest::from(vec![
            Query::new(
                "SELECT 1::bigint AS customer_id, 2::bigint AS count, 3::bigint AS __pgdog_having_0",
            )
            .into(),
            Query::new("SELECT pg_sleep(1)").into(),
        ]);
        request.route = Some(having_route("__pgdog_missing"));
        binding.send(&request).await.unwrap();

        assert_eq!(binding.read().await.unwrap().code(), 'T');

        let cancelled = timeout(Duration::from_millis(200), binding.read()).await;
        assert!(
            cancelled.is_err(),
            "the drain must wait for pg_sleep: {cancelled:?}"
        );
        assert!(binding.has_more_messages());

        let result = timeout(Duration::from_secs(5), binding.read())
            .await
            .expect("the drain must finish");
        assert!(
            matches!(&result, Err(Error::MultiShard(err)) if err.is_unsupported()),
            "{result:?}"
        );
        assert!(!binding.has_more_messages());
    }
}
