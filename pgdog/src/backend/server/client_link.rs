use crate::{backend::server::sync_state::ClientServerSyncState, frontend::router::Route};

use super::*;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ClientLinkRequest<'a> {
    pub(crate) id: FrontendPid,
    pub(crate) params: &'a ParameterStore,
    pub(crate) transaction_start: Option<&'a str>,
    pub(crate) record_lsn: bool,
}

impl<'a> ClientLinkRequest<'a> {
    pub(crate) fn new(id: FrontendPid, params: &'a ParameterStore) -> Self {
        Self {
            id,
            params,
            transaction_start: None,
            record_lsn: false,
        }
    }

    pub(crate) fn update_from_route(mut self, route: &Route) -> Self {
        self.record_lsn = route.transaction_marker.is_some();
        self
    }

    /// Use the binding's buffered transaction when the request has no explicit start.
    pub(crate) fn with_transaction_start(mut self, transaction_start: Option<&'a str>) -> Self {
        self.transaction_start = self.transaction_start.or(transaction_start);
        self
    }

    /// Generate queries for client/server synchronization.
    fn calculate_sync(&self, server_params: &ParameterStore) -> ClientServerSyncState<'_> {
        let mut queries = vec![];

        let sync = server_params.sync(self.params);
        let transaction_sync = sync.transaction_sync();

        if !sync.is_empty() {
            queries.extend(sync.queries_iter().map(|query| query.clone()));
        }

        if let Some(transaction_start) = self.transaction_start {
            queries.push(Query::new(transaction_start));
        }

        // This is executing after `BEGIN`.
        // If `BEGIN` fails, all subsequent queries will fail too,
        // so it's safe to send this all together.
        if self.transaction_start.is_some() {
            queries.extend(transaction_sync);
        }

        let set_multi = self.params.set_multi_queries();

        if !set_multi.is_empty() {
            // TODO(lev): This assumes all set multi statements are sent using the simple protocol.
            queries.extend(set_multi.into_iter().map(|query| Query::new(query.query())));
        }

        if self.record_lsn {
            queries.push(Query::new("SELECT pg_current_wal_lsn()"));
        }

        ClientServerSyncState { queries, sync }
    }

    pub(super) async fn execute(&self, server: &mut Server) -> Result<ClientLinkResult, Error> {
        server.stats.link_client(self, &server.client_params);

        let state = self.calculate_sync(&server.client_params);
        server.mark_dirty(state.is_dirty());

        let messages = match server.execute_batch(state.queries()).await {
            Ok(messages) => messages,
            Err(err) => {
                if !server.error() {
                    server.force_close();
                }

                return Err(err);
            }
        };

        let result = ClientLinkResult::parse(&messages)?;

        // Sync completed successfully.
        server.client_params.sync_complete(state.sync);

        // Executing `SET` will trigger the server to send `ParameterStatus` for some of them,
        // which will not be relevant for clients syncing params.
        server.changed_params.clear();

        // The server synced successfully, so we disarm the Guard cleanup routine.
        server.mark_dirty(false);

        Ok(result)
    }
}
