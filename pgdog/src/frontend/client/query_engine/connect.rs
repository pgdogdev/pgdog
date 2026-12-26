use futures::poll;
use std::pin::pin;
use std::task::Poll;

use tokio::time::Instant;
use tracing::error;

use crate::{
    backend::{pool::lb::transaction_marker, server::ClientLinkRequest},
    util::safe_timeout_from,
};

use super::*;

impl QueryEngine {
    /// Connect to backend, if necessary.
    ///
    /// Return true if connected, false otherwise.
    ///
    /// # Arguments
    ///
    /// - context: Query engine context.
    /// - connect_route: Override which route to use for connecting to backend(s).
    ///   Used to connect to all shards for an explicit cross-shard transaction
    ///   started with `BEGIN`.
    ///
    pub(super) async fn connect(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        connect_route: &Route,
    ) -> Result<bool, Error> {
        if self.backend.required_shards_connected(connect_route)? {
            self.debug_connected(connect_route, true);
            return Ok(true);
        }

        // Pass through the cluster's `read_only` flag (propagated from `User.read_only`)
        // to determine if we should exclude the primary from being allowed to read.
        let read_only = self.backend.cluster()?.read_only();
        let request = LbRequest::new(context.id, connect_route, read_only, context.query_start);

        self.stats.waiting(request.created_at);
        self.comms.update_stats(self.stats);

        // If the pool hands out a connection right away, we reuse the start of the request.
        // We only read the clock if the checkout waited.
        let (connect_result, connected_at) = {
            let mut connect = pin!(self.backend.connect(&request, connect_route));

            match poll!(connect.as_mut()) {
                Poll::Ready(connect_result) => (connect_result, request.created_at),
                Poll::Pending => (connect.await, Instant::now()),
            }
        };

        let connected = match connect_result {
            Ok(_) => {
                self.stats.connected(connected_at);
                context.query_start = connected_at;
                self.debug_connected(connect_route, false);

                let query_timeout = context.timeouts.query_timeout(&self.stats.state);
                let link_request = ClientLinkRequest::new(context.id, context.params)
                    .update_from_route(connect_route);

                // We may need to sync params with the server and that reads from the socket.
                let result = safe_timeout_from(
                    connected_at,
                    query_timeout,
                    self.backend.link_client(link_request),
                )
                .await??;

                // If we requested the current transaction LSN
                // from the servers, record the result in the global
                // transaction markers.
                if let Some(ref marker) = connect_route.transaction_marker
                    && let Some(lsn) = result.lsn
                {
                    transaction_marker::MARKERS
                        .record_marker(marker, lsn)
                        .await?;
                }

                true
            }

            Err(err) => {
                self.stats.error();
                let can_recover = self
                    .backend
                    .cluster()
                    .map(|cluster| cluster.client_connection_recovery().can_recover())
                    .unwrap_or_default()
                    && !context.in_transaction();

                if err.no_server() && can_recover {
                    error!("{} [{:?}]", err, context.stream.peer_addr());

                    let error = ErrorResponse::from_err(&err);

                    self.hooks.on_engine_error(context, &error);

                    let bytes_sent = context
                        .stream
                        .error(error, context.in_transaction())
                        .await?;

                    self.stats.sent(bytes_sent);
                    self.backend.disconnect();
                    self.router.reset();
                } else {
                    return Err(err.into());
                }

                false
            }
        };

        self.comms.update_stats(self.stats);

        Ok(connected)
    }

    fn debug_connected(&self, route: &Route, connected: bool) {
        if let Ok(addr) = self.backend.addr() {
            debug!(
                "{} [{}] using route [{}] [{:.4}ms]",
                if connected {
                    "already connected to"
                } else {
                    "client paired with"
                },
                addr.into_iter()
                    .map(|a| a.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
                route,
                self.stats.wait_time.as_secs_f64() * 1000.0
            );
        }
    }
}
