//! Server connection requested by a frontend.

use futures::future::try_join_all;
use tokio::select;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    admin::server::AdminServer,
    backend::{PubSubClient, pool, server::TransactionEndResult},
    config::PoolerMode,
    frontend::{
        BufferedQuery, ClientRequest, Router, SetParam,
        router::{CopyRow, Route, parser::Shard},
    },
    net::{Bind, Message, Parameters, Protocol, ProtocolMessage, Query},
    parameters::ADMIN_PARAMETERS,
};

use super::{
    super::{Error, pool::Guard},
    Address, Cluster, LbRequest,
};

use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
    time::Duration,
};

pub(crate) mod aggregate;
pub(crate) mod binding;
#[cfg(test)]
pub(crate) mod binding_test;
pub(crate) mod buffer;
pub(crate) mod cluster_connection;
pub(crate) mod connect_result;
pub(crate) mod direct;
pub(crate) mod linked_server;
pub(crate) mod mirror;
pub(crate) mod multi_shard;
pub(crate) mod transaction;

use aggregate::Aggregates;
use binding::Binding;
use cluster_connection::ClusterConnection;
pub(crate) use connect_result::ConnectResult;
pub(crate) use direct::DirectBinding;
pub(crate) use linked_server::LinkedServer;
pub(crate) use transaction::TransactionBinding;

use multi_shard::MultiBinding;

/// Wrapper around a server connection.
#[derive(Default, Debug)]
pub(crate) struct Connection {
    pub(super) binding: Binding,
    pub(super) cluster: ClusterConnection,
    pub_sub: PubSubClient,
}

impl Connection {
    /// Create new server connection handler.
    pub(crate) fn new(user: &str, database: &str, admin: bool) -> Result<Self, Error> {
        let mut conn = Self {
            binding: if admin {
                Binding::Admin(AdminServer::new())
            } else {
                Binding::NotConnected
            },
            cluster: ClusterConnection::new(user, database),
            pub_sub: PubSubClient::new(),
        };

        if !admin {
            conn.cluster.reload()?;
        }

        Ok(conn)
    }

    /// Start a transaction on this connection, if the connection is idle.
    pub(crate) fn start_transaction(
        &mut self,
        read_only: bool,
        transaction_stmt: BufferedQuery,
    ) -> Result<(), Error> {
        let rw_aggressive = self.cluster()?.read_write_strategy().is_aggressive();
        let cluster_read_only = self.cluster()?.read_only();

        match self.binding {
            Binding::NotConnected => {
                self.binding = Binding::Transaction(TransactionBinding {
                    is_read: if read_only {
                        // BEGIN READ ONLY
                        Some(true)
                    } else if rw_aggressive {
                        // Let the first statement decide.
                        None
                    } else if !cluster_read_only {
                        // BEGIN = write
                        Some(false)
                    } else {
                        // FIXME(lev): We know that the cluster is read-only, so we
                        // can make this call here, but we don't since the parser will do this for
                        // us once it processes the next statement. This is dumb, we should just do this here.
                        None
                    },
                    transaction_stmt: Some(transaction_stmt),
                });
            }

            // Record that we are inside a transaction now
            // even though we were already connected. This is necessary for pinned connections,
            // i.e., advisory locks, so a transaction can be started on any newly added shards
            // in the _next_ query (not this one).
            //
            // The query engine will start the transaction on any currently connected shards.
            Binding::Direct(ref mut direct) => {
                direct.transaction_stmt = Some(transaction_stmt);
            }

            Binding::MultiShard(ref mut multi) => {
                multi.transaction_stmt = Some(transaction_stmt);
            }

            _ => (),
        }

        Ok(())
    }

    /// When a transaction is finished, remove the transaction statement,
    /// so connections in session mode don't double-start a transaction again.
    ///
    /// TODO(lev): Refactor the binding into an enum for Session and Transaction mode,
    /// so this doesn't leak.
    pub(crate) fn transaction_ended(&mut self) {
        match self.binding {
            Binding::Transaction(_) => {
                self.binding = Binding::NotConnected;
            }

            Binding::Direct(ref mut direct) => direct.transaction_stmt = None,
            Binding::MultiShard(ref mut multi) => multi.transaction_stmt = None,
            _ => (),
        }
    }

    /// Finish the transaction on all shards. This will either COMMIT
    /// or ROLLBACK, depending on input, and will collect the last visibile LSN
    /// for the connection. The latter can be used as a watermark for detecting replica lag.
    pub(crate) async fn end_transaction(
        &mut self,
        record_lsn: bool,
        rollback: bool,
    ) -> Result<TransactionEndResult, Error> {
        Ok(match self.binding {
            Binding::Direct(ref mut direct) => direct.end_transaction(record_lsn, rollback).await?,
            Binding::MultiShard(ref mut multi) => {
                multi.end_transaction(rollback).await?;
                // TODO: Shards will have different LSNs, and they don't
                // have any meanining between each other. We need a global
                // LSN for all shards to enforce read-after-write guarantees
                // on multi-shard transactions.
                Default::default()
            }
            _ => Default::default(),
        })
    }

    /// The connection is inside a buffered transaction, i.e.,
    /// we captured a `BEGIN` but haven't connected to a shard yet.
    pub(crate) fn in_buffered_transaction(&self) -> bool {
        matches!(self.binding, Binding::Transaction(_))
    }

    /// Create a server connection if one doesn't exist already.
    pub(crate) async fn connect(
        &mut self,
        request: &LbRequest<'_>,
        route: &Route,
    ) -> Result<ConnectResult, Error> {
        self.ensure_connected(request, route).await
    }

    /// Check that we are connected to all required shards to serve this route.
    pub(crate) fn required_shards_connected(&self, route: &Route) -> Result<bool, Error> {
        Ok(match self.binding {
            Binding::NotConnected | Binding::Transaction(_) => false,
            Binding::MultiShard(ref servers) => {
                servers.required_shards_connected(route, self.cluster()?.shards().len())
            }
            Binding::Direct(ref shard) => {
                matches!(route.shard(), Shard::Direct(s) if shard.shard == *s)
            }
            Binding::Admin(_) => true,
        })
    }

    /// Make sure we have all required shard connections to serve the request.
    async fn ensure_connected(
        &mut self,
        request: &LbRequest<'_>,
        route: &Route,
    ) -> Result<ConnectResult, Error> {
        if matches!(
            self.binding,
            Binding::NotConnected | Binding::Transaction(_)
        ) {
            self.connect_internal(request, route).await
        } else {
            use multi_shard::MultiShardUpgrade;
            MultiShardUpgrade::new(self).upgrade(request, route).await
        }
    }

    /// Send client request to mirrors.
    pub(crate) fn mirror(&mut self, buffer: &crate::frontend::ClientRequest) {
        for mirror in self.cluster.mirrors() {
            mirror.send(buffer);
        }
    }

    /// Tell mirrors to flush buffered transaction.
    pub(crate) fn mirror_flush(&mut self) {
        for mirror in self.cluster.mirrors() {
            mirror.flush();
        }
    }

    /// Remove transaction from mirrors buffers.
    pub(crate) fn mirror_clear(&mut self) {
        for mirror in self.cluster.mirrors() {
            mirror.clear();
        }
    }

    /// Try to get a connection for the given route.
    async fn connect_internal(
        &mut self,
        request: &LbRequest<'_>,
        route: &Route,
    ) -> Result<ConnectResult, Error> {
        // Start a transaction on the server(s) if client started one.
        let (is_read, transaction_stmt) =
            if let Binding::Transaction(ref mut transaction) = self.binding {
                (transaction.is_read, transaction.transaction_stmt.take())
            } else {
                (None, None)
            };

        // `read_write_split = "aggressive"` lets the first statement
        // inside a transaction decide if it's a read or a write; we haven't
        // connected to Postgres yet, so we can still make this call.
        let is_read = is_read.unwrap_or(route.is_read());

        if let Shard::Direct(shard) = route.shard() {
            let server = match self.cluster.get_conn(request, *shard, is_read).await {
                Ok(server) => server,
                Err(err) => {
                    if let Binding::Transaction(ref mut transaction) = self.binding {
                        transaction.transaction_stmt = transaction_stmt;
                    }
                    return Err(err);
                }
            };

            self.binding = Binding::Direct(DirectBinding::new(
                server,
                *shard,
                transaction_stmt,
                is_read,
            ));
        } else {
            // TODO(lev): Shard::Multi intentionally ignored because it's stupid
            // and we should remove it.
            let (shards, shard_indices) = match self
                .cluster
                .get_conns(request, route.shard(), is_read)
                .await
            {
                Ok((shards, shard_indices)) => (shards, shard_indices),
                Err(err) => {
                    if let Binding::Transaction(ref mut transaction) = self.binding {
                        transaction.transaction_stmt = transaction_stmt;
                    }

                    return Err(err);
                }
            };

            self.binding = Binding::MultiShard(MultiBinding::new(
                shards,
                shard_indices,
                route,
                transaction_stmt,
                is_read,
            ));
        }

        Ok(ConnectResult::new(is_read))
    }

    /// Get server parameters.
    pub(crate) async fn parameters(
        &mut self,
        request: &LbRequest<'_>,
    ) -> Result<Arc<Parameters>, Error> {
        if matches!(self.binding, Binding::Admin(_)) {
            return Ok(ADMIN_PARAMETERS.clone());
        }

        match self.try_parameters(request).await {
            Ok(params) => Ok(params),
            // Configuration reload may have left the old pools offline before
            // the new ones were swapped in. Wait for the reload to settle and
            // retry once against the refreshed cluster.
            Err(Error::Pool(pool::Error::AllReplicasDown)) => {
                self.safe_reload().await?;
                self.try_parameters(request).await
            }
            Err(err) => Err(err),
        }
    }

    async fn try_parameters(&self, request: &LbRequest<'_>) -> Result<Arc<Parameters>, Error> {
        // Get params from the first database that answers.
        // Parameters are cached on the pool.
        for shard in self.cluster()?.shards() {
            if let Ok(params) = shard.params(request).await {
                return Ok(Arc::clone(params));
            }
        }
        Err(Error::Pool(pool::Error::AllReplicasDown))
    }

    /// Read a message from the server connection or a pub/sub channel.
    ///
    /// Only await this future inside a `select!`. One of the conditions
    /// suspends this loop indefinitely and expects another `select!` branch
    /// to cancel it.
    ///
    pub(crate) async fn read(&mut self) -> Result<Message, Error> {
        select! {
            // If we're listening on a NOTIFY channel, wait for a message, and if
            // one is available, then we return it here.
            notification = self.pub_sub.recv(), if self.pub_sub.is_listening() => {
                Ok(notification.ok_or_else(|| Error::ProtocolOutOfSync)?.message())
            }

            // This is cancel-safe.
            message = self.binding.read() => {
                message
            }
        }
    }

    /// Subscribe to a channel.
    pub(crate) async fn listen(&mut self, channel: &str, shard: Shard) -> Result<(), Error> {
        let num = match shard {
            Shard::Direct(shard) => shard,
            _ => return Err(Error::ProtocolOutOfSync),
        };

        if let Some(shard) = self.cluster()?.shards().get(num) {
            let listener = shard.listen(channel).await?;
            self.pub_sub.listen(channel, listener);
        }

        Ok(())
    }

    /// Stop listening on a channel.
    pub(crate) fn unlisten(&mut self, channel: &str) {
        self.pub_sub.unlisten(channel);
    }

    /// Stop listening on all channels.
    pub(crate) fn unlisten_all(&mut self) {
        self.pub_sub.unlisten_all();
    }

    /// Notify a channel.
    pub(crate) async fn notify(
        &mut self,
        channel: &str,
        payload: &str,
        shard: Shard,
    ) -> Result<(), Error> {
        let num = match shard {
            Shard::Direct(shard) => shard,
            _ => return Err(Error::ProtocolOutOfSync),
        };

        // Max two attempts.
        for _ in 0..2 {
            if let Some(shard) = self.cluster()?.shards().get(num) {
                match shard.notify(channel, payload).await {
                    Err(super::Error::Offline) => self.safe_reload().await?,
                    Err(err) => return Err(err.into()),
                    Ok(_) => break,
                }
            }
        }

        Ok(())
    }

    /// Send buffer in a potentially sharded context.
    pub(crate) async fn handle_client_request(
        &mut self,
        client_request: &ClientRequest,
        router: &mut Router,
        streaming: bool,
    ) -> Result<(), Error> {
        if client_request.is_copy() && !streaming {
            let rows = router
                .copy_data(client_request)
                .await
                .map_err(|e| Error::Router(e.to_string()))?;
            if !rows.is_empty() {
                self.send_copy(rows).await?;
            }
            // FIXME(lev): There is an assumption of protocol correctness here
            // from the client. If the client sends partial CopyData rows
            // and then sends CopyDone, we will send CopyDone to the shards,
            // causing the COPY to complete prematurely.
            //
            // We should assert here that the client request does not contain
            // _both_ CopyData and CopyDone messages.
            //
            self.send(&client_request.without_copy_data()).await?;
        } else {
            // We split up the extended protocol exhange as soon as we see
            // a Flush or Sync that doesn't actually execute anything. This
            // lets us handle drivers that prepare in one round-trip and run
            // in the next, e.g.:
            //
            // 1. Parse, Describe, Flush     (lib/pq uses Sync here)
            // 2. Bind, Execute, Sync
            //
            // without breaking the state by injecting the last Parse we saw
            // into the second request and ignoring ParseComplete from the
            // server. The injection has to follow the same route as the
            // request itself; sending it to extra shards would leave them
            // with a dangling Ignore expectation that hangs the read loop.
            if let Some(ref parse) = client_request.last_parse
                && client_request.needs_parse_injection()
            {
                self.send_ignore(
                    &ProtocolMessage::Parse(parse.clone()),
                    client_request.route(),
                )
                .await?;
            }

            // Send query to server.
            self.send(client_request).await?;
        }

        Ok(())
    }

    /// Reload synchronized with partial config changes.
    pub(crate) async fn safe_reload(&mut self) -> Result<(), Error> {
        if matches!(self.binding, Binding::Admin(_)) {
            return Ok(());
        }

        self.cluster.safe_reload().await
    }

    pub(crate) fn bind(&mut self, bind: &Bind) {
        if let Binding::MultiShard(ref mut servers) = self.binding {
            servers.bind(bind)
        }
    }

    // Replaces the Binds from `bind` (above) with the Binds of `request`.
    // The result formats of these Binds decide how we decode rows when we merge rows across shards.
    // E.g., `multi_step::fetch_rows` calls this, since we fetch the rows of subqueries in binary even if the client requested text.
    pub(crate) fn set_binds(&mut self, request: &ClientRequest) {
        let binds = request.messages.iter().filter_map(|message| match message {
            ProtocolMessage::Bind(bind) => Some(bind),
            _ => None,
        });

        if let Binding::MultiShard(ref mut servers) = self.binding {
            servers.set_binds(binds);
        }
    }

    /// Execute an internal query on all connected servers.
    pub(crate) async fn execute(
        &mut self,
        query: impl Into<Query> + Clone,
    ) -> Result<Vec<Message>, Error> {
        self.binding.execute(query).await
    }

    /// Record a successfully executed parser-classified statement.
    pub(crate) fn statement_completed(&mut self, route: &Route) {
        self.binding.statement_completed(route);
    }

    /// We are done and can disconnect from this server.
    pub(crate) fn done(&self) -> bool {
        self.binding.done() && !self.binding.is_locked()
    }

    pub(crate) fn take_last_query_exec_time(&mut self) -> Option<Instant> {
        self.binding.take_last_query_exec_time()
    }

    /// Lock this connection to the client, preventing it's
    /// release back into the pool.
    pub(crate) fn lock(&mut self, lock: bool) {
        self.binding.set_locked(lock);
        if lock {
            self.binding.dirty();
        }
    }

    /// Clean up held server connections when they go back to the pool.
    pub(crate) fn mark_dirty(&mut self) {
        self.binding.dirty();
    }

    /// Record a SET the server confirmed on every held server connection.
    pub(crate) fn record_set(&mut self, param: &SetParam, in_transaction: bool) {
        self.binding.record_set(param, in_transaction);
    }

    /// Check if any held server connection is currently locked to a client.
    #[cfg(test)]
    pub(crate) fn locked(&self) -> bool {
        self.binding.is_locked()
    }

    /// Get connected servers addresses.
    pub(crate) fn addr(&self) -> Result<Vec<&Address>, Error> {
        Ok(match self.binding {
            Binding::Direct(ref server, ..) => vec![server.addr()],
            Binding::MultiShard(ref servers) => servers.iter().map(|s| s.addr()).collect(),
            _ => {
                return Err(Error::NotConnected);
            }
        })
    }

    /// Cancel the query the server(s) are running for this client
    pub(crate) async fn cancel_query(&self) -> Result<(), Error> {
        let servers: Vec<&Guard> = match self.binding {
            Binding::Direct(ref server, ..) => vec![server],
            Binding::MultiShard(ref servers) => {
                servers.iter().map(|server| server.deref()).collect()
            }
            _ => return Ok(()),
        };

        try_join_all(servers.iter().map(|server| server.cancel_query())).await?;

        Ok(())
    }

    /// Token cancelled when an admin terminates this connection's `Cluster`.
    pub(crate) fn cancellation_token(&self) -> CancellationToken {
        self.cluster.query_cancellation_token()
    }

    pub(crate) fn cluster_reloads(&self) -> usize {
        self.cluster.reloads()
    }

    /// Get cluster if any.
    pub(crate) fn cluster(&self) -> Result<&Cluster, Error> {
        self.cluster.cluster()
    }

    /// Pooler is in session mode.
    pub(crate) fn session_mode(&self) -> bool {
        self.cluster()
            .map(|c| c.pooler_mode() == PoolerMode::Session)
            .unwrap_or(true)
    }

    pub(crate) fn pooler_mode(&self) -> PoolerMode {
        self.cluster().map(|c| c.pooler_mode()).unwrap_or_default()
    }
}

impl Deref for Connection {
    type Target = Binding;

    fn deref(&self) -> &Self::Target {
        &self.binding
    }
}

impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.binding
    }
}

#[cfg(test)]
pub(crate) mod test;
