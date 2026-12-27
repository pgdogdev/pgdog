use tracing::{info, trace};

use crate::{
    backend::Error as BackendError,
    frontend::{
        client::{TransactionType, transaction_type::Transaction},
        router::parser::{explain_trace::ExplainTrace, rewrite::statement::plan::RewriteResult},
    },
    net::{
        DataRow, FromBytes, Message, ParseComplete, Protocol, ProtocolMessage, Query,
        ReadyForQuery, RowDescription, ToBytes, TransactionState,
    },
    parameters::is_session_identity,
    state::State,
    util::safe_timeout_from,
};

use tokio::time::Instant;
use tracing::{debug, error};

use super::hooks::schema::schema_changed;
use super::*;

impl QueryEngine {
    /// Handle query from client.
    pub(super) async fn execute(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        query_planner: Option<RewriteResult>,
    ) -> Result<(), Error> {
        // Check that we're not in a transaction error state.
        if !self
            .transaction_error_check(context, client_request)
            .await?
        {
            return Ok(());
        }

        // Skip statements inside a simple pipeline
        // if we are inside an errored-out transaction.
        if self.in_simple_pipeline_error(context) {
            return Ok(());
        }

        // Check if we need to do 2pc automatically
        // for single-statement writes.
        self.two_pc_check(context, client_request)?;

        // Rewriter can tell us how many shards we need.
        let rewrite_connect_route = query_planner
            .as_ref()
            .and_then(|rewrite| rewrite.connect_route())
            .map(|mut route| {
                route.label.clone_from(&client_request.route().label);
                route
            });

        let connect_route = if let Some(ref rewrite_connect_route) = rewrite_connect_route {
            rewrite_connect_route
        } else {
            client_request.route()
        };

        // Sync-only requests should only be sent to currently connected shards.
        let connect = connect_route.needs_backend() && !client_request.is_sync_only();

        if connect && !self.connect(context, connect_route).await? {
            return Ok(());
        }

        // Check we can run this query.
        if !self.cross_shard_check(context, client_request).await? {
            return Ok(());
        }

        self.hooks.after_connected(context, &self.backend)?;

        // Record transaction marker, if any set.
        self.transaction_markers
            .check_for_marker(client_request.route());

        // Set response format.
        for msg in &client_request.messages {
            if let ProtocolMessage::Bind(bind) = msg {
                self.backend.bind(bind);
            }
        }

        let cancellation_token = self.backend.cancellation_token();

        let query_timeout = context.timeouts.query_timeout(&State::Active);

        let result = tokio::select! {
            result = safe_timeout_from(
                context.query_start,
                query_timeout,
                Box::pin(self.client_server_exchange(context, client_request, query_planner)),
            ) => {
                result
            }
            // If the cluster's cancellation token triggers, exit early. Currently used for admin FORCE_RELOAD.
            // If this returns an Error, it'll be propagated up to Client's Box::pin(self.run())
            // which will disconnect the client (and QueryEngine transactions)
            _ = cancellation_token.cancelled() => {
                // Postgres is still running the query. Send a cancellation request before we stop on our end.
                if let Err(err) = self.backend.cancel_query().await {
                    // Tell the administrator that we failed to cancel the query.
                    error!("failed to cancel query on admin termination: {err}");
                }
                self.backend.force_close();
                return Err(Error::AdminTermination);
            }
        };

        match result {
            Ok(response) => response?,
            Err(err) => {
                // Close the conn, it could be stuck executing a query
                // or dead.
                self.backend.force_close();
                return Err(err.into());
            }
        }

        Ok(())
    }

    async fn client_server_exchange(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        rewrite_result: Option<RewriteResult>,
    ) -> Result<(), Error> {
        match rewrite_result {
            Some(RewriteResult::InsertSplit(requests)) => {
                Box::pin(
                    multi_step::InsertMulti::from_engine(self, requests)
                        .execute(context, client_request),
                )
                .await?;
            }

            Some(RewriteResult::Subquery(subquery)) => {
                // We get to here when detecting a Subquery in a top-level statement; this isn't recursed.
                // Thus, we should now fetch the Bind, if present, and pass it in (at the top-level),
                // so that we can supply the very top level's Bind to all sub-levels.

                match multi_step::SubqueryMulti::new(subquery, client_request)
                    .execute(self, context)
                    .await
                {
                    Ok(()) => {}
                    Err(err @ multi_step::Error::Subquery(_)) => {
                        if let Some(transaction) = context.transaction.as_mut() {
                            transaction.set_error();
                        }
                        self.error_response(
                            context,
                            client_request,
                            ErrorResponse::unsupported(&err),
                        )
                        .await?;
                    }
                    // If Postgres returns errors while we fetch rows (e.g., division by zero in the SELECT of a subquery), we return those errors to the client
                    Err(multi_step::Error::Execution(error)) => {
                        if let Some(transaction) = context.transaction.as_mut() {
                            transaction.set_error();
                        }

                        if client_request
                            .messages
                            .iter()
                            .any(|message| matches!(message, ProtocolMessage::Parse(_)))
                        {
                            let bytes_sent = context.stream.send(&ParseComplete).await?;
                            self.stats.sent(bytes_sent);
                        }

                        self.error_response(context, client_request, *error).await?;
                    }
                    Err(err) => return Err(err.into()),
                }
            }

            Some(RewriteResult::InPlace { .. }) | None
                if let Some(plan) = client_request
                    .route()
                    .projection_rewrite_plan
                    .as_ref()
                    .filter(|plan| plan.having.is_some())
                    .cloned() =>
            {
                Box::pin(multi_step::HavingMulti::new(self, plan).execute(context, client_request))
                    .await?;
            }

            Some(RewriteResult::InPlace { .. }) | None => {
                self.backend
                    .handle_client_request(client_request, &mut self.router, self.streaming)
                    .await?;

                while self.backend.has_more_messages()
                    && !self.backend.in_copy_mode()
                    && !self.streaming
                {
                    match self.read_server_message().await {
                        Ok(message) => self.process_server_message(context, message).await?,
                        Err(err) => {
                            if err.is_unsupported() {
                                if let Some(transaction) = context.transaction.as_mut() {
                                    transaction.set_error();
                                }
                                self.error_response(
                                    context,
                                    client_request,
                                    ErrorResponse::unsupported(&err),
                                )
                                .await?;
                                return Ok(());
                            } else {
                                return Err(err.into());
                            }
                        }
                    }
                }
            }

            Some(RewriteResult::ShardingKeyUpdate(sharding_key_update)) => {
                Box::pin(
                    multi_step::UpdateMulti::new(self, &sharding_key_update)
                        .execute(context, client_request),
                )
                .await?;
            }
        }

        Ok(())
    }

    pub(crate) async fn read_server_message(&mut self) -> Result<Message, BackendError> {
        self.backend.read().await
    }

    /// Handle a message received from Postgres.
    pub(crate) async fn process_server_message(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        mut message: Message,
    ) -> Result<(), Error> {
        self.streaming = message.streaming();
        let code = message.code();

        match code {
            'T' => {
                if let Some(ref mut state) = self.pending_explain {
                    if let Ok(rd) = RowDescription::from_bytes(message.payload()) {
                        state.capture_row_description(rd);
                    } else {
                        state.annotated = true;
                    }
                }
            }

            'D' => {
                // N.B. Call this before self.cleanup_backend(), since `cleanup_backend()` resets
                // the router and the command state.
                self.handle_advisory_locks(&message);
                self.result_row_counter += 1;
            }

            'C' => {
                self.backend
                    .statement_completed(self.router.command().route());
                self.emit_explain_rows(context).await?;
                self.result_row_counter = 0;
            }

            'E' => {
                if matches!(
                    self.router.command(),
                    Command::Set { .. } | Command::SetMulti { .. }
                ) {
                    self.set_failed();
                }
                self.result_row_counter = 0;
                if let Some(ref mut state) = self.pending_explain {
                    state.annotated = true;
                }

                self.pending_explain = None;
            }

            'Z' => {
                // Before `handle_ready_for_query`, which resets the router.
                self.record_sets(context.in_transaction());
                let state = ReadyForQuery::from_bytes(message.to_bytes())?.state()?;
                self.handle_ready_for_query(context, state, &mut message)
                    .await?;
            }

            _ => (),
        }

        // Messages that we need to send to the client immediately.
        // ReadyForQuery (B) | CopyInResponse (B) | ErrorResponse(B) | NoticeResponse(B) | NotificationResponse (B)
        let flush = matches!(code, 'Z' | 'G' | 'E' | 'N' | 'A')
            || (!self.backend.has_more_messages() && !self.defer_flush)
            || message.streaming();

        self.stats.sent(message.len());

        // Do this before flushing, because flushing can take time.
        self.cleanup_backend(context).await?;

        // Pipelined requests only return
        // one ReadyForQuery message.
        let mut drop_message = message.code() == 'Z'
            && !context.pipeline.is_done()
            && context.pipeline.is_simple()
            && !context.in_error(); // On error, pipeline is done executing.

        // TODO(jkaczman): these constants can go in a new crate (waiting to rebase off main for the whole stack first)
        const BIND_COMPLETE_CODE: char = '2';
        const PARSE_COMPLETE_CODE: char = '1';
        const NO_DATA_CODE: char = 'n';
        let not_allowed = &[BIND_COMPLETE_CODE, PARSE_COMPLETE_CODE, NO_DATA_CODE];

        drop_message = drop_message
            || (context.drop_extended_parse_and_bind
                && (not_allowed.iter().find(|e| message.code() == **e).is_some()));

        if !drop_message {
            trace!("{:#?} >>> {:?}", message, context.stream.peer_addr());

            if flush {
                context.stream.send_flush(&message).await?;
            } else {
                context.stream.send(&message).await?;
            }
        }

        self.hooks.on_server_message(context, &message);

        Ok(())
    }

    async fn handle_ready_for_query(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        state: TransactionState,
        message: &mut Message,
    ) -> Result<(), Error> {
        let now = self
            .backend
            .take_last_query_exec_time()
            .filter(|ready_for_query_at| *ready_for_query_at >= context.query_start)
            .unwrap_or_else(Instant::now);

        self.pending_explain = None;
        self.stats.query(now);

        let mut two_pc_auto = false;

        match state {
            TransactionState::Error => {
                if let Some(transaction) = context.transaction.as_mut() {
                    transaction.set_error();
                }
                if self.two_pc.auto() {
                    self.end_two_pc(true).await?;
                    // TODO: this records a 2pc transaction in client
                    // stats anyway but not on the servers. Is this what we want?
                    two_pc_auto = true;
                }
            }

            TransactionState::Idle => {
                context.transaction = None;
                self.backend.transaction_ended();
            }

            TransactionState::InTransaction => {
                if self.two_pc.auto() {
                    self.end_two_pc(false).await?;
                    two_pc_auto = true;
                }
                match context.transaction.map(|t| t.transaction_type()) {
                    // Query parser is disabled, so the server is responsible for telling us
                    // we started a transaction.
                    None => {
                        context.transaction = Some(Transaction::started_at(
                            TransactionType::ReadWrite,
                            context.statement_start.time(),
                        ));
                    }

                    // Restore transaction state after rollback to savepoint.
                    Some(TransactionType::ErrorReadOnly) => {
                        context.transaction = Some(Transaction::started_at(
                            TransactionType::ReadOnly,
                            context.statement_start.time(),
                        ));
                    }

                    Some(TransactionType::ErrorReadWrite) => {
                        context.transaction = Some(Transaction::started_at(
                            TransactionType::ReadWrite,
                            context.statement_start.time(),
                        ));
                    }

                    _ => (),
                }
            }
        }

        if two_pc_auto {
            // In auto mode, 2pc transaction was started automatically
            // without the client's knowledge. We need to return a regular RFQ
            // message and close the transaction.
            *message = ReadyForQuery::in_transaction(false).message();
            context.transaction = None;
        }

        self.stats.idle(context.in_transaction());

        if let Some(change) = self.router.command().route().temp_table_change.as_ref() {
            self.temp_tables.update(change, context.in_transaction());
        }

        // In case the advisory lock was inside a INSERT/UPDATE CTE which didn't return a row.
        self.handle_advisory_locks(message);

        if !context.in_transaction() {
            self.stats.transaction(two_pc_auto, now);
            self.transaction_markers.transaction_ended().await?;
        }

        Ok(())
    }

    async fn emit_explain_rows(
        &mut self,
        context: &mut QueryEngineContext<'_>,
    ) -> Result<(), Error> {
        if let Some(state) = self.pending_explain.as_mut() {
            if !state.should_emit() {
                return Ok(());
            }

            if state.row_description.is_none() {
                return Ok(());
            }

            for line in state.lines.clone() {
                let mut row = DataRow::new();
                row.add(line);
                let message = row.message();
                let len = message.len();
                context.stream.send(&message).await?;
                self.stats.sent(len);
            }

            state.annotated = true;
        }

        Ok(())
    }

    /// The server ran the client's SETs, so record them on the server.
    /// The next client is then synced against what the server actually has.
    fn record_sets(&mut self, in_transaction: bool) {
        if let Command::Set { params, .. } = self.router.command() {
            for param in params {
                self.backend.record_set(param, in_transaction);
            }
        }
    }

    /// A SET failed. Earlier SETs in the same request may have been rolled back,
    /// or applied on some shards only, so the recorded state can't be trusted.
    /// Reset the server when it goes back to the pool.
    #[cold]
    #[inline(never)]
    fn set_failed(&mut self) {
        self.backend.mark_dirty();
    }

    pub(super) async fn cleanup_backend(
        &mut self,
        context: &mut QueryEngineContext<'_>,
    ) -> Result<(), Error> {
        if self.backend.done() {
            let changed_params = self.backend.changed_params();

            // Release the connection back into the pool before flushing data to client.
            // Flushing can take a minute and we don't want to block the connection from being reused.
            if !self.backend.session_mode() && context.pipeline.is_done() {
                self.backend.disconnect();
            }

            // Detect schema change and relaod the config so we get new schema.
            if self.router.schema_changed()
                && self
                    .backend
                    .cluster()
                    .map(|cluster| cluster.reload_schema())
                    .unwrap_or_default()
            {
                info!(
                    "schema change detected, reloading config [{}]",
                    self.backend.cluster()?.identifier(),
                );
                schema_changed().await?;
            }

            self.router.reset();

            debug!(
                "transaction finished [{:.3}ms]",
                self.stats.last_transaction_time.as_secs_f64() * 1000.0
            );

            // Update client params with values
            // sent from the server using ParameterStatus(B) messages.
            if !changed_params.is_empty() {
                // The client's own SET statements are the source of truth for its identity.
                for (name, value) in changed_params
                    .iter()
                    .filter(|(name, _)| !is_session_identity(name.as_str()))
                {
                    debug!("setting client's \"{}\" to {}", name, value);
                    context.params.set(name, value.clone());
                }
                self.comms.update_params(context.params);
            }
        }

        Ok(())
    }

    // Perform cross-shard check.
    async fn cross_shard_check(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<bool, Error> {
        // Admin database queries are not checked.
        if context.admin {
            return Ok(true);
        }

        // Check for cross-shard queries.
        if context.cross_shard_disabled.is_none() {
            context.cross_shard_disabled = Some(
                self.backend
                    .cluster()
                    .map(|c| c.cross_shard_disabled())
                    .unwrap_or_default(),
            );
        }

        let cross_shard_disabled = context.cross_shard_disabled.unwrap_or_default();

        debug!("cross-shard queries disabled: {}", cross_shard_disabled);

        // This check is disabled.
        if !cross_shard_disabled {
            return Ok(true);
        }
        let query_is_cross_shard = client_request.route().is_cross_shard();

        // The query is direct-to-shard, we're good.
        if !query_is_cross_shard {
            return Ok(true);
        }

        let connected_shards = self.backend.connected_servers();
        let is_executable = client_request.is_executable();

        // This is a Parse-only request, so it's safe
        // to route it to any shard - it won't do any damage
        // and we need a real response from a server.
        if !is_executable {
            return Ok(true);
        }

        // Only run check if we are not connected yet or we are actually connected
        // to more than one shard.
        //
        // The connected_shards > 1 check is only relevant for session mode - we stay connected
        // until client disconnects. We don't want this check to trigger on queries that we think
        // should be cross-shard (e.g. BEGIN, COMMIT) but aren't really.
        if connected_shards == 0 || connected_shards > 1 {
            let query = client_request.query();
            self.error_response(
                context,
                client_request,
                ErrorResponse::cross_shard_disabled(query.as_ref().map(|q| q.query())),
            )
            .await?;

            if self.backend.connected() && self.backend.done() {
                self.backend.disconnect();
            }

            return Ok(false);
        }

        Ok(true)
    }

    fn two_pc_check(
        &mut self,
        context: &QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<(), Error> {
        let enabled = self
            .backend
            .cluster()
            .map(|c| c.two_pc_auto_enabled())
            .unwrap_or_default();

        if enabled
            && client_request.route().should_2pc()
            && !self.backend.in_buffered_transaction()
            && client_request.is_executable()
            && !context.in_transaction()
        {
            debug!("[2pc] enabling automatic transaction");
            self.two_pc.set_auto();
            self.backend
                .start_transaction(false, BufferedQuery::Query(Query::new("BEGIN")))?;
        }

        Ok(())
    }

    async fn transaction_error_check(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<bool, Error> {
        if context.in_error()
            && !context.rollback
            && client_request.is_executable()
            && !client_request.route().rollback_savepoint()
            && client_request
                .ast
                .as_ref()
                .is_some_and(|ast| ast.ast.stmts().next().is_some())
        {
            let error = ErrorResponse::in_failed_transaction();

            self.send_error_response(context, error).await?;

            Ok(false)
        } else {
            Ok(true)
        }
    }

    pub(super) async fn error_response(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        mut error: ErrorResponse,
    ) -> Result<(), Error> {
        // Attach query context.
        if error.detail.is_none() {
            let query = client_request.query().map(|q| q.query().to_owned());
            error.detail = Some(query.unwrap_or_default());
        }

        self.send_error_response(context, error).await
    }

    /// Send an error without adding fields to PostgreSQL-compatible responses.
    pub(super) async fn send_error_response(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        error: ErrorResponse,
    ) -> Result<(), Error> {
        error!("{:?} [{:?}]", error.message, context.stream.peer_addr());

        self.hooks.on_engine_error(context, &error);

        let bytes_sent = context
            .stream
            .error(error, context.in_transaction())
            .await?;
        self.stats.sent(bytes_sent);

        Ok(())
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct ExplainResponseState {
    lines: Vec<String>,
    row_description: Option<RowDescription>,
    annotated: bool,
    supported: bool,
}

impl ExplainResponseState {
    pub(crate) fn new(trace: ExplainTrace) -> Self {
        Self {
            lines: trace.render_lines(),
            row_description: None,
            annotated: false,
            supported: false,
        }
    }

    pub(crate) fn capture_row_description(&mut self, row_description: RowDescription) {
        self.supported = row_description.fields.len() == 1
            && matches!(row_description.field(0).map(|f| f.type_oid), Some(25));
        if self.supported {
            self.row_description = Some(row_description);
        } else {
            self.annotated = true;
        }
    }

    pub(crate) fn should_emit(&self) -> bool {
        self.supported && !self.annotated
    }
}
