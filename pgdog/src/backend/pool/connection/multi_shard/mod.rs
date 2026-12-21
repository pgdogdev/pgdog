//! Multi-shard connection state.

use std::collections::VecDeque;

use crate::{
    frontend::router::{Route, parser::DistinctBy},
    net::{
        BackendPid, Bind, Decoder, ReadyForQuery,
        messages::{
            DataRow, FromBytes, Message, Protocol, RowDescription, ToBytes,
            command_complete::CommandComplete,
        },
    },
};

use super::buffer::{Buffer, having::HavingInputs};

mod binding;
mod describe;
mod error;
#[cfg(test)]
mod test;
mod upgrade;
mod validator;

pub(crate) use binding::MultiBinding;
use describe::DescribedBy;
pub(crate) use error::Error;
pub(crate) use upgrade::MultiShardUpgrade;
use validator::Validator;

#[derive(Default, Debug)]
struct RequestState {
    rows: usize,
    ready_for_query: usize,
    command_complete_count: usize,
    empty_query_response: usize,
    copy_in: usize,
    parse_complete: usize,
    parameter_description: usize,
    no_data: usize,
    row_description: usize,
    close_complete: usize,
    bind_complete: usize,
    command_complete: Option<Message>,
    transaction_error: bool,
    copy_done: usize,
    copy_out: usize,
    copy_data: usize,
    first_backend_data: Option<BackendPid>,
}

/// Multi-shard state.
#[derive(Default, Debug)]
pub(crate) struct MultiShard {
    /// Number of shards we are connected to.
    shards: usize,
    /// Route the query is taking.
    route: Route,
    /// In-flight request state.
    request_state: RequestState,
    /// Sorting/aggregate buffer.
    buffer: Buffer,
    /// Row decoder.
    decoder: Decoder,
    /// Row consistency validator.
    validator: Validator,
    /// [`Bind`]s waiting for their [`crate::net::BindComplete`], in the order they were sent.
    bound_statements: VecDeque<Bind>,
    /// Merged `HAVING` operands. The query engine takes them rather than
    /// borrowing them, because it sends the filter query on this same
    /// connection, and that request resets this state.
    having_inputs: Option<HavingInputs>,
    /// Who asked for each description the shards have yet to send, in the order they were sent.
    describes: VecDeque<DescribedBy>,
}

impl MultiShard {
    /// New multi-shard state given the actual shard indices connected.
    pub(super) fn new(shards: usize, route: &Route) -> Self {
        Self {
            shards,
            route: route.clone(),
            ..Default::default()
        }
    }

    /// Update multi-shard state.
    pub(super) fn update(&mut self, shards: usize, route: &Route) {
        self.reset();
        self.having_inputs = None;
        self.shards = shards;
        self.route = route.clone();
    }

    pub(super) fn take_having_inputs(&mut self) -> Option<HavingInputs> {
        self.having_inputs.take()
    }

    /// Update only the shards count without resetting message counters.
    ///
    /// Used for [`crate::net::Sync`]-only requests where we need correct [`ReadyForQuery`] counting
    /// but must preserve buffered [`CommandComplete`] from previous queries.
    ///
    pub(super) fn update_shards(&mut self, shards: usize) {
        self.shards = shards;
    }

    /// Query finished execution, reset any query state.
    pub(super) fn query_complete(&mut self) {
        self.reset();
        // Don't reset:
        //  1. Route to keep routing decision
        //  2. Number of shards
        //  3. Decoder
        //  4. Pending Binds, pushed before this run
    }

    fn reset(&mut self) {
        self.request_state = RequestState::default();
        self.buffer = Buffer::default();
        self.validator.reset();
        self.describes.clear();

        // Intentionally does not reset:
        //  1. Route, to keep routing decision
        //  2. Number of shards
        //  3. Decoder state
        //  4. Pending Binds, pushed before this run
    }

    /// Check if the message we received from Postgres should be sent to the client, skipped,
    /// or modified.
    ///
    /// # Arguments
    ///
    /// * `message`: [`Message`] received from Postgres.
    ///
    /// # Returns
    ///
    /// [`Some`] if the message should be sent to the client, [`None`] if it should be dropped.
    ///
    pub(super) fn handle_server_message(
        &mut self,
        message: Message,
    ) -> Result<Option<Message>, Error> {
        Ok(match message.code() {
            'Z' => self.handle_ready_for_query(message)?,
            'C' => self.handle_command_complete(message)?,
            'T' => self.handle_row_description(message)?,
            'I' => self.handle_empty_query_response(message)?,
            'D' => self.handle_data_row(message)?,
            'G' => Self::handle_passthrough(message, &mut self.request_state.copy_in, self.shards),
            'n' => self.handle_no_data(message),
            '1' => Self::handle_passthrough(
                message,
                &mut self.request_state.parse_complete,
                self.shards,
            ),
            '3' => Self::handle_passthrough(
                message,
                &mut self.request_state.close_complete,
                self.shards,
            ),
            'c' => {
                Self::handle_passthrough(message, &mut self.request_state.copy_done, self.shards)
            }
            'H' => Self::handle_passthrough(message, &mut self.request_state.copy_out, self.shards),
            't' => Self::handle_passthrough(
                message,
                &mut self.request_state.parameter_description,
                self.shards,
            ),
            '2' => self.handle_bind(message),
            'd' => self.handle_copy_data(message),
            _ => Some(message),
        })
    }

    /// Get the next available server message to send to the client.
    ///
    /// Used when buffering and transforming messages. This returns [`None`] until
    /// the state is ready, i.e., we received everything we need to sort/limit/offset, etc.
    ///
    pub(super) fn get_server_message(&mut self) -> Option<Message> {
        match self.buffer.take() {
            Some(data_row) => Some(data_row),
            _ => self.request_state.command_complete.take(),
        }
    }

    /// The state has more messages for the client.
    pub(super) fn has_more_messages(&self) -> bool {
        self.buffer.can_take() || self.request_state.command_complete.is_some()
    }

    /// Push [`Bind`] message into decoding queue. This is used with multi-[`Bind`] extended
    /// protocol requests to make sure we process them in the right order and with correct decoding.
    pub(super) fn push_bind(&mut self, bind: &Bind) {
        self.bound_statements.push_back(bind.clone());
    }

    /// See `Connection::set_binds`.
    pub(super) fn set_binds<'a>(&mut self, binds: impl Iterator<Item = &'a Bind>) {
        self.bound_statements.clear();
        self.bound_statements.extend(binds.cloned());
    }

    /// Who asked for each description in the request we just sent.
    fn set_describes(&mut self, describes: VecDeque<DescribedBy>) {
        self.describes = describes;
    }

    fn handle_ready_for_query(&mut self, message: Message) -> Result<Option<Message>, Error> {
        self.request_state.ready_for_query += 1;

        if message.transaction_error() {
            self.request_state.transaction_error = true;
        }

        Ok(
            if self
                .request_state
                .ready_for_query
                .is_multiple_of(self.shards)
            {
                self.bound_statements.clear();

                if self.request_state.transaction_error {
                    Some(ReadyForQuery::error().message())
                } else {
                    Some(message)
                }
            } else {
                None
            },
        )
    }

    // Count [`CommandComplete`] messages.
    //
    // Once all shards finished executing the command,
    // we can start aggregating and sorting.
    fn handle_command_complete(&mut self, message: Message) -> Result<Option<Message>, Error> {
        let cc = CommandComplete::from_bytes(message.to_bytes())?;

        // DDL commands don't return rows.
        let has_rows = if let Some(rows) = cc.rows() {
            if self.route.is_omnisharded() {
                // Only use the first shard's row count for consistency with DataRow.
                if self.request_state.command_complete_count == 0 {
                    self.request_state.rows = rows;
                }
            } else {
                self.request_state.rows += rows;
            }
            true
        } else {
            false
        };

        self.request_state.command_complete_count += 1;

        if self
            .request_state
            .command_complete_count
            .is_multiple_of(self.shards)
        {
            self.buffer.mark_full();

            if !self.buffer.is_empty() {
                // Helpers remain in the internal row through aggregation and
                // sorting, then are removed before client-visible operations.
                let plan = self.route.projection_rewrite_plan.as_deref();
                // The client gets the first LIMIT + OFFSET groups, unless HAVING,
                // DISTINCT ON or DISTINCT remove groups after they're sorted.
                let drops_groups = plan
                    .is_some_and(|plan| plan.having.is_some() || plan.distinct_on.is_some())
                    || matches!(self.route.distinct(), Some(DistinctBy::Row));
                let limit = self.route.limit();
                let first = limit
                    .limit
                    .filter(|_| !drops_groups)
                    .map(|count| count.saturating_add(limit.offset.unwrap_or(0)));
                if let Err(err) = self.buffer.aggregate(
                    self.route.aggregate(),
                    &self.decoder,
                    plan,
                    first.map(|count| (count, self.route.order_by())),
                ) {
                    self.buffer.clear();
                    return Err(err.into());
                }

                self.buffer.sort(self.route.order_by(), &self.decoder);
                match self.buffer.having_inputs(plan, &self.decoder) {
                    Ok(inputs) => self.having_inputs = inputs,
                    Err(err) => {
                        self.buffer.clear();
                        return Err(err.into());
                    }
                }
                // The DISTINCT ON key can be a helper column.
                if let Some(distinct_on) = plan.and_then(|plan| plan.distinct_on.as_deref()) {
                    self.buffer
                        .distinct_on(distinct_on.columns(), &self.decoder);
                }
                self.buffer.drop_helper_columns(plan, &self.decoder);
                // With HAVING, the query engine applies these to the groups that pass.
                if self.having_inputs.is_none() {
                    if matches!(self.route.distinct(), Some(DistinctBy::Row)) {
                        self.buffer.distinct();
                    }
                    self.buffer.limit(self.route.limit());
                }
            }

            if has_rows {
                let rows = if self.should_buffer() {
                    self.buffer.len()
                } else {
                    self.request_state.rows
                };
                self.request_state.command_complete = Some(cc.rewrite(rows).message());
            } else {
                return Ok(Some(cc.message()));
            }
        }

        Ok(None)
    }

    fn handle_row_description(&mut self, message: Message) -> Result<Option<Message>, Error> {
        let mut forward = None;

        self.request_state.row_description += 1;
        let rd = RowDescription::from_bytes(message.to_bytes())?;

        // Validate row description consistency inside the group.
        // we reset after shards processed the group of the same RD
        let is_first_in_group = self.validator.validate_row_description(&rd)?;

        // Set it as soon as we have it, so the aggregator and sorter
        // can use it.
        if is_first_in_group {
            self.decoder.set_row_description(rd.clone());
        }

        if self
            .request_state
            .row_description
            .is_multiple_of(self.shards)
        {
            // Only send it to the client once all shards sent it,
            // so we don't get early requests from clients.
            if self.client_described() {
                if let Some(plan) = self.route.projection_rewrite_plan.as_deref() {
                    let client_rd = rd.drop_columns(plan.drop_columns(&rd));
                    forward = Some(client_rd.message());
                } else {
                    forward = Some(message);
                }
            }

            // The next statement describes a different result set.
            self.validator.reset();
        }

        Ok(forward)
    }

    fn handle_no_data(&mut self, message: Message) -> Option<Message> {
        let message =
            Self::handle_passthrough(message, &mut self.request_state.no_data, self.shards)?;
        self.client_described().then_some(message)
    }

    /// All shards sent the next description: did the client ask for it?
    fn client_described(&mut self) -> bool {
        self.describes.pop_front() != Some(DescribedBy::PgDog)
    }

    fn handle_empty_query_response(&mut self, message: Message) -> Result<Option<Message>, Error> {
        self.request_state.empty_query_response += 1;

        Ok(
            if self
                .request_state
                .empty_query_response
                .is_multiple_of(self.shards)
            {
                Some(message)
            } else {
                None
            },
        )
    }

    fn handle_data_row(&mut self, message: Message) -> Result<Option<Message>, Error> {
        let mut forward = None;

        if self.shards > 1 {
            // Validate data row consistency.
            let column_count = DataRow::column_count(message.as_bytes())?;
            self.validator.validate_column_count(column_count)?;
        }

        // INVARIANT: omni dedup relies on Source::Backend carrying a
        // process-unique BackendPid (see BackendPid::seq). Never tag messages
        // with a non-unique value; doing so silently corrupts row deduplication.
        if self.request_state.first_backend_data.is_none() {
            self.request_state.first_backend_data = message.source().backend_id();
        }

        if !self.should_buffer()
            && self
                .request_state
                .row_description
                .is_multiple_of(self.shards)
        {
            if self.route.is_omnisharded() {
                if self.request_state.first_backend_data == message.source().backend_id() {
                    forward = Some(message);
                }
            } else {
                forward = Some(message);
            }
        } else {
            self.buffer.add(message).map_err(Error::from)?;
        }

        Ok(forward)
    }

    fn handle_passthrough(message: Message, counter: &mut usize, shards: usize) -> Option<Message> {
        *counter += 1;

        if counter.is_multiple_of(shards) {
            Some(message)
        } else {
            None
        }
    }

    fn handle_bind(&mut self, message: Message) -> Option<Message> {
        let mut forward = None;
        self.request_state.bind_complete += 1;

        if self.request_state.bind_complete.is_multiple_of(self.shards) {
            forward = Some(message);

            if let Some(bind) = self.bound_statements.pop_front() {
                self.decoder.set_formats(&bind);
            }
        }

        forward
    }

    fn handle_copy_data(&mut self, message: Message) -> Option<Message> {
        self.request_state.copy_data += 1;
        Some(message)
    }

    /// Return true if we need to buffer [`DataRow`] messages
    /// received from the servers because we need to post-process them.
    fn should_buffer(&self) -> bool {
        Self::buffers(self.shards, &self.route)
    }

    fn buffers(shards: usize, route: &Route) -> bool {
        // 1. We are talking to more than one shard (cross-shard query)
        // 2. The route contains transformations we need to perform, e.g., aggregates, sorting, etc.
        // 3. The route does not concern omnisharded tables which have the same data on all shards
        //    anyway.
        shards > 1 && route.requires_post_processing() && !route.is_omnisharded()
    }

    /// Box me up, Scotty.
    pub(super) fn boxed(self) -> Box<Self> {
        Box::new(self)
    }
}
