use super::ParameterHints;
use crate::frontend::client::transaction_type::Transaction;
use crate::{
    backend::{Cluster, Schema},
    frontend::{
        BufferedQuery, ClientRequest,
        client::Sticky,
        router::{
            Ast, RoutingComment,
            parser::{StatementParameters, TransactionMarker},
            sharding::ResolvedLookups,
        },
    },
};

#[derive(Debug, Clone)]
pub(crate) struct RouterContext<'a> {
    /// Bound parameters to the query.
    pub(super) bind: Option<StatementParameters<'a>>,
    /// Query we're looking it.
    pub(super) query: Option<BufferedQuery>,
    /// Cluster configuration.
    pub(super) cluster: &'a Cluster,
    /// Client parameters, e.g. search_path.
    pub(super) parameter_hints: ParameterHints<'a>,
    /// Client inside transaction,
    pub(super) transaction: Option<Transaction>,
    /// Currently executing COPY statement.
    pub(super) copy_mode: bool,
    /// Do we have an executable buffer?
    pub(super) executable: bool,
    /// Two-pc enabled
    pub(super) two_pc: bool,
    /// Sticky omnisharded index.
    pub(super) sticky: Sticky,
    /// AST.
    pub(super) ast: Option<&'a Ast>,
    /// Was the AST loaded from the cache?
    pub(super) cached: bool,
    /// Routing comment on the original query
    pub(super) comment: Option<&'a RoutingComment>,
    /// Schema.
    pub(super) schema: &'a Schema,
    /// Sharding key translations resolved for this statement. Routing
    /// reads these before the lookup cache, so a second routing pass
    /// after resolving lookups can't miss.
    pub(super) resolved_lookups: ResolvedLookups,
    /// Using extended protocol.
    pub(super) extended: bool,
    /// `ClientRequest::aliases_of_fetched_rows`
    pub(super) aliases_of_fetched_rows: &'a [String],
}

impl<'a> RouterContext<'a> {
    pub(crate) fn new(
        buffer: &'a ClientRequest,
        cluster: &'a Cluster,
        params: impl Into<ParameterHints<'a>>,
        transaction: Option<Transaction>,
        sticky: Sticky,
    ) -> Self {
        let query = buffer.query();
        let bind = buffer.parameters().map(|bind| bind.into());
        let copy_mode = buffer.is_copy();

        Self {
            extended: query
                .as_ref()
                .map(|query| query.extended())
                .unwrap_or_default(),
            bind,
            parameter_hints: params.into(),
            cluster,
            transaction,
            copy_mode,
            executable: buffer.is_executable(),
            two_pc: cluster.two_pc_enabled(),
            sticky,
            query,
            ast: buffer.ast.as_deref(),
            cached: buffer.cached,
            comment: buffer.routing_comment.as_deref(),
            schema: cluster.loaded_schema(),
            resolved_lookups: ResolvedLookups::default(),
            aliases_of_fetched_rows: &buffer.aliases_of_fetched_rows,
        }
    }

    /// Attach sharding key translations resolved for this statement.
    pub(crate) fn with_resolved_lookups(mut self, resolved: ResolvedLookups) -> Self {
        self.resolved_lookups = resolved;
        self
    }

    pub(crate) fn in_transaction(&self) -> bool {
        self.transaction.is_some()
    }

    pub(crate) fn transaction(&self) -> &Option<Transaction> {
        &self.transaction
    }

    /// Transaction marker from the routing comment or `SET pgdog.txn_marker`.
    /// The comment takes precedence.
    pub(super) fn transaction_marker(&self) -> Option<TransactionMarker> {
        self.comment
            .as_ref()
            .and_then(|comment| comment.txn_marker.clone())
            .or_else(|| {
                self.parameter_hints
                    .pgdog_txn_marker
                    .and_then(|marker| marker.as_str())
                    .filter(|marker| !marker.is_empty())
                    .map(|marker| TransactionMarker::new(vec![marker.into()]))
            })
    }
}
