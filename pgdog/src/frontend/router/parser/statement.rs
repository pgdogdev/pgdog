use std::collections::{HashMap, HashSet};
use std::ptr;

use super::{
    StatementParameters,
    advisory_lock::{AdvisoryLocks, advisory_locks_from_func_call, collect_values_columns},
    function::Function,
};
use crate::util::ResultControlFlowExt;
use itertools::*;
use pg_raw_parse::walk::Recurse;
use pg_raw_parse::{Node, list, nodes, walk};
use pgdog_util::SharedStr;
use std::ops::ControlFlow;

use super::{
    super::sharding::Value as ShardingValue, Column, Error, Table, Value,
    explain_trace::ExplainEntry,
};

/// Accumulator shared across statement walkers — lets a single traversal
/// collect tables and advisory locks without walking the AST twice.
#[derive(Debug, Clone, Default)]
struct Walk<'a> {
    tables: Vec<Table<'a>>,
    advisory_locks: AdvisoryLocks,
    projection: Option<ProjectionState<'a>>,
    /// Names introduced by `WITH` clauses. An unqualified reference to one
    /// of these is the CTE, not a table.
    cte_names: HashSet<&'a str>,
    mutates: bool,
    cross_shard: bool,
}

/// Cursor over the client-visible SELECT targets, before any star expansion.
#[derive(Debug, Clone)]
struct ProjectionState<'a> {
    targets: &'a list::CastNodeList<nodes::ResTarget>,
    /// Unknown after a target expands into multiple output columns.
    next_column: Option<usize>,
    /// Match this exact node so nested expressions cannot inherit its index.
    direct_call: Option<(&'a nodes::FuncCall, usize)>,
}
use crate::{
    backend::{Schema, ShardingSchema},
    frontend::router::{
        parser::{Shard, ee::ParserHooks},
        round_robin,
        sharding::{
            ContextBuilder, LookupTable, PendingLookup, ResolvedLookups, SchemaSharder,
            ShardedTable, ShardingFunction, Tables, lookup,
        },
    },
    net::{messages::Format, parameter::ParameterValue},
};
use pgdog_config::LookupResult;
use pgdog_postgres_types::{Array, Datum};

use super::rewrite::statement::insert::array_param_of_select_from_unnest;

/// Context for searching a SELECT statement, tracking table aliases.
#[derive(Debug, Default, Clone)]
struct SearchContext<'a> {
    /// Maps alias -> full Table (including schema)
    aliases: HashMap<&'a str, Table<'a>>,
    /// The primary table from the FROM clause (if simple)
    table: Option<Table<'a>>,
    /// Base tables in this FROM clause, without descending into subqueries.
    tables: Vec<Table<'a>>,
    /// Column equalities that can carry a key from one side of a join to the other.
    joined_columns: Vec<(Column<'a>, Column<'a>)>,
    /// Refer to [`ClientRequest::aliases_of_fetched_rows`]
    column_names_of_fetched_rows: Vec<&'a str>,
}

impl<'a> SearchContext<'a> {
    /// Build context from a FROM clause, extracting table aliases.
    fn from_from_clause(nodes: &'a list::NodeList, aliases_of_fetched_rows: &[String]) -> Self {
        let table = nodes
            .into_iter()
            .exactly_one()
            .ok()
            .and_then(|n| Table::try_from(n).ok());

        let mut ctx = Self {
            table,
            ..Default::default()
        };
        for node in nodes {
            ctx.extract_table_from_node(node, aliases_of_fetched_rows);
            ctx.extract_joined_columns(node);
        }
        ctx
    }

    /// Record which column equalities can carry a WHERE value across a join.
    /// For example:
    ///
    /// ```sql
    /// SELECT * FROM companies c
    /// LEFT JOIN local_companies l ON l.org_id = c.org_id AND l.id = c.id
    /// WHERE c.org_id = 7;
    /// ```
    /// This records c.org_id -> l.org_id (and c.id -> l.id). The caller
    /// checks whether the destination column is actually a sharding key.
    /// INNER JOIN records both directions; RIGHT JOIN records right -> left.
    /// FULL JOIN and joins involving subqueries or nested joins aren't inferred.
    fn extract_joined_columns(&mut self, node: Node<'a>) {
        use nodes::{A_Expr_Kind, BoolExprType, JoinType};

        let Node::JoinExpr(join) = node else {
            return;
        };
        // Keep inference within a single join of base tables.
        let (Node::RangeVar(left), Node::RangeVar(right)) = (join.larg(), join.rarg()) else {
            return;
        };
        let reference = |table: &'a nodes::RangeVar| {
            table
                .alias()
                .and_then(|alias| alias.aliasname())
                .or(table.relname())
        };
        walk::walk_manual::<()>(node, |node| match node {
            // ON l.org_id = c.org_id OR l.id = c.id doesn't guarantee equal
            // org_ids: a row can match through the id comparison alone.
            Node::BoolExpr(expr) => Recurse::recurse_if(expr.boolop == BoolExprType::AND_EXPR),
            Node::A_Expr(expr)
                if expr.kind == A_Expr_Kind::AEXPR_OP
                    && expr
                        .name()
                        .into_iter()
                        .exactly_one()
                        .ok()
                        .and_then(Node::as_str)
                        == Some("=") =>
            {
                if let (Ok(mut a), Ok(mut b)) = (
                    Column::try_from(expr.lexpr()),
                    Column::try_from(expr.rexpr()),
                ) {
                    if a.table == reference(right) && b.table == reference(left) {
                        std::mem::swap(&mut a, &mut b);
                    }
                    if a.table.is_some()
                        && a.table == reference(left)
                        && b.table == reference(right)
                    {
                        // Outer joins only propagate from the preserved side.
                        if matches!(join.jointype, JoinType::JOIN_INNER | JoinType::JOIN_LEFT) {
                            self.joined_columns.push((a, b));
                        }
                        if matches!(join.jointype, JoinType::JOIN_INNER | JoinType::JOIN_RIGHT) {
                            self.joined_columns.push((b, a));
                        }
                    }
                }
                Recurse::no()
            }
            Node::A_Expr(_) | Node::SelectStmt(_) => Recurse::no(),
            _ => Recurse::yes(),
        });
    }

    fn extract_table_from_node(&mut self, node: Node<'a>, aliases_of_fetched_rows: &[String]) {
        match node {
            Node::RangeVar(rv) => {
                let table = Table::from(rv);
                self.tables.push(table);
                if let Some(alias) = rv.alias() {
                    self.aliases
                        .insert(alias.aliasname().expect("alias name always present"), table);
                }
            }

            Node::JoinExpr(join) => {
                self.extract_table_from_node(join.larg(), aliases_of_fetched_rows);
                self.extract_table_from_node(join.rarg(), aliases_of_fetched_rows);
            }

            Node::RangeSubselect(subselect) if let Some(alias) = subselect.alias() => {
                // For subselects, we don't have a real table name
                // but we record the alias anyway for future use
                let aliasname = alias.aliasname().expect("alias name always present");
                self.aliases.insert(
                    aliasname,
                    Table {
                        name: aliasname,
                        schema: None,
                        alias: None,
                    },
                );
                if aliases_of_fetched_rows
                    .iter()
                    .any(|alias_of_fetched_rows| alias_of_fetched_rows == aliasname)
                {
                    self.column_names_of_fetched_rows
                        .extend(alias.colnames().into_iter().filter_map(Node::as_str));
                }
            }

            _ => {}
        }
    }

    /// Resolve a table reference (which may be an alias) to the actual Table.
    fn resolve_table(&self, name: &str) -> Option<Table<'a>> {
        self.aliases.get(name).copied()
    }

    /// Qualify a column with the actual table its table alias refers to.
    fn resolve_column(&self, column: Column<'a>) -> Column<'a> {
        match column
            .table()
            .and_then(|table| self.resolve_table(table.name))
        {
            Some(resolved) => Column {
                name: column.name,
                table: Some(resolved.name),
                schema: resolved.schema,
            },
            None => column,
        }
    }
}

#[derive(Debug)]
enum SearchResult<'a> {
    Column(Column<'a>),
    Value(Value<'a>),
    Values(Vec<Value<'a>>),
}

struct ValueIterator<'a, 'b> {
    source: &'b SearchResult<'a>,
    pos: usize,
}

impl<'a, 'b> Iterator for ValueIterator<'a, 'b> {
    type Item = &'b Value<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = match self.source {
            SearchResult::Value(val) => {
                if self.pos == 0 {
                    Some(val)
                } else {
                    None
                }
            }
            SearchResult::Values(values) => values.get(self.pos),
            _ => None,
        };

        self.pos += 1;

        next
    }
}

impl<'a> SearchResult<'a> {
    fn iter<'b>(&'b self) -> ValueIterator<'a, 'b> {
        ValueIterator {
            source: self,
            pos: 0,
        }
    }
}

/// Context for looking up table columns from the database schema.
/// Used for INSERT statements without explicit column lists.
#[derive(Clone, Copy)]
pub(crate) struct SchemaLookupContext<'a> {
    /// The loaded database schema.
    pub(crate) db_schema: &'a Schema,
    /// The database user (for resolving $user in search_path).
    pub(crate) user: &'a str,
    /// The search_path parameter (for table resolution).
    pub(crate) search_path: Option<&'a ParameterValue>,
}

pub(crate) struct StatementParser<'a, 'b> {
    stmt: pg_raw_parse::Node<'a>,
    bind: Option<StatementParameters<'b>>,
    schema: &'b ShardingSchema,
    /// Optional schema lookup context for INSERT without column list.
    schema_lookup: Option<SchemaLookupContext<'b>>,
    hooks: ParserHooks,
    /// Explain entries collected while routing (only when explain is enabled).
    explain: Option<Vec<ExplainEntry>>,
    /// Cached walk result (tables + advisory locks).
    cached_walk: Option<Walk<'a>>,
    /// Cached result of all_omnisharded check (None = not yet computed)
    all_omnisharded: Option<bool>,
    /// Sharding key lookups that missed the cache and need to be resolved.
    pending_lookups: Vec<PendingLookup>,
    resolved_lookups: Option<&'b ResolvedLookups>,

    /// When recursing, if we see a subquery, should we recurse into it or ignore it?
    /// Added for the ability to try to `shard()` the top-level statement (ignoring any subqueries within)
    /// to see if there's a sharding key or not, to determine solely the top-level's routing
    ignore_subqueries: bool,

    // If a rewrite runs the INSERT instead of this route (e.g., the subquery rewrite evaluates the SELECT first), we don't need the shards of the rows.
    insert_rewritten: bool,

    /// `ClientRequest::aliases_of_fetched_rows`
    aliases_of_fetched_rows: &'b [String],
}

impl<'a, 'b: 'a> StatementParser<'a, 'b> {
    pub(crate) fn new(
        stmt: Node<'a>,
        bind: Option<StatementParameters<'b>>,
        schema: &'b ShardingSchema,
    ) -> Self {
        Self {
            stmt,
            bind,
            schema,
            schema_lookup: None,
            hooks: ParserHooks::default(),
            explain: None,
            cached_walk: None,
            all_omnisharded: None,
            pending_lookups: Vec::new(),
            resolved_lookups: None,
            ignore_subqueries: false,
            insert_rewritten: false,
            aliases_of_fetched_rows: &[],
        }
    }

    pub(crate) fn with_insert_rewritten(mut self, insert_rewritten: bool) -> Self {
        self.insert_rewritten = insert_rewritten;
        self
    }

    pub(crate) fn with_aliases_of_fetched_rows(
        mut self,
        aliases_of_fetched_rows: &'b [String],
    ) -> Self {
        self.aliases_of_fetched_rows = aliases_of_fetched_rows;
        self
    }

    pub(crate) fn new_that_ignore_subqueries(
        stmt: Node<'a>,
        bind: Option<StatementParameters<'b>>,
        schema: &'b ShardingSchema,
    ) -> Self {
        let mut parser = StatementParser::new(stmt, bind, schema);
        parser.ignore_subqueries = true;

        parser
    }

    /// Attach sharding key translations resolved for this statement.
    /// Consulted before the lookup cache, so a routing pass that runs
    /// after its pending lookups resolved can't miss.
    pub(crate) fn set_resolved_lookups(&mut self, resolved: &'b ResolvedLookups) {
        self.resolved_lookups = Some(resolved);
    }

    /// If `enabled`, explain entries will be collected while routing.
    pub(crate) fn with_explain(mut self, enabled: bool) -> Self {
        if enabled {
            self.explain = Some(Vec::new());
        }
        self
    }

    /// Collect an owned Vec of `ExplainEntry`s for all collected thus far.
    pub(crate) fn take_explain(&mut self) -> Vec<ExplainEntry> {
        self.explain.take().unwrap_or_default()
    }

    fn walk(&mut self) -> &Walk<'a> {
        if self.cached_walk.is_none() {
            self.cached_walk = Some(self.run_walk());
        }
        self.cached_walk.as_ref().unwrap()
    }

    /// Get extracted tables, caching the result.
    pub(crate) fn tables(&mut self) -> &[Table<'a>] {
        &self.walk().tables
    }

    /// Check if all tables in the query are in the omnisharded config.
    /// Result is cached after first computation.
    pub(crate) fn is_all_omnisharded(&mut self) -> bool {
        if let Some(cached) = self.all_omnisharded {
            return cached;
        }

        let omnishards = self.schema.tables.omnishards();
        let tables = self.tables();

        let result = !omnishards.is_empty()
            && !tables.is_empty()
            && tables
                .iter()
                .all(|table| omnishards.contains_key(table.name));

        self.all_omnisharded = Some(result);
        result
    }

    /// Set the schema lookup context for INSERT without column list.
    pub(crate) fn with_schema_lookup(mut self, ctx: SchemaLookupContext<'b>) -> Self {
        self.schema_lookup = Some(ctx);
        self
    }

    /// Record a sharding key match.
    fn record_sharding_key(&mut self, shard: &Shard, column: Column<'_>, value: &Value<'_>) {
        self.hooks
            .record_sharding_key(shard, &column, value, self.bind);

        if let Some(explain) = self.explain.as_mut() {
            let col_str = if let Some(table) = column.table {
                format!("{}.{}", table, column.name)
            } else {
                column.name.to_string()
            };
            let description = match value {
                Value::Placeholder(pos) => {
                    format!("matched sharding key {} using parameter ${}", col_str, pos)
                }
                _ => format!("matched sharding key {} using constant", col_str),
            };
            explain.push(ExplainEntry::new(Some(shard.clone()), description));
        }
    }

    pub(crate) fn shard(&mut self) -> Result<Option<Shard>, Error> {
        // Omnisharded config overrides sharded: if all tables are omnisharded,
        // don't try to find a sharding key - let omnisharded routing handle it
        if self.is_all_omnisharded() {
            return Ok(None);
        }

        let result = self.shard_stmt(self.stmt)?;

        // Key-based sharding succeeded
        if result.is_some() {
            return Ok(result);
        } else if self.schema.schemas.is_empty() {
            return Ok(None);
        }

        // Fallback to schema-based sharding
        // Ensure tables are cached first
        let _ = self.tables();
        let mut schema_sharder = SchemaSharder::default();
        for table in &self.cached_walk.as_ref().unwrap().tables {
            schema_sharder.resolve(table.schema(), &self.schema.schemas);
        }

        if let Some((shard, schema_name)) = schema_sharder.get() {
            if let Some(explain) = self.explain.as_mut() {
                explain.push(ExplainEntry::new(
                    Some(shard.clone()),
                    format!("matched schema {}", schema_name),
                ));
                self.hooks.record_sharded_schema(&shard, schema_name);
            }
            return Ok(Some(shard));
        }

        Ok(None)
    }

    /// Check that the query references a table that contains a sharded
    /// column. This check is needed in case sharded tables config
    /// doesn't specify a table name and should short-circuit if it does.
    pub(crate) fn is_sharded(
        &mut self,
        db_schema: &Schema,
        user: &str,
        search_path: Option<&ParameterValue>,
    ) -> bool {
        // Omnisharded config overrides sharded: if all tables are omnisharded, return false
        if self.is_all_omnisharded() {
            return false;
        }

        let schema = self.schema;
        self.tables().iter().any(|table| {
            schema
                .tables
                .is_table_sharded(*table, db_schema, user, search_path)
        })
    }

    /// Extract pg_advisory_lock / pg_advisory_unlock calls with literal integer keys.
    pub(crate) fn extract_advisory_locks(&mut self) -> AdvisoryLocks {
        self.walk().advisory_locks.clone()
    }

    pub(crate) fn mutates(&mut self) -> bool {
        self.walk().mutates
    }

    pub(crate) fn is_cross_shard(&mut self) -> bool {
        self.walk().cross_shard
    }

    // Are we running? Or walking? MAKE UP YOUR MIND DAMMIT
    fn run_walk(&self) -> Walk<'a> {
        let mut walk = Walk {
            projection: match self.stmt {
                Node::SelectStmt(select) => Some(ProjectionState {
                    targets: select.target_list(),
                    next_column: Some(0),
                    direct_call: None,
                }),
                _ => None,
            },
            ..Walk::default()
        };
        self.walk_stmt(self.stmt, &mut walk);

        // A CTE name shadows an unqualified table of the same name for the
        // rest of the statement, so `FROM cte` is not a table reference.
        // Schema-qualified names always refer to the real table. CTE names
        // are collected across the whole statement rather than per scope;
        // a nested `WITH` reusing an outer table's name is not distinguished.
        if !walk.cte_names.is_empty() {
            let cte_names = &walk.cte_names;
            walk.tables
                .retain(|table| table.schema.is_some() || !cte_names.contains(table.name));
        }

        walk
    }

    fn walk_stmt(&self, stmt: Node<'a>, walk: &mut Walk<'a>) {
        let values_columns = match stmt {
            Node::SelectStmt(s) => collect_values_columns(s),
            _ => None,
        };
        walk::walk_manual::<()>(stmt, |node| match node {
            // Walk the select statement separately, as it may have its own
            // set of VALUES columns.
            Node::SelectStmt(_) => {
                let projection = walk.projection.take();
                self.walk_stmt(node, walk);
                walk.projection = projection;
                Recurse::no()
            }

            Node::ResTarget(target) => {
                if let Some(projection) = walk.projection.as_mut()
                    && let Some(index) = projection.next_column
                    && projection
                        .targets
                        .get(index)
                        .is_some_and(|expected| ptr::eq(expected, target))
                {
                    let value = target.val();
                    // SELECT t.*, pg_try_advisory_lock(42) FROM t;
                    // The lock's output column depends on how many columns t.*
                    // expands into, so subsequent indexes become unknown.
                    let expands = match value {
                        Node::ColumnRef(column) => {
                            matches!(
                                column.fields().into_iter().next_back(),
                                Some(Node::A_Star(_))
                            )
                        }
                        Node::A_Indirection(indirection) => matches!(
                            indirection.indirection().into_iter().next_back(),
                            Some(Node::A_Star(_))
                        ),
                        _ => false,
                    };
                    projection.next_column = (!expands).then_some(index + 1);
                    projection.direct_call = match value {
                        Node::FuncCall(func) => Some((func, index)),
                        _ => None,
                    };
                }
                Recurse::yes()
            }

            // Extract any advisory locks that this function call may
            // represent, using the values clause of the current statement
            Node::FuncCall(func) => {
                if let Some(function) =
                    Function::from_strings(func.funcname().into_iter().filter_map(Node::as_str))
                {
                    let behavior = function.behavior();
                    walk.cross_shard |= behavior.cross_shard;
                    walk.mutates |= behavior.writes;
                }
                let column_index = walk
                    .projection
                    .as_ref()
                    .and_then(|projection| projection.direct_call)
                    .filter(|(direct_call, _)| ptr::eq(*direct_call, func))
                    .map(|(_, index)| index);
                walk.advisory_locks.extend(advisory_locks_from_func_call(
                    func,
                    self.bind,
                    values_columns.as_ref(),
                    column_index,
                ));
                Recurse::yes()
            }

            Node::RangeVar(r) => {
                walk.tables.push(Table::from(r));
                Recurse::yes()
            }

            Node::CommonTableExpr(cte) => {
                if let Some(name) = cte.ctename() {
                    walk.cte_names.insert(name);
                }
                walk.mutates |= !matches!(cte.ctequery(), Node::SelectStmt(_));
                Recurse::yes()
            }

            Node::LockingClause(_) => {
                walk.mutates = true;
                Recurse::yes()
            }

            _ => Recurse::yes(),
        });
    }

    fn shard_stmt(&mut self, stmt: Node<'a>) -> Result<Option<Shard>, Error> {
        self.search_stmt(stmt).break_value().transpose()
    }

    fn context_from_relation(&self, relation: Option<&'a nodes::RangeVar>) -> SearchContext<'a> {
        let mut ctx = SearchContext::default();
        if let Some(range_var) = relation {
            let table = Table::from(range_var);
            ctx.table = Some(table);
            if let Some(alias) = range_var.alias() {
                ctx.aliases
                    .insert(alias.aliasname().expect("Alias name always present"), table);
            }
        }
        ctx
    }

    fn converge(shards: &[Shard]) -> Option<Shard> {
        let shards: HashSet<Shard> = shards.iter().cloned().collect();
        match shards.len() {
            0 => None,
            1 => shards.into_iter().next(),
            _ => {
                let mut multi = vec![];
                for shard in shards.into_iter() {
                    match shard {
                        Shard::All => return Some(Shard::All),
                        Shard::Direct(direct) => multi.push(direct),
                        Shard::Multi(many) => multi.extend(many),
                    }
                }
                Some(Shard::Multi(multi))
            }
        }
    }

    /// Returns true if the ON clause of `join` compares the sharding key of the table after JOIN (`right_side_name`) with `=` to the sharding key of a table in `names_of_tables_we_dont_fetch`, and both tables have the same `ShardingFunction`
    /// E.g., we return true for .. FROM users x JOIN orders y ON x.id = y.user_id (table users sharded by column id, table orders by column user_id, and we don't fetch table x)
    /// The rows of x and y that the JOIN joins fundamentally align to the same shard, so we don't fetch table y either
    ///
    /// If we return false, we fetch table y from all shards first and rewrite the statement
    /// E.g., we return false for ON x.status = y.status, since users and orders with the same status can be on different shards
    pub(crate) fn is_joined_on_sharding_keys(
        &self,
        join: &'a nodes::JoinExpr,
        right_side_name: &str,
        names_of_tables_we_dont_fetch: &[&str],
    ) -> bool {
        let Node::SelectStmt(select) = self.stmt else {
            return false;
        };

        // Aliases with column names rename the columns in order
        // E.g., if users has the columns (id, status), then in .. FROM users x(status, id) JOIN orders y ON x.id = y.user_id, x.id is the column status of users
        // `SearchContext::resolve_column` doesn't read those names, so we'd treat x.id as the sharding key id
        // Therefore, we return false
        if let Node::RangeVar(first_table) = join.larg()
            && first_table
                .alias()
                .is_some_and(|alias| !alias.colnames().is_empty())
        {
            return false;
        }

        let ctx = SearchContext::from_from_clause(
            select.from_clause(),
            /* FROM clause has no fetched rows */ &[],
        );

        for (a, b) in Self::columns_equal_in_on_clause(join.quals()) {
            // The column belonging to y (the table after JOIN) can be on either side of `=` (e.g., x.id = y.user_id or y.user_id = x.id)
            for (right_side_column, other_column) in [(a, b), (b, a)] {
                // We skip y.user_id = y.user_id (both columns belong to y) and y.user_id = id (we don't look up which table id belongs to)
                if right_side_column.table != Some(right_side_name)
                    || other_column.table.is_none_or(|table| {
                        table == right_side_name || !names_of_tables_we_dont_fetch.contains(&table)
                    })
                {
                    continue;
                }

                let right_side_key = self.get_sharded_table(ctx.resolve_column(right_side_column));
                let other_key = self.get_sharded_table(ctx.resolve_column(other_column));

                if let (Some(right_side_key), Some(other_key)) = (right_side_key, other_key)
                    && ShardingFunction::of(right_side_key)
                        .is_some_and(|function| Some(function) == ShardingFunction::of(other_key))
                {
                    return true;
                }
            }
        }

        false
    }

    /// Returns the pairs of columns that `on_clause` compares with `=`
    /// E.g., for ON x.id = y.user_id AND x.status = y.status, we return (x.id, y.user_id) and (x.status, y.status)
    ///
    /// `is_joined_on_sharding_keys` uses these pairs to decide whether the rows that the JOIN joins fundamentally align to the same shard
    /// If we have AND, all rows that the JOIN joins have x.id = y.user_id
    /// However, ON x.id = y.user_id OR x.status = y.status also joins a row of x with id 1 to a row of y with user_id 2 if both rows have the same status
    /// Those two rows can be on different shards, so we only return pairs from AND (not from OR)
    pub(crate) fn columns_equal_in_on_clause(on_clause: Node<'a>) -> Vec<(Column<'a>, Column<'a>)> {
        use nodes::{A_Expr_Kind, BoolExprType};

        match on_clause {
            Node::BoolExpr(expr) if expr.boolop == BoolExprType::AND_EXPR => expr
                .args()
                .into_iter()
                .flat_map(Self::columns_equal_in_on_clause)
                .collect(),

            Node::A_Expr(expr) if expr.kind == A_Expr_Kind::AEXPR_OP => {
                let operator = expr
                    .name()
                    .into_iter()
                    .exactly_one()
                    .ok()
                    .and_then(Node::as_str);

                match (
                    operator,
                    Column::try_from(expr.lexpr()),
                    Column::try_from(expr.rexpr()),
                ) {
                    (Some("="), Ok(left), Ok(right)) => vec![(left, right)],
                    // We return no pairs for other operators (e.g., x.id > y.user_id) and for comparisons with something other than columns (e.g., x.id = 5 or x.id = y.user_id + 1)
                    _ => vec![],
                }
            }

            _ => vec![],
        }
    }

    /// Find sharded table config for a column.
    /// Named configs (with explicit table names) match specific table+column.
    /// Column-only configs match any table with that column name.
    fn get_sharded_table(&self, column: Column<'a>) -> Option<&'b ShardedTable> {
        self.get_sharded_table_by_name(column.name, column.table, column.schema)
    }

    /// Find sharded table config by column name (for INSERT without column list).
    fn get_sharded_table_by_name(
        &self,
        column_name: &str,
        table_name: Option<&str>,
        schema: Option<&str>,
    ) -> Option<&'b ShardedTable> {
        self.schema.tables().sharding_key(Column {
            name: column_name,
            table: table_name,
            schema,
        })
    }

    fn compute_shard(
        &mut self,
        column: Column<'a>,
        value: Value<'_>,
    ) -> Result<Option<Shard>, Error> {
        let sharded_table = self.get_sharded_table(column);
        self.compute_shard_for_table(sharded_table, value)
    }

    /// Compute shard for a given sharded table config and value.
    fn compute_shard_for_table(
        &mut self,
        sharded_table: Option<&ShardedTable>,
        value: Value<'_>,
    ) -> Result<Option<Shard>, Error> {
        if let Some(table) = sharded_table {
            // Own the extracted values so the context can borrow them
            // past the match arms below.
            let translated: Option<SharedStr>;
            let param;
            let context = ContextBuilder::new(table);
            let context = match value {
                Value::Placeholder(pos) => {
                    let bound = self
                        .bind
                        .map(|bind| bind.parameter(pos as usize - 1))
                        .transpose()?
                        .flatten();
                    // Expect params to be accurate.
                    param = if let Some(bound) = bound {
                        bound
                    } else {
                        return Ok(None);
                    };
                    // NULL sharding key broadcasts to all shards
                    if param.is_null() {
                        return Ok(Some(Shard::All));
                    }
                    translated = match param.format() {
                        Format::Text => param
                            .text()
                            .and_then(|text| self.translate_sharding_key(table, text)),
                        // Binary values are decoded to their text form
                        // to translate through the lookup.
                        Format::Binary => {
                            if table.lookup_query.is_some() {
                                ShardingValue::from_param(&param, table.data_type)?
                                    .to_text()?
                                    .and_then(|text| self.translate_sharding_key(table, &text))
                            } else {
                                None
                            }
                        }
                    };
                    match translated.as_deref() {
                        Some(translated) => context.data(translated),
                        None => context.value(ShardingValue::from_param(&param, table.data_type)?),
                    }
                }

                Value::String(val) => {
                    translated = self.translate_sharding_key(table, val);
                    context.data(translated.as_deref().unwrap_or(val))
                }

                Value::Integer(val) => {
                    // The text form is only needed when a lookup is
                    // configured, and itoa formats it on the stack.
                    translated = if table.lookup_query.is_some() {
                        let mut buf = itoa::Buffer::new();
                        self.translate_sharding_key(table, buf.format(val))
                    } else {
                        None
                    };
                    match translated.as_deref() {
                        Some(translated) => context.data(translated),
                        None => context.data(val),
                    }
                }
                Value::Null => return Ok(Some(Shard::All)),
                _ => return Ok(None),
            };

            // Shard-mode lookups never hash, not even into the throwaway
            // first-pass route: the translation is the shard number, and
            // a cold cache contributes no shard at all (the pending
            // lookup resolves and the statement routes again).
            if table.lookup_result == LookupResult::Shard {
                return match translated.as_deref() {
                    Some(translated) => Ok(Some(lookup::parse_shard_index(
                        translated,
                        self.schema.shards,
                    )?)),
                    None => Ok(None),
                };
            }

            Ok(Some(context.shards(self.schema.shards).build()?.apply()?))
        } else {
            Ok(None)
        }
    }

    /// Translate a sharding key value through the table's lookup, if one
    /// is configured. Returns the translated value on a cache hit. On a
    /// cache miss, records a pending lookup and returns `None`; the
    /// query engine resolves it and routes the statement again, or
    /// fails it if the lookup table has no row for the value.
    fn translate_sharding_key(&mut self, table: &ShardedTable, value: &str) -> Option<SharedStr> {
        let query = table.lookup_query.as_deref()?;

        // Translations resolved for this statement come first: they
        // can't be evicted, unlike cache entries. Both gets run with
        // borrowed keys; the owned key is only built on a miss.
        if let Some(translated) = self
            .resolved_lookups
            .and_then(|resolved| resolved.get_for_table(table, value))
        {
            return Some(translated);
        }

        match self
            .schema
            .tables
            .lookup_cache()
            .get_for_table(table, value)
        {
            Some(translated) => Some(translated),
            None => {
                self.pending_lookups.push(PendingLookup {
                    table: LookupTable::from(table),
                    query: query.to_owned(),
                    value: value.to_owned(),
                });
                None
            }
        }
    }

    /// Take the pending sharding key lookups recorded while parsing.
    pub(crate) fn take_pending_lookups(&mut self) -> Vec<PendingLookup> {
        std::mem::take(&mut self.pending_lookups)
    }

    fn search_stmt(&mut self, stmt: Node<'a>) -> ControlFlow<Result<Shard, Error>> {
        let mut ctx = match stmt {
            Node::SelectStmt(s) => {
                SearchContext::from_from_clause(s.from_clause(), self.aliases_of_fetched_rows)
            }
            Node::UpdateStmt(s) => self.context_from_relation(s.relation()),
            Node::DeleteStmt(s) => self.context_from_relation(s.relation()),
            Node::InsertStmt(s) => {
                return match self.search_insert_stmt(s).break_err()? {
                    Some(shard) => ControlFlow::Break(Ok(shard)),
                    None => ControlFlow::Continue(()),
                };
            }
            // FIXME(sage): Do we want to error here?
            _ => return ControlFlow::Continue(()),
        };

        // A CTE can shadow a configured table without preserving its columns.
        let cte_names = &self.walk().cte_names;
        ctx.tables
            .retain(|table| table.schema.is_some() || !cte_names.contains(table.name));

        if let Node::SelectStmt(select) = stmt
            && !ctx.joined_columns.is_empty()
        {
            self.search_joined_key(select.where_clause(), &ctx)?;
        }

        self.search_node(stmt, &ctx)
    }

    /// Returns true if `from_item` is a derived table that we put in place of a table with the rows that we fetched from the shards.
    /// E.g., (SELECT .. FROM unnest($1, ..)) AS o(id, ..) in place of orders o.
    /// We recognize these derived tables by the alias of the derived table (`aliases_of_fetched_rows`).
    fn is_fetched_rows(&self, from_item: Node<'a>) -> bool {
        let Node::RangeSubselect(derived_table) = from_item else {
            return false;
        };

        derived_table
            .alias()
            .and_then(|alias| alias.aliasname())
            .is_some_and(|name| {
                self.aliases_of_fetched_rows
                    .iter()
                    .any(|alias_of_fetched_rows| alias_of_fetched_rows == name)
            })
    }

    fn search_node(
        &mut self,
        stmt: Node<'a>,
        ctx: &SearchContext<'a>,
    ) -> ControlFlow<Result<Shard, Error>> {
        use nodes::{A_Expr_Kind, BoolExprType, JoinType};

        let result = walk::walk_manual(stmt, |node| match node {
            Node::SelectStmt(_) => {
                if !self.ignore_subqueries {
                    self.search_stmt(node)?;
                }
                Recurse::no()
            }

            Node::JoinExpr(join) if join.jointype != JoinType::JOIN_INNER => {
                // An outer join's ON clause does not restrict rows from its
                // preserved side. Don't infer new key owners there; WHERE
                // predicates still use the enclosing query's table context.
                let mut ctx = ctx.clone();
                ctx.tables.clear();

                // Continuously traverse down through LEFT JOINs, checking
                // to see if the right table is a derived table. If it is,
                // keep traversing until it's not, and then search the
                // left arg.
                //
                // E.g., if orders o and posts p represent fetched rows in the query:
                //
                //    FROM users u LEFT JOIN orders o ON o.status = u.status AND u.id = 1 LEFT JOIN posts p ON p.status = u.status
                //
                // then Postgres would parse the last JOIN as the outermost JOIN:
                //
                //    [1] = [2] LEFT JOIN posts p ON p.status = u.status
                //    [2] = [3] LEFT JOIN orders o ON o.status = u.status AND u.id = 1
                //    [3] = users u
                //
                // We start at [1].
                // The right tables of [1] and [2] represent previously fetched rows.
                // Therefore, we traverse from [1] to [2] to [3], and then (only) search [3].
                let mut node_to_search = node;
                while let Node::JoinExpr(join) = node_to_search
                    && join.jointype == JoinType::JOIN_LEFT
                    && self.is_fetched_rows(join.rarg())
                {
                    node_to_search = join.larg();
                }

                self.search_node(node_to_search, &ctx)?;
                Recurse::no()
            }

            Node::A_Expr(expr) => {
                let expr_name = expr
                    .name()
                    .into_iter()
                    .exactly_one()
                    .ok()
                    .and_then(Node::as_str);
                match expr.kind {
                    A_Expr_Kind::AEXPR_NOT_DISTINCT => {}
                    A_Expr_Kind::AEXPR_OP | A_Expr_Kind::AEXPR_IN | A_Expr_Kind::AEXPR_OP_ANY
                        if expr_name == Some("=") => {}
                    _ => return Recurse::no(),
                }

                let is_any = matches!(expr.kind, A_Expr_Kind::AEXPR_OP_ANY);

                let left = self.search_expr(expr.lexpr(), ctx)?;
                let right = self.search_expr(expr.rexpr(), ctx)?;

                let Some(left) = left else {
                    return Recurse::no();
                };

                match (left, right, is_any) {
                    // For ANY expressions with sharding columns, we can't reliably
                    // parse array literals or parameters, so route to all shards.
                    (SearchResult::Column(column), _, true)
                        if self.get_sharded_table(ctx.resolve_column(column)).is_some() =>
                    {
                        ControlFlow::Break(Ok(Shard::All))
                    }
                    (SearchResult::Column(column), Some(values), false)
                    | (values, Some(SearchResult::Column(column)), false) => {
                        let shards = values
                            .iter()
                            .filter_map(|value| {
                                self.compute_shard_with_ctx(column, value.clone(), ctx)
                                    .transpose()
                            })
                            .collect::<Result<Vec<_>, _>>()
                            .break_err()?;

                        match Self::converge(&shards) {
                            Some(shard) => ControlFlow::Break(Ok(shard)),
                            None => Recurse::no(),
                        }
                    }
                    _ => Recurse::no(),
                }
            }

            // E.g., if we have a statement such as
            // UPDATE users SET status = 'changed' WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) AS u(c1))
            // and the Bind has {1, 2} for $1, then the UPDATE can only match the rows with the id 1 or 2.
            // Therefore, we route the statement the same way as we would for id IN (1, 2), i.e., we compute the shards of the elements, and only send the statement to those shards.
            Node::SubLink(sublink) => {
                let Some(array_elements_as_text) =
                    self.array_elements_of_in_select_from_unnest(sublink)
                else {
                    return Recurse::yes();
                };
                let Some(SearchResult::Column(sharding_key_column)) =
                    self.search_expr(sublink.testexpr(), ctx)?
                else {
                    return Recurse::no();
                };

                // The array doesn't have to be the same type as the key, e.g., id could be a bigint while $1 is a numeric array such as {1.5}.
                // Postgres is fine with comparing a bigint to a numeric, however, if we tried to compute the shard of 1.5 for a bigint key, PgDog would return an error to the client.
                // Therefore, we skip this IN, and the statement is routed by whatever else is in the WHERE (which is also what we do for id IN (1.5)).
                let sharding_key_data_type = self
                    .get_sharded_table(ctx.resolve_column(sharding_key_column))
                    .map(|sharded_table| sharded_table.data_type);

                if sharding_key_data_type.is_some_and(|sharding_key_data_type| {
                    array_elements_as_text.iter().any(|array_element_as_text| {
                        !ShardingValue::new(array_element_as_text.as_str(), sharding_key_data_type)
                            .valid()
                    })
                }) {
                    return Recurse::no();
                }

                let shards_of_array_elements = array_elements_as_text
                    .iter()
                    .filter_map(|array_element_as_text| {
                        self.compute_shard_with_ctx(
                            sharding_key_column,
                            Value::String(array_element_as_text),
                            ctx,
                        )
                        .transpose()
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .break_err()?;

                match Self::converge(&shards_of_array_elements) {
                    Some(shard) => ControlFlow::Break(Ok(shard)),
                    None => Recurse::no(),
                }
            }

            Node::BoolExpr(expr) if expr.boolop == BoolExprType::OR_EXPR => {
                self.search_or_clause_for_single_shard_with_all_info(node)?;
                Recurse::no()
            }

            Node::BoolExpr(expr) => {
                // Only AND expressions can determine a shard.
                // OR expressions could route to multiple shards.
                Recurse::recurse_if(expr.boolop == BoolExprType::AND_EXPR)
            }

            _ => Recurse::yes(),
        });

        match result {
            Some(r) => ControlFlow::Break(r),
            None => ControlFlow::Continue(()),
        }
    }

    fn search_or_clause_for_single_shard_with_all_info(
        &mut self,
        or_expr: Node<'a>,
    ) -> ControlFlow<Result<Shard, Error>> {
        let is_read_only_select: bool = !self.mutates()
            && matches!(self.stmt, Node::SelectStmt(select) if select.into_clause().is_none());

        if self.ignore_subqueries || !is_read_only_select {
            return ControlFlow::Continue(());
        }

        let Some(schema_lookup) = self.schema_lookup else {
            return ControlFlow::Continue(());
        };

        let subqueries_in_or_clause: Vec<Node<'_>> = {
            let mut subqueries_in_or_clause = Vec::new();
            walk::walk_manual::<()>(or_expr, |node| match node {
                Node::SelectStmt(_) => {
                    subqueries_in_or_clause.push(node);
                    Recurse::no()
                }
                _ => Recurse::yes(),
            });
            subqueries_in_or_clause
        };

        if subqueries_in_or_clause.is_empty() {
            return ControlFlow::Continue(());
        }

        let subqueries_that_select_from_sharded_tables: Vec<Node<'_>> = {
            let mut subqueries_that_select_from_sharded_tables: Vec<Node<'_>> = Vec::new();
            let mut amount_of_sharded_tables_in_subqueries: usize = 0;

            for subquery in subqueries_in_or_clause {
                let Some(amount_of_sharded_tables_in_subquery) =
                    Self::count_sharded_tables_if_the_rest_are_omnisharded(
                        self.schema,
                        schema_lookup,
                        &self.tables_in_select_and_nested_selects(subquery),
                    )
                else {
                    return ControlFlow::Continue(());
                };

                if amount_of_sharded_tables_in_subquery == 0 {
                    continue;
                }

                let do_subqueries_only_select_omni_tables: bool =
                    Self::count_sharded_tables_if_the_rest_are_omnisharded(
                        self.schema,
                        schema_lookup,
                        &self.tables_in_nested_selects_only(subquery),
                    ) == Some(0);

                if !do_subqueries_only_select_omni_tables {
                    return ControlFlow::Continue(());
                }

                amount_of_sharded_tables_in_subqueries += amount_of_sharded_tables_in_subquery;
                subqueries_that_select_from_sharded_tables.push(subquery);
            }

            let is_every_sharded_table_selected_in_subqueries: bool =
                Self::count_sharded_tables_if_the_rest_are_omnisharded(
                    self.schema,
                    schema_lookup,
                    self.tables(),
                ) == Some(amount_of_sharded_tables_in_subqueries);

            if !is_every_sharded_table_selected_in_subqueries {
                return ControlFlow::Continue(());
            }

            subqueries_that_select_from_sharded_tables
        };

        let explain_entries_before_subquery_searches: Option<usize> =
            self.explain.as_ref().map(Vec::len);

        let shard_corresponding_to_each_subquery: Vec<Option<usize>> =
            subqueries_that_select_from_sharded_tables
                .into_iter()
                .map(|subquery| match self.search_stmt(subquery) {
                    ControlFlow::Break(Ok(Shard::Direct(shard))) => Some(shard),
                    ControlFlow::Break(Ok(Shard::All | Shard::Multi(_)) | Err(_))
                    | ControlFlow::Continue(()) => None,
                })
                .collect::<Vec<_>>();

        let shard_shared_by_all_subqueries: Option<usize> = shard_corresponding_to_each_subquery
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .and_then(|shards| shards.into_iter().all_equal_value().ok());

        match shard_shared_by_all_subqueries {
            Some(shard) => ControlFlow::Break(Ok(Shard::Direct(shard))),
            None => {
                if let (Some(explain), Some(explain_entries_before_subquery_searches)) = (
                    self.explain.as_mut(),
                    explain_entries_before_subquery_searches,
                ) {
                    explain.truncate(explain_entries_before_subquery_searches);
                }

                ControlFlow::Continue(())
            }
        }
    }

    fn tables_in_select_and_nested_selects(&self, node: Node<'a>) -> Vec<Table<'a>> {
        let mut walk = Walk::default();
        self.walk_stmt(node, &mut walk);
        walk.tables
    }

    fn tables_in_nested_selects_only(&self, select: Node<'a>) -> Vec<Table<'a>> {
        let Node::SelectStmt(outer_select) = select else {
            return Vec::new();
        };
        let mut tables = Vec::new();
        walk::walk_manual::<()>(select, |node| match node {
            Node::SelectStmt(nested_select) if !ptr::eq(nested_select, outer_select) => {
                tables.extend(self.tables_in_select_and_nested_selects(node));
                Recurse::no()
            }
            _ => Recurse::yes(),
        });
        tables
    }

    fn count_sharded_tables_if_the_rest_are_omnisharded(
        schema: &ShardingSchema,
        schema_lookup: SchemaLookupContext<'_>,
        tables: &[Table<'_>],
    ) -> Option<usize> {
        let SchemaLookupContext {
            db_schema,
            user,
            search_path,
        } = schema_lookup;

        tables.iter().try_fold(0, |count_of_sharded_tables, table| {
            let is_sharded = schema
                .tables
                .is_table_sharded(*table, db_schema, user, search_path);

            let is_omnisharded = schema.tables.omnishards().contains_key(table.name)
                || db_schema.is_ordinary_table_without_parent_or_child_tables(
                    *table,
                    user,
                    search_path,
                );

            if !is_sharded && !is_omnisharded {
                return None;
            }

            Some(count_of_sharded_tables + usize::from(is_sharded))
        })
    }

    /// Use a WHERE value on an omnisharded table to constrain a joined
    /// sharded table. With companies omnisharded and local_companies sharded
    /// on org_id, this query routes using local_companies.org_id = 7:
    ///
    /// ```sql
    /// SELECT count(*) FROM companies c
    /// LEFT JOIN local_companies l ON l.org_id = c.org_id AND l.id = c.id
    /// WHERE c.org_id = 7 AND l.id IS NULL;
    /// ```
    /// The join equality connects c.org_id to l.org_id, so we compute the
    /// shard using local_companies' sharding rule, not companies' config.
    /// IN lists use the same rule for every value and combine their shards.
    /// Without that equality (e.g. ON l.id = c.id alone), c.org_id = 7
    /// doesn't constrain a sharded key, and existing fallback routing applies.
    ///
    /// Putting the value only in ON does not filter the preserved companies:
    ///
    /// ```sql
    /// SELECT * FROM companies c
    /// LEFT JOIN local_companies l ON l.org_id = c.org_id AND c.org_id = 7;
    /// ```
    /// Companies from other orgs still appear with NULL local_companies
    /// columns, so this function only uses WHERE predicates. Likewise,
    /// WHERE c.org_id = 7 OR c.id = 1 cannot restrict the query to org 7.
    fn search_joined_key(
        &mut self,
        node: Node<'a>,
        ctx: &SearchContext<'a>,
    ) -> ControlFlow<Result<Shard, Error>> {
        match node {
            Node::BoolExpr(expr) if expr.boolop == nodes::BoolExprType::AND_EXPR => {
                for arg in expr.args() {
                    self.search_joined_key(arg, ctx)?;
                }
            }
            Node::A_Expr(expr)
                if matches!(expr.kind, nodes::A_Expr_Kind::AEXPR_NOT_DISTINCT)
                    || matches!(
                        expr.kind,
                        nodes::A_Expr_Kind::AEXPR_OP
                            | nodes::A_Expr_Kind::AEXPR_IN
                            | nodes::A_Expr_Kind::AEXPR_OP_ANY
                    ) && expr
                        .name()
                        .into_iter()
                        .exactly_one()
                        .ok()
                        .and_then(Node::as_str)
                        == Some("=") =>
            {
                for (column, value) in [(expr.lexpr(), expr.rexpr()), (expr.rexpr(), expr.lexpr())]
                {
                    let Ok(column) = Column::try_from(column) else {
                        continue;
                    };
                    if !ctx
                        .resolve_column(column)
                        .table
                        .is_some_and(|table| self.schema.tables.omnishards().contains_key(table))
                    {
                        continue;
                    }
                    let values = match value {
                        Node::NodeList(list) => Either::Left(list.into_iter()),
                        value => Either::Right(std::iter::once(value)),
                    };
                    // Every list entry must be understood: routing from only
                    // the known values could omit shards needed by the rest.
                    let Ok(values) = values.map(Value::try_from).collect::<Result<Vec<_>, _>>()
                    else {
                        continue;
                    };
                    for (from, to) in &ctx.joined_columns {
                        if *from != column {
                            continue;
                        }
                        let shards = values
                            .iter()
                            .map(|value| self.compute_shard_with_ctx(*to, value.clone(), ctx))
                            .collect::<Result<Vec<_>, _>>()
                            .break_err()?;
                        // Resolve every value above so all pending lookups
                        // are recorded, even if an earlier value has no shard.
                        if let Some(shards) = shards.into_iter().collect::<Option<Vec<_>>>()
                            && let Some(shard) = Self::converge(&shards)
                        {
                            return ControlFlow::Break(Ok(shard));
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn search_expr(
        &mut self,
        node: Node<'a>,
        ctx: &SearchContext<'a>,
    ) -> ControlFlow<Result<Shard, Error>, Option<SearchResult<'a>>> {
        match node {
            // Value types - these are leaf nodes representing actual values
            Node::A_Const(_) | Node::ParamRef(_) | Node::TypeCast(_) => {
                ControlFlow::Continue(Value::try_from(node).map(SearchResult::Value).ok())
            }

            Node::ColumnRef(c) => {
                let mut column = Column::try_from(c).break_err()?;

                // Don't route by the columns belonging to fetched rows (`StatementParser::aliases_of_fetched_rows`)
                //
                // TODO: We shouldn't route by the columns belonging to the derived tables that clients write either, unless those columns are sharding keys corresponding to the body of something inside
                // We skip the fetched rows here because we can't tell those two cases apart yet
                let belongs_to_fetched_rows = match column.table {
                    Some(table) => {
                        self.aliases_of_fetched_rows
                            .iter()
                            .any(|alias| alias == table)
                            && !ctx.tables.iter().any(|table_in_from| {
                                table_in_from.alias.unwrap_or(table_in_from.name) == table
                            })
                    }
                    None => ctx.column_names_of_fetched_rows.contains(&column.name),
                };

                if belongs_to_fetched_rows {
                    return ControlFlow::Continue(None);
                }

                // If column has no table, qualify with context table
                if column.table().is_none()
                    && let Some(ref table) = ctx.table
                {
                    column.qualify(*table);
                }
                // In joins, a named sharding config can identify the owner
                // of an otherwise unqualified key. Only consider tables in
                // this query scope, and leave ambiguous keys unresolved.
                if column.table.is_none()
                    && let Ok(table) = ctx
                        .tables
                        .iter()
                        .filter(|table| {
                            self.get_sharded_table_by_name(
                                column.name,
                                Some(table.name),
                                table.schema,
                            )
                            .is_some_and(|config| config.name.is_some())
                        })
                        .exactly_one()
                {
                    // Keep the SQL reference until resolve_column resolves
                    // aliases; another table may use this table's name as an alias.
                    column.table = Some(table.alias.unwrap_or(table.name));
                    column.schema = table.schema;
                }
                ControlFlow::Continue(Some(SearchResult::Column(column)))
            }

            Node::NodeList(l) => ControlFlow::Continue(Some(SearchResult::Values(
                l.into_iter()
                    .filter_map(|n| Value::try_from(n).ok())
                    .collect(),
            ))),

            // Unrecognized expr. We can't determine the value to use for
            // routing, but we can still look for subselects that may determine
            // the route.
            _ => {
                let result = walk::walk_manual(node, |node| match node {
                    Node::SelectStmt(_) => {
                        if !self.ignore_subqueries {
                            self.search_stmt(node).map_continue(|_| Recurse::No)
                        } else {
                            Recurse::no()
                        }
                    }
                    _ => Recurse::yes(),
                })
                .transpose()
                .break_err()?;

                match result {
                    Some(shard) => ControlFlow::Break(Ok(shard)),
                    None => ControlFlow::Continue(None),
                }
            }
        }
    }

    // E.g., for id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) AS u(c1)), this returns the elements of the $1 array in the Bind as text (e.g., "1" and "2" for {1, 2}).
    //
    // This returns None if the expression is anything else (e.g., id = ANY (SELECT ..), or the SELECT returns u.c1 + 1), or if we can't read the array (e.g., we haven't received the Bind yet).
    fn array_elements_of_in_select_from_unnest(
        &self,
        sublink: &'a nodes::SubLink,
    ) -> Option<Vec<String>> {
        let Node::ColumnRef(_) = sublink.testexpr() else {
            return None;
        };

        let Node::SelectStmt(select_from_unnest) = sublink.subselect() else {
            return None;
        };

        // Postgres parses both id IN (SELECT ..) and id = ANY (SELECT ..) as an ANY_SUBLINK.
        // The difference is that IN leaves the operator name empty (while = ANY has "="), which is how we tell that this is an IN.
        if sublink.sub_link_type != nodes::SubLinkType::ANY_SUBLINK
            || !sublink.oper_name().is_empty()
        {
            return None;
        }

        let (array_param_ref, array_element_oid) =
            array_param_of_select_from_unnest(select_from_unnest)?;
        let array_bind_param = self
            .bind?
            .parameter((array_param_ref.number as usize).checked_sub(1)?)
            .ok()??;

        let array_elements_as_text = if array_bind_param.is_null() {
            vec![]
        } else {
            Array::decode_typed(
                array_bind_param.data(),
                array_bind_param.format(),
                array_element_oid,
            )
            .ok()?
            .elements()
            .iter()
            .filter(|array_element| !matches!(array_element, Datum::Null))
            .map(|array_element| {
                let array_element_text = array_element.encode(Format::Text).ok()?;
                String::from_utf8(array_element_text.to_vec()).ok()
            })
            .collect::<Option<Vec<_>>>()?
        };

        Some(array_elements_as_text)
    }

    /// Compute shard with alias resolution from context.
    fn compute_shard_with_ctx(
        &mut self,
        column: Column<'a>,
        value: Value<'_>,
        ctx: &SearchContext<'a>,
    ) -> Result<Option<Shard>, Error> {
        let resolved_column = ctx.resolve_column(column);

        let shard = self.compute_shard(resolved_column, value.clone())?;
        if let Some(ref shard) = shard {
            self.record_sharding_key(shard, resolved_column, &value);
        }
        Ok(shard)
    }

    /// If we're about to send a query round-robin, however, the SELECT provides the sharding key column,
    /// meaning that we don't have a way to know where the query should actually go, then we error.
    ///
    /// This function performs those checks to see if it qualifies for the error.
    fn select_sends_keys_without_shards(
        &self,
        stmt: &'a nodes::InsertStmt,
        sharded_table: &ShardedTable,
    ) -> bool {
        let Node::SelectStmt(select) = stmt.select_stmt() else {
            return false;
        };

        let waiting_for_bind = self.bind.is_none() && contains_param(Node::InsertStmt(stmt));

        self.schema.shards > 1
            && select.values_lists().is_empty()
            && sharded_table.insert_sends_key_column(stmt)
            && !self.insert_rewritten
            && !waiting_for_bind
    }

    /// Get column names from the INSERT statement, or look them up from schema if not specified.
    fn get_insert_columns(
        &self,
        stmt: &'a nodes::InsertStmt,
        ctx: &SearchContext<'a>,
    ) -> Result<Vec<&'a str>, Error> {
        // First try to get columns from the INSERT statement itself
        let cols = stmt
            .cols()
            .into_iter()
            .map(|n| match n {
                Node::ResTarget(r) => r.name().ok_or_else(|| Error::ColumnDecode),
                _ => Err(Error::ColumnDecode),
            })
            .collect::<Result<Vec<_>, _>>()?;

        if !cols.is_empty() {
            Ok(cols)
        // No columns specified in INSERT, try to look them up from schema
        } else if let (Some(table), Some(schema_lookup)) = (ctx.table, &self.schema_lookup)
            && let Some(relation) =
                schema_lookup
                    .db_schema
                    .table(table, schema_lookup.user, schema_lookup.search_path)
        {
            Ok(relation.column_names().collect())
        } else {
            // FIXME(sage): What scenarios are leading to us not being able
            // to look up the columns in the schema? This seems like it should
            // be an error.
            Ok(Vec::new())
        }
    }

    fn search_insert_stmt(&mut self, stmt: &'a nodes::InsertStmt) -> Result<Option<Shard>, Error> {
        let ctx = self.context_from_relation(stmt.relation());

        // Schema-based routing takes priority for INSERTs
        if let Some(table) = ctx.table
            && let Some(schema) = self.schema.schemas.get(table.schema())
        {
            return Ok(Some(schema.shard().into()));
        }

        if let Node::SelectStmt(select_stmt) = stmt.select_stmt() {
            // Get the column names from INSERT INTO table (col1, col2, ...) or from schema
            let columns = self.get_insert_columns(stmt, &ctx)?;

            let mut values_lists = select_stmt
                .values_lists()
                .into_iter()
                .map(|l| l.expect_node_list().into_iter());

            // Multi-row VALUES broadcasts to all shards
            if values_lists.len() > 1 {
                return Ok(Some(Shard::All));
            }

            // Grab either the single VALUES list or the targets list
            let targets = select_stmt
                .target_list()
                .into_iter()
                .map(|t| t.val())
                .collect();
            let row: Vec<_> = values_lists.next().map(|r| r.collect()).unwrap_or(targets);

            for (column_name, target_node) in columns.into_iter().zip(row) {
                let table_name = ctx.table.map(|t| t.name);
                let table_schema = ctx.table.and_then(|t| t.schema);
                let sharded_table =
                    self.get_sharded_table_by_name(column_name, table_name, table_schema);

                if let Ok(value) = Value::try_from(target_node)
                    && let Some(shard) = self.compute_shard_for_table(sharded_table, value)?
                {
                    return Ok(Some(shard));
                }
            }
        };

        // No sharding key literals being inserted, check if any subselects
        // determine the shard
        // FIXME(sage): This has no test coverage. Do we actually need/want this
        // behavior?
        let result = walk::walk_manual(Node::InsertStmt(stmt), |node| match node {
            Node::SelectStmt(_) => {
                self.search_stmt(node)?;
                Recurse::no()
            }
            _ => Recurse::yes(),
        });

        if let Some(shard) = result {
            return shard.map(Some);
        }

        // Round-robin fallback: if table is sharded but no sharding key found,
        // pick a shard at random
        let tables = Tables::new(self.schema);
        if let Some(table) = ctx.table
            && let Some(sharded_table) = tables.sharded(table)
        {
            if self.select_sends_keys_without_shards(stmt, sharded_table) {
                return Err(Error::InsertSelectWithoutShardingKey);
            }

            Ok(Some(Shard::Direct(round_robin::next(self.schema.shards))))
        } else {
            Ok(None)
        }
    }
}

fn contains_param(node: Node<'_>) -> bool {
    walk::walk_manual(node, |node| match node {
        Node::ParamRef(_) => ControlFlow::Break(()),
        _ => Recurse::yes(),
    })
    .is_some()
}

#[cfg(test)]
mod test {
    use crate::frontend::router::sharding::{Mapping, ShardedTable};
    use pgdog_config::{
        DataType, FlexibleType, ShardedMappingConfig, ShardedMappingList, SystemCatalogsBehavior,
    };

    use crate::backend::ShardedTables;
    use crate::net::messages::{Bind, bind::Parameter};

    use super::*;

    fn test_schema() -> ShardingSchema {
        ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![
                    ShardedTable {
                        column: "id".into(),
                        name: Some("sharded".into()),
                        ..Default::default()
                    },
                    ShardedTable {
                        column: "sharded_id".into(),
                        ..Default::default()
                    },
                    ShardedTable {
                        column: "list_id".into(),
                        mapping: Mapping::new(vec![ShardedMappingConfig::List(
                            ShardedMappingList {
                                values: vec![FlexibleType::Integer(1), FlexibleType::Integer(2)],
                                shard: 0,
                            },
                        )]),
                        ..Default::default()
                    },
                    // Schema-qualified sharded table with different column name
                    ShardedTable {
                        column: "tenant_id".into(),
                        name: Some("schema_sharded".into()),
                        schema: Some("myschema".into()),
                        ..Default::default()
                    },
                    // Sharding keys translated through a lookup table.
                    ShardedTable {
                        column: "org_id".into(),
                        name: Some("sharded_lookup".into()),
                        data_type: DataType::Varchar,
                        lookup_query: Some(ORG_LOOKUP_QUERY.into()),
                        ..Default::default()
                    },
                    ShardedTable {
                        column: "customer_id".into(),
                        name: Some("sharded_lookup_bigint".into()),
                        lookup_query: Some(CUSTOMER_LOOKUP_QUERY.into()),
                        ..Default::default()
                    },
                ],
                vec![],
                false,
                SystemCatalogsBehavior::default(),
            ),
            ..Default::default()
        }
    }

    /// Test helper.
    /// Returns what `is_joined_on_sharding_keys` returns for the first JOIN in `stmt`, where y is the table after JOIN
    /// E.g., we return true for SELECT * FROM sharded x JOIN sharded y ON x.id = y.id, since x.id and y.id are both sharding keys
    fn joined_on_sharding_keys(stmt: &str) -> bool {
        let schema = test_schema();
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let Node::SelectStmt(select) = stmt else {
            panic!("not a SELECT: {stmt:?}");
        };
        let Some(Node::JoinExpr(join)) = select.from_clause().into_iter().next() else {
            panic!("no JOIN");
        };
        let Node::RangeVar(first_table) = join.larg() else {
            panic!("no first table");
        };
        let name_of_first_table = first_table
            .alias()
            .and_then(|alias| alias.aliasname())
            .or(first_table.relname())
            .unwrap();
        StatementParser::new(stmt, None, &schema).is_joined_on_sharding_keys(
            join,
            "y",
            &[name_of_first_table],
        )
    }

    // This tests that we send JOINs on x.id = y.id to the shards as-is (without fetching y)
    // x and y are both the table `sharded` (sharded by id), so the rows that the JOIN joins on x.id = y.id fundamentally align to the same shard
    #[test]
    fn test_join_on_the_sharding_keys() {
        assert!(joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id = y.id"
        ));

        // y.id = x.id has the column belonging to the table after JOIN first, as Rails writes ON clauses (e.g., .. JOIN users ON users.account_id = accounts.id)
        assert!(joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON y.id = x.id"
        ));

        // Other conditions in AND (x.value = y.value) only remove rows from the JOIN, so x.id = y.id is still true for all rows that the JOIN joins
        assert!(joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id = y.id AND x.value = y.value"
        ));
    }

    // This tests that we fetch y if the JOIN can also join rows of x and y that are on different shards, or if we can't tell which columns the ON clause compares
    #[test]
    fn test_join_not_only_on_the_sharding_keys() {
        // If we have OR in the ON clause, the JOIN also joins rows with the same x.value and y.value but different ids (e.g., x.id = 1 and y.id = 2), which can be on different shards
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id = y.id OR x.value = y.value"
        ));

        // ON (x.id = y.id) IS NOT TRUE joins the rows where x.id and y.id differ (e.g., x.id = 1 and y.id = 2)
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON (x.id = y.id) IS NOT TRUE"
        ));

        // x.id = y.id + 1 and x.id > y.id join rows with different ids (e.g., x.id = 2 and y.id = 1)
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id = y.id + 1"
        ));
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id > y.id"
        ));

        // y.id = y.id compares y with itself, so the JOIN joins all rows of x with all rows of y where y.id isn't NULL (e.g., a row of x on Shard A with a row of y on Shard B)
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON y.id = y.id"
        ));

        // We don't look up whether id (without a table name) belongs to x or y
        // If id belongs to x, x.id = id joins all rows of x with all rows of y (as for y.id = y.id above)
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x JOIN sharded y ON x.id = id"
        ));

        // x(value, id) renames the first two columns of the table `sharded` to value and id
        // So x.id is the second column of `sharded`, which doesn't have to be the sharding key id
        // If x.id isn't the sharding key, x.id = y.id can join rows of x and y on different shards
        assert!(!joined_on_sharding_keys(
            "SELECT * FROM sharded x(value, id) JOIN sharded y ON x.id = y.id"
        ));
    }

    fn run_test(stmt: &str, bind: Option<&Bind>) -> Result<Option<Shard>, Error> {
        let schema = test_schema();
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, bind.map(Into::into), &schema);
        parser.shard()
    }

    /// Run the parser on a statement and return the computed shard along
    /// with the sharding key lookups that missed the cache.
    fn run_lookup_test(
        stmt: &str,
        bind: Option<&Bind>,
        schema: &ShardingSchema,
    ) -> (Option<Shard>, Vec<PendingLookup>) {
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, bind.map(Into::into), schema);
        let shard = parser.shard().unwrap();
        (shard, parser.take_pending_lookups())
    }

    fn org_lookup_table() -> LookupTable {
        LookupTable {
            schema: None,
            name: Some("sharded_lookup".into()),
            column: "org_id".into(),
        }
    }

    fn customer_lookup_table() -> LookupTable {
        LookupTable {
            schema: None,
            name: Some("sharded_lookup_bigint".into()),
            column: "customer_id".into(),
        }
    }

    const ORG_LOOKUP_QUERY: &str = "SELECT root_org_id FROM org_family_roots WHERE org_id = $1";
    const CUSTOMER_LOOKUP_QUERY: &str = "SELECT root_id FROM customer_roots WHERE customer_id = $1";

    fn varchar_shard(value: &str) -> Shard {
        crate::frontend::router::sharding::shard_value(value, &DataType::Varchar, 3, &vec![], 0)
    }

    #[test]
    fn test_simple_select() {
        let result = run_test("SELECT * FROM sharded WHERE id = 1", None);
        assert!(result.unwrap().is_some());
        let result = run_test(
            "SELECT * FROM sharded WHERE id IS NOT DISTINCT FROM 1",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_lookup_cache_hit_translates_key() {
        // The cache lives in the schema's sharded tables, so each
        // test schema starts empty.
        let schema = test_schema();
        schema.tables.lookup_cache().insert(
            org_lookup_table(),
            "org_child_hit".into(),
            "org_root_hit".into(),
        );

        let (shard, pending) = run_lookup_test(
            "SELECT * FROM sharded_lookup WHERE org_id = 'org_child_hit'",
            None,
            &schema,
        );

        // The translated value picks the shard, not the original.
        assert_ne!(
            varchar_shard("org_root_hit"),
            varchar_shard("org_child_hit")
        );
        assert_eq!(shard, Some(varchar_shard("org_root_hit")));
        assert!(pending.is_empty());
    }

    #[test]
    fn test_lookup_cache_hit_bind_parameter() {
        let schema = test_schema();
        schema.tables.lookup_cache().insert(
            org_lookup_table(),
            "org_child_bind".into(),
            "org_root_bind".into(),
        );

        let bind = Bind::new_params("", &[Parameter::new(b"org_child_bind")]);
        let (shard, pending) = run_lookup_test(
            "SELECT * FROM sharded_lookup WHERE org_id = $1",
            Some(&bind),
            &schema,
        );

        assert_eq!(shard, Some(varchar_shard("org_root_bind")));
        assert!(pending.is_empty());
    }

    #[test]
    fn test_lookup_cache_hit_binary_bind_parameter() {
        let schema = test_schema();
        schema
            .tables
            .lookup_cache()
            .insert(customer_lookup_table(), "42".into(), "1000".into());

        // Binary-format parameters are decoded to text before the lookup.
        let bind = Bind::new_params_codes(
            "",
            &[Parameter {
                len: 8,
                data: 42_i64.to_be_bytes().to_vec().into(),
            }],
            &[Format::Binary],
        );
        let (shard, pending) = run_lookup_test(
            "SELECT * FROM sharded_lookup_bigint WHERE customer_id = $1",
            Some(&bind),
            &schema,
        );

        let expected = crate::frontend::router::sharding::shard_value(
            "1000",
            &DataType::Bigint,
            3,
            &vec![],
            0,
        );
        assert_eq!(shard, Some(expected));
        assert!(pending.is_empty());
    }

    #[test]
    fn test_lookup_cache_hit_integer_key() {
        let schema = test_schema();
        schema
            .tables
            .lookup_cache()
            .insert(customer_lookup_table(), "42".into(), "1000".into());

        let (shard, pending) = run_lookup_test(
            "SELECT * FROM sharded_lookup_bigint WHERE customer_id = 42",
            None,
            &schema,
        );

        let expected = crate::frontend::router::sharding::shard_value(
            "1000",
            &DataType::Bigint,
            3,
            &vec![],
            0,
        );
        assert_eq!(shard, Some(expected));
        assert!(pending.is_empty());
    }

    #[test]
    fn test_lookup_cache_miss_records_pending() {
        let schema = test_schema();
        let (shard, pending) = run_lookup_test(
            "SELECT * FROM sharded_lookup WHERE org_id = 'org_child_miss'",
            None,
            &schema,
        );

        // Identity routing until the lookup is resolved.
        assert_eq!(shard, Some(varchar_shard("org_child_miss")));
        assert_eq!(
            pending,
            vec![PendingLookup {
                table: org_lookup_table(),
                query: ORG_LOOKUP_QUERY.into(),
                value: "org_child_miss".into(),
            }]
        );
    }

    #[test]
    fn test_select_with_and() {
        let result = run_test("SELECT * FROM sharded WHERE id = 1 AND name = 'foo'", None).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_or_returns_none() {
        // OR expressions can't determine a single shard
        let result = run_test("SELECT * FROM sharded WHERE id = 1 OR id = 2", None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_with_subquery() {
        let result = run_test(
            "SELECT * FROM sharded WHERE id IN (SELECT sharded_id FROM other WHERE sharded_id = 1)",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_cte() {
        let result = run_test(
            "WITH cte AS (SELECT * FROM sharded WHERE id = 1) SELECT * FROM cte",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_join() {
        let result = run_test(
            "SELECT * FROM sharded s JOIN other o ON s.id = o.sharded_id WHERE s.id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_type_cast() {
        let result = run_test("SELECT * FROM sharded WHERE id = '1'::int", None).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_from_subquery() {
        let result = run_test(
            "SELECT * FROM (SELECT * FROM sharded WHERE id = 1) AS sub",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_nested_cte() {
        let result = run_test(
            "WITH cte1 AS (SELECT * FROM sharded WHERE id = 1), \
             cte2 AS (SELECT * FROM cte1) \
             SELECT * FROM cte2",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_no_where_returns_none() {
        let result = run_test("SELECT * FROM sharded", None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_with_in_list() {
        let result = run_test("SELECT * FROM sharded WHERE id IN (1, 2, 3)", None).unwrap();
        // IN with multiple values should return a shard match
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_not_equals_returns_none() {
        // != operator is not supported for sharding
        let result = run_test("SELECT * FROM sharded WHERE id != 1", None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_with_greater_than_returns_none() {
        // > operator is not supported for sharding
        let result = run_test("SELECT * FROM sharded WHERE id > 1", None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_with_complex_and() {
        let result = run_test(
            "SELECT * FROM sharded WHERE id = 1 AND status = 'active' AND created_at > now()",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_left_join() {
        let result = run_test(
            "SELECT * FROM sharded s LEFT JOIN other o ON s.id = o.sharded_id WHERE s.id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_multiple_joins() {
        let result = run_test(
            "SELECT * FROM sharded s \
             JOIN other o ON s.id = o.sharded_id \
             JOIN third t ON o.id = t.other_id \
             WHERE s.id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_exists_subquery() {
        let result = run_test(
            "SELECT * FROM sharded WHERE EXISTS (SELECT 1 FROM other WHERE sharded_id = 1)",
            None,
        )
        .unwrap();
        // EXISTS subquery should find the shard condition inside
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_scalar_subquery() {
        // Scalar subquery where shard is determined by the subquery's WHERE clause
        let result = run_test(
            "SELECT * FROM sharded WHERE id = (SELECT sharded_id FROM other WHERE sharded_id = 1 LIMIT 1)",
            None,
        )
        .unwrap();
        // The subquery's sharded_id = 1 should be found
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_recursive_cte() {
        // Recursive CTEs have UNION - we look at the base case
        let result = run_test(
            "WITH RECURSIVE cte AS ( \
                SELECT * FROM sharded WHERE id = 1 \
                UNION ALL \
                SELECT s.* FROM sharded s JOIN cte c ON s.parent_id = c.id \
             ) SELECT * FROM cte",
            None,
        )
        .unwrap();
        // The base case has id = 1
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_union() {
        let result = run_test(
            "SELECT * FROM sharded WHERE id = 1 UNION SELECT * FROM sharded WHERE id = 2",
            None,
        )
        .unwrap();
        // UNION queries should find at least one shard
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_nested_subselects() {
        let result = run_test(
            "SELECT * FROM sharded WHERE id IN ( \
                SELECT * FROM other WHERE x IN ( \
                    SELECT y FROM third WHERE sharded_id = 1 \
                ) \
            )",
            None,
        )
        .unwrap();
        // The innermost subquery has sharded_id = 1
        assert!(result.is_some());
    }

    // Bound parameter tests

    #[test]
    fn test_bound_simple_select() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("SELECT * FROM sharded WHERE id = $1", Some(&bind)).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_and() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id = $1 AND name = 'foo'",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_or_returns_none() {
        let bind = Bind::new_params("", &[Parameter::new(b"1"), Parameter::new(b"2")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id = $1 OR id = $2",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_bound_select_with_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id IN (SELECT sharded_id FROM other WHERE sharded_id = $1)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_sharding_key_in_select_from_unnest_routes_like_in_list() {
        let in_select_from_unnest = "(SELECT u.c1 FROM unnest($1::pg_catalog._int8) AS u(c1))";
        let binary_array_with_null = pgdog_postgres_types::Array::new(
            vec![Datum::Bigint(1), Datum::Null, Datum::Bigint(2)],
            20,
        )
        .encode(Format::Binary)
        .unwrap();

        let text_and_binary_array_binds = [
            Bind::new_params("", &[Parameter::new(b"{1,NULL,2}")]),
            Bind::new_params_codes(
                "",
                &[Parameter::new(&binary_array_with_null)],
                &[Format::Binary],
            ),
        ];

        for array_bind in &text_and_binary_array_binds {
            for statement_up_to_in in [
                "SELECT * FROM sharded WHERE id IN",
                "UPDATE sharded SET name = 'foo' WHERE id IN",
                "DELETE FROM sharded WHERE name = 'foo' AND id IN",
            ] {
                let sorted_shards = |shard: Option<Shard>| match shard {
                    Some(Shard::Multi(mut shards)) => {
                        shards.sort();
                        shards
                    }
                    shard => panic!("expected two shards, found {shard:?}"),
                };

                let shards_of_in_list =
                    run_test(&format!("{statement_up_to_in} (1, 2)"), None).unwrap();
                let shards_of_in_select_from_unnest = run_test(
                    &format!("{statement_up_to_in} {in_select_from_unnest}"),
                    Some(array_bind),
                )
                .unwrap();

                assert_eq!(
                    sorted_shards(shards_of_in_select_from_unnest),
                    sorted_shards(shards_of_in_list)
                );
            }
        }

        let one_element_array_bind = Bind::new_params("", &[Parameter::new(b"{1}")]);
        assert_eq!(
            run_test(
                &format!("SELECT * FROM sharded WHERE id IN {in_select_from_unnest}"),
                Some(&one_element_array_bind)
            )
            .unwrap(),
            run_test("SELECT * FROM sharded WHERE id = 1", None).unwrap(),
        );
    }

    #[test]
    fn test_sharding_key_in_select_from_unnest_without_route() {
        let one_element_array_bind = Bind::new_params("", &[Parameter::new(b"{1}")]);
        let empty_array_bind = Bind::new_params("", &[Parameter::new(b"{}")]);
        let fractional_array_bind = Bind::new_params("", &[Parameter::new(b"{1.5,1.0}")]);

        for (statement, array_bind) in [
            // NOT IN matches the rows that *aren't* in the array, and those rows can be on any of these shards
            (
                "SELECT * FROM sharded WHERE id NOT IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) AS u(c1))",
                &one_element_array_bind,
            ),
            // Matches id = 2, not id = 1 (the SELECT adds 1 to the elements). Can't route with the array.
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 + 1 FROM unnest($1::pg_catalog._int8) AS u(c1))",
                &one_element_array_bind,
            ),
            // Matches no rows. Nothing to route with (empty array)
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) AS u(c1))",
                &empty_array_bind,
            ),
            // id is a bigint, but the array is numeric. Can't compute the shard of 1.5 for a bigint, so we skip the IN (no error to the client).
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._numeric) AS u(c1))",
                &fractional_array_bind,
            ),
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._float8) AS u(c1))",
                &fractional_array_bind,
            ),
            // $0 doesn't exist. Shouldn't panic.
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 FROM unnest($0::pg_catalog._int8) AS u(c1))",
                &one_element_array_bind,
            ),
            // The Bind only has $1; no array for $2
            (
                "SELECT * FROM sharded WHERE id IN (SELECT u.c1 FROM unnest($2::pg_catalog._int8) AS u(c1))",
                &one_element_array_bind,
            ),
        ] {
            assert_eq!(
                run_test(statement, Some(array_bind)).unwrap(),
                None,
                "{statement}"
            );
        }
    }

    #[test]
    fn test_varchar_sharding_key_in_select_from_unnest() {
        let acme_array_bind = Bind::new_params("", &[Parameter::new(b"{acme}")]);
        let shard_of_acme = run_test_with_column_data_type(
            "SELECT * FROM users WHERE tenant_id = 'acme'",
            None,
            DataType::Varchar,
        )
        .unwrap();

        assert!(matches!(shard_of_acme, Some(Shard::Direct(_))));
        assert_eq!(
            run_test_with_column_data_type(
                "SELECT * FROM users WHERE tenant_id IN (SELECT u.c1 FROM unnest($1::pg_catalog._text) AS u(c1))",
                Some(&acme_array_bind),
                DataType::Varchar,
            )
            .unwrap(),
            shard_of_acme,
        );

        // Postgres compares tenant_id with '1' (the bigint 1 casted to text), not with the '01' in the Bind. Can't route with the Bind.
        let zero_one_array_bind = Bind::new_params("", &[Parameter::new(b"{01}")]);
        assert_eq!(
            run_test_with_column_data_type(
                "SELECT * FROM users WHERE tenant_id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8::pg_catalog._text) AS u(c1))",
                Some(&zero_one_array_bind),
                DataType::Varchar,
            )
            .unwrap(),
            None,
        );
    }

    #[test]
    fn test_bound_select_with_cte() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH cte AS (SELECT * FROM sharded WHERE id = $1) SELECT * FROM cte",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_join() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded s JOIN other o ON s.id = o.sharded_id WHERE s.id = $1",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_type_cast() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("SELECT * FROM sharded WHERE id = $1::int", Some(&bind)).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_from_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM (SELECT * FROM sharded WHERE id = $1) AS sub",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_nested_cte() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH cte1 AS (SELECT * FROM sharded WHERE id = $1), \
             cte2 AS (SELECT * FROM cte1) \
             SELECT * FROM cte2",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_in_list() {
        let bind = Bind::new_params(
            "",
            &[
                Parameter::new(b"1"),
                Parameter::new(b"2"),
                Parameter::new(b"3"),
            ],
        );
        let result = run_test(
            "SELECT * FROM sharded WHERE id IN ($1, $2, $3)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_any_array() {
        // ANY($1) with an array parameter - $1 is a single array value like '{1,2,3}'
        // Array parameters route to all shards since we can't reliably parse them
        let bind = Bind::new_params("", &[Parameter::new(b"{1,2,3}")]);
        let result = run_test("SELECT * FROM sharded WHERE id = ANY($1)", Some(&bind)).unwrap();
        assert_eq!(result, Some(Shard::All));
    }

    #[test]
    fn test_bound_select_with_not_equals_returns_none() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("SELECT * FROM sharded WHERE id != $1", Some(&bind)).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_bound_select_with_greater_than_returns_none() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("SELECT * FROM sharded WHERE id > $1", Some(&bind)).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_bound_select_with_complex_and() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id = $1 AND status = 'active' AND created_at > now()",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_left_join() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded s LEFT JOIN other o ON s.id = o.sharded_id WHERE s.id = $1",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_multiple_joins() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded s \
             JOIN other o ON s.id = o.sharded_id \
             JOIN third t ON o.id = t.other_id \
             WHERE s.id = $1",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_exists_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE EXISTS (SELECT 1 FROM other WHERE sharded_id = $1)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_scalar_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id = (SELECT sharded_id FROM other WHERE sharded_id = $1 LIMIT 1)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_recursive_cte() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH RECURSIVE cte AS ( \
                SELECT * FROM sharded WHERE id = $1 \
                UNION ALL \
                SELECT s.* FROM sharded s JOIN cte c ON s.parent_id = c.id \
             ) SELECT * FROM cte",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_union() {
        let bind = Bind::new_params("", &[Parameter::new(b"1"), Parameter::new(b"2")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id = $1 UNION SELECT * FROM sharded WHERE id = $2",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_nested_subselects() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM sharded WHERE id IN ( \
                SELECT * FROM other WHERE x IN ( \
                    SELECT y FROM third WHERE sharded_id = $1 \
                ) \
            )",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_cte_and_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH cte AS (SELECT * FROM sharded WHERE id = $1) \
             SELECT * FROM cte WHERE id IN (SELECT sharded_id FROM other)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_multiple_ctes_and_subquery() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH cte1 AS (SELECT * FROM sharded WHERE id = $1), \
             cte2 AS (SELECT * FROM other WHERE sharded_id IN (SELECT id FROM cte1)) \
             SELECT * FROM cte2",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_cte_subquery_and_join() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "WITH cte AS (SELECT * FROM sharded WHERE id = $1) \
             SELECT c.*, o.* FROM cte c \
             JOIN other o ON c.id = o.sharded_id \
             WHERE o.x IN (SELECT y FROM third)",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    // Schema-qualified table tests

    #[test]
    fn test_select_with_schema_qualified_table() {
        let result = run_test(
            "SELECT * FROM myschema.schema_sharded WHERE tenant_id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_schema_qualified_alias() {
        let result = run_test(
            "SELECT * FROM myschema.schema_sharded s WHERE s.tenant_id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_bound_select_with_schema_qualified_alias() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "SELECT * FROM myschema.schema_sharded s WHERE s.tenant_id = $1",
            Some(&bind),
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_with_schema_qualified_join() {
        let result = run_test(
            "SELECT * FROM myschema.schema_sharded s \
             JOIN other o ON s.id = o.sharded_id WHERE s.tenant_id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_select_wrong_schema_returns_none() {
        let result = run_test(
            "SELECT * FROM otherschema.schema_sharded WHERE tenant_id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_wrong_schema_alias_returns_none() {
        let result = run_test(
            "SELECT * FROM otherschema.schema_sharded s WHERE s.tenant_id = 1",
            None,
        )
        .unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_select_with_any_array_literal() {
        let result = run_test("SELECT * FROM sharded WHERE id = ANY('{1, 2, 3}')", None).unwrap();
        // ANY with array literal routes to all shards
        assert_eq!(result, Some(Shard::All));
    }

    // UPDATE statement tests

    #[test]
    fn test_simple_update() {
        let result = run_test("UPDATE sharded SET name = 'foo' WHERE id = 1", None);
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_update_with_bound_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("UPDATE sharded SET name = 'foo' WHERE id = $1", Some(&bind));
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_update_with_and() {
        let result = run_test(
            "UPDATE sharded SET name = 'foo' WHERE id = 1 AND status = 'active'",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_update_no_where_returns_none() {
        let result = run_test("UPDATE sharded SET name = 'foo'", None);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn test_update_with_subquery() {
        let result = run_test(
            "UPDATE sharded SET name = 'foo' WHERE id IN (SELECT sharded_id FROM other WHERE sharded_id = 1)",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    // DELETE statement tests

    #[test]
    fn test_simple_delete() {
        let result = run_test("DELETE FROM sharded WHERE id = 1", None);
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_delete_with_bound_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test("DELETE FROM sharded WHERE id = $1", Some(&bind));
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_delete_with_and() {
        let result = run_test(
            "DELETE FROM sharded WHERE id = 1 AND status = 'active'",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_delete_no_where_returns_none() {
        let result = run_test("DELETE FROM sharded", None);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn test_delete_with_subquery() {
        let result = run_test(
            "DELETE FROM sharded WHERE id IN (SELECT sharded_id FROM other WHERE sharded_id = 1)",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_delete_with_cte() {
        let result = run_test(
            "WITH to_delete AS (SELECT id FROM sharded WHERE id = 1) DELETE FROM sharded WHERE id IN (SELECT id FROM to_delete)",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    // INSERT statement tests

    #[test]
    fn test_simple_insert_with_value() {
        let result = run_test("INSERT INTO sharded (id, name) VALUES (1, 'foo')", None);
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_with_bound_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"1"), Parameter::new(b"foo")]);
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES ($1, $2)",
            Some(&bind),
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_with_subquery_in_values() {
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES ((SELECT sharded_id FROM other WHERE sharded_id = 1), 'foo')",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_with_subquery_in_values_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES ((SELECT sharded_id FROM other WHERE sharded_id = $1), 'foo')",
            Some(&bind),
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_select() {
        let result = run_test(
            "INSERT INTO sharded (id, name) SELECT sharded_id, name FROM other WHERE sharded_id = 1",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_select_with_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "INSERT INTO sharded (id, name) SELECT sharded_id, name FROM other WHERE sharded_id = $1",
            Some(&bind),
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_with_cte() {
        let result = run_test(
            "WITH src AS (SELECT id, name FROM sharded WHERE id = 1) INSERT INTO sharded (id, name) SELECT id, name FROM src",
            None,
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_insert_no_sharding_key_uses_round_robin() {
        // When sharding key is missing but table is sharded, use round-robin
        let result = run_test("INSERT INTO sharded (name) VALUES ('foo')", None);
        std::assert_matches!(result.unwrap(), Some(Shard::Direct(_)));
    }

    #[test]
    fn test_insert_multi_row_broadcasts() {
        // Multi-row INSERTs should broadcast to all shards
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES (1, 'foo'), (2, 'bar')",
            None,
        );
        assert_eq!(result.unwrap(), Some(Shard::All));
    }

    #[test]
    fn test_insert_multi_row_with_params_broadcasts() {
        // Multi-row INSERTs with params should also broadcast
        let bind = Bind::new_params(
            "",
            &[
                Parameter::new(b"1"),
                Parameter::new(b"foo"),
                Parameter::new(b"2"),
                Parameter::new(b"bar"),
            ],
        );
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES ($1, $2), ($3, $4)",
            Some(&bind),
        );
        assert_eq!(result.unwrap(), Some(Shard::All));
    }

    #[test]
    fn test_insert_unsharded_table_returns_none() {
        // Unsharded table should return None (not round-robin)
        let result = run_test("INSERT INTO unsharded_table (name) VALUES ('foo')", None);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn test_insert_select_with_constant() {
        // INSERT ... SELECT where the sharding key is a constant in the SELECT target list
        let result = run_test("INSERT INTO sharded (id, name) SELECT 1, 'test'", None);
        assert!(matches!(result.unwrap(), Some(Shard::Direct(_))));
    }

    #[test]
    fn test_insert_select_with_constant_param() {
        // INSERT ... SELECT where the sharding key is a parameter in the SELECT target list
        let bind = Bind::new_params("", &[Parameter::new(b"1")]);
        let result = run_test(
            "INSERT INTO sharded (id, name) SELECT $1, 'test'",
            Some(&bind),
        );
        assert!(matches!(result.unwrap(), Some(Shard::Direct(_))));
    }

    #[test]
    fn test_insert_null_sharding_key_param_broadcasts() {
        // NULL sharding key as param should broadcast to all shards
        let bind = Bind::new_params("", &[Parameter::new_null(), Parameter::new(b"test")]);
        let result = run_test(
            "INSERT INTO sharded (id, name) VALUES ($1, $2)",
            Some(&bind),
        );
        assert_eq!(result.unwrap(), Some(Shard::All));
    }

    #[test]
    fn test_insert_null_sharding_key_literal_broadcasts() {
        // NULL sharding key as literal should broadcast to all shards
        let result = run_test("INSERT INTO sharded (id, name) VALUES (NULL, 'test')", None);
        assert_eq!(result.unwrap(), Some(Shard::All));
    }

    // Schema-based sharding fallback tests
    use crate::backend::replication::ShardedSchemas;
    use pgdog_config::sharding::ShardedSchema;

    fn run_test_with_schemas(stmt: &str, bind: Option<&Bind>) -> Result<Option<Shard>, Error> {
        let schema = ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![ShardedTable {
                    column: "id".into(),
                    name: Some("sharded".into()),
                    ..Default::default()
                }],
                vec![],
                false,
                SystemCatalogsBehavior::default(),
            ),
            schemas: ShardedSchemas::new(vec![
                ShardedSchema {
                    database: "test".to_string(),
                    name: Some("sales".to_string()),
                    shard: 1,
                    all: false,
                },
                ShardedSchema {
                    database: "test".to_string(),
                    name: Some("inventory".to_string()),
                    shard: 2,
                    all: false,
                },
            ]),
            ..Default::default()
        };
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, bind.map(Into::into), &schema);
        parser.shard()
    }

    #[test]
    fn test_schema_sharding_select_fallback() {
        // No sharding key in WHERE clause, but table is in a sharded schema
        let result = run_test_with_schemas("SELECT * FROM sales.products", None).unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_select_with_join() {
        // JOIN between tables in the same sharded schema
        let result = run_test_with_schemas(
            "SELECT * FROM sales.products p JOIN sales.orders o ON p.id = o.product_id",
            None,
        )
        .unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_update_fallback() {
        // No sharding key in WHERE clause, but table is in a sharded schema
        let result = run_test_with_schemas("UPDATE sales.products SET name = 'foo'", None).unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_delete_fallback() {
        // No sharding key in WHERE clause, but table is in a sharded schema
        let result = run_test_with_schemas("DELETE FROM sales.products", None).unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_insert_fallback() {
        // No sharding key in values, but table is in a sharded schema
        let result =
            run_test_with_schemas("INSERT INTO sales.products (name) VALUES ('foo')", None)
                .unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_with_subquery() {
        // Subquery references table in a sharded schema
        let result = run_test_with_schemas(
            "SELECT * FROM unsharded WHERE id IN (SELECT id FROM sales.products)",
            None,
        )
        .unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_schema_sharding_with_cte() {
        // CTE references table in a sharded schema
        let result = run_test_with_schemas(
            "WITH cte AS (SELECT * FROM sales.products) SELECT * FROM cte",
            None,
        )
        .unwrap();
        assert_eq!(result, Some(Shard::Direct(1)));
    }

    #[test]
    fn test_key_sharding_takes_precedence() {
        // Both key-based and schema-based sharding could match,
        // but key-based should take precedence
        let result = run_test_with_schemas("SELECT * FROM sharded WHERE id = 1", None).unwrap();
        // Key-based sharding returns a shard (not necessarily shard 1)
        assert!(result.is_some());
    }

    #[test]
    fn test_no_schema_no_key_returns_none() {
        // Table not in sharded schema and no sharding key
        let result = run_test_with_schemas("SELECT * FROM public.unknown", None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_schema_sharding_different_schemas() {
        // Different sharded schemas route to different shards
        let result1 = run_test_with_schemas("SELECT * FROM sales.products", None).unwrap();
        let result2 = run_test_with_schemas("SELECT * FROM inventory.items", None).unwrap();
        assert_eq!(result1, Some(Shard::Direct(1)));
        assert_eq!(result2, Some(Shard::Direct(2)));
    }

    // Column-only sharded table detection tests (using loaded schema)

    fn run_test_with_column_data_type(
        stmt: &str,
        bind: Option<&Bind>,
        data_type: DataType,
    ) -> Result<Option<Shard>, Error> {
        // Use column-only sharded table config (no table name)
        let schema = ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![ShardedTable {
                    column: "tenant_id".into(),
                    data_type,
                    // No table name - column-only config
                    ..Default::default()
                }],
                vec![],
                false,
                SystemCatalogsBehavior::default(),
            ),
            ..Default::default()
        };
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, bind.map(Into::into), &schema);
        parser.shard()
    }

    fn run_test_column_only(stmt: &str, bind: Option<&Bind>) -> Result<Option<Shard>, Error> {
        run_test_with_column_data_type(stmt, bind, Default::default())
    }

    #[test]
    fn test_column_only_select() {
        let result = run_test_column_only("SELECT * FROM users WHERE tenant_id = 1", None).unwrap();
        assert!(result.is_some(), "Should detect column-only sharding key");
    }

    #[test]
    fn test_column_with_unrecognized_expr() {
        let result = run_test_column_only(
            "SELECT * FROM users WHERE tenant_id = (($1->>'_shard_key'))::int4",
            Some(&Bind::new_params(
                "",
                &[Parameter::new(br#"{"_shard_key":1}"#)],
            )),
        );
        // If this test begins failing due to the addition of support for
        // routing based on json expressions, don't delete this test. Change
        // it to some other random unsupported expression
        std::assert_matches!(
            result,
            Ok(None),
            "Should not be able to route based on an unrecognized expr"
        );
    }

    #[test]
    fn test_column_with_text_value_sent_as_binary_and_cast() {
        let cast_result = run_test_with_column_data_type(
            "SELECT * FROM users WHERE tenant_id = $1::uuid",
            Some(&Bind::new_params_codes(
                "",
                &[Parameter::new(b"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")],
                &[Format::Binary],
            )),
            DataType::Uuid,
        )
        .unwrap();
        let text_result = run_test_with_column_data_type(
            "SELECT * FROM users WHERE tenant_id = $1",
            Some(&Bind::new_params_codes(
                "",
                &[Parameter::new(b"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")],
                &[Format::Text],
            )),
            DataType::Uuid,
        )
        .unwrap();
        // This test can be safely deleted or replaced if it begins failing
        // due to more intelligent handling of parameter types
        assert_eq!(
            cast_result, text_result,
            "Should treat text sent as binary cast to type identically to type sent as text"
        );
    }

    #[test]
    fn test_column_only_select_with_alias() {
        let result =
            run_test_column_only("SELECT * FROM users u WHERE u.tenant_id = 1", None).unwrap();
        assert!(
            result.is_some(),
            "Should detect column-only sharding key with alias"
        );
    }

    #[test]
    fn test_column_only_select_bound_param() {
        let bind = Bind::new_params("", &[Parameter::new(b"42")]);
        let result =
            run_test_column_only("SELECT * FROM users WHERE tenant_id = $1", Some(&bind)).unwrap();
        assert!(
            result.is_some(),
            "Should detect column-only sharding key with bound param"
        );
    }

    #[test]
    fn test_column_only_update() {
        let result =
            run_test_column_only("UPDATE users SET name = 'foo' WHERE tenant_id = 1", None)
                .unwrap();
        assert!(
            result.is_some(),
            "Should detect column-only sharding key in UPDATE"
        );
    }

    #[test]
    fn test_column_only_delete() {
        let result = run_test_column_only("DELETE FROM users WHERE tenant_id = 1", None).unwrap();
        assert!(
            result.is_some(),
            "Should detect column-only sharding key in DELETE"
        );
    }

    #[test]
    fn test_column_only_insert() {
        let result = run_test_column_only(
            "INSERT INTO users (tenant_id, name) VALUES (1, 'foo')",
            None,
        )
        .unwrap();
        assert!(
            result.is_some(),
            "Should detect column-only sharding key in INSERT"
        );
    }

    #[test]
    fn test_column_only_any_table() {
        // Column-only configs work with any table
        let result =
            run_test_column_only("SELECT * FROM unknown_table WHERE tenant_id = 1", None).unwrap();
        assert!(
            result.is_some(),
            "Column-only config should work with any table"
        );
    }

    #[test]
    fn test_column_only_wrong_column() {
        // Column-only config shouldn't match different column name
        let result = run_test_column_only("SELECT * FROM users WHERE other_id = 1", None).unwrap();
        assert!(
            result.is_none(),
            "Column-only config should not match different column, got {:?}",
            result
        );
    }

    // INSERT without column list tests
    use crate::backend::schema::Relation;
    use crate::backend::schema::columns::StatsColumn as SchemaColumn;
    use indexmap::IndexMap;

    fn make_test_schema_with_relation() -> crate::backend::Schema {
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            SchemaColumn {
                table_catalog: "test".into(),
                table_schema: "public".into(),
                table_name: "sharded".into(),
                column_name: "id".into(),
                column_default: String::new(),
                is_nullable: false,
                data_type: "bigint".into(),
                ordinal_position: 1,
                is_primary_key: true,
                is_generated: false,
                udt_schema: "pg_catalog".into(),
                udt_name: "int8".into(),
                foreign_keys: Vec::new(),
            }
            .into(),
        );
        columns.insert(
            "name".to_string(),
            SchemaColumn {
                table_catalog: "test".into(),
                table_schema: "public".into(),
                table_name: "sharded".into(),
                column_name: "name".into(),
                column_default: String::new(),
                is_nullable: true,
                data_type: "text".into(),
                ordinal_position: 2,
                is_primary_key: false,
                is_generated: false,
                udt_schema: "pg_catalog".into(),
                udt_name: "text".into(),
                foreign_keys: Vec::new(),
            }
            .into(),
        );
        let relation = Relation::test_table("public", "sharded", columns);
        let relations = HashMap::from([(("public".into(), "sharded".into()), relation)]);
        crate::backend::Schema::from_parts(vec!["public".into()], relations)
    }

    fn run_test_with_schema_lookup(
        stmt: &str,
        bind: Option<&Bind>,
    ) -> Result<Option<Shard>, Error> {
        let sharding_schema = ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![ShardedTable {
                    column: "id".into(),
                    name: Some("sharded".into()),
                    ..Default::default()
                }],
                vec![],
                false,
                SystemCatalogsBehavior::default(),
            ),
            ..Default::default()
        };
        let db_schema = make_test_schema_with_relation();
        let schema_lookup = SchemaLookupContext {
            db_schema: &db_schema,
            user: "test",
            search_path: None,
        };
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, bind.map(Into::into), &sharding_schema)
            .with_schema_lookup(schema_lookup);
        parser.shard()
    }

    #[test]
    fn test_insert_without_column_list() {
        // INSERT INTO sharded VALUES (1, 'test') should find sharding key from schema
        let result = run_test_with_schema_lookup("INSERT INTO sharded VALUES (1, 'test')", None);
        assert!(
            result.as_ref().unwrap().is_some(),
            "Should detect sharding key in INSERT without column list, got: {:?}",
            result
        );
    }

    #[test]
    fn test_insert_without_column_list_bound_param() {
        // INSERT INTO sharded VALUES ($1, $2) with bound params
        let bind = Bind::new_params("", &[Parameter::new(b"1"), Parameter::new(b"test")]);
        let result =
            run_test_with_schema_lookup("INSERT INTO sharded VALUES ($1, $2)", Some(&bind));
        assert!(
            result.as_ref().unwrap().is_some(),
            "Should detect sharding key in INSERT without column list (bound param), got: {:?}",
            result
        );
    }

    #[test]
    fn test_insert_without_column_list_null_key() {
        // INSERT INTO sharded VALUES (NULL, 'test') should broadcast
        let result = run_test_with_schema_lookup("INSERT INTO sharded VALUES (NULL, 'test')", None);
        assert_eq!(
            result.unwrap(),
            Some(Shard::All),
            "NULL sharding key should broadcast"
        );
    }

    // Omnisharded override tests
    use pgdog_config::OmnishardedTable;

    fn make_omnisharded_sharding_schema() -> ShardingSchema {
        // Column-only sharded table config (no table name specified)
        // This would normally match any table with a "tenant_id" column
        ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![ShardedTable {
                    column: "tenant_id".into(),
                    // No table name - column-only config
                    ..Default::default()
                }],
                vec![
                    OmnishardedTable {
                        name: "users".into(),
                        sticky_routing: false,
                    },
                    OmnishardedTable {
                        name: "sessions".into(),
                        sticky_routing: false,
                    },
                ],
                false,
                SystemCatalogsBehavior::default(),
            ),
            ..Default::default()
        }
    }

    fn make_omnisharded_db_schema() -> Schema {
        // Create a db_schema with tables that have the tenant_id column
        // This ensures that column-only sharding config would match these tables
        let mut relations = HashMap::new();

        // Helper to create a table with id and tenant_id columns
        let make_table = |table_name: &str| {
            let mut columns = IndexMap::new();
            columns.insert(
                "id".to_string(),
                SchemaColumn {
                    table_name: table_name.into(),
                    column_name: "id".into(),
                    ordinal_position: 1,
                    is_primary_key: true,
                    ..Default::default()
                }
                .into(),
            );
            columns.insert(
                "tenant_id".to_string(),
                SchemaColumn {
                    table_name: table_name.into(),
                    column_name: "tenant_id".into(),
                    ordinal_position: 2,
                    ..Default::default()
                }
                .into(),
            );
            Relation::test_table("public", table_name, columns)
        };

        // "users" table (omnisharded)
        relations.insert(("public".into(), "users".into()), make_table("users"));

        // "sessions" table (omnisharded)
        relations.insert(("public".into(), "sessions".into()), make_table("sessions"));

        // "orders" table (NOT omnisharded)
        relations.insert(("public".into(), "orders".into()), make_table("orders"));

        // "comments" table (NOT omnisharded, no tenant_id column)
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            SchemaColumn {
                table_name: "comments".into(),
                column_name: "id".into(),
                ordinal_position: 1,
                is_primary_key: true,
                ..Default::default()
            }
            .into(),
        );
        relations.insert(
            ("public".into(), "comments".into()),
            Relation::test_table("public", "comments", columns),
        );

        Schema::from_parts(vec!["public".into()], relations)
    }

    fn run_is_sharded_test(stmt: &str) -> bool {
        let schema = make_omnisharded_sharding_schema();
        let db_schema = make_omnisharded_db_schema();
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, None, &schema);
        parser.is_sharded(&db_schema, "test", None)
    }

    #[test]
    fn test_omnisharded_overrides_column_only_sharding() {
        // Table "users" is in omnisharded config and has tenant_id column
        // Even though column-only config would match, omnisharded should override
        let result = run_is_sharded_test("SELECT * FROM users WHERE tenant_id = 1");
        assert!(
            !result,
            "Omnisharded table should override column-only sharding config"
        );
    }

    #[test]
    fn test_omnisharded_overrides_for_multiple_omnisharded_tables() {
        // Both tables are in omnisharded config
        let result =
            run_is_sharded_test("SELECT * FROM users u JOIN sessions s ON u.id = s.user_id");
        assert!(
            !result,
            "Query with all omnisharded tables should return false"
        );
    }

    #[test]
    fn test_mixed_omnisharded_and_regular_table_is_sharded() {
        // "users" is omnisharded, but "orders" is not
        // Since not all tables are omnisharded, should check sharding config
        let result = run_is_sharded_test("SELECT * FROM users u JOIN orders o ON u.id = o.user_id");
        assert!(
            result,
            "Query with mixed omnisharded and regular tables should be sharded"
        );
    }

    #[test]
    fn test_omnisharded_joined_to_table_without_sharding_column_is_not_sharded() {
        // "users" is omnisharded and has tenant_id; "comments" is not
        // omnisharded and has no tenant_id, so it defaults to omnisharded.
        let result =
            run_is_sharded_test("SELECT * FROM users u JOIN comments c ON c.user_id = u.id");
        assert!(
            !result,
            "Omnisharded table with sharding column shouldn't make the join sharded"
        );
    }

    fn run_shard_test(stmt: &str) -> Option<Shard> {
        let schema = make_omnisharded_sharding_schema();
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let mut parser = StatementParser::new(stmt, None, &schema);
        parser.shard().unwrap()
    }

    #[test]
    fn test_omnisharded_table_sharding_key_is_ignored_in_join() {
        let shard = run_shard_test(
            "SELECT * FROM users u JOIN comments c ON c.user_id = u.id WHERE u.tenant_id = 1",
        );
        assert_eq!(
            shard, None,
            "Sharding key on an omnisharded table shouldn't route"
        );
    }

    #[test]
    fn test_sharded_table_sharding_key_routes_in_join_with_omnisharded() {
        let shard = run_shard_test(
            "SELECT * FROM users u JOIN orders o ON o.user_id = u.id WHERE o.tenant_id = 1",
        );
        assert!(
            matches!(shard, Some(Shard::Direct(_))),
            "Sharding key on a sharded table should still route"
        );
    }

    #[test]
    fn test_omnisharded_key_routes_through_join_equality() {
        let expected = run_shard_test("SELECT * FROM orders WHERE tenant_id = 7");
        assert!(matches!(expected, Some(Shard::Direct(_))));
        for query in [
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM users u LEFT JOIN orders o ON o.tenant_id = u.tenant_id WHERE 7 = u.tenant_id",
            "SELECT * FROM orders o RIGHT JOIN users u ON o.tenant_id = u.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM users u JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM orders o JOIN users u ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id IN (7)",
            "SELECT * FROM orders o RIGHT JOIN users u ON o.tenant_id = u.tenant_id WHERE u.tenant_id IN (7, 7)",
            "SELECT * FROM users u JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id IN (7)",
        ] {
            assert_eq!(run_shard_test(query), expected, "{query}");
        }
    }

    #[test]
    fn test_omnisharded_key_requires_unconditional_sharded_join_key() {
        for query in [
            // A key solely on an omnisharded table doesn't route.
            "SELECT * FROM users u JOIN comments c ON c.user_id = u.id WHERE u.tenant_id = 7",
            "SELECT * FROM users u JOIN orders o ON o.user_id = u.id WHERE u.tenant_id = 7",
            // The other side must itself be sharded on the equated column.
            "SELECT * FROM users u JOIN orders o ON o.user_id = u.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM users u JOIN sessions s ON s.tenant_id = u.tenant_id WHERE u.tenant_id = 7",
            // Conditional equalities can't constrain the entire result.
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id OR u.id = o.user_id WHERE u.tenant_id = 7",
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7 OR u.id = 1",
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id WHERE NOT (u.tenant_id = 7)",
            // ON alone doesn't filter preserved rows. Only infer toward
            // the nullable side of an outer join.
            "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id AND u.tenant_id = 7",
            "SELECT * FROM users u FULL JOIN orders o ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7",
            "SELECT * FROM orders o LEFT JOIN users u ON u.tenant_id = o.tenant_id WHERE u.tenant_id = 7",
        ] {
            assert_eq!(run_shard_test(query), None, "{query}");
            let query = query.replace("u.tenant_id = 7", "u.tenant_id IN (7)");
            assert_eq!(run_shard_test(&query), None, "{query}");
        }
    }

    #[test]
    fn test_omnisharded_joined_in_requires_all_values() {
        for predicate in [
            "IN (7, unknown_function())",
            "IN (7, u.id)",
            "IN (7, $1)",
            "NOT IN (7)",
        ] {
            let query = format!(
                "SELECT * FROM users u LEFT JOIN orders o ON u.tenant_id = o.tenant_id
                 WHERE u.tenant_id {predicate}"
            );
            assert_eq!(run_shard_test(&query), None, "{query}");
        }
    }

    #[test]
    fn test_omnisharded_joined_in_combines_shards() {
        let expected: HashSet<_> = [7, 8, 9]
            .into_iter()
            .map(|id| {
                let Some(Shard::Direct(shard)) =
                    run_shard_test(&format!("SELECT * FROM orders WHERE tenant_id = {id}"))
                else {
                    panic!("a single key should route directly");
                };
                shard
            })
            .collect();
        assert!(expected.len() > 1);
        let Some(Shard::Multi(shards)) = run_shard_test(
            "SELECT * FROM users u JOIN orders o ON u.tenant_id = o.tenant_id
             WHERE u.tenant_id IN (7, 8, 9)",
        ) else {
            panic!("the list should route to multiple shards");
        };
        assert_eq!(shards.into_iter().collect::<HashSet<_>>(), expected);
    }

    #[test]
    fn test_non_omnisharded_table_is_sharded() {
        // Table "orders" is not in omnisharded config and has tenant_id column
        // Should match the column-only sharding config
        let result = run_is_sharded_test("SELECT * FROM orders WHERE tenant_id = 1");
        assert!(
            result,
            "Non-omnisharded table with sharding column should be sharded"
        );
    }

    #[test]
    fn test_omnisharded_insert_not_sharded() {
        let result = run_is_sharded_test("INSERT INTO users (tenant_id, name) VALUES (1, 'test')");
        assert!(
            !result,
            "INSERT into omnisharded table should not be sharded"
        );
    }

    #[test]
    fn test_omnisharded_update_not_sharded() {
        let result = run_is_sharded_test("UPDATE users SET name = 'test' WHERE tenant_id = 1");
        assert!(!result, "UPDATE on omnisharded table should not be sharded");
    }

    #[test]
    fn test_omnisharded_delete_not_sharded() {
        let result = run_is_sharded_test("DELETE FROM users WHERE tenant_id = 1");
        assert!(
            !result,
            "DELETE from omnisharded table should not be sharded"
        );
    }

    /// Returns the shard for `stmt` where `aliases_of_fetched_rows` are the aliases that came with the request (`ClientRequest::aliases_of_fetched_rows`)
    fn run_test_with_fetched_rows(stmt: &str, aliases_of_fetched_rows: &[&str]) -> Option<Shard> {
        let schema = test_schema();
        let aliases_of_fetched_rows = aliases_of_fetched_rows
            .iter()
            .map(|alias| alias.to_string())
            .collect::<Vec<_>>();
        let raw = pg_raw_parse::parse(stmt).unwrap();
        let stmt = raw.stmts().next().unwrap();
        StatementParser::new(stmt, None, &schema)
            .with_aliases_of_fetched_rows(&aliases_of_fetched_rows)
            .shard()
            .unwrap()
    }

    /// The fetched rows in the form that we write into statements for JOINs
    const FETCHED_ROWS: &str =
        "(SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text) u(c1, c2))";

    // First, for cross-shard JOINs, we fetch the rows of the table (coming after JOIN) from all shards
    // We then put those rows in place of that table under an alias with the same exact name (or alias) as that table
    // This aims to test that we don't route by the columns belonging to those fetched rows
    #[test]
    fn test_columns_belonging_to_fetched_rows_dont_route() {
        // The fetched rows have the same name of the table `sharded`, which shading key is 'id'
        let named_like_a_sharded_table = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS sharded(id, value) ON x.value = sharded.value WHERE sharded.id = 5"
        );
        assert_eq!(
            run_test_with_fetched_rows(&named_like_a_sharded_table, &["sharded"]),
            None
        );

        // The column 'sharded_id' is a sharding key for all tables in the db (no explicit table specified for it)
        let column_without_a_table_in_the_config = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS y(sharded_id, value) ON x.value = y.value WHERE y.sharded_id = 5"
        );
        assert_eq!(
            run_test_with_fetched_rows(&column_without_a_table_in_the_config, &["y"]),
            None
        );

        // 'sharded_id' in the WHERE clause doesn't have an explicit alias for 'y'
        let column_without_a_table = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS y(sharded_id, value) ON x.value = y.value WHERE sharded_id = 5"
        );
        assert_eq!(
            run_test_with_fetched_rows(&column_without_a_table, &["y"]),
            None
        );

        // Inside the subquery, sharded.id refers to the fetched rows `sharded` in the statement around the subquery
        let reference_from_a_subquery = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS sharded(id, value) ON x.value = sharded.value WHERE EXISTS (SELECT 1 FROM third t WHERE t.value = x.value AND sharded.id = 5)"
        );
        assert_eq!(
            run_test_with_fetched_rows(&reference_from_a_subquery, &["sharded"]),
            None
        );
    }

    // This tests that we correctly route by columns that *DON'T* belong to fetched rows
    // E.g., the columns belonging to the first table in the JOIN
    #[test]
    fn test_fetched_rows_dont_change_how_other_columns_route() {
        // If they write the same derived table, we route by sharded.id = 5 (the request has no aliases of fetched rows)
        let derived_table_of_a_client = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS sharded(id, value) ON x.value = sharded.value WHERE sharded.id = 5"
        );
        assert_eq!(
            run_test_with_fetched_rows(&derived_table_of_a_client, &[]),
            run_test("SELECT * FROM sharded WHERE sharded.id = 5", None).unwrap()
        );

        // We route by x.id = 5 (x is the sharded table) not by y.sharded_id = 6 (the derived table)
        let key_of_the_first_table = format!(
            "SELECT * FROM sharded x JOIN {FETCHED_ROWS} AS y(sharded_id, value) ON x.value = y.value WHERE y.sharded_id = 6 AND x.id = 5"
        );
        assert_eq!(
            run_test_with_fetched_rows(&key_of_the_first_table, &["y"]),
            run_test("SELECT * FROM sharded x WHERE x.id = 5", None).unwrap()
        );
        assert_ne!(
            run_test_with_fetched_rows(&key_of_the_first_table, &[]),
            run_test_with_fetched_rows(&key_of_the_first_table, &["y"])
        );

        // We route by sharded.id = 5 (inside the subquery, the name "sharded" refers to the table `sharded` (not to the fetched rows))
        let table_with_the_same_name_in_a_subquery = format!(
            "SELECT * FROM other x JOIN {FETCHED_ROWS} AS sharded(id, value) ON x.value = sharded.value WHERE x.id IN (SELECT id FROM sharded WHERE sharded.id = 5)"
        );
        assert_eq!(
            run_test_with_fetched_rows(&table_with_the_same_name_in_a_subquery, &["sharded"]),
            run_test("SELECT * FROM sharded WHERE sharded.id = 5", None).unwrap()
        );
    }

    /// Example query:
    ///   SELECT id FROM teams
    ///   WHERE id IN (SELECT team_id FROM members WHERE tenant_id = 1 AND user_id = 7)
    ///      OR id IN (SELECT team_id FROM invites WHERE invitee_tenant = 1 AND invitee_id = 7)
    /// tables:
    /// - teams and invites are omnisharded (no tenant_id column)
    /// - members is sharded by tenant_id, which is NOT explicitly only on the members table (database-wide sharded on col tenant_id)
    ///
    /// We look for tenant_id in the loaded schema to find the sharded tables.
    /// We know that the shard corresponding to tenant 1 has all qualifying members rows required for this query plus all rows of teams and invites (as they're omnisharded).
    /// Therefore, we expect the query to go to the shard corresponding to tenant 1 only as it has everything needed for the query.
    #[test]
    fn test_or_with_both_sharded_and_omnisharded_subqueries_found_by_column_go_to_single_shard() {
        let sharding_schema = ShardingSchema {
            shards: 3,
            tables: ShardedTables::new(
                vec![ShardedTable {
                    column: "tenant_id".into(),
                    ..Default::default()
                }],
                vec![],
                false,
                SystemCatalogsBehavior::default(),
            ),
            ..Default::default()
        };

        let table = |name: &str, column_names: &[&str]| -> ((String, String), Relation) {
            let columns = column_names
                .iter()
                // (adds position idx to each)
                .zip(1..)
                .map(|(column_name, ordinal_position)| {
                    (
                        column_name.to_string(),
                        SchemaColumn {
                            table_name: name.into(),
                            column_name: column_name.to_string(),
                            ordinal_position,
                            ..Default::default()
                        }
                        .into(),
                    )
                })
                .collect();
            (
                ("public".into(), name.into()),
                Relation::test_table("public", name, columns),
            )
        };

        let db_schema = Schema::from_parts(
            vec!["public".into()],
            HashMap::from([
                table("teams", &["id", "name"]),
                table(
                    "invites",
                    &["id", "team_id", "invitee_tenant", "invitee_id"],
                ),
                table("members", &["tenant_id", "id", "team_id", "user_id"]),
            ]),
        );

        let shard = |stmt: &str| {
            let raw = pg_raw_parse::parse(stmt).unwrap();
            let stmt = raw.stmts().next().unwrap();
            StatementParser::new(stmt, None, &sharding_schema)
                .with_schema_lookup(SchemaLookupContext {
                    db_schema: &db_schema,
                    user: "test",
                    search_path: None,
                })
                .shard()
                .unwrap()
        };

        let shard_corresponding_to_tenant_1 = shard("SELECT * FROM members WHERE tenant_id = 1");
        assert!(matches!(
            shard_corresponding_to_tenant_1,
            Some(Shard::Direct(_))
        ));

        assert_eq!(
            shard(
                "SELECT id FROM teams
                 WHERE id IN (SELECT team_id FROM members WHERE tenant_id = 1 AND user_id = 7)
                    OR id IN (SELECT team_id FROM invites WHERE invitee_tenant = 1 AND invitee_id = 7)
                 ORDER BY id"
            ),
            shard_corresponding_to_tenant_1
        );
    }
}
