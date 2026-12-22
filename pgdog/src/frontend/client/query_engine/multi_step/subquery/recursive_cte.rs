use std::ops::ControlFlow;

use pg_raw_parse::{
    Node,
    nodes::{FuncCall, SelectStmt},
    walk::{self, Recurse},
};
use pgdog_postgres_types::DataType;

use crate::{
    backend::schema::Schema,
    frontend::router::parser::{
        AggregateFunction,
        rewrite::statement::subquery::with_clause::{cte_names_of_statement, references_tables},
    },
};

/// Returns true if two values of `data_type` are equal only when the bytes of the two values are equal.
/// E.g., true for bigint, and false for numeric (Postgres treats 1.0 and 1.00 as equal).
pub(super) fn can_compare_by_bytes(data_type: DataType) -> bool {
    match data_type {
        DataType::Bigint
        | DataType::Integer
        | DataType::SmallInt
        | DataType::Bool
        | DataType::Uuid
        | DataType::Oid
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampTz
        | DataType::Text => true,

        DataType::Array(element_oid) => can_compare_by_bytes(DataType::from_oid(element_oid)),

        // Postgres treats these values as equal, e.g., 1.0 and 1.00 (numeric), 0 and -0 (real), '1 day' and '24 hours' (interval).
        DataType::Numeric
        | DataType::Real
        | DataType::DoublePrecision
        | DataType::Interval
        | DataType::Money
        | DataType::Inet
        | DataType::Cidr
        | DataType::Vector
        | DataType::Other(_) => false,
    }
}

/// Returns true if the `stmt` statement or some subselect we encounter in the `stmt` statement has LIMIT, OFFSET, DISTINCT, GROUP BY, HAVING, an aggregate or a window function, and references tables.
/// E.g., true for SELECT n.id FROM t, LATERAL (SELECT p.id FROM posts p WHERE p.id > t.id ORDER BY p.id LIMIT 1) n.
///
/// TODO(jkaczman): We also return true for SELECT queries that strictly reference omnisharded tables.
pub(super) fn has_select_with_limit_or_aggregate(stmt: Node<'_>, schema: &Schema) -> bool {
    let cte_names = cte_names_of_statement(stmt);

    let is_select_with_limit_or_aggregate = |node: Node<'_>| {
        matches!(node, Node::SelectStmt(select) if has_limit_or_aggregate(select, schema))
            && references_tables(node, &cte_names)
    };

    is_select_with_limit_or_aggregate(stmt)
        || walk::walk_manual(stmt, |node| {
            if is_select_with_limit_or_aggregate(node) {
                ControlFlow::Break(())
            } else {
                Recurse::yes()
            }
        })
        .is_some()
}

/// Returns true if the `select` query has LIMIT, OFFSET, DISTINCT, GROUP BY, HAVING, an aggregate (e.g., count(*)) or a window function (e.g., row_number() OVER ..).
/// We don't look at the SELECT queries inside the `select` query (e.g., WHERE id IN (SELECT ..)).
fn has_limit_or_aggregate(select: &SelectStmt, schema: &Schema) -> bool {
    let has_limit_or_aggregate_clause = !matches!(select.limit_count(), Node::None)
        || !matches!(select.limit_offset(), Node::None)
        || !select.distinct_clause().is_empty()
        || !select.group_clause().is_empty()
        || !matches!(select.having_clause(), Node::None)
        || !select.window_clause().is_empty();

    has_limit_or_aggregate_clause
        || walk::walk_manual(Node::SelectStmt(select), |node| match node {
            Node::SelectStmt(_) => Recurse::no(),
            Node::FuncCall(call) if call.over().is_some() || is_aggregate(call, schema) => {
                ControlFlow::Break(())
            }
            _ => Recurse::yes(),
        })
        .is_some()
}

/// Returns true if `call` calls an aggregate function, e.g., count(*) or array_agg(id ORDER BY id).
///
/// TODO(jkaczman): If `load_schema` is `off` in pgdog.toml, we only recognize the aggregates in `AggregateFunction::from_builtin_name` (e.g., count, but not array_agg).
fn is_aggregate(call: &FuncCall, schema: &Schema) -> bool {
    let has_aggregate_syntax = call.agg_star
        || call.agg_distinct
        || call.agg_within_group
        || !matches!(call.agg_filter(), Node::None)
        || !call.agg_order().is_empty();

    has_aggregate_syntax
        || call
            .funcname()
            .iter()
            .filter_map(Node::as_str)
            .next_back()
            .is_some_and(|name| AggregateFunction::from_name(name, schema).is_some())
}
