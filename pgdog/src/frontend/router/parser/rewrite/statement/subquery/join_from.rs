use std::ops::ControlFlow;

use itertools::Itertools;
use pg_raw_parse::{
    Node,
    nodes::{A_Expr_Kind, BoolExprType, JoinExpr, JoinType, RangeVar, SelectStmt},
    walk::{self, Recurse},
};

use crate::frontend::router::parser::{
    StatementParser, Table,
    rewrite::statement::{
        insert::{JoinFetch, Subquery},
        subquery::{
            SubqueryRewrite,
            with_clause::{cte_names_of_statement, strictly_references_ctes},
        },
    },
};

/// The table before the first JOIN keyword, e.g., users x in SELECT .. FROM users x JOIN orders y ON x.status = y.status
struct FirstTable<'a> {
    table: &'a RangeVar,
    /// True if the first table references a CTE, e.g., t in WITH t AS (..) SELECT .. FROM t JOIN orders y ON ..
    is_cte: bool,
}

/// The table after the JOIN keyword, e.g., orders y in SELECT .. FROM users x JOIN orders y ON x.status = y.status
/// We call orders y the right side of the JOIN and users x the first table
struct JoinRightSide<'a> {
    table: &'a RangeVar,
    /// The alias of the table (y in the example above), or the name of the table if the table doesn't have an alias (orders in .. JOIN orders ON orders.status = ..)
    name: &'a str,
    /// True if the right side references a CTE, e.g., t in WITH t AS (..) SELECT .. FROM orders y JOIN t ON ..
    is_cte: bool,
}

impl<'a, 'mem> SubqueryRewrite<'a, 'mem> {
    pub(crate) fn handle_subquery_in_join_from(&self) -> Vec<Subquery> {
        let cte_names = cte_names_of_statement(self.outer_stmt);

        let mut tables_to_fetch = self.tables_to_fetch_for_joins(self.outer_stmt, &cte_names);

        if let Node::SelectStmt(select) = self.outer_stmt {
            for lateral_select in lateral_selects(select, &cte_names) {
                tables_to_fetch.extend(self.tables_to_fetch_for_joins(lateral_select, &cte_names));
            }
        }

        tables_to_fetch
    }

    /// Returns the tables after the JOIN keyword in the `stmt` statement that we need to fetch from all of the shards first
    /// (before we can send the `stmt` statement to the shards with these rows in place of the tables).
    ///
    /// E.g., for SELECT .. FROM users x JOIN orders y ON x.status = y.status, we return orders y.
    /// Returns an empty list if the shards return the correct rows for `stmt` as-is, e.g., if the first table is omnisharded and `stmt` has no LEFT JOINs.
    fn tables_to_fetch_for_joins(&self, stmt: Node<'mem>, cte_names: &[&str]) -> Vec<Subquery> {
        let Some((first_table, joins)) = parse_joins(stmt, cte_names) else {
            return Vec::new();
        };

        let joins_in_from_clause: Vec<&JoinExpr> = joins.iter().map(|(join, _)| *join).collect();

        let fetch_joined_table = |right_side: &JoinRightSide<'_>| {
            Subquery::JoinFrom(JoinFetch {
                location: right_side.table.location,
                name: right_side.name.to_string(),
                columns: columns_needed_from_table(stmt, &joins_in_from_clause, right_side.name),
            })
        };

        if !first_table.is_cte && !self.is_table_sharded(first_table.table) {
            let has_left_joins = joins
                .iter()
                .any(|(join, _)| join.jointype == JoinType::JOIN_LEFT);

            if !has_left_joins {
                return Vec::new();
            }

            // LEFT JOINs return all rows from the first table and fill in columns for the right table (or NULL if no match)
            //
            // If the left table is omnisharded, and we're performing a LEFT JOIN, then for each sharded table part of the
            // LEFT JOIN we need to fetch every single row from all shards, and then inline those rows into the top-level statement
            // to be sent to some round-robin shard to be evaluated.
            //
            // Why do we need to fetch these? Why can't we run them as-is and then aggregate at the end?
            //
            // E.g., for SELECT s.state, u.id FROM states s LEFT JOIN users u ON u.state = s.state,
            // if the only user in CA is user 3 on Shard B:
            // - Shard A returns (CA, NULL)
            // - Shard B returns (CA, 3)
            //
            // If we were to look at the same situation on plain Postgres, it would only return (CA, 3),
            // meaning that, for this to return correctly, we'd have to drop the row (CA, NULL).
            //
            // However, we can't tell which rows to drop (the NULL isn't a giveaway):
            // - Example: in the situation where CA has no users at all, Postgres returns (CA, NULL), so some NULL rows are correct
            //
            // Regular JOINs don't have this problem (JOINs only return rows that match on both tables):
            // - for SELECT s.state, u.id FROM states s JOIN users u ON u.state = s.state, Shard A returns nothing and Shard B returns (CA, 3)
            // In this situation, since nothing is returned from the shard that didn't match, we can simply send them as-is and aggregate any rows
            // returned from the shards
            return joins
                .iter()
                .filter(|(_, right_side)| self.is_table_sharded(right_side.table))
                .map(|(_, right_side)| fetch_joined_table(right_side))
                .collect();
        }

        let parser = StatementParser::new(stmt, None, self.statement_rewrite.schema);

        // We traverse left to right.
        //
        // We don't fetch the first table; each shard uses its own rows that it already has for the first table.
        // We don't fetch omnisharded tables as they're present on all shards and don't need to be specially handled by us.
        // We don't fetch sharded tables if:
        //  - the JOIN compares their sharding key with the sharding key of the first table
        //  - or to some sharded table to their left that we didn't fetch (transitively, by this same rule)
        //
        // We fetch all other tables.
        //
        // E.g., in .. FROM users u LEFT JOIN orders o ON o.id = u.id LEFT JOIN orders m ON m.user_id = u.id,
        // - we don't fetch tables u and m
        // - we fetch table o
        let tables_to_fetch: Vec<&JoinRightSide<'_>> = {
            let mut names_of_tables_we_dont_fetch: Vec<&str> = Vec::new();

            // We don't read the column names in aliases such as users u(status, id), so we can't tell which columns belonging to table u are sharding keys
            if !first_table.is_cte
                && first_table
                    .table
                    .alias()
                    .is_none_or(|alias| alias.colnames().is_empty())
                && let Some(name_of_first_table) = name_of(first_table.table)
            {
                names_of_tables_we_dont_fetch.push(name_of_first_table);
            }

            // If the first table is a CTE, we don't fetch the first sharded table after INNER JOIN, e.g., posts p in .. FROM t JOIN posts p ON p.id = t.reply_to.
            // We send all rows of t to all of the shards in the bind parameters of unnest($1, ..).
            let as_is_sharded_table_loc: Option<i32> = if first_table.is_cte {
                joins
                    .iter()
                    .find(|(join, right_side)| {
                        !right_side.is_cte
                            && join.jointype == JoinType::JOIN_INNER
                            && self.is_table_sharded(right_side.table)
                    })
                    .map(|(_, right_side)| right_side.table.location)
            } else {
                None
            };

            let mut tables_to_fetch = Vec::new();

            for (join, right_side) in &joins {
                // We already put the rows of the CTEs into the statement (`handle_subquery_in_with_clause` runs first).
                if right_side.is_cte {
                    continue;
                }

                if !self.is_table_sharded(right_side.table)
                    || as_is_sharded_table_loc == Some(right_side.table.location)
                    || parser.is_joined_on_sharding_keys(
                        join,
                        right_side.name,
                        &names_of_tables_we_dont_fetch,
                    )
                {
                    names_of_tables_we_dont_fetch.push(right_side.name);
                } else {
                    tables_to_fetch.push(right_side);
                }
            }

            tables_to_fetch
        };

        tables_to_fetch
            .into_iter()
            .map(fetch_joined_table)
            .collect()
    }

    fn is_table_sharded(&self, table: &RangeVar) -> bool {
        self.statement_rewrite.schema.tables.is_table_sharded(
            Table::from(table),
            self.statement_rewrite.db_schema,
            self.statement_rewrite.user,
            self.statement_rewrite.search_path,
        )
    }
}

/// Returns the first table and the JOINs (from left to right) if `stmt` is SELECT .. FROM <first table> [LEFT | CROSS | NATURAL] JOIN <right side> .. [more JOINs] (without FOR UPDATE)
/// E.g., we return table users x and the JOINs with tables orders y and items z for SELECT .. FROM users x JOIN orders y ON .. JOIN items z ON ..
/// Returns None for all other statements, e.g., SELECT .. FROM users x RIGHT JOIN orders y ON ..
///
/// `cte_names` are the CTEs that the tables in the FROM clause can refer to (`cte_names_of_statement`).
fn parse_joins<'a>(
    stmt: Node<'a>,
    cte_names: &[&str],
) -> Option<(FirstTable<'a>, Vec<(&'a JoinExpr, JoinRightSide<'a>)>)> {
    let Node::SelectStmt(select) = stmt else {
        return None;
    };

    if !select.locking_clause().is_empty() {
        return None;
    }

    let Ok(Node::JoinExpr(last_join)) = select.from_clause().into_iter().exactly_one() else {
        return None;
    };

    // first table is at the bottom of the left sides
    // (Postgres parses x JOIN y JOIN z as: (x JOIN y) JOIN z)
    let mut joins = Vec::new();
    let mut join = last_join;
    let first_table = loop {
        if !matches!(join.jointype, JoinType::JOIN_INNER | JoinType::JOIN_LEFT) {
            return None;
        }

        joins.push((join, parse_right_side(join, cte_names)?));

        match join.larg() {
            Node::RangeVar(table) => {
                break FirstTable {
                    table,
                    is_cte: is_cte(table, cte_names),
                };
            }
            Node::JoinExpr(join_on_the_left) => join = join_on_the_left,
            _ => return None,
        }
    };

    joins.reverse();

    // TODO(jkaczman): We should handle the case where the first table isn't a CTE but some table after the JOIN keyword is a CTE.
    if !first_table.is_cte && joins.iter().any(|(_, right_side)| right_side.is_cte) {
        return None;
    }

    Some((first_table, joins))
}

/// Returns the SELECT queries inside LATERAL (..) in the FROM clause of the `select` query whose JOINs we fetch.
///
/// SELECT queries inside LATERAL (..) can refer to the tables that come before LATERAL in the FROM clause, e.g., to wt.id in
///
/// WITH wt AS (..) SELECT .. FROM wt,
/// LATERAL (
///     SELECT n.id FROM notifications n JOIN users u ON u.id = n.from_account_id WHERE n.id < wt.id
/// ) earlier_notifications
///
/// Postgres runs the SELECT query inside LATERAL once per every single row of the CTE wt:
/// - We can't fetch the rows of earlier_notifications first, since these rows depend on wt.id.
/// - We can fetch the rows of the table users u first (as we do for JOINs outside LATERAL), since these rows don't depend on wt.
///
/// We only return the SELECT query inside LATERAL if all of the items before LATERAL in the FROM clause strictly reference CTEs (e.g., wt or (SELECT .. FROM wt) w):
/// - We fetch the rows of the CTEs first.
/// - We rewrite the statement with these rows in place of the CTEs, e.g., WITH wt AS (SELECT .. FROM unnest($1, ..)).
/// - We send the rewritten statement to all of the shards.
/// - Shard A runs the SELECT query inside LATERAL for all rows of wt that we fetched from all of the shards and rewrote into the statement (with the notifications on Shard A).
///
/// We also skip the SELECT queries inside LATERAL that have a WITH clause (e.g., LATERAL (WITH c AS (..) SELECT ..))
/// since `cte_names` doesn't contain the names of these CTEs.
fn lateral_selects<'a>(select: &'a SelectStmt, cte_names: &[&str]) -> Vec<Node<'a>> {
    let mut lateral_selects = Vec::new();

    for from_item in select.from_clause() {
        if let Node::RangeSubselect(derived_table) = from_item
            && derived_table.lateral
            && let Node::SelectStmt(lateral_select) = derived_table.subquery()
            && lateral_select.with_clause().is_none()
        {
            lateral_selects.push(derived_table.subquery());
        }

        if !strictly_references_ctes(from_item, cte_names) {
            break;
        }
    }

    lateral_selects
}

/// Returns true if `table` references a CTE, e.g., t in WITH t AS (..) SELECT .. FROM t
fn is_cte(table: &RangeVar, cte_names: &[&str]) -> bool {
    table.schemaname().is_none()
        && table
            .relname()
            .is_some_and(|name| cte_names.contains(&name))
}

/// Returns the right side of `join` if the right side is a table, e.g., orders y in .. JOIN orders y ON ..
/// Returns None for all other right sides, e.g., .. JOIN (SELECT ..) y ON ..
/// We also return None for tables whose alias has column names (e.g., .. JOIN orders y(a, b) ON ..), since we don't put those column names in the alias of the fetched rows yet
fn parse_right_side<'a>(join: &'a JoinExpr, cte_names: &[&str]) -> Option<JoinRightSide<'a>> {
    match join.rarg() {
        Node::RangeVar(table) => match table.alias() {
            Some(alias) if alias.colnames().is_empty() => Some(JoinRightSide {
                table,
                name: alias.aliasname()?,
                is_cte: is_cte(table, cte_names),
            }),

            // If the table doesn't have an alias, column references use the name of the table (e.g., orders.id), so we use the name of the table as the alias of the fetched rows
            // We skip tables with a schema (e.g., public.orders), since public.orders.id couldn't refer to the fetched rows (aliases can't have a schema)
            None if table.schemaname().is_none() => Some(JoinRightSide {
                table,
                name: table.relname()?,
                is_cte: is_cte(table, cte_names),
            }),

            _ => None,
        },

        _ => None,
    }
}

/// Returns columns that `stmt` needs from `name` table in `join` (in the order of `stmt`)
/// E.g., for y in SELECT x.id, y.id FROM users x JOIN users y ON x.status = y.status, we return [id, status] (we then fetch SELECT y.id, y.status FROM users y)
///
/// Returns None if
/// - `stmt` could refer to columns belonging to y without 'y.' in front (e.g., status, y.*, whole row y, USING (status) or an alias from JOIN)
/// - another table in `stmt` is also called y, since y.status could then maybe be a column belonging to that table
/// - `stmt` doesn't need any columns belonging to y (e.g., .. CROSS JOIN users y), since the number of rows of y is the length of the unnest(..) arrays (one per column)
fn columns_needed_from_table(
    stmt: Node<'_>,
    joins: &[&JoinExpr],
    name: &str,
) -> Option<Vec<String>> {
    if joins
        .iter()
        .any(|join| join.is_natural || !join.using_clause().is_empty() || join.alias().is_some())
    {
        return None;
    }

    let mut columns: Vec<String> = Vec::new();
    let mut can_tell_columns = true;
    let mut tables_with_that_name = 0;

    walk::walk(stmt, |node| match node {
        Node::ColumnRef(column) => match column.fields().into_iter().collect_vec().as_slice() {
            [Node::String(table), Node::String(column)] => {
                if table.sval() == Some(name)
                    && let Some(column) = column.sval()
                    && !columns.iter().any(|seen| seen == column)
                {
                    columns.push(column.to_string());
                }
            }

            // x.* only refers to the columns belonging to x
            [Node::String(table), Node::A_Star(_)] if table.sval() != Some(name) => {}

            _ => can_tell_columns = false,
        },

        // Tables without an alias (e.g., orders in .. JOIN orders ON ..) have same name as table
        Node::RangeVar(table) if table.alias().is_none() && table.relname() == Some(name) => {
            tables_with_that_name += 1;
        }

        // aliases of tables, derived tables, functions and JOINs
        Node::Alias(alias) if alias.aliasname() == Some(name) => {
            tables_with_that_name += 1;
        }

        _ => {}
    });

    if !can_tell_columns || tables_with_that_name != 1 || columns.is_empty() {
        return None;
    }

    Some(columns)
}

/// Returns the alias of `table`, e.g., 'o' for orders o
/// If the table does not have an alias, we return the table's name, e.g.,
/// if we consider the prior example (without an alias), we would return 'orders'
pub(super) fn name_of(table: &RangeVar) -> Option<&str> {
    match table.alias() {
        Some(alias) => alias.aliasname(),
        None => table.relname(),
    }
}

/// Returns the table that starts at `location` in the SQL of `stmt`, e.g., orders y for the location 27 in SELECT * FROM users x JOIN orders y ON ..
pub(crate) fn table_at_location(stmt: Node<'_>, location: i32) -> Option<&RangeVar> {
    walk::walk_manual(stmt, |node| match node {
        Node::RangeVar(table) if table.location == location => ControlFlow::Break(table),
        _ => Recurse::yes(),
    })
}

/// The conditions that we add to the WHERE clause of the intermediate fetch of table after JOIN clause (cross-shard),
/// allowing us to only fetch rows belonging to that table that the statement actually needs to use
#[derive(Default)]
pub(crate) struct ConditionsLimitingFetch<'a> {
    /// The conditions that strictly compare column of fetched table to some value,
    /// e.g., y.username <> $2 in .. JOIN users y ON x.status = y.status AND y.username <> $2
    pub(crate) on_fetched_table: Vec<Node<'a>>,
    /// JOIN keys for rows in the first table that pass the WHERE clause condition
    ///
    /// E.g., for .. FROM users x JOIN users y ON x.status = y.status WHERE x.id = $1,
    /// we only fetch the rows in table y with y.status IN (SELECT x.status FROM users x WHERE x.id = $1)
    pub(crate) join_keys_of_first_table: Option<FilteredJoinKeysOfFirstTable<'a>>,
}

/// JOIN keys for rows belonging to the first table that pass the WHERE condition,
///
/// e.g., SELECT x.status FROM users x WHERE x.id = $1 for .. FROM users x JOIN users y ON x.status = y.status WHERE x.id = $1
/// (see fields below for context on example)
pub(crate) struct FilteredJoinKeysOfFirstTable<'a> {
    pub(crate) first_table: &'a RangeVar,
    pub(crate) first_table_name: &'a str,
    /// x.status
    pub(crate) first_table_column: &'a str,
    /// y.status
    pub(crate) fetched_table_column: &'a str,
    /// x.id = $1
    pub(crate) conditions_on_first_table: Vec<Node<'a>>,
}

impl<'a> ConditionsLimitingFetch<'a> {
    /// Returns the `ConditionsLimitingFetch` of the table at `location` in `stmt`
    pub(crate) fn new(stmt: Node<'a>, location: i32) -> Self {
        let cte_names = cte_names_of_statement(stmt);

        let join_of_fetched_table = |node: Node<'a>| -> Option<(
            &'a SelectStmt,
            FirstTable<'a>,
            &'a JoinExpr,
            JoinRightSide<'a>,
        )> {
            let Node::SelectStmt(select) = node else {
                return None;
            };

            let (first_table, joins) = parse_joins(node, &cte_names)?;

            let (join, fetched_table) = joins
                .into_iter()
                .find(|(_, right_side)| right_side.table.location == location)?;

            Some((select, first_table, join, fetched_table))
        };

        let join_of_fetched_table = join_of_fetched_table(stmt).or_else(|| {
            walk::walk_manual(stmt, |node| match join_of_fetched_table(node) {
                Some(found) => ControlFlow::Break(found),
                None => Recurse::yes(),
            })
        });

        let Some((select, first_table, join, fetched_table)) = join_of_fetched_table else {
            return Self::default();
        };

        let conditions_in_where = conditions_joined_with_and(select.where_clause());

        let on_fetched_table = conditions_joined_with_and(join.quals())
            .into_iter()
            .chain(conditions_in_where.iter().copied())
            .filter(|condition| {
                is_column_of_table_compared_to_value(*condition, fetched_table.name)
            })
            .collect();

        let join_keys_of_first_table = if first_table.is_cte {
            None
        } else {
            FilteredJoinKeysOfFirstTable::new(
                first_table.table,
                join,
                fetched_table.name,
                &conditions_in_where,
            )
        };

        Self {
            on_fetched_table,
            join_keys_of_first_table,
        }
    }
}

impl<'a> FilteredJoinKeysOfFirstTable<'a> {
    /// Returns the `FilteredJoinKeysOfFirstTable` for `join`, which joins `first_table` to `fetched_table_name`
    ///
    /// Returns None if
    /// - `conditions_in_where` doesn't have any conditions that compare column of the first table to some value
    ///   (we'd then fetch the JOIN keys of all rows of the first table)
    ///
    /// - ON doesn't compare column of the first table with column of the fetched table using `=` operator
    fn new(
        first_table: &'a RangeVar,
        join: &'a JoinExpr,
        fetched_table_name: &str,
        conditions_in_where: &[Node<'a>],
    ) -> Option<Self> {
        let first_table_name = name_of(first_table)?;

        let conditions_on_first_table: Vec<Node<'a>> = conditions_in_where
            .iter()
            .copied()
            .filter(|condition| is_column_of_table_compared_to_value(*condition, first_table_name))
            .collect();

        if conditions_on_first_table.is_empty() {
            return None;
        }

        let (first_table_column, fetched_table_column) =
            StatementParser::columns_equal_in_on_clause(join.quals())
                .into_iter()
                .flat_map(|(a, b)| [(a, b), (b, a)])
                .find_map(|(first, fetched)| {
                    (first.schema.is_none()
                        && fetched.schema.is_none()
                        && first.table == Some(first_table_name)
                        && fetched.table == Some(fetched_table_name))
                    .then_some((first.name, fetched.name))
                })?;

        Some(Self {
            first_table,
            first_table_name,
            first_table_column,
            fetched_table_column,
            conditions_on_first_table,
        })
    }
}

/// Returns conditions that `expr` joins with AND,
/// e.g., [x.id = 5, x.status = 'VIP'] for x.id = 5 AND x.status = 'VIP'
fn conditions_joined_with_and(expr: Node<'_>) -> Vec<Node<'_>> {
    match expr {
        Node::BoolExpr(and) if and.boolop == BoolExprType::AND_EXPR => and
            .args()
            .into_iter()
            .flat_map(conditions_joined_with_and)
            .collect(),
        Node::None => vec![],
        condition => vec![condition],
    }
}

/// Returns true if `condition` compares column of `table` to a constant or a parameter with an operator, e.g., y.id > $1 or y.status = 'VIP'
fn is_column_of_table_compared_to_value(condition: Node<'_>, table: &str) -> bool {
    let Node::A_Expr(expr) = condition else {
        return false;
    };

    if expr.kind != A_Expr_Kind::AEXPR_OP {
        return false;
    }

    let is_column_of_table = |node: Node<'_>| match node {
        Node::ColumnRef(column) => matches!(
            column.fields().into_iter().collect_vec().as_slice(),
            [Node::String(name), Node::String(_)] if name.sval() == Some(table)
        ),
        _ => false,
    };

    let is_value = |node: Node<'_>| matches!(node, Node::A_Const(_) | Node::ParamRef(_));

    (is_column_of_table(expr.lexpr()) && is_value(expr.rexpr()))
        || (is_value(expr.lexpr()) && is_column_of_table(expr.rexpr()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns true if `parse_joins` accepts `sql`
    /// E.g., we return true for SELECT * FROM a x JOIN b y ON x.c = y.c and false for SELECT * FROM a x RIGHT JOIN b y ON x.c = y.c
    ///
    /// `parse_joins` doesn't read the sharding config, so tables a and b don't have to be sharded tables in these tests
    fn is_rewritten(sql: &str) -> bool {
        let raw = pg_raw_parse::parse(sql).unwrap();
        let stmt = raw.stmts().next().unwrap();
        parse_joins(stmt, &cte_names_of_statement(stmt)).is_some()
    }

    // Returns the columns belonging to y that we fetch for `sql` (None for all columns)
    fn columns_needed(sql: &str) -> Option<Vec<String>> {
        let raw = pg_raw_parse::parse(sql).unwrap();
        let stmt = raw.stmts().next().unwrap();
        let (_, joins) = parse_joins(stmt, &cte_names_of_statement(stmt)).unwrap();
        let (join, right_side) = &joins[0];
        columns_needed_from_table(stmt, &[*join], right_side.name)
    }

    // This tests that we fetch the columns belonging to y that the statement needs (in the order of the statement)
    #[test]
    fn test_columns_needed_from_table() {
        assert_eq!(
            columns_needed(
                "SELECT x.id, y.id FROM a x JOIN b y ON x.c = y.c WHERE y.d > 1 ORDER BY y.e"
            ),
            Some(vec![
                "id".to_string(),
                "c".to_string(),
                "d".to_string(),
                "e".to_string()
            ])
        );

        // x.* only refers to the columns belonging to x
        assert_eq!(
            columns_needed("SELECT x.*, y.d FROM a x JOIN b y ON x.c = y.c"),
            Some(vec!["d".to_string(), "c".to_string()])
        );

        // Without an alias, the statement refers to the columns belonging to b as b.d and b.c
        assert_eq!(
            columns_needed("SELECT b.d FROM a x JOIN b ON x.c = b.c"),
            Some(vec!["d".to_string(), "c".to_string()])
        );
    }

    // This tests that we fetch all columns belonging to y (SELECT * FROM b y) if the statement could refer to columns belonging to y without 'y.' in front
    #[test]
    fn test_columns_needed_from_table_fetches_all_columns() {
        // d could be a column belonging to y (d doesn't have a table name)
        assert_eq!(
            columns_needed("SELECT d FROM a x JOIN b y ON x.c = y.c"),
            None
        );

        // y.* and the whole row y need all columns belonging to y
        assert_eq!(
            columns_needed("SELECT y.* FROM a x JOIN b y ON x.c = y.c"),
            None
        );
        assert_eq!(
            columns_needed("SELECT row_to_json(y) FROM a x JOIN b y ON x.c = y.c"),
            None
        );

        // USING (c) and NATURAL JOIN compare columns without table name present
        assert_eq!(
            columns_needed("SELECT y.d FROM a x JOIN b y USING (c)"),
            None
        );
        assert_eq!(columns_needed("SELECT y.d FROM a x NATURAL JOIN b y"), None);

        // j.d can be a column belonging to y
        assert_eq!(
            columns_needed("SELECT j.d FROM (a x JOIN b y ON x.c = y.c) j"),
            None
        );

        // In the subquery, y.d is a column belonging to c (c y has the name y too)
        assert_eq!(
            columns_needed(
                "SELECT y.d FROM a x JOIN b y ON x.c = y.c WHERE EXISTS (SELECT y.d FROM c y)"
            ),
            None
        );

        // The statement doesn't need any columns belonging to y, but we need at least one column to send the rows belonging to y
        assert_eq!(columns_needed("SELECT x.c FROM a x CROSS JOIN b y"), None);
    }

    // This tests that `parse_joins` accepts SELECT * FROM a x JOIN b y ON x.c = y.c
    // If a and b are sharded tables and c isn't the sharding key of both tables, we fetch y for this JOIN
    // Fetching y means that we read all rows of b from all shards first and then send the statement to all shards with those rows in place of b y
    // The tests below change parts of this statement (e.g., RIGHT JOIN instead of JOIN)
    #[test]
    fn test_join_is_rewritten() {
        assert!(is_rewritten("SELECT * FROM a x JOIN b y ON x.c = y.c"));

        // JOINs between three tables, where we fetch the tables that aren't joined on the sharding keys to a table that we don't fetch
        assert!(is_rewritten(
            "SELECT * FROM a x JOIN b y ON x.c = y.c JOIN d z ON z.c = y.c"
        ));
    }

    // This tests that `parse_joins` rejects the JOINs that we can't rewrite by fetching table y
    // We send these JOINs to the shards as-is
    #[test]
    fn test_joins_that_we_cant_rewrite() {
        // RIGHT JOIN also returns the rows of y that don't match any rows of x
        // If we fetched y, Shard A would join all rows of y with only the rows of x on Shard A
        // E.g., if the row of y with c = 5 only matches a row of x on Shard B, Shard A wouldn't find a row of x for c = 5 and would return (NULL, 5) for x.c and y.c
        // Postgres doesn't return (NULL, 5), since the row of y with c = 5 matches a row of x
        assert!(!is_rewritten(
            "SELECT * FROM a x RIGHT JOIN b y ON x.c = y.c"
        ));

        // FULL JOIN also returns the rows of y that don't match any rows of x
        // So if we fetched y, Shard A would return the same extra row (NULL, 5) as for RIGHT JOIN above
        assert!(!is_rewritten(
            "SELECT * FROM a x FULL JOIN b y ON x.c = y.c"
        ));

        // FOR UPDATE locks the rows of a and b that the statement reads
        // If we fetched y, the rewritten statement would read the rows of b from unnest(..) arrays instead of the table b, so Postgres wouldn't lock the rows of b
        assert!(!is_rewritten(
            "SELECT * FROM a x JOIN b y ON x.c = y.c FOR UPDATE"
        ));

        // LATERAL (SELECT c FROM b WHERE b.c = x.c) y runs the subquery once for each row of x and uses the x.c of that row
        // E.g., for the row of x with c = 5, y is SELECT c FROM b WHERE b.c = 5
        // For the row of x with c = 6, y is SELECT c FROM b WHERE b.c = 6
        // So y isn't one set of rows that we could fetch from all shards before we run the statement
        assert!(!is_rewritten(
            "SELECT * FROM a x JOIN LATERAL (SELECT c FROM b WHERE b.c = x.c) y ON true"
        ));
    }

    // This tests that `parse_joins` rejects the JOINs that we could rewrite by fetching table y, but don't rewrite yet
    //
    // Why aren't these JOINs in the subquery suite (tests/select.sql)?
    // Because the suite compares the rows that the client receives with the rows that Postgres returns
    // We send these JOINs to the shards as-is, so the client can receive different rows than Postgres returns
    #[test]
    fn test_joins_that_we_dont_rewrite_yet() {
        // Aliases can't have a schema, so we'd use b as the alias of the fetched rows
        // public.b.c in ON would then still refer to the table public.b, which isn't in the FROM of the rewritten statement
        assert!(!is_rewritten(
            "SELECT * FROM a x JOIN public.b ON x.c = public.b.c"
        ));

        // y(c, d) renames the first two columns of b to c and d
        // We don't put those column names in the alias of the fetched rows yet
        assert!(!is_rewritten(
            "SELECT * FROM a x JOIN b y(c, d) ON x.c = y.c"
        ));

        // We fetch y with SELECT * FROM b, so y has to be a table
        // For the derived table (SELECT c FROM b) y, we'd have to send the SELECT of the derived table instead
        assert!(!is_rewritten(
            "SELECT * FROM a x JOIN (SELECT c FROM b) y ON x.c = y.c"
        ));

        // We only fetch y if x is a sharded table
        // The sharding config only lists tables, so we can't tell whether the derived table (SELECT c FROM a) x is sharded
        assert!(!is_rewritten(
            "SELECT * FROM (SELECT c FROM a) x JOIN b y ON x.c = y.c"
        ));

        // FROM a x, b y joins the tables with a comma and a condition in WHERE, which we don't rewrite yet (only JOIN .. ON ..)
        assert!(!is_rewritten("SELECT * FROM a x, b y WHERE x.c = y.c"));

        // If we have WITH, names in FROM can refer to CTEs (here, b refers to the CTE b)
        // We'd fetch the table b instead of using the CTE b, so we don't rewrite JOINs with a table that has the name of a CTE
        assert!(!is_rewritten(
            "WITH b AS (SELECT 1 AS c) SELECT * FROM a x JOIN b y ON x.c = y.c"
        ));

        // We don't rewrite UPDATE .. FROM yet (only SELECTs)
        assert!(!is_rewritten(
            "UPDATE a SET c = y.c FROM b y WHERE a.c = y.c"
        ));
    }
}
