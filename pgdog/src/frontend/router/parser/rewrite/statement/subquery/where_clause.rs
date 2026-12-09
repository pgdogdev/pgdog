use pg_raw_parse::{
    Node,
    nodes::SubLink,
    walk::{self, Recurse},
};

use crate::frontend::router::parser::{
    StatementParser,
    rewrite::statement::{
        Error,
        insert::Subquery,
        subquery::{SubqueryRewrite, join_from::name_of},
    },
};

impl<'a, 'mem> SubqueryRewrite<'a, 'mem> {
    /// Returns the first subquery in the WHERE clause that we should fetch from the shards (to rewrite with) before we run the outer statement
    /// E.g., for SELECT * FROM users WHERE id > 0 AND status = 'VIP' AND id IN (SELECT user_id FROM orders), we return the subquery ref to orders
    /// We'll be able to process the second subquery when the statement goes through the parser again with that first subquery re-written
    /// with the rows that we fetched for it.
    pub(crate) fn handle_subquery_in_where(&mut self) -> Result<Option<Subquery>, Error> {
        for sub_link in sub_links_in_where(self.outer_stmt) {
            // Impossible to run subqueries by themselves that are dependent on outer query context
            // Therefore, we leave these subqueries in the statement as-is
            if refers_to_tables_outside_of_subquery(sub_link.subselect()) {
                continue;
            }

            if self.has_rows_on_other_shards_than_outer_statement(sub_link)? {
                return Ok(Some(Subquery::WhereClause {
                    location: sub_link.location,
                }));
            }
        }

        Ok(None)
    }

    /// Returns true if the subquery selects from sharded tables, and that the router can't send the subquery to the same shard as the statement around the subquery
    /// E.g., we return true for .. WHERE id = 1 AND id IN (SELECT user_id FROM orders WHERE state = 'CA') (as the orders from CA are present on all shards)
    /// We return false for .. IN (SELECT user_id FROM orders WHERE user_id = 1) (as both go to shard corresponding to the user id 1)
    fn has_rows_on_other_shards_than_outer_statement(
        &mut self,
        sub_link: &SubLink,
    ) -> Result<bool, Error> {
        let subselect = sub_link.subselect();

        // Is it sharded? if not, doesn't need to be separate (strictly for WHERE).
        // Note: this doesn't apply when we're dealing with INSERTs / etc, we'll
        // still want to evaluate not sharded things for stuff like INSERT split.
        let mut parser = StatementParser::new_that_ignore_subqueries(
            subselect,
            None,
            self.statement_rewrite.schema,
        );

        let is_subselect_sharded = parser.is_sharded(
            self.statement_rewrite.db_schema,
            self.statement_rewrite.user,
            None,
        );

        if is_subselect_sharded {
            if let Some(subselect_shard) =
                parser.shard().map_err(|_| Error::SubqueryShardingError)?
                && let Some(outer_statement_shard) = self.get_outer_statement_shard()
                && subselect_shard == *outer_statement_shard
            {
                // If they evaluate to the same shard, then we shouldn't send
                // them separately; proceed as-is.
                return Ok(false);
            }

            return Ok(true);
        }

        Ok(false)
    }
}

/// Returns the subqueries in the WHERE clause of `stmt` in order
/// E.g., for .. WHERE id > 0 AND NOT (id IN (SELECT user_id FROM orders)) AND (status = 'VIP' OR EXISTS (SELECT 1 FROM states)), we return the subquery targeting orders and then the subquery targeting states
/// If we have subqueries within these subqueries, we won't traverse inside; when these are separately executed, the router will continuously traverse through the entire parser again.
pub(crate) fn sub_links_in_where<'a>(stmt: Node<'a>) -> Vec<&'a SubLink> {
    let where_clause = match stmt {
        Node::SelectStmt(stmt) => stmt.where_clause(),
        Node::UpdateStmt(stmt) => stmt.where_clause(),
        Node::DeleteStmt(stmt) => stmt.where_clause(),
        _ => return vec![],
    };

    match where_clause {
        // statement doesn't have a WHERE clause (`walk_manual` panics for `Node::None`)
        Node::None => return vec![],
        // `walk_manual` only calls us for the nodes below `where_clause`
        Node::SubLink(sub_link) => return vec![sub_link],
        _ => {}
    }

    let mut sub_links = vec![];
    walk::walk_manual::<()>(where_clause, |node| match node {
        Node::SubLink(sub_link) => {
            sub_links.push(sub_link);
            Recurse::no()
        }
        _ => Recurse::yes(),
    });

    sub_links
}

/// Returns the subquery in the WHERE clause of `stmt` correspondign to `location` (`SubLink::location`)
pub(crate) fn sub_link_in_where_at_location<'a>(
    stmt: Node<'a>,
    location: i32,
) -> Option<&'a SubLink> {
    sub_links_in_where(stmt)
        .into_iter()
        .find(|sub_link| sub_link.location == location)
}

/// Returns true if `subselect` refers to tables that aren't in the FROM clause inside `subselect` (i.e., tables belonging to the statement around `subselect`)
/// E.g., we return true for SELECT 1 FROM status_pins p WHERE p.account_id = statuses.account_id and false for SELECT user_id FROM orders o WHERE o.state = 'CA'
/// We only check columns with a table name in front (for account_id alone, we'd have to look up which tables in the FROM clause have an account_id column)
fn refers_to_tables_outside_of_subquery(subselect: Node<'_>) -> bool {
    let mut names_in_from_clauses = vec![];
    let mut table_names_of_columns = vec![];

    walk::walk(subselect, |node| match node {
        Node::RangeVar(table) => names_in_from_clauses.extend(name_of(table)),
        Node::RangeSubselect(derived_table) => {
            names_in_from_clauses.extend(derived_table.alias().and_then(|alias| alias.aliasname()))
        }
        Node::RangeFunction(function) => {
            names_in_from_clauses.extend(function.alias().and_then(|alias| alias.aliasname()))
        }
        Node::CommonTableExpr(cte) => names_in_from_clauses.extend(cte.ctename()),

        // E.g., [p, account_id] for p.account_id and [public, status_pins, account_id] for public.status_pins.account_id
        Node::ColumnRef(column) => {
            let fields: Vec<Node<'_>> = column.fields().into_iter().collect();
            if let [.., Node::String(table_name), _column_name] = fields.as_slice() {
                table_names_of_columns.extend(table_name.sval());
            }
        }

        _ => {}
    });

    table_names_of_columns
        .into_iter()
        .any(|table_name| !names_in_from_clauses.contains(&table_name))
}
