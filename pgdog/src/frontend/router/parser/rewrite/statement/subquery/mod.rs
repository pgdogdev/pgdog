//! Plan out subqueries by parsing them and determining what kind they are, as well as
//! getting the relevant SQL for us to send in our multi-step code.
use std::cell::OnceCell;

use pg_raw_parse::Node;

use crate::frontend::router::parser::{
    Shard, StatementParser, StatementRewrite,
    rewrite::statement::{Error, insert::Subquery},
};

pub(crate) mod from_clause;
pub(crate) mod insert_select;
pub(crate) mod join_from;
pub(crate) mod where_clause;
pub(crate) mod with_clause;

impl<'a> StatementRewrite<'a> {
    /// Handle planning Subqueries to later be executed and re-written by the multi step code.
    pub(crate) fn plan_subquery<'mem>(
        &mut self,
        outer_stmt: Node<'mem>,
    ) -> Result<Vec<Subquery>, Error> {
        let mut subquery_rewrite = SubqueryRewrite::new(outer_stmt, self);

        subquery_rewrite.plan_subquery()
    }
}

/// Handles parsing and planning subquery re-writes.
struct SubqueryRewrite<'a, 'mem> {
    // This is the outer statement's shard w/o factoring in any subselects / etc,
    // so that we can determine if the sharding key is present without recursing into subqueries.
    //
    // Compute outer statement Shard when needed.
    // After computed, store the outer statement's Shard for re-use.
    outer_shard: OnceCell<Option<Shard>>,

    // Store the outer statement's AST.
    outer_stmt: Node<'mem>,

    // Store the calling StatementRewrite, so that we can reference internal fields when calling the `StatementParser`
    statement_rewrite: &'a StatementRewrite<'a>,
}

impl<'a, 'mem> SubqueryRewrite<'a, 'mem> {
    fn new(outer_stmt: Node<'mem>, statement_rewrite: &'a StatementRewrite<'a>) -> Self {
        Self {
            outer_shard: OnceCell::new(),
            outer_stmt,
            statement_rewrite,
        }
    }

    fn plan_subquery(&mut self) -> Result<Vec<Subquery>, Error> {
        // Determine if the statement has a CTE.
        // e.g., WITH c AS (..) SELECT .. WHERE <col> IN (SELECT .. FROM c)
        if let Some(list_of_subqueries) = self.handle_subquery_in_with_clause()
            && !list_of_subqueries.is_empty()
        {
            return Ok(list_of_subqueries);
        }

        let where_clause_ctes = self.handle_ctes_in_where_clause_subquery();
        if !where_clause_ctes.is_empty() {
            return Ok(where_clause_ctes);
        }

        // Determine if there's a SubLink node in the WHERE clause of a SELECT / UPDATE / DELETE statement.
        if let Some(subquery) = self.handle_subquery_in_where()? {
            return Ok(vec![subquery]);
        }

        // Determine if there's a RangeSubselect within a FROM clause of a SELECT / UPDATE statement.
        if let Some(subquery) = self.handle_subquery_in_from_clause() {
            return Ok(vec![subquery]);
        }

        // Determine if there's a SELECT FROM in an INSERT.
        // E.g., INSERT INTO .. SELECT FROM generate_series(..)
        if let Some(subquery) = self.handle_subquery_in_insert_select() {
            return Ok(vec![subquery]);
        }

        // Determine if there are JOINs in the FROM clause of a SELECT where we have to fetch the tables after JOIN from all shards first
        // E.g., .. FROM users x JOIN orders y ON x.status = y.status
        let tables_to_fetch_for_joins: Vec<Subquery> = self.handle_subquery_in_join_from();
        if !tables_to_fetch_for_joins.is_empty() {
            return Ok(tables_to_fetch_for_joins);
        }

        Ok(vec![])
    }

    /// Returns the outer statement's Shard.
    /// If previously computed, immediately returns.
    /// If not previously computed, uses the `StatementParser` to compute, and then store it.
    pub(crate) fn get_outer_statement_shard(&mut self) -> Option<&Shard> {
        self.outer_shard
            .get_or_init(|| {
                // We skip the columns belonging to fetched rows (`StatementParser::aliases_of_fetched_rows`)
                // E.g., in .. JOIN (SELECT .. FROM unnest(..) ..) AS orders(user_id, status) ON .. WHERE orders.user_id = 5 AND x.status IN (SELECT ..),
                // orders.user_id = 5 has nothing to do with thinking about where to route the shard even if the `orders` table is sharded (as this is
                // a derived tables called `orders`)
                let mut parser = StatementParser::new_that_ignore_subqueries(
                    self.outer_stmt,
                    None,
                    self.statement_rewrite.schema,
                )
                .with_aliases_of_fetched_rows(self.statement_rewrite.aliases_of_fetched_rows);
                parser.shard().ok().flatten()
            })
            .as_ref()
    }
}
