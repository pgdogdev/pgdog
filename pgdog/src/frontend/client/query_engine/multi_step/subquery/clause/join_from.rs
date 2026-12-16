use pg_raw_parse::{
    Node, NodeMut,
    list::{self},
    make::{MemoryToken, Unique},
    nodes::{
        self, A_Star, Alias, BoolExpr, BoolExprType, RangeSubselect, RangeVar, SelectStmt, SubLink,
        SubLinkType,
    },
    transform,
};

use crate::{
    frontend::{
        client::query_engine::multi_step::SubqueryMulti,
        router::parser::rewrite::statement::{
            insert::JoinFetch,
            subquery::join_from::{ConditionsLimitingFetch, FilteredJoinKeysOfFirstTable},
        },
    },
    net::{Bind, DataRow, RowDescription},
};

impl<'a> SubqueryMulti<'a> {
    /// Puts the rows that we fetched from all shards (`data_rows`) in place of the table at `join_fetch.location`
    /// E.g., for SELECT .. FROM users x JOIN orders y ON x.status = y.status, we rewrite
    /// - .. JOIN orders y ON ..
    ///
    /// to
    /// - .. JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text) u(c1, c2)) AS y(id, status) ON ..
    ///
    /// The column names (id, status) are the names of the columns that the shards returned for SELECT * FROM orders y
    pub fn handle_join_from<'mem>(
        &self,
        join_fetch: &JoinFetch,
        mem: MemoryToken<'mem>,
        mut statement: Unique<'mem, Node<'mem>>,
        row_description: Option<&RowDescription>,
        data_rows: &[DataRow],
        new_bind: &mut Bind,
    ) -> Unique<'mem, Node<'mem>> {
        let Some(row_description) = row_description else {
            return statement;
        };

        let new_right_side = {
            let alias = {
                let mut alias = mem.make_node::<Alias>();
                alias
                    .as_mut()
                    .set_aliasname(Some(mem.copy_string(&join_fetch.name)));
                Self::make_alias(mem, &alias, row_description.clone())
            };

            let mut new_right_side = mem.make_node::<RangeSubselect>();
            new_right_side.as_mut().set_subquery(
                Self::new_select_with_unnest(
                    new_bind,
                    mem,
                    Node::None,
                    data_rows,
                    row_description,
                    &[],
                )
                .uncast(),
            );
            new_right_side.as_mut().set_alias(alias.as_option());
            new_right_side.uncast()
        };

        transform::transform(&mut statement, |node| match &*node {
            NodeMut::RangeVar(table) if table.location == join_fetch.location => {
                node.replace(mem.make_unique(new_right_side.as_ref()));
                None
            }
            _ => Some(node),
        });

        statement
    }

    /// Returns SELECT <the columns in `join_fetch.columns`> FROM `table` which send to all shards to fetch the rows belonging to `table`
    /// E.g., for SELECT x.id FROM users x JOIN orders y ON x.status = y.status, we return SELECT y.status FROM orders y
    /// If `join_fetch.columns` is None, we return SELECT * FROM orders y
    ///
    /// We only fetch the rows that pass `conditions_limiting_fetch`, e.g., SELECT y.status FROM orders y WHERE y.total > 100 for .. WHERE y.total > 100
    pub(crate) fn new_select_from_table<'mem>(
        mem: MemoryToken<'mem>,
        table: &RangeVar,
        join_fetch: &JoinFetch,
        conditions_limiting_fetch: ConditionsLimitingFetch<'_>,
    ) -> Unique<'mem, &'mem SelectStmt> {
        let target_list = match &join_fetch.columns {
            Some(columns) => {
                let targets: Vec<_> = columns
                    .iter()
                    .map(|column| {
                        let column = mem
                            .make_column_ref(mem.make_list(&[
                                mem.make_string(Some(&join_fetch.name)).uncast(),
                                mem.make_string(Some(column)).uncast(),
                            ]))
                            .uncast();
                        mem.make_res_target(None, mem.empty(), column)
                    })
                    .collect();
                mem.make_list(&targets)
            }

            None => {
                let star = mem
                    .make_column_ref(mem.make_list(&[mem.make_node::<A_Star>().uncast()]))
                    .uncast();
                mem.make_list(&[mem.make_res_target(None, mem.empty(), star)])
            }
        };

        let from_clause = mem.make_list(&[mem.make_unique(table).uncast()]);

        let where_clause = {
            let mut conditions: Vec<Unique<'mem, Node<'mem>>> = conditions_limiting_fetch
                .on_fetched_table
                .into_iter()
                .map(|condition| mem.make_unique(condition))
                .collect();

            if let Some(join_keys) = &conditions_limiting_fetch.join_keys_of_first_table {
                conditions.push(
                    join_keys
                        .to_condition_limiting_fetch(mem, &join_fetch.name)
                        .uncast(),
                );
            }

            Self::combine_conditions_with_and(mem, conditions)
        };

        let mut select = mem.make_node::<SelectStmt>();
        select.as_mut().set_target_list(target_list);
        select.as_mut().set_from_clause(from_clause);

        if let Some(where_clause) = where_clause {
            select.as_mut().set_where_clause(where_clause);
        }

        select
    }

    /// Returns `conditions` all joined with AND, e.g., if conditions are ([x.id = 5], [x.status = 'VIP']),
    /// we would return x.id = 5 AND x.status = 'VIP'
    ///
    /// If we receive a singular condition, returns that condition, and for no conditions, returns None
    fn combine_conditions_with_and<'mem>(
        mem: MemoryToken<'mem>,
        mut conditions: Vec<Unique<'mem, Node<'mem>>>,
    ) -> Option<Unique<'mem, Node<'mem>>> {
        match conditions.len() {
            0 => None,
            1 => conditions.pop(),
            _ => {
                let mut and = mem.make_node::<BoolExpr>();
                and.as_mut().set_boolop(BoolExprType::AND_EXPR);
                and.as_mut().set_args(mem.make_list(&conditions));
                Some(and.uncast())
            }
        }
    }
}

impl FilteredJoinKeysOfFirstTable<'_> {
    /// Returns an IN (SELECT ..) clause that limits the intermediae subquery fetch to the rows that the JOIN can actually use
    /// (instead of every possible row of the table), i.e., the rows with the JOIN keys of the rows of the first table that pass the WHERE condition
    ///
    /// E.g., for .. FROM users x JOIN users y ON x.status = y.status WHERE x.id = $1, we return y.status IN (SELECT x.status FROM users x WHERE x.id = $1)
    /// Without it, we'd fetch all rows of table y, although the JOIN only uses the rows from table y with the status of user $1
    ///
    /// PERF: the SELECT query inside IN (..) is a cross-shard subquery; this means we fetch the JOIN keys from the first table first, and then the rows of y with those keys
    /// This was an intentional tradeoff: if there's a massive amount of data, this is quite necessary. However, if there's
    /// a small amount of data, this will incur an extra round-trip unnecessarily so. Cross-shard queries generally
    /// are expected to be slow, though.
    pub(crate) fn to_condition_limiting_fetch<'mem>(
        &self,
        mem: MemoryToken<'mem>,
        fetched_table_name: &str,
    ) -> Unique<'mem, &'mem SubLink> {
        let column_ref = |table: &str, column: &str| {
            mem.make_column_ref(mem.make_list(&[
                mem.make_string(Some(table)).uncast(),
                mem.make_string(Some(column)).uncast(),
            ]))
            .uncast()
        };

        let select_from_first_table: Unique<'_, &SelectStmt> = {
            let target_list: Unique<'_, &list::CastNodeList<nodes::ResTarget>> =
                mem.make_list(&[mem.make_res_target(
                    None,
                    mem.empty(),
                    column_ref(self.first_table_name, self.first_table_column),
                )]);

            let conditions: Vec<Unique<'_, Node<'_>>> = self
                .conditions_on_first_table
                .iter()
                .map(|condition| mem.make_unique(*condition))
                .collect();

            let select: Unique<'_, &SelectStmt> = {
                let mut select = mem.make_node::<SelectStmt>();
                select.as_mut().set_target_list(target_list);
                select
                    .as_mut()
                    .set_from_clause(mem.make_list(&[mem.make_unique(self.first_table).uncast()]));

                // Combine all the conditions with AND and make that the new WHERE clause
                if let Some(where_clause) =
                    SubqueryMulti::combine_conditions_with_and(mem, conditions)
                {
                    select.as_mut().set_where_clause(where_clause);
                }

                select
            };

            select
        };

        let in_select: Unique<'_, &SubLink> = {
            let mut in_select = mem.make_node::<SubLink>();

            in_select
                .as_mut()
                .set_sub_link_type(SubLinkType::ANY_SUBLINK);

            in_select
                .as_mut()
                .set_testexpr(column_ref(fetched_table_name, self.fetched_table_column));

            in_select
                .as_mut()
                .set_subselect(select_from_first_table.uncast());

            in_select
        };

        in_select
    }
}
