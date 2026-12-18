//! Builds the SELECT that we send to the shards to evaluate a single `Subquery` (the first half of `evaluate_and_rewrite_outer_statement`)
//!
//! E.g., for SELECT * FROM orders WHERE user_id IN (SELECT id FROM users WHERE status = 'VIP'),
//! the `Subquery` is the SELECT inside IN (..), so we build
//! - SELECT id FROM users WHERE status = 'VIP'

use pg_raw_parse::{
    Node, Owned,
    make::{MemoryToken, Unique, owned},
    nodes::{CommonTableExpr, ResTarget, SelectStmt},
};
use pgdog_postgres_types::DataType;

use crate::{
    frontend::{
        client::query_engine::{
            QueryEngine, QueryEngineContext,
            multi_step::{Error, SubqueryMulti},
        },
        router::parser::Table,
        router::parser::rewrite::statement::{
            insert::{CteInWhere, Subquery},
            subquery::{
                from_clause::parse_from_clause,
                insert_select::parse_insert_select,
                join_from::{ConditionsLimitingFetch, table_at_location},
                where_clause::sub_link_in_where_at_location,
                with_clause::parse_with_clause,
            },
        },
    },
    net::Bind,
};

impl<'ast> SubqueryMulti<'ast> {
    // Returns the schema and name in pg_type (e.g., ("pg_catalog", "timestamptz")) of the types of all columns associated with the top-level INSERT
    //
    // To do this:
    // - If columns are explicitly specified in the INSERT query, returns those (with the column list order preserved)
    // - If columns omitted, returns all columns belonging to the table
    pub(super) fn insert_column_types(
        &self,
        engine: &QueryEngine,
        context: &QueryEngineContext<'_>,
    ) -> Result<Vec<Option<(String, String)>>, Error> {
        let Node::InsertStmt(insert) = self.top_level_statement else {
            return Ok(Vec::new());
        };

        let Some(relation) = insert.relation() else {
            return Ok(Vec::new());
        };

        let cluster = engine.backend.cluster()?;
        let schema = cluster.schema();

        let Some(table_in_schema) = schema.table(
            Table::from(relation),
            cluster.user(),
            context.params.search_path(),
        ) else {
            return Ok(Vec::new());
        };

        let insert_column_names: Vec<&str> = {
            let insert_column_names_in_the_column_list: Vec<&str> = insert
                .cols()
                .into_iter()
                .filter_map(|column| match column {
                    Node::ResTarget(target) => target.name(),
                    _ => None,
                })
                .collect();

            if !insert_column_names_in_the_column_list.is_empty() {
                insert_column_names_in_the_column_list
            } else {
                table_in_schema.column_names().collect()
            }
        };

        Ok(insert_column_names
            .into_iter()
            .map(|column_name| {
                table_in_schema
                    .columns()
                    .get(column_name)
                    .filter(|column| !column.udt_name.is_empty())
                    .map(|column| (column.udt_schema.clone(), column.udt_name.clone()))
            })
            .collect())
    }

    /// Returns the target list from `select` with added type casts on Bind params whose types we know
    /// based on `insert_column_types`, e.g., SELECT $1, id becomes SELECT $1::pg_catalog.timestamptz, id
    ///
    /// Used in concert with INSERT .. SELECT .., where we know what columns we're inserting into
    /// from the select, so we can pull the mathcing schema to get the data types and include
    /// the explicit types on the params to prevent mismatches from not specifying them in the fetch
    /// with the uncasted Bind param.
    fn target_list_with_casts_on_params<'mem>(
        &self,
        mem: MemoryToken<'mem>,
        select: &SelectStmt,
        subquery: &Subquery,
        insert_column_types: &[Option<(String, String)>],
    ) -> Vec<Unique<'mem, &'mem ResTarget>> {
        let mut new_list_of_res_targets: Vec<Unique<'_, &ResTarget>> = Vec::new();
        for (target_position, target) in select.target_list().into_iter().enumerate() {
            // We don't cast A_Const nodes (e.g., '2026-01-01') since `new_select_with_unnest` keeps constants as-is in the rewritten INSERT
            // We don't cast ColumnRef nodes since those don't need types inferred
            let Node::ParamRef(param_ref) = target.val() else {
                new_list_of_res_targets.push(mem.make_unique(target));
                continue;
            };

            let client_param_type: Option<u32> = self
                .top_level_param_types
                .get(param_ref.number as usize - 1)
                .copied();

            // E.g., "timestamptz" for 1184 ("_" dropped from array type "_timestamptz")
            let pg_catalog_type_name: Option<&'static str> = client_param_type
                .and_then(|type_oid| DataType::array_type_oid(type_oid as i32))
                .and_then(DataType::array_type_name)
                .and_then(|array_type_name| array_type_name.strip_prefix('_'));

            // If the client didn't declare a parameter type (e.g., Rails doesn't), we cast the parameter to the type of the INSERT column that the parameter is associated with
            // e.g., pg_catalog.timestamptz for shipped_at col.
            //
            // This is necessary as Postgres would read the parameter as text otherwise (and execution of the query would fail)
            let type_to_cast_to: Option<(String, String)> = match pg_catalog_type_name {
                Some(pg_catalog_type_name) => {
                    Some(("pg_catalog".to_string(), pg_catalog_type_name.to_string()))
                }

                None if matches!(subquery, Subquery::InsertSelect { .. }) => {
                    insert_column_types.get(target_position).cloned().flatten()
                }

                None => None,
            };

            let Some((type_schema, type_name)) = type_to_cast_to else {
                new_list_of_res_targets.push(mem.make_unique(target));
                continue;
            };

            let mut target = mem.make_unique(target);
            let param_ref = mem.make_unique(param_ref);
            let param_ref_within_type_cast = mem
                .make_type_cast(
                    param_ref.uncast(),
                    mem.make_list(&[
                        mem.make_string(Some(type_schema.as_str())),
                        mem.make_string(Some(type_name.as_str())),
                    ]),
                )
                .uncast();

            target.as_mut().set_val(param_ref_within_type_cast.uncast());

            new_list_of_res_targets.push(target);
        }

        new_list_of_res_targets
    }

    /// Returns the SELECT that we send to the shards to fetch the rows of `subquery` (+ the Bind for that SELECT)
    /// E.g., for .. WHERE user_id IN (SELECT id FROM users), we return SELECT id FROM users.
    pub(super) fn new_select_to_fetch_rows_of_subquery(
        &self,
        subquery: &Subquery,
        entire_ast: Node<'ast>,
        insert_column_types: &[Option<(String, String)>],
    ) -> Result<(Owned<SelectStmt>, Bind), Error> {
        if let Subquery::JoinFrom(join_fetch) = subquery {
            let table = table_at_location(entire_ast, join_fetch.location)
                .expect("The parser took `location` from this statement");

            return Ok((
                owned(|mem| {
                    Self::new_select_from_table(
                        mem,
                        table,
                        join_fetch,
                        ConditionsLimitingFetch::new(entire_ast, join_fetch.location),
                    )
                }),
                self.current_level_bind.clone(),
            ));
        }

        let subquery_ast: Node<'_> = self.parse_out_relevant_query_to_send(subquery, entire_ast);

        // We might have to reference earlier statements and perform a re-write. E.g., if we have CTE b referencing CTE a, then we need to include the re-written CTE (w/ unnest) here
        Ok(self.rewrite_subquery_ast_with_earlier_subquery_responses(
            subquery,
            subquery_ast,
            insert_column_types,
        ))
    }

    /// Returns the SELECT of `subquery` inside `entire_ast`. E.g.,
    /// - for `Subquery::WhereClause` in .. WHERE id IN (SELECT id FROM users), we return SELECT id FROM users
    /// - for `Subquery::Cte { alias: "a" }` in WITH a AS (SELECT id FROM users) SELECT .., we return SELECT id FROM users
    fn parse_out_relevant_query_to_send(
        &self,
        subquery: &Subquery,
        entire_ast: Node<'ast>,
    ) -> Node<'ast> {
        match &subquery {
            Subquery::FromClause => {
                parse_from_clause(entire_ast)
            }
            Subquery::WhereClause { location } => {
                sub_link_in_where_at_location(entire_ast, *location).map(|sub_link| sub_link.subselect())
            }
            Subquery::Cte {alias, .. } => {
                parse_with_clause(entire_ast, alias)
            }
            Subquery::RecursiveCte { alias, .. } => {
                parse_with_clause(entire_ast, alias)
            }
            Subquery::InsertSelect {..} => {
                parse_insert_select(entire_ast)
            }
            Subquery::WhereClauseCte(cte) | Subquery::WhereClauseRecursiveCte { cte, .. } => {
                sub_link_in_where_at_location(entire_ast, cte.location).and_then(|sub_link| parse_with_clause(sub_link.subselect(), &cte.alias))
            }
            Subquery::JoinFrom(_) => unreachable!("`new_select_to_fetch_rows_of_subquery` handles JoinFrom"),
        }.expect("We already ran these methods in the parser originally. No reason they shouldn't pass here.")
    }

    /// Adds the rows of the CTEs that we fetched before to `subquery_ast`, allowing `subquery_ast` to read those CTEs. E.g., for
    /// - WITH a AS (SELECT id FROM users), b AS (SELECT id FROM a) SELECT ..
    ///
    /// the SELECT of CTE b reads CTE a. After we fetched CTE a, we return this to evaluate CTE b
    /// - WITH a(id) AS (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) SELECT id FROM a
    ///
    /// with the rows of a as $1 in the returned Bind
    pub(super) fn rewrite_subquery_ast_with_earlier_subquery_responses(
        &self,
        subquery: &Subquery,
        subquery_ast: Node<'ast>,
        insert_column_types: &[Option<(String, String)>],
    ) -> (Owned<SelectStmt>, Bind) {
        let Node::SelectStmt(select) = subquery_ast else {
            unreachable!("We only allow subselects to be subqueries");
        };

        let mut subquery_bind = self.current_level_bind.clone();

        let rewritten_subquery_ast = owned(|mem| {
            let mut subquery_ast: Unique<'_, &SelectStmt> = mem.make_unique(select);

            let target_list_with_casts_on_params: Vec<Unique<'_, &ResTarget>> =
                self.target_list_with_casts_on_params(mem, select, subquery, insert_column_types);

            subquery_ast
                .as_mut()
                .set_target_list(mem.make_list(target_list_with_casts_on_params.as_slice()));

            // For INSERT .. SELECT, the WITH clause is attached to the INSERT
            // --> e.g., WITH a AS (..) INSERT INTO orders SELECT .. FROM a
            //
            // However, We send the SELECT without the INSERT (to eval), so to properly
            // eval the SELECT, we copy the WITH clause to the SELECT (as SELECT .. FROM a would fail without a)
            if matches!(subquery, Subquery::InsertSelect { .. })
                && let Node::InsertStmt(insert) = self.top_level_statement
                && let Some(with_clause) = insert.with_clause()
            {
                subquery_ast
                    .as_mut()
                    .set_with_clause(mem.make_unique(with_clause).as_option());
            }

            // TODO(jkaczman): We only add the CTEs that we fetched before this subquery.
            //
            // We don't add CTEs either:
            // - don't reference tables (e.g., params in WITH params AS (SELECT 3 AS max_depth), t AS (..))
            // - come after this subquery in WITH RECURSIVE (e.g., roots in WITH RECURSIVE t AS (SELECT id FROM roots ..), roots AS (..))
            let mut previously_executed_ctes: Vec<Unique<&CommonTableExpr>> = Vec::new();

            for (i, (rows, row_description)) in self.subquery_results.iter().enumerate() {
                let subquery = self
                    .subqueries
                    .get(i)
                    .expect("Subquery 'i' must have existed to create the matching result");

                match &subquery {
                    Subquery::Cte { alias }
                    | Subquery::WhereClauseCte(CteInWhere { alias, .. })
                    | Subquery::RecursiveCte { alias, .. }
                    | Subquery::WhereClauseRecursiveCte {
                        cte: CteInWhere { alias, .. },
                        ..
                    } => {
                        let row_description = row_description
                            .as_ref()
                            .expect("RowDescription must be Some(..) in order to reach here");

                        // We need to set this within a WITH clause of the subselect,
                        // so that the subselect can reference previously ran CTEs
                        let new_cte_subselect = Self::new_select_with_unnest(
                            &mut subquery_bind,
                            mem,
                            Node::None,
                            rows,
                            row_description,
                            &[],
                        );

                        // Need to form the alias for the CTE to be referenced within the other CTE,
                        // so that it can reference <CTE>.<col>
                        let mut alias_col_names = Vec::new();
                        for i in 0..row_description.len() {
                            alias_col_names.push(
                                mem.make_string(Some(
                                    row_description.fields.get(i).unwrap().name.as_str(),
                                ))
                                .uncast(),
                            );
                        }

                        let new_cte = mem.make_common_table_expr(
                            alias,
                            mem.make_list(alias_col_names.as_slice()),
                            new_cte_subselect.uncast(),
                        );

                        previously_executed_ctes.push(new_cte);
                    }

                    // For now, we'll only consider re-writing if it was previously a CTE.
                    _ => continue,
                }
            }

            if !previously_executed_ctes.is_empty() {
                let new_with_clause =
                    mem.make_with_clause(mem.make_list(previously_executed_ctes.as_slice()), false);

                subquery_ast
                    .as_mut()
                    .set_with_clause(new_with_clause.as_option());
            }

            subquery_ast
        });

        (rewritten_subquery_ast, subquery_bind)
    }
}
