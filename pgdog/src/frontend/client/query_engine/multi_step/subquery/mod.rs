//! Evaluates sub-queries by sending them separately and injecting into the top-level statement
//!
//! Note: This is still in development. Do not use in production.
//! Please do not work on without discussing with @jkaczman first.

use std::{collections::HashSet, time::Instant};

use pg_raw_parse::{
    Node, Owned,
    make::owned,
    nodes::{RawStmt, SelectStmt},
};

// These are all internal modules; don't need to be exported out.
mod clause;
mod evaluate;
mod recursive_cte;
mod request;
mod rewrite;

use recursive_cte::can_compare_by_bytes;
use request::{StatementToSend, renumber_params_from_one};

use pgdog_postgres_types::{Array, DataType};

use super::{Error, having::client_param_types};

use crate::{
    config::config,
    frontend::{
        ClientRequest,
        client::query_engine::{QueryEngine, QueryEngineContext, multi_step::error::SubqueryError},
        router::parser::rewrite::statement::{
            insert::Subquery,
            subquery::{where_clause::sub_link_in_where_at_location, with_clause::references_cte},
        },
    },
    net::{Bind, DataRow, Format, ProtocolMessage, RowDescription},
};

/// Returns the size of `rows` in bytes, i.e., 4 bytes per column for the length plus the bytes of the values.
/// E.g., for the rows ('1') and ('22') in text format, we return 4 + 1 + 4 + 2 = 11.
fn data_size_of_rows(rows: &[DataRow], row_description: &RowDescription) -> usize {
    rows.iter()
        .map(|row| {
            (0..row_description.fields.len())
                .filter_map(|idx| row.get_raw(idx))
                .map(|column| size_of::<i32>() + column.data.len())
                .sum::<usize>()
        })
        .sum()
}

/// Evaluates the Subquery and injects the results into the top-level statement.
pub(crate) struct SubqueryMulti<'ast> {
    pub(super) subqueries: Vec<Subquery>,

    // Store the very outer statement's Bind message.
    // As in, if we're 3 levels deep, it'd be the 1st level's Bind.
    //
    // This allows us to find the relevant parameters for each subquery level
    // within the client's Bind message.
    pub(super) top_level_bind: Option<&'ast Bind>,

    // The parameter types of `top_level_bind` that the client declared in Parse (or 0 if the client didn't declare a type)
    pub(super) top_level_param_types: Vec<u32>,

    // Start off with the very outer statement's Bind message.
    // Add our own parameters as we need to inject DataRows into the statement as
    // unnest(..)
    pub(super) current_level_bind: Bind,

    // Store the results here, so that can reference previously executed subqueries (e.g., if we need to
    // use earlier resolved CTEs to resolve a CTE occurring after those)
    pub(super) subquery_results: Vec<(Vec<DataRow>, Option<RowDescription>)>,

    // Was the original statement from the Client sent from simple or extended protocol?
    // This determines how we need to send the response back.
    pub(super) is_extended_protocol: bool,

    // The Ast of the top-level statement for us to reference for subquery planning
    pub(super) top_level_statement: Node<'ast>,

    /// `ClientRequest::aliases_of_fetched_rows`, which we send once we rewrite `top_level_statement`
    /// These are the aliases that came with `top_level_statement` in addition to the aliases of the rows that we fetch for JOINs in this rewrite.
    pub(super) aliases_of_fetched_rows_after_rewrite: Vec<String>,

    /// True while we send the recursive member from a recursive CTE (`evaluate_recursive_cte`)
    /// We then return an error in `send_query_string` if the recursive member is a cross-shard query and has LIMIT, DISTINCT, an aggregate or similar clauses (`has_select_with_limit_or_aggregate`).
    pub(super) is_sending_recursive_member: bool,
}

impl<'ast> SubqueryMulti<'ast> {
    /// Returns true if we can send all columns of `data_rows` as unnest(..) arguments, i.e., if
    /// - the types of the columns are built into Postgres (e.g., not enums)
    /// - the values of array columns are 1D arrays that start at index 1 (e.g., not {{1,2},{3,4}}).
    fn can_send_as_unnest_arguments(
        data_rows: &[DataRow],
        row_description: &RowDescription,
    ) -> bool {
        row_description
            .fields
            .iter()
            .enumerate()
            .all(|(idx, field)| {
                if DataType::array_type_oid(field.type_oid).is_some() {
                    return true;
                }

                DataType::array_element_oid(field.type_oid).is_some()
                    && data_rows.iter().all(|row| {
                        row.get_raw(idx)
                            .filter(|value| !value.is_null)
                            .is_none_or(|value| {
                                Array::binary_elements(value.data.as_ref()).is_some()
                            })
                    })
            })
    }

    pub(crate) fn new(subqueries: Vec<Subquery>, client_request: &'ast ClientRequest) -> Self {
        let ast = client_request
            .ast
            .as_ref()
            .expect("The parser had to have been on to reach this code branch");

        let top_level_statement: Node<'ast> = ast
            .ast
            .stmts()
            .next()
            .expect("The parser had to have been on to reach this code branch");

        // TODO(jkaczman): There's likely a different way for us to determine if this is extended protocol or not,
        // not to mention... this is a redundant loop (btwn. is_extended_protocol and top_level_bind)
        let is_extended_protocol = client_request
            .messages
            .iter()
            .find(|message| {
                matches!(
                    message,
                    ProtocolMessage::Parse(_) | ProtocolMessage::Bind(_)
                )
            })
            .is_some();

        let top_level_bind: Option<&Bind> = if is_extended_protocol {
            client_request.messages.iter().find_map(|message| {
                if let ProtocolMessage::Bind(bind) = message {
                    Some(bind)
                } else {
                    None
                }
            })
        } else {
            None
        };

        let current_level_bind = top_level_bind.cloned().unwrap_or(Bind::default());

        let top_level_param_types: Vec<u32> = top_level_bind
            .map(|bind| client_param_types(client_request, bind))
            .unwrap_or_default();

        let aliases_of_fetched_rows_after_rewrite = {
            let aliases_fetched_in_this_rewrite =
                subqueries.iter().filter_map(|subquery| match subquery {
                    Subquery::JoinFrom(join_fetch) => Some(join_fetch.name.clone()),
                    Subquery::FromClause
                    | Subquery::WhereClause { .. }
                    | Subquery::InsertSelect { .. }
                    | Subquery::Cte { .. }
                    | Subquery::WhereClauseCte(_)
                    | Subquery::RecursiveCte { .. }
                    | Subquery::WhereClauseRecursiveCte { .. } => None,
                });

            client_request
                .aliases_of_fetched_rows
                .iter()
                .cloned()
                .chain(aliases_fetched_in_this_rewrite)
                .collect()
        };

        Self {
            subqueries,
            top_level_bind,
            top_level_param_types,
            current_level_bind,
            subquery_results: Vec::new(),
            is_extended_protocol,
            top_level_statement,
            aliases_of_fetched_rows_after_rewrite,
            is_sending_recursive_member: false,
        }
    }

    pub fn new_sub_engine<'b>(
        parent_engine: &'b SubqueryMulti<'ast>,
        subqueries: Vec<Subquery>,
        client_request: &'ast ClientRequest,
    ) -> Self {
        Self {
            top_level_bind: parent_engine.top_level_bind,
            top_level_param_types: parent_engine.top_level_param_types.clone(),
            is_extended_protocol: parent_engine.is_extended_protocol,
            ..Self::new(subqueries, client_request)
        }
    }

    /// Evaluates and re-writes a *singular* sub-query.
    ///
    /// Sends the re-written outer statement, and returns the response directly
    /// to the Client.
    pub(crate) async fn execute(
        &mut self,
        engine: &mut QueryEngine,
        context: &mut QueryEngineContext<'_>,
    ) -> Result<(), Error> {
        // Send the inner-subquery and re-write the outer statement with its response.
        let (new_ast, new_bind): (Owned<RawStmt>, Bind) = self
            .evaluate_and_rewrite_outer_statement(engine, context)
            .await?;

        self.current_level_bind = new_bind;

        let rewritten_outer_statement = renumber_params_from_one(new_ast.stmt())?;

        // Send the re-written statement
        self.send_query_string(
            engine,
            rewritten_outer_statement,
            context,
            // `is_subquery` = false will send the response right back to the client
            false,
            self.aliases_of_fetched_rows_after_rewrite.clone(),
        )
        .await?;

        Ok(())
    }

    /// Runs the recursive CTE `subquery` across all of the shards
    /// and returns all the rows returned, as well as the corresponding RowDescription of those rows.
    ///
    /// E.g., for WITH RECURSIVE t(id) AS (SELECT id FROM posts WHERE id = 1 UNION ALL SELECT p.id FROM t JOIN posts p ON p.reply_to = t.id) SELECT .. FROM t:
    /// 1. We send the first SELECT query (the anchor member) to all of the shards. The rows we get back are the starting point of the working table
    /// 2. We send the second SELECT query (the recursive member) to all of the shards with the rows of the working table in place of the 't' reference in the query.
    /// 3. The rows that the shards return become the new working table. We repeat step 2 until the shards return no new rows.
    ///
    /// Both UNION and UNION ALL handled
    /// Returns an error if the rows are larger than `size_limit` or if we take longer than `timeout` milliseconds (`[cross_shard_fetch]` in pgdog.toml)
    async fn evaluate_recursive_cte(
        &mut self,
        engine: &mut QueryEngine,
        context: &mut QueryEngineContext<'_>,
        subquery: &Subquery,
    ) -> Result<(Vec<DataRow>, Option<RowDescription>), Error> {
        let cross_shard_fetch_limits = config().config.cross_shard_fetch.clone();
        let time_that_recursion_started = Instant::now();

        let (statement_with_cte, alias, union_all) = match subquery {
            Subquery::RecursiveCte { alias, union_all } => {
                (self.top_level_statement, alias.as_str(), *union_all)
            }

            Subquery::WhereClauseRecursiveCte { cte, union_all } => (
                sub_link_in_where_at_location(self.top_level_statement, cte.location)
                    .expect("The parser took `location` from this statement")
                    .subselect(),
                cte.alias.as_str(),
                *union_all,
            ),

            _ => unreachable!("We only call `evaluate_recursive_cte` for recursive CTEs"),
        };

        let cte = {
            let with_clause = match statement_with_cte {
                Node::SelectStmt(select) => select.with_clause(),
                Node::UpdateStmt(update) => update.with_clause(),
                _ => None,
            };

            with_clause
                .and_then(|with_clause| {
                    with_clause
                        .ctes()
                        .into_iter()
                        .find(|cte| cte.ctename() == Some(alias))
                })
                .expect("The parser took `alias` from this statement")
        };

        if cte.search_clause().is_some() || cte.cycle_clause().is_some() {
            return Err(Error::Subquery(
                SubqueryError::RecursiveCteWithSearchOrCycle,
            ));
        }

        let Node::SelectStmt(cte_select) = cte.ctequery() else {
            unreachable!("`CteEvaluation::of` only returns `Recursive` for SELECTs");
        };

        let recursive_member_in_cte = cte_select
            .rarg()
            .expect("We already checked this in the parser before designating it a `RecursiveCte`");

        let does_recursive_member_reference_itself =
            references_cte(Node::SelectStmt(recursive_member_in_cte), alias);

        let (recursive_member, bind_before_recursion) = self
            .rewrite_subquery_ast_with_earlier_subquery_responses(
                subquery,
                Node::SelectStmt(recursive_member_in_cte),
                &[],
            );

        let (mut working_table, row_description) = {
            let anchor_member_in_cte = cte_select.larg().expect(
                "We already checked this in the parser before designating it a `RecursiveCte`",
            );

            let (anchor_member, anchor_member_bind) = self
                .rewrite_subquery_ast_with_earlier_subquery_responses(
                    subquery,
                    Node::SelectStmt(anchor_member_in_cte),
                    &[],
                );

            let anchor_member_statement = renumber_params_from_one(&*anchor_member)?;

            self.current_level_bind = anchor_member_bind;

            let (working_table, row_description) = self
                .send_query_string(
                    engine,
                    anchor_member_statement,
                    context,
                    // 'is_subquery' will allow us to get the response back
                    true,
                    // This SELECT is a subquery or a table from the statement which means we didn't put fetched rows in place of tables
                    Vec::new(),
                )
                .await?
                .expect("send_query_string is only None when `is_subquery` is false");

            let row_description = row_description.expect("SELECT always returns a RowDescription");

            (working_table, row_description)
        };

        let row_description = {
            // The recursive member refers to the columns by the column list of the CTE.
            //
            // E.g., for WITH RECURSIVE t(id, parent) AS (SELECT id, in_reply_to_id FROM posts ..),
            // the recursive member uses t.parent.
            //
            // However, we send the anchor member without including the column list,
            // so Postgres returns the column as in_reply_to_id.
            //
            // In the next run, we send the working table as t(<the fields in the RowDescription>) (`new_recursive_member_with_working_table`).
            // the fields of the RowDescription are renamed to the columns in the column list of the CTE, i.e., we send t(id, parent)
            let mut fields = row_description.fields.to_vec();
            let column_list = cte.aliascolnames().into_iter().filter_map(Node::as_str);
            for (field, column) in fields.iter_mut().zip(column_list) {
                field.name = column.to_string();
            }

            RowDescription::new(&fields)
        };

        // TODO for UNION: we remove the rows that earlier runs returned by comparing the bytes of the rows, however Postgres compares the values.
        // return an error if a column has some type whose equal values can have different bytes than each other (e.g., 1.0 and 1.00 for numeric)
        if !union_all
            && !row_description
                .fields
                .iter()
                .all(|field| can_compare_by_bytes(DataType::from_oid(field.type_oid)))
        {
            return Err(Error::Subquery(SubqueryError::RecursiveCteUnionWithNumeric));
        }

        let mut seen_rows: HashSet<DataRow> = HashSet::new();
        if !union_all {
            working_table.retain(|row| seen_rows.insert(row.clone()));
        }

        let mut result = working_table.clone();
        let mut result_size = data_size_of_rows(&working_table, &row_description);

        let check_cross_shard_fetch_limits = |result_size: usize| {
            if result_size > cross_shard_fetch_limits.size_limit {
                return Err(Error::Subquery(SubqueryError::FetchTooLarge {
                    limit: cross_shard_fetch_limits.size_limit,
                }));
            }

            if time_that_recursion_started.elapsed() > cross_shard_fetch_limits.timeout() {
                return Err(Error::Subquery(SubqueryError::FetchTooSlow {
                    timeout: cross_shard_fetch_limits.timeout(),
                }));
            }

            Ok(())
        };

        check_cross_shard_fetch_limits(result_size)?;

        // TODO(jkaczman): We send the recursive member to all of the shards once per level of the recursion.
        //                 This needs serious consideration into an architecutre than can improve on this naive approach.

        // Continuously loop until the recursive member condition (no rows returned) is met.
        loop {
            // Are we allowed to send all the types within the `row_description` as
            // unnest arrays?
            if !Self::can_send_as_unnest_arguments(&working_table, &row_description) {
                return Err(Error::Subquery(
                    SubqueryError::SubqueryReturningUnsupportedColumn,
                ));
            }

            // What should we send as the recursive member to the shards to execute the next
            // iteration of the recursion?
            let (recursive_member_statement, recursive_member_bind) =
                Self::new_recursive_member_with_working_table(
                    alias,
                    &recursive_member,
                    &working_table,
                    &row_description,
                    bind_before_recursion.clone(),
                )?;

            self.current_level_bind = recursive_member_bind;

            // Send the recursive member SQL. Now we have the intermediate table for this iteration of recursion.
            self.is_sending_recursive_member = true;

            let response = self
                .send_query_string(
                    engine,
                    recursive_member_statement,
                    context,
                    true,
                    Vec::new(),
                )
                .await;

            self.is_sending_recursive_member = false;

            let (mut intermediate_table, intermediate_row_description) =
                response?.expect("send_query_string is only None when `is_subquery` is false");

            // If this is UNION (not UNION ALL), then remove the seen rows from the intermediate table to only show
            // the new unique ones.
            //
            // E.g., for t(id, in_reply_to_id) AS (SELECT id, in_reply_to_id FROM posts WHERE id = 6 UNION SELECT p.id, p.in_reply_to_id FROM t JOIN posts p ON p.id = t.in_reply_to_id),
            // if posts 6 (Shard A) and 7 (Shard B) reply to each other:
            // - Run 1: Shard B returns (7, 6). Shard A returns nothing.
            // - Run 2: Shard A returns (6, 7). We drop (6, 7), since the anchor member already returned (6, 7).
            //
            // The working table is now empty. Therefore, we stop.
            // With UNION ALL, we'd keep (6, 7). Then we'd repeat runs 1 and 2 until the rows are larger than `size_limit` or we take longer than `timeout`.
            //
            // We compare the bytes of the rows, whereas Postgres compares the values (see `can_compare_by_bytes`).
            if !union_all {
                intermediate_table.retain(|row| seen_rows.insert(row.clone()));
            }

            // No new results = this means that we now return all the rows we got to the recursive caller
            if intermediate_table.is_empty() {
                break;
            }

            {
                // In the next iteration, we send these rows back as arrays with the same data types of the anchor member.
                // We need to validate that the types match the anchor member, else, Postgres would error
                let has_same_types_as_anchor_member =
                    intermediate_row_description.is_some_and(|intermediate_row_description| {
                        intermediate_row_description
                            .fields
                            .iter()
                            .map(|field| field.type_oid)
                            .eq(row_description.fields.iter().map(|field| field.type_oid))
                    });

                if !has_same_types_as_anchor_member {
                    return Err(Error::Subquery(
                        SubqueryError::SubqueryReturningUnsupportedColumn,
                    ));
                }
            }

            // Extend the result based on the `intermediate_table`, save the working table for
            // the next iteration, and increase the size of the data we fetched to ensure
            // that we don't recurse for too long and exceed the data limit in pgdog.toml.
            result_size += data_size_of_rows(&intermediate_table, &row_description);
            result.extend_from_slice(&intermediate_table);
            working_table = intermediate_table;

            check_cross_shard_fetch_limits(result_size)?;

            // You could potentially use a WITH RECURSIVE clause with CTEs that *don't* refer to themselves
            // if you wanted to, e.g., a AS (SELECT id FROM users UNION ALL SELECT id FROM orders).
            //
            // In that case, we only need to run the second SELECT once (the 'recursive' member),
            // as it's not actually recursive (doesn't invoke itself again), therefore, all runs
            // would return the same rows.
            if !does_recursive_member_reference_itself {
                break;
            }
        }

        Ok((result, Some(row_description)))
    }

    /// Returns the recursive member with the rows of `working_table` in place of the CTE `alias`.
    /// Bind message that we return has those rows as an array parameter.
    ///
    /// E.g., for the recursive member
    ///
    /// SELECT p.id FROM t JOIN posts p ON p.reply_to = t.id
    ///
    /// and a working table with the ids 2 and 5, we return
    ///
    /// WITH t(id) AS (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) SELECT p.id FROM t JOIN posts p ON p.reply_to = t.id
    /// with {2,5} as $1.
    fn new_recursive_member_with_working_table(
        alias: &str,
        recursive_member: &SelectStmt,
        working_table: &[DataRow],
        row_description: &RowDescription,
        mut bind: Bind,
    ) -> Result<(StatementToSend, Bind), Error> {
        let recursive_member_with_working_table = owned(|mem| {
            let working_table_select = Self::new_select_with_unnest(
                &mut bind,
                mem,
                Node::None,
                working_table,
                row_description,
                &[],
            );

            let column_names: Vec<_> = row_description
                .fields
                .iter()
                .map(|field| mem.make_string(Some(field.name.as_str())).uncast())
                .collect();

            let working_table_cte = mem.make_common_table_expr(
                alias,
                mem.make_list(column_names.as_slice()),
                working_table_select.uncast(),
            );

            let mut ctes = Vec::new();
            let mut is_with_recursive = false;
            if let Some(with_clause) = recursive_member.with_clause() {
                ctes.extend(
                    with_clause
                        .ctes()
                        .into_iter()
                        .map(|cte| mem.make_unique(cte)),
                );
                is_with_recursive = with_clause.recursive;
            }
            ctes.insert(0, working_table_cte);

            let with_clause =
                mem.make_with_clause(mem.make_list(ctes.as_slice()), is_with_recursive);

            let mut recursive_member = mem.make_unique(recursive_member);
            recursive_member
                .as_mut()
                .set_with_clause(with_clause.as_option());

            recursive_member
        });

        let statement = renumber_params_from_one(&*recursive_member_with_working_table)?;

        Ok((statement, bind))
    }

    /// Evaluates and re-writes a *singular* sub-query
    ///
    /// Returns the SQL of the re-written outer statement.
    pub(crate) async fn evaluate_and_rewrite_outer_statement(
        &mut self,
        engine: &mut QueryEngine,
        context: &mut QueryEngineContext<'_>,
    ) -> Result<(Owned<RawStmt>, Bind), Error> {
        // TODO(jkaczman): we could execute some of these in parallel (in groups) e.g., if CTEs are not referencing earlier ones

        let current_statement: Node<'ast> = self.top_level_statement;

        let insert_column_types: Vec<Option<(String, String)>> =
            self.insert_column_types(engine, context)?;

        let subqueries = self.subqueries.clone();
        for subquery in &subqueries {
            let current_level_bind = self.current_level_bind.clone();

            // Send the subquery that we parsed through the QueryEngine, and fetch its response back
            let results = match subquery {
                Subquery::RecursiveCte { .. } | Subquery::WhereClauseRecursiveCte { .. } => {
                    Box::pin(self.evaluate_recursive_cte(engine, context, subquery))
                        .await
                        .map(Some)
                }

                _ => {
                    let (rewritten_subquery_ast, subquery_bind): (Owned<SelectStmt>, Bind) = self
                        .new_select_to_fetch_rows_of_subquery(
                            subquery,
                            current_statement,
                            &insert_column_types,
                        );

                    let subquery_statement = renumber_params_from_one(&*rewritten_subquery_ast)?;
                    self.current_level_bind = subquery_bind;

                    self.send_query_string(
                        engine,
                        subquery_statement,
                        context,
                        // 'is_subquery' will allow us to get the response back
                        true,
                        // This SELECT is a subquery or a table from the statement which means we didn't put fetched rows in place of tables
                        Vec::new(),
                    )
                    .await
                }
            };

            self.current_level_bind = current_level_bind;

            let results =
                results?.expect("send_query_string is only None when `is_subquery` is false");

            // We send the rows of subqueries as unnest(..) arrays, so we check that we can send all columns as arrays (`can_send_as_unnest_arguments`) before rewriting.
            // EXISTS is the only exception to this, since we only read whether or not the subquery returned rows (exists just needs 1 row to be replaced w/ TRUE)
            if !self.is_exists_in_where(subquery)
                && let (data_rows, Some(row_description)) = &results
                && !Self::can_send_as_unnest_arguments(data_rows, row_description)
            {
                return Err(Error::Subquery(
                    SubqueryError::SubqueryReturningUnsupportedColumn,
                ));
            }

            // INVARIANT: the rows that subqueries return are in binary format
            // `form_client_request` sets the result format of subqueries to binary
            // `new_select_with_unnest` relies on this; it copies the bytes of the values into binary arrays without decoding the values
            if let Some(row_description) = &results.1 {
                assert!(
                    row_description
                        .fields
                        .iter()
                        .all(|field| field.format() == Format::Binary),
                );
            }

            self.subquery_results.push(results);
        }

        if self.subquery_results.is_empty() {
            unreachable!(
                "Subqueries: the parser check for a re-writable subquery should match our logic here."
            )
        }

        // Re-write outer statement with the response
        let (new_ast, new_bind): (Owned<RawStmt>, Bind) =
            self.rewrite_outer_statement_with_subquery_response()?;

        Ok((new_ast, new_bind))
    }
}
