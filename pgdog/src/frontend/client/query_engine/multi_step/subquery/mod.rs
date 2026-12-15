//! Evaluates sub-queries by sending them separately and injecting into the top-level statement
//!
//! Note: This is still in development. Do not use in production.
//! Please do not work on without discussing with @jkaczman first.

use pg_raw_parse::{
    Node, Owned,
    nodes::{RawStmt, SelectStmt},
};

// These are all internal modules; don't need to be exported out.
mod clause;
mod evaluate;
mod request;
mod rewrite;

use request::renumber_params_from_one;

use pgdog_postgres_types::{Array, DataType};

use super::{Error, having::client_param_types};

use crate::{
    frontend::{
        ClientRequest,
        client::query_engine::{QueryEngine, QueryEngineContext, multi_step::error::SubqueryError},
        router::parser::rewrite::statement::insert::Subquery,
    },
    net::{Bind, DataRow, Format, ProtocolMessage, RowDescription},
};
use pgdog_postgres_types::{Array, DataType};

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
                    | Subquery::Cte(_)
                    | Subquery::WhereClauseCte(_) => None,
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
            // Send the subquery that we parsed through the QueryEngine, and fetch its response back

            let (rewritten_subquery_ast, subquery_bind): (Owned<SelectStmt>, Bind) = self
                .new_select_to_fetch_rows_of_subquery(
                    subquery,
                    current_statement,
                    &insert_column_types,
                )?;

            let subquery_statement = renumber_params_from_one(&*rewritten_subquery_ast)?;

            let current_level_bind = std::mem::replace(&mut self.current_level_bind, subquery_bind);

            let results = self
                .send_query_string(
                    engine,
                    subquery_statement,
                    context,
                    // 'is_subquery' will allow us to get the response back
                    true,
                    // This SELECT is a subquery or a table from the statement which means we didn't put fetched rows in place of tables
                    Vec::new(),
                )
                .await;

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
