//! Sending and receiving logic for subqueries

use pg_raw_parse::{Node, NodeMut, deparse, make::owned, walk};

use crate::{
    config::config,
    frontend::{
        ClientRequest,
        client::query_engine::{
            QueryEngine, QueryEngineContext,
            multi_step::{
                self, Error, SubqueryMulti, error::SubqueryError,
                subquery::recursive_cte::has_select_with_limit_or_aggregate,
            },
        },
        router::parser::{
            AstContext, Cache,
            rewrite::statement::{plan::RewriteResult, projection},
        },
    },
    net::{Bind, DataRow, Describe, Parse, ProtocolMessage, Query, RowDescription},
};

impl<'a> SubqueryMulti<'a> {
    /// Send `query_string` and only return rows/RowDescription back if
    /// `is_subquery` is true. Else, return back directly to the client.
    pub(crate) async fn send_query_string(
        &mut self,
        engine: &mut QueryEngine,
        statement: StatementToSend,
        context: &mut QueryEngineContext<'_>,
        is_subquery: bool,
        aliases_of_fetched_rows: Vec<String>,
    ) -> Result<Option<(Vec<DataRow>, Option<RowDescription>)>, Error> {
        let mut client_request: ClientRequest = self
            .form_client_request(
                engine,
                statement,
                context,
                is_subquery,
                aliases_of_fetched_rows,
            )
            .await?;

        multi_step::update::route(engine, &mut client_request, context)?;

        if is_subquery {
            let rewrite_result: Option<RewriteResult> =
                engine.rewrite_request(context, &mut client_request).await?;

            match rewrite_result {
                Some(rewrite_result @ RewriteResult::InPlace { .. }) => {
                    let cluster = engine.backend.cluster()?;

                    if self.is_sending_recursive_member
                        && client_request
                            .route
                            .as_ref()
                            .is_some_and(|route| route.is_cross_shard())
                        && let Some(ast) = client_request.ast.as_ref()
                        && let Some(statement) = ast.ast.stmts().next()
                        && has_select_with_limit_or_aggregate(statement, &cluster.schema())
                    {
                        return Err(Error::Subquery(SubqueryError::RecursiveCteWithLimit));
                    }
                    projection::finalize_after_route(
                        &mut client_request,
                        &cluster.schema(),
                        cluster.sharded_tables(),
                        rewrite_result.offset_plan(),
                    )?;

                    rewrite_result.apply_after_route(&mut client_request)?;

                    engine.backend.set_binds(&client_request);

                    let cross_shard_fetch = config().config.cross_shard_fetch.clone();

                    Ok(Some(
                        multi_step::fetch_rows(
                            &mut engine.backend,
                            &client_request,
                            Some(cross_shard_fetch.size_limit),
                            Some(cross_shard_fetch.timeout()),
                        )
                        .await?,
                    ))
                }

                Some(RewriteResult::Subquery(subqueries)) => {
                    // Pass the `client_request` we just made back through multi_step/subquery.rs's internal
                    // SQL response method (return new "outer" SQL to us instead of a response to client).
                    // In this case, the "outer" SQL is the evaluated subquery within this statement.
                    //
                    // Then, we send the re-written subquery here, and return the relevant DataRows / RD

                    let (new_ast, new_bind, aliases_of_fetched_rows) = {
                        let mut subquery_multi =
                            SubqueryMulti::new_sub_engine(self, subqueries, &client_request);

                        let (new_ast, new_bind) = Box::pin(
                            subquery_multi.evaluate_and_rewrite_outer_statement(engine, context),
                        )
                        .await?;

                        (
                            new_ast,
                            new_bind,
                            subquery_multi.aliases_of_fetched_rows_after_rewrite,
                        )
                    };

                    self.current_level_bind = new_bind;

                    let rewritten_subquery = renumber_params_from_one(new_ast.stmt())?;

                    Box::pin(self.send_query_string(
                        engine,
                        rewritten_subquery,
                        context,
                        true,
                        aliases_of_fetched_rows,
                    ))
                    .await
                }

                // Seems unlikely we'll need to support INSERT split / Sharding Key Updates
                // as subqueries
                _ => panic!("Subqueries: unsupported"),
            }
        } else {
            // TODO(jkaczman): Is this full QueryEngine coverage? Can we reduce redundancy, perhaps by
            // extracting a full helper out of QueryEngine that doesn't return the response
            // to the Client when a flag is false?

            let rewrite_result = engine.rewrite_request(context, &mut client_request).await?;

            // Need this to set route for stuff like INSERT split, where it relies on
            // "rewrite_result.apply_after_route(client_request)?;"
            // which sets the route of the outer statement if all tuples converge to the same shard.
            if !engine
                .route_query(context, &mut client_request, rewrite_result.as_ref())
                .await?
            {
                // TODO: if it fails, we need to handle this case.
                todo!()
            }

            // We send outer queries that we want evaluated in the extended protocol,
            // even if the original query was sent in the simple protocol, as we need
            // to send a Bind message with the subquery contents in a byte array vs.
            // hand-rolling it into the SQL.
            //
            // So, this just drops all Parse/Binds that we come across, as we know we're handling subqueries.
            //
            // Why `|=` instead of `=`?
            // Because for JOINs next to subqueries in WHERE, we'll rewrite the statement twice
            context.drop_extended_parse_and_bind |= !self.is_extended_protocol;

            // TODO(jkaczman): We rely on INSERT split for insert statements.
            // If a user has that rewrite disabled, but subqueries
            // enabled, then INSERTs will still fail with
            // INSERT SELECT FROM. Maybe we override INSERT split
            // if subqueries are enabled in that case
            Box::pin(engine.execute(context, &mut client_request, rewrite_result))
                .await
                .unwrap();

            Ok(None)
        }
    }

    async fn form_client_request(
        &self,
        engine: &mut QueryEngine,
        statement: StatementToSend,
        context: &mut QueryEngineContext<'_>,
        is_subquery: bool,
        aliases_of_fetched_rows: Vec<String>,
    ) -> Result<ClientRequest, Error> {
        // TODO(jkaczman): we need to also update the original (top-lvl) ClientRequest's Bind
        // to get rid of the evaluated params that are extra (self.top_level_bind)
        let StatementToSend {
            sql: query_string,
            old_parameter_numbers,
        } = statement;

        let mut client_request = {
            let mut bind = Bind::default();

            if is_subquery {
                // We fetch the rows in binary, which allows us to copy the values into the unnest(..) arrays of the outer statement as-is (instead of decoding the values).
                bind.set_binary_results();
            }

            for number in old_parameter_numbers {
                let old_bind_param = self
                    .current_level_bind
                    .parameter(number as usize - 1)
                    .unwrap()
                    .unwrap();

                bind.push_param(old_bind_param.parameter().clone(), old_bind_param.format());
            }

            ClientRequest::from(vec![
                ProtocolMessage::Parse(Parse::new_anonymous(&query_string)),
                ProtocolMessage::Bind(bind),
                ProtocolMessage::Describe(Describe::new_portal("")),
                ProtocolMessage::Execute(Default::default()),
                ProtocolMessage::Sync(Default::default()),
            ])
        };

        let timestamps = context.timestamps();
        let cluster = engine.backend.cluster()?;

        let ast_ctx = AstContext::from_cluster(cluster, context.params, timestamps)
            .with_aliases_of_fetched_rows(&aliases_of_fetched_rows);

        let query = crate::frontend::BufferedQuery::Query(Query::new(&query_string));
        let ast = Cache::get().query(&query, &ast_ctx, context.prepared_statements)?;

        client_request.ast = Some(ast.ast);
        client_request.cached = ast.cached;
        client_request.routing_comment = Some(ast.comment);
        client_request.aliases_of_fetched_rows = aliases_of_fetched_rows;

        Ok(client_request)
    }
}

/// Represents the SQL that we'll send for some statement as well as the Bind parameters that we re-numbered to start at 1.
pub(crate) struct StatementToSend {
    pub(crate) sql: String,
    /// The previous bind parameter numbers (e.g., 11, 12, 13 turned into 1, 2, 3, so this is 11, 12, 13)
    pub(crate) old_parameter_numbers: Vec<i32>,
}

/// Re-numbers the Bind parameters in `statement` starting at $1 (in ascending order),
/// and then de-parses `statement` into SQL text.
///
/// E.g., for INSERT INTO posts (id, text) SELECT .. FROM unnest($11, $12),
/// we return INSERT INTO posts (id, text) SELECT .. FROM unnest($1, $2) with the `old_parameter_numbers` 11 and 12.
pub(crate) fn renumber_params_from_one<'a>(
    statement: impl Into<Node<'a>>,
) -> Result<StatementToSend, Error> {
    let statement: Node<'a> = statement.into();

    let current_param_nums: Vec<i32> = {
        let mut numbers = Vec::new();
        walk::walk(statement, |node| {
            if let Node::ParamRef(param) = node {
                numbers.push(param.number);
            }
        });

        numbers.sort_unstable();
        numbers.dedup();
        numbers
    };

    let renumbered_statement = owned(|mem| {
        let mut statement = mem.make_unique(statement);
        walk::walk_mut(statement.as_mut(), |node| {
            if let NodeMut::ParamRef(param) = node {
                let new_number =
                    current_param_nums.partition_point(|number| *number < param.number) + 1;
                param.set_number(new_number as i32);
            }
        });

        mem.make_raw_stmt(statement)
    });

    Ok(StatementToSend {
        sql: deparse(renumbered_statement.stmt())?.as_str().to_string(),
        old_parameter_numbers: current_param_nums,
    })
}
