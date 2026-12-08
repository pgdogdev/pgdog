use super::*;
use crate::frontend::router::parser::rewrite::statement::plan::RewriteResult;
use crate::frontend::router::parser::{AstContext, Cache, Scope};
use crate::net::ProtocolMessage;
use crate::parameters::KnownParameter;

impl QueryEngine {
    /// Rewrite extended protocol messages.
    pub(super) fn rewrite_extended(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_messages: &mut [ProtocolMessage],
    ) -> Result<(), PreparedStatementError> {
        // Statements are rewritten for the cluster, so they are only
        // shared with clients of the same cluster. Admin has none.
        let scope = self
            .backend
            .cluster()
            .map(|cluster| Scope::rewritten(cluster.sharding_schema(), cluster.loaded_schema()))
            .unwrap_or(Scope::Parsed);

        for message in client_messages {
            if message.is_extended() {
                let level = context.prepared_statements.level;
                if level.handles_extended() && (level.rewrite_anonymous() || !message.anonymous()) {
                    context.prepared_statements.maybe_rewrite(message, scope)?;
                }
            }
        }
        Ok(())
    }

    /// Parse client request
    pub(super) fn parse_request(
        &self,
        context: &mut QueryEngineContext<'_>,
        client_request: &mut ClientRequest,
    ) -> Result<(), Error> {
        let use_parser = self
            .backend
            .cluster()
            .map(|cluster| cluster.use_query_parser(client_request))
            .unwrap_or(false);

        if !use_parser {
            return Ok(());
        }

        if let Some(query) = client_request.query()? {
            let timestamps = context.timestamps();
            let cluster = self.backend.cluster()?;
            let ast_ctx = AstContext::from_cluster(cluster, context.params, timestamps);
            let ast = Cache::get().query(&query, &ast_ctx, context.prepared_statements)?;
            client_request.ast = Some(ast.ast);
            client_request.cached = ast.cached;
            client_request.routing_comment = Some(ast.comment);
            client_request.comment_spans = ast.comment_spans;
        }
        Ok(())
    }

    pub(super) async fn rewrite_request(
        &self,
        context: &mut QueryEngineContext<'_>,
        client_request: &mut ClientRequest,
    ) -> Result<Option<RewriteResult>, Error> {
        let Some(ast) = client_request.ast.take() else {
            return Ok(None);
        };
        let timestamps = context.timestamps();
        let cluster = self.backend.cluster()?;
        let timezone = context
            .params
            .get_known(KnownParameter::TimeZone)
            .or_else(|| cluster.default_timezone());

        let mut rewrite_result = ast
            .rewrite_plan
            .apply(client_request, timezone, timestamps)
            .await?;
        client_request.ast = Some(ast);

        // Route the requests so we can skip doing this
        // if all of them go to the same shard.
        if let RewriteResult::InsertSplit(ref mut insert_split) = rewrite_result {
            super::multi_step::InsertMulti::route(insert_split, context, self.backend.cluster()?)?;
            insert_split.group_by_shard(client_request, context.prepared_statements)?;
        }

        Ok(Some(rewrite_result))
    }

    #[cfg(test)]
    pub(super) async fn parse_and_rewrite(
        &self,
        context: &mut QueryEngineContext<'_>,
        client_request: &mut ClientRequest,
    ) -> Result<Option<RewriteResult>, Error> {
        self.parse_request(context, client_request)?;
        self.rewrite_request(context, client_request).await
    }
}
