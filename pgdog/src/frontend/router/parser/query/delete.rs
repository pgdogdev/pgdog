use super::*;

impl QueryParser {
    pub(super) fn delete(
        &mut self,
        stmt: pg_raw_parse::Node<'_>,
        context: &mut QueryParserContext,
    ) -> Result<Command, Error> {
        let schema_lookup = SchemaLookupContext {
            db_schema: context.router_context.schema,
            user: context.router_context.cluster.user(),
            search_path: context.router_context.parameter_hints.search_path,
        };
        let mut parser =
            StatementParser::new(stmt, context.router_context.bind, context.sharding_schema)
                .with_schema_lookup(schema_lookup)
                .with_explain(self.recorder_mut().is_some());
        parser.set_resolved_lookups(&context.router_context.resolved_lookups);

        let is_sharded = parser.is_sharded(
            context.router_context.schema,
            context.router_context.cluster.user(),
            context.router_context.parameter_hints.search_path,
        );
        let shard = parser.shard()?;
        if let Some(recorder) = self.recorder_mut() {
            recorder.extend(parser.take_explain());
        }
        let pending_lookups = parser.take_pending_lookups();
        context.pending_lookups.extend(pending_lookups);
        let omnisharded = !is_sharded && shard.is_none();

        if let Some(shard) = shard {
            if let Some(recorder) = self.recorder_mut() {
                recorder.record_entry(
                    Some(shard.clone()),
                    "DELETE matched WHERE clause for sharding key",
                );
            }
            context
                .shards_calculator
                .push(ShardWithPriority::new_table(shard));
        } else {
            if let Some(recorder) = self.recorder_mut() {
                recorder.record_entry(None, "DELETE fell back to broadcast");
            }
            if is_sharded {
                context
                    .shards_calculator
                    .push(ShardWithPriority::new_table(Shard::All));
            } else {
                context
                    .shards_calculator
                    .push(ShardWithPriority::new_rr_omni(Shard::All));
            }
        }

        Ok(Command::Query(
            Route::write(context.shards_calculator.shard())
                .with_omnisharded(omnisharded)
                .dml(),
        ))
    }
}
