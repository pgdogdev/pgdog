use super::*;
use crate::frontend::router::parser::advisory_lock::AdvisoryLockId;
use pg_raw_parse::{Node, nodes};
use pgdog_config::system_catalogs;
use shared::ConvergeAlgorithm;

impl QueryParser {
    /// Handle SELECT statement.
    ///
    /// # Arguments
    ///
    /// * `stmt`: SELECT statement.
    /// * `context`: Query parser context.
    ///
    pub(super) fn select(
        &mut self,
        stmt: &nodes::SelectStmt,
        context: &mut QueryParserContext,
    ) -> Result<Command, Error> {
        let mut parser = StatementParser::new(
            stmt.into(),
            context.router_context.bind,
            context.sharding_schema,
        )
        .with_aliases_of_fetched_rows(context.router_context.aliases_of_fetched_rows)
        .with_schema_lookup(SchemaLookupContext {
            db_schema: context.router_context.schema,
            user: context.router_context.cluster.user(),
            search_path: context.router_context.parameter_hints.search_path,
        })
        .with_explain(self.recorder_mut().is_some());

        if parser.is_cross_shard() {
            context
                .shards_calculator
                .push(ShardWithPriority::new_override_cross_shard_function());
        }

        // Does the statement itself change data: data-modifying CTEs,
        // locking clauses, write functions. This decides omnisharded
        // coverage; the primary/replica decision (`writes`) additionally
        // honours the conservative read/write split's transaction override.
        let mut mutates = parser.mutates();
        let (advisory_locks, mut omnisharded) =
            (parser.extract_advisory_locks(), parser.is_all_omnisharded());

        let is_using_sharded_schemas = !context.sharding_schema.schemas.is_empty();
        let client_provides_shard_id = context.shards_calculator.is_direct_from_client()
            && advisory_locks.iter().all(|lock| !lock.unlock_all);

        // If there's an advisory lock function in this query, we must always route it
        // to a deterministic `Shard`.
        //
        // If, specifically, it's advisory_lock_unlock_all(), broadcast to all shards.
        if !advisory_locks.is_empty()
            && context.shards > 1
            && !(is_using_sharded_schemas && client_provides_shard_id)
        {
            let unlock_all = advisory_locks
                .iter()
                .exactly_one()
                .map(|adv_lock| adv_lock.unlock_all)
                .unwrap_or(false);

            let shard_override = if unlock_all {
                // pg_advisory_unlock_all
                ShardWithPriority::new_override_cross_shard_function()
            } else {
                // Very simplistic direct-to-shard hashing: abs(lock_id) % shard_count
                //
                // Since advisory locks are stored in memory, we don't have to worry
                // about accounting for resharding / changing shard_count later in time
                let hashed_shard: usize = match advisory_locks
                    .iter()
                    .map(|lock| {
                        lock.id
                            .map(AdvisoryLockId::get_first_parameter)
                            .unwrap_or(0)
                            .unsigned_abs() as usize
                            % context.shards
                    })
                    .all_equal_value()
                {
                    Ok(singular_shard) => {
                        // Either we got a singular lock, or all locks hashed to the same shard.
                        singular_shard
                    }
                    Err(_) => {
                        // 2+ different shards. In this case, we error to the client,
                        // as otherwise, we'd need to do something like INSERT split, where we
                        // break apart the Client's statement, route to separate shards,
                        // and put together a response for them (+ consider deadlocks, etc).
                        // Kinda complex!
                        //
                        // Since this is not common in production, I opted to defer this
                        // in favor of quickly correcting the functionality for most common cases.
                        // TODO: eventually support something that works better
                        return Err(Error::CrossShardAdvisoryLockAttempt);
                    }
                };

                ShardWithPriority::new_override_advisory_lock(Shard::Direct(hashed_shard))
            };

            // Overrides Comment / Set / etc, since ShardSource::Override(..) sorts above them.
            context.shards_calculator.push(shard_override);
        }

        mutates |= !advisory_locks.is_empty();
        // Write override because of conservative read/write split.
        let writes = self.write_override || mutates;

        // Early return for any direct-to-shard queries.
        if context.shards_calculator.shard().is_direct() {
            return Ok(Command::Query(
                Route::read(context.shards_calculator.shard().clone())
                    .with_read(!writes)
                    .with_mutates(mutates)
                    .with_omnisharded(omnisharded)
                    .with_advisory_locks(advisory_locks)
                    .dml(),
            ));
        }

        let mut shards = HashSet::new();

        parser.set_resolved_lookups(&context.router_context.resolved_lookups);

        let shard = parser.shard()?;
        let pending_lookups = parser.take_pending_lookups();

        // Collect explain entries from the parser.
        if let Some(recorder) = self.recorder_mut() {
            recorder.extend(parser.take_explain());
        }

        let is_sharded = if shard.is_some() {
            true
        } else {
            parser.is_sharded(
                context.router_context.schema,
                context.router_context.cluster.user(),
                context.router_context.parameter_hints.search_path,
            )
        };
        let tables = shard.is_none().then(|| parser.tables());

        context.pending_lookups.extend(pending_lookups);

        if let Some(shard) = shard {
            shards.insert(shard);
        }

        // SELECT NOW(), SELECT 1
        if shards.is_empty() && stmt.from_clause().is_empty() {
            if omnisharded && mutates {
                // e.g. `WITH ins AS (INSERT INTO omni ... RETURNING id) SELECT 1`.
                // The write must reach every shard to keep them identical.
                if let Some(recorder) = self.recorder_mut() {
                    recorder.record_entry(None, "SELECT omnishard write broadcasted");
                }

                context
                    .shards_calculator
                    .push(ShardWithPriority::new_table_omni(Shard::All));
            } else {
                // check if we have sticky setting somewhere and if do
                // read the data from the sticked shard
                let sharded_tables = context.sharding_schema.tables();
                let index = if sharded_tables.is_system_catalog_sticky()
                    || sharded_tables.is_omnisharded_sticky_default()
                {
                    context.router_context.sticky.omni_index % context.shards
                } else {
                    round_robin::next(context.shards)
                };
                let shard = Shard::Direct(index);

                if let Some(recorder) = self.recorder_mut() {
                    recorder.record_entry(Some(shard.clone()), "SELECT omnishard no table");
                }

                context
                    .shards_calculator
                    .push(ShardWithPriority::new_rr_no_table(shard));
            }

            return Ok(Command::Query(
                Route::read(context.shards_calculator.shard().clone())
                    .with_read(!writes)
                    .with_mutates(mutates)
                    .with_omnisharded(omnisharded)
                    .with_advisory_locks(advisory_locks)
                    .dml(),
            ));
        }

        let order_by = Self::select_sort(stmt, context.router_context.bind);
        let from_clause_table_name = stmt.from_clause().first().and_then(|node| match node {
            Node::RangeVar(r) => Some(r.relname().expect("RangeVar always has relname")),
            _ => None,
        });

        // Shard by vector in ORDER BY clause.
        for order in &order_by {
            if let Some((vector, column_name)) = order.vector() {
                for table in context.sharding_schema.tables.tables() {
                    if &table.column == column_name
                        && (table.name.is_none()
                            || from_clause_table_name.is_some_and(|name| table.name_matches(name)))
                    {
                        let centroids = Centroids::from(&table.centroids);
                        let shard: Shard = centroids
                            .shard(vector, context.shards, table.centroid_probes)
                            .into();
                        if let Some(recorder) = self.recorder_mut() {
                            recorder.record_entry(
                                Some(shard.clone()),
                                format!("ORDER BY vector distance on {}", column_name),
                            );
                        }
                        shards.insert(shard);
                    }
                }
            }
        }

        let shard = Self::converge(&shards, ConvergeAlgorithm::default());
        let aggregates = Aggregate::parse(stmt, context.router_context.schema);
        let limit = LimitClause::new(stmt, context.router_context.bind).limit_offset()?;
        let distinct = Distinct::new(stmt).distinct();

        if let Some(shard) = shard {
            debug!("direct-to-shard {}", shard);

            context
                .shards_calculator
                .push(ShardWithPriority::new_table(shard));
        } else if is_sharded {
            debug!("table is sharded, but no sharding key detected");

            context
                .shards_calculator
                .push(ShardWithPriority::new_table(Shard::All));
        } else {
            let system_catalog_sharded =
                context.sharding_schema.tables().is_system_catalog_sharded()
                    && tables.is_some_and(|tables| {
                        tables
                            .iter()
                            .any(|table| system_catalogs().contains(&table.name))
                    });

            if system_catalog_sharded {
                debug!("system catalog sharded");

                context
                    .shards_calculator
                    .push(ShardWithPriority::new_table(Shard::All));
            } else {
                debug!(
                    "table is not sharded, defaulting to omnisharded (schema loaded: {})",
                    context.router_context.schema.is_loaded()
                );

                // Omnisharded by default (non-sharded tables, including
                // system catalogs).
                omnisharded = true;

                if mutates {
                    // A write through an omnisharded table, e.g. a
                    // data-modifying CTE, must reach every shard to keep
                    // them identical, like an omnisharded INSERT or UPDATE.
                    if let Some(recorder) = self.recorder_mut() {
                        recorder.record_entry(None, "SELECT omnishard write broadcasted");
                    }

                    context
                        .shards_calculator
                        .push(ShardWithPriority::new_table_omni(Shard::All));
                } else {
                    // Any single shard can answer a read.
                    let sharded_tables = context.sharding_schema.tables();
                    let sticky = tables.is_some_and(|tables| {
                        tables.iter().any(|table| {
                            sharded_tables.is_omnisharded_sticky(table.name) == Some(true)
                            // TODO: do we need to store and manage system_catalogs if we have `is_pg_catalog`?
                                || (table.is_pg_catalog()
                                    && sharded_tables.is_system_catalog_sticky())
                        })
                    });

                    let (rr_index, explain) = if sticky
                        || context
                            .sharding_schema
                            .tables()
                            .is_omnisharded_sticky_default()
                    {
                        (
                            context.router_context.sticky.omni_index % context.shards,
                            "sticky",
                        )
                    } else {
                        (round_robin::next(context.shards), "round robin")
                    };

                    let shard = Shard::Direct(rr_index);

                    if let Some(recorder) = self.recorder_mut() {
                        recorder.record_entry(
                            Some(shard.clone()),
                            format!("SELECT omnishard {}", explain),
                        );
                    }

                    context
                        .shards_calculator
                        .push(ShardWithPriority::new_rr_omni(shard));
                }
            }
        }

        let query = Route::select(
            context.shards_calculator.shard().clone(),
            order_by,
            aggregates,
            limit,
            distinct,
        );

        Ok(Command::Query(
            query
                .with_read(!writes)
                .with_mutates(mutates)
                .with_omnisharded(omnisharded)
                .with_advisory_locks(advisory_locks),
        ))
    }

    /// Handle the `ORDER BY` clause of a `SELECT` statement.
    ///
    /// # Arguments
    ///
    /// * `nodes`: List of parser-generated nodes from the ORDER BY clause.
    /// * `params`: Statement parameters, if any.
    ///
    fn select_sort(
        stmt: &nodes::SelectStmt,
        params: Option<StatementParameters<'_>>,
    ) -> Vec<OrderBy> {
        stmt.sort_clause()
            .into_iter()
            .enumerate()
            .filter_map(|(sort_key_position, sort_by)| {
                use pg_raw_parse::{
                    ConstValue,
                    raw::{A_Expr_Kind::*, SortByDir::*, SortByNulls},
                };

                let asc = matches!(sort_by.sortby_dir, SORTBY_DEFAULT | SORTBY_ASC);
                let nulls = match sort_by.sortby_nulls {
                    SortByNulls::SORTBY_NULLS_FIRST => Nulls::First,
                    SortByNulls::SORTBY_NULLS_LAST => Nulls::Last,
                    _ => Nulls::Default,
                };
                match sort_by.node() {
                    Node::A_Const(c) if let Some(ConstValue::Integer(i)) = c.val() => {
                        if asc {
                            Some(OrderBy::Asc(i as _, nulls))
                        } else {
                            Some(OrderBy::Desc(i as _, nulls))
                        }
                    }

                    Node::ColumnRef(c) => {
                        // TODO: save the entire column and disambiguate
                        // when reading data with RowDescription as context.
                        let col_name = c.fields().into_iter().next_back()?.as_str()?;
                        if asc {
                            Some(OrderBy::AscColumn(col_name.into(), nulls))
                        } else {
                            Some(OrderBy::DescColumn(col_name.into(), nulls))
                        }
                    }

                    Node::A_Expr(e @ nodes::A_Expr { kind: AEXPR_OP, .. })
                        if let Some("<->") = e.name().iter().next().and_then(Node::as_str) =>
                    {
                        let mut vector: Option<Vector> = None;
                        let mut column: Option<&str> = None;

                        for e in [e.lexpr(), e.rexpr()] {
                            if let Ok(vec) = Value::try_from(e) {
                                match vec {
                                    Value::Placeholder(p) => {
                                        if let Ok(param) = params?.parameter((p - 1) as _) {
                                            vector = param?.vector();
                                        }
                                    }
                                    Value::Vector(vec) => vector = Some(vec),
                                    _ => (),
                                }
                            } else if let Ok(col) = Column::try_from(e) {
                                column = Some(col.name);
                            }
                        }

                        if let Some(vector) = vector
                            && let Some(column) = column
                        {
                            Some(OrderBy::AscVectorL2Column(column.into(), vector))
                        } else {
                            None
                        }
                    }

                    _ => {
                        let helper_column_alias = OrderBy::helper_column_name(sort_key_position);

                        if asc {
                            Some(OrderBy::AscColumn(helper_column_alias, nulls))
                        } else {
                            Some(OrderBy::DescColumn(helper_column_alias, nulls))
                        }
                    }
                }
            })
            .collect()
    }
}
