use std::sync::Arc;

use crate::{
    backend::pool::connection::aggregate::Error as AggregateError,
    frontend::router::parser::{
        Aggregate, DistinctBy, HavingRewritePlan, Nulls, OrderBy, Shard, ShardWithPriority,
        rewrite::statement::{
            group_by::GroupByRewrite,
            projection::{
                HavingRewriteResult, OrderByHelper, OrderBySource, ProjectionRewritePlan,
            },
        },
    },
    net::{BindComplete, DataRow, Field, Format, NoData},
};

use super::*;

#[test]
fn test_inconsistent_row_descriptions() {
    let route = Route::default();
    let mut multi_shard = MultiShard::new(2, &route);

    // Create two different row descriptions
    let rd1 = RowDescription::new(&[Field::text("name"), Field::bigint("id")]);
    let rd2 = RowDescription::new(&[Field::text("name")]); // Missing column

    // First row description should be processed successfully
    let result = multi_shard.handle_server_message(rd1.message()).unwrap();
    assert!(result.is_none()); // Not forwarded until all shards respond

    // Second inconsistent row description should cause an error
    let result = multi_shard.handle_server_message(rd2.message());
    assert!(result.is_err());

    if let Err(error) = result {
        let error_str = format!("{}", error);
        assert!(error_str.contains("inconsistent row descriptions"));
        assert!(error_str.contains("expected 2 columns, got 1 columns"));
    }
}

#[test]
fn test_inconsistent_data_rows() {
    let route = Route::default();
    let mut multi_shard = MultiShard::new(2, &route);

    // Set up row description first
    let rd = RowDescription::new(&[Field::text("name"), Field::bigint("id")]);
    multi_shard.handle_server_message(rd.message()).unwrap();

    // Create data rows with different column counts
    let mut dr1 = DataRow::new();
    dr1.add("test").add(123_i64);

    let mut dr2 = DataRow::new();
    dr2.add("only_name"); // Missing id column

    // First data row should be processed successfully
    let result = multi_shard.handle_server_message(dr1.message()).unwrap();
    assert!(result.is_none()); // Buffered, not forwarded immediately

    // Second inconsistent data row should cause an error
    let result = multi_shard.handle_server_message(dr2.message());
    assert!(result.is_err());

    if let Err(error) = result {
        let error_str = format!("{}", error);
        assert!(error_str.contains("inconsistent column count in data rows"));
        assert!(error_str.contains("expected 2 columns, got 1 columns"));
    }
}

#[test]
fn test_order_by_helper_after_star_expansion_is_dropped_after_sorting() {
    let mut plan = ProjectionRewritePlan::default();
    plan.order_by_helpers.push(OrderByHelper {
        sort_position: 0,
        source: OrderBySource::Column("price".into()),
        alias: "__pgdog_order_col0".into(),
        injected: true,
    });
    let mut route = Route::select(
        ShardWithPriority::new_default_unset(Shard::All),
        vec![OrderBy::AscColumn(
            "__pgdog_order_col0".into(),
            Nulls::Default,
        )],
        Default::default(),
        Default::default(),
        None,
    );
    route.projection_rewrite_plan = Some(std::sync::Arc::new(plan));
    let mut multi_shard = MultiShard::new(2, &route);

    let row_description = RowDescription::new(&[
        Field::bigint("id"),
        Field::text("value"),
        Field::timestamp("created_at"),
        Field::bigint("__pgdog_order_col0"),
    ]);
    assert!(
        multi_shard
            .handle_server_message(row_description.message())
            .unwrap()
            .is_none()
    );
    let client_description = multi_shard
        .handle_server_message(row_description.message())
        .unwrap()
        .unwrap();
    let client_description = RowDescription::from_bytes(client_description.to_bytes()).unwrap();
    assert_eq!(
        client_description
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "value", "created_at"]
    );

    let mut first = DataRow::new();
    first
        .add(1_i64)
        .add("first")
        .add("2026-01-01 00:00:00")
        .add(20_i64);
    let mut second = DataRow::new();
    second
        .add(2_i64)
        .add("second")
        .add("2026-01-02 00:00:00")
        .add(10_i64);
    multi_shard.handle_server_message(first.message()).unwrap();
    multi_shard.handle_server_message(second.message()).unwrap();

    for _ in 0..2 {
        multi_shard
            .handle_server_message(CommandComplete::from_str("SELECT 1").message())
            .unwrap();
    }

    for expected in [2_i64, 1_i64] {
        let message = multi_shard.get_server_message().unwrap();
        let row = DataRow::from_bytes(message.to_bytes()).unwrap();
        assert_eq!(row.len(), 3);
        assert_eq!(row.get::<i64>(0, Format::Text).unwrap(), expected);
    }
}

/// `SELECT customer_id, COUNT(*) ... GROUP BY customer_id HAVING ...`, with
/// `operand` passed to the HAVING filter and `__pgdog_having_0` hidden.
pub(super) fn having_route(operand: &str) -> Route {
    let aggregate = Aggregate::new_count_group_by(1, &[0]);
    let plan = ProjectionRewritePlan {
        having: Some(Box::new(HavingRewriteResult::new(
            HavingRewritePlan::new(
                String::new(),
                vec![operand.into()],
                vec!["__pgdog_having_0".into()],
                vec![],
            ),
            aggregate.clone(),
        ))),
        ..Default::default()
    };
    let mut route = Route::select(
        ShardWithPriority::new_default_unset(Shard::All),
        vec![],
        aggregate,
        Default::default(),
        None,
    );
    route.projection_rewrite_plan = Some(Arc::new(plan));
    route
}

/// Sends a row description, two groups per shard and `CommandComplete` from both shards.
/// Customer 1 has a partial count of 2 on each shard, customer 2 has 1.
fn send_having_shard_results(multi_shard: &mut MultiShard) -> Result<Vec<Message>, Error> {
    let row_description = RowDescription::new(&[
        Field::bigint("customer_id"),
        Field::bigint("count"),
        Field::bigint("__pgdog_having_0"),
    ]);
    let mut forwarded = Vec::new();
    for _ in 0..2 {
        forwarded.extend(multi_shard.handle_server_message(row_description.message())?);
    }
    for _ in 0..2 {
        for (customer, count) in [(1_i64, 2_i64), (2, 1)] {
            let mut row = DataRow::new();
            row.add(customer).add(count).add(3_i64);
            forwarded.extend(multi_shard.handle_server_message(row.message())?);
        }
    }
    for _ in 0..2 {
        forwarded.extend(
            multi_shard.handle_server_message(CommandComplete::from_str("SELECT 2").message())?,
        );
    }
    Ok(forwarded)
}

#[test]
fn test_having_collects_merged_inputs_and_drops_hidden_columns() {
    let route = having_route("count");
    let mut multi_shard = MultiShard::new(2, &route);

    let forwarded = send_having_shard_results(&mut multi_shard).unwrap();
    let [client_description] = forwarded.as_slice() else {
        panic!("expected only the row description to be forwarded")
    };
    let client_description = RowDescription::from_bytes(client_description.to_bytes()).unwrap();
    assert_eq!(
        client_description
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["customer_id", "count"]
    );

    // Every merged group is kept for the query engine to filter, with the
    // merged counts (2 + 2 and 1 + 1) as the HAVING input.
    let mut counts = Vec::new();
    for _ in 0..2 {
        let row =
            DataRow::from_bytes(multi_shard.get_server_message().unwrap().to_bytes()).unwrap();
        assert_eq!(row.len(), 2);
        counts.push(row.get::<i64>(1, Format::Text).unwrap());
    }
    counts.sort();
    assert_eq!(counts, [2, 4]);

    let command_complete =
        CommandComplete::from_bytes(multi_shard.get_server_message().unwrap().to_bytes()).unwrap();
    assert_eq!(command_complete.rows(), Some(2));
    assert!(multi_shard.get_server_message().is_none());

    multi_shard.query_complete();
    let inputs = multi_shard.take_having_inputs().unwrap();
    assert_eq!(inputs.rows(), 2);
    assert_eq!(inputs.columns().len(), 1);
}

#[test]
fn test_having_evaluation_error_clears_buffer() {
    let route = having_route("__pgdog_missing");
    let mut multi_shard = MultiShard::new(2, &route);

    let error = send_having_shard_results(&mut multi_shard).unwrap_err();
    assert!(
        matches!(
            &error,
            Error::Aggregate(AggregateError::HavingColumnMissing(alias)) if alias == "__pgdog_missing"
        ),
        "{error}"
    );
    assert!(!multi_shard.buffer.can_take());
}

#[test]
fn test_hidden_group_by_key_is_merged_then_dropped() {
    // SELECT category FROM items GROUP BY category, region
    let plan = ProjectionRewritePlan {
        group_by: Some(Box::new(GroupByRewrite::new(
            vec!["__pgdog_group_0".into()],
            Aggregate::default().with_group_by(vec![0, 1]),
        ))),
        ..Default::default()
    };
    let mut route = Route::select(
        ShardWithPriority::new_default_unset(Shard::All),
        vec![],
        Default::default(),
        Default::default(),
        None,
    );
    route.projection_rewrite_plan = Some(std::sync::Arc::new(plan));
    let mut multi_shard = MultiShard::new(2, &route);

    let row_description =
        RowDescription::new(&[Field::text("category"), Field::text("__pgdog_group_0")]);
    multi_shard
        .handle_server_message(row_description.message())
        .unwrap();
    let client_description = multi_shard
        .handle_server_message(row_description.message())
        .unwrap()
        .unwrap();
    let client_description = RowDescription::from_bytes(client_description.to_bytes()).unwrap();
    assert_eq!(client_description.fields.len(), 1);

    for (category, region) in [("drinks", "eu"), ("drinks", "us"), ("drinks", "eu")] {
        let mut row = DataRow::new();
        row.add(category).add(region);
        multi_shard.handle_server_message(row.message()).unwrap();
    }
    for _ in 0..2 {
        multi_shard
            .handle_server_message(CommandComplete::from_str("SELECT 2").message())
            .unwrap();
    }

    // One row per (category, region), like Postgres.
    for _ in 0..2 {
        let message = multi_shard.get_server_message().unwrap();
        let row = DataRow::from_bytes(message.to_bytes()).unwrap();
        assert_eq!(row.len(), 1);
        assert_eq!(row.get::<String>(0, Format::Text).unwrap(), "drinks");
    }
    let message = multi_shard.get_server_message().unwrap();
    assert_eq!(
        message.to_bytes(),
        CommandComplete::from_str("SELECT 2").message().to_bytes()
    );
}

#[test]
fn test_rd_before_dr() {
    let mut multi_shard = MultiShard::new(
        3,
        &Route::read(ShardWithPriority::new_default_unset(Shard::All)),
    );
    let rd = RowDescription::new(&[Field::bigint("id")]);
    let mut dr = DataRow::new();
    dr.add(1i64);
    for _ in 0..2 {
        let result = multi_shard
            .handle_server_message(rd.message().backend(BackendPid::for_test(1)))
            .unwrap();
        assert!(result.is_none()); // dropped
        let result = multi_shard
            .handle_server_message(dr.message().backend(BackendPid::for_test(1)))
            .unwrap();
        assert!(result.is_none()); // buffered.
    }

    let result = multi_shard.handle_server_message(rd.message()).unwrap();
    assert_eq!(result, Some(rd.message()));
    let result = multi_shard.get_server_message();
    // Waiting for command complete
    assert!(result.is_none());

    for _ in 0..3 {
        let result = multi_shard
            .handle_server_message(
                CommandComplete::from_str("SELECT 1")
                    .message()
                    .backend(BackendPid::for_test(1)),
            )
            .unwrap();
        assert!(result.is_none());
    }

    for _ in 0..2 {
        let result = multi_shard.get_server_message();
        let id = BackendPid::for_test(1);
        assert_eq!(
            result.map(|m| m.backend(id)),
            Some(dr.message().backend(id))
        );
    }

    let result = multi_shard
        .get_server_message()
        .map(|m| m.backend(BackendPid::for_test(1)));
    assert_eq!(
        result,
        Some(
            CommandComplete::from_str("SELECT 3")
                .message()
                .backend(BackendPid::for_test(1))
        )
    );

    // Buffer is empty.
    assert!(multi_shard.get_server_message().is_none());
}

#[test]
fn test_distinct_state_resets_between_requests() {
    let route = Route::select(
        ShardWithPriority::new_default_unset(Shard::All),
        vec![],
        Default::default(),
        Default::default(),
        Some(DistinctBy::Row),
    );
    let mut multi_shard = MultiShard::new(2, &route);
    let row_description = RowDescription::new(&[Field::bigint("id")]);
    let mut data_row = DataRow::new();
    data_row.add(1_i64);

    // The same DISTINCT query returning the same row in consecutive requests must
    // produce the row both times. Deduplication state is scoped to one request.
    for request in 1..=2 {
        for _ in 0..2 {
            multi_shard
                .handle_server_message(row_description.message())
                .unwrap();
            multi_shard
                .handle_server_message(data_row.message())
                .unwrap();
            multi_shard
                .handle_server_message(CommandComplete::from_str("SELECT 1").message())
                .unwrap();
        }

        let message = multi_shard
            .get_server_message()
            .unwrap_or_else(|| panic!("request {request} should return its distinct row"));
        assert_eq!(message.code(), 'D', "request {request}");

        let row = DataRow::from_bytes(message.to_bytes()).unwrap();
        assert_eq!(row.get::<i64>(0, Format::Text).unwrap(), 1);

        let message = multi_shard
            .get_server_message()
            .unwrap_or_else(|| panic!("request {request} should return CommandComplete"));
        let complete = CommandComplete::from_bytes(message.to_bytes()).unwrap();
        assert_eq!(complete.rows(), Some(1), "request {request}");
        assert!(multi_shard.get_server_message().is_none());

        multi_shard.query_complete();
    }
}

#[test]
fn test_ready_for_query_error_preservation() {
    let route = Route::default();
    let mut multi_shard = MultiShard::new(2, &route);

    // Create ReadyForQuery messages - one with transaction error, one normal
    let rfq_error = ReadyForQuery::error();
    let rfq_normal = ReadyForQuery::in_transaction(false);

    // Forward first ReadyForQuery message with error state
    let result = multi_shard
        .handle_server_message(rfq_error.message())
        .unwrap();
    assert!(result.is_none()); // Should not be forwarded yet (waiting for second shard)

    // Forward second normal ReadyForQuery message
    let result = multi_shard
        .handle_server_message(rfq_normal.message())
        .unwrap();

    // Should return the error message, not the normal one
    assert!(result.is_some());
    let returned_message = result.unwrap();
    let returned_rfq = ReadyForQuery::from_bytes(returned_message.to_bytes()).unwrap();
    assert!(returned_rfq.is_transaction_aborted());
}

#[test]
fn test_omni_command_complete_not_summed() {
    // For omni-sharded tables, we should NOT sum row counts across shards.
    let route = Route::write(ShardWithPriority::new_table_omni(Shard::All)).with_omnisharded(true);
    let mut multi_shard = MultiShard::new(3, &route);

    let backend1 = BackendPid::for_test(1);
    let backend2 = BackendPid::for_test(2);
    let backend3 = BackendPid::for_test(3);

    // All shards report UPDATE 5
    multi_shard
        .handle_server_message(
            CommandComplete::from_str("UPDATE 5")
                .message()
                .backend(backend1),
        )
        .unwrap();
    multi_shard
        .handle_server_message(
            CommandComplete::from_str("UPDATE 5")
                .message()
                .backend(backend2),
        )
        .unwrap();
    multi_shard
        .handle_server_message(
            CommandComplete::from_str("UPDATE 5")
                .message()
                .backend(backend3),
        )
        .unwrap();

    let result = multi_shard.get_server_message();
    let cc = CommandComplete::from_bytes(result.unwrap().to_bytes()).unwrap();
    // Should be 5 (from one shard), not 15 (sum of all shards)
    assert_eq!(cc.rows(), Some(5));
}

#[test]
fn test_omni_command_complete_uses_first_shard_row_count() {
    // For omni, we use the first shard's row count for consistency with DataRow behavior.
    let route = Route::write(ShardWithPriority::new_table_omni(Shard::All)).with_omnisharded(true);
    let mut multi_shard = MultiShard::new(2, &route);

    let backend1 = BackendPid::for_test(1);
    let backend2 = BackendPid::for_test(2);

    // First shard reports 7 rows
    multi_shard
        .handle_server_message(
            CommandComplete::from_str("UPDATE 7")
                .message()
                .backend(backend1),
        )
        .unwrap();

    // Second shard reports 9 rows (different, to distinguish first vs last)
    multi_shard
        .handle_server_message(
            CommandComplete::from_str("UPDATE 9")
                .message()
                .backend(backend2),
        )
        .unwrap();

    let result = multi_shard.get_server_message();
    let cc = CommandComplete::from_bytes(result.unwrap().to_bytes()).unwrap();
    // Should be 7 (from FIRST shard), not 9 (from last)
    assert_eq!(cc.rows(), Some(7));
}

#[test]
fn test_omni_data_rows_only_from_first_server() {
    // For omni-sharded tables with RETURNING, only forward DataRows from the first server.
    let route = Route::write(ShardWithPriority::new_table_omni(Shard::All)).with_omnisharded(true);
    let mut multi_shard = MultiShard::new(2, &route);

    let backend1 = BackendPid::for_test(1);
    let backend2 = BackendPid::for_test(2);

    // Setup: send RowDescription from both shards
    let rd = RowDescription::new(&[Field::bigint("id")]);
    multi_shard
        .handle_server_message(rd.message().backend(backend1))
        .unwrap();
    let rd_result = multi_shard
        .handle_server_message(rd.message().backend(backend2))
        .unwrap();
    assert!(rd_result.is_some()); // RowDescription forwarded after all shards

    // DataRow from first shard (backend1) - should be forwarded
    let mut dr1 = DataRow::new();
    dr1.add(100_i64);
    let result = multi_shard
        .handle_server_message(dr1.message().backend(backend1))
        .unwrap();
    assert!(result.is_some()); // Should be forwarded

    // DataRow from second shard (backend2) - should NOT be forwarded
    let mut dr2 = DataRow::new();
    dr2.add(200_i64);
    let result = multi_shard
        .handle_server_message(dr2.message().backend(backend2))
        .unwrap();
    assert!(result.is_none()); // Should be dropped

    // Another DataRow from first shard - should be forwarded
    let mut dr3 = DataRow::new();
    dr3.add(101_i64);
    let result = multi_shard
        .handle_server_message(dr3.message().backend(backend1))
        .unwrap();
    assert!(result.is_some()); // Should be forwarded
}

/// Statements pipelined in one exchange each get their own RowDescription,
/// and they may describe different result sets.
#[test]
fn test_pipelined_describe_forwards_every_group() {
    for shards in [1, 2] {
        let mut multi_shard = MultiShard::new(
            shards,
            &Route::read(ShardWithPriority::new_default_unset(Shard::All)),
        );

        let id = RowDescription::new(&[Field::bigint("id")]);
        let name = RowDescription::new(&[Field::text("name"), Field::bigint("id")]);
        let mut forwarded = vec![];

        for description in [&id, &name] {
            for _ in 0..shards {
                if let Some(message) = multi_shard
                    .handle_server_message(description.message())
                    .unwrap()
                {
                    forwarded.push(message);
                }
            }
        }

        assert_eq!(
            forwarded,
            vec![id.message(), name.message()],
            "{shards} shard(s)",
        );
    }
}

/// Each Bind in a pipelined exchange decides the wire format of its own rows,
/// and a server RowDescription must not take that over.
#[test]
fn test_bind_result_formats_apply_per_statement() {
    let mut multi_shard = MultiShard::new(
        2,
        &Route::read(ShardWithPriority::new_default_unset(Shard::All)),
    );

    let binary = Bind::new_params_codes_results("b1", &[], &[], &[1]);
    let text = Bind::new_statement("b2");
    let rd = RowDescription::new(&[Field::bigint("id")]);

    multi_shard.push_bind(&binary);
    multi_shard.push_bind(&text);

    for _ in 0..2 {
        multi_shard
            .handle_server_message(BindComplete.message())
            .unwrap();
    }
    for _ in 0..2 {
        multi_shard.handle_server_message(rd.message()).unwrap();
    }
    assert_eq!(multi_shard.decoder.get_format(0), Format::Binary);

    // The second statement asked for no formats.
    for _ in 0..2 {
        multi_shard
            .handle_server_message(BindComplete.message())
            .unwrap();
    }
    for _ in 0..2 {
        multi_shard.handle_server_message(rd.message()).unwrap();
    }
    assert_eq!(multi_shard.decoder.get_format(0), Format::Text);
}

/// Rows are decoded with the columns PgDog asked for itself,
/// and the client only sees the descriptions it asked for.
#[test]
fn test_descriptions_pgdog_asked_for_are_not_forwarded() {
    let mut multi_shard = MultiShard::new(
        2,
        &Route::read(ShardWithPriority::new_default_unset(Shard::All)),
    );
    multi_shard.set_describes(VecDeque::from([
        DescribedBy::Client,
        DescribedBy::PgDog,
        DescribedBy::PgDog,
    ]));

    let statement = RowDescription::new(&[Field::text("id")]);
    let portal = RowDescription::new(&[Field::bigint("id")]);
    let mut forwarded = vec![];

    for message in [statement.message(), portal.message(), NoData.message()] {
        for _ in 0..2 {
            if let Some(message) = multi_shard.handle_server_message(message.clone()).unwrap() {
                forwarded.push(message);
            }
        }
    }

    assert_eq!(forwarded, vec![statement.message()]);
    assert_eq!(multi_shard.decoder.row_description(), &portal);
    assert!(multi_shard.describes.is_empty());
}

/// A Bind that never completed is dropped at ReadyForQuery, so the next
/// exchange cannot pop it and type its rows after the wrong statement.
#[test]
fn test_ready_for_query_drops_pending_binds() {
    let mut multi_shard = MultiShard::new(
        2,
        &Route::read(ShardWithPriority::new_default_unset(Shard::All)),
    );

    multi_shard.push_bind(&Bind::new_statement("b1"));
    multi_shard.push_bind(&Bind::new_statement("b2"));

    // Only the first statement binds. The second is abandoned.
    for _ in 0..2 {
        multi_shard
            .handle_server_message(BindComplete.message())
            .unwrap();
    }
    assert_eq!(multi_shard.bound_statements.len(), 1);

    for _ in 0..2 {
        multi_shard
            .handle_server_message(ReadyForQuery::idle().message())
            .unwrap();
    }
    assert!(multi_shard.bound_statements.is_empty());
}
