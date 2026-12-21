use crate::backend::ShardedTables;
use crate::backend::schema::Schema;
use crate::frontend::router::Ast;
use crate::frontend::router::parser::rewrite::statement::plan::RewriteResult;
use crate::frontend::router::parser::rewrite::statement::projection;
use crate::frontend::router::parser::route::{Route, Shard, ShardWithPriority};
use crate::frontend::{
    PreparedStatements,
    router::parser::{Limit, Nulls, OrderBy},
};
use pgdog_vector::Vector;
use std::sync::Arc;

use super::prelude::*;
use super::test_sharded_client;

fn route(shard: Shard) -> Route {
    Route::select(
        ShardWithPriority::new_table(shard),
        vec![],
        Default::default(),
        Limit::default(),
        None,
    )
}

#[tokio::test]
async fn direct_aggregate_keeps_base_sql() {
    let sql = "SELECT AVG(price) FROM products";
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert_eq!(query.query(), sql, "pre-route phase must not add helpers");

    client_request.route = Some(route(Shard::Direct(0)));
    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert_eq!(query.query(), sql);
    assert!(client_request.route().projection_rewrite_plan.is_none());
}

#[tokio::test]
async fn cross_shard_aggregate_adds_and_tracks_helpers() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(
        "SELECT AVG(price) FROM products",
    ))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::All));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(query.query().contains("__pgdog_count_col0"));
    assert!(query.query().contains("__pgdog_sum_col0"));
    assert_eq!(
        client_request
            .route()
            .projection_rewrite_plan
            .as_deref()
            .expect("projection rewrite plan")
            .aggregate_helpers
            .len(),
        2
    );
}

#[tokio::test]
async fn cross_shard_having_rewrites_and_replaces_route_aggregate() {
    let sql = "SELECT customer_id, COUNT(*) AS orders \
               FROM purchases GROUP BY customer_id HAVING COUNT(*) > 2";
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::All));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(query.query().contains("__pgdog_having_0"));
    assert_eq!(
        client_request.route().aggregate().targets().len(),
        2,
        "both the selected and hidden COUNT must be merged"
    );
    assert!(
        client_request
            .route()
            .projection_rewrite_plan
            .as_deref()
            .expect("projection rewrite plan")
            .having
            .is_some()
    );
}

#[tokio::test]
async fn direct_having_keeps_native_postgres_semantics() {
    let sql = "SELECT customer_id, COUNT(*) AS orders \
               FROM purchases GROUP BY customer_id HAVING COUNT(*) > 2";
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::Direct(0)));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert_eq!(query.query(), sql);
    assert!(client_request.route().projection_rewrite_plan.is_none());
}

#[tokio::test]
async fn named_prepared_aggregate_uses_cross_shard_variant() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![
        ProtocolMessage::Parse(Parse::named(
            "avg_measurement",
            "SELECT AVG(value) FROM measurements",
        )),
        ProtocolMessage::Bind(Bind::new_params("avg_measurement", &[])),
        ProtocolMessage::Execute(Execute::new()),
        ProtocolMessage::Sync(Sync),
    ]);

    let mut engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    engine
        .rewrite_extended(&mut context, &mut client_request.messages)
        .unwrap();
    let base = match &client_request.messages[1] {
        ProtocolMessage::Bind(bind) => bind.statement().to_owned(),
        _ => panic!("expected Bind"),
    };
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::All));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let variant = format!("{base}_cross_shard");
    match &client_request.messages[0] {
        ProtocolMessage::Parse(parse) => {
            assert_eq!(parse.name(), variant);
            assert!(parse.query().contains("__pgdog_count_col0"));
        }
        _ => panic!("expected Parse"),
    }
    match &client_request.messages[1] {
        ProtocolMessage::Bind(bind) => assert_eq!(bind.statement(), variant),
        _ => panic!("expected Bind"),
    }

    let cache = PreparedStatements::global();
    let cache = cache.read();
    assert!(
        !cache
            .rewritten_parse(&base)
            .unwrap()
            .query()
            .contains("__pgdog_")
    );
    assert!(
        cache
            .rewritten_parse(&variant)
            .unwrap()
            .query()
            .contains("__pgdog_count_col0")
    );
}

#[tokio::test]
async fn named_prepared_direct_aggregate_keeps_base_variant() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![
        ProtocolMessage::Parse(Parse::named(
            "direct_avg",
            "SELECT AVG(value) FROM direct_measurements",
        )),
        ProtocolMessage::Bind(Bind::new_params("direct_avg", &[])),
        ProtocolMessage::Execute(Execute::new()),
        ProtocolMessage::Sync(Sync),
    ]);

    let mut engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    engine
        .rewrite_extended(&mut context, &mut client_request.messages)
        .unwrap();
    let base = match &client_request.messages[1] {
        ProtocolMessage::Bind(bind) => bind.statement().to_owned(),
        _ => panic!("expected Bind"),
    };
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::Direct(0)));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    match &client_request.messages[0] {
        ProtocolMessage::Parse(parse) => {
            assert_eq!(parse.name(), base);
            assert!(!parse.query().contains("__pgdog_"));
        }
        _ => panic!("expected Parse"),
    }
    match &client_request.messages[1] {
        ProtocolMessage::Bind(bind) => assert_eq!(bind.statement(), base),
        _ => panic!("expected Bind"),
    }
    assert!(
        PreparedStatements::global()
            .read()
            .rewritten_parse(&format!("{base}_cross_shard"))
            .is_none()
    );
}

#[tokio::test]
async fn cross_shard_order_by_projects_missing_sort_column() {
    let sql = "SELECT id FROM products ORDER BY price";
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::AscColumn("price".into(), Nulls::Default)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(query.query().contains("price AS __pgdog_order_col0"));
    assert_eq!(
        client_request.route().order_by(),
        &[OrderBy::AscColumn(
            "__pgdog_order_col0".into(),
            Nulls::Default
        )]
    );
    assert_eq!(
        client_request
            .route()
            .projection_rewrite_plan
            .as_deref()
            .expect("projection rewrite plan")
            .order_by_helpers
            .len(),
        1
    );
}

#[tokio::test]
async fn cross_shard_order_by_helper_keeps_nulls_placement() {
    let sql = "SELECT id FROM products ORDER BY price DESC NULLS LAST";
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::DescColumn("price".into(), Nulls::Last)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    assert_eq!(
        client_request.route().order_by(),
        &[OrderBy::DescColumn(
            "__pgdog_order_col0".into(),
            Nulls::Last
        )]
    );
}

#[test]
fn cached_projection_does_not_depend_on_first_route_order() {
    let sql = "SELECT id FROM products ORDER BY embedding <-> $1, price";
    let ast = Arc::new(Ast::parse(sql).unwrap());
    let mut first = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
    first.ast = Some(Arc::clone(&ast));
    first.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::AscColumn("price".into(), Nulls::Default)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        &mut first,
        &Schema::default(),
        &ShardedTables::default(),
        None,
    )
    .unwrap();
    let first_query = match &first.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(first_query.query().contains("__pgdog_order_col0"));
    assert!(first_query.query().contains("__pgdog_order_col1"));
    assert_eq!(
        first.route().order_by(),
        &[OrderBy::AscColumn(
            "__pgdog_order_col1".into(),
            Nulls::Default
        )]
    );

    let mut second = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
    second.ast = Some(ast);
    second.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![
            OrderBy::AscVectorL2Column("embedding".into(), Vector::from(&[1.0, 2.0, 3.0][..])),
            OrderBy::AscColumn("price".into(), Nulls::Default),
        ],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        &mut second,
        &Schema::default(),
        &ShardedTables::default(),
        None,
    )
    .unwrap();
    assert_eq!(
        second.route().order_by(),
        &[
            OrderBy::AscColumn("__pgdog_order_col0".into(), Nulls::Default),
            OrderBy::AscColumn("__pgdog_order_col1".into(), Nulls::Default)
        ]
    );
}

#[test]
fn aliased_projected_sort_column_remaps_route() {
    let sql = "SELECT price AS item_price FROM products ORDER BY price";
    let mut request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
    request.ast = Some(Arc::new(Ast::parse(sql).unwrap()));
    request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::AscColumn("price".into(), Nulls::Default)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        &mut request,
        &Schema::default(),
        &ShardedTables::default(),
        None,
    )
    .unwrap();

    let query = match &request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(!query.query().contains("__pgdog_order_col"));
    assert_eq!(
        request.route().order_by(),
        &[OrderBy::AscColumn("item_price".into(), Nulls::Default)]
    );
    assert!(
        !request
            .route()
            .projection_rewrite_plan
            .as_deref()
            .expect("projection rewrite plan")
            .order_by_helpers[0]
            .injected
    );
}

#[test]
fn duplicate_sort_column_names_use_injected_helper() {
    let sql = "SELECT a.price, b.price FROM a JOIN b ON a.id = b.a_id ORDER BY b.price";
    let mut request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
    request.ast = Some(Arc::new(Ast::parse(sql).unwrap()));
    request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::AscColumn("price".into(), Nulls::Default)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        &mut request,
        &Schema::default(),
        &ShardedTables::default(),
        None,
    )
    .unwrap();

    let query = match &request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(query.query().contains("b.price AS __pgdog_order_col0"));
    assert_eq!(
        request.route().order_by(),
        &[OrderBy::AscColumn(
            "__pgdog_order_col0".into(),
            Nulls::Default
        )]
    );
}

#[test]
fn helper_replaces_the_matching_duplicate_order_by_position() {
    let sql = "SELECT a.price FROM a JOIN b ON a.id = b.a_id ORDER BY a.price, b.price";
    let mut request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(sql))]);
    request.ast = Some(Arc::new(Ast::parse(sql).unwrap()));
    request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![
            OrderBy::AscColumn("price".into(), Nulls::Default),
            OrderBy::AscColumn("price".into(), Nulls::Default),
        ],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        &mut request,
        &Schema::default(),
        &ShardedTables::default(),
        None,
    )
    .unwrap();

    assert_eq!(
        request.route().order_by(),
        &[
            OrderBy::AscColumn("price".into(), Nulls::Default),
            OrderBy::AscColumn("__pgdog_order_col1".into(), Nulls::Default)
        ]
    );
}

#[tokio::test]
async fn aggregate_order_by_and_offset_compose_after_route() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![ProtocolMessage::Query(Query::new(
        "SELECT AVG(value) FROM measurements ORDER BY created_at LIMIT 10 OFFSET 5",
    ))]);

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(Route::select(
        ShardWithPriority::new_table(Shard::All),
        vec![OrderBy::AscColumn("created_at".into(), Nulls::Default)],
        Default::default(),
        Limit::default(),
        None,
    ));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();
    result
        .as_ref()
        .unwrap()
        .apply_after_route(client_request)
        .unwrap();

    let query = match &client_request.messages[0] {
        ProtocolMessage::Query(query) => query,
        _ => panic!("expected Query"),
    };
    assert!(query.query().contains("__pgdog_count_col0"));
    assert!(query.query().contains("created_at AS __pgdog_order_col0"));
    assert!(query.query().contains("LIMIT 10::bigint + 5::bigint"));
    assert!(!query.query().contains("OFFSET"));

    let route = client_request.route();
    assert_eq!(
        route.order_by(),
        &[OrderBy::AscColumn(
            "__pgdog_order_col0".into(),
            Nulls::Default
        )]
    );
    let plan = route
        .projection_rewrite_plan
        .as_deref()
        .expect("projection rewrite plan");
    assert_eq!(plan.aggregate_helpers[0].alias, "__pgdog_count_col0");
    assert_eq!(plan.order_by_helpers[0].alias, "__pgdog_order_col0");
    assert_eq!(
        route.limit(),
        &Limit {
            limit: Some(10),
            offset: Some(5),
        }
    );
}

#[tokio::test]
async fn split_anonymous_prepare_rewrites_each_execution_once() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::default();
    client
        .client_request
        .push(ProtocolMessage::Parse(Parse::new_anonymous(
            "SELECT AVG(value) FROM split_measurements",
        )));
    client
        .client_request
        .push(ProtocolMessage::Describe(Describe::new_statement("")));
    client.client_request.push(Flush.into());

    {
        let engine = QueryEngine::from_client(&client).unwrap();
        let (mut context, client_request) = QueryEngineContext::new(&mut client);
        let result = engine
            .parse_and_rewrite(&mut context, client_request)
            .await
            .unwrap();
        client_request.route = Some(route(Shard::All));
        projection::finalize_after_route(
            client_request,
            &Schema::default(),
            &ShardedTables::default(),
            result.as_ref().and_then(RewriteResult::offset_plan),
        )
        .unwrap();
    }

    let parse = match &client.client_request.messages[0] {
        ProtocolMessage::Parse(parse) => parse,
        _ => panic!("expected Parse"),
    };
    assert_eq!(parse.query().matches("__pgdog_count_col0").count(), 1);
    assert!(
        !client
            .client_request
            .last_parse
            .as_ref()
            .unwrap()
            .query()
            .contains("__pgdog_count_col0")
    );

    client.client_request.clear();
    client
        .client_request
        .push(ProtocolMessage::Bind(Bind::new_params("", &[])));
    client
        .client_request
        .push(ProtocolMessage::Execute(Execute::new()));
    client.client_request.push(ProtocolMessage::Sync(Sync));

    let engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::All));

    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    assert_eq!(
        client_request
            .last_parse
            .as_ref()
            .unwrap()
            .query()
            .matches("__pgdog_count_col0")
            .count(),
        1
    );
    assert!(
        client_request
            .messages
            .iter()
            .all(|message| !matches!(message, ProtocolMessage::Parse(_)))
    );
}

#[tokio::test]
async fn named_statement_can_switch_from_direct_to_cross_shard_variant() {
    let mut client = test_sharded_client();
    client.client_request = ClientRequest::from(vec![
        ProtocolMessage::Parse(Parse::named(
            "route_switch",
            "SELECT AVG(value) FROM route_switch_measurements",
        )),
        ProtocolMessage::Sync(Sync),
    ]);

    let base = {
        let mut engine = QueryEngine::from_client(&client).unwrap();
        let (mut context, client_request) = QueryEngineContext::new(&mut client);
        engine
            .rewrite_extended(&mut context, &mut client_request.messages)
            .unwrap();
        let base = match &client_request.messages[0] {
            ProtocolMessage::Parse(parse) => parse.name().to_owned(),
            _ => panic!("expected Parse"),
        };
        let result = engine
            .parse_and_rewrite(&mut context, client_request)
            .await
            .unwrap();
        client_request.route = Some(route(Shard::Direct(0)));
        projection::finalize_after_route(
            client_request,
            &Schema::default(),
            &ShardedTables::default(),
            result.as_ref().and_then(RewriteResult::offset_plan),
        )
        .unwrap();
        base
    };

    client.client_request.clear();
    client
        .client_request
        .push(ProtocolMessage::Bind(Bind::new_params("route_switch", &[])));
    client
        .client_request
        .push(ProtocolMessage::Execute(Execute::new()));
    client.client_request.push(ProtocolMessage::Sync(Sync));

    let mut engine = QueryEngine::from_client(&client).unwrap();
    let (mut context, client_request) = QueryEngineContext::new(&mut client);
    engine
        .rewrite_extended(&mut context, &mut client_request.messages)
        .unwrap();
    let result = engine
        .parse_and_rewrite(&mut context, client_request)
        .await
        .unwrap();
    client_request.route = Some(route(Shard::All));
    projection::finalize_after_route(
        client_request,
        &Schema::default(),
        &ShardedTables::default(),
        result.as_ref().and_then(RewriteResult::offset_plan),
    )
    .unwrap();

    match &client_request.messages[0] {
        ProtocolMessage::Bind(bind) => {
            assert_eq!(bind.statement(), format!("{base}_cross_shard"));
        }
        _ => panic!("expected Bind"),
    }
}
