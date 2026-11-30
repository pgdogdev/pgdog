use std::ops::Deref;

use pgdog_config::RewriteMode;

use crate::{
    backend::databases::reload_from_existing,
    config::{config, load_test_sharded, set},
    frontend::client::query_engine::multi_step::SUBQUERY_FETCH_SIZE_LIMIT,
    net::ErrorResponse,
    util::human_bytes,
};

use super::prelude::*;

// The subquery returns about 120 MB (60,000 rows, 1,000 bytes each, from each of the 2 shards)
const SUBQUERY_OVER_SIZE_LIMIT: &str = "SELECT * FROM sharded WHERE value IN (SELECT repeat('x', 1000) FROM sharded s, generate_series(1, 60000) g)";

async fn query_ok(client: &mut TestClient, sql: &str) {
    client.send_simple(Query::new(sql)).await;
    client.read_until('Z').await.unwrap();
}

async fn query_error(client: &mut TestClient, sql: &str) -> ErrorResponse {
    client.send_simple(Query::new(sql)).await;
    let error = client.read_until('Z').await.unwrap_err();
    client.read_until('Z').await.unwrap();
    error
}

#[tokio::test]
async fn test_subquery_fetch_size_limit() {
    load_test_sharded();
    let mut config = config().deref().clone();
    config.config.rewrite.enabled = true;
    config.config.rewrite.subqueries = RewriteMode::Rewrite;
    set(config).unwrap();
    reload_from_existing().unwrap();

    let mut client = TestClient::new(Parameters::default()).await;

    // One row of `sharded` on each shard
    let id_shard0 = client.random_id_for_shard(0);
    let id_shard1 = client.random_id_for_shard(1);
    query_ok(
        &mut client,
        "DELETE FROM sharded WHERE value IN ('fetch_limit_0', 'fetch_limit_1')",
    )
    .await;
    query_ok(
        &mut client,
        &format!(
            "INSERT INTO sharded (id, value) VALUES ({id_shard0}, 'fetch_limit_0'), ({id_shard1}, 'fetch_limit_1')"
        ),
    )
    .await;

    let expected_message = format!(
        "rows fetched for cross-shard subquery, CTE or JOIN are too large (more than {})",
        human_bytes(SUBQUERY_FETCH_SIZE_LIMIT)
    );

    // Outside a transaction, the client gets the error and can run the next statement
    let error = query_error(&mut client, SUBQUERY_OVER_SIZE_LIMIT).await;
    assert_eq!(error.message, expected_message);
    query_ok(&mut client, "SELECT 1").await;

    // Inside a transaction, the error will abort the transaction until ROLLBACK
    query_ok(&mut client, "BEGIN").await;
    let error = query_error(&mut client, SUBQUERY_OVER_SIZE_LIMIT).await;
    assert_eq!(error.message, expected_message);
    let error = query_error(&mut client, "SELECT 1").await;
    assert_eq!(error.code, "25P02");
    query_ok(&mut client, "ROLLBACK").await;
    query_ok(&mut client, "SELECT 1").await;

    query_ok(
        &mut client,
        "DELETE FROM sharded WHERE value IN ('fetch_limit_0', 'fetch_limit_1')",
    )
    .await;
}
