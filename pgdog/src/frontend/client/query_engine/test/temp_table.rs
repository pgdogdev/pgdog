use pgdog_config::QueryParserLevel;

use crate::{
    config::load_test,
    expect_message,
    net::{DataRow, RowDescription},
};

use super::prelude::*;

#[tokio::test]
async fn test_creating_temp_sequences_locks_client() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("CREATE TEMP SEQUENCE foo"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("DROP SEQUENCE foo")).await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());
}

#[tokio::test]
async fn test_temp_sequence_drop_on_rollback() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client
        .send_simple(Query::new("CREATE TEMP SEQUENCE foo"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("ROLLBACK")).await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());
}

#[tokio::test]
async fn test_creating_temp_tables_locks_client() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();

    assert!(client.backend_locked());

    client
        .send_simple(Query::new("CREATE TEMP TABLE bar (id int)"))
        .await;
    client.read_until('Z').await.unwrap();

    assert!(client.backend_locked());

    client.send_simple(Query::new("DROP TABLE foo")).await;
    client.read_until('Z').await.unwrap();

    assert!(client.backend_locked());

    client.send_simple(Query::new("DROP TABLE bar")).await;
    client.read_until('Z').await.unwrap();

    assert!(!client.backend_locked());
}

#[tokio::test]
async fn test_temp_tables_on_commit() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int) ON COMMIT DROP"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());
}

#[tokio::test]
async fn test_temp_tables_drop_on_rollback() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client.send_simple(Query::new("ROLLBACK")).await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("DROP TABLE foo")).await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("ROLLBACK")).await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());
}

#[tokio::test]
async fn test_discard_temp_unpins_client() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());

    client.send_simple(Query::new("DISCARD TEMP")).await;
    client.read_until('Z').await.unwrap();

    assert!(!client.backend_locked());
    assert!(!client.backend_connected());
}

#[tokio::test]
async fn test_discard_temp_rollback_restores_pin() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client.send_simple(Query::new("DISCARD TEMP")).await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());
    assert!(client.backend_connected());

    client.send_simple(Query::new("ROLLBACK")).await;
    client.read_until('Z').await.unwrap();

    assert!(client.backend_locked());
    assert!(client.backend_connected());
}

#[tokio::test]
async fn test_discard_temp_commit_releases_pin() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("CREATE TEMP TABLE foo (id int)"))
        .await;
    client.read_until('Z').await.unwrap();

    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.unwrap();
    client.send_simple(Query::new("DISCARD TEMP")).await;
    client.read_until('Z').await.unwrap();
    assert!(client.backend_locked());
    assert!(client.backend_connected());

    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.unwrap();

    assert!(!client.backend_locked());
    assert!(!client.backend_connected());
}

#[tokio::test]
async fn test_rolled_back_drop_keeps_temp_table() {
    load_test();
    super::change_config(|general| general.query_parser = QueryParserLevel::On);
    let mut client = TestClient::new(Parameters::default()).await;

    for query in [
        "CREATE TEMP TABLE t_rollback_drop (x int)",
        "INSERT INTO t_rollback_drop VALUES (1)",
        "BEGIN",
        "DROP TABLE t_rollback_drop",
    ] {
        client.send_simple(Query::new(query)).await;
        client.read_until('Z').await.unwrap();
    }
    assert!(client.backend_locked());

    client.send_simple(Query::new("ROLLBACK")).await;
    client.read_until('Z').await.unwrap();
    assert!(
        client.backend_locked(),
        "the table survives ROLLBACK, so the backend stays pinned"
    );

    client
        .send_simple(Query::new("SELECT x FROM t_rollback_drop"))
        .await;
    expect_message!(client.read().await, RowDescription);
    let row = expect_message!(client.read().await, DataRow);
    assert_eq!(row.get_int(0, true), Some(1));
    client.read_until('Z').await.unwrap();

    client
        .send_simple(Query::new("DROP TABLE t_rollback_drop"))
        .await;
    client.read_until('Z').await.unwrap();
    assert!(!client.backend_locked());
}
