use itertools::Itertools;

use crate::{
    expect_message,
    net::{ErrorResponse, Parameters, ReadyForQuery},
};

use super::prelude::*;

const MIXED_SET_ERROR: &str = "multi-query statement cannot be safely executed";

fn assert_mixed_set_error(error: ErrorResponse) {
    assert!(
        error.message.contains(MIXED_SET_ERROR),
        "unexpected error: {error:?}",
    );
}

pub(super) async fn assert_connection_usable(client: &mut TestClient) {
    client.send_simple(Query::new("SELECT 1")).await;
    let messages = client.read_until('Z').await.unwrap();
    assert!(
        messages.iter().any(|message| message.code() == 'C'),
        "expected a successful query response: {messages:?}",
    );
}

#[tokio::test]
async fn mixed_set_simple_returns_error() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new("SET statement_timeout TO '10s'; SELECT 1"))
        .await;
    let messages = client.read_until('Z').await.unwrap();
    let codes = messages.iter().map(|m| m.code()).collect_vec();

    assert_eq!(codes, ['C', 'T', 'D', 'C', 'Z']);
    assert!(!client.backend_connected());
    assert_connection_usable(&mut client).await;
}

#[tokio::test]
async fn mixed_set_more_than_one_query_error() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new(
            "SET statement_timeout TO '10s'; SELECT 1; SELECT 2;",
        ))
        .await;
    let err = client.read_until('Z').await.unwrap_err();
    assert_mixed_set_error(*err);
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'I'
    );
    assert!(!client.backend_connected());
    assert_connection_usable(&mut client).await;
}

#[tokio::test]
async fn simple_split_stops_after_transaction_error() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;

    client
        .send_simple(Query::new(
            "BEGIN; SET pgdog.shard TO 0; SELECT 1 / 0; COMMIT;",
        ))
        .await;

    let error = client.read_until('Z').await.unwrap_err();
    assert_eq!(error.code, "22012");
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'E'
    );
    assert!(!client.backend_connected());

    assert_connection_usable(&mut client).await;
}
