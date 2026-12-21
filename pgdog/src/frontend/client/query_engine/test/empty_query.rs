use crate::{
    backend::databases::databases,
    config::load_test,
    expect_message,
    frontend::client::{Transaction, TransactionType},
    net::{EmptyQueryResponse, ReadyForQuery},
};

use super::prelude::*;

#[tokio::test]
async fn empty_query_is_answered_locally() {
    load_test();
    let mut client = TestClient::new(Parameters::default()).await;

    check_empty_queries(&mut client, 'I').await;
}

#[tokio::test]
async fn empty_query_in_failed_transaction() {
    load_test();
    let mut client = TestClient::new(Parameters::default()).await;
    client.client.transaction = Some(Transaction::new(TransactionType::ErrorReadWrite));

    check_empty_queries(&mut client, 'E').await;

    let transaction = client.client.transaction.expect("transaction stays open");
    assert!(transaction.error());
}

async fn check_empty_queries(client: &mut TestClient, expected_status: char) {
    for query in ["", " \t\r\n", ";", " \t;\r\n"] {
        client.send_simple(Query::new(query)).await;

        expect_message!(client.read().await, EmptyQueryResponse);
        let ready = expect_message!(client.read().await, ReadyForQuery);
        assert_eq!(ready.status, expected_status, "query: {query:?}");
    }

    let cluster = databases()
        .cluster(("pgdog", "pgdog"))
        .expect("test cluster");
    let pool = cluster.shards()[0].pools()[0].state();
    assert_eq!(pool.stats.counts.server_assignment_count, 0);
}
