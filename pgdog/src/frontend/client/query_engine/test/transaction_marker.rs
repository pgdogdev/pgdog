use pgdog_config::{ReadWriteSplit, Role};
use pgdog_stats::Lsn;

use super::prelude::*;
use crate::{
    backend::{
        databases::databases,
        pool::{Pool, lb::transaction_marker::MARKERS},
    },
    config::load_test_replicas,
    expect_message,
    net::{DataRow, ReadyForQuery, RowDescription},
};

async fn select_in_transaction(client: &mut TestClient, begin: &str, query: Query) {
    client.send_simple(Query::new(begin)).await;
    client.read_until('Z').await.expect("transaction started");

    client.send_simple(query).await;
    expect_message!(client.read().await, RowDescription);
    let row = expect_message!(client.read().await, DataRow);
    assert_eq!(row.column(0).expect("query result"), "42".as_bytes());
    client.read_until('C').await.expect("query completed");
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'T'
    );
}

#[tokio::test]
async fn test_transaction_marker_records_lsn() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;
    let marker = "test_transaction_marker_records_lsn";
    assert!(MARKERS.lsn(marker).is_none());

    let query = Query::new(format!("/* pgdog_txn_id: {marker} */ SELECT 42"));
    select_in_transaction(&mut client, "BEGIN", query).await;
    assert!(MARKERS.lsn(marker).is_none());

    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.expect("transaction committed");
    let recorded = MARKERS
        .lsn(marker)
        .expect("transaction marker LSN after commit");
    assert!(recorded > Lsn::default());
}

#[tokio::test]
async fn test_no_transaction_marker_without_comment() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;
    let before = MARKERS.len();

    select_in_transaction(&mut client, "BEGIN", Query::new("SELECT 42")).await;
    assert_eq!(MARKERS.len(), before);

    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.expect("transaction committed");
    assert_eq!(MARKERS.len(), before);
}

async fn client_with_recorded_marker(marker: &str) -> (TestClient, Query) {
    load_test_replicas();
    super::change_config(|general| general.read_write_split = ReadWriteSplit::ExcludePrimary);
    let mut client = TestClient::new(Parameters::default()).await;
    let marked = Query::new(format!("/* pgdog_txn_id: {marker} */ SELECT 42"));

    select_in_transaction(&mut client, "BEGIN", marked.clone()).await;
    client.send_simple(Query::new("COMMIT")).await;
    client.read_until('Z').await.expect("transaction committed");
    assert!(MARKERS.lsn(marker).is_some());
    assert!(!client.backend_connected());
    (client, marked)
}

fn pool(role: Role) -> Pool {
    databases()
        .cluster(("pgdog", "pgdog"))
        .expect("test cluster")
        .shards()[0]
        .pools_with_roles()
        .into_iter()
        .find_map(|(candidate, pool)| (candidate == role).then_some(pool))
        .expect("test pool for role")
}

#[tokio::test]
async fn test_transaction_marker_routes_read_only_transactions_to_primary() {
    let (mut client, marked) = client_with_recorded_marker("read-only-transactions").await;
    let primary = pool(Role::Primary);
    let replica = pool(Role::Replica);

    for _ in 0..5 {
        for (query, expected, other) in [
            (marked.clone(), &primary, &replica),
            (Query::new("SELECT 42"), &replica, &primary),
        ] {
            select_in_transaction(&mut client, "BEGIN READ ONLY", query).await;
            assert_eq!(expected.state().checked_out, 1);
            assert_eq!(other.state().checked_out, 0);

            client.send_simple(Query::new("COMMIT")).await;
            client.read_until('Z').await.expect("transaction committed");
            assert!(!client.backend_connected());
        }
    }
}

#[tokio::test]
async fn test_transaction_marker_routes_standalone_reads_to_primary() {
    let (mut client, marked) = client_with_recorded_marker("standalone-reads").await;
    let primary = pool(Role::Primary);
    let replica = pool(Role::Replica);
    let assignments = |pool: &Pool| pool.state().stats.counts.server_assignment_count;

    for (query, expected, other) in [
        (Query::new("SELECT 42"), &replica, &primary),
        (marked.clone(), &primary, &replica),
        (marked, &primary, &replica),
        (Query::new("SELECT 42"), &replica, &primary),
    ] {
        let expected_before = assignments(expected);
        let other_before = assignments(other);
        client.send_simple(query).await;
        client.read_until('Z').await.expect("standalone read");
        assert!(!client.backend_connected());
        assert_eq!(assignments(expected), expected_before + 1);
        assert_eq!(assignments(other), other_before);
    }
}
