use crate::{
    expect_message,
    net::{
        BindComplete, CommandComplete, NoData, NoticeResponse, ParameterDescription,
        ParameterStatus, ParseComplete, ReadyForQuery,
    },
};

use super::prelude::*;

/// Deferred BEGIN with a statement Describe replies with ParameterDescription + NoData.
#[tokio::test]
async fn begin_statement_describe() {
    let mut client = TestClient::new_replicas(Parameters::default()).await;

    client.send(Parse::named("tx", "BEGIN")).await;
    client.send(Bind::new_statement("tx")).await;
    client.send(Describe::new_statement("tx")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();

    assert!(!client.backend_connected());
    assert!(client.client().transaction.is_some());

    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, BindComplete);
    expect_message!(client.read().await, ParameterDescription);
    expect_message!(client.read().await, NoData);
    expect_message!(client.read().await, CommandComplete);
    let rfq = expect_message!(client.read().await, ReadyForQuery);
    assert_eq!(rfq.status, 'T');
}

/// Deferred BEGIN with a portal Describe replies with NoData only.
#[tokio::test]
async fn begin_portal_describe() {
    let mut client = TestClient::new_replicas(Parameters::default()).await;

    client.send(Parse::named("tx", "BEGIN")).await;
    client.send(Bind::new_statement("tx")).await;
    client.send(Describe::new_portal("")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();

    assert!(!client.backend_connected());

    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, BindComplete);
    expect_message!(client.read().await, NoData);
    expect_message!(client.read().await, CommandComplete);
    let rfq = expect_message!(client.read().await, ReadyForQuery);
    assert_eq!(rfq.status, 'T');
}

/// A statement and a portal Describe in one batch are answered independently.
#[tokio::test]
async fn begin_multiple_describes() {
    let mut client = TestClient::new_replicas(Parameters::default()).await;

    client.send(Parse::named("tx", "BEGIN")).await;
    client.send(Describe::new_statement("tx")).await;
    client.send(Bind::new_statement("tx")).await;
    client.send(Describe::new_portal("")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();

    assert!(!client.backend_connected());

    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, ParameterDescription);
    expect_message!(client.read().await, NoData);
    expect_message!(client.read().await, BindComplete);
    expect_message!(client.read().await, NoData);
    expect_message!(client.read().await, CommandComplete);
    let rfq = expect_message!(client.read().await, ReadyForQuery);
    assert_eq!(rfq.status, 'T');
}

async fn execute_transaction_end(client: &mut TestClient, sql: &str) {
    client.send(Parse::named("tx", sql)).await;
    client.send(Bind::new_statement("tx")).await;
    client.send(Describe::new_statement("tx")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.expect("execute transaction end");

    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, BindComplete);
    expect_message!(client.read().await, ParameterDescription);
    expect_message!(client.read().await, NoData);
}

#[tokio::test]
async fn commit_statement_describe() {
    let mut client = TestClient::new_replicas(Parameters::default()).await;
    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.expect("buffered BEGIN");
    assert!(!client.backend_connected());

    execute_transaction_end(&mut client, "COMMIT").await;
    expect_message!(client.read().await, CommandComplete);
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'I'
    );
    assert!(client.client().transaction.is_none());
}

#[tokio::test]
async fn rollback_without_transaction_describe() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;
    for connected in [false, true] {
        if connected {
            for sql in ["SET pgdog.pin TO true", "SELECT * FROM sharded WHERE false"] {
                client.send_simple(Query::new(sql)).await;
                client.read_until('Z').await.expect("pin both shards");
            }
            assert_eq!(client.engine.backend().connected_servers(), 2);
        }
        execute_transaction_end(&mut client, "ROLLBACK").await;
        let notice = expect_message!(client.read().await, NoticeResponse);
        assert_eq!(notice.message.code, "25P01");
        assert_eq!(
            expect_message!(client.read().await, CommandComplete).command(),
            "ROLLBACK"
        );
        assert_eq!(
            expect_message!(client.read().await, ReadyForQuery).status,
            'I'
        );
    }
}

#[tokio::test]
async fn connected_transaction_end_reports_parameter_once() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;
    for sql in ["COMMIT", "ROLLBACK"] {
        for query in ["BEGIN", "SELECT * FROM sharded WHERE false"] {
            client.send_simple(Query::new(query)).await;
            client.read_until('Z').await.expect("connect both shards");
        }
        assert_eq!(client.engine.backend().connected_servers(), 2);
        // Only PostgreSQL knows about this change, so the status must come from the servers.
        client
            .engine
            .backend()
            .execute("SET LOCAL application_name = 'local_name'")
            .await
            .expect("set local");

        execute_transaction_end(&mut client, sql).await;
        assert_eq!(
            expect_message!(client.read().await, CommandComplete).command(),
            sql
        );
        let status = expect_message!(client.read().await, ParameterStatus);
        assert_eq!(status.name, "application_name");
        assert_ne!(status.value.as_str(), Some("local_name"));
        assert_eq!(
            expect_message!(client.read().await, ReadyForQuery).status,
            'I'
        );
        assert!(!client.backend_connected());
    }
}
