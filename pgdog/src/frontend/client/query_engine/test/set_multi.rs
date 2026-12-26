use crate::{
    expect_message,
    net::{CommandComplete, DataRow, ErrorResponse, ReadyForQuery},
};

use super::prelude::*;

#[tokio::test]
async fn test_set_multi_before_and_after_checkout() {
    let mut client = TestClient::new_sharded(Parameters::default()).await;
    client.send_simple(Query::new("BEGIN")).await;
    client.read_until('Z').await.expect("transaction started");

    client
        .send_simple(Query::new(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ))
        .await;
    assert_eq!(
        expect_message!(client.read().await, CommandComplete).command(),
        "SET"
    );
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'T'
    );
    assert!(!client.backend_connected());

    client
        .send_simple(Query::new(
            "SELECT current_setting('transaction_isolation')",
        ))
        .await;
    let messages = client.read_until('Z').await.expect("isolation level");
    let row = messages.into_iter().find(|m| m.code() == 'D').expect("row");
    assert_eq!(
        expect_message!(row, DataRow)
            .column(0)
            .expect("isolation level"),
        "repeatable read".as_bytes()
    );
    assert!(client.backend_connected());

    client
        .send_simple(Query::new("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
        .await;
    assert_eq!(
        expect_message!(client.read().await, ErrorResponse).code,
        "25001"
    );
    assert_eq!(
        expect_message!(client.read().await, ReadyForQuery).status,
        'E'
    );
    client.send_simple(Query::new("ROLLBACK")).await;
    client
        .read_until('Z')
        .await
        .expect("transaction rolled back");
    assert!(client.client().params.set_multi_queries().is_empty());
}
