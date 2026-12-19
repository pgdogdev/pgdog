use crate::{
    config::load_test,
    expect_message,
    net::{
        BindComplete, CommandComplete, DataRow, ErrorResponse, ParseComplete, ReadyForQuery,
        bind::Parameter,
    },
};

use super::prelude::*;

/// Single primary: the query parser only runs for session control statements.
async fn new_client() -> TestClient {
    load_test();
    TestClient::new(Parameters::default()).await
}

async fn prepare(client: &mut TestClient, name: &str, query: &str) {
    client.send(Parse::named(name, query)).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();
    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, ReadyForQuery);
}

async fn simple_command(client: &mut TestClient, query: &str) -> String {
    client.send_simple(Query::new(query)).await;
    let command = expect_message!(client.read().await, CommandComplete)
        .command()
        .to_owned();
    expect_message!(client.read().await, ReadyForQuery);
    command
}

async fn simple_error(client: &mut TestClient, query: &str) -> (ErrorResponse, ReadyForQuery) {
    client.send_simple(Query::new(query)).await;
    let error = expect_message!(client.read().await, ErrorResponse);
    let ready = expect_message!(client.read().await, ReadyForQuery);
    (error, ready)
}

/// Bind and execute a statement that returns one integer.
async fn execute_one(client: &mut TestClient, name: &str) -> Result<i64, ErrorResponse> {
    client
        .send(Bind::new_params(name, &[Parameter::new(b"1")]))
        .await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();

    let messages = client.read_until('Z').await?;
    let row = messages
        .iter()
        .find(|message| message.code() == 'D')
        .expect("DataRow");
    Ok(DataRow::try_from(row.clone())
        .unwrap()
        .get_int(0, true)
        .expect("integer"))
}

#[tokio::test]
async fn test_deallocate_named_statement() {
    let mut client = new_client().await;
    prepare(&mut client, "stmt", "SELECT $1::bigint").await;

    assert_eq!(
        simple_command(&mut client, "DEALLOCATE stmt").await,
        "DEALLOCATE"
    );
    assert_eq!(client.client().prepared_statements.num_statements(), 0);

    // Postgres: the statement is gone.
    let error = execute_one(&mut client, "stmt").await.unwrap_err();
    assert_eq!(error.code, "26000");
    client.read_until('Z').await.ok();

    let (error, ready) = simple_error(&mut client, "DEALLOCATE stmt").await;
    assert_eq!(error.code, "26000");
    assert_eq!(ready.status, 'I');
}

#[tokio::test]
async fn test_deallocate_keeps_other_clients_statements() {
    let mut a = new_client().await;
    let mut b = TestClient::new(Parameters::default()).await;

    // Same query text: both clients share one server statement.
    prepare(&mut a, "a_stmt", "SELECT $1::bigint + 41").await;
    prepare(&mut b, "b_stmt", "SELECT $1::bigint + 41").await;
    assert_eq!(execute_one(&mut b, "b_stmt").await.unwrap(), 42);

    assert_eq!(
        simple_command(&mut a, "DEALLOCATE a_stmt").await,
        "DEALLOCATE"
    );
    assert_eq!(execute_one(&mut b, "b_stmt").await.unwrap(), 42);

    assert_eq!(
        simple_command(&mut b, "DEALLOCATE ALL").await,
        "DEALLOCATE ALL"
    );
    assert_eq!(b.client().prepared_statements.num_statements(), 0);
}

#[tokio::test]
async fn test_deallocate_internal_name_is_not_forwarded() {
    let mut client = new_client().await;
    prepare(&mut client, "stmt", "SELECT $1::bigint").await;

    let (error, _) = simple_error(&mut client, "DEALLOCATE __pgdog_1").await;
    assert_eq!(error.code, "26000");
    assert!(!client.backend_connected());
}

#[tokio::test]
async fn test_deallocate_extended_protocol() {
    let mut client = new_client().await;
    prepare(&mut client, "stmt", "SELECT $1::bigint").await;

    client.send(Parse::new_anonymous("DEALLOCATE stmt")).await;
    client.send(Bind::new_statement("")).await;
    client.send(Execute::new()).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();

    expect_message!(client.read().await, ParseComplete);
    expect_message!(client.read().await, BindComplete);
    assert_eq!(
        expect_message!(client.read().await, CommandComplete).command(),
        "DEALLOCATE"
    );
    expect_message!(client.read().await, ReadyForQuery);
    assert_eq!(client.client().prepared_statements.num_statements(), 0);
}

#[tokio::test]
async fn test_deallocate_in_transaction_marks_error() {
    let mut client = new_client().await;

    assert_eq!(simple_command(&mut client, "BEGIN").await, "BEGIN");
    let (error, ready) = simple_error(&mut client, "DEALLOCATE missing").await;
    assert_eq!(error.code, "26000");
    assert_eq!(ready.status, 'E');

    let (error, _) = simple_error(&mut client, "DEALLOCATE ALL").await;
    assert_eq!(error.code, "25P02");
    assert_eq!(simple_command(&mut client, "ROLLBACK").await, "ROLLBACK");
}

#[tokio::test]
async fn test_deallocate_forwards_server_prepare() {
    let mut client = new_client().await;

    // PREPARE isn't rewritten without `prepared_statements = "full"`,
    // so the statement only exists on the server.
    assert_eq!(simple_command(&mut client, "BEGIN").await, "BEGIN");
    assert_eq!(
        simple_command(&mut client, "PREPARE raw_stmt AS SELECT 1").await,
        "PREPARE"
    );
    assert_eq!(
        simple_command(&mut client, "DEALLOCATE raw_stmt").await,
        "DEALLOCATE"
    );
    let (error, _) = simple_error(&mut client, "EXECUTE raw_stmt").await;
    assert_eq!(error.code, "26000");
    assert_eq!(simple_command(&mut client, "ROLLBACK").await, "ROLLBACK");
}

/// Read one response up to ReadyForQuery, returning message codes and the error, if any.
async fn read_codes(client: &mut TestClient) -> (Vec<char>, Option<ErrorResponse>) {
    let mut codes = vec![];
    let mut error = None;
    loop {
        let message = client.read().await;
        codes.push(message.code());
        match message.code() {
            'E' => error = Some(ErrorResponse::try_from(message).unwrap()),
            'Z' => return (codes, error),
            _ => (),
        }
    }
}

/// Postgrex sends a query in two requests: Parse + Describe + Sync,
/// then Bind + Execute + Close + Sync.
async fn postgrex_query(
    client: &mut TestClient,
    query: &str,
    statements_after_describe: usize,
) -> (Vec<char>, Option<ErrorResponse>) {
    client.send(Parse::new_anonymous(query)).await;
    client.send(Describe::new_statement("")).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();
    let (codes, error) = read_codes(client).await;
    assert_eq!(codes, ['1', 't', 'n', 'Z']);
    assert!(error.is_none());
    // Describing DEALLOCATE doesn't release anything.
    assert_eq!(
        client.client().prepared_statements.num_statements(),
        statements_after_describe
    );

    client.send(Bind::new_statement("")).await;
    client.send(Execute::new()).await;
    client.send(Close::named("")).await;
    client.send(Sync).await;
    client.try_process().await.unwrap();
    read_codes(client).await
}

#[tokio::test]
async fn test_deallocate_postgrex_flow() {
    for full in [false, true] {
        let mut client = new_client().await;
        if full {
            client = client.with_full_prepared_statements();
        }
        prepare(&mut client, "stmt", "SELECT $1::bigint").await;

        let (codes, error) = postgrex_query(&mut client, "DEALLOCATE stmt", 1).await;
        assert_eq!(codes, ['2', 'C', '3', 'Z'], "full: {full}");
        assert!(error.is_none());
        assert_eq!(client.client().prepared_statements.num_statements(), 0);

        // Released: PgDog (full) or the server (extended) reports 26000,
        // in place of the Execute result.
        let (codes, error) = postgrex_query(&mut client, "DEALLOCATE stmt", 0).await;
        assert_eq!(codes, ['2', 'E', 'Z'], "full: {full}");
        assert_eq!(error.unwrap().code, "26000");
    }
}
