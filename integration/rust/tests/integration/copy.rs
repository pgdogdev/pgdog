use crate::setup::{admin_sqlx, connection_sqlx_direct_db, connections_sqlx, connections_tokio};
use sqlx::Executor;

#[tokio::test]
async fn copy_from_csv() -> Result<(), Box<dyn std::error::Error>> {
    let conns = connections_tokio().await;
    let client = &conns[0];

    client
        .execute("DROP TABLE IF EXISTS copy_csv_test", &[])
        .await?;
    client
        .execute("CREATE TABLE copy_csv_test (id BIGINT, name TEXT)", &[])
        .await?;

    let pools = connections_sqlx().await;
    let pool = &pools[0];
    let mut conn = pool.acquire().await?;

    let mut copy = conn
        .copy_in_raw("COPY copy_csv_test (id, name) FROM STDIN (FORMAT CSV)")
        .await?;
    copy.send(b"1,Alice\n2,Bob\n3,Charlie\n".as_ref()).await?;
    copy.finish().await?;

    client.execute("DROP TABLE copy_csv_test", &[]).await?;

    Ok(())
}

#[tokio::test]
async fn copy_from_csv_with_chunked_buffer() -> Result<(), Box<dyn std::error::Error>> {
    let conns = connections_tokio().await;
    let client = &conns[0];

    client
        .execute("DROP TABLE IF EXISTS copy_csv_large_test", &[])
        .await?;
    client
        .execute(
            "CREATE TABLE copy_csv_large_test (id BIGINT, data JSONB)",
            &[],
        )
        .await?;

    let pools = connections_sqlx().await;
    let pool = &pools[0];
    let mut conn = pool.acquire().await?;

    // Single row with a large JSONB value sent as n 4k CopyData chunks.
    let chunk_size = 4096;
    let n_chunks = 4;
    let json = format!("{{\"value\":\"{}\"}}", "e".repeat(chunk_size * n_chunks));
    let csv = format!("1,{}\n", json);

    let mut copy = conn
        .copy_in_raw("COPY copy_csv_large_test (id, data) FROM STDIN (FORMAT CSV)")
        .await?;
    for chunk in csv.as_bytes().chunks(chunk_size) {
        copy.send(chunk).await?;
    }
    let rows_inserted = copy.finish().await?;
    assert_eq!(rows_inserted, 1);

    client
        .execute("DROP TABLE copy_csv_large_test", &[])
        .await?;

    Ok(())
}

/// Without a column list, Postgres reads every column but the generated ones,
/// in table order. PgDog must route each row by that order, not copy it to
/// every shard.
#[tokio::test]
async fn copy_without_column_list_routes_by_schema() -> Result<(), Box<dyn std::error::Error>> {
    let pools = connections_sqlx().await;
    let sharded = &pools[1];

    sharded
        .execute("DROP TABLE IF EXISTS copy_no_columns_test")
        .await?;
    // The sharding key comes after a generated column, which COPY skips.
    sharded
        .execute(
            "CREATE TABLE copy_no_columns_test (
                note TEXT,
                doubled BIGINT GENERATED ALWAYS AS (customer_id * 2) STORED,
                customer_id BIGINT
            )",
        )
        .await?;
    admin_sqlx().await.execute("RELOAD").await?;

    let mut conn = sharded.acquire().await?;
    let mut copy = conn
        .copy_in_raw("COPY copy_no_columns_test FROM STDIN (FORMAT CSV)")
        .await?;
    let csv: String = (1..=8).map(|id| format!("row {id},{id}\n")).collect();
    copy.send(csv.as_bytes()).await?;
    assert_eq!(copy.finish().await?, 8);
    drop(conn);

    // Each row is stored once, on the shard its key routes to.
    let mut stored = Vec::new();
    for database in ["shard_0", "shard_1"] {
        let backend = connection_sqlx_direct_db(database).await;
        let ids: Vec<i64> = sqlx::query_scalar("SELECT customer_id FROM copy_no_columns_test")
            .fetch_all(&backend)
            .await?;
        assert!(!ids.is_empty(), "{database} got no rows");
        stored.extend(ids);
        backend.close().await;
    }
    stored.sort_unstable();
    assert_eq!(stored, (1..=8).collect::<Vec<i64>>());

    for id in 1..=8_i64 {
        let found: i64 =
            sqlx::query_scalar("SELECT count(*) FROM copy_no_columns_test WHERE customer_id = $1")
                .bind(id)
                .fetch_one(sharded)
                .await?;
        assert_eq!(found, 1, "customer_id {id} isn't on its shard");
    }

    sharded.execute("DROP TABLE copy_no_columns_test").await?;

    Ok(())
}
