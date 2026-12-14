use crate::setup::admin_sqlx;
use crate::setup::connections_sqlx;
use sqlx::{Executor, Row, postgres::PgPool};

#[tokio::test]
async fn limit_without_order_by_across_shards() -> Result<(), Box<dyn std::error::Error>> {
    let pools = connections_sqlx().await;
    let mut transaction = pools[1].begin().await?;

    transaction.execute("TRUNCATE sharded").await?;
    // Guarantee five rows on each shard so a per-shard LIMIT exceeds the global limit.
    for shard in [0, 1] {
        transaction
            .execute(unsafe_sql!(
                "/* pgdog_shard: {shard} */ INSERT INTO sharded (id) VALUES (1), (2), (3), (4), (5)"
            ))
            .await?;
    }

    for (limit, expected) in [(5_i64, 5), (0, 0), (100, 10)] {
        let rows = sqlx::raw_sql(unsafe_sql!("SELECT id FROM sharded LIMIT {limit}"))
            .fetch_all(&mut *transaction)
            .await?;
        assert_eq!(rows.len(), expected, "simple protocol LIMIT {limit}");

        let rows = sqlx::query("SELECT id FROM sharded LIMIT $1")
            .bind(limit)
            .fetch_all(&mut *transaction)
            .await?;
        assert_eq!(rows.len(), expected, "extended protocol LIMIT {limit}");
    }

    transaction.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn limit_across_shards() -> Result<(), Box<dyn std::error::Error>> {
    let sharded = connections_sqlx().await.get(1).cloned().unwrap();

    reset_table(
        &sharded,
        "limit_test",
        "(id SERIAL, value INTEGER, customer_id BIGINT)",
    )
    .await?;

    // Insert 5 rows per shard (10 total)
    seed(
        &sharded,
        0,
        "INSERT INTO limit_test(value) VALUES (1), (2), (3), (4), (5)",
    )
    .await?;
    seed(
        &sharded,
        1,
        "INSERT INTO limit_test(value) VALUES (6), (7), (8), (9), (10)",
    )
    .await?;

    // LIMIT 5
    let rows = sharded
        .fetch_all("SELECT value FROM limit_test ORDER BY value LIMIT 5")
        .await?;
    assert_eq!(rows.len(), 5);
    for (i, row) in rows.iter().enumerate() {
        let value: i32 = row.get("value");
        assert_eq!(value, (i + 1) as i32);
    }

    // LIMIT 0
    let rows = sharded
        .fetch_all("SELECT value FROM limit_test ORDER BY value LIMIT 0")
        .await?;
    assert_eq!(rows.len(), 0);

    // LIMIT larger than result set
    let rows = sharded
        .fetch_all("SELECT value FROM limit_test ORDER BY value LIMIT 100")
        .await?;
    assert_eq!(rows.len(), 10);

    cleanup(&sharded, "limit_test").await;
    Ok(())
}

#[tokio::test]
async fn limit_on_groups_of_the_sharding_key() -> Result<(), Box<dyn std::error::Error>> {
    let sharded = connections_sqlx().await.get(1).cloned().unwrap();

    // NOT NULL: every customer's group is complete on the shard it routes to,
    // so each shard pages its own groups.
    reset_table(
        &sharded,
        "limit_groups_test",
        "(customer_id BIGINT NOT NULL, value INTEGER)",
    )
    .await?;
    // Customer k has k rows. One row per INSERT: each is routed by its key.
    for customer in 1..=12_i64 {
        for _ in 0..customer {
            sqlx::query("INSERT INTO limit_groups_test (customer_id, value) VALUES ($1, 1)")
                .bind(customer)
                .execute(&sharded)
                .await?;
        }
    }

    let groups = |rows: Vec<sqlx::postgres::PgRow>| {
        rows.iter()
            .map(|row| (row.get::<i64, _>(0), row.get::<i64, _>(1)))
            .collect::<Vec<_>>()
    };

    for (sql, expected) in [
        (
            "SELECT customer_id, count(*) FROM limit_groups_test \
             GROUP BY customer_id ORDER BY count(*) DESC LIMIT 3",
            vec![(12, 12), (11, 11), (10, 10)],
        ),
        (
            "SELECT customer_id, count(*) FROM limit_groups_test \
             GROUP BY customer_id ORDER BY 2 DESC LIMIT 3 OFFSET 2",
            vec![(10, 10), (9, 9), (8, 8)],
        ),
        (
            "SELECT customer_id, count(*) FROM limit_groups_test \
             GROUP BY customer_id HAVING count(*) > 4 \
             ORDER BY customer_id LIMIT 2 OFFSET 1",
            vec![(6, 6), (7, 7)],
        ),
    ] {
        assert_eq!(groups(sharded.fetch_all(sql).await?), expected, "{sql}");
    }

    let sql = "SELECT customer_id, count(*) FROM limit_groups_test \
               GROUP BY customer_id ORDER BY count(*) DESC LIMIT $1 OFFSET $2";
    for (limit, offset, expected) in [
        (3_i64, 2_i64, vec![(10, 10), (9, 9), (8, 8)]),
        (5, 10, vec![(2, 2), (1, 1)]),
    ] {
        let rows = sqlx::query(sql)
            .bind(limit)
            .bind(offset)
            .fetch_all(&sharded)
            .await?;
        assert_eq!(groups(rows), expected, "LIMIT {limit} OFFSET {offset}");
    }

    // Without ORDER BY, any 4 complete groups.
    let rows = sharded
        .fetch_all(
            "SELECT customer_id, count(*) FROM limit_groups_test GROUP BY customer_id LIMIT 4",
        )
        .await?;
    let rows = groups(rows);
    assert_eq!(rows.len(), 4);
    assert!(
        rows.iter().all(|(customer, count)| customer == count),
        "{rows:?}"
    );

    cleanup(&sharded, "limit_groups_test").await;
    Ok(())
}

async fn reset_table(pool: &PgPool, table: &str, schema: &str) -> Result<(), sqlx::Error> {
    for shard in [0, 1] {
        pool.execute(unsafe_sql!(
            "/* pgdog_shard: {} */ DROP TABLE IF EXISTS {}",
            shard,
            table
        ))
        .await
        .ok();
    }
    for shard in [0, 1] {
        pool.execute(unsafe_sql!(
            "/* pgdog_shard: {} */ CREATE TABLE {} {}",
            shard,
            table,
            schema
        ))
        .await?;
    }
    admin_sqlx().await.execute("RELOAD").await?;
    Ok(())
}

async fn seed(pool: &PgPool, shard: usize, stmt: &str) -> Result<(), sqlx::Error> {
    pool.execute(unsafe_sql!("/* pgdog_shard: {} */ {}", shard, stmt))
        .await?;
    Ok(())
}

async fn cleanup(pool: &PgPool, table: &str) {
    for shard in [0, 1] {
        pool.execute(unsafe_sql!(
            "/* pgdog_shard: {} */ DROP TABLE {}",
            shard,
            table
        ))
        .await
        .ok();
    }
}
