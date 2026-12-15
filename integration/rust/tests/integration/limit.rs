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
async fn null_and_negative_bound_limit_across_shards() -> Result<(), Box<dyn std::error::Error>> {
    let sharded = connections_sqlx().await.get(1).cloned().unwrap();
    reset_table(
        &sharded,
        "limit_null_test",
        "(value INTEGER, customer_id BIGINT)",
    )
    .await?;
    seed(
        &sharded,
        0,
        "INSERT INTO limit_null_test(value) VALUES (1), (2), (3), (4), (5)",
    )
    .await?;
    seed(
        &sharded,
        1,
        "INSERT INTO limit_null_test(value) VALUES (6), (7), (8), (9), (10)",
    )
    .await?;

    // One connection: an error must not close it.
    let mut conn = sharded.acquire().await?;
    let sql = "SELECT value FROM limit_null_test ORDER BY value LIMIT $1 OFFSET $2";

    // NULL is no limit and no offset, as in Postgres.
    for (limit, offset, expected) in [
        (None, Some(7_i64), vec![8, 9, 10]),
        (Some(3_i64), None, vec![1, 2, 3]),
        (None, None, (1..=10).collect()),
    ] {
        let values: Vec<i32> = sqlx::query_scalar(sql)
            .bind(limit)
            .bind(offset)
            .fetch_all(&mut *conn)
            .await?;
        assert_eq!(values, expected, "LIMIT {limit:?} OFFSET {offset:?}");
    }

    // Postgres rejects a negative LIMIT on every shard.
    let err = sqlx::query(sql)
        .bind(-1_i64)
        .bind(0_i64)
        .fetch_all(&mut *conn)
        .await
        .expect_err("negative LIMIT");
    assert!(
        err.to_string().contains("LIMIT must not be negative"),
        "{err}"
    );
    // The other shard's response to the failed query can reach the next
    // query on this connection, so it isn't reused.
    conn.close().await?;

    cleanup(&sharded, "limit_null_test").await;
    Ok(())
}

#[tokio::test]
async fn bound_limit_on_groups_of_the_sharding_key() -> Result<(), Box<dyn std::error::Error>> {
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

    // Plain LIMIT and OFFSET are covered by the SQL regression suite, which
    // can't bind parameters or accept any of several valid results.
    let groups = |rows: Vec<sqlx::postgres::PgRow>| {
        rows.iter()
            .map(|row| (row.get::<i64, _>(0), row.get::<i64, _>(1)))
            .collect::<Vec<_>>()
    };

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

#[tokio::test]
async fn limit_on_merged_groups() -> Result<(), Box<dyn std::error::Error>> {
    let sharded = connections_sqlx().await.get(1).cloned().unwrap();
    reset_table(
        &sharded,
        "limit_merge_test",
        "(customer_id BIGINT, category TEXT)",
    )
    .await?;
    // Each row has its own customer, so every category's rows are on both
    // shards and PgDog merges the groups.
    let categories = [("a", 5), ("b", 4), ("c", 4), ("d", 3), ("e", 3), ("f", 1)];
    let mut customer = 0_i64;
    for (category, rows) in categories {
        for _ in 0..rows {
            customer += 1;
            sqlx::query("INSERT INTO limit_merge_test (customer_id, category) VALUES ($1, $2)")
                .bind(customer)
                .bind(category)
                .execute(&sharded)
                .await?;
        }
    }

    let groups = |rows: Vec<sqlx::postgres::PgRow>| {
        rows.iter()
            .map(|row| (row.get::<String, _>(0), row.get::<i64, _>(1)))
            .collect::<Vec<_>>()
    };
    let expected = |groups: &[(&str, i64)]| {
        groups
            .iter()
            .map(|(category, count)| (category.to_string(), *count))
            .collect::<Vec<_>>()
    };

    for (sql, first) in [
        (
            "SELECT category, count(*) FROM limit_merge_test \
             GROUP BY category ORDER BY count(*) DESC, category LIMIT 3",
            &[("a", 5), ("b", 4), ("c", 4)][..],
        ),
        (
            "SELECT category, count(*) FROM limit_merge_test \
             GROUP BY category ORDER BY 2 DESC, 1 LIMIT 2 OFFSET 2",
            &[("c", 4), ("d", 3)],
        ),
        (
            "SELECT category, count(*) FROM limit_merge_test \
             GROUP BY category ORDER BY 2 DESC, 1 LIMIT 0",
            &[],
        ),
        // HAVING removes groups after they're sorted: "a" isn't one of the first two.
        (
            "SELECT category, count(*) FROM limit_merge_test GROUP BY category \
             HAVING count(*) < 5 ORDER BY 2 DESC, 1 LIMIT 2",
            &[("b", 4), ("c", 4)],
        ),
    ] {
        assert_eq!(
            groups(sharded.fetch_all(sql).await?),
            expected(first),
            "{sql}"
        );
    }

    let rows = sqlx::query(
        "SELECT category, count(*) FROM limit_merge_test \
         GROUP BY category ORDER BY 2 DESC, 1 LIMIT $1 OFFSET $2",
    )
    .bind(3_i64)
    .bind(1_i64)
    .fetch_all(&sharded)
    .await?;
    assert_eq!(groups(rows), expected(&[("b", 4), ("c", 4), ("d", 3)]));

    // DISTINCT removes rows after they're sorted: the first three counts are 5, 4 and 3.
    let counts: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT count(*) FROM limit_merge_test GROUP BY category ORDER BY 1 DESC LIMIT 3",
    )
    .fetch_all(&sharded)
    .await?;
    assert_eq!(counts, [5, 4, 3]);

    cleanup(&sharded, "limit_merge_test").await;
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
