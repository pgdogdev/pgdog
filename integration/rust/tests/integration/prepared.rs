use std::time::Duration;

use crate::setup::*;
use sqlx::{Executor, Row, postgres::PgPoolOptions, types::BigDecimal};
use tokio::{spawn, time::sleep};

#[tokio::test]
async fn test_prepared_cache() {
    let mut conns = vec![];
    for _ in 0..5 {
        conns.push(connections_sqlx().await);
    }

    for conns in &conns {
        for conn in conns.iter() {
            sqlx::query("/* test_prepared_cache_rust */ SELECT $1")
                .bind(5)
                .fetch_one(conn)
                .await
                .unwrap();

            let err = sqlx::query("/* test_prepared_cache_rust_error */ SELECT sfsdfsdf")
                .fetch_one(conn)
                .await;

            assert!(err.is_err());
        }
    }

    let admin = admin_sqlx().await;
    let prepared = admin
        .fetch_all("SHOW PREPARED")
        .await
        .unwrap()
        .into_iter()
        .find(|row| {
            row.get::<String, &str>("statement")
                .contains("/* test_prepared_cache_rust */")
        })
        .unwrap();

    let clients = conns
        .iter()
        .map(|conns| conns.iter().map(|p| p.size()).sum::<u32>() as usize)
        .sum::<usize>();

    assert_eq!(
        prepared
            .get::<BigDecimal, &str>("used_by")
            .to_plain_string()
            .parse::<i64>()
            .unwrap(),
        clients as i64
    );

    for pools in &conns {
        for conn in pools {
            conn.close().await;
        }
    }

    let prepared = admin
        .fetch_all("SHOW PREPARED")
        .await
        .unwrap()
        .into_iter()
        .filter(|row| {
            row.get::<String, &str>("statement")
                .contains("/* test_prepared_cache_rust")
        })
        .collect::<Vec<_>>();

    assert_eq!(prepared.len(), 2);

    prepared.iter().for_each(|row| {
        assert_eq!(
            row.get::<BigDecimal, &str>("used_by").to_plain_string(),
            "0",
        )
    });
}

#[tokio::test]
async fn test_prepared_cache_respects_limit() {
    let admin = admin_sqlx().await;

    // Start from a clean state so results aren't influenced by previous tests.
    admin.execute("RECONNECT").await.unwrap();
    admin
        .execute("SET prepared_statements_limit TO 100")
        .await
        .unwrap();

    // Run the average helper query a few times to populate the cache.
    let mut databases = 0;
    for _ in 0..3 {
        let pools = connections_sqlx().await;
        databases = pools.len();
        for pool in &pools {
            sqlx::query("/* test_prepared_cache_limit_rust */ SELECT $1")
                .bind(5)
                .fetch_one(pool)
                .await
                .unwrap();
            sqlx::query("/* test_prepared_cache_limit_rust */ SELECT $1, 1")
                .bind(5)
                .fetch_one(pool)
                .await
                .unwrap();
        }

        for pool in pools {
            pool.close().await;
        }
    }

    let mut prepared = admin.fetch_all("SHOW PREPARED").await.unwrap();
    prepared.retain(|row| {
        row.get::<String, &str>("statement")
            .contains("/* test_prepared_cache_limit_rust")
    });
    // Each database prepares its own statements.
    assert_eq!(
        prepared.len(),
        2 * databases,
        "expected the original statement plus its helper, per database"
    );

    // Tighten the cache limit and ensure unused statements are evicted.
    admin
        .execute("SET prepared_statements_limit TO 1")
        .await
        .unwrap();

    let mut prepared = admin.fetch_all("SHOW PREPARED").await.unwrap();
    prepared.retain(|row| {
        row.get::<String, &str>("statement")
            .contains("/* test_prepared_cache_limit_rust")
    });
    assert!(
        prepared.len() <= 1,
        "expected helper statements to be evicted when limit drops"
    );

    admin.execute("RELOAD").await.unwrap();
}

#[tokio::test]
async fn test_prepared_cache_helper_not_evicted_on_close() {
    let admin = admin_sqlx().await;
    admin.execute("RECONNECT").await.unwrap();
    admin
        .execute("SET prepared_statements_limit TO 100")
        .await
        .unwrap();

    let mut pools = connections_sqlx().await;
    let sharded = pools.remove(1);
    let primary = pools.remove(0);

    // Build a deterministic dataset per shard to trigger AVG rewrite.
    for shard in [0, 1] {
        let drop = unsafe_sql!(
            "/* pgdog_shard: {} */ DROP TABLE IF EXISTS avg_helper_cleanup",
            shard
        );
        sharded.execute(drop).await.ok();

        let create = unsafe_sql!(
            "/* pgdog_shard: {} */ CREATE TABLE avg_helper_cleanup(price DOUBLE PRECISION)",
            shard
        );
        sharded.execute(create).await.unwrap();
    }

    sharded
        .execute("/* pgdog_shard: 0 */ INSERT INTO avg_helper_cleanup(price) VALUES (10.0), (14.0)")
        .await
        .unwrap();
    sharded
        .execute("/* pgdog_shard: 1 */ INSERT INTO avg_helper_cleanup(price) VALUES (18.0), (22.0)")
        .await
        .unwrap();

    sqlx::query("/* test_avg_helper_cleanup */ SELECT AVG(price) FROM avg_helper_cleanup")
        .fetch_one(&sharded)
        .await
        .unwrap();

    // Clean up tables so subsequent tests start fresh.
    for shard in [0, 1] {
        let drop = unsafe_sql!(
            "/* pgdog_shard: {} */ DROP TABLE IF EXISTS avg_helper_cleanup",
            shard
        );
        sharded.execute(drop).await.ok();
    }

    sharded.close().await;
    primary.close().await;

    let prepared = admin
        .fetch_all("SHOW PREPARED")
        .await
        .unwrap()
        .into_iter()
        .filter(|row| {
            row.get::<String, &str>("statement")
                .contains("test_avg_helper_cleanup")
        })
        .collect::<Vec<_>>();

    assert!(
        !prepared.is_empty(),
        "helper rewrite statements should be not evicted once the connection closes"
    );

    admin.execute("RELOAD").await.unwrap();
}

#[tokio::test]
async fn test_prepard_cache_eviction() {
    let admin = admin_sqlx().await;
    let conns = connections_sqlx().await;
    // Clear all server stats.
    admin.execute("RECONNECT").await.unwrap();

    // Remove all prepared statements.
    admin
        .execute("SET prepared_statements_limit TO 0")
        .await
        .unwrap();

    admin
        .execute("SET prepared_statements_limit TO 2")
        .await
        .unwrap();

    for _ in 0..10 {
        for id in 0..50 {
            let query = unsafe_sql!(
                "/* test_prepard_cache_eviction: {} */ SELECT $1::bigint",
                id
            );
            for conn in &conns {
                let row = sqlx::query(query.clone())
                    .bind(id)
                    .fetch_one(conn)
                    .await
                    .unwrap();
                assert_eq!(row.get::<i64, usize>(0), id);
            }
        }
    }

    // Each database prepares its own statements.
    let prepared = admin.fetch_all("SHOW PREPARED").await.unwrap();
    assert_eq!(prepared.len(), 50 * conns.len());

    for conn in conns {
        conn.close().await;
    }

    // Let maintenance clean up.
    sleep(Duration::from_secs(2)).await;

    // Evicted only when clients disconnect or manually close the statement.
    let prepared = admin.fetch_all("SHOW PREPARED").await.unwrap();
    assert_eq!(prepared.len(), 2);

    let servers = admin.fetch_all("SHOW SERVERS").await.unwrap();

    for server in servers {
        let stmts = server.get::<BigDecimal, &str>("prepared_statements");
        let val: i64 = stmts.to_plain_string().parse().unwrap(); // that's fine.
        assert!(val <= 2);
    }

    // Reset config
    admin.execute("RELOAD").await.unwrap();
}

#[tokio::test]
async fn test_memory_realloc() {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect("postgres://pgdog:pgdog@127.0.0.1:6432/pgdog?application_name=test_memory_alloc&statement_cache_capacity=500")
        .await
        .unwrap();

    let admin = admin_sqlx().await;
    // Clear all server stats.
    admin.execute("RECONNECT").await.unwrap();

    // Remove all prepared statements.
    admin
        .execute("SET prepared_statements_limit TO 0")
        .await
        .unwrap();

    admin
        .execute("SET prepared_statements_limit TO 50")
        .await
        .unwrap();

    let mut tasks = vec![];

    for _ in 0..25 {
        let pool = pool.clone();
        tasks.push(spawn(async move {
                for i in 0..1000 {
                    let query = unsafe_sql!("SELECT $1::bigint, $2::integer, $3::text, 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', 'Splits the bytes into two at the given index.Afterwards self contains elements [at, len), and the returned Bytes contains elements [0, at).This is an O(1) operation that just increases the reference count and sets a few indices.', '{}'", i);
                    let _result = sqlx::query(query).bind(i as i64).bind(i).bind("test").execute(&pool).await.unwrap();
                }
            }));
    }

    for task in tasks {
        task.await.unwrap();
    }
}
