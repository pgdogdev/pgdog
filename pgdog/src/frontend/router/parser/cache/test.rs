#![allow(clippy::print_stdout)]

use pg_raw_parse::parse;
use tokio::spawn;

use crate::{
    config::Role,
    frontend::router::parser::Shard,
    frontend::{BufferedQuery, PreparedStatements},
    net::{Parse, Query},
};

use super::*;
use crate::backend::{Generation, Schema, ShardingSchema};
use crate::frontend::router::parser::rewrite::statement::auto_id::tests::make_schema_with_bigint_pk;
use crate::frontend::router::sharding::ShardOrLookup;
use pgdog_config::{Rewrite, RewriteMode};
use std::time::{Duration, Instant};

fn test_context() -> AstContext<'static> {
    Default::default()
}

fn ast_query(query: &BufferedQuery) -> AstQuery<'_> {
    AstQuery {
        query_without_comment: query.query(),
        original_query: query,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bench_ast_cache() {
    let query = "SELECT
        u.username,
        p.product_name,
        SUM(oi.quantity * oi.price) AS total_revenue,
        AVG(r.rating) AS average_rating,
        COUNT(DISTINCT c.country) AS countries_purchased_from
    FROM users u
    INNER JOIN orders o ON u.user_id = o.user_id
    INNER JOIN order_items oi ON o.order_id = oi.order_id
    INNER JOIN products p ON oi.product_id = p.product_id
    LEFT JOIN reviews r ON o.order_id = r.order_id
    LEFT JOIN customer_addresses c ON o.shipping_address_id = c.address_id
    WHERE
        o.order_date BETWEEN '2023-01-01' AND '2023-12-31'
        AND p.category IN ('Electronics', 'Clothing')
        AND (r.rating > 4 OR r.rating IS NULL)
    GROUP BY u.username, p.product_name
    HAVING COUNT(DISTINCT c.country) > 2
    ORDER BY total_revenue DESC;
";

    let times = 10_000;
    let threads = 5;

    let mut tasks = vec![];
    for _ in 0..threads {
        let handle = spawn(async move {
            let mut parse_time = Duration::ZERO;
            for _ in 0..(times / threads) {
                let start = Instant::now();
                parse(query).unwrap();
                parse_time += start.elapsed();
            }

            parse_time
        });
        tasks.push(handle);
    }

    let mut parse_time = Duration::ZERO;
    for task in tasks {
        parse_time += task.await.unwrap();
    }

    println!("[bench_ast_cache]: parse time: {:?}", parse_time);

    // Simulate lock contention.
    let mut tasks = vec![];

    for _ in 0..threads {
        let handle = spawn(async move {
            let mut cached_time = Duration::ZERO;
            let mut prepared_statements = PreparedStatements::default();
            let ctx = test_context();
            for _ in 0..(times / threads) {
                let start = Instant::now();
                Cache::get()
                    .query(
                        &BufferedQuery::Prepared(Parse::new_anonymous(query)),
                        &ctx,
                        &mut prepared_statements,
                    )
                    .unwrap();
                cached_time += start.elapsed();
            }

            cached_time
        });
        tasks.push(handle);
    }

    let mut cached_time = Duration::ZERO;
    for task in tasks {
        cached_time += task.await.unwrap();
    }

    println!("[bench_ast_cache]: cached time: {:?}", cached_time);

    let faster = parse_time.as_micros() as f64 / cached_time.as_micros() as f64;
    println!(
        "[bench_ast_cache]: cached is {:.4} times faster than parsed",
        faster
    ); // 32x on my M1
}

// Serialize tests that read or write the global Cache stats. These tests
// reset the cache and assert on `hits`/`misses` counters, so they cannot run
// concurrently without clobbering each other.
static CACHE_STATS_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

fn run_prepared(query: &str) -> ClientQuery {
    let ctx = test_context();
    let mut prepared_statements = PreparedStatements::default();
    Cache::get()
        .query(
            &BufferedQuery::Prepared(Parse::new_anonymous(query)),
            &ctx,
            &mut prepared_statements,
        )
        .unwrap()
}

#[test]
fn test_cache_hit_same_query_no_comment() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Sanity baseline: repeating an identical query with no comment should
    // produce exactly one miss and one hit.
    let q = "SELECT 1 FROM cache_comment_sanity";
    run_prepared(q);
    run_prepared(q);

    let (stats, _) = Cache::stats();
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.hits, 1);
}

#[test]
fn test_cache_hit_different_leading_comments() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Two queries with the same body but different leading comments should
    // share a cache entry because comment stripping normalizes the key.
    run_prepared("/* client=foo */ SELECT 1 FROM cache_comment_leading");
    run_prepared("/* client=bar */ SELECT 1 FROM cache_comment_leading");

    let (stats, _) = Cache::stats();
    assert_eq!(
        stats.misses, 1,
        "second query should hit the cache — comments should be stripped"
    );
    assert_eq!(stats.hits, 1);
}

#[test]
fn test_cache_hit_different_trailing_comments() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    run_prepared("SELECT 1 FROM cache_comment_trailing /* client=foo */");
    run_prepared("SELECT 1 FROM cache_comment_trailing /* client=bar */");

    let (stats, _) = Cache::stats();
    assert_eq!(
        stats.misses, 1,
        "second query should hit the cache — trailing comments should be stripped"
    );
    assert_eq!(stats.hits, 1);
}

#[test]
fn test_cache_hit_commented_after_uncommented() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Seed with no comment, then query the same body with a comment. The
    // second lookup strips the comment and should hit the uncommented entry.
    run_prepared("SELECT 1 FROM cache_comment_mixed");
    run_prepared("/* traced */ SELECT 1 FROM cache_comment_mixed");

    let (stats, _) = Cache::stats();
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.hits, 1);
}

#[test]
fn test_cache_hit_overrides_role_hint() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Seed with a primary role hint; cache stores an entry keyed by the
    // stripped body.
    let first = run_prepared("/* pgdog_role: primary */ SELECT 1 FROM cache_role_override");
    assert_eq!(first.comment.role, Some(Role::Primary));

    // Second query, same body, replica hint. Must hit cache AND return
    // an Ast whose role reflects the new hint, not the cached one.
    let second = run_prepared("/* pgdog_role: replica */ SELECT 1 FROM cache_role_override");
    let (stats, _) = Cache::stats();
    assert_eq!(stats.hits, 1, "second query should hit cache");
    assert_eq!(
        second.comment.role,
        Some(Role::Replica),
        "cached Ast must be overridden with the incoming role hint"
    );
}

#[test]
fn test_cache_hit_clears_role_hint_when_absent() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Seed with a primary hint.
    let _ = run_prepared("/* pgdog_role: primary */ SELECT 1 FROM cache_role_clear");

    // Re-run same body without any comment. Must hit cache and the role
    // must be cleared (None), not inherit the cached primary.
    let second = run_prepared("SELECT 1 FROM cache_role_clear");
    let (stats, _) = Cache::stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(
        second.comment.role, None,
        "incoming query has no role hint — cached role must be cleared"
    );
}

#[test]
fn test_cache_hit_overrides_shard_hint() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    let first = run_prepared("/* pgdog_shard: 0 */ SELECT 1 FROM cache_shard_override");
    assert_eq!(
        first.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(0)))
    );

    let second = run_prepared("/* pgdog_shard: 1 */ SELECT 1 FROM cache_shard_override");
    let (stats, _) = Cache::stats();
    assert_eq!(stats.hits, 1, "second query should hit cache");
    assert_eq!(
        second.comment.shard,
        Some(ShardOrLookup::Shard(Shard::Direct(1))),
        "cached Ast must be overridden with the incoming shard hint"
    );
}

#[test]
fn test_cache_miss_different_bodies() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    // Sanity: different statement bodies must not collide regardless of
    // comment stripping.
    run_prepared("/* x */ SELECT 1 FROM cache_comment_distinct_a");
    run_prepared("/* x */ SELECT 2 FROM cache_comment_distinct_b");

    let (stats, _) = Cache::stats();
    assert_eq!(stats.misses, 2);
    assert_eq!(stats.hits, 0);
}

#[test]
fn test_cache_key_strips_leading_comment() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    let ast = run_prepared("/* trace_id=abc */ SELECT 1 FROM cache_key_leading");
    assert_eq!(
        &*ast.ast.query_without_comment, "SELECT 1 FROM cache_key_leading",
        "cache key must be the query without the leading comment"
    );

    // The LRU map key must also be the stripped query.
    let queries = Cache::queries();
    assert!(
        queries
            .iter()
            .any(|(query, _)| &**query == "SELECT 1 FROM cache_key_leading"),
        "cache map key must be the comment-stripped query"
    );
}

#[test]
fn test_cache_key_strips_trailing_comment() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    let ast = run_prepared("SELECT 1 FROM cache_key_trailing /* trace_id=xyz */");
    assert_eq!(
        &*ast.ast.query_without_comment, "SELECT 1 FROM cache_key_trailing",
        "cache key must be the query without the trailing comment"
    );
}

#[test]
fn test_cache_key_no_comment_unchanged() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    let q = "SELECT 1 FROM cache_key_plain";
    let ast = run_prepared(q);
    assert_eq!(
        &*ast.ast.query_without_comment, q,
        "cache key must equal the original query when there is no comment"
    );
}

#[test]
fn test_cache_key_shared_across_different_comments() {
    let _guard = CACHE_STATS_LOCK.lock();
    Cache::reset();

    run_prepared("/* a */ SELECT 1 FROM cache_key_shared");
    run_prepared("/* b */ SELECT 1 FROM cache_key_shared");
    run_prepared("SELECT 1 FROM cache_key_shared /* c */");

    let queries = Cache::queries();
    let matching: Vec<_> = queries
        .iter()
        .filter(|(query, _)| query.contains("cache_key_shared"))
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "all three queries must share a single cache entry"
    );
    assert_eq!(&*matching[0].0, "SELECT 1 FROM cache_key_shared");
}

#[test]
fn test_truncated_query_shorter_than_limit() {
    let buffered = BufferedQuery::Query(Query::new("SELECT 1"));
    let ast_query = ast_query(&buffered);
    assert_eq!(ast_query.truncated_query(100), "SELECT 1");
}

#[test]
fn test_truncated_query_longer_than_limit() {
    let buffered = BufferedQuery::Query(Query::new("SELECT * FROM users WHERE id = 1"));
    let ast_query = ast_query(&buffered);
    assert_eq!(ast_query.truncated_query(6), "SELECT");
}

#[test]
fn test_truncated_query_includes_leading_comment() {
    let buffered = BufferedQuery::Query(Query::new("/* shard=0 */ SELECT 1"));
    let ast_query = ast_query(&buffered);
    assert!(ast_query.truncated_query(100).starts_with("/* shard=0 */"));
}

#[test]
fn test_truncated_query_non_ascii_char_boundary() {
    // '€' is 3 bytes in UTF-8 — truncating at a byte boundary mid-character
    // must not panic and must return whole characters only
    let buffered = BufferedQuery::Query(Query::new("SELECT '€'"));
    let ast_query = ast_query(&buffered);
    assert_eq!(ast_query.truncated_query(9), "SELECT '€");
}

/// Sharding config with primary key rewrites on, as its own cluster.
fn sharding_schema(shards: usize) -> ShardingSchema {
    ShardingSchema {
        generation: Generation::next(),
        shards,
        rewrite: Rewrite {
            primary_key: RewriteMode::Rewrite,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Parse and rewrite an extended protocol query with the given context.
fn run_prepared_with(
    query: &str,
    sharding_schema: &ShardingSchema,
    db_schema: &Schema,
) -> ClientQuery {
    let ctx = AstContext {
        sharding_schema,
        db_schema,
        ..Default::default()
    };
    Cache::get()
        .query(
            &BufferedQuery::Prepared(Parse::new_anonymous(query)),
            &ctx,
            &mut PreparedStatements::default(),
        )
        .unwrap()
}

#[test]
fn test_cache_not_shared_between_clusters() {
    let query = "INSERT INTO users (name) VALUES ($1)";
    let db_schema = make_schema_with_bigint_pk();
    let unsharded = sharding_schema(1);
    let sharded = sharding_schema(2);

    // Unsharded first: nothing to rewrite.
    let ast = run_prepared_with(query, &unsharded, &db_schema).ast;
    assert!(ast.rewrite_plan.stmt.is_none());

    // Sharded must not reuse the unsharded entry: it needs the primary key.
    let ast = run_prepared_with(query, &sharded, &db_schema).ast;
    let stmt = ast
        .rewrite_plan
        .stmt
        .as_deref()
        .expect("sharded query is rewritten");
    assert!(stmt.contains("id"), "{stmt}");

    // And the unsharded cluster still gets its own entry back.
    let ast = run_prepared_with(query, &unsharded, &db_schema).ast;
    assert!(ast.rewrite_plan.stmt.is_none());
}

#[test]
fn test_cache_not_shared_before_schema_load() {
    let query = "INSERT INTO users (name) VALUES ($1)";
    let sharded = sharding_schema(2);

    // Schema not loaded yet: the table is unknown, nothing to rewrite.
    let ast = run_prepared_with(query, &sharded, &Schema::default()).ast;
    assert!(ast.rewrite_plan.stmt.is_none());

    // Schema loaded: the same cluster now rewrites the query.
    let ast = run_prepared_with(query, &sharded, &make_schema_with_bigint_pk()).ast;
    assert!(ast.rewrite_plan.stmt.is_some());
}

#[test]
fn test_record_does_not_return_rewritten_entry() {
    let query = "INSERT INTO users (name) VALUES ($1) RETURNING name";
    let db_schema = make_schema_with_bigint_pk();
    let sharded = sharding_schema(2);

    let ast = run_prepared_with(query, &sharded, &db_schema).ast;
    assert!(ast.rewrite_plan.stmt.is_some());

    // `record` only parses, so it must not get the rewritten entry.
    let ast = Cache::get().record(query).unwrap().ast;
    assert!(ast.rewrite_plan.stmt.is_none());
}
