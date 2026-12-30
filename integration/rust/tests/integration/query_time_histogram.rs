use std::time::Duration;

use serial_test::serial;
use tokio::time::{Instant, sleep};

use crate::setup::connections_tokio;
use crate::stats::sum_stat;

const QUERIES: u64 = 25;
// Reads may go to the primary or the replica, so sum both roles of the pool.
const POOL: &[&str] = &[r#"user="pgdog""#, r#"database="pgdog""#];

#[tokio::test]
#[serial]
async fn query_time_histogram_counts_queries() {
    let before = sum_stat("pgdog_query_time_seconds_count", POOL).await;

    let client = connections_tokio().await.swap_remove(0);
    for _ in 0..QUERIES {
        client.simple_query("SELECT 1").await.unwrap();
    }

    // Stats land in the pool on check-in, so poll briefly.
    let deadline = Instant::now() + Duration::from_secs(5);
    let after = loop {
        let count = sum_stat("pgdog_query_time_seconds_count", POOL).await;
        if count >= before + QUERIES || Instant::now() > deadline {
            break count;
        }
        sleep(Duration::from_millis(100)).await;
    };

    assert!(
        after >= before + QUERIES,
        "count went from {before} to {after}, expected +{QUERIES}"
    );

    let inf = [POOL, &[r#"le="+Inf""#]].concat();
    let inf_bucket = sum_stat("pgdog_query_time_seconds_bucket", &inf).await;
    let count = sum_stat("pgdog_query_time_seconds_count", POOL).await;
    assert_eq!(inf_bucket, count, "+Inf bucket must equal _count");
}
