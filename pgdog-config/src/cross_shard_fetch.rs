use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Limits for the rows/data that PgDog fetches from the shards for cross-shard subqueries, CTEs and JOINs.
///
/// **Note:** we keep these rows in memory until sending the rows to the shards as parameters within unnest funcs in the outer statement.
#[derive(JsonSchema, Serialize, Deserialize, Debug, Clone, PartialEq)]
#[schemars(deny_unknown_fields)]
pub struct CrossShardFetch {
    /// Maximum size in bytes of the rows that PgDog fetches for a singular cross-shard subquery, CTE or JOIN.
    /// If the rows are larger, PgDog cancels the query on the shards and returns an error to the client.
    ///
    /// **Note:** Statements with fetched rows close to 1 GB will fail even with a limit that's higher.
    ///           This is because PgDog sends the fetched rows to the shards in one Bind message, and Postgres rejects Bind messages over 1 GB.
    ///
    /// _Default:_ `104857600` (100 MB)
    #[serde(default = "CrossShardFetch::default_size_limit")]
    pub size_limit: usize,

    /// Maximum time in milliseconds that PgDog waits for the shards to return all rows for a singular cross-shard subquery, CTE or JOIN.
    /// If the shards take longer, PgDog cancels the query on the shards and returns an error to the client.
    ///
    /// **Note:** `query_timeout` in `[general]` also applies to the whole statement; the shorter of the two timeouts will be in effect.
    ///
    /// _Default:_ `30000`
    #[serde(default = "CrossShardFetch::default_timeout")]
    pub timeout: u64,
}

impl CrossShardFetch {
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout)
    }

    fn default_size_limit() -> usize {
        100 * 1024 * 1024
    }

    fn default_timeout() -> u64 {
        Duration::from_secs(30).as_millis() as u64
    }
}

impl Default for CrossShardFetch {
    fn default() -> Self {
        Self {
            size_limit: Self::default_size_limit(),
            timeout: Self::default_timeout(),
        }
    }
}
