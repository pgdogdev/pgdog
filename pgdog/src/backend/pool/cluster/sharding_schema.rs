use super::*;

/// Sharding configuration from the cluster.
#[derive(Debug, Clone, Default)]
pub(crate) struct ShardingSchema {
    /// Number of shards.
    pub(crate) shards: usize,
    /// Sharded tables.
    pub(crate) tables: ShardedTables,
    /// Schemas.
    pub(crate) schemas: ShardedSchemas,
    /// Rewrite config.
    pub(crate) rewrite: Rewrite,
    pub(crate) log_min_duration_parse: Option<Duration>,
    pub(crate) log_query_sample_length: usize,
}

impl ShardingSchema {
    pub(crate) fn tables(&self) -> &ShardedTables {
        &self.tables
    }
}
