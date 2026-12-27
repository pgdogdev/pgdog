//! Shard configuration sync.

use tracing::info;

use crate::backend::Cluster;
use crate::backend::Error;
use crate::backend::Pool;
use crate::backend::Schema;
use crate::backend::pool::Request;

pub(crate) struct ShardConfig {
    shard: usize,
    shards: usize,
    pool: Pool,
}

impl ShardConfig {
    /// Sync schema and set shard config.
    pub(crate) async fn sync(&self) -> Result<(), Error> {
        let mut conn = self.pool.get(&Request::default()).await?;

        Schema::setup(&mut conn).await?;

        conn.execute_checked("BEGIN").await?;
        conn.execute_checked("DELETE FROM pgdog.config").await?;
        conn.execute_checked(format!(
            "INSERT INTO pgdog.config (shard, shards) VALUES ({}, {})",
            self.shard, self.shards
        ))
        .await?;
        conn.execute_checked("COMMIT").await?;

        Ok(())
    }

    /// Sync all shards.
    pub(crate) async fn sync_all(cluster: &Cluster) -> Result<(), Error> {
        let shards = cluster.shards().len();

        info!("setting up shard config on {} shards", shards);

        let shards: Vec<_> = cluster
            .shards()
            .iter()
            .filter(|s| s.has_primary())
            .map(|s| s.pools().first().unwrap().clone())
            .enumerate()
            .map(|(shard, pool)| ShardConfig {
                pool,
                shard,
                shards,
            })
            .collect();

        for shard in &shards {
            shard.sync().await?;
        }

        info!("shard config complete for {} shards", shards.len());

        Ok(())
    }
}
