//! Cluster startup and shutdown primitives.
//!
//! Launching and shutting down the connection pools, and gating
//! traffic until boot-time maintenance has completed.

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::select;
use tokio_util::sync::CancellationToken;

use crate::tasks;

use super::Cluster;

/// Cluster readiness state.
#[derive(Default, Debug)]
pub(super) struct Readiness {
    online: AtomicBool,
    launch_waiter: CancellationToken,
}

impl Readiness {
    fn set_online(&self, online: bool) {
        self.online.store(online, Ordering::Relaxed);
    }

    fn online(&self) -> bool {
        self.online.load(Ordering::Relaxed)
    }

    fn mark_ready(&self) {
        self.launch_waiter.cancel();
    }

    #[cfg(test)]
    fn ready(&self) -> bool {
        self.launch_waiter.is_cancelled()
    }

    async fn wait_ready(&self) {
        self.launch_waiter.cancelled().await;
    }
}

impl Cluster {
    /// Launch the connection pools and all associated
    /// machinery to make the cluster ready for use.
    pub(crate) fn launch(&self) {
        self.launch_pools();
        self.launch_schema_sync();
        self.launch_readiness_monitor();
    }

    pub(crate) fn launch_pools(&self) {
        for shard in self.shards() {
            shard.launch();
        }

        self.readiness.set_online(true);
    }

    /// Shutdown the connection pools.
    pub(crate) fn shutdown(&self) {
        self.readiness.set_online(false);

        for shard in self.shards() {
            shard.shutdown();
        }

        // Release readiness waiters, the cluster is going away.
        self.mark_ready();
    }

    /// Is the cluster online?
    pub(crate) fn online(&self) -> bool {
        self.readiness.online()
    }

    /// Wait until boot-time maintenance is done and the cluster can serve traffic.
    pub(crate) async fn wait_ready(&self) {
        self.readiness.wait_ready().await;
    }

    /// Boot-time maintenance is done and the cluster can serve traffic.
    #[cfg(test)]
    pub(crate) fn ready(&self) -> bool {
        self.readiness.ready()
    }

    /// Mark the cluster as ready to serve traffic.
    pub(crate) fn mark_ready(&self) {
        self.readiness.mark_ready();
    }

    /// Mark the cluster ready schema loading is done.
    fn launch_readiness_monitor(&self) {
        let cluster = self.clone();
        tasks::spawn("cluster readiness monitor", async move {
            let shutdown = tasks::shutdown_signal();
            select! {
                _ = cluster.wait_schema_loaded() => {}
                _ = shutdown.cancelled() => {}
            }
            cluster.mark_ready();
        });
    }

    /// Wait for the schema to load on all shards.
    async fn wait_schema_loaded(&self) {
        if !self.should_load_schema() {
            return;
        }

        for shard in self.shards() {
            shard.wait_schema_loaded().await;
        }
    }

    /// Load database schema in the background, retrying
    /// until success or shutdown.
    fn launch_schema_sync(&self) {
        self.schema_loader.launch_schema_sync(self)
    }
}
