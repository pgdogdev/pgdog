//! Record of transactions at a given LSN.

mod ee;
mod monitor;

use std::sync::Arc;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use pgdog_stats::Lsn;
use pgdog_util::SharedStr;

use super::Error;

/// This is a global because it needs to survive pool reloads,
/// and needs to be the same for all connection pools.
///
/// We might need to differentiate between markers for different databases, but
/// it's not currently worth the effort imo, since that multi-tenant use case
/// isn't that popular?
///
/// I didn't put this on Cluster because I want writes done by one user to be visible
/// to reads from another user, so this cannot be connection pool-scoped.
pub(crate) static MARKERS: Lazy<TransactionMarkers> = Lazy::new(TransactionMarkers::new);

#[derive(Debug, Clone, Default)]
pub(crate) struct TransactionMarkers {
    transactions: Arc<DashMap<SharedStr, Lsn>>,
}

impl TransactionMarkers {
    fn new() -> Self {
        Self {
            transactions: Arc::new(DashMap::new()),
        }
    }

    /// Check if the marker has a recorded write position. If not,
    /// it's probably safe to query that marker from any replica that's
    /// reasonably up-to-date.
    pub(crate) fn lsn(&self, marker: &str) -> Option<Lsn> {
        self.transactions.get(marker).map(|lsn| *lsn)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.transactions.len()
    }

    /// Record that a transaction with the marker has been written to the database at LSN position.
    pub(crate) async fn record_marker(&self, marker: &SharedStr, lsn: Lsn) -> Result<(), Error> {
        self.transactions.insert(marker.clone(), lsn);

        ee::broadcast_marker(marker, lsn).await?;
        Ok(())
    }

    /// Remove all markers that have been successfully written to the provided LSN.
    ///
    /// This is O(n) markers in the set.
    pub(crate) fn evict_markers(&self, latest_lsn: Lsn) {
        self.transactions.retain(|_, lsn| *lsn <= latest_lsn);
    }
}
