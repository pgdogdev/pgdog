//! Record of transactions at a given LSN.

mod ee;
mod monitor;

use std::sync::Arc;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use pgdog_stats::Lsn;

use super::Error;

/// This is a global because it needs to survive pool reloads,
/// and needs to be the same for all connection pools.
///
/// We might need to differentiate between markers for different databases, but
/// it's not currently worth the effort imo, since that multi-tenant use case
/// isn't that popular?
pub(crate) static MARKERS: Lazy<TransactionMarkers> = Lazy::new(TransactionMarkers::new);

#[derive(Debug, Clone, Default)]
pub(crate) struct TransactionMarkers {
    transactions: Arc<DashMap<String, Lsn>>,
}

impl TransactionMarkers {
    fn new() -> Self {
        Self {
            transactions: Arc::new(DashMap::new()),
        }
    }

    pub(crate) fn lsn(&self, marker: &str) -> Option<Lsn> {
        self.transactions.get(marker).map(|lsn| *lsn)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.transactions.len()
    }

    pub(crate) async fn record_marker(&self, marker: &str, lsn: Lsn) -> Result<(), Error> {
        self.transactions.insert(marker.to_owned(), lsn);
        ee::broadcast_marker(marker, lsn).await?;
        Ok(())
    }
}
