//! Record of transactions at a given LSN.

use std::sync::Arc;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use pgdog_stats::Lsn;

pub(super) static MARKERS: Lazy<TransactionMarkers> = Lazy::new(TransactionMarkers::new);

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

    pub(in crate::backend) fn is_hot(&self, marker: &str) -> bool {
        self.transactions.contains_key(marker)
    }
}
