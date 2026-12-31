use std::time::Duration;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use pgdog_stats::Lsn;
use pgdog_util::SharedStr;
use tokio::{select, time::sleep};

use super::Error;
use crate::tasks;

pub(in crate::backend) static TRANSACTION_MARKERS: Lazy<TransactionMarkers> = Lazy::new(|| {
    // Lazy is synchronized, so even if this takes a while to return (it won't),
    // maintenance won't start until Lazy is set.
    start_maintenance();

    Default::default()
});

#[derive(Debug, Clone, PartialEq, Eq, Ord, PartialOrd, Hash)]
pub(super) struct Key {
    marker: SharedStr,
    database_name: SharedStr,
    shard: usize,
}

#[derive(Default, Debug)]
pub(crate) struct TransactionMarkers {
    markers: DashMap<Key, Lsn>,
    watermarks: DashMap<(SharedStr, usize), Lsn>,
}

impl TransactionMarkers {
    /// Record transactions as having made a write to the primary database of the given database and shard.
    ///
    /// This will force any read transactions with the same markers to use a database that has this transaction.
    /// This will be the primary database for a short period of time, until the LSN is available on the cluster replicas.
    ///
    /// # Arguments
    ///
    /// - `markers`: Transaction identifiers. The iterator is cloned for the local update.
    /// - `database_name`: Database name in `pgdog.toml`
    /// - `shard`: Shard number in `pgdog.toml`
    /// - `lsn`: LSN of the committed transaction.
    ///
    pub(in crate::backend) async fn record_markers<M>(
        &self,
        markers: impl IntoIterator<Item = M, IntoIter: Clone>,
        database_name: SharedStr,
        shard: usize,
        lsn: Lsn,
    ) -> Result<(), Error>
    where
        M: Into<SharedStr>,
    {
        let markers = markers.into_iter();
        self.sync_markers(markers.clone(), &database_name, shard, lsn);

        super::ee::sync_markers(markers.map(Into::into), &database_name, lsn).await
    }

    /// Check if the transaction for given database and shard number has been marked
    /// as recently written.
    ///
    /// This method returns the latest approximate LSN of the transaction
    /// that made the write, with a possible positive offset: the LSN is guaranteed to be equal or older
    /// than the LSN of the actual transaction.
    ///
    /// # Arguments
    ///
    /// - `marker`: Transaction identifier. This can be an arbitrary string.
    /// - `name`: Database name in `pgdog.toml`
    /// - `shard`: Shard number in `pgdog.toml`
    ///
    pub(in crate::backend) fn marked(
        &self,
        marker: &SharedStr,
        name: &SharedStr,
        shard: usize,
    ) -> Option<Lsn> {
        self.markers
            .get(&Key {
                marker: marker.clone(),
                database_name: name.clone(),
                shard,
            })
            .map(|entry| *entry.value())
    }

    /// Record the lowest commonly replicated LSN across all replicas.
    ///
    /// # Arguments
    ///
    /// - `name`: Database name in `pgdog.toml`
    /// - `shard`: Shard number in `pgdog.toml`
    /// - `lsn`: The lowest LSN available on all replicas of the given database and shard.
    ///
    /// # Note
    ///
    /// LSNs are database-specific, so an LSN from different Postgres clusters (in our case, shards)
    /// has no transferrable meaning. This is why we need the shard number: we assume that all databases
    /// belong to the same PostgreSQL cluster.
    ///
    pub(in crate::backend) fn update_watermark(&self, name: &SharedStr, shard: usize, lsn: Lsn) {
        if self.markers.is_empty() {
            return;
        }

        self.watermarks.insert((name.clone(), shard), lsn);
    }

    /// Record transaction markers into the table.
    ///
    /// This doesn't sync them across all PgDog processes, so this should be used by callers that
    /// know what they are doing only.
    ///
    pub(crate) fn sync_markers<M>(
        &self,
        markers: impl IntoIterator<Item = M>,
        database_name: &SharedStr,
        shard: usize,
        lsn: Lsn,
    ) where
        M: Into<SharedStr>,
    {
        for marker in markers {
            // Don't bother recording a transaction marker if the LSN for that database
            // is higher than required. This transaction is already available on all replicas.
            if let Some(watermark) = self.watermarks.get(&(database_name.clone(), shard)) {
                if lsn < *watermark.value() {
                    continue;
                }
            }

            self.markers
                .entry(Key {
                    marker: marker.into(),
                    database_name: database_name.clone(),
                    shard,
                })
                .and_modify(|current| *current = (*current).max(lsn))
                .or_insert(lsn);
        }
    }

    /// Remove any markers that have been replicated to all databases in the same cluster.
    ///
    /// # Performance
    ///
    /// This is O(n * k) where n is the number of markers and k is the number of shards. This is pretty inefficient.
    ///
    /// It would be great if someone comes up with a better algorithm. Best suggestion we got from Astra 6.3 so far has been
    /// to create a reverse mapping from LSN to markers in a BTree (which makes it sorted), but under load, this would flatten
    /// into a single entry, making it linear.
    pub(super) fn run_maintenance(&self) {
        self.markers.retain(|key, lsn| {
            let watermark = self
                .watermarks
                .get(&(key.database_name.clone(), key.shard))
                .map(|entry| *entry.value());

            if let Some(watermark) = watermark {
                *lsn > watermark
            } else {
                true
            }
        });

        if self.markers.is_empty() {
            self.watermarks.clear();
        }
    }
}

#[allow(dead_code)]
pub(in crate::backend) fn sync_markers<M>(
    markers: impl IntoIterator<Item = M>,
    database_name: SharedStr,
    shard: usize,
    lsn: Lsn,
) -> Result<(), Error>
where
    M: AsRef<str>,
{
    for marker in markers {
        TRANSACTION_MARKERS.markers.insert(
            Key {
                marker: marker.as_ref().into(),
                database_name: database_name.clone(),
                shard,
            },
            lsn,
        );
    }
    Ok(())
}

fn start_maintenance() {
    const MAINTENANCE: Duration = Duration::from_millis(333);
    let shutdown = tasks::shutdown_signal();

    tasks::spawn("transaction markers maintenance", async move {
        loop {
            select! {
                biased;

                _ = shutdown.cancelled() => {
                    break;
                }

                _ = sleep(MAINTENANCE) => {
                    TRANSACTION_MARKERS.run_maintenance();
                }
            }
        }
    });
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TransactionMarkerStats {
    pub(crate) markers: usize,
    pub(crate) watermarks: usize,
}

pub(crate) fn stats() -> TransactionMarkerStats {
    TransactionMarkerStats {
        markers: TRANSACTION_MARKERS.markers.len(),
        watermarks: TRANSACTION_MARKERS.watermarks.len(),
    }
}
