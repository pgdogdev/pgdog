use std::{
    sync::{Arc, Once},
    time::Duration,
};

use dashmap::DashMap;
use once_cell::sync::Lazy;
use pgdog_stats::Lsn;
use pgdog_util::SharedStr;
use tokio::{select, time::sleep};

use super::Error;
use crate::{frontend::router::parser::TransactionMarker, tasks};

pub(in crate::backend) static TRANSACTION_MARKERS: Lazy<TransactionMarkers> =
    Lazy::new(Default::default);

#[derive(Debug, Clone, PartialEq, Eq, Ord, PartialOrd, Hash)]
struct Key {
    marker: TransactionMarker,
    database_name: SharedStr,
    shard: usize,
}

#[derive(Default, Debug)]
pub(crate) struct TransactionMarkers {
    markers: DashMap<Key, Lsn>,
    watermarks: DashMap<(SharedStr, usize), Lsn>,
}

impl TransactionMarkers {
    /// Record a transaction marker with given LSN on the database.
    ///
    /// database_number is a unique number identifying a [[databases]] entry
    /// in the config, which corresponds to the LSN retrieved from a connection
    /// from that database.
    pub(in crate::backend) async fn record_marker(
        &self,
        marker: TransactionMarker,
        database_name: SharedStr,
        shard: usize,
        lsn: Lsn,
    ) -> Result<(), Error> {
        self.markers.insert(
            Key {
                marker,
                database_name,
                shard,
            },
            lsn,
        );

        Ok(())
    }

    pub(in crate::backend) fn marked(
        &self,
        marker: &TransactionMarker,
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

    /// Remove any entries that have been replicated to all replicas.
    pub(in crate::backend) fn update_watermark(&self, name: &SharedStr, shard: usize, lsn: Lsn) {
        if self.markers.is_empty() {
            return;
        }

        self.watermarks.insert((name.clone(), shard), lsn);
    }

    fn run_maintenance(&self) {
        self.markers.retain(|key, lsn| {
            let watermark = self
                .watermarks
                .get(&(key.database_name.clone(), key.shard))
                .map(|entry| *entry.value());

            if let Some(watermark) = watermark {
                *lsn < watermark
            } else {
                true
            }
        });

        if self.markers.is_empty() {
            self.watermarks.clear();
        }
    }
}

pub(crate) fn start_maintenance() {
    static ONCE: Once = Once::new();
    const MAINTENANCE: Duration = Duration::from_millis(333);

    ONCE.call_once(|| {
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
    });
}
