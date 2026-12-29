use parking_lot::Mutex;
use pgdog_stats::Databases;
use std::sync::Arc;

use super::run::{ConfigSnapshot, RecordCluster, ReshardingKey, RunMode};
use super::{Error, databases};
use crate::backend::Cluster;
use crate::config::config;

/// The two clusters a resharding moves data between.
#[derive(Debug)]
pub(crate) struct Clusters {
    /// Cluster the data is copied from.
    pub(crate) source: Cluster,
    /// Cluster the data is copied to.
    pub(crate) destination: Cluster,
}

impl Clusters {
    pub(super) fn record_cluster(&self, cluster: RecordCluster) -> &Cluster {
        match cluster {
            RecordCluster::Destination => &self.destination,
            RecordCluster::Source => &self.source,
        }
    }
}

/// What a resharding targets, shared by the controllers and every state.
#[derive(Debug)]
pub(super) struct ReshardingTarget {
    pub(super) clusters: Mutex<Arc<Clusters>>,
    pub(super) publication: String,
    pub(super) mode: RunMode,
}

impl ReshardingTarget {
    pub(super) fn new(
        source: &str,
        destination: &str,
        publication: &str,
        mode: RunMode,
    ) -> Result<Self, Error> {
        Ok(Self {
            clusters: Mutex::new(Arc::new(Clusters {
                source: databases().schema_owner(source)?,
                destination: databases().schema_owner(destination)?,
            })),
            publication: publication.to_owned(),
            mode,
        })
    }

    pub(super) fn clusters(&self) -> Arc<Clusters> {
        Arc::clone(&self.clusters.lock())
    }

    /// Re-fetch both clusters, for every state of this resharding.
    pub(super) fn reload(&self) -> Result<(), Error> {
        let mut clusters = self.clusters.lock();
        *clusters = Arc::new(Clusters {
            source: databases().schema_owner(&clusters.source.identifier().database)?,
            destination: databases().schema_owner(&clusters.destination.identifier().database)?,
        });
        Ok(())
    }

    pub(super) fn databases(&self) -> Databases {
        let clusters = self.clusters();
        Databases {
            source: clusters.source.identifier().database.to_string(),
            destination: clusters.destination.identifier().database.to_string(),
        }
    }

    pub(super) fn run_key(&self) -> ReshardingKey {
        ReshardingKey::new(self.databases(), &self.publication)
    }

    pub(super) fn config_snapshot(&self) -> Result<ConfigSnapshot, Error> {
        let clusters = self.clusters();
        ConfigSnapshot::capture(&clusters.source, &clusters.destination, &config().config)
    }
}
