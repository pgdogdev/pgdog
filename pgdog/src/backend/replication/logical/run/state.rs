use parking_lot::Mutex;
use pgdog_stats::{ReshardingId, TaskId};
use std::sync::Arc;
use tracing::{info, warn};

use super::super::Error;
use super::super::replication_objects::ReplicationObjects;
use super::{ReshardingKey, ReshardingRecord, ReshardingStore, Stage, copy, scan};
use crate::backend::Cluster;

#[derive(Debug)]
struct Inner {
    record: ReshardingRecord,
    /// Saves the record and holds the run lock. `None` after the end.
    store: Option<Arc<ReshardingStore>>,
    /// The cluster that holds the record and the copy markers.
    cluster: Cluster,
    /// The controller ended the run; every later write is refused.
    ended: bool,
}

/// The run of a resharding, shared by every state of the run. Subtasks read
/// its record and move its stage forward; only the controller can end it.
#[derive(Debug, Clone)]
pub(crate) struct ReshardingRunState {
    key: ReshardingKey,
    id: ReshardingId,
    keep_on_stop: bool,
    inner: Arc<Mutex<Inner>>,
}

impl ReshardingRunState {
    pub(in super::super) fn new(
        record: ReshardingRecord,
        store: Option<ReshardingStore>,
        cluster: Cluster,
        keep_on_stop: bool,
    ) -> Self {
        Self {
            key: record.key.clone(),
            id: record.id,
            keep_on_stop,
            inner: Arc::new(Mutex::new(Inner {
                record,
                store: store.map(Arc::new),
                cluster,
                ended: false,
            })),
        }
    }

    pub(crate) fn id(&self) -> ReshardingId {
        self.id
    }

    pub(crate) fn record(&self) -> ReshardingRecord {
        self.inner.lock().record.clone()
    }

    /// Write the stage, and log the change. Always writes: after a failed write,
    /// the stored stage can differ from the stage in memory.
    pub(crate) async fn set_stage(&self, stage: Stage) -> Result<(), Error> {
        let (stored, store) = {
            let inner = self.inner.lock();
            if inner.ended {
                return Err(self.no_run());
            }
            (inner.record.stage, inner.store.clone())
        };
        if let Some(store) = store {
            store.set_stage(self.id, stage).await?;
        }
        self.inner.lock().record.stage = stage;
        info!("resharding {}: stage {stored} -> {stage}", self.key);
        Ok(())
    }

    /// The config swap of a cutover moves the record to the other database name.
    pub(in super::super) fn set_cluster(&self, cluster: Cluster) {
        self.inner.lock().cluster = cluster;
    }

    pub(in super::super) fn check_not_ended(&self) -> Result<(), Error> {
        if self.inner.lock().ended {
            return Err(self.no_run());
        }
        Ok(())
    }

    pub(in super::super) fn is_ended(&self) -> bool {
        self.inner.lock().ended
    }

    /// A run in the reverse phase never pauses: a stop ends it.
    pub(in super::super) fn keeps_slots(&self) -> bool {
        let inner = self.inner.lock();
        self.keep_on_stop && !inner.ended && inner.record.stage < Stage::ReverseReplication
    }

    /// Record the task as the owner of the run, keep its lock alive, and log
    /// the other unfinished runs.
    pub(in super::super) async fn claim(&self, task_id: TaskId) -> Result<(), Error> {
        let store = {
            let inner = self.inner.lock();
            if inner.ended {
                return Err(self.no_run());
            }
            if inner.record.owner.task_id == Some(task_id) {
                return Ok(());
            }
            inner.store.clone()
        };
        if let Some(store) = &store {
            store.set_task(self.id, task_id).await?;
            store.start_heartbeat(task_id);
        }
        self.inner.lock().record.owner.task_id = Some(task_id);
        if let Some(store) = &store {
            scan::check_other_runs(store.address(), &self.key).await;
        }
        Ok(())
    }

    /// Refuse every later write, and take the store out.
    fn end(&self) -> Option<Arc<ReshardingStore>> {
        let mut inner = self.inner.lock();
        inner.ended = true;
        inner.store.take()
    }

    /// End the run, then clean up the table copy, drop the slots and origins of
    /// both directions, delete the run's row, and release its lock. The row stays
    /// when a drop fails, so an abort can finish. Without a store, only drop
    /// the slots and origins.
    pub(in super::super) async fn close(
        &self,
        current: ReplicationObjects,
        opposite: ReplicationObjects,
    ) -> Result<(), Error> {
        let remove_objects = async {
            let (current, opposite) = futures::join!(current.remove(), opposite.remove());
            current.and(opposite)
        };
        let Some(store) = self.end() else {
            return remove_objects.await;
        };
        let (stage, cluster) = {
            let inner = self.inner.lock();
            (inner.record.stage, inner.cluster.clone())
        };
        let result = async {
            // A run at initializing has no copy to clean up.
            if stage > Stage::Initializing {
                copy::clean_up(&cluster, self.id).await?;
            }
            remove_objects.await?;
            store.delete(self.id).await
        }
        .await;
        store.release().await;
        result
    }

    /// End the run, keep the slots and origins of the current direction, and
    /// release its lock. Drops the objects of an unfinished cutover; a resume
    /// at the cutover stage drops what stays.
    pub(in super::super) async fn pause(&self, opposite: ReplicationObjects) {
        if let Some(store) = self.end() {
            if let Err(err) = opposite.remove().await {
                warn!(
                    "resharding {}: cleanup of the unfinished cutover failed, a resume or an abort finishes it: {err}",
                    self.key
                );
            }
            store.release().await;
            info!(
                "resharding {} paused, replication slots and origins kept",
                self.key
            );
        }
    }

    fn no_run(&self) -> Error {
        Error::NoResharding(self.key.to_string())
    }
}

#[cfg(test)]
mod test {
    use crate::backend::Cluster;
    use crate::backend::replication::logical::controller::test::{
        RESHARD, keyed, remove_resumable, stored_stage,
    };
    use crate::backend::replication::logical::publisher::test::setup_publication;
    use crate::backend::replication::logical::run::Stage;
    use crate::config::config;

    #[tokio::test]
    async fn stored_stage_follows_every_write() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_stage_writes";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = keyed(&source, name, true).lock(RESHARD).await.unwrap();
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Initializing.to_string()
        );
        for stage in [
            Stage::CopyTables,
            Stage::Replication,
            Stage::Cutover,
            Stage::Replication,
        ] {
            run.state().run().set_stage(stage).await.unwrap();
            assert_eq!(
                stored_stage(&mut publication.server, name).await,
                stage.to_string(),
                "after writing {stage}"
            );
        }
        run.close().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }
}
