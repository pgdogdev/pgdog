use parking_lot::Mutex;
use pgdog_stats::{ReshardingId, TaskId};
use std::sync::Arc;
use tracing::info;

use super::super::Error;
use super::super::resharding_state::{Slots, remove_objects};
use super::super::subscriber::replication_origin::Origins;
use super::{ReshardingKey, ReshardingRecord, ReshardingStore, Stage, copy};
use crate::backend::Cluster;

/// The record of a locked run and the store that holds its lock.
#[derive(Debug)]
pub(in super::super) struct ActiveRun {
    store: Arc<ReshardingStore>,
    destination: Cluster,
    keep_on_stop: bool,
    record: ReshardingRecord,
}

impl ActiveRun {
    /// Clean up the table copy, drop the slots and origins, then the run's row, and release its lock.
    pub(in super::super) async fn close(self, slots: Slots, origins: Origins) -> Result<(), Error> {
        let result = async {
            // A run at initializing has no copy to clean up.
            if self.record.stage > Stage::Initializing {
                copy::clean_up(&self.destination, self.record.id).await?;
            }
            remove_objects(slots, origins).await?;
            self.store.delete(self.record.id).await
        }
        .await;
        self.store.release().await;
        result
    }
}

#[derive(Debug)]
struct Inner {
    run: Option<ActiveRun>,
    /// The controller ended the run; every later write is refused.
    ended: bool,
}

/// The run of a resharding, shared by every state of the run. Subtasks read
/// its record and move its stage forward; only the controller can end it.
#[derive(Debug, Clone)]
pub(crate) struct ReshardingRunState {
    key: ReshardingKey,
    id: ReshardingId,
    inner: Arc<Mutex<Inner>>,
}

impl ReshardingRunState {
    pub(in super::super) fn new(
        key: ReshardingKey,
        id: ReshardingId,
        run: Option<ActiveRun>,
    ) -> Self {
        Self {
            key,
            id,
            inner: Arc::new(Mutex::new(Inner { run, ended: false })),
        }
    }

    pub(in super::super) fn active(
        store: ReshardingStore,
        record: ReshardingRecord,
        destination: Cluster,
        keep_on_stop: bool,
    ) -> Self {
        Self::new(
            store.key().clone(),
            record.id,
            Some(ActiveRun {
                store: Arc::new(store),
                destination,
                keep_on_stop,
                record,
            }),
        )
    }

    pub(crate) fn id(&self) -> ReshardingId {
        self.id
    }

    pub(crate) fn record(&self) -> Result<ReshardingRecord, Error> {
        match &self.inner.lock().run {
            Some(run) => Ok(run.record.clone()),
            None => Err(self.no_run()),
        }
    }

    pub(crate) async fn set_stage(&self, stage: Stage) -> Result<(), Error> {
        self.check_not_ended()?;
        let store = match &self.inner.lock().run {
            Some(run) if stage > run.record.stage => Arc::clone(&run.store),
            _ => return Ok(()),
        };
        store.set_stage(self.id, stage).await?;
        if let Some(run) = self.inner.lock().run.as_mut() {
            run.record.stage = stage;
        }
        Ok(())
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

    pub(in super::super) fn keeps_slots(&self) -> bool {
        self.inner
            .lock()
            .run
            .as_ref()
            .is_some_and(|run| run.keep_on_stop)
    }

    /// Record the task as the owner of the run, and keep its lock alive.
    pub(in super::super) async fn claim(&self, task_id: TaskId) -> Result<(), Error> {
        self.check_not_ended()?;
        let store = match &self.inner.lock().run {
            Some(run) if run.record.owner.task_id == Some(task_id) => return Ok(()),
            Some(run) => Arc::clone(&run.store),
            None => return Err(self.no_run()),
        };
        store.set_task(self.id, task_id).await?;
        store.start_heartbeat(task_id);
        if let Some(run) = &mut self.inner.lock().run {
            run.record.owner.task_id = Some(task_id);
        }
        Ok(())
    }

    /// Take the run out, and keep the state usable.
    pub(in super::super) fn take(&self) -> Option<ActiveRun> {
        self.inner.lock().run.take()
    }

    /// Take the run out, and refuse every later write.
    pub(in super::super) fn end(&self) -> Option<ActiveRun> {
        let mut inner = self.inner.lock();
        inner.ended = true;
        inner.run.take()
    }

    /// End the run, then close it with the given slots and origins.
    pub(in super::super) async fn close(
        &self,
        slots: Slots,
        origins: Origins,
    ) -> Result<(), Error> {
        match self.end() {
            Some(run) => run.close(slots, origins).await,
            None => remove_objects(slots, origins).await,
        }
    }

    /// End the run, keep its slots and origins, and release its lock.
    pub(in super::super) async fn pause(&self) {
        if let Some(run) = self.end() {
            run.store.release().await;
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
    async fn stored_stage_moves_only_forward() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_stage_forward";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = keyed(&source, name, true).lock(RESHARD).await.unwrap();
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Initializing.to_string()
        );
        for (write, stored) in [
            (Stage::CopyTables, Stage::CopyTables),
            (Stage::Replication, Stage::Replication),
            (Stage::CopyTables, Stage::Replication),
            (Stage::Initializing, Stage::Replication),
        ] {
            run.state().run().set_stage(write).await.unwrap();
            assert_eq!(
                stored_stage(&mut publication.server, name).await,
                stored.to_string(),
                "after writing {write}"
            );
        }
        run.close().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }
}
