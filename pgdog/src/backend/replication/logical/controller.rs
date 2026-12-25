use futures::future::try_join_all;
use pgdog_stats::{CommandKind, Databases, TaskId};
use std::sync::Arc;
use tracing::{info, warn};

use super::publisher::{ReplicationSlot, permanent_slot_name, reverse_slot_name};
use super::resharding_state::{ReshardingState, Slots, remove_objects};
use super::resharding_target::ReshardingTarget;
use super::run::copy;
use super::run::{
    RecordCluster, ReshardingCommand, ReshardingKey, ReshardingRecord, ReshardingRunState,
    ReshardingStore, RunMode, Stage, TaskOwner, existing_slots,
};
use super::subscriber::replication_origin::{Origins, ReplicationOrigin};
use super::*;
use crate::backend::Cluster;
use crate::backend::pool::LbRequest;
use crate::tasks;
use crate::util::random_string;

/// A resharding whose run is not locked yet. It can only lock the run or
/// abort a stopped one.
#[derive(Debug)]
pub(crate) struct Raw {
    /// Slot name the operator supplied, if any.
    replication_slot: Option<String>,
}

/// A resharding with a locked run. It is the single owner of the run.
#[derive(Debug)]
pub(crate) struct Locked {
    state: ReshardingState,
}

/// A resharding between two databases. As [`Raw`] it opens or aborts the
/// run; as [`Locked`] it owns the run, gives its subtasks a
/// [`ReshardingState`], and is the only value that can end and unlock the run.
#[derive(Debug)]
pub(crate) struct ReshardingController<S = Locked> {
    target: Arc<ReshardingTarget>,
    inner: S,
}

#[bon::bon]
impl ReshardingController<Raw> {
    #[builder(start_fn = builder, finish_fn = build)]
    pub(crate) fn init(
        source: &str,
        destination: &str,
        publication: &str,
        replication_slot: Option<String>,
        #[builder(default)] mode: RunMode,
    ) -> Result<Self, Error> {
        Ok(Self {
            target: Arc::new(ReshardingTarget::new(
                source,
                destination,
                publication,
                mode,
            )?),
            inner: Raw { replication_slot },
        })
    }
}

impl<S> ReshardingController<S> {
    pub(crate) fn databases(&self) -> Databases {
        self.target.databases()
    }
}

impl ReshardingController<Raw> {
    /// Open the run and take its lock.
    pub(crate) async fn lock(
        self,
        command: ReshardingCommand,
    ) -> Result<ReshardingController, Error> {
        let resume = self.target.mode == RunMode::Resume;
        let OpenedRun {
            store,
            record,
            slots,
            origins,
        } = if resume {
            Box::pin(self.resume_run(command)).await?
        } else {
            Box::pin(self.start_new_run(command)).await?
        };
        let key = store.key().clone();
        info!(
            "resharding {key}: {} (stage {})",
            if resume { "resumed" } else { "started" },
            record.stage,
        );
        run::scan::check_other_runs(store.address(), &key).await;

        let slot_name = record.slot_name.clone();
        let run = ReshardingRunState::new(
            record,
            Some(store),
            self.target.clusters().destination.clone(),
            !self.target.mode.cleanup_on_cancel(),
        );
        let state = ReshardingState::new(Arc::clone(&self.target), slot_name, run, slots, origins);

        Ok(ReshardingController {
            target: self.target,
            inner: Locked { state },
        })
    }

    async fn start_new_run(&self, command: ReshardingCommand) -> Result<OpenedRun, Error> {
        if let Some(stored) = self.locate_run_record().await? {
            stored.store.release().await;
            return Err(Error::ReshardingExists {
                key: stored.record.key.to_string(),
                stage: stored.record.stage.to_string(),
            });
        }
        let clusters = self.target.clusters();
        let slot_name = self
            .inner
            .replication_slot
            .clone()
            .unwrap_or_else(|| format!("__pgdog_repl_{}", random_string(19).to_lowercase()));
        let store = ReshardingStore::open(
            &run::state_address(&clusters.destination).await?,
            self.target.run_key(),
        )
        .await?;
        let record = unlock_on_error(&store, async {
            let existing = existing_slots(&clusters.source, &self.target.publication, &slot_name)
                .await?
                .len();
            if existing != 0 && existing != clusters.source.shards().len() {
                return Err(Error::ReshardingSlotsPartial(slot_name.clone()));
            }
            let record = ReshardingRecord::new(
                store.key().clone(),
                command,
                slot_name.clone(),
                self.target.config_snapshot()?,
            );
            store.insert(&record).await?;
            Ok(record)
        })
        .await?;

        Ok(OpenedRun {
            store,
            record,
            slots: Slots::default(),
            origins: Origins::default(),
        })
    }

    async fn resume_run(&self, command: ReshardingCommand) -> Result<OpenedRun, Error> {
        let StoredRunRecord {
            cluster,
            store,
            mut record,
        } = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(self.target.run_key().to_string()))?;
        let (slots, origins) = unlock_on_error(&store, async {
            record.validate_resume(
                cluster,
                command,
                self.inner
                    .replication_slot
                    .as_deref()
                    .unwrap_or(&record.slot_name),
                &self.target.config_snapshot()?,
            )?;
            if record.stage == Stage::Cutover {
                // make sure we remove the reverse replication objects that
                // might have been created during cutover, but the cutover
                // wasn't finished.
                let clusters = self.target.clusters();
                remove_direction(
                    &clusters.destination,
                    &clusters.source,
                    &self.target.publication,
                    &reverse_slot_name(&record.slot_name),
                )
                .await?;
                store.set_stage(record.id, Stage::Replication).await?;
                record.stage = Stage::Replication;
            }
            let origins = async {
                if record.stage == Stage::Replication {
                    self.load_origins(&record.slot_name).await
                } else {
                    Ok(Origins::default())
                }
            };
            let slots = async {
                if record.stage > Stage::Initializing {
                    self.load_slots(&record.slot_name).await
                } else {
                    Ok(Slots::default())
                }
            };
            let loaded = futures::try_join!(slots, origins)?;
            // make sure we finish all the prepared transactions from previous runs
            copy::finish_prepared_transactions(&self.target.clusters().destination, record.id)
                .await?;
            let owner = TaskOwner::current();
            let resumed_at = std::time::SystemTime::now();
            store.resume(record.id, &owner, resumed_at).await?;
            record.owner = owner;
            record.resumed_at = Some(resumed_at);
            Ok(loaded)
        })
        .await?;

        Ok(OpenedRun {
            store,
            record,
            slots,
            origins,
        })
    }

    async fn load_slots(&self, slot_name: &str) -> Result<Slots, Error> {
        let clusters = self.target.clusters();
        try_join_all(clusters.source.shards().iter().enumerate().map(
            |(number, shard)| async move {
                let addr = shard.primary(&LbRequest::default()).await?.addr().clone();
                let slot = ReplicationSlot::new_permanent(
                    &self.target.publication,
                    &addr,
                    Some(slot_name.to_owned()),
                    number,
                );
                slot.verify_exists().await?;
                Ok::<_, Error>((number, slot))
            },
        ))
        .await
        .map(Slots::from_iter)
    }

    async fn load_origins(&self, slot_name: &str) -> Result<Origins, Error> {
        let clusters = self.target.clusters();
        let origins = ReplicationOrigin::for_slots(
            &clusters.destination,
            slot_names(&clusters.source, slot_name),
        )
        .await?;
        try_join_all(
            origins
                .values()
                .flatten()
                .map(ReplicationOrigin::verify_exists),
        )
        .await?;
        Ok(origins)
    }

    /// Find the record of this run on shard 0 of the destination and of the source,
    /// and hold its lock.
    async fn locate_run_record(&self) -> Result<Option<StoredRunRecord>, Error> {
        let key = self.target.run_key();
        let clusters = self.target.clusters();
        let destination = lock_run_record(&clusters.destination, &key, RecordCluster::Destination);
        if clusters.source.identifier() == clusters.destination.identifier() {
            return destination.await;
        }
        let source = lock_run_record(&clusters.source, &key, RecordCluster::Source);
        match futures::try_join!(destination, source)? {
            (Some(destination), Some(source)) => {
                warn!(
                    "resharding {key} has a record in pgdog.resharding on both {} and {}; delete the stale record by hand",
                    source.store.address(),
                    destination.store.address()
                );
                Err(Error::ReshardingRecordOnBothClusters(key))
            }
            (destination, source) => Ok(destination.or(source)),
        }
    }

    pub(crate) async fn stopped_run_record(
        &self,
        command: CommandKind,
    ) -> Result<ReshardingRecord, Error> {
        let stored = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(self.target.run_key().to_string()))?;
        stored.store.release().await;
        stored
            .record
            .matches(command, self.inner.replication_slot.as_deref())?;

        Ok(stored.record)
    }

    /// Force remove data about the run - entry in tables, slots etc.
    pub(crate) async fn abort_run(&self, command: CommandKind) -> Result<ReshardingRecord, Error> {
        let StoredRunRecord {
            cluster,
            store,
            record,
        } = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(self.target.run_key().to_string()))?;
        let clusters = self.target.clusters();
        let record_cluster = match cluster {
            RecordCluster::Destination => &clusters.destination,
            RecordCluster::Source => &clusters.source,
        };
        let result = async {
            record.matches(command, self.inner.replication_slot.as_deref())?;
            copy::clean_up(record_cluster, record.id).await?;
            let publication = &self.target.publication;
            let reverse = reverse_slot_name(&record.slot_name);
            for (slots_on, origins_on) in [
                (&clusters.source, &clusters.destination),
                (&clusters.destination, &clusters.source),
            ] {
                for slot_name in [&record.slot_name, &reverse] {
                    remove_direction(slots_on, origins_on, publication, slot_name).await?;
                }
            }
            store.delete(record.id).await?;
            Ok(record)
        }
        .await;
        store.release().await;

        result
    }
}

/// The slot name of every shard of the cluster that holds the slots.
fn slot_names(slots_on: &Cluster, slot_name: &str) -> Vec<(usize, String)> {
    (0..slots_on.shards().len())
        .map(|number| (number, permanent_slot_name(slot_name, number)))
        .collect()
}

async fn remove_direction(
    slots_on: &Cluster,
    origins_on: &Cluster,
    publication: &str,
    slot_name: &str,
) -> Result<(), Error> {
    let slots = existing_slots(slots_on, publication, slot_name).await?;
    let origins = ReplicationOrigin::for_slots(origins_on, slot_names(slots_on, slot_name)).await?;
    remove_objects(slots, origins).await
}

impl ReshardingController<Locked> {
    pub(crate) fn state(&self) -> &ReshardingState {
        &self.inner.state
    }

    /// Record the task as the owner of the run, and keep its lock alive.
    pub(crate) async fn claim(&self, task_id: TaskId) -> Result<(), Error> {
        self.inner.state.run.claim(task_id).await
    }

    /// Pause the run when it keeps its slots, otherwise clean it up.
    pub(crate) async fn stop(self) -> Result<(), Error> {
        let state = &self.inner.state;
        if !state.run.keeps_slots() {
            let (slots, origins) = state.take_owned_objects();
            return state.run.close(slots, origins).await;
        }
        state.take_objects();
        state.run.pause().await;
        Ok(())
    }

    /// Clean up the table copy, drop the slots and origins, then delete the
    /// record and release the lock.
    pub(crate) async fn close(self) -> Result<(), Error> {
        let state = &self.inner.state;
        let (slots, origins) = state.take_objects();
        state.run.close(slots, origins).await
    }

    /// End the run and keep its slots, so a later run can use them.
    pub(crate) async fn close_keeping_slots(self) -> Result<(), Error> {
        let state = &self.inner.state;
        let (_, origins) = state.take_objects();
        state.run.close(Slots::default(), origins).await
    }
}

impl Drop for Locked {
    fn drop(&mut self) {
        let state = &self.state;
        if state.run.is_ended() {
            return;
        }

        let run = state.run.clone();
        if run.keeps_slots() {
            tasks::spawn("resharding run pause", async move { run.pause().await });
            return;
        }

        let (slots, origins) = state.take_owned_objects();
        tasks::spawn("resharding run cleanup", async move {
            if let Err(err) = run.close(slots, origins).await {
                warn!("resharding cleanup failed: {err}");
            }
        });
    }
}

/// The record of a run, the cluster that holds it, and the store that holds its lock.
struct StoredRunRecord {
    cluster: RecordCluster,
    store: ReshardingStore,
    record: ReshardingRecord,
}

/// A run that [`ReshardingController::lock`] opened: its locked record and
/// the slots and origins it continues with.
struct OpenedRun {
    store: ReshardingStore,
    record: ReshardingRecord,
    slots: Slots,
    origins: Origins,
}

async fn lock_run_record(
    cluster: &Cluster,
    key: &ReshardingKey,
    record_cluster: RecordCluster,
) -> Result<Option<StoredRunRecord>, Error> {
    let store = ReshardingStore::open(&run::state_address(cluster).await?, key.clone()).await?;
    let Some(record) = store.load().await? else {
        store.release().await;
        return Ok(None);
    };

    Ok(Some(StoredRunRecord {
        cluster: record_cluster,
        store,
        record,
    }))
}

async fn unlock_on_error<T>(
    store: &ReshardingStore,
    open: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let result = open.await;
    if let Err(err) = &result {
        warn!("resharding {}: refused to start: {err}", store.key());
        store.release().await;
    }
    result
}

#[cfg(test)]
pub(crate) mod test {
    use parking_lot::Mutex;
    use pgdog_stats::{CommandKind, TaskId};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    use super::{
        LbRequest, OpenedRun, Raw, ReplicationOrigin, ReplicationSlot, ReshardingController,
        permanent_slot_name, reverse_slot_name,
    };
    use crate::backend::replication::logical::publisher::test::{
        PublicationTest, setup_publication, setup_publication_tables,
    };
    use crate::backend::replication::logical::resharding_state::ReshardingState;
    use crate::backend::replication::logical::resharding_target::{Clusters, ReshardingTarget};
    use crate::backend::replication::logical::run::replication::prepare_replication;
    use crate::backend::replication::logical::run::{
        ReplicateOptions, ReshardOptions, ReshardingCommand, ReshardingKey, ReshardingRecord,
        ReshardingRunState, RunMode, Stage,
    };
    use crate::backend::replication::logical::{Error, RecordMismatch};
    use crate::backend::{Cluster, Server};
    use crate::config::config;

    pub(crate) async fn slot_count(server: &mut Server, name: &str) -> i64 {
        let rows: Vec<i64> = server
            .fetch_all(format!(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE '{name}%'"
            ))
            .await
            .unwrap();
        rows[0]
    }

    pub(crate) async fn wait_until_removed(server: &mut Server, name: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while slot_count(server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }

    pub(in super::super) fn target(
        source: &Cluster,
        publication: &str,
        mode: RunMode,
    ) -> Arc<ReshardingTarget> {
        target_between(source, source, publication, mode)
    }

    fn target_between(
        source: &Cluster,
        destination: &Cluster,
        publication: &str,
        mode: RunMode,
    ) -> Arc<ReshardingTarget> {
        Arc::new(ReshardingTarget {
            clusters: Mutex::new(Arc::new(Clusters {
                source: source.clone(),
                destination: destination.clone(),
            })),
            publication: publication.into(),
            mode,
        })
    }

    pub(crate) fn state_with_publication(
        source: &Cluster,
        slot_name: &str,
        publication: &str,
    ) -> ReshardingState {
        let target = target(source, publication, RunMode::default());
        let record = ReshardingRecord::new(
            target.run_key(),
            REPLICATE,
            slot_name.to_owned(),
            target.config_snapshot().unwrap(),
        );
        ReshardingState::new(
            Arc::clone(&target),
            slot_name.to_owned(),
            ReshardingRunState::new(record, None, source.clone(), false),
            Default::default(),
            Default::default(),
        )
    }

    pub(crate) async fn origin_count(server: &mut Server, name: &str) -> i64 {
        let rows: Vec<i64> = server
            .fetch_all(format!(
                "SELECT count(*) FROM pg_replication_origin WHERE roname LIKE '__pgdog_origin_{name}%'"
            ))
            .await
            .unwrap();
        rows[0]
    }

    pub(crate) async fn resharding_rows(server: &mut Server, name: &str) -> i64 {
        let rows: Vec<i64> = server
            .fetch_all(format!(
                "SELECT count(*) FROM pgdog.resharding WHERE slot_name = '{name}'"
            ))
            .await
            .unwrap();
        rows[0]
    }

    pub(crate) async fn remove_resumable(server: &mut Server, name: &str) {
        server
            .execute_checked(format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '{name}%'"
            ))
            .await
            .unwrap();
        server
            .execute_checked(format!(
                "SELECT pg_replication_origin_drop(roname) FROM pg_replication_origin WHERE roname LIKE '__pgdog_origin_{name}%'"
            ))
            .await
            .unwrap();
        server
            .execute_checked(format!(
                "DO $$ BEGIN IF to_regclass('pgdog.resharding') IS NOT NULL THEN \
                DELETE FROM pgdog.resharding WHERE slot_name = '{name}'; END IF; END $$"
            ))
            .await
            .unwrap();
    }

    pub(crate) const REPLICATE: ReshardingCommand =
        ReshardingCommand::Replicate(ReplicateOptions {
            auto_cutover: false,
        });

    pub(crate) fn controller(
        source: &Cluster,
        name: &str,
        mode: RunMode,
        slot: Option<&str>,
    ) -> ReshardingController<Raw> {
        controller_between(source, source, name, mode, slot)
    }

    fn controller_between(
        source: &Cluster,
        destination: &Cluster,
        name: &str,
        mode: RunMode,
        slot: Option<&str>,
    ) -> ReshardingController<Raw> {
        ReshardingController {
            target: target_between(source, destination, &format!("{name}_pub"), mode),
            inner: Raw {
                replication_slot: slot.map(str::to_owned),
            },
        }
    }

    pub(crate) fn keyed(
        source: &Cluster,
        name: &str,
        cleanup_on_cancel: bool,
    ) -> ReshardingController<Raw> {
        controller(source, name, RunMode::Run { cleanup_on_cancel }, Some(name))
    }

    impl ReshardingState {
        pub(crate) fn keeps_slots(&self) -> bool {
            self.run.keeps_slots()
        }
    }

    pub(crate) async fn start(
        controller: ReshardingController<Raw>,
        task_id: u64,
    ) -> Result<ReshardingController, Error> {
        let run = controller.lock(REPLICATE).await?;
        run.claim(TaskId::new(task_id)).await?;
        Ok(run)
    }

    pub(crate) async fn resume(
        source: &Cluster,
        name: &str,
        command: ReshardingCommand,
        task_id: u64,
    ) -> Result<ReshardingController, Error> {
        let run = controller(source, name, RunMode::Resume, Some(name))
            .lock(command)
            .await?;
        run.claim(TaskId::new(task_id)).await?;
        Ok(run)
    }

    pub(crate) async fn open_when_unlocked<
        F: Future<Output = Result<ReshardingController, Error>>,
    >(
        open: impl Fn() -> F,
        expect: &str,
    ) -> ReshardingController {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match open().await {
                    Err(Error::ReshardingLocked { .. }) => {
                        tokio::time::sleep(Duration::from_millis(50)).await
                    }
                    opened => break opened,
                }
            }
        })
        .await
        .expect(expect)
        .unwrap()
    }

    #[tokio::test]
    async fn other_unfinished_runs_do_not_block_a_new_run() {
        crate::logger();
        let mut publication = setup_publication().await;
        let paused_name = "state_other_paused";
        let new_name = "state_other_new";
        let source = Cluster::new_test(&config());
        source.launch();
        for name in [paused_name, new_name] {
            remove_resumable(&mut publication.server, name).await;
        }

        let paused = start(keyed(&source, paused_name, false), 1).await.unwrap();
        paused
            .state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        paused
            .state()
            .run()
            .set_stage(Stage::Replication)
            .await
            .unwrap();
        paused.stop().await.unwrap();

        let other = start(keyed(&source, new_name, false), 3).await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, new_name).await, 1);
        other
            .state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            resharding_rows(&mut publication.server, paused_name).await,
            1
        );
        assert_eq!(resharding_rows(&mut publication.server, new_name).await, 1);
        other.close_keeping_slots().await.unwrap();

        for name in [paused_name, new_name] {
            remove_resumable(&mut publication.server, name).await;
        }
        source.shutdown();
        publication.cleanup().await;
    }

    async fn pause_after_replication(source: &Cluster, name: &str) {
        let run = start(keyed(source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        run.stop().await.unwrap();
    }

    async fn abort(source: &Cluster, name: &str) -> ReshardingRecord {
        controller(source, name, RunMode::Abort, Some(name))
            .abort_run(CommandKind::Replicate)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn abort_drops_every_slot_of_the_run() {
        crate::logger();
        let name = "state_abort";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_abort_one"]).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        let stopped = controller(&source, name, RunMode::Abort, None);
        for locked in [
            stopped
                .stopped_run_record(CommandKind::Replicate)
                .await
                .map(drop),
            stopped.abort_run(CommandKind::Replicate).await.map(drop),
        ] {
            assert!(
                matches!(locked, Err(Error::ReshardingLocked { .. })),
                "{locked:?}"
            );
        }
        run.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);

        for (command, slot) in [
            (CommandKind::Reshard, None),
            (CommandKind::Replicate, Some("other")),
        ] {
            let mismatch = controller(&source, name, RunMode::Abort, slot)
                .abort_run(command)
                .await
                .map(drop);
            assert!(
                matches!(mismatch, Err(Error::RecordMismatch(_))),
                "{mismatch:?}"
            );
        }
        stopped
            .stopped_run_record(CommandKind::Replicate)
            .await
            .unwrap();

        abort(&source, name).await;
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        assert!(matches!(
            stopped.stopped_run_record(CommandKind::Replicate).await,
            Err(Error::NoResharding(_))
        ));

        let owner = state_with_publication(&source, name, &format!("{name}_pub"));
        owner.create_slots(&CancellationToken::new()).await.unwrap();
        owner.take_objects();
        owner.close_run().await.unwrap();

        pause_after_replication(&source, name).await;
        abort(&source, name).await;
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn abort_drops_the_objects_of_both_directions() {
        crate::logger();
        let name = "state_abort_both";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_abort_both_one"]).await;
        let source = Cluster::new_test_single_shard(&config());
        let destination = Cluster::new_test(&config());
        source.launch();
        destination.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(
            controller_between(
                &source,
                &destination,
                name,
                RunMode::Run {
                    cleanup_on_cancel: false,
                },
                Some(name),
            ),
            1,
        )
        .await
        .unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        run.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, 1);
        assert_eq!(origin_count(&mut publication.server, name).await, 2);

        let address = destination.shards()[1]
            .primary(&LbRequest::default())
            .await
            .unwrap()
            .addr()
            .clone();
        let reverse = reverse_slot_name(name);
        ReplicationSlot::new_permanent(&format!("{name}_pub"), &address, Some(reverse.clone()), 1)
            .create()
            .await
            .unwrap();
        let reverse =
            ReplicationOrigin::for_slots(&source, vec![(1, permanent_slot_name(&reverse, 1))])
                .await
                .unwrap();
        for origin in reverse.values().flatten() {
            origin.recreate().await.unwrap();
        }
        assert_eq!(slot_count(&mut publication.server, name).await, 2);
        assert_eq!(origin_count(&mut publication.server, name).await, 3);

        controller_between(&source, &destination, name, RunMode::Abort, Some(name))
            .abort_run(CommandKind::Replicate)
            .await
            .unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        destination.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn resume_state_refuses_parallel_and_unfinished_runs() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_resume_refuse";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        run.state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        run.state()
            .run()
            .set_stage(Stage::Replication)
            .await
            .unwrap();

        let parallel = start(keyed(&source, name, false), 2).await;
        assert!(
            matches!(parallel, Err(Error::ReshardingLocked { .. })),
            "{parallel:?}"
        );

        run.stop().await.unwrap();
        let unfinished = start(keyed(&source, name, false), 3).await;
        assert!(
            matches!(unfinished, Err(Error::ReshardingExists { .. })),
            "{unfinished:?}"
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    pub(crate) async fn stored_stage(server: &mut Server, name: &str) -> String {
        server
            .fetch_all::<String>(format!(
                "SELECT stage FROM pgdog.resharding WHERE slot_name = '{name}'"
            ))
            .await
            .unwrap()
            .remove(0)
    }

    pub(crate) const RESHARD: ReshardingCommand = ReshardingCommand::Reshard(ReshardOptions {
        skip_schema_sync: false,
        replicate_only: false,
        sync_only: false,
        auto_cutover: false,
        tables_only: false,
    });

    async fn origin_progress(server: &mut Server, origin: &str) -> String {
        let rows: Vec<String> = server
            .fetch_all(format!(
                "SELECT pg_replication_origin_progress('{origin}', false)::text"
            ))
            .await
            .unwrap();
        rows[0].clone()
    }

    #[tokio::test]
    async fn resume_needs_a_matching_record() {
        crate::logger();
        let name = "state_resume_match";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let missing = resume(&source, name, REPLICATE, 1).await;
        assert!(
            matches!(missing, Err(Error::NoResharding(_))),
            "{missing:?}"
        );

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        run.stop().await.unwrap();

        let other_command = resume(
            &source,
            name,
            ReshardingCommand::Replicate(ReplicateOptions { auto_cutover: true }),
            2,
        )
        .await;
        assert!(
            matches!(
                other_command,
                Err(Error::RecordMismatch(RecordMismatch::Command { .. }))
            ),
            "{other_command:?}"
        );

        let other_slot = controller(&source, name, RunMode::Resume, Some("other"))
            .lock(REPLICATE)
            .await;
        assert!(
            matches!(
                other_slot,
                Err(Error::RecordMismatch(RecordMismatch::Slot { .. }))
            ),
            "{other_slot:?}"
        );

        let resumed = resume(&source, name, REPLICATE, 7).await.unwrap();
        let owners: Vec<i64> = publication
            .server
            .fetch_all(format!(
                "SELECT task_id FROM pgdog.resharding \
                 WHERE slot_name = '{name}' AND resumed_at IS NOT NULL"
            ))
            .await
            .unwrap();
        assert_eq!(owners, [7]);
        resumed.close_keeping_slots().await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn checked_resume_uses_the_stored_slot() {
        crate::logger();
        let name = "state_check_resume";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &cancel).await.unwrap();
        run.stop().await.unwrap();

        let mismatch = controller(&source, name, RunMode::Resume, Some("other"))
            .lock(REPLICATE)
            .await;
        assert!(
            matches!(
                mismatch,
                Err(Error::RecordMismatch(RecordMismatch::Slot { .. }))
            ),
            "{mismatch:?}"
        );

        let checked = controller(&source, name, RunMode::Resume, None)
            .lock(REPLICATE)
            .await
            .unwrap();
        assert_eq!(checked.state().replication_slot(), name);
        checked.stop().await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn resumed_run_loads_slots_and_never_recreates_them() {
        crate::logger();
        let name = "state_resume_load";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_resume_load_one"]).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &cancel).await.unwrap();
        run.stop().await.unwrap();

        let resumed = resume(&source, name, REPLICATE, 2).await.unwrap();
        for number in 0..source.shards().len() {
            assert_eq!(
                resumed.state().origins(number).unwrap().len(),
                source.shards().len()
            );
        }
        prepare_replication(resumed.state(), &cancel).await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        resumed.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        publication
            .server
            .execute_checked(format!("SELECT pg_drop_replication_slot('{name}_0')"))
            .await
            .unwrap();
        for task_id in [3, 4] {
            let missing_slot = resume(&source, name, REPLICATE, task_id).await;
            assert!(
                matches!(missing_slot, Err(Error::MissingReplicationSlot(_))),
                "{missing_slot:?}"
            );
            assert_eq!(slot_count(&mut publication.server, name).await, shards - 1);
            assert_eq!(resharding_rows(&mut publication.server, name).await, 1);
        }

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn resumed_run_needs_every_origin_and_keeps_progress() {
        crate::logger();
        let name = "state_resume_reuse";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_resume_reuse_one"]).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        let last = shards - 1;
        remove_resumable(&mut publication.server, name).await;
        let kept = format!("__pgdog_origin_{name}_0_0");
        let lost = format!("__pgdog_origin_{name}_{last}_{last}");
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &cancel).await.unwrap();
        run.stop().await.unwrap();
        publication
            .server
            .execute_checked(format!(
                "SELECT pg_replication_origin_advance('{kept}', '0/2000')"
            ))
            .await
            .unwrap();

        let resumed = resume(&source, name, REPLICATE, 2).await.unwrap();
        assert_eq!(
            origin_progress(&mut publication.server, &kept).await,
            "0/2000"
        );
        resumed.stop().await.unwrap();

        publication
            .server
            .execute_checked(format!("SELECT pg_replication_origin_drop('{lost}')"))
            .await
            .unwrap();
        for task_id in [3, 4] {
            let missing_origin = resume(&source, name, REPLICATE, task_id).await;
            assert!(
                matches!(missing_origin, Err(Error::MissingReplicationOrigin(_))),
                "{missing_origin:?}"
            );
            assert_eq!(
                origin_count(&mut publication.server, name).await,
                shards * shards - 1
            );
            assert_eq!(resharding_rows(&mut publication.server, name).await, 1);
        }

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    pub(crate) async fn keyed_publication(name: &str) -> PublicationTest {
        setup_publication_tables(&format!("{name}_pub"), &[&format!("{name}_one")]).await
    }

    #[tokio::test]
    async fn partial_user_slots_refuse_a_new_run() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_partial_slots";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        publication
            .server
            .execute_checked(format!(
                "SELECT pg_create_logical_replication_slot('{name}_0', 'pgoutput')"
            ))
            .await
            .unwrap();

        for task_id in [1, 2] {
            let refused = start(keyed(&source, name, true), task_id).await;
            assert!(
                matches!(refused, Err(Error::ReshardingSlotsPartial(_))),
                "{refused:?}"
            );
        }
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        assert_eq!(slot_count(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn crashed_resumable_run_keeps_its_objects_and_resumes() {
        crate::logger();
        let name = "state_crash";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &cancel).await.unwrap();
        drop(run);

        let resumed = open_when_unlocked(
            || resume(&source, name, REPLICATE, 2),
            "the lock of a crashed run must be released",
        )
        .await;
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            shards * shards
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        prepare_replication(resumed.state(), &cancel).await.unwrap();
        resumed.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn resumed_run_keeps_its_stored_stage() {
        crate::logger();
        let name = "state_resume_stage";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        run.stop().await.unwrap();

        let resumed = resume(&source, name, REPLICATE, 2).await.unwrap();
        assert_eq!(resumed.state().run().record().stage, Stage::Replication);
        resumed.close_keeping_slots().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn copy_tables_row_resumes_with_slots_and_without_origins() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_copy_resume";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let run = keyed(&source, name, false).lock(RESHARD).await.unwrap();
        run.state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        run.state()
            .run()
            .set_stage(Stage::CopyTables)
            .await
            .unwrap();
        run.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        let resumed = resume(&source, name, RESHARD, 2).await.unwrap();
        assert!(resumed.state().has_slots());
        assert_eq!(resumed.state().origin_count(), 0);
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::CopyTables.to_string()
        );
        resumed.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        controller(&source, name, RunMode::Abort, None)
            .abort_run(CommandKind::Reshard)
            .await
            .unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn initializing_row_resumes_and_creates_missing_slots() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_init_resume";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let OpenedRun { store, .. } = keyed(&source, name, false)
            .start_new_run(RESHARD)
            .await
            .unwrap();
        store.release().await;
        publication
            .server
            .execute_checked(format!(
                "SELECT pg_create_logical_replication_slot('{name}_0', 'pgoutput')"
            ))
            .await
            .unwrap();
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Initializing.to_string()
        );

        let resumed = resume(&source, name, RESHARD, 2).await.unwrap();
        assert!(!resumed.state().has_slots());
        resumed
            .state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert!(resumed.state().keeps_slots());
        resumed.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        controller(&source, name, RunMode::Abort, None)
            .abort_run(CommandKind::Reshard)
            .await
            .unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn paused_resumable_run_keeps_slots_origins_and_record() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_resumable_pause";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let run = start(
            ReshardingController {
                target: target(
                    &source,
                    "publication_test",
                    RunMode::Run {
                        cleanup_on_cancel: false,
                    },
                ),
                inner: Raw {
                    replication_slot: Some(name.to_owned()),
                },
            },
            1,
        )
        .await
        .unwrap();
        let state = run.state().clone();
        assert!(state.keeps_slots());
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Initializing.to_string()
        );

        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        assert!(state.keeps_slots());
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Replication.to_string()
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);
        run.stop().await.unwrap();
        assert!(!state.keeps_slots());
        assert!(state.run().is_ended());
        assert_paused_state_is_empty(&state);
        drop(state);

        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            shards * shards
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    fn assert_paused_state_is_empty(state: &ReshardingState) {
        assert!(!state.has_slots());
        assert_eq!(state.origin_count(), 0);
        assert!(state.run().is_ended());
    }

    async fn terminate_state_backend(server: &mut Server, key: &ReshardingKey) {
        let killed: Vec<String> = server
            .fetch_all(format!(
                "SELECT pg_terminate_backend(pid)::text FROM pg_locks \
                 WHERE locktype = 'advisory' AND objsubid = 2 \
                 AND objid = (hashtext('{}')::bigint & 4294967295)::oid",
                lock_name(key)
            ))
            .await
            .unwrap();
        assert_eq!(killed, ["true"]);
    }

    fn lock_name(key: &ReshardingKey) -> String {
        format!(
            "{}/{}/{}",
            key.databases.source, key.databases.destination, key.publication
        )
    }

    async fn recreate_keyed_publication(server: &mut Server, name: &str, create: bool) {
        server
            .execute_checked(format!("DROP PUBLICATION IF EXISTS {name}_pub"))
            .await
            .unwrap();
        if create {
            server
                .execute_checked(format!(
                    "CREATE PUBLICATION {name}_pub FOR TABLE publication_test_one"
                ))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn close_run_reconnects_after_state_connection_loss() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_finish_reconnects";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        recreate_keyed_publication(&mut publication.server, name, true).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        let state = run.state().clone();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        terminate_state_backend(&mut publication.server, &state.run_key()).await;

        run.close().await.unwrap();
        assert!(!state.keeps_slots());
        assert!(state.run().is_ended());
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        drop(state);
        wait_until_removed(&mut publication.server, name).await;

        remove_resumable(&mut publication.server, name).await;
        recreate_keyed_publication(&mut publication.server, name, false).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn cancel_removes_the_record_when_a_slot_is_already_gone() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_slot_gone";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        recreate_keyed_publication(&mut publication.server, name, true).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        publication
            .server
            .execute_checked(format!("SELECT pg_drop_replication_slot('{name}_0')"))
            .await
            .unwrap();

        run.stop().await.unwrap();

        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        recreate_keyed_publication(&mut publication.server, name, false).await;
        source.shutdown();
        publication.cleanup().await;
    }

    async fn wait_for_lock(server: &mut Server, key: &ReshardingKey) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let locked: Vec<String> = server
                    .fetch_all(format!(
                        "SELECT pg_try_advisory_lock(hashtext('pgdog.resharding'), hashtext('{}'))::text",
                        lock_name(key)
                    ))
                    .await
                    .unwrap();
                if locked == ["true"] {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the lock of a terminated backend must be released");
    }

    async fn release_lock(server: &mut Server, key: &ReshardingKey) {
        server
            .execute_checked(format!(
                "SELECT pg_advisory_unlock(hashtext('pgdog.resharding'), hashtext('{}'))",
                lock_name(key)
            ))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cancel_after_lost_state_connection_removes_the_record() {
        crate::logger();
        let name = "state_lost_cancel";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        let state = run.state().clone();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        terminate_state_backend(&mut publication.server, &state.run_key()).await;

        run.stop().await.unwrap();
        assert!(state.run().is_ended());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let again = start(keyed(&source, name, true), 2).await.unwrap();
        again.close_keeping_slots().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn cancel_keeps_the_record_when_another_session_takes_the_lock() {
        crate::logger();
        let name = "state_lost_taken";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        let state = run.state().clone();
        let key = state.run_key();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        terminate_state_backend(&mut publication.server, &key).await;
        wait_for_lock(&mut publication.server, &key).await;

        let cancelled = run.stop().await;
        assert!(
            matches!(cancelled, Err(Error::ReshardingLocked { .. })),
            "{cancelled:?}"
        );
        assert!(state.run().is_ended());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        release_lock(&mut publication.server, &key).await;
        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn close_run_drops_slots_and_origins_then_the_record() {
        crate::logger();
        let name = "state_complete";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        let state = run.state().clone();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();

        run.close().await.unwrap();
        assert!(!state.keeps_slots());
        assert_paused_state_is_empty(&state);
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let again = start(keyed(&source, name, false), 2).await.unwrap();
        again.close_keeping_slots().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn user_slots_stay_on_cancel_of_a_live_run_and_of_a_resumed_run() {
        crate::logger();
        let name = "state_user_slots_stay";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let owner = state_with_publication(&source, name, &format!("{name}_pub"));
        owner.create_slots(&cancel).await.unwrap();
        owner.take_objects();
        owner.close_run().await.unwrap();

        let fresh = start(keyed(&source, name, true), 1).await.unwrap();
        prepare_replication(fresh.state(), &cancel).await.unwrap();
        assert_eq!(fresh.state().owned_slot_count(), 0);
        fresh.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let paused = start(keyed(&source, name, false), 2).await.unwrap();
        prepare_replication(paused.state(), &cancel).await.unwrap();
        paused.stop().await.unwrap();

        let resumed = resume(&source, name, REPLICATE, 3).await.unwrap();
        prepare_replication(resumed.state(), &cancel).await.unwrap();
        resumed.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn run_stopped_while_initializing_keeps_its_slots_and_row() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_paused_initializing";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        run.state()
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        assert!(run.state().keeps_slots());
        run.stop().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        controller(&source, name, RunMode::Abort, None)
            .abort_run(CommandKind::Replicate)
            .await
            .unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn non_resumable_run_stopped_while_initializing_drops_its_slots_and_row() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_stopped_initializing";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        let state = run.state().clone();
        state.create_slots(&CancellationToken::new()).await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert!(!state.keeps_slots());
        run.stop().await.unwrap();
        assert!(state.run().is_ended());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let dropped = start(keyed(&source, name, true), 2).await.unwrap();
        drop(dropped);

        let again = open_when_unlocked(
            || start(keyed(&source, name, true), 3),
            "the lock of a dropped run must be released",
        )
        .await;
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);
        again.close_keeping_slots().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    async fn lock_pid(server: &mut Server, key: &ReshardingKey) -> Option<i32> {
        server
            .fetch_all::<i32>(format!(
                "SELECT pid FROM pg_locks \
                 WHERE locktype = 'advisory' AND granted AND objsubid = 2 \
                 AND objid = (hashtext('{}')::bigint & 4294967295)::oid",
                lock_name(key)
            ))
            .await
            .unwrap()
            .first()
            .copied()
    }

    #[tokio::test]
    async fn heartbeat_takes_the_lock_back_after_connection_loss() {
        crate::logger();
        let name = "state_heartbeat_relock";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        let mut updated = (*config()).clone();
        updated.config.resharding.state_heartbeat_interval = 100;
        crate::config::set(updated).unwrap();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        let key = run.state().run_key();
        let old = lock_pid(&mut publication.server, &key).await.unwrap();
        terminate_state_backend(&mut publication.server, &key).await;

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match lock_pid(&mut publication.server, &key).await {
                    Some(pid) if pid != old => break,
                    _ => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("the heartbeat must take the lock back");
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        run.close_keeping_slots().await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn dropped_run_removes_its_slots_and_record() {
        crate::logger();
        let name = "state_plain_drop";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_plain_drop_one"]).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        assert!(slot_count(&mut publication.server, name).await > 0);
        drop(run);

        tokio::time::timeout(Duration::from_secs(10), async {
            while resharding_rows(&mut publication.server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the row of a dropped run must be deleted");
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        let again = open_when_unlocked(
            || start(keyed(&source, name, true), 2),
            "the lock of a dropped run must be released",
        )
        .await;
        again.close_keeping_slots().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn dropped_run_keeps_a_slot_it_reused() {
        crate::logger();
        let name = "state_drop_keeps";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let owner = start(keyed(&source, name, true), 1).await.unwrap();
        prepare_replication(owner.state(), &CancellationToken::new())
            .await
            .unwrap();
        let created = slot_count(&mut publication.server, name).await;
        assert!(created > 0);
        owner.close_keeping_slots().await.unwrap();

        let reused = start(keyed(&source, name, true), 2).await.unwrap();
        prepare_replication(reused.state(), &CancellationToken::new())
            .await
            .unwrap();
        drop(reused);

        tokio::time::timeout(Duration::from_secs(10), async {
            while resharding_rows(&mut publication.server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the row of a dropped run must be deleted");
        assert_eq!(slot_count(&mut publication.server, name).await, created);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }
}
