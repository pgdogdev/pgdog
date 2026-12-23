use futures::future::try_join_all;
use futures::prelude::future::join_all;
use parking_lot::Mutex;
use pgdog_stats::{CommandKind, Databases, ReshardingDirection, ReshardingId, TaskId};
use std::{collections::HashMap, fmt::Display, sync::Arc, time::Duration};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::publisher::{Permanent, ReplicationSlot, ShardTables, Table, permanent_slot_name};
use super::run::copy;
use super::run::{
    ConfigSnapshot, FORMAT_VERSION, ReshardingCommand, ReshardingKey, ReshardingRecord,
    ReshardingStore, RecordCluster, RunMode, Stage, TaskOwner, existing_slots,
};
use super::subscriber::replication_origin::ReplicationOrigin;
use super::tables_sync::tables_sync;
use super::*;
use crate::backend::Error as BackendError;
use crate::backend::pool::{Address, LbRequest};
use crate::config::config;
use crate::tasks;
use crate::util::safe_timeout;
use crate::{backend::Cluster, util::random_string};

/// Everything a resharding run shares between its tasks: the two clusters it
/// moves data between and the publication state behind a lock.
#[derive(Debug, Clone)]
pub(crate) struct ReshardingState {
    /// Cluster the data is copied from.
    pub(crate) source: Cluster,
    /// Cluster the data is copied to.
    pub(crate) destination: Cluster,
    /// Name of the publication.
    pub(crate) publication: String,
    /// Publication state shared by every task of this run.
    inner: Arc<Mutex<ReshardingStateInner>>,
    /// Slot name actually used: the supplied one or a generated one.
    slot_name: String,
    mode: RunMode,
}

#[derive(Debug, Default)]
struct ReshardingStateInner {
    /// Shard -> Tables mapping.
    tables: ShardTables,
    /// Shard -> Replication slot mapping.
    slots: HashMap<usize, ReplicationSlot<Permanent>>,
    origins: Origins,
    direction: ReshardingDirection,
    run: Option<ActiveRun>,
}

#[derive(Debug)]
struct ActiveRun {
    store: Arc<ReshardingStore>,
    destination: Cluster,
    keep_on_stop: bool,
    record: ReshardingRecord,
}

type Slots = HashMap<usize, ReplicationSlot<Permanent>>;
type Origins = HashMap<usize, Vec<ReplicationOrigin>>;

impl ReshardingStateInner {
    /// Take every slot out of this state.
    fn take_slots(&mut self) -> Slots {
        std::mem::take(&mut self.slots)
    }

    /// Take the slots out that was created by this state.
    fn take_owned_slots(&mut self) -> Slots {
        let mut slots = self.take_slots();
        slots.retain(|_, slot| !slot.existing());

        slots
    }

    /// Take every origin out of this state.
    fn take_origins(&mut self) -> Origins {
        std::mem::take(&mut self.origins)
    }

    fn keeps_slots(&self) -> bool {
        self.run.as_ref().is_some_and(|run| run.keep_on_stop)
    }
}

impl Drop for ReshardingStateInner {
    fn drop(&mut self) {
        if self.keeps_slots() {
            return;
        }
        if self.slots.is_empty() && self.origins.is_empty() && self.run.is_none() {
            return;
        }
        let slots = self.take_owned_slots();
        let origins = self.take_origins();
        let run = self.run.take();
        tasks::spawn("resharding run cleanup", async move {
            if let Err(err) = close(run, slots, origins).await {
                warn!("resharding cleanup failed: {err}");
            }
        });
    }
}

#[bon::bon]
impl ReshardingState {
    #[builder(start_fn = builder, finish_fn = build)]
    pub(crate) fn init(
        source: &str,
        destination: &str,
        publication: &str,
        replication_slot: Option<String>,
        #[builder(default)] mode: RunMode,
    ) -> Result<Self, Error> {
        let slot_name = replication_slot
            .unwrap_or(format!("__pgdog_repl_{}", random_string(19).to_lowercase()));

        Ok(Self {
            source: databases().schema_owner(source)?,
            destination: databases().schema_owner(destination)?,
            publication: publication.to_owned(),
            inner: Arc::new(Mutex::new(ReshardingStateInner::default())),
            slot_name,
            mode,
        })
    }
}

impl ReshardingState {
    /// Reload source/dest clusters.
    pub(crate) fn reload(&mut self) -> Result<(), Error> {
        self.source = databases().schema_owner(&self.source.identifier().database)?;
        self.destination = databases().schema_owner(&self.destination.identifier().database)?;
        Ok(())
    }

    pub(crate) fn replication_slot(&self) -> &str {
        &self.slot_name
    }

    pub(crate) fn databases(&self) -> Databases {
        Databases {
            source: self.source.identifier().database.to_string(),
            destination: self.destination.identifier().database.to_string(),
        }
    }

    pub(crate) fn direction(&self) -> ReshardingDirection {
        self.inner.lock().direction
    }

    pub(crate) fn flip_direction(&self) {
        let mut inner = self.inner.lock();
        inner.direction = match inner.direction {
            ReshardingDirection::Forward => ReshardingDirection::Reverse,
            ReshardingDirection::Reverse => ReshardingDirection::Forward,
        };
    }

    pub(crate) fn tables(&self) -> ShardTables {
        self.inner.lock().tables.clone()
    }

    pub(crate) fn pop_tables(&self, shard: usize) -> Result<Vec<Table>, Error> {
        self.inner
            .lock()
            .tables
            .remove(&shard)
            .ok_or_else(|| Error::NoReplicationTables(shard))
    }

    pub(crate) fn set_tables(&self, tables: ShardTables) {
        self.inner.lock().tables = tables;
    }
    /// Synchronize tables for all shards from the source publication,
    /// carrying over the LSN of every table already known.
    pub(crate) async fn sync_tables(&self) -> Result<(), Error> {
        let mut tables = tables_sync(
            &self.source,
            self.source.sharded_tables(),
            &self.publication,
        )
        .await?;

        let mut inner = self.inner.lock();

        for (shard, tables) in &mut tables {
            for table in tables {
                let existing = inner
                    .tables
                    .get(shard)
                    .and_then(|tables| tables.iter().find(|t| table.key_ref() == t.key_ref()));
                if let Some(existing) = existing {
                    table.lsn = existing.lsn;
                }
            }
        }

        inner.tables = tables;

        Ok(())
    }

    pub(crate) fn slot(&self, shard: usize) -> Result<ReplicationSlot<Permanent>, Error> {
        self.inner
            .lock()
            .slots
            .get(&shard)
            .cloned()
            .ok_or_else(|| Error::NoReplicationSlot(shard))
    }

    pub(crate) fn origins(&self, shard: usize) -> Result<Vec<ReplicationOrigin>, Error> {
        self.inner
            .lock()
            .origins
            .get(&shard)
            .cloned()
            .ok_or_else(|| Error::NoReplicationOrigins(shard))
    }

    /// Create permanent slots for each shard of the source.
    ///
    /// N.B.: These are not synchronized across multiple shards.
    /// If you're doing a cross-shard transaction, parts of it can be lost.
    ///
    /// TODO: Add support for 2-phase commit.
    pub(crate) async fn create_slots(&self, cancel: &CancellationToken) -> Result<(), Error> {
        self.create_slots_on(&self.source, cancel).await
    }

    /// End the run, then create the slots a rollback would replicate from, on the destination.
    pub(crate) async fn prepare_reverse_replication(
        &self,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        if let Err(err) = Box::pin(self.close_run()).await {
            warn!(
                "resharding {}: forward slot cleanup failed, cutover continues: {err}; drop the remaining slots \"{}_<shard>\" on the source and origins \"__pgdog_origin_{}_<shard>\" on the destination manually",
                self.run_key(),
                self.slot_name,
                self.slot_name,
            );
        }
        self.create_slots_on(&self.destination, cancel).await
    }

    async fn create_slots_on(
        &self,
        cluster: &Cluster,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        if !self.inner.lock().slots.is_empty() {
            return Err(Error::SlotsAlreadyCreated(self.slot_name.clone()));
        }
        let (publication, slot_name) = (&self.publication, &self.slot_name);

        if cancel.is_cancelled() {
            return Err(Error::ReplicationAborted);
        }

        join_all(
            cluster
                .shards()
                .iter()
                .enumerate()
                .map(|(number, shard)| async move {
                    let addr = shard.primary(&LbRequest::default()).await?.addr().clone();

                    let slot = ReplicationSlot::new_permanent(
                        publication,
                        &addr,
                        Some(slot_name.clone()),
                        number,
                    );
                    self.inner.lock().slots.insert(number, slot.clone());
                    slot.reuse_or_create().await?;
                    Ok(())
                }),
        )
        .await
        .into_iter()
        .collect()
    }

    pub(crate) async fn create_origins(&self) -> Result<(), Error> {
        let slots: Vec<(usize, String)> = self
            .inner
            .lock()
            .slots
            .iter()
            .map(|(number, slot)| (*number, slot.name().to_owned()))
            .collect();

        for (number, origins) in self.origins_for(slots).await? {
            self.inner.lock().origins.insert(number, origins.clone());
            try_join_all(origins.iter().map(ReplicationOrigin::recreate)).await?;
        }

        Ok(())
    }

    async fn origins_for(&self, slots: Vec<(usize, String)>) -> Result<Origins, Error> {
        let mut addresses = vec![];
        for shard in self.destination.shards() {
            addresses.push(shard.primary(&LbRequest::default()).await?.addr().clone());
        }

        Ok(slots
            .into_iter()
            .map(|(number, slot_name)| {
                let origins = addresses
                    .iter()
                    .enumerate()
                    .map(|(shard, address)| {
                        ReplicationOrigin::builder()
                            .name(&slot_name)
                            .address(address)
                            .shard(shard)
                            .build()
                    })
                    .collect();
                (number, origins)
            })
            .collect())
    }

    pub(crate) fn has_origins(&self) -> bool {
        let inner = self.inner.lock();
        inner
            .slots
            .keys()
            .all(|number| inner.origins.contains_key(number))
    }

    /// Remove every slot this state holds, and its origins.
    pub(crate) async fn drop_slots(&self) -> Result<(), Error> {
        let (slots, origins) = {
            let mut inner = self.inner.lock();
            (inner.take_slots(), inner.take_origins())
        };
        remove_objects(slots, origins).await
    }

    pub(crate) fn cleanup_on_cancel(&self) -> bool {
        self.mode.cleanup_on_cancel()
    }

    pub(crate) async fn resume_or_start_run(
        &mut self,
        command: ReshardingCommand,
        slot: Option<&str>,
    ) -> Result<(), Error> {
        let resume = self.mode == RunMode::Resume;
        let StoredRunRecord { store, record, .. } = if resume {
            Box::pin(self.resume_run(command, slot)).await?
        } else {
            Box::pin(self.start_new_run(command)).await?
        };
        let key = store.key();
        info!(
            "resharding {key}: {} (stage {})",
            if resume { "resumed" } else { "started" },
            record.stage,
        );
        run::scan::check_other_runs(store.address(), key).await;

        self.slot_name = record.slot_name.clone();
        self.inner.lock().run = Some(ActiveRun {
            store: Arc::new(store),
            destination: self.destination.clone(),
            keep_on_stop: !self.mode.cleanup_on_cancel(),
            record,
        });
        Ok(())
    }

    pub(crate) async fn claim_run(&self, task_id: TaskId) -> Result<(), Error> {
        let (store, id) = match &self.inner.lock().run {
            Some(run) if run.record.owner.task_id == Some(task_id) => return Ok(()),
            Some(run) => (Arc::clone(&run.store), run.record.id),
            None => return Err(Error::NoResharding(self.run_key().to_string())),
        };
        store.set_task(id, task_id).await?;
        store.start_heartbeat(task_id);
        if let Some(run) = &mut self.inner.lock().run {
            run.record.owner.task_id = Some(task_id);
        }
        Ok(())
    }

    pub(crate) fn run_id(&self) -> Option<ReshardingId> {
        self.inner.lock().run.as_ref().map(|run| run.record.id)
    }

    pub(crate) fn resumed(&self) -> bool {
        self.mode == RunMode::Resume
    }

    async fn start_new_run(&self, command: ReshardingCommand) -> Result<StoredRunRecord, Error> {
        if let Some(stored) = self.locate_run_record().await? {
            unlock(&stored.store).await;
            return Err(Error::ReshardingExists {
                key: stored.record.key.to_string(),
                stage: stored.record.stage.to_string(),
            });
        }
        let store = ReshardingStore::open(&self.state_address().await?, self.run_key()).await?;
        let record = unlock_on_error(&store, async {
            let key = store.key();
            let existing = existing_slots(&self.source, &self.publication, &self.slot_name)
                .await?
                .len();
            if existing != 0 && existing != self.source.shards().len() {
                return Err(Error::ReshardingSlotsPartial(self.slot_name.clone()));
            }
            let record = ReshardingRecord {
                id: ReshardingId::generate(),
                key: key.clone(),
                command,
                slot_name: self.slot_name.clone(),
                stage: Stage::Initializing,
                config: self.config_snapshot()?,
                owner: TaskOwner::current(),
                format_version: FORMAT_VERSION,
                started_at: std::time::SystemTime::now(),
                resumed_at: None,
            };
            store.insert(&record).await?;
            Ok(record)
        })
        .await?;
        Ok(StoredRunRecord {
            cluster: RecordCluster::Destination,
            store,
            record,
        })
    }

    async fn resume_run(
        &self,
        command: ReshardingCommand,
        slot: Option<&str>,
    ) -> Result<StoredRunRecord, Error> {
        let key = self.run_key();
        let mut stored = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(key.to_string()))?;
        let store = &stored.store;
        let record = &mut stored.record;
        unlock_on_error(store, async {
            record.validate_resume(
                stored.cluster,
                command,
                slot.unwrap_or(&record.slot_name),
                &self.config_snapshot()?,
            )?;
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
            let (slots, origins) = futures::try_join!(slots, origins)?;
            // make sure we finish all the prepared transactions from previous runs
            copy::finish_prepared_transactions(&self.destination, record.id).await?;
            let owner = TaskOwner::current();
            let resumed_at = std::time::SystemTime::now();
            store.resume(record.id, &owner, resumed_at).await?;
            record.owner = owner;
            record.resumed_at = Some(resumed_at);
            let mut inner = self.inner.lock();
            inner.slots = slots;
            inner.origins = origins;
            drop(inner);
            Ok(())
        })
        .await?;
        Ok(stored)
    }

    async fn load_slots(&self, slot_name: &str) -> Result<Slots, Error> {
        try_join_all(
            self.source
                .shards()
                .iter()
                .enumerate()
                .map(|(number, shard)| async move {
                    let addr = shard.primary(&LbRequest::default()).await?.addr().clone();
                    let slot = ReplicationSlot::new_permanent(
                        &self.publication,
                        &addr,
                        Some(slot_name.to_owned()),
                        number,
                    );
                    slot.verify_exists().await?;
                    Ok::<_, Error>((number, slot))
                }),
        )
        .await
        .map(Slots::from_iter)
    }

    async fn load_origins(&self, slot_name: &str) -> Result<Origins, Error> {
        let names = (0..self.source.shards().len())
            .map(|number| (number, permanent_slot_name(slot_name, number)))
            .collect();
        let origins = self.origins_for(names).await?;
        try_join_all(
            origins
                .values()
                .flatten()
                .map(ReplicationOrigin::verify_exists),
        )
        .await?;
        Ok(origins)
    }

    fn config_snapshot(&self) -> Result<ConfigSnapshot, Error> {
        ConfigSnapshot::capture(&self.source, &self.destination, &config().config)
    }

    pub(crate) fn has_run(&self) -> bool {
        self.inner.lock().run.is_some()
    }

    pub(crate) fn has_slots(&self) -> bool {
        !self.inner.lock().slots.is_empty()
    }

    pub(crate) fn record(&self) -> Result<ReshardingRecord, Error> {
        match &self.inner.lock().run {
            Some(run) => Ok(run.record.clone()),
            None => Err(Error::NoResharding(self.run_key().to_string())),
        }
    }

    pub(crate) async fn set_stage(&self, stage: Stage) -> Result<(), Error> {
        let (store, id) = match &self.inner.lock().run {
            Some(run) if stage > run.record.stage => (Arc::clone(&run.store), run.record.id),
            _ => return Ok(()),
        };
        store.set_stage(id, stage).await?;
        if let Some(run) = self.inner.lock().run.as_mut() {
            run.record.stage = stage;
        }
        Ok(())
    }

    /// Stop/pause the run. All the data and slots are preserved if it
    /// a keep_slots run, and cleaned otherwise.
    pub(crate) async fn stop_run(&self) -> Result<(), Error> {
        let paused = {
            let mut inner = self.inner.lock();
            if inner.keeps_slots() {
                inner.take_slots();
                inner.take_origins();
                inner.run.take()
            } else {
                inner.slots.retain(|_, slot| !slot.existing());
                None
            }
        };
        let Some(ActiveRun { store, .. }) = paused else {
            return self.close_run().await;
        };
        unlock(&store).await;
        info!(
            "resharding {} paused, replication slots and origins kept",
            store.key()
        );
        Ok(())
    }

    /// Forget the slots without removing them from the source, so a later
    /// run can use them.
    pub(crate) fn forget_slots(&self) {
        self.inner.lock().take_slots();
    }

    /// Clean up the table copy, drop the slots and origins, then delete the
    /// record and release the lock.
    pub(crate) async fn close_run(&self) -> Result<(), Error> {
        let (slots, origins, run) = {
            let mut inner = self.inner.lock();
            (inner.take_slots(), inner.take_origins(), inner.run.take())
        };
        close(run, slots, origins).await
    }

    pub(crate) fn run_key(&self) -> ReshardingKey {
        ReshardingKey::new(self.databases(), &self.publication)
    }

    async fn state_address(&self) -> Result<Address, Error> {
        run::state_address(&self.destination).await
    }

    /// Find the record of this run on shard 0 of the destination and of the source,
    /// and hold its lock.
    async fn locate_run_record(&self) -> Result<Option<StoredRunRecord>, Error> {
        let key = self.run_key();
        let destination = lock_run_record(&self.destination, &key, RecordCluster::Destination);
        if self.source.identifier() == self.destination.identifier() {
            return destination.await;
        }
        let source = lock_run_record(&self.source, &key, RecordCluster::Source);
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
        slot: Option<&str>,
    ) -> Result<ReshardingRecord, Error> {
        let stored = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(self.run_key().to_string()))?;
        unlock(&stored.store).await;
        stored.record.matches(command, slot)?;
        Ok(stored.record)
    }

    /// Force remove data about the run - entry in tables, slots etc.
    pub(crate) async fn abort_run(
        &self,
        command: CommandKind,
        slot: Option<&str>,
    ) -> Result<ReshardingRecord, Error> {
        let key = self.run_key();
        let StoredRunRecord {
            cluster,
            store,
            record,
        } = self
            .locate_run_record()
            .await?
            .ok_or_else(|| Error::NoResharding(key.to_string()))?;
        let record_cluster = match cluster {
            RecordCluster::Destination => &self.destination,
            RecordCluster::Source => &self.source,
        };
        let result = async {
            record.matches(command, slot)?;
            copy::clean_up(record_cluster, record.id).await?;
            let slots = existing_slots(&self.source, &self.publication, &record.slot_name).await?;
            let names = (0..self.source.shards().len())
                .map(|number| (number, permanent_slot_name(&record.slot_name, number)))
                .collect();
            let origins = self.origins_for(names).await?;
            remove_objects(slots, origins).await?;
            store.delete(record.id).await?;
            Ok(record)
        }
        .await;
        unlock(&store).await;
        result
    }
}

/// The record of a run, the cluster that holds it, and the store that holds its lock.
struct StoredRunRecord {
    cluster: RecordCluster,
    store: ReshardingStore,
    record: ReshardingRecord,
}

async fn lock_run_record(
    cluster: &Cluster,
    key: &ReshardingKey,
    record_cluster: RecordCluster,
) -> Result<Option<StoredRunRecord>, Error> {
    let store = ReshardingStore::open(&run::state_address(cluster).await?, key.clone()).await?;
    let Some(record) = store.load().await? else {
        unlock(&store).await;
        return Ok(None);
    };
    Ok(Some(StoredRunRecord {
        cluster: record_cluster,
        store,
        record,
    }))
}

async fn unlock(store: &ReshardingStore) {
    if let Err(err) = store.unlock().await {
        warn!(
            "resharding {}: failed to release the lock: {err}",
            store.key()
        );
    }
}

async fn unlock_on_error<T>(
    store: &ReshardingStore,
    open: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let result = open.await;
    if let Err(err) = &result {
        warn!("resharding {}: refused to start: {err}", store.key());
        unlock(store).await;
    }
    result
}

async fn remove_objects(slots: Slots, origins: Origins) -> Result<(), Error> {
    let slots = remove_slots(slots);
    let origins = remove_origins(origins);
    slots.await?.and(origins.await?)
}

/// Clean up the table copy, drop the slots and origins, then the run's row, and release its lock.
async fn close(run: Option<ActiveRun>, slots: Slots, origins: Origins) -> Result<(), Error> {
    let result = async {
        // A run at initializing has no copy to clean up.
        if let Some(run) = run
            .as_ref()
            .filter(|run| run.record.stage > Stage::Initializing)
        {
            copy::clean_up(&run.destination, run.record.id).await?;
        }
        remove_objects(slots, origins).await?;
        if let Some(run) = &run {
            run.store.delete(run.record.id).await?;
        }
        Ok(())
    }
    .await;
    if let Some(run) = run {
        unlock(&run.store).await;
    }
    result
}

fn remove_slots(slots: Slots) -> JoinHandle<Result<(), Error>> {
    tasks::spawn("replication slot cleanup", async move {
        let timeout =
            Duration::from_millis(config().config.resharding.replication_slot_drop_timeout);
        let removals = slots.into_values().map(|slot| async move {
            let slot_name = slot.name().to_owned();
            match safe_timeout(timeout, slot.drop_slot()).await {
                Ok(Err(Error::Backend(BackendError::ExecutionError(error))))
                    if error.code == "42704" =>
                {
                    warn!("replication slot \"{slot_name}\" was already gone");
                    Ok(())
                }
                Ok(result) => result,
                Err(_) => Err(Error::SlotDropTimeout(slot_name)),
            }
        });

        let result: Result<Vec<_>, _> = join_all(removals).await.into_iter().collect();
        if let Err(err) = &result {
            warn!("failed to drop replication slots: {err}");
        }

        result.map(|_| ())
    })
}

fn remove_origins(origins: Origins) -> JoinHandle<Result<(), Error>> {
    tasks::spawn("replication origin cleanup", async move {
        let removals = origins
            .into_values()
            .flatten()
            .map(|origin| async move { origin.drop_origin().await });

        let result: Result<Vec<_>, _> = join_all(removals).await.into_iter().collect();
        if let Err(err) = &result {
            warn!("failed to drop replication origins: {err}");
        }

        result.map(|_| ())
    })
}

impl Display for ReshardingState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} -> {}",
            self.source.identifier().database,
            self.destination.identifier().database
        )
    }
}

#[cfg(test)]
mod test {
    use super::super::publisher::test::{setup_publication, setup_publication_tables};
    use super::super::run::{ReplicateOptions, ReshardOptions};
    use super::super::run::replication::prepare_replication;
    use super::*;
    use crate::backend::Server;
    use crate::config::config;
    use pgdog_stats::TaskId;

    async fn slot_count(server: &mut Server, name: &str) -> i64 {
        server
            .fetch_one::<i64>(format!(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE '{name}%'"
            ))
            .await
            .unwrap()
            .unwrap()
    }

    async fn wait_until_removed(server: &mut Server, name: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while slot_count(server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn inner_with_slots(source: &Cluster, slot_name: &str) -> ReshardingStateInner {
        let mut inner = ReshardingStateInner::default();

        for (number, shard) in source.shards().iter().enumerate() {
            let addr = shard
                .primary(&LbRequest::default())
                .await
                .unwrap()
                .addr()
                .clone();
            let slot = ReplicationSlot::new_permanent(
                "publication_test",
                &addr,
                Some(slot_name.to_owned()),
                number,
            );

            slot.reuse_or_create().await.unwrap();

            inner.slots.insert(number, slot);
        }

        inner
    }

    fn state_for(source: &Cluster, slot_name: &str) -> ReshardingState {
        state_with_publication(source, slot_name, "publication_test")
    }

    fn state_with_publication(
        source: &Cluster,
        slot_name: &str,
        publication: &str,
    ) -> ReshardingState {
        ReshardingState {
            source: source.clone(),
            destination: source.clone(),
            publication: publication.into(),
            inner: Arc::new(Mutex::new(ReshardingStateInner::default())),
            slot_name: slot_name.to_owned(),
            mode: RunMode::default(),
        }
    }

    #[tokio::test]
    async fn create_slots_aborts_on_cancelled_token() {
        crate::logger();
        let mut publication = setup_publication().await;
        let source = Cluster::new_test(&config());
        source.launch();

        let cancel = CancellationToken::new();
        cancel.cancel();

        let state = state_for(&source, "cancelled_token_slot");
        let result = state.create_slots(&cancel).await;

        assert!(
            matches!(result, Err(Error::ReplicationAborted)),
            "slot creation must abort on a cancelled token; got: {result:?}"
        );
        assert_eq!(
            slot_count(&mut publication.server, "cancelled_token_slot").await,
            0
        );

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn prepare_replication_creates_a_missing_named_slot() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "prepare_named_slot";
        let source = Cluster::new_test(&config());
        source.launch();

        let state = state_for(&source, name);
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();

        assert!(slot_count(&mut publication.server, name).await > 0);

        state.drop_slots().await.unwrap();
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
    }

    async fn origin_count(server: &mut Server, name: &str) -> i64 {
        server
            .fetch_one::<i64>(format!(
                "SELECT count(*) FROM pg_replication_origin WHERE roname LIKE '__pgdog_origin_{name}%'"
            ))
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn prepare_creates_origins_dropped_with_slots() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_origins_drop";
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len();

        let state = state_for(&source, name);
        state.create_slots(&CancellationToken::new()).await.unwrap();
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(state.origins(0).unwrap().len(), shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            (shards * shards) as i64
        );

        state.drop_slots().await.unwrap();
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn close_run_keeping_slots_drops_origins() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_origins_detach";
        let source = Cluster::new_test(&config());
        source.launch();

        let state = state_for(&source, name);
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        assert!(origin_count(&mut publication.server, name).await > 0);
        let slots = slot_count(&mut publication.server, name).await;
        assert!(slots > 0);

        state.forget_slots();

        state.close_run().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while origin_count(&mut publication.server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, slots);

        publication
            .server
            .execute(format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '{name}%'"
            ))
            .await
            .unwrap();
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn dropping_state_removes_slots_it_created() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_drop_removes";
        let source = Cluster::new_test(&config());
        source.launch();

        let inner = inner_with_slots(&source, name).await;
        assert!(slot_count(&mut publication.server, name).await > 0);

        drop(inner);
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn dropping_state_keeps_a_slot_it_reused() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_drop_keeps";
        let source = Cluster::new_test(&config());
        source.launch();

        let owner = inner_with_slots(&source, name).await;
        let created = slot_count(&mut publication.server, name).await;
        assert!(created > 0);

        let reused = inner_with_slots(&source, name).await;
        drop(reused);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(slot_count(&mut publication.server, name).await, created);

        drop(owner);
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn take_owned_slots_keeps_a_slot_it_reused() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_cleanup_keeps";
        let source = Cluster::new_test(&config());
        source.launch();

        let owner = inner_with_slots(&source, name).await;
        let created = slot_count(&mut publication.server, name).await;
        assert!(created > 0);

        let mut reused = inner_with_slots(&source, name).await;
        assert!(reused.take_owned_slots().is_empty());
        assert_eq!(slot_count(&mut publication.server, name).await, created);

        drop(owner);
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
    }

    async fn resharding_rows(server: &mut Server, name: &str) -> i64 {
        server
            .fetch_one::<i64>(format!(
                "SELECT count(*) FROM pgdog.resharding WHERE slot_name = '{name}'"
            ))
            .await
            .unwrap()
            .unwrap()
    }

    async fn remove_resumable(server: &mut Server, name: &str) {
        server
            .execute(format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '{name}%'"
            ))
            .await
            .unwrap();
        server
            .execute(format!(
                "SELECT pg_replication_origin_drop(roname) FROM pg_replication_origin WHERE roname LIKE '__pgdog_origin_{name}%'"
            ))
            .await
            .unwrap();
        server
            .execute(format!(
                "DO $$ BEGIN IF to_regclass('pgdog.resharding') IS NOT NULL THEN \
                DELETE FROM pgdog.resharding WHERE slot_name = '{name}'; END IF; END $$"
            ))
            .await
            .unwrap();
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

        let mut state = state_for(&source, name);
        state.mode = RunMode::Run {
            cleanup_on_cancel: false,
        };
        start(&state, 1).await.unwrap();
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
        state.stop_run().await.unwrap();
        assert!(!state.keeps_slots());
        assert!(!state.has_run());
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

    const REPLICATE: ReshardingCommand =
        ReshardingCommand::Replicate(ReplicateOptions { auto_cutover: false });

    fn keyed_state(source: &Cluster, name: &str, cleanup_on_cancel: bool) -> ReshardingState {
        let mut state = state_with_publication(source, name, &format!("{name}_pub"));
        state.mode = RunMode::Run { cleanup_on_cancel };
        state
    }

    impl ReshardingState {
        fn keeps_slots(&self) -> bool {
            self.inner.lock().keeps_slots()
        }
    }

    fn assert_paused_state_is_empty(state: &ReshardingState) {
        let inner = state.inner.lock();
        assert!(inner.slots.is_empty());
        assert!(inner.origins.is_empty());
        assert!(inner.run.is_none());
    }

    async fn terminate_state_backend(server: &mut Server, key: &ReshardingKey) {
        let killed: Option<String> = server
            .fetch_one(format!(
                "SELECT pg_terminate_backend(pid)::text FROM pg_locks \
                 WHERE locktype = 'advisory' AND objsubid = 2 \
                 AND objid = (hashtext('{}')::bigint & 4294967295)::oid",
                lock_name(key)
            ))
            .await
            .unwrap();
        assert_eq!(killed.as_deref(), Some("true"));
    }

    fn lock_name(key: &ReshardingKey) -> String {
        format!(
            "{}/{}/{}",
            key.databases.source, key.databases.destination, key.publication
        )
    }

    async fn start(state: &ReshardingState, task_id: u64) -> Result<(), Error> {
        let mut state = state.clone();
        state.resume_or_start_run(REPLICATE, None).await?;
        state.claim_run(TaskId::new(task_id)).await
    }

    async fn resume(
        state: &ReshardingState,
        command: ReshardingCommand,
        task_id: u64,
    ) -> Result<(), Error> {
        let mut checked = state.clone();
        checked.mode = RunMode::Resume;
        let slot = checked.slot_name.clone();
        checked.resume_or_start_run(command, Some(&slot)).await?;
        checked.claim_run(TaskId::new(task_id)).await
    }

    async fn recreate_keyed_publication(server: &mut Server, name: &str, create: bool) {
        server
            .execute(format!("DROP PUBLICATION IF EXISTS {name}_pub"))
            .await
            .unwrap();
        if create {
            server
                .execute(format!(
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        terminate_state_backend(&mut publication.server, &state.run_key()).await;

        state.close_run().await.unwrap();
        assert!(!state.keeps_slots());
        assert!(!state.has_run());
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

        let state = keyed_state(&source, name, true);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        publication
            .server
            .execute(format!("SELECT pg_drop_replication_slot('{name}_0')"))
            .await
            .unwrap();

        state.stop_run().await.unwrap();

        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        recreate_keyed_publication(&mut publication.server, name, false).await;
        source.shutdown();
        publication.cleanup().await;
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

        let paused = keyed_state(&source, paused_name, false);
        start(&paused, 1).await.unwrap();
        paused
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        paused.set_stage(Stage::Replication).await.unwrap();
        paused.stop_run().await.unwrap();

        let other = keyed_state(&source, new_name, false);
        start(&other, 3).await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, new_name).await, 1);
        other.create_slots(&CancellationToken::new()).await.unwrap();
        assert_eq!(
            resharding_rows(&mut publication.server, paused_name).await,
            1
        );
        assert_eq!(resharding_rows(&mut publication.server, new_name).await, 1);
        other.forget_slots();
        other.close_run().await.unwrap();

        for name in [paused_name, new_name] {
            remove_resumable(&mut publication.server, name).await;
        }
        source.shutdown();
        publication.cleanup().await;
    }

    async fn pause_after_replication(state: &ReshardingState) {
        start(state, 1).await.unwrap();
        prepare_replication(state, &CancellationToken::new())
            .await
            .unwrap();
        state.stop_run().await.unwrap();
    }

    async fn abort(state: &ReshardingState) -> ReshardingRecord {
        state
            .abort_run(CommandKind::Replicate, Some(state.replication_slot()))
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        for locked in [
            state
                .stopped_run_record(CommandKind::Replicate, None)
                .await
                .map(drop),
            state
                .abort_run(CommandKind::Replicate, None)
                .await
                .map(drop),
        ] {
            assert!(
                matches!(locked, Err(Error::ReshardingLocked { .. })),
                "{locked:?}"
            );
        }
        state.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);

        for (command, slot) in [
            (CommandKind::Reshard, None),
            (CommandKind::Replicate, Some("other")),
        ] {
            let mismatch = state.abort_run(command, slot).await.map(drop);
            assert!(
                matches!(mismatch, Err(Error::RecordMismatch(_))),
                "{mismatch:?}"
            );
        }
        state
            .stopped_run_record(CommandKind::Replicate, None)
            .await
            .unwrap();

        abort(&state).await;
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        assert!(matches!(
            state.stopped_run_record(CommandKind::Replicate, None).await,
            Err(Error::NoResharding(_))
        ));

        let owner = keyed_state(&source, name, true);
        owner.create_slots(&CancellationToken::new()).await.unwrap();
        owner.forget_slots();
        owner.close_run().await.unwrap();

        let state = keyed_state(&source, name, false);
        pause_after_replication(&state).await;
        abort(&state).await;
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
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
        let state = keyed_state(&source, name, false);

        start(&state, 1).await.unwrap();
        state.create_slots(&CancellationToken::new()).await.unwrap();
        state.set_stage(Stage::Replication).await.unwrap();

        let parallel = start(&keyed_state(&source, name, false), 2).await;
        assert!(
            matches!(parallel, Err(Error::ReshardingLocked { .. })),
            "{parallel:?}"
        );

        state.stop_run().await.unwrap();
        let unfinished = start(&keyed_state(&source, name, false), 3).await;
        assert!(
            matches!(unfinished, Err(Error::ReshardingExists { .. })),
            "{unfinished:?}"
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn dropped_plain_run_removes_its_record() {
        crate::logger();
        let name = "state_plain_drop";
        let mut publication =
            setup_publication_tables(&format!("{name}_pub"), &["state_plain_drop_one"]).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let state = keyed_state(&source, name, true);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        assert!(slot_count(&mut publication.server, name).await > 0);
        drop(state);

        tokio::time::timeout(Duration::from_secs(10), async {
            while resharding_rows(&mut publication.server, name).await != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the row of a dropped run must be deleted");
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        let again = keyed_state(&source, name, true);
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Err(Error::ReshardingLocked { .. }) = start(&again, 2).await {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the lock of a dropped run must be released");
        assert!(again.has_run());
        again.forget_slots();
        again.close_run().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    async fn stored_stage(server: &mut Server, name: &str) -> String {
        server
            .fetch_one::<String>(format!(
                "SELECT stage FROM pgdog.resharding WHERE slot_name = '{name}'"
            ))
            .await
            .unwrap()
            .expect("one row")
    }

    #[tokio::test]
    async fn stored_stage_moves_only_forward() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_stage_forward";
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let mut state = keyed_state(&source, name, true);
        state.resume_or_start_run(RESHARD, None).await.unwrap();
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
            state.set_stage(write).await.unwrap();
            assert_eq!(
                stored_stage(&mut publication.server, name).await,
                stored.to_string(),
                "after writing {write}"
            );
        }
        state.close_run().await.unwrap();

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    const RESHARD: ReshardingCommand = ReshardingCommand::Reshard(ReshardOptions {
        skip_schema_sync: false,
        replicate_only: false,
        sync_only: false,
        auto_cutover: false,
        tables_only: false,
    });

    async fn origin_progress(server: &mut Server, origin: &str) -> String {
        server
            .fetch_one::<String>(format!(
                "SELECT pg_replication_origin_progress('{origin}', false)::text"
            ))
            .await
            .unwrap()
            .expect("one row")
    }

    #[tokio::test]
    async fn resume_needs_a_matching_record() {
        crate::logger();
        let name = "state_resume_match";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;

        let missing = resume(&keyed_state(&source, name, false), REPLICATE, 1).await;
        assert!(
            matches!(missing, Err(Error::NoResharding(_))),
            "{missing:?}"
        );

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        state.stop_run().await.unwrap();

        let other_command = resume(
            &keyed_state(&source, name, false),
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

        let mut other_slot = keyed_state(&source, name, false);
        other_slot.slot_name = "other".into();
        let other_slot = resume(&other_slot, REPLICATE, 3).await;
        assert!(
            matches!(
                other_slot,
                Err(Error::RecordMismatch(RecordMismatch::Slot { .. }))
            ),
            "{other_slot:?}"
        );

        let resumed = keyed_state(&source, name, false);
        resume(&resumed, REPLICATE, 7).await.unwrap();
        let owner: Option<i64> = publication
            .server
            .fetch_one(format!(
                "SELECT task_id FROM pgdog.resharding \
                 WHERE slot_name = '{name}' AND resumed_at IS NOT NULL"
            ))
            .await
            .unwrap();
        assert_eq!(owner, Some(7));
        resumed.forget_slots();
        resumed.close_run().await.unwrap();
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        state.stop_run().await.unwrap();

        let mut wrong_slot = keyed_state(&source, name, false);
        wrong_slot.mode = RunMode::Resume;
        let mismatch = wrong_slot
            .resume_or_start_run(REPLICATE, Some("other"))
            .await;
        assert!(
            matches!(
                mismatch,
                Err(Error::RecordMismatch(RecordMismatch::Slot { .. }))
            ),
            "{mismatch:?}"
        );
        assert!(!wrong_slot.has_run());

        let mut checked = keyed_state(&source, name, false);
        checked.slot_name = "other".into();
        checked.mode = RunMode::Resume;
        checked.resume_or_start_run(REPLICATE, None).await.unwrap();
        assert_eq!(checked.replication_slot(), name);
        assert!(checked.has_run());
        checked.stop_run().await.unwrap();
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        state.stop_run().await.unwrap();

        let resumed = keyed_state(&source, name, false);
        resume(&resumed, REPLICATE, 2).await.unwrap();
        for number in 0..source.shards().len() {
            assert_eq!(
                resumed.origins(number).unwrap().len(),
                source.shards().len()
            );
        }
        prepare_replication(&resumed, &cancel).await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        resumed.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        publication
            .server
            .execute(format!("SELECT pg_drop_replication_slot('{name}_0')"))
            .await
            .unwrap();
        for task_id in [3, 4] {
            let resumed = keyed_state(&source, name, false);
            let missing_slot = resume(&resumed, REPLICATE, task_id).await;
            assert!(
                matches!(missing_slot, Err(Error::MissingReplicationSlot(_))),
                "{missing_slot:?}"
            );
            assert!(!resumed.has_run());
            assert_paused_state_is_empty(&resumed);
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        state.stop_run().await.unwrap();
        publication
            .server
            .execute(format!(
                "SELECT pg_replication_origin_advance('{kept}', '0/2000')"
            ))
            .await
            .unwrap();

        let resumed = keyed_state(&source, name, false);
        resume(&resumed, REPLICATE, 2).await.unwrap();
        assert_eq!(
            origin_progress(&mut publication.server, &kept).await,
            "0/2000"
        );
        resumed.stop_run().await.unwrap();

        publication
            .server
            .execute(format!("SELECT pg_replication_origin_drop('{lost}')"))
            .await
            .unwrap();
        for task_id in [3, 4] {
            let refused = keyed_state(&source, name, false);
            let missing_origin = resume(&refused, REPLICATE, task_id).await;
            assert!(
                matches!(missing_origin, Err(Error::MissingReplicationOrigin(_))),
                "{missing_origin:?}"
            );
            assert!(!refused.has_run());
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

    async fn keyed_publication(name: &str) -> super::super::publisher::test::PublicationTest {
        setup_publication_tables(&format!("{name}_pub"), &[&format!("{name}_one")]).await
    }

    async fn wait_for_lock(server: &mut Server, key: &ReshardingKey) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let locked: Option<String> = server
                    .fetch_one(format!(
                        "SELECT pg_try_advisory_lock(hashtext('pgdog.resharding'), hashtext('{}'))::text",
                        lock_name(key)
                    ))
                    .await
                    .unwrap();
                if locked.as_deref() == Some("true") {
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
            .execute(format!(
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

        let state = keyed_state(&source, name, true);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        terminate_state_backend(&mut publication.server, &state.run_key()).await;

        state.stop_run().await.unwrap();
        assert!(!state.has_run());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let again = keyed_state(&source, name, true);
        start(&again, 2).await.unwrap();
        again.forget_slots();
        again.close_run().await.unwrap();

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

        let state = keyed_state(&source, name, true);
        let key = state.run_key();
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        terminate_state_backend(&mut publication.server, &key).await;
        wait_for_lock(&mut publication.server, &key).await;

        let cancelled = state.stop_run().await;
        assert!(
            matches!(cancelled, Err(Error::ReshardingLocked { .. })),
            "{cancelled:?}"
        );
        assert!(!state.has_run());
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();

        state.close_run().await.unwrap();
        assert!(!state.keeps_slots());
        assert_paused_state_is_empty(&state);
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let again = keyed_state(&source, name, false);
        start(&again, 2).await.unwrap();
        again.forget_slots();
        again.close_run().await.unwrap();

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

        let owner = keyed_state(&source, name, true);
        owner.create_slots(&cancel).await.unwrap();
        owner.forget_slots();
        owner.close_run().await.unwrap();

        let fresh = keyed_state(&source, name, true);
        start(&fresh, 1).await.unwrap();
        prepare_replication(&fresh, &cancel).await.unwrap();
        assert!(fresh.inner.lock().take_owned_slots().is_empty());
        fresh.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let paused = keyed_state(&source, name, false);
        start(&paused, 2).await.unwrap();
        prepare_replication(&paused, &cancel).await.unwrap();
        paused.stop_run().await.unwrap();

        let resumed = keyed_state(&source, name, true);
        resume(&resumed, REPLICATE, 3).await.unwrap();
        prepare_replication(&resumed, &cancel).await.unwrap();
        resumed.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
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
            .execute(format!(
                "SELECT pg_create_logical_replication_slot('{name}_0', 'pgoutput')"
            ))
            .await
            .unwrap();

        for task_id in [1, 2] {
            let refused = start(&keyed_state(&source, name, true), task_id).await;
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        drop(state);

        let resumed = keyed_state(&source, name, false);
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Err(Error::ReshardingLocked { .. }) = resume(&resumed, REPLICATE, 2).await {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the lock of a crashed run must be released");
        assert!(resumed.has_run());
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            shards * shards
        );
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        prepare_replication(&resumed, &cancel).await.unwrap();
        resumed.stop_run().await.unwrap();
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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &CancellationToken::new())
            .await
            .unwrap();
        state.stop_run().await.unwrap();

        let resumed = keyed_state(&source, name, false);
        resume(&resumed, REPLICATE, 2).await.unwrap();
        assert_eq!(resumed.record().unwrap().stage, Stage::Replication);
        resumed.forget_slots();
        resumed.close_run().await.unwrap();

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

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        state.create_slots(&CancellationToken::new()).await.unwrap();
        assert!(state.keeps_slots());
        state.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        state.abort_run(CommandKind::Replicate, None).await.unwrap();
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

        let state = keyed_state(&source, name, true);
        start(&state, 1).await.unwrap();
        assert!(state.has_run());
        state.create_slots(&CancellationToken::new()).await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert!(!state.keeps_slots());
        state.stop_run().await.unwrap();
        assert!(!state.has_run());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        let dropped = keyed_state(&source, name, true);
        start(&dropped, 2).await.unwrap();
        drop(dropped);

        let again = keyed_state(&source, name, true);
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Err(Error::ReshardingLocked { .. }) = start(&again, 3).await {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the lock of a dropped run must be released");
        assert!(again.has_run());
        assert_eq!(slot_count(&mut publication.server, name).await, 0);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);
        again.forget_slots();
        again.close_run().await.unwrap();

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

        let mut state = keyed_state(&source, name, false);
        state.resume_or_start_run(RESHARD, None).await.unwrap();
        state.create_slots(&CancellationToken::new()).await.unwrap();
        state.set_stage(Stage::CopyTables).await.unwrap();
        state.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        let resumed = keyed_state(&source, name, false);
        resume(&resumed, RESHARD, 2).await.unwrap();
        assert!(resumed.has_run());
        assert!(resumed.has_slots());
        assert!(resumed.inner.lock().origins.is_empty());
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::CopyTables.to_string()
        );
        resumed.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        state.abort_run(CommandKind::Reshard, None).await.unwrap();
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

        let state = keyed_state(&source, name, false);
        let StoredRunRecord { store, .. } = state
            .start_new_run(RESHARD)
            .await
            .unwrap();
        unlock(&store).await;
        publication
            .server
            .execute(format!(
                "SELECT pg_create_logical_replication_slot('{name}_0', 'pgoutput')"
            ))
            .await
            .unwrap();
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            Stage::Initializing.to_string()
        );

        let mut resumed = keyed_state(&source, name, false);
        resumed.mode = RunMode::Resume;
        resume(&resumed, RESHARD, 2).await.unwrap();
        assert!(resumed.has_run());
        assert!(!resumed.has_slots());
        resumed
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert!(resumed.keeps_slots());
        resumed.stop_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        state.abort_run(CommandKind::Reshard, None).await.unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn cutover_ends_the_run() {
        crate::logger();
        let name = "state_cutover";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let state = keyed_state(&source, name, false);
        start(&state, 1).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        state.prepare_reverse_replication(&cancel).await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            shards * shards
        );
        assert!(!state.keeps_slots());
        assert!(matches!(
            state.stopped_run_record(CommandKind::Replicate, None).await,
            Err(Error::NoResharding(_))
        ));

        state.stop_run().await.unwrap();
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    async fn lock_pid(server: &mut Server, key: &ReshardingKey) -> Option<i32> {
        server
            .fetch_one::<i32>(format!(
                "SELECT pid FROM pg_locks \
                 WHERE locktype = 'advisory' AND granted AND objsubid = 2 \
                 AND objid = (hashtext('{}')::bigint & 4294967295)::oid",
                lock_name(key)
            ))
            .await
            .unwrap()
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

        let state = keyed_state(&source, name, false);
        let key = state.run_key();
        start(&state, 1).await.unwrap();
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
        assert!(state.has_run());
        assert_eq!(resharding_rows(&mut publication.server, name).await, 1);

        state.forget_slots();

        state.close_run().await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }
}
