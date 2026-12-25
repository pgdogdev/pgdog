use futures::future::try_join_all;
use futures::prelude::future::join_all;
use parking_lot::Mutex;
use pgdog_stats::{Databases, ReshardingDirection};
use std::{collections::HashMap, fmt::Display, sync::Arc, time::Duration};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::publisher::{Permanent, ReplicationSlot, ShardTables, Table, reverse_slot_name};
use super::resharding_target::{Clusters, ReshardingTarget};
use super::run::{ReshardingKey, ReshardingRunState, RunMode, Stage};
use super::subscriber::replication_origin::{Origins, ReplicationOrigin};
use super::tables_sync::tables_sync;
use super::*;
use crate::backend::Cluster;
use crate::backend::Error as BackendError;
use crate::backend::pool::{Address, LbRequest};
use crate::config::config;
use crate::tasks;
use crate::util::safe_timeout;

pub(super) type Slots = HashMap<usize, ReplicationSlot<Permanent>>;

#[derive(Debug, Default)]
struct ReshardingStateInner {
    /// Shard -> Tables mapping.
    tables: ShardTables,
    /// Shard -> Replication slot mapping.
    slots: Slots,
    origins: Origins,
    direction: ReshardingDirection,
}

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
}

/// The shared state for the resharding tasks and components.
#[derive(Debug, Clone)]
pub(crate) struct ReshardingState {
    target: Arc<ReshardingTarget>,
    /// Slot name of the run: the supplied one, a generated one, or the stored one.
    slot_name: String,
    inner: Arc<Mutex<ReshardingStateInner>>,
    pub(super) run: ReshardingRunState,
}

impl ReshardingState {
    pub(super) fn new(
        target: Arc<ReshardingTarget>,
        slot_name: String,
        run: ReshardingRunState,
        slots: Slots,
        origins: Origins,
    ) -> Self {
        Self {
            target,
            slot_name,
            inner: Arc::new(Mutex::new(ReshardingStateInner {
                slots,
                origins,
                ..Default::default()
            })),
            run,
        }
    }

    /// Take every slot and origin out of this state.
    pub(super) fn take_objects(&self) -> (Slots, Origins) {
        let mut inner = self.inner.lock();
        (inner.take_slots(), inner.take_origins())
    }

    /// Take the slots this state created, and every origin, out of this state.
    pub(super) fn take_owned_objects(&self) -> (Slots, Origins) {
        let mut inner = self.inner.lock();
        (inner.take_owned_slots(), inner.take_origins())
    }

    pub(crate) fn clusters(&self) -> Arc<Clusters> {
        self.target.clusters()
    }

    pub(crate) fn publication(&self) -> &str {
        &self.target.publication
    }

    /// Reload source/dest clusters.
    pub(crate) fn reload(&self) -> Result<(), Error> {
        self.target.reload()
    }

    pub(crate) fn replication_slot(&self) -> &str {
        &self.slot_name
    }

    pub(crate) fn databases(&self) -> Databases {
        self.target.databases()
    }

    pub(crate) fn direction(&self) -> ReshardingDirection {
        self.inner.lock().direction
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
        self.check_not_ended()?;
        let clusters = self.clusters();
        let mut tables = tables_sync(
            &clusters.source,
            clusters.source.sharded_tables(),
            self.publication(),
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
        self.check_not_ended()?;
        if !self.inner.lock().slots.is_empty() {
            return Err(Error::SlotsAlreadyCreated(self.slot_name.clone()));
        }
        if cancel.is_cancelled() {
            return Err(Error::ReplicationAborted);
        }
        let slots = self
            .slot_handles(&self.clusters().source, &self.slot_name)
            .await?;
        self.inner.lock().slots = slots.clone();
        join_all(slots.values().map(|slot| slot.reuse_or_create()))
            .await
            .into_iter()
            .collect()
    }

    /// The slot of the run on every shard of the cluster.
    async fn slot_handles(&self, cluster: &Cluster, slot_name: &str) -> Result<Slots, Error> {
        let mut slots = Slots::new();
        for (number, addr) in primaries(cluster).await?.into_iter().enumerate() {
            let slot = ReplicationSlot::new_permanent(
                self.publication(),
                &addr,
                Some(slot_name.to_owned()),
                number,
            );
            slots.insert(number, slot);
        }
        Ok(slots)
    }

    /// The stage of a run that replicates in the current direction.
    pub(crate) fn replication_stage(&self) -> Stage {
        match self.direction() {
            ReshardingDirection::Forward => Stage::Replication,
            ReshardingDirection::Reverse => Stage::ReverseReplication,
        }
    }

    /// Move a forward run to the cutover. A rollback is already past this stage.
    pub(crate) async fn set_cutover_stage(&self) -> Result<(), Error> {
        match self.direction() {
            ReshardingDirection::Forward => self.run.set_stage(Stage::Cutover).await,
            ReshardingDirection::Reverse => Ok(()),
        }
    }

    /// Create the slots and origins of the other direction: the slots on the
    /// destination, the origins on the source.
    pub(crate) async fn create_reverse_objects(
        &self,
        cancel: &CancellationToken,
    ) -> Result<ReplicationObjects, Error> {
        self.check_not_ended()?;
        let clusters = self.clusters();
        if cancel.is_cancelled() {
            return Err(Error::ReplicationAborted);
        }

        let slot_name = match self.direction() {
            ReshardingDirection::Forward => reverse_slot_name(&self.slot_name),
            ReshardingDirection::Reverse => self.slot_name.clone(),
        };
        let mut objects = ReplicationObjects {
            slots: self.slot_handles(&clusters.destination, &slot_name).await?,
            origins: Origins::default(),
        };
        let created = async {
            try_join_all(objects.slots.values().map(|slot| slot.reuse_or_create())).await?;
            let slots = objects
                .slots
                .iter()
                .map(|(number, slot)| (*number, slot.name().to_owned()))
                .collect();
            objects.origins = ReplicationOrigin::for_slots(&clusters.source, slots).await?;
            try_join_all(
                objects
                    .origins
                    .values()
                    .flatten()
                    .map(ReplicationOrigin::recreate),
            )
            .await
        }
        .await;
        match created {
            Ok(_) => Ok(objects),
            Err(err) => {
                if let Err(cleanup) = objects.remove().await {
                    warn!(
                        "resharding {}: cleanup of the cutover slots and origins failed: {cleanup}",
                        self.run_key()
                    );
                }
                Err(err)
            }
        }
    }

    /// Write the stage that commits the cutover: the reverse phase after a
    /// forward cutover, replication after a rollback.
    pub(crate) async fn commit_cutover(&self) -> Result<(), Error> {
        let stage = match self.direction() {
            ReshardingDirection::Forward => Stage::ReverseReplication,
            ReshardingDirection::Reverse => Stage::Replication,
        };
        self.run.set_stage(stage).await
    }

    /// Return the run to its replication stage after a cutover that did not commit.
    pub(crate) async fn cancel_cutover(&self) -> Result<(), Error> {
        self.run.set_stage(self.replication_stage()).await
    }

    /// After the config swap and the commit, replicate in the other direction
    /// with the objects of the cutover. Returns the objects of the old direction.
    pub(crate) fn switch_direction(&self, objects: ReplicationObjects) -> ReplicationObjects {
        let clusters = self.clusters();
        let (record_cluster, direction) = match self.direction() {
            ReshardingDirection::Forward => (&clusters.source, ReshardingDirection::Reverse),
            ReshardingDirection::Reverse => (&clusters.destination, ReshardingDirection::Forward),
        };
        self.run.set_cluster(record_cluster.clone());
        let mut inner = self.inner.lock();
        inner.direction = direction;
        ReplicationObjects {
            slots: std::mem::replace(&mut inner.slots, objects.slots),
            origins: std::mem::replace(&mut inner.origins, objects.origins),
        }
    }

    pub(super) async fn create_origins(&self) -> Result<(), Error> {
        self.check_not_ended()?;
        let slots: Vec<(usize, String)> = self
            .inner
            .lock()
            .slots
            .iter()
            .map(|(number, slot)| (*number, slot.name().to_owned()))
            .collect();

        for (number, origins) in
            ReplicationOrigin::for_slots(&self.clusters().destination, slots).await?
        {
            self.inner.lock().origins.insert(number, origins.clone());
            try_join_all(origins.iter().map(ReplicationOrigin::recreate)).await?;
        }

        Ok(())
    }

    pub(super) fn has_origins(&self) -> bool {
        let inner = self.inner.lock();
        inner
            .slots
            .keys()
            .all(|number| inner.origins.contains_key(number))
    }

    pub(crate) fn cleanup_on_cancel(&self) -> bool {
        self.target.mode.cleanup_on_cancel()
    }

    pub(crate) fn run(&self) -> &ReshardingRunState {
        &self.run
    }

    pub(crate) fn resumed(&self) -> bool {
        self.target.mode == RunMode::Resume
    }

    pub(crate) fn has_slots(&self) -> bool {
        !self.inner.lock().slots.is_empty()
    }

    pub(super) fn run_key(&self) -> ReshardingKey {
        self.target.run_key()
    }

    #[cfg(test)]
    /// Clean up the table copy, drop the slots and origins, then delete the
    /// record and release the lock.
    pub(super) async fn close_run(&self) -> Result<(), Error> {
        let (slots, origins) = {
            let mut inner = self.inner.lock();
            (inner.take_slots(), inner.take_origins())
        };
        self.run.close(slots, origins).await
    }

    fn check_not_ended(&self) -> Result<(), Error> {
        self.run.check_not_ended()
    }
}

impl Display for ReshardingState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let clusters = self.clusters();
        write!(
            f,
            "{} -> {}",
            clusters.source.identifier().database,
            clusters.destination.identifier().database
        )
    }
}

/// The slots and origins of one replication direction.
#[derive(Debug, Default)]
pub(crate) struct ReplicationObjects {
    slots: Slots,
    origins: Origins,
}

impl ReplicationObjects {
    pub(crate) async fn remove(self) -> Result<(), Error> {
        remove_objects(self.slots, self.origins).await
    }
}

async fn primaries(cluster: &Cluster) -> Result<Vec<Address>, Error> {
    try_join_all(cluster.shards().iter().map(|shard| async move {
        Ok::<_, Error>(shard.primary(&LbRequest::default()).await?.addr().clone())
    }))
    .await
}

pub(super) async fn remove_objects(slots: Slots, origins: Origins) -> Result<(), Error> {
    let slots = remove_slots(slots);
    let origins = remove_origins(origins);
    slots.await?.and(origins.await?)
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

#[cfg(test)]
impl ReshardingState {
    pub(super) fn origin_count(&self) -> usize {
        self.inner.lock().origins.values().map(Vec::len).sum()
    }

    pub(super) fn owned_slot_count(&self) -> usize {
        self.inner
            .lock()
            .slots
            .values()
            .filter(|slot| !slot.existing())
            .count()
    }
}

#[cfg(test)]
mod test {
    use pgdog_stats::ReshardingDirection;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    use super::{ReshardingState, ReshardingStateInner};
    use crate::backend::Cluster;
    use crate::backend::pool::LbRequest;
    use crate::backend::replication::logical::Error;
    use crate::backend::replication::logical::controller::test::{
        REPLICATE, keyed, keyed_publication, origin_count, remove_resumable, resharding_rows,
        resume, slot_count, start, state_with_publication, stored_stage, wait_until_removed,
    };
    use crate::backend::replication::logical::publisher::ReplicationSlot;
    use crate::backend::replication::logical::publisher::test::setup_publication;
    use crate::backend::replication::logical::run::Stage;
    use crate::backend::replication::logical::run::replication::prepare_replication;
    use crate::config::config;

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

        state.close_run().await.unwrap();
        wait_until_removed(&mut publication.server, name).await;

        source.shutdown();
        publication.cleanup().await;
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

        state.close_run().await.unwrap();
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

        state.inner.lock().take_slots();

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
    async fn take_owned_slots_keeps_a_slot_it_reused() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_cleanup_keeps";
        let source = Cluster::new_test(&config());
        source.launch();

        let mut owner = inner_with_slots(&source, name).await;
        let created = slot_count(&mut publication.server, name).await;
        assert!(created > 0);

        let mut reused = inner_with_slots(&source, name).await;
        assert!(reused.take_owned_slots().is_empty());
        assert_eq!(slot_count(&mut publication.server, name).await, created);

        super::remove_objects(owner.take_slots(), Default::default())
            .await
            .unwrap();

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn cutover_keeps_the_run_until_stop() {
        crate::logger();
        let name = "state_cutover";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        let state = run.state().clone();
        prepare_replication(&state, &cancel).await.unwrap();
        state.set_cutover_stage().await.unwrap();
        assert_eq!(stored_stage(&mut publication.server, name).await, "cutover");

        let objects = state.create_reverse_objects(&cancel).await.unwrap();
        state.commit_cutover().await.unwrap();
        state.switch_direction(objects).remove().await.unwrap();
        prepare_replication(&state, &cancel).await.unwrap();
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            "reverse_replication"
        );
        assert_eq!(state.direction(), ReshardingDirection::Reverse);
        assert_eq!(slot_count(&mut publication.server, name).await, shards);
        assert_eq!(
            origin_count(&mut publication.server, name).await,
            shards * shards
        );
        assert!(!state.keeps_slots());

        run.stop().await.unwrap();
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);
        wait_until_removed(&mut publication.server, name).await;
        assert_eq!(origin_count(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn resume_at_the_cutover_returns_to_replication() {
        crate::logger();
        let name = "state_cutover_resume";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        prepare_replication(run.state(), &cancel).await.unwrap();
        run.state().set_cutover_stage().await.unwrap();
        run.stop().await.unwrap();
        assert_eq!(stored_stage(&mut publication.server, name).await, "cutover");

        let resumed = resume(&source, name, REPLICATE, 2).await.unwrap();
        assert_eq!(resumed.state().run().record().stage, Stage::Replication);
        assert_eq!(
            stored_stage(&mut publication.server, name).await,
            "replication"
        );
        resumed.close().await.unwrap();
        wait_until_removed(&mut publication.server, name).await;

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }
}
