use futures::future::try_join_all;
use futures::prelude::future::join_all;
use parking_lot::Mutex;
use pgdog_stats::{Databases, ReshardingDirection};
use std::{fmt::Display, sync::Arc};
use tokio_util::sync::CancellationToken;

use super::publisher::{Permanent, ReplicationSlot, ShardTables, Table, reverse_slot_name};
use super::replication_objects::ReplicationObjects;
use super::resharding_target::{Clusters, ReshardingTarget};
use super::run::{ReshardingRunState, RunMode, Stage};
use super::subscriber::replication_origin::ReplicationOrigin;
use super::tables_sync::tables_sync;
use super::*;

#[derive(Debug, Default)]
struct ReshardingStateInner {
    /// Shard -> Tables mapping.
    tables: ShardTables,
    /// The slots and origins of the current direction.
    current: ReplicationObjects,
    /// The slots and origins of the opposite direction, during a cutover.
    opposite: ReplicationObjects,
    direction: ReshardingDirection,
    has_cut_over: bool,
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
        objects: ReplicationObjects,
    ) -> Self {
        Self {
            target,
            slot_name,
            inner: Arc::new(Mutex::new(ReshardingStateInner {
                current: objects,
                ..Default::default()
            })),
            run,
        }
    }

    /// Take the slots and origins of the current direction out of this state.
    pub(super) fn take_objects(&self) -> ReplicationObjects {
        std::mem::take(&mut self.inner.lock().current)
    }

    /// Take the slots and origins of an unfinished cutover out of this state.
    pub(super) fn take_opposite_objects(&self) -> ReplicationObjects {
        std::mem::take(&mut self.inner.lock().opposite)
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
            .current
            .slots
            .get(&shard)
            .cloned()
            .ok_or_else(|| Error::NoReplicationSlot(shard))
    }

    pub(crate) fn origins(&self, shard: usize) -> Result<Vec<ReplicationOrigin>, Error> {
        self.inner
            .lock()
            .current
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
        if self.has_slots() {
            return Err(Error::SlotsAlreadyCreated(self.slot_name.clone()));
        }
        if cancel.is_cancelled() {
            return Err(Error::ReplicationAborted);
        }
        let objects = ReplicationObjects::with_slots(
            &self.clusters().source,
            self.publication(),
            &self.slot_name,
        )
        .await?;
        self.inner.lock().current = objects.clone();
        join_all(objects.slots.values().map(|slot| slot.reuse_or_create()))
            .await
            .into_iter()
            .collect()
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

    /// Create the slots and origins of the opposite direction.
    /// The old objects from previous runs are cleaned up.
    pub(crate) async fn create_opposite_objects(
        &self,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        self.check_not_ended()?;
        let clusters = self.clusters();
        let slot_name = match self.direction() {
            ReshardingDirection::Forward => reverse_slot_name(&self.slot_name),
            ReshardingDirection::Reverse => self.slot_name.clone(),
        };
        let objects = ReplicationObjects::new(
            &clusters.destination,
            &clusters.source,
            self.publication(),
            &slot_name,
        )
        .await?;
        self.inner.lock().opposite = objects.clone();
        ReplicationObjects::with_slots(&clusters.destination, self.publication(), &slot_name)
            .await?
            .existing()
            .await?
            .remove()
            .await?;
        objects.create(cancel).await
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

    /// After the config swap and the commit, replicate in the opposite direction
    /// with the objects of the cutover. Returns the objects of the old direction.
    pub(crate) fn switch_direction(&self) -> ReplicationObjects {
        let clusters = self.clusters();
        let (record_cluster, direction) = match self.direction() {
            ReshardingDirection::Forward => (&clusters.source, ReshardingDirection::Reverse),
            ReshardingDirection::Reverse => (&clusters.destination, ReshardingDirection::Forward),
        };
        self.run.set_cluster(record_cluster.clone());
        let mut inner = self.inner.lock();
        inner.direction = direction;
        inner.has_cut_over = true;
        let next = std::mem::take(&mut inner.opposite);
        std::mem::replace(&mut inner.current, next)
    }

    pub(super) fn has_cut_over(&self) -> bool {
        self.inner.lock().has_cut_over
    }

    pub(super) async fn create_origins(&self) -> Result<(), Error> {
        self.check_not_ended()?;
        let origins = {
            let slots = self.inner.lock().current.slots.clone();
            ReplicationOrigin::for_slots(&self.clusters().destination, &slots).await?
        };

        for (number, origins) in origins {
            self.inner
                .lock()
                .current
                .origins
                .insert(number, origins.clone());
            try_join_all(origins.iter().map(ReplicationOrigin::recreate)).await?;
        }

        Ok(())
    }

    pub(super) fn has_origins(&self) -> bool {
        let inner = self.inner.lock();
        let ReplicationObjects { slots, origins } = &inner.current;
        slots.keys().all(|number| origins.contains_key(number))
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
        !self.inner.lock().current.slots.is_empty()
    }

    #[cfg(test)]
    pub(super) fn run_key(&self) -> super::run::ReshardingKey {
        self.target.run_key()
    }

    #[cfg(test)]
    /// Clean up the table copy, drop the slots and origins, then delete the
    /// record and release the lock.
    pub(super) async fn close_run(&self) -> Result<(), Error> {
        self.run
            .close(self.take_objects(), self.take_opposite_objects())
            .await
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

#[cfg(test)]
impl ReshardingState {
    pub(super) fn origin_count(&self) -> usize {
        let inner = self.inner.lock();
        inner.current.origins.values().map(Vec::len).sum()
    }

    pub(super) fn owned_slot_count(&self) -> usize {
        self.inner
            .lock()
            .current
            .slots
            .values()
            .filter(|slot| !slot.existing())
            .count()
    }
}

#[cfg(test)]
mod test {
    use pgdog_stats::ReshardingDirection;
    use tokio_util::sync::CancellationToken;

    use super::ReshardingState;
    use crate::backend::Cluster;
    use crate::backend::replication::logical::Error;
    use crate::backend::replication::logical::controller::test::{
        REPLICATE, keyed, keyed_publication, origin_count, remove_resumable, resharding_rows,
        resume, slot_count, start, state_with_publication, stored_stage, wait_until_removed,
    };
    use crate::backend::replication::logical::publisher::reverse_slot_name;
    use crate::backend::replication::logical::publisher::test::setup_publication;
    use crate::backend::replication::logical::replication_objects::ReplicationObjects;
    use crate::backend::replication::logical::run::Stage;
    use crate::backend::replication::logical::run::replication::prepare_replication;
    use crate::config::config;

    async fn created_slots(source: &Cluster, slot_name: &str) -> ReplicationObjects {
        let objects = ReplicationObjects::with_slots(source, "publication_test", slot_name)
            .await
            .unwrap();
        objects.create(&CancellationToken::new()).await.unwrap();
        objects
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
        let name = "state_origins_detach";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();

        remove_resumable(&mut publication.server, name).await;

        let run = start(keyed(&source, name, true), 1).await.unwrap();
        prepare_replication(run.state(), &CancellationToken::new())
            .await
            .unwrap();
        assert!(origin_count(&mut publication.server, name).await > 0);
        let slots = slot_count(&mut publication.server, name).await;
        assert!(slots > 0);

        run.close_keeping_slots().await.unwrap();
        assert_eq!(origin_count(&mut publication.server, name).await, 0);
        assert_eq!(slot_count(&mut publication.server, name).await, slots);
        assert_eq!(resharding_rows(&mut publication.server, name).await, 0);

        remove_resumable(&mut publication.server, name).await;
        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn owned_objects_leave_out_a_slot_it_reused() {
        crate::logger();
        let mut publication = setup_publication().await;
        let name = "state_cleanup_keeps";
        let source = Cluster::new_test(&config());
        source.launch();

        let owner = created_slots(&source, name).await;
        let created = slot_count(&mut publication.server, name).await;
        assert!(created > 0);

        let reused = state_for(&source, name);
        reused
            .create_slots(&CancellationToken::new())
            .await
            .unwrap();
        assert!(reused.take_objects().owned().slots.is_empty());
        reused.close_run().await.unwrap();
        assert_eq!(slot_count(&mut publication.server, name).await, created);

        owner.remove().await.unwrap();

        source.shutdown();
        publication.cleanup().await;
    }

    #[tokio::test]
    async fn stop_in_an_unfinished_cutover_drops_the_new_objects() {
        crate::logger();
        let name = "state_cutover_stop";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len() as i64;
        let cancel = CancellationToken::new();

        for cleanup_on_cancel in [true, false] {
            remove_resumable(&mut publication.server, name).await;
            let run = start(keyed(&source, name, cleanup_on_cancel), 1)
                .await
                .unwrap();
            let state = run.state().clone();
            prepare_replication(&state, &cancel).await.unwrap();
            state.set_cutover_stage().await.unwrap();
            state.create_opposite_objects(&cancel).await.unwrap();
            assert_eq!(slot_count(&mut publication.server, name).await, shards * 2);

            run.stop().await.unwrap();
            let kept = i64::from(!cleanup_on_cancel);
            assert_eq!(
                slot_count(&mut publication.server, name).await,
                shards * kept
            );
            assert_eq!(
                origin_count(&mut publication.server, name).await,
                shards * shards * kept
            );
            assert_eq!(resharding_rows(&mut publication.server, name).await, kept);
        }

        remove_resumable(&mut publication.server, name).await;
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

        state.create_opposite_objects(&cancel).await.unwrap();
        state.commit_cutover().await.unwrap();
        state.switch_direction().remove().await.unwrap();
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
    async fn cutover_replaces_leftover_opposite_slots() {
        crate::logger();
        let name = "state_cutover_leftover";
        let mut publication = keyed_publication(name).await;
        let source = Cluster::new_test(&config());
        source.launch();
        let shards = source.shards().len();
        remove_resumable(&mut publication.server, name).await;
        let cancel = CancellationToken::new();

        let run = start(keyed(&source, name, false), 1).await.unwrap();
        let state = run.state().clone();
        prepare_replication(&state, &cancel).await.unwrap();

        let leftover =
            ReplicationObjects::with_slots(&source, state.publication(), &reverse_slot_name(name))
                .await
                .unwrap();
        leftover.create(&cancel).await.unwrap();
        drop(leftover);

        state.create_opposite_objects(&cancel).await.unwrap();
        let created = state.inner.lock().opposite.clone().owned();
        assert_eq!(created.slots.len(), shards);
        drop(created);
        assert_eq!(
            slot_count(&mut publication.server, name).await,
            shards as i64 * 2
        );

        run.close().await.unwrap();
        wait_until_removed(&mut publication.server, name).await;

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
