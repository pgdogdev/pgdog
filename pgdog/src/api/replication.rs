//! Logical-replication background task.
#![allow(clippy::large_futures)]

use std::marker::PhantomData;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use dashmap::DashMap;
use futures::future::{FusedFuture, FutureExt, TryFutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::{select, try_join};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::api::Task;
use crate::api::schema_sync::{SchemaSyncBuilder, SchemaSyncPhase, SchemaSyncTask};
use crate::api::task::{TaskContext, TaskId};
use crate::backend::replication::logical::controller::ReshardingController;
use crate::backend::replication::logical::publisher::cutover_policy::CutoverPolicy;
use crate::backend::replication::logical::publisher::replication_progress::ReplicationProgress;
use crate::backend::replication::logical::publisher::replication_stream::{
    DRAIN_TIMEOUT, ReplicationStream,
};
use crate::backend::replication::logical::publisher::{
    Lsn, Permanent, ReplicationSlot, Table, reverse_slot_name,
};
use crate::backend::replication::logical::resharding_state::ReshardingState;
use crate::backend::replication::logical::run::replication::prepare_replication;
use crate::backend::replication::logical::run::{ReplicateOptions, ReshardOptions};
use crate::backend::replication::logical::subscriber::replication_origin::ReplicationOrigin;
use crate::backend::replication::logical::{Error, ResumeRefusal};
use crate::backend::schema::sync::SchemaSyncError;
use crate::backend::{
    databases::{cancel_all, cutover},
    maintenance_mode,
};
use crate::config::config;
use crate::tasks;
use crate::util::{safe_interval, safe_timeout};
use pgdog_config::resharding::PostDataValidationStage;
use pgdog_stats::{
    Databases, MissedRows, ReplicationClusterDefinition, ReplicationClusterStatus,
    ReplicationCutoverReason, ReplicationDefinition, ReplicationShardDefinition,
    ReplicationShardStatus, ReplicationStatus, ReshardingDirection, TaskDefinition,
};
use tracing::{error, info, warn};

/// When a replication cuts over to the destination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum CutoverMode {
    /// Wait for an operator `CUTOVER`.
    #[default]
    Manual,
    /// Cut over once the destination has caught up.
    Auto,
    /// Never cut over; replicate until the task is stopped. A cutover swaps
    /// whole databases, which is wrong when moving a single table.
    Disabled,
}

impl ReshardOptions {
    /// Copying only some tables never cuts over: a cutover swaps whole databases.
    pub(crate) fn cutover_mode(&self) -> CutoverMode {
        if self.tables_only {
            CutoverMode::Disabled
        } else if self.auto_cutover {
            CutoverMode::Auto
        } else {
            CutoverMode::Manual
        }
    }
}

impl ReplicateOptions {
    pub(crate) fn cutover_mode(&self) -> CutoverMode {
        if self.auto_cutover {
            CutoverMode::Auto
        } else {
            CutoverMode::Manual
        }
    }
}

#[derive(Debug, Clone, bon::Builder)]
pub(crate) struct ReplicationOptions {
    #[builder(default)]
    cutover: CutoverMode,
    schema_sync: SchemaSyncBuilder,
    validate: bool,
}

#[derive(Debug, bon::Builder)]
pub(crate) struct ReplicationTask {
    run: ReshardingController,
    options: ReplicationOptions,
}

/// Executes the whole replication process. It runs a replication until a cutover,
/// cuts over, then runs the opposite replication so a rollback stays possible. Each
/// cutover flips the direction, so the task never finishes on its own.
///
/// A `STOP_TASK` during a reverse phase returns `Ok(())`, so the task reports
/// as finished: the migration is complete and the operator ended the rollback
/// window. The same signal during a forward phase returns
/// [`Error::ReplicationAborted`], which reports as cancelled.
impl Task for ReplicationTask {
    type Status = ReplicationStatus;
    type Output = ();
    type Error = Error;

    fn cancel_timeout() -> Duration {
        // the cancellation should be handled by the task itself,
        // TODO: though, some stages are not cancellable at all,
        // so maybe this should be dynamic?
        Duration::from_secs(60)
    }

    fn definition(&self) -> impl Into<TaskDefinition> {
        let state = self.run.state();
        ReplicationDefinition {
            databases: state.databases(),
            auto_cutover: self.options.cutover == CutoverMode::Auto,
            cleanup_on_cancel: state.cleanup_on_cancel(),
            run: Some(state.run().id()),
            resume: state.resumed(),
        }
    }

    async fn run(self, ctx: TaskContext<Self>) -> Result<(), Error> {
        let Self { run, options } = self;
        let result = match run.claim(ctx.root_id()).await {
            Ok(()) => Box::pin(Self::run_inline(&run, options, &ctx)).await,
            Err(err) => Err(err),
        };
        let ended = if result.is_ok() {
            run.close().await
        } else {
            run.stop().await
        };
        if let Err(err) = ended {
            warn!("failed to clean up the resharding run: {err}");
        }
        result
    }
}

impl ReplicationTask {
    /// Run the replication inside the task of `ctx`: the subtasks attach to
    /// that task and the replication stages become its status.
    pub(crate) fn run_inline<'a, T: Task<Status: From<ReplicationStatus>>>(
        run: &ReshardingController,
        options: ReplicationOptions,
        ctx: &'a TaskContext<T>,
    ) -> impl Future<Output = Result<(), Error>> + Send + use<'a, T> {
        Replication::<T>::new(run.state().clone(), options).run(ctx)
    }

    /// Trigger a cutover on a running replication task.
    pub(crate) fn trigger_cutover(target: Option<TaskId>) -> bool {
        let token = match target {
            Some(id) => CUTOVERS.get(&id).map(|entry| entry.value().clone()),
            // No id: cut over the first (lowest-id) running task.
            None => CUTOVERS
                .iter()
                .min_by_key(|entry| *entry.key())
                .map(|entry| entry.value().clone()),
        };

        match token {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }
}

/// Run the actual replication loop: cycling
/// between forward and reverse replication until stopped.
struct Replication<T> {
    state: ReshardingState,
    schema_sync: SchemaSyncBuilder,
    cutover: CutoverMode,
    validation_stage: PostDataValidationStage,
    maintenance: MaintenanceMode,
    _task: PhantomData<fn() -> T>,
}

impl<T: Task<Status: From<ReplicationStatus>>> Replication<T> {
    fn new(state: ReshardingState, options: ReplicationOptions) -> Self {
        let ReplicationOptions {
            cutover,
            schema_sync,
            validate,
        } = options;
        let validation_stage = if validate {
            config().config.resharding.post_data_validation
        } else {
            PostDataValidationStage::Off
        };

        Self {
            state,
            schema_sync,
            cutover,
            validation_stage,
            maintenance: MaintenanceMode::new(),
            _task: PhantomData,
        }
    }

    /// Run the replication until it's stopped - it can cutover multiple times but
    /// it's stopped eventually only by the cancellation process.
    ///
    /// A stop during a reverse phase returns `Ok(())`: the migration is complete
    /// and the operator ended the rollback window. The same signal during a
    /// forward phase returns [`Error::ReplicationAborted`].
    async fn run(mut self, ctx: &TaskContext<T>) -> Result<(), Error> {
        let cancel = ctx.cancellation_token();
        let result = self.replicate_loop(ctx, self.cutover).await;
        self.resume_traffic().await;

        let cancelled = cancel.is_cancelled();
        let stopped_in_rollback_window = cancelled
            && self.state.direction() == ReshardingDirection::Reverse
            && matches!(result, Err(Error::ReplicationAborted));

        if stopped_in_rollback_window {
            let databases = self.state.databases();
            info!("[replication] stopped in the rollback window, migration complete");
            warn!(
                "resharding {databases}: the config swap is in memory only; if you did not update the config files after the cutover, the next start sends traffic back to the old cluster; to prevent this, {}",
                ResumeRefusal::ConfigNotSwapped.help(&databases)
            );
            return Ok(());
        }

        match &result {
            Ok(()) => info!("[replication] finished"),
            Err(err) if cancelled => info!("[replication] cancelled: {err}"),
            Err(err) => warn!("[replication] failed: {err}"),
        }

        result
    }

    async fn replicate_loop(
        &mut self,
        ctx: &TaskContext<T>,
        cutover: CutoverMode,
    ) -> Result<(), Error> {
        info!(
            "[replication] starting {}, cutover={cutover:?}, post_data_validation={}",
            self.state.databases(),
            self.validation_stage
        );
        let replicated = self
            .replicate_until_cutover(ctx, cutover, PostDataValidationStage::DuringReplication)
            .await;

        if replicated.is_err() && cutover != CutoverMode::Disabled {
            return replicated;
        }

        // On the cancellation call the cutover schema_sync.
        // That will still sync the sequences on stop in case
        // we have run the replication without actual cutover.
        let synced = self
            .sync_schema(
                ctx,
                self.schema_sync
                    .clone()
                    .phase(SchemaSyncPhase::Cutover)
                    .ignore_errors(true)
                    .direction(self.state.direction())
                    .build(),
            )
            .await;

        replicated.and(synced)?;
        self.post_data_validation(ctx, PostDataValidationStage::BeforeCutover)
            .await?;

        loop {
            self.cutover(ctx).await?;
            self.replicate_until_cutover(
                ctx,
                CutoverMode::Manual,
                PostDataValidationStage::AfterCutover,
            )
            .await?;
            self.validation_stage = PostDataValidationStage::Off;
            self.sync_schema(
                ctx,
                SchemaSyncTask::builder()
                    .databases(self.state.databases())
                    .publication(self.state.publication().to_owned())
                    .phase(SchemaSyncPhase::Cutover)
                    .ignore_errors(true)
                    .direction(self.state.direction())
                    .build(),
            )
            .await?;
        }
    }

    /// Run the replication until we get the cutover signal and [`CutoverPolicy`]
    /// waited for the stop_traffic conditions. When the streams do not drain
    /// the source WAL in time, resume the traffic and start the replication again.
    async fn replicate_until_cutover(
        &mut self,
        ctx: &TaskContext<T>,
        mode: CutoverMode,
        stage: PostDataValidationStage,
    ) -> Result<(), Error> {
        let wait_for_validation = stage != PostDataValidationStage::AfterCutover;
        let direction = self.state.direction();
        let task_cancel = ctx.cancellation_token();
        let mut cutover =
            (mode == CutoverMode::Manual).then(|| CutoverWaiter::register(ctx.root_id()));
        let mut validation = pin!(self.post_data_validation(ctx, stage).fuse());

        loop {
            let progress = ReplicationProgress::new(self.state.clusters().source.shards().len());
            let mut tables = self.state.tables();
            let mut cutover_reason = None;
            let (cluster, stop_cluster_replication) =
                ReplicationClusterTask::new(self.state.clone(), progress.clone());

            info!("[replication] {direction} replication starting");
            ctx.set_status(
                match direction {
                    ReshardingDirection::Forward => ReplicationStatus::Replicating,
                    ReshardingDirection::Reverse => ReplicationStatus::ReverseReplicating,
                }
                .into(),
            );
            let mut cluster_run = pin!(ctx.run(cluster).fuse());

            let result = async {
                let mut cutover_run = pin!(async {
                    match (mode, cutover.as_ref()) {
                        (CutoverMode::Disabled, _) => std::future::pending().await,
                        (_, Some(cutover)) => cutover.requested().await,
                        (_, None) => (),
                    }
                    Self::prepare_cutover(ctx, &self.state, &mut self.maintenance, progress.clone())
                        .await
                });

                loop {
                    select! {
                        biased;
                        _ = task_cancel.cancelled() => {
                            info!("[replication] {direction} replication cancelled");
                            break Err(Error::ReplicationAborted);
                        },
                        result = &mut cluster_run => {
                            break result.and(Err(Error::ReplicationStreamStopped));
                        },
                        result = &mut validation => result?,
                        result = &mut cutover_run, if !wait_for_validation || validation.is_terminated() => {
                            break result.map(|reason| cutover_reason = Some(reason));
                        },
                    }
                }
            }
            .await;

            if result.is_err() {
                self.maintenance.resume_traffic().await;
            }

            // stop the cluster replication and wait until it gracefully finishes,
            // we should stop it despite if we succeed or not at this moment
            stop_cluster_replication.stop(cutover_reason);
            let drained = if cluster_run.is_terminated() {
                Ok(())
            } else {
                safe_timeout(ReplicationClusterTask::drain_timeout(), &mut cluster_run)
                    .await
                    .unwrap_or(Err(Error::DrainTimeout))
            };

            if result.is_ok() && matches!(drained, Err(Error::CatchUpTimeout)) {
                warn!(
                    "[replication] {direction} cutover aborted: {}, traffic resumed, restarting replication",
                    Error::CatchUpTimeout
                );
                self.maintenance.resume_traffic().await;
                if let Err(err) = self.state.cancel_cutover().await {
                    warn!("[replication] the run stays at the cutover stage: {err}");
                }
                // Changes up to the applied LSN are already on the destination.
                for (shard, tables) in &mut tables {
                    if let Some(applied) = progress.applied_lsn(*shard) {
                        for table in tables {
                            table.lsn = table.lsn.max(applied);
                        }
                    }
                }
                self.state.set_tables(tables);
                if let Some(cutover) = cutover.as_mut() {
                    cutover.rearm();
                }
                continue;
            }

            let result = result.and(drained);
            match &result {
                Ok(()) => info!("[replication] {direction} replication stopped"),
                Err(err) => warn!("[replication] {direction} replication failed: {err}"),
            }
            return result;
        }
    }

    fn post_data_validation<'c>(
        &self,
        ctx: &'c TaskContext<T>,
        stage: PostDataValidationStage,
    ) -> impl Future<Output = Result<(), Error>> + use<'c, T> {
        let task = (self.validation_stage == stage).then(|| match stage {
            PostDataValidationStage::AfterCutover => self.reverse_validation(),
            _ => self
                .schema_sync
                .clone()
                .phase(SchemaSyncPhase::PostDataValidation)
                .direction(self.state.direction())
                .build(),
        });
        async move {
            let Some(task) = task else {
                return Ok(());
            };
            match ctx.run(task).await {
                Ok(()) => {
                    info!("[replication] post-data validation finished at {stage}");
                    Ok(())
                }
                Err(SchemaSyncError::Aborted) if ctx.cancellation_token().is_cancelled() => {
                    Err(Error::ReplicationAborted)
                }
                Err(err) if stage == PostDataValidationStage::AfterCutover => {
                    warn!(
                        "[replication] post-data validation failed at {stage}, replication continues: {err}"
                    );
                    Ok(())
                }
                Err(err) => {
                    warn!("[replication] post-data validation failed at {stage}: {err}");
                    Err(err.into())
                }
            }
        }
    }

    fn reverse_validation(&self) -> SchemaSyncTask {
        let databases = self.state.databases();
        SchemaSyncTask::builder()
            .databases(Databases {
                source: databases.destination,
                destination: databases.source,
            })
            .publication(self.state.publication().to_owned())
            .phase(SchemaSyncPhase::PostDataValidation)
            .direction(self.state.direction())
            .build()
    }

    async fn resume_traffic(&mut self) {
        self.maintenance.resume_traffic().await;
    }

    async fn sync_schema(
        &self,
        ctx: &TaskContext<T>,
        schema_sync: SchemaSyncTask,
    ) -> Result<(), Error> {
        info!("Run schema sync in {} direction", self.state.direction());
        ctx.set_status(ReplicationStatus::SyncingSchema.into());
        ctx.run(schema_sync).await?;
        Ok(())
    }

    /// Wait for cutover initial conditions, stop the traffic
    /// and wait until the replication catch up with the source.
    /// Resumes the traffic on any error.
    async fn prepare_cutover(
        ctx: &TaskContext<T>,
        state: &ReshardingState,
        maintenance: &mut MaintenanceMode,
        progress: ReplicationProgress,
    ) -> Result<ReplicationCutoverReason, Error> {
        let cutover_policy = CutoverPolicy::new(config().as_ref().into(), progress);
        cutover_policy.wait_for_stop_threshold().await;
        state.set_cutover_stage().await?;
        ctx.set_status(ReplicationStatus::StoppingTraffic.into());
        let result = async {
            maintenance.stop_traffic().await?;
            let clusters = state.clusters();
            let database = &clusters.source.identifier().database;
            try_join!(
                super::ee::cancel_queries(database),
                cancel_all(database).map_err(Error::from)
            )?;
            ctx.set_status(ReplicationStatus::WaitingForCatchUp.into());
            cutover_policy.wait_for_catchup().await
        }
        .await;
        if result.is_err() {
            maintenance.resume_traffic().await;
        }
        result
    }

    /// Create the objects of the opposite direction, swap the config and commit.
    /// A failure before the commit swaps the config back and ends the run: its
    /// controller drops the new objects. Traffic stays stopped only when the
    /// swap back fails.
    async fn cutover(&mut self, ctx: &TaskContext<T>) -> Result<(), Error> {
        let mut maintenance = std::mem::replace(&mut self.maintenance, MaintenanceMode::new());
        let state = &self.state;
        let token = ctx.cancellation_token();
        let window = T::cancel_timeout() / 3;
        let databases = state.databases();
        let swap = || cutover(&databases.source, &databases.destination);
        let mut swapped = false;
        warn!("cutting over");
        ctx.set_status(ReplicationStatus::PreparingReverseReplication.into());

        let committed = async {
            let objects = state.opposite_objects().await?;
            objects.create(&token).await?;
            if token.is_cancelled() {
                return Err(Error::ReplicationAborted);
            }
            ctx.set_status(
                match state.direction() {
                    ReshardingDirection::Forward => ReplicationStatus::CuttingOver,
                    ReshardingDirection::Reverse => ReplicationStatus::RollingBack,
                }
                .into(),
            );
            let config = swap().await?;
            swapped = true;
            safe_timeout(window, async {
                super::ee::sync_config(&config).await?;
                state.reload()?;
                state.commit_cutover().await
            })
            .await
            .unwrap_or(Err(Error::CutoverTimeout))
        }
        .await;

        if let Err(err) = committed {
            warn!("[replication] cutover failed: {err}");
            if swapped {
                let swapped_back = safe_timeout(window, async {
                    let config = swap().await?;
                    state.reload()?;
                    super::ee::sync_config(&config).await?;
                    Ok::<_, Error>(())
                })
                .await
                .unwrap_or(Err(Error::CutoverTimeout));
                if let Err(back) = swapped_back {
                    error!(
                        "resharding {databases}: the cutover failed ({err}) and the config swap back failed ({back}); traffic stays stopped, restart pgdog to load the config files, then resume or abort the run"
                    );
                    maintenance.keep_traffic_stopped();
                    return Err(err);
                }
            }
            maintenance.resume_traffic().await;
            if swapped && let Err(save) = state.set_cutover_stage().await {
                warn!(
                    "resharding {databases}: the cutover failed and traffic is back on \"{}\", but pgdog could not save this result: {save};",
                    databases.source
                );
            }
            return Err(err);
        }

        let old_objects = state.switch_direction();
        maintenance.resume_traffic().await;
        warn!(
            "resharding {databases}: the config swap is in memory only; {} before the next restart",
            ResumeRefusal::ConfigNotSwapped.help(&databases)
        );
        if let Err(err) = old_objects.remove().await {
            let slot = match state.direction() {
                ReshardingDirection::Forward => reverse_slot_name(state.replication_slot()),
                ReshardingDirection::Reverse => state.replication_slot().to_owned(),
            };
            warn!(
                "resharding {databases}: drop the slots \"{slot}_<shard>\" and origins \"__pgdog_origin_{slot}_<shard>\" of the old direction by hand: {err}"
            );
        }
        Ok(())
    }
}

/// Handle that stops one replication cluster, with the cutover reason when
/// the parent task stopped it to cut traffic over.
#[derive(Debug)]
pub(crate) struct ReplicationClusterStop {
    sender: tokio::sync::oneshot::Sender<Option<ReplicationCutoverReason>>,
}

impl ReplicationClusterStop {
    /// With a cutover reason, every stream first applies the source WAL written up to now.
    pub(crate) fn stop(self, cutover_reason: Option<ReplicationCutoverReason>) {
        let _ = self.sender.send(cutover_reason);
    }
}

/// Task that runs the replication in one direction
/// from one source cluster to another.
#[derive(Debug)]
pub(crate) struct ReplicationClusterTask {
    state: ReshardingState,
    progress: ReplicationProgress,
    stop: tokio::sync::oneshot::Receiver<Option<ReplicationCutoverReason>>,
}

impl ReplicationClusterTask {
    pub(crate) fn new(
        state: ReshardingState,
        progress: ReplicationProgress,
    ) -> (Self, ReplicationClusterStop) {
        let (sender, stop) = tokio::sync::oneshot::channel();
        (
            Self {
                state,
                progress,
                stop,
            },
            ReplicationClusterStop { sender },
        )
    }
}

impl Task for ReplicationClusterTask {
    type Status = ReplicationClusterStatus;
    type Output = ();
    type Error = Error;

    fn cancel_timeout() -> Duration {
        Duration::from_secs(120)
    }

    fn definition(&self) -> impl Into<TaskDefinition> {
        ReplicationClusterDefinition {
            databases: self.state.databases(),
            direction: self.state.direction(),
        }
    }

    async fn run(self, ctx: TaskContext<Self>) -> Result<(), Error> {
        let Self {
            state,
            progress,
            stop,
        } = self;
        let direction = state.direction();
        let task_cancel = ctx.cancellation_token();
        let mut streams = ReplicationStreams::new();
        let mut replication_streams = Vec::new();

        ctx.set_status(ReplicationClusterStatus::InitializingReplicationStreams);
        let init_result = Self::create_replication_shard_tasks(
            &ctx,
            &state,
            &progress,
            &mut replication_streams,
            &mut streams,
        )
        .await;

        let mut report = safe_interval(Duration::from_millis(
            config().config.resharding.replication_status_interval,
        ));
        let mut stop = stop;
        let mut drain = false;
        let result = async {
            init_result?;
            loop {
                ctx.set_status(ReplicationClusterStatus::Replicating {
                    direction,
                    progress: progress.snapshot(),
                });
                select! {
                    biased;
                    _ = task_cancel.cancelled() => {
                        info!("[replication] {direction} streams cancelled, draining");
                        return Err(Error::ReplicationAborted);
                    }
                    stopped = &mut stop => {
                        match stopped {
                            Ok(Some(reason)) => {
                                info!("[replication] {direction} streams stopped for cutover ({reason}), draining up to the current source WAL");
                                drain = true;
                                ctx.set_status(ReplicationClusterStatus::StoppedForCutover { reason });
                            }
                            _ => info!("[replication] {direction} streams stopped, draining"),
                        }
                        return Ok(());
                    }
                    // if any of streams exit early, stop the process
                    result = streams.next() => {
                        if let Some(child) = result {
                            child??;
                        }
                        // return an error, since it should stop by the signal
                        // not by itself
                        return Err(Error::ReplicationStreamStopped);
                    }
                    _ = report.tick() => {}
                }
            }
        }
        .await;

        // stop all the stream and make sure they are drained.
        // If there were error on some stream it should stop other streams.
        replication_streams
            .iter()
            .for_each(|stream| stream.stop(drain));
        let timeout = if drain {
            DRAIN_TIMEOUT + Self::stream_drain_timeout()
        } else {
            Self::stream_drain_timeout()
        };
        let drained = Self::drain_streams(&mut streams, timeout).await;
        result.and(drained)
    }
}

impl ReplicationClusterTask {
    /// Create [`ReplicationShardTask`] for every source shard in the cluster
    /// and track its status.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "we add tasks to `streams` here, but clippy doesn't count `streams.push()` as a mutation"
    )]
    async fn create_replication_shard_tasks(
        ctx: &TaskContext<Self>,
        state: &ReshardingState,
        progress: &ReplicationProgress,
        replication_streams: &mut Vec<Arc<ReplicationStream>>,
        streams: &mut ReplicationStreams,
    ) -> Result<(), Error> {
        prepare_replication(state, &ctx.cancellation_token()).await?;
        let clusters = state.clusters();
        for source_shard in 0..clusters.source.shards().len() {
            let tables = state.pop_tables(source_shard)?;
            let slot = state.slot(source_shard)?;
            let origins = state.origins(source_shard)?;
            let updater = progress.updater_for_shard(source_shard);
            let replication_stream = Arc::new(ReplicationStream::new(
                &clusters.source,
                &clusters.destination,
                updater,
            ));
            replication_streams.push(Arc::clone(&replication_stream));
            let task = ReplicationShardTask::builder()
                .source_shard(source_shard)
                .slot(slot)
                .origins(origins)
                .tables(tables)
                .replication_stream(replication_stream)
                .build();

            streams.push(AbortOnDropHandle::new(tasks::spawn(
                "replication stream",
                ctx.run(task),
            )));
        }

        Ok(())
    }

    fn drain_timeout() -> Duration {
        Duration::from_secs(300)
    }

    fn stream_drain_timeout() -> Duration {
        Duration::from_secs(120)
    }

    /// Drain all the streams - make sure they are drained and generated no errors
    async fn drain_streams(
        streams: &mut ReplicationStreams,
        timeout: Duration,
    ) -> Result<(), Error> {
        let drained = safe_timeout(timeout, async {
            let mut result = Ok(());
            while let Some(child) = streams.next().await {
                result = result.and(child.map_err(Error::from).and_then(|result| result));
            }
            result
        })
        .await;

        match drained {
            Ok(result) => result,
            Err(_) => {
                streams.iter().for_each(AbortOnDropHandle::abort);
                while streams.next().await.is_some() {}
                Err(Error::DrainTimeout)
            }
        }
    }
}

/// Task for the replication stream executing on a single
/// source shard
#[derive(Debug, bon::Builder)]
pub(crate) struct ReplicationShardTask {
    pub(crate) slot: ReplicationSlot<Permanent>,
    pub(crate) origins: Vec<ReplicationOrigin>,
    pub(crate) source_shard: usize,
    pub(crate) tables: Vec<Table>,
    pub(crate) replication_stream: Arc<ReplicationStream>,
}

impl Task for ReplicationShardTask {
    type Status = ReplicationShardStatus;
    type Output = ();
    type Error = Error;

    fn cancel_timeout() -> Duration {
        Duration::from_secs(60)
    }

    fn definition(&self) -> impl Into<TaskDefinition> {
        ReplicationShardDefinition {
            slot: self.slot.name().to_owned(),
            host: self.slot.addr().host.to_string(),
            port: self.slot.addr().port,
            database_name: self.slot.addr().database_name.clone(),
            source_shard: self.source_shard,
        }
    }

    async fn run(self, ctx: TaskContext<Self>) -> Result<(), Error> {
        let Self {
            slot,
            origins,
            tables,
            replication_stream,
            source_shard,
        } = self;

        // task got cancelled
        let task_cancel = ctx.cancellation_token();

        let slot_name = slot.name().to_owned();
        let slot_addr = slot.addr().clone();

        slot.set_task_id(ctx.root_id());

        let mut stream = slot.get_existing().await?;

        let initial_lsn = stream.lsn();
        ctx.set_status(ReplicationShardStatus {
            lsn: initial_lsn,
            lag_bytes: None,
            missed_rows: MissedRows::default(),
            rows: 0,
            bytes: 0,
            rows_per_sec: None,
            bytes_per_sec: None,
        });

        info!(
            shard = source_shard,
            "[replication] stream starting at {initial_lsn}"
        );
        let mut replication_run = Box::pin(replication_stream.run(&mut stream, tables, origins));

        let report_interval = Duration::from_secs(5);
        let mut report = safe_interval(report_interval);
        let mut logged_rows = 0u64;
        let mut logged_bytes = 0u64;

        let mut cancelled = false;
        let result = loop {
            select! {
                _ = task_cancel.cancelled(), if !cancelled => {
                    info!(shard = source_shard, "[replication] stream cancelled");
                    cancelled = true;
                    replication_stream.stop(false);
                }
                result = &mut replication_run => {
                    break result;
                }
                _ = report.tick() => {
                    let progress = replication_stream.progress();
                    let status = progress.snapshot(initial_lsn);
                    let window = report_interval.as_secs_f64();
                    info!(
                        shard = source_shard,
                        addr = %slot_addr,
                        slot = slot_name,
                        "[replication] origin LSN at {}, speed over the last {}s: {:.0} rows/sec, {:.3} MB/sec",
                        progress.origin_lsn,
                        report_interval.as_secs(),
                        (status.rows - logged_rows) as f64 / window,
                        (status.bytes - logged_bytes) as f64 / window / 1024.0 / 1024.0,
                    );
                    logged_rows = status.rows;
                    logged_bytes = status.bytes;
                    ctx.set_status(status);
                }
            }
        };
        drop(replication_run);
        drop(stream);
        let status = replication_stream.progress().snapshot(initial_lsn);
        let result = match result {
            Ok(()) => verify_confirmed_lsn(&slot, status.lsn).await,
            Err(err) => Err(err),
        };

        match &result {
            Ok(()) => info!(
                shard = source_shard,
                "[replication] stream stopped, {status}"
            ),
            Err(err) => warn!(
                shard = source_shard,
                "[replication] stream failed: {err}, {status}"
            ),
        }
        ctx.set_status(status);

        if cancelled {
            result.and(Err(Error::ReplicationAborted))
        } else {
            result
        }
    }
}

async fn verify_confirmed_lsn(
    slot: &ReplicationSlot<Permanent>,
    expected: Lsn,
) -> Result<(), Error> {
    slot.reload().await?;
    let confirmed = slot.lsn();
    if confirmed < expected {
        return Err(Error::SlotLsnNotConfirmed {
            slot: slot.name().to_owned(),
            expected: expected.to_string(),
            confirmed: confirmed.to_string(),
        });
    }
    Ok(())
}

type ReplicationStreams = FuturesUnordered<AbortOnDropHandle<Result<(), Error>>>;

struct MaintenanceMode {
    stopped_traffic: bool,
}

impl MaintenanceMode {
    fn new() -> Self {
        Self {
            stopped_traffic: false,
        }
    }

    /// Pause local traffic, then ask the control plane to pause the other
    /// instances. A failure means the fleet is not paused; the caller must
    /// resume traffic.
    async fn stop_traffic(&mut self) -> Result<(), Error> {
        maintenance_mode::start(None);
        self.stopped_traffic = true;
        super::ee::stop_traffic(None).await?;
        Ok(())
    }

    /// Resume local traffic, then ask the control plane to resume the other
    /// instances. The control plane hook retries until the request succeeds.
    async fn resume_traffic(&mut self) {
        if self.stopped_traffic {
            maintenance_mode::stop(None);
            if let Err(err) = super::ee::resume_traffic(None).await {
                error!(
                    "[cutover] maintenance mode not disabled across the fleet: {}",
                    err
                );
            }

            self.stopped_traffic = false;
        }
    }

    /// Leave the traffic stopped when this barrier is dropped.
    fn keep_traffic_stopped(mut self) {
        self.stopped_traffic = false;
    }
}

impl Drop for MaintenanceMode {
    fn drop(&mut self) {
        // Drop cannot await: release the local barrier synchronously so an
        // aborted task cannot leave traffic stopped.
        if self.stopped_traffic {
            maintenance_mode::stop(None);
        }
    }
}

/// Cutover tokens of the replication tasks currently awaiting an operator
/// `CUTOVER`, keyed by the root task id they belong to. A cutover token is
/// *separate* from the task's `STOP_TASK` cancellation token — signalling it
/// means "cut over", not "abandon".
static CUTOVERS: LazyLock<DashMap<TaskId, CancellationToken>> = LazyLock::new(DashMap::new);

/// Guard held by a running replication task: removes its cutover
/// registration on drop. Awaiting [CutoverWaiter::requested]
/// resolves when an operator `CUTOVER` targets the task.
struct CutoverWaiter {
    root_id: TaskId,
    token: CancellationToken,
}

impl CutoverWaiter {
    /// Register a task (by its `root_id`) to receive operator cutovers for
    /// as long as the returned guard is held.
    fn register(root_id: TaskId) -> Self {
        let token = CancellationToken::new();
        CUTOVERS.insert(root_id, token.clone());
        Self { root_id, token }
    }

    /// Wait until a cutover is requested for this task. The token latches, so
    /// a cutover that arrived earlier is delivered immediately.
    async fn requested(&self) {
        self.token.cancelled().await;
    }

    /// Replace the latched token, so that the next cutover needs a new `CUTOVER`.
    fn rearm(&mut self) {
        self.token = CancellationToken::new();
        CUTOVERS.insert(self.root_id, self.token.clone());
    }
}

impl Drop for CutoverWaiter {
    fn drop(&mut self) {
        CUTOVERS.remove(&self.root_id);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    // Serialize tests that touch the process-global `CUTOVERS` map so they
    // never observe each other's registrations under a multi-threaded harness.
    static CUTOVER_TEST_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
        std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

    #[tokio::test]
    async fn cutover_delivers_even_when_buffered() {
        let _guard = CUTOVER_TEST_LOCK.lock().await;
        // Cutover lands before the task awaits: still delivered (latches).
        let waiter = CutoverWaiter::register(TaskId::new(1));
        assert!(
            ReplicationTask::trigger_cutover(Some(TaskId::new(1))),
            "the named task must receive the cutover"
        );

        tokio::time::timeout(Duration::from_secs(1), waiter.requested())
            .await
            .expect("buffered cutover was not delivered");
    }

    #[tokio::test]
    async fn cutover_targets_only_the_named_task() {
        let _guard = CUTOVER_TEST_LOCK.lock().await;
        // A cutover for one id must never disturb a task registered under a
        // different id — the whole point of keying by task id.
        let waiter = CutoverWaiter::register(TaskId::new(7));

        assert!(
            !ReplicationTask::trigger_cutover(Some(TaskId::new(8))),
            "no task is registered under id 8"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), waiter.requested())
                .await
                .is_err(),
            "a cutover for a different id leaked to this task"
        );

        assert!(ReplicationTask::trigger_cutover(Some(TaskId::new(7))));
        tokio::time::timeout(Duration::from_secs(1), waiter.requested())
            .await
            .expect("targeted cutover was not delivered");
    }

    #[tokio::test]
    async fn cutover_without_id_targets_the_first_task() {
        let _guard = CUTOVER_TEST_LOCK.lock().await;
        // No id: the lowest-id (first) registered task is cut over, and only
        // it.
        let first = CutoverWaiter::register(TaskId::new(3));
        let second = CutoverWaiter::register(TaskId::new(9));

        assert!(
            ReplicationTask::trigger_cutover(None),
            "the first registered task must be cut over"
        );

        tokio::time::timeout(Duration::from_secs(1), first.requested())
            .await
            .expect("the first task was not cut over");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), second.requested())
                .await
                .is_err(),
            "cutover(None) disturbed a task other than the first"
        );
    }

    #[tokio::test]
    async fn cutover_does_not_leak_to_the_next_task() {
        let _guard = CUTOVER_TEST_LOCK.lock().await;
        // A cutover to a task that never consumes it must die with that task,
        // never reaching the next one. Regression guard for the signal leak.
        {
            let first = CutoverWaiter::register(TaskId::new(1));
            assert!(ReplicationTask::trigger_cutover(Some(TaskId::new(1))));
            drop(first); // ends without ever awaiting `requested()`
        }

        let next = CutoverWaiter::register(TaskId::new(2));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), next.requested())
                .await
                .is_err(),
            "stale cutover leaked into the next replication task"
        );
    }

    #[tokio::test]
    async fn cutover_with_no_task_is_rejected() {
        let _guard = CUTOVER_TEST_LOCK.lock().await;
        // Nothing registered: `CUTOVER` (with or without an id) is rejected.
        assert!(!ReplicationTask::trigger_cutover(None));
        assert!(!ReplicationTask::trigger_cutover(Some(TaskId::new(404))));
    }

    static MAINTENANCE_TEST_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
        std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

    fn traffic_stopped() -> bool {
        maintenance_mode::waiter("pgdog").is_some()
    }

    #[tokio::test]
    async fn maintenance_guard_stops_and_resumes_traffic() {
        let _guard = MAINTENANCE_TEST_LOCK.lock().await;
        let mut maintenance = MaintenanceMode::new();
        assert!(!traffic_stopped());

        maintenance
            .stop_traffic()
            .await
            .expect("no control client in tests");
        assert!(traffic_stopped());

        maintenance.resume_traffic().await;
        assert!(!traffic_stopped());

        maintenance.resume_traffic().await;
        assert!(!traffic_stopped());
    }

    #[tokio::test]
    async fn dropping_the_maintenance_guard_resumes_traffic() {
        let _guard = MAINTENANCE_TEST_LOCK.lock().await;
        let mut maintenance = MaintenanceMode::new();
        maintenance
            .stop_traffic()
            .await
            .expect("no control client in tests");
        assert!(traffic_stopped());

        drop(maintenance);
        assert!(!traffic_stopped());
    }
}
