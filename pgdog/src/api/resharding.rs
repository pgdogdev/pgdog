//! Reshard / migration composer task.
//!
//! Composes the full migration from a source database to a target.
//! `RESHARD` runs schema sync, data copy, replication, and automatic cutover.
//! The manual admin flow uses `COPY_DATA` without automatic cutover.
//! The CLI `data_sync` command selects stages through its options.

use std::time::Duration;

use tracing::warn;

use crate::api::copy_data::CopyDataTask;
use crate::api::replication::{ReplicationOptions, ReplicationTask};
use crate::api::schema_sync::{SchemaSyncPhase, SchemaSyncTask};
use crate::api::synchronize_tables::SynchronizeTablesTask;
use crate::api::task::TaskContext;
use crate::api::{ReshardingError, Task, run_task};
use crate::backend::replication::logical::controller::ReshardingController;
use crate::backend::replication::logical::run::ReshardOptions;
use crate::config::config;
use pgdog_stats::{ReshardDefinition, ReshardStatus, TaskDefinition};

/// Run the full migration from a source database to a target.
/// Restore pre-data schema, copy data, restore post-data schema, then synchronize tables.
/// With `auto_cutover`, also perform the cutover.
#[derive(Debug, bon::Builder)]
pub(crate) struct ReshardTask {
    pub(crate) run: ReshardingController,
    pub(crate) options: ReshardOptions,
}

impl Task for ReshardTask {
    type Status = ReshardStatus;
    type Output = ();
    type Error = ReshardingError;

    fn cancel_timeout() -> Duration {
        Duration::from_secs(60)
    }

    fn definition(&self) -> impl Into<TaskDefinition> {
        ReshardDefinition {
            databases: self.run.state().databases(),
            skip_schema_sync: self.options.skip_schema_sync,
            replicate_only: self.options.replicate_only,
            sync_only: self.options.sync_only,
            auto_cutover: self.options.auto_cutover,
            cleanup_on_cancel: self.run.state().cleanup_on_cancel(),
            run: Some(self.run.state().run().id()),
            resume: self.run.state().resumed(),
        }
    }

    async fn run(self, ctx: TaskContext<Self>) -> Result<(), ReshardingError> {
        let cancel = ctx.cancellation_token();
        let options = self.options;
        let cutover = options.cutover_mode();
        let run = self.run;
        let state = run.state().clone();
        let schema_sync = SchemaSyncTask::builder()
            .publication_tables_only(options.tables_only)
            .databases(state.databases())
            .publication(state.publication().to_owned());

        let mut copied = false;
        let mut replicated = false;
        let mut result: Result<(), ReshardingError> = Box::pin(async {
            run.claim(ctx.root_id()).await?;

            // Pre-data schema sync, unless skipped. It runs inside the cleanup
            // guard below, so a failure here also reaches the cleanup.
            if !options.skip_schema_sync {
                ctx.set_status(ReshardStatus::SchemaSync);
                ctx.run(
                    schema_sync
                        .clone()
                        .phase(SchemaSyncPhase::Pre)
                        .ignore_errors(true)
                        .build(),
                )
                .await?;

                // The pre-data sync changed the destination's schema, so its pools
                // reloaded. `SchemaSync::reload_destination` refreshes only its own
                // cluster refs, so the state still holds stale ones.
                state.reload()?;
            }

            // Replicate-only continues an earlier copy.
            copied = options.replicate_only;

            // Copy the data, unless replicate-only.
            if !options.replicate_only {
                ctx.set_status(ReshardStatus::SyncingData);
                ctx.run(
                    CopyDataTask::builder()
                        .state(state.clone())
                        .format(config().config.general.resharding_copy_format)
                        .build(),
                )
                .await?;
                copied = true;
            }

            // Post-data schema sync (secondary indexes, constraints): the
            // second half of schema sync, after the bulk load.
            // It reuses dump schema from the earlier schema_sync
            // calls if they were executed.
            if !options.skip_schema_sync {
                ctx.set_status(ReshardStatus::FinalizingSchema);
                ctx.run(
                    schema_sync
                        .clone()
                        .phase(SchemaSyncPhase::Post)
                        .ignore_errors(options.replicate_only)
                        .build(),
                )
                .await?;
            }

            if !options.replicate_only {
                ctx.set_status(ReshardStatus::SynchronizingTables);
                ctx.run(SynchronizeTablesTask {
                    state: state.clone(),
                })
                .await?;
            }

            // Replication, unless sync-only.
            if !options.sync_only {
                // data_sync / schema sync can run for hours; pools may have
                // reloaded. Re-fetch live cluster refs before replicating.
                state.reload()?;

                // The replication reports its stages as this task's status and
                // its subtasks attach to this task. `auto_cutover` (reshard)
                // cuts over on its own; otherwise it runs until an operator
                // `CUTOVER`/`STOP_TASK`. A stop in a forward phase resolves to
                // `Err(ReplicationAborted)` and runs the cleanup below; a stop
                // in a reverse phase resolves to `Ok`, because the migration
                // is already complete.
                let replication = Box::pin(ReplicationTask::run_inline(
                    &run,
                    ReplicationOptions::builder()
                        .cutover(cutover)
                        .schema_sync(schema_sync.clone())
                        .validate(!options.skip_schema_sync && !options.replicate_only)
                        .build(),
                    &ctx,
                ))
                .await;
                replicated = true;
                replication?;
            }

            Ok(())
        })
        .await;

        let stopped = result.is_err() || (!replicated && cancel.is_cancelled());
        let ended = if stopped {
            // With cleanup_on_cancel true, drop the slots this run created and
            // all its origins, then delete the row. With false, keep them and
            // pause the run. A live run keeps the slots that existed before it.
            run.stop().await
        } else if options.sync_only {
            // Without replication, a later run need these slots to stay.
            run.close_keeping_slots().await
        } else {
            run.close().await
        };
        if let Err(err) = ended {
            if stopped {
                warn!("failed to clean up the resharding run: {err}");
            } else {
                result = Err(err.into());
            }
        }

        if options.tables_only && copied {
            // There's no cutover, so run the cutover phase here to set the
            // tables' sequences. It's a separate task because a stop cancels
            // this one and every subtask.
            let sequences = run_task(
                schema_sync
                    .phase(SchemaSyncPhase::Cutover)
                    .ignore_errors(true)
                    .build(),
            )
            .await;
            if let Err(err) = sequences {
                warn!("failed to sync sequences: {err}");
            }
        }

        result
    }
}
