use std::collections::HashMap;
use std::time::SystemTime;

use derive_more::{Display, FromStr, FromStrError};

use pgdog_stats::{CommandKind, Databases, InstanceId, ReshardingId, RunId, TaskId, run_id};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::publisher::{Permanent, ReplicationSlot};
use super::{Error, RecordMismatch, ResumeRefusal};
use crate::backend::{
    Cluster,
    pool::{Address, LbRequest},
};

pub(crate) mod copy;
mod queries;
pub(crate) mod replication;
pub(crate) mod scan;
pub(crate) mod snapshot;
mod state;
mod store;

pub(crate) use snapshot::ConfigSnapshot;
pub(crate) use state::ReshardingRunState;
pub(crate) use store::ReshardingStore;

pub(crate) async fn state_address(destination: &Cluster) -> Result<Address, Error> {
    Ok(destination
        .shards()
        .first()
        .ok_or_else(|| Error::NoPrimary)?
        .primary(&LbRequest::default())
        .await?
        .addr()
        .clone())
}

pub(crate) const RESHARDING_TABLE: &str = "resharding";
pub(crate) const RESHARDING_COPY_TABLE: &str = "resharding_copy";

/// Version of the data in [`RESHARDING_TABLE`]. Increase it on breaking changes.
pub(crate) const FORMAT_VERSION: i32 = 1;

/// What a resharding command does with its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunMode {
    /// Start a run. With `cleanup_on_cancel` false, a stop pauses it.
    Run { cleanup_on_cancel: bool },
    /// Abort the unfinished run with the same key.
    Abort,
    /// Resume the paused or crashed run with the same key.
    Resume,
}

impl Default for RunMode {
    fn default() -> Self {
        Self::Run {
            cleanup_on_cancel: true,
        }
    }
}

impl RunMode {
    pub(crate) fn cleanup_on_cancel(self) -> bool {
        matches!(
            self,
            Self::Abort
                | Self::Run {
                    cleanup_on_cancel: true
                }
        )
    }
}

/// Identifier of the specific resharding.
#[derive(Clone, Debug, Hash, Eq, PartialEq, Display)]
#[display("{databases} ({publication})")]
pub(crate) struct ReshardingKey {
    pub(crate) databases: Databases,
    pub(crate) publication: String,
}

impl ReshardingKey {
    pub(crate) fn new(databases: Databases, publication: &str) -> Self {
        Self {
            databases,
            publication: publication.to_owned(),
        }
    }
}

/// The options of a `RESHARD`, `COPY_DATA` or `data-sync` run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReshardOptions {
    /// Skip the pre- and post-data schema sync.
    pub(crate) skip_schema_sync: bool,
    /// Only replicate; skip the initial data copy.
    pub(crate) replicate_only: bool,
    /// Only copy data; skip replication.
    pub(crate) sync_only: bool,
    /// Cut over automatically once replication has caught up, instead of
    /// waiting for an operator `CUTOVER`.
    pub(crate) auto_cutover: bool,
    /// Copy only the publication's tables instead of the whole database:
    /// schema sync creates just those tables, referenced tables must exist
    /// on the destination, and replication never cuts over.
    pub(crate) tables_only: bool,
}

/// The options of a `REPLICATE` run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReplicateOptions {
    /// Cut over automatically once replication has caught up, instead of
    /// waiting for an operator `CUTOVER`.
    pub(crate) auto_cutover: bool,
}

/// The command that started the run, with its options.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Display, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub(crate) enum ReshardingCommand {
    #[display("reshard")]
    Reshard(ReshardOptions),
    #[display("replicate")]
    Replicate(ReplicateOptions),
}

impl ReshardingCommand {
    pub(crate) fn kind(&self) -> CommandKind {
        match self {
            Self::Reshard(_) => CommandKind::Reshard,
            Self::Replicate(_) => CommandKind::Replicate,
        }
    }

    pub(crate) fn copies_data(&self) -> bool {
        matches!(self, Self::Reshard(options) if !options.replicate_only)
    }
}

/// The last known stage of the resharding run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Display, FromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
#[from_str(error(Error, format_error))]
pub(crate) enum Stage {
    Initializing,
    CopyTables,
    Replication,
    Cutover,
    ReverseReplication,
}

fn format_error(err: FromStrError) -> Error {
    Error::ReshardingFormat(err.to_string())
}

/// The cluster that holds the record of a run, by the names in the current config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordCluster {
    Destination,
    Source,
}

/// The pgdog process that owns the run, and its task once the task starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TaskOwner {
    pub(crate) instance_id: InstanceId,
    pub(crate) run_id: RunId,
    pub(crate) task_id: Option<TaskId>,
}

impl TaskOwner {
    pub(crate) fn current() -> Self {
        Self {
            instance_id: InstanceId::from(crate::util::instance_id().to_owned()),
            run_id: run_id(),
            task_id: None,
        }
    }
}

/// A single row record for the one resharding process.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ReshardingRecord {
    pub(crate) id: ReshardingId,
    pub(crate) key: ReshardingKey,
    pub(crate) command: ReshardingCommand,
    pub(crate) slot_name: String,
    pub(crate) stage: Stage,
    pub(crate) config: ConfigSnapshot,
    pub(crate) owner: TaskOwner,
    pub(crate) format_version: i32,
    pub(crate) started_at: SystemTime,
    pub(crate) resumed_at: Option<SystemTime>,
}

impl ReshardingRecord {
    /// The record of a new run, before its first stage.
    pub(crate) fn new(
        key: ReshardingKey,
        command: ReshardingCommand,
        slot_name: String,
        config: ConfigSnapshot,
    ) -> Self {
        Self {
            id: ReshardingId::generate(),
            key,
            command,
            slot_name,
            stage: Stage::Initializing,
            config,
            owner: TaskOwner::current(),
            format_version: FORMAT_VERSION,
            started_at: SystemTime::now(),
            resumed_at: None,
        }
    }

    pub(crate) fn matches(
        &self,
        command: CommandKind,
        slot: Option<&str>,
    ) -> Result<(), RecordMismatch> {
        if self.command.kind() != command {
            return Err(RecordMismatch::Command {
                stored: self.command.to_string(),
                given: command.to_string(),
            });
        }
        match slot {
            Some(slot) if slot != self.slot_name => Err(RecordMismatch::Slot {
                stored: self.slot_name.clone(),
                given: slot.to_owned(),
            }),
            _ => Ok(()),
        }
    }

    /// Why this record, found on `cluster`, cannot resume at its stage.
    pub(crate) fn resume_refusal(&self, cluster: RecordCluster) -> Option<ResumeRefusal> {
        match (cluster, self.stage) {
            (RecordCluster::Destination, Stage::ReverseReplication) => {
                Some(ResumeRefusal::ConfigNotSwapped)
            }
            (RecordCluster::Destination, _) => None,
            (RecordCluster::Source, Stage::Cutover | Stage::ReverseReplication) => {
                Some(ResumeRefusal::ReversePhase)
            }
            (RecordCluster::Source, _) => Some(ResumeRefusal::RecordOnSource),
        }
    }

    /// Refuse a resume of this record, found on `cluster`, by `command` with
    /// `slot_name` and `config`. A refusal by stage logs what the operator must do.
    pub(crate) fn validate_resume(
        &self,
        cluster: RecordCluster,
        command: ReshardingCommand,
        slot_name: &str,
        config: &ConfigSnapshot,
    ) -> Result<(), Error> {
        if let Some(reason) = self.resume_refusal(cluster) {
            warn!(
                "resharding {} cannot resume at stage {}: {reason}; {}",
                self.key,
                self.stage,
                reason.help(&self.key.databases)
            );
            return Err(Error::ReshardingNotResumable {
                key: self.key.clone(),
                stage: self.stage,
                reason,
            });
        }
        if self.command != command {
            return Err(RecordMismatch::Command {
                stored: command_text(&self.command),
                given: command_text(&command),
            }
            .into());
        }
        if self.slot_name != slot_name {
            return Err(RecordMismatch::Slot {
                stored: self.slot_name.clone(),
                given: slot_name.to_owned(),
            }
            .into());
        }
        self.config
            .validate_equal(config)
            .map_err(|err| RecordMismatch::Config(err).into())
    }
}

fn command_text(command: &ReshardingCommand) -> String {
    serde_json::to_string(command).expect("command is valid JSON")
}

pub(crate) async fn existing_slots(
    source: &Cluster,
    publication: &str,
    slot_name: &str,
) -> Result<HashMap<usize, ReplicationSlot<Permanent>>, Error> {
    let mut slots = HashMap::new();
    for (number, shard) in source.shards().iter().enumerate() {
        let addr = shard.primary(&LbRequest::default()).await?.addr().clone();
        let slot =
            ReplicationSlot::new_permanent(publication, &addr, Some(slot_name.to_owned()), number);
        match slot.verify_exists().await {
            Ok(()) | Err(Error::ReplicationSlotWalLost(_)) => {
                slots.insert(number, slot);
            }
            Err(Error::MissingReplicationSlot(_)) => (),
            Err(err) => return Err(err),
        }
    }
    Ok(slots)
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn stage_round_trips_its_stored_text_in_pipeline_order() {
        let stages = [
            (Stage::Initializing, "initializing"),
            (Stage::CopyTables, "copy_tables"),
            (Stage::Replication, "replication"),
            (Stage::Cutover, "cutover"),
            (Stage::ReverseReplication, "reverse_replication"),
        ];
        for (stage, text) in stages {
            assert_eq!(stage.to_string(), text);
            assert_eq!(text.parse::<Stage>().unwrap(), stage);
        }
        for pair in stages.windows(2) {
            assert!(pair[0].0 < pair[1].0, "{} < {}", pair[0].1, pair[1].1);
        }
        assert!(matches!(
            "new_stage".parse::<Stage>(),
            Err(Error::ReshardingFormat(_))
        ));
    }

    #[test]
    fn resume_depends_on_the_record_cluster_and_stage() {
        let record = super::store::test::row(super::store::test::key("resume"));
        let not_swapped = Some(ResumeRefusal::ConfigNotSwapped);
        let reverse = Some(ResumeRefusal::ReversePhase);
        let on_source = Some(ResumeRefusal::RecordOnSource);
        let cases = [
            (RecordCluster::Destination, Stage::Initializing, None),
            (RecordCluster::Destination, Stage::CopyTables, None),
            (RecordCluster::Destination, Stage::Replication, None),
            (RecordCluster::Destination, Stage::Cutover, None),
            (
                RecordCluster::Destination,
                Stage::ReverseReplication,
                not_swapped,
            ),
            (RecordCluster::Source, Stage::Initializing, on_source),
            (RecordCluster::Source, Stage::CopyTables, on_source),
            (RecordCluster::Source, Stage::Replication, on_source),
            (RecordCluster::Source, Stage::Cutover, reverse),
            (RecordCluster::Source, Stage::ReverseReplication, reverse),
        ];
        for (cluster, stage, expected) in cases {
            let record = ReshardingRecord {
                stage,
                ..record.clone()
            };
            let reason = match record.validate_resume(
                cluster,
                record.command,
                &record.slot_name,
                &record.config,
            ) {
                Ok(()) => None,
                Err(Error::ReshardingNotResumable { reason, .. }) => Some(reason),
                Err(err) => panic!("{cluster:?} {stage}: {err}"),
            };
            assert_eq!(reason, expected, "{cluster:?} {stage}");
        }
    }
}
