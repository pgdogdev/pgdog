use pgdog_stats::{AbortReshardingDefinition, CommandKind, TaskDefinition, TaskStatus};
use tracing::info;

use crate::api::Task;
use crate::api::task::TaskContext;
use crate::backend::replication::logical::Error;
use crate::backend::replication::logical::resharding_state::ReshardingState;

#[derive(Debug)]
pub(crate) struct AbortReshardingTask {
    state: ReshardingState,
    command: CommandKind,
    slot: Option<String>,
}

impl AbortReshardingTask {
    pub(crate) async fn with_stopped_run(
        state: ReshardingState,
        command: CommandKind,
        slot: Option<String>,
    ) -> Result<Self, Error> {
        state.stopped_run_record(command, slot.as_deref()).await?;
        Ok(Self {
            state,
            command,
            slot,
        })
    }
}

impl Task for AbortReshardingTask {
    type Status = TaskStatus;
    type Output = ();
    type Error = Error;

    fn definition(&self) -> impl Into<TaskDefinition> {
        AbortReshardingDefinition {
            databases: self.state.databases(),
            command: self.command,
        }
    }

    async fn run(self, _ctx: TaskContext<Self>) -> Result<(), Error> {
        let record = self
            .state
            .abort_run(self.command, self.slot.as_deref())
            .await?;
        info!("resharding {} aborted", record.key);
        Ok(())
    }
}
