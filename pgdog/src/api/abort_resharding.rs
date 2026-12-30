#![allow(clippy::large_futures)]

use pgdog_stats::{AbortReshardingDefinition, CommandKind, TaskDefinition, TaskStatus};
use tracing::info;

use crate::api::Task;
use crate::api::task::TaskContext;
use crate::backend::replication::logical::Error;
use crate::backend::replication::logical::controller::{Raw, ReshardingController};

#[derive(Debug)]
pub(crate) struct AbortReshardingTask {
    controller: ReshardingController<Raw>,
    command: CommandKind,
}

impl AbortReshardingTask {
    pub(crate) async fn with_stopped_run(
        controller: ReshardingController<Raw>,
        command: CommandKind,
    ) -> Result<Self, Error> {
        controller.stopped_run_record(command).await?;
        Ok(Self {
            controller,
            command,
        })
    }
}

impl Task for AbortReshardingTask {
    type Status = TaskStatus;
    type Output = ();
    type Error = Error;

    fn definition(&self) -> impl Into<TaskDefinition> {
        AbortReshardingDefinition {
            databases: self.controller.databases(),
            command: self.command,
        }
    }

    async fn run(self, _ctx: TaskContext<Self>) -> Result<(), Error> {
        let record = self.controller.abort_run(self.command).await?;
        info!("resharding {} aborted", record.key);
        Ok(())
    }
}
