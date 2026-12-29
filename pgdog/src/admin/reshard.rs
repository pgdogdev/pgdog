//! RESHARD command.

#![allow(clippy::large_futures)]

use tracing::info;

use crate::api::abort_resharding::AbortReshardingTask;
use crate::api::resharding::ReshardTask;
use crate::api::run_task;
use crate::backend::replication::controller::{Raw, ReshardingController};
use crate::backend::replication::logical::run::{ReshardOptions, ReshardingCommand, RunMode};
use pgdog_stats::CommandKind;

use super::options::Options;
use super::prelude::*;

pub(crate) struct Reshard {
    pub(crate) from_database: String,
    pub(crate) to_database: String,
    pub(crate) publication: String,
    pub(crate) replication_slot: Option<String>,
    pub(crate) mode: RunMode,
}

#[async_trait]
impl Command for Reshard {
    fn name(&self) -> String {
        "RESHARD".into()
    }

    fn parse(sql: &str) -> Result<Self, Error> {
        let (words, mut options) = Options::parse(sql)?;

        let (from_database, to_database, publication, replication_slot) = match words[..] {
            ["reshard", from_database, to_database, publication] => {
                (from_database, to_database, publication, None)
            }
            [
                "reshard",
                from_database,
                to_database,
                publication,
                replication_slot,
            ] => (
                from_database,
                to_database,
                publication,
                Some(replication_slot),
            ),
            _ => return Err(Error::Syntax),
        };
        let mode = options.run_mode()?;
        options.finish()?;

        Ok(Self {
            from_database: from_database.to_owned(),
            to_database: to_database.to_owned(),
            publication: publication.to_owned(),
            replication_slot: replication_slot.map(str::to_owned),
            mode,
        })
    }

    async fn execute(&self) -> Result<Vec<Message>, Error> {
        let controller = ReshardingController::builder()
            .source(&self.from_database)
            .destination(&self.to_database)
            .publication(&self.publication)
            .maybe_replication_slot(self.replication_slot.clone())
            .mode(self.mode)
            .build()?;
        abort_if_requested!(self, controller, CommandKind::Reshard);
        let options = ReshardOptions {
            auto_cutover: true,
            ..Default::default()
        };
        let run = Box::pin(controller.lock(ReshardingCommand::Reshard(options))).await?;
        let task = ReshardTask::builder().run(run).options(options).build();
        info!(
            r#"resharding "{}" to "{}", publication="{}""#,
            self.from_database, self.to_database, self.publication
        );

        let task_id = run_task(task).id();

        let mut dr = DataRow::new();
        dr.add(task_id.to_string());

        Ok(vec![
            RowDescription::new(&[Field::text("task_id")]).message(),
            dr.message(),
        ])
    }
}

/// Return from the command with the abort task's reply when the command runs `WITH (abort)`.
macro_rules! abort_if_requested {
    ($command:expr, $controller:expr, $kind:expr) => {
        if $command.mode == $crate::backend::replication::logical::run::RunMode::Abort {
            return $crate::admin::reshard::abort($controller, $kind).await;
        }
    };
}
pub(super) use abort_if_requested;

pub(super) async fn abort(
    controller: ReshardingController<Raw>,
    command: CommandKind,
) -> Result<Vec<Message>, Error> {
    let task_id = run_task(AbortReshardingTask::with_stopped_run(controller, command).await?).id();

    let mut dr = DataRow::new();
    dr.add(task_id.to_string());

    Ok(vec![
        RowDescription::new(&[Field::text("task_id")]).message(),
        dr.message(),
    ])
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn parses_slot_and_run_mode() {
        for (sql, slot, mode) in [
            (
                "reshard a b pub",
                None,
                RunMode::Run {
                    cleanup_on_cancel: true,
                },
            ),
            (
                "reshard a b pub slot with (cleanup_on_cancel false)",
                Some("slot"),
                RunMode::Run {
                    cleanup_on_cancel: false,
                },
            ),
            ("reshard a b pub (abort)", None, RunMode::Abort),
            ("reshard a b pub (resume)", None, RunMode::Resume),
        ] {
            let cmd = Reshard::parse(sql).unwrap();
            assert_eq!(cmd.publication, "pub", "{sql}");
            assert_eq!(cmd.replication_slot.as_deref(), slot, "{sql}");
            assert_eq!(cmd.mode, mode, "{sql}");
        }
        assert!(matches!(
            Reshard::parse("reshard a b pub (unknown)"),
            Err(Error::InvalidOption(_))
        ));
    }
}
