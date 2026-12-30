use tokio_util::sync::CancellationToken;

use super::super::Error;
use super::super::publisher::Lsn;
use super::super::resharding_state::ReshardingState;

pub(crate) async fn prepare_replication(
    state: &ReshardingState,
    cancel: &CancellationToken,
) -> Result<(), Error> {
    state.sync_tables().await?;
    check_copied_tables(state)?;

    if !state.has_slots() {
        state.create_slots(cancel).await?;
    }

    if !state.has_origins() {
        state.create_origins().await?;
    }

    state.run().set_stage(state.replication_stage()).await
}

/// Verifies that we have the tables data after CopyData before
/// starting the replication.
fn check_copied_tables(state: &ReshardingState) -> Result<(), Error> {
    if !state.run().record().command.copies_data() || state.has_cut_over() {
        return Ok(());
    }

    let mut tables = state
        .tables()
        .into_values()
        .flatten()
        .filter(|table| table.lsn == Lsn::default())
        .map(|table| table.table.to_string())
        .collect::<Vec<_>>();

    tables.sort();
    tables.dedup();

    if tables.is_empty() {
        Ok(())
    } else {
        Err(Error::ReplicationWithoutCopy { tables })
    }
}
