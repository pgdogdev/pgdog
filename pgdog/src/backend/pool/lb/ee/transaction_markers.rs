use pgdog_stats::Lsn;
use pgdog_util::SharedStr;

use super::super::{Error, transaction_markers::Key};

pub(in super::super) async fn sync_markers(
    key: impl IntoIterator<Item = SharedStr>,
    database_name: &SharedStr,
    lsn: Lsn,
) -> Result<(), Error> {
    Ok(())
}
