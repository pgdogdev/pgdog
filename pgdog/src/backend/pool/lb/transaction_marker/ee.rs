use super::super::Error;
use pgdog_stats::Lsn;

#[allow(unused)]
pub(super) async fn broadcast_marker(marker: &str, lsn: Lsn) -> Result<(), Error> {
    Ok(())
}
