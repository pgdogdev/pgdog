use std::collections::BTreeSet;

use pgdog_stats::Lsn;
use pgdog_util::SharedStr;

use crate::{
    backend::pool::{connection::ConnectResult, lb::transaction_marker},
    frontend::router::Route,
};

#[derive(Default, Debug, Clone)]
pub(super) struct TransactionMarkers {
    markers: BTreeSet<SharedStr>,
    lsn: Option<Lsn>,
    on_primary: bool,
}

impl TransactionMarkers {
    pub(super) fn check_for_marker(&mut self, route: &Route) {
        // Only record transaction markers if we're executing on the primary database.
        if !self.on_primary {
            return;
        }

        if let Some(ref marker) = route.transaction_marker {
            self.markers.insert(marker.clone());
        }
    }

    pub(super) fn handle_connected(&mut self, connect_result: &ConnectResult) {
        if connect_result.connected_to_primary() {
            self.on_primary = true;
        }
    }

    pub(super) fn has_markers(&self) -> bool {
        !self.markers.is_empty()
    }

    pub(super) fn set_lsn(&mut self, lsn: Option<Lsn>) {
        self.lsn = lsn;
    }

    pub(super) async fn transaction_ended(&mut self) -> Result<(), super::Error> {
        if let Some(lsn) = self.lsn.take() {
            for marker in &self.markers {
                transaction_marker::MARKERS
                    .record_marker(marker, lsn)
                    .await?;
            }
        }

        self.markers.clear();
        self.on_primary = false;

        Ok(())
    }
}
