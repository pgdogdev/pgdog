use std::{
    collections::HashSet,
    ops::{Deref, DerefMut},
};

use pgdog_util::SharedStr;

use super::Route;

pub(crate) type TransactionMarker = SharedStr;

#[derive(Debug, Default, Clone)]
pub(crate) struct TransactionMarkers {
    markers: HashSet<TransactionMarker>,
}

impl Deref for TransactionMarkers {
    type Target = HashSet<TransactionMarker>;

    fn deref(&self) -> &Self::Target {
        &self.markers
    }
}

impl DerefMut for TransactionMarkers {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.markers
    }
}

impl TransactionMarkers {
    pub(crate) fn check_and_save(&mut self, route: &Route) {
        if let Some(marker) = route.transaction_marker.clone() {
            self.markers.insert(marker);
        }
    }

    pub(crate) fn new(marker: Option<TransactionMarker>) -> Self {
        let mut markers = HashSet::new();
        if let Some(marker) = marker {
            markers.insert(marker);
        }
        Self { markers }
    }
}
