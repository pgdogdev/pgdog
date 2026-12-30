use std::{
    collections::HashSet,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use pgdog_util::SharedStr;

use super::Route;

/// Identifiers supplied by one transaction marker directive.
pub(crate) type TransactionMarker = Arc<Vec<SharedStr>>;

#[derive(Debug, Default, Clone)]
pub(crate) struct TransactionMarkers {
    markers: HashSet<SharedStr>,
}

impl Deref for TransactionMarkers {
    type Target = HashSet<SharedStr>;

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
        if let Some(markers) = &route.transaction_marker {
            self.markers.extend(markers.iter().cloned());
        }
    }

    pub(crate) fn new(markers: Option<TransactionMarker>) -> Self {
        let mut result = Self::default();
        if let Some(markers) = markers {
            result.markers.extend(markers.iter().cloned());
        }
        result
    }
}
