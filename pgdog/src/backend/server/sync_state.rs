use crate::parameters::ParametersSync;

use super::*;

pub(super) struct ClientServerSyncState<'a> {
    pub(super) sync: ParametersSync<'a>,
    pub(super) queries: Vec<Query>,
}

impl ClientServerSyncState<'_> {
    pub(super) fn is_dirty(&self) -> bool {
        !self.queries.is_empty()
    }

    pub(super) fn queries(&self) -> &[Query] {
        &self.queries
    }
}
