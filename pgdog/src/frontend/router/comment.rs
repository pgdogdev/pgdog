use pgdog_stats::Lsn;

use crate::config::Role;
use crate::frontend::router::parser::TransactionMarker;
use crate::frontend::router::sharding::ShardOrLookup;

/// Information that was parsed from a comment on the query string received
/// from a client
#[derive(Debug, Clone, Default)]
pub(in crate::frontend) struct RoutingComment {
    pub(super) shard: Option<ShardOrLookup>,
    pub(super) role: Option<Role>,
    pub(super) sharding_key: Option<String>,
    pub(super) lsn: Option<Lsn>,
    pub(super) label: Option<String>,
    pub(super) txn_marker: Option<TransactionMarker>,
}

impl RoutingComment {
    // FIXME: Remove when const `Default` is stable
    pub(super) const fn empty() -> Self {
        Self {
            shard: None,
            role: None,
            sharding_key: None,
            lsn: None,
            label: None,
            txn_marker: None,
        }
    }
}
