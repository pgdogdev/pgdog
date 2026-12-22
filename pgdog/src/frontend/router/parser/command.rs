use super::*;
use crate::{
    frontend::{BufferedQuery, client::TransactionType},
    net::parameter::ParameterValue,
};
use lazy_static::lazy_static;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SetParam {
    pub(crate) name: String,
    pub(crate) value: Option<ParameterValue>,
    pub(crate) local: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiscardTarget {
    All,
    Plans,
    Sequences,
    Temp,
}

/// What a `DEALLOCATE` statement releases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeallocateTarget {
    Statement(String),
    All,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnlistenTarget {
    Channel(String),
    All,
}

/// Query parser result.
#[derive(Debug, Clone)]
pub(crate) enum Command {
    Query(Route),
    Copy {
        copy: Box<CopyParser>,
        route: Route,
    },
    StartTransaction {
        query: Box<BufferedQuery>,
        transaction_type: TransactionType,
        route: Route,
    },
    CommitTransaction {
        route: Route,
    },
    RollbackTransaction {
        route: Route,
    },
    Set {
        params: Vec<SetParam>,
        route: Route,
        set_config: bool,
    },
    Split(#[allow(unused)] Vec<String>),
    ResetAll,
    InternalField {
        name: String,
        value: String,
    },
    Deallocate {
        target: DeallocateTarget,
        route: Route,
    },
    Discard {
        target: DiscardTarget,
        extended: bool,
    },
    Listen {
        channel: String,
        shard: Shard,
    },
    Notify {
        channel: String,
        payload: String,
        shard: Shard,
    },
    Unlisten(UnlistenTarget),
    UniqueId,
}

impl Command {
    pub(crate) fn route(&self) -> &Route {
        lazy_static! {
            static ref DEFAULT_ROUTE: Route =
                Route::write(ShardWithPriority::new_default_unset(Shard::All));
        }

        match self {
            Self::Query(route) => route,
            Self::Set { route, .. } => route,
            Self::StartTransaction { route, .. } => route,
            Self::Copy { route, .. } => route,
            Self::CommitTransaction { route, .. } => route,
            Self::RollbackTransaction { route, .. } => route,
            Self::Deallocate { route, .. } => route,
            _ => &DEFAULT_ROUTE,
        }
    }
}

impl Default for Command {
    fn default() -> Self {
        Command::Query(Route::write(ShardWithPriority::new_default_unset(
            Shard::All,
        )))
    }
}

impl Command {
    pub(crate) fn dry_run(self) -> Self {
        match self {
            Command::Query(mut query) => {
                query.set_shard(ShardWithPriority::new_override_dry_run(Shard::Direct(0)));
                Command::Query(query)
            }

            Command::Copy { .. } => Command::Query(Route::write(
                ShardWithPriority::new_override_dry_run(Shard::Direct(0)),
            )),
            _ => self,
        }
    }
}
