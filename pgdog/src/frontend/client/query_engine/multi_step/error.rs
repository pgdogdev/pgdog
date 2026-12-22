use thiserror::Error;

use std::time::Duration;

use crate::{
    net::ErrorResponse,
    util::{human_bytes, time::human_duration},
};

#[derive(Debug, Error)]
pub(crate) enum Error {
    #[error("{0}")]
    Update(#[from] UpdateError),

    #[error("{0}")]
    Subquery(#[from] SubqueryError),

    #[error("parser: {0}")]
    Parser(Box<crate::frontend::router::parser::Error>),

    #[error("frontend: {0}")]
    Frontend(Box<crate::frontend::Error>),

    #[error("backend: {0}")]
    Backend(#[from] crate::backend::Error),

    #[error("rewrite: {0}")]
    Rewrite(#[from] crate::frontend::router::parser::rewrite::statement::Error),

    #[error("router: {0}")]
    Router(#[from] crate::frontend::router::Error),

    #[error("{0}")]
    Execution(Box<ErrorResponse>),

    #[error("net: {0}")]
    Net(#[from] crate::net::Error),

    #[error("sql parser: {0}")]
    SqlParser(#[from] pg_raw_parse::error::Error),

    #[error("unique id: {0}")]
    UniqueId(#[from] crate::unique_id::Error),
}

#[derive(Debug, Error)]
pub(crate) enum SubqueryError {
    #[error("subquery is returning a column with an unsupported data type")]
    SubqueryReturningUnsupportedColumn,

    #[error(
        "rows fetched for cross-shard subquery, CTE or JOIN are too large (more than {})",
        human_bytes(*.limit)
    )]
    FetchTooLarge { limit: usize },

    #[error(
        "rows fetched for cross-shard subquery, CTE or JOIN took too long (more than {})",
        human_duration(*.timeout)
    )]
    FetchTooSlow { timeout: Duration },

    #[error("cross-shard recursive CTEs with SEARCH or CYCLE clauses are not supported")]
    RecursiveCteWithSearchOrCycle,

    #[error(
        "cross-shard recursive CTEs with UNION are not supported if a column has a type whose equal values can have different bytes than each other (e.g., numeric, real or interval)"
    )]
    RecursiveCteUnionWithNumeric,

    #[error(
        "cross-shard recursive CTEs are not supported if the recursive member is cross-shard and the query has one or more of [LIMIT, OFFSET, DISTINCT, GROUP BY, HAVING, an aggregate or a window function]"
    )]
    RecursiveCteWithLimit,
}

#[derive(Debug, Error)]
pub(crate) enum UpdateError {
    #[error("sharding key updates are forbidden")]
    Disabled,

    #[error("sharding key update must be executed inside a transaction")]
    TransactionRequired,

    #[error("sharding key update intermediate query has no route")]
    NoRoute,

    #[error("sharding key update changes more than one row ({0})")]
    TooManyRows(usize),

    #[error("sharding key update would move a row referenced by an ON DELETE foreign key")]
    ForeignKeyOnDelete,
}

impl From<crate::frontend::Error> for Error {
    fn from(value: crate::frontend::Error) -> Self {
        Self::Frontend(Box::new(value))
    }
}

impl From<crate::frontend::router::parser::Error> for Error {
    fn from(value: crate::frontend::router::parser::Error) -> Self {
        Self::Parser(Box::new(value))
    }
}

impl From<ErrorResponse> for Error {
    fn from(value: ErrorResponse) -> Self {
        Self::Execution(Box::new(value))
    }
}
