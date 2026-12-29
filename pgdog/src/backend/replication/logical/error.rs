use std::fmt;
use std::num::ParseIntError;

use derive_more::{Display, Error};

use crate::util::{docs_url, sync::worker_pool};
use crate::{backend::replication::publisher::PublicationTable, net::ErrorResponse};

use super::run::snapshot::ConfigMismatch;
use super::run::{ReshardingKey, Stage};
use pgdog_stats::Databases;

#[derive(Debug, Display, Error)]
pub(crate) enum RecordMismatch {
    #[display("resharding command is \"{stored}\", not \"{given}\"")]
    Command { stored: String, given: String },
    #[display("resharding slot is \"{stored}\", not \"{given}\"")]
    Slot { stored: String, given: String },
    #[display(
        "sharding config changed since the resharding started: {}",
        _0.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
    )]
    Config(#[error(ignore)] Vec<ConfigMismatch>),
}

/// Why a resume is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Display)]
pub(crate) enum ResumeRefusal {
    #[display("the config is not swapped")]
    ConfigNotSwapped,
    #[display("the reverse phase cannot resume")]
    ReversePhase,
    #[display("the record is on the source before the cutover")]
    RecordOnSource,
}

impl ResumeRefusal {
    /// What the operator must do to continue the run.
    pub(crate) fn help(&self, databases: &Databases) -> String {
        let Databases {
            source,
            destination,
        } = databases;
        match self {
            Self::ConfigNotSwapped => format!(
                "the saved state says the cutover is complete, but the config does not match it; for troubleshooting, see {}",
                docs_url(CUTOVER_DOCS)
            ),
            Self::ReversePhase => "abort it with WITH (abort)".to_owned(),
            Self::RecordOnSource => format!(
                "check that \"{source}\" and \"{destination}\" in pgdog.toml point to the clusters of the run"
            ),
        }
    }
}

pub(crate) const CUTOVER_DOCS: &str = "features/sharding/resharding/cutover/";

/// The kind of validation failure, decoupled from which table it occurred on.
#[derive(Debug, Display)]
pub(crate) enum TableValidationErrorKind {
    #[display("has no replica identity columns")]
    NoIdentityColumns,
    #[display(
        "REPLICA IDENTITY NOTHING, UPDATE/DELETE carry no row identity and cannot be replicated; set it to DEFAULT, INDEX, or FULL"
    )]
    ReplicaIdentityNothing,
    #[display(
        "REPLICA IDENTITY FULL on a non-sharded table requires a unique index on the destination; add a unique index on the source or destination, use REPLICA IDENTITY USING INDEX on the source, or shard the table"
    )]
    FullIdentityOmniNoUniqueIndex,
}

/// A single table-level validation failure.
#[derive(Debug, Display, Error)]
#[display("table {table_name}: {kind}")]
pub(crate) struct TableValidationError {
    pub(crate) table_name: String,
    pub(crate) kind: TableValidationErrorKind,
}

/// Newtype that `Display`s a slice of `TableValidationError` as a human-readable list.
#[derive(Debug, Error)]
pub(crate) struct TableValidationErrors(#[error(ignore)] pub(crate) Vec<TableValidationError>);

impl fmt::Display for TableValidationErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Table validation failed:")?;
        for err in &self.0 {
            write!(f, "\n\t{err}")?;
        }
        Ok(())
    }
}

/// Sort `errors` by table display name and return `Err(TableValidation)` if non-empty,
/// otherwise continue. Mirrors `anyhow::ensure!` — uses `return` to exit the calling fn.
///
/// Only valid inside a function that returns `Result<_, Error>`.
macro_rules! ensure_validation {
    ($errors:expr_2021) => {{
        let mut __errors = $errors;
        if !__errors.is_empty() {
            __errors.sort_by_key(|e| e.table_name.clone());
            __errors.dedup_by(|a, b| a.table_name == b.table_name);
            return Err(
                $crate::backend::replication::logical::Error::TableValidation(
                    $crate::backend::replication::logical::TableValidationErrors(__errors),
                ),
            );
        }
    }};
}
// export macro
pub(crate) use ensure_validation;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("backend: {0}")]
    Backend(#[from] crate::backend::Error),

    #[error(
        "Resharding connection denied for user \"{user}\" on database \"{database}\": {source}.
    Check and update user permissions:
    Resharding requires SET ON PARAMETER session_replication_role, or a superuser."
    )]
    ReshardingPermissionDenied {
        user: String,
        database: String,
        #[source]
        source: Box<crate::backend::Error>,
    },

    #[error(
        "Replication origin access denied for user \"{user}\" on database \"{database}\": {source}.
    Check and update EXECUTE permissions for pg_replication_origin_* functions
    or use a superuser/rds_superuser role.
    "
    )]
    ReplicationOriginPermissionDenied {
        user: String,
        database: String,
        #[source]
        source: Box<crate::backend::Error>,
    },

    #[error(
        "Replication origin limit reached on \"{addr}\": {source}.
    For replication process pgdog requires on destination shard one replication origin for each source shard.
    To fix this, increase `max_active_replication_origins` (pg 18+) or `max_replication_slots`
    (for older pg) and restart pg, or drop unused origins
    listed in `pg_replication_origin`.
    "
    )]
    ReplicationOriginLimitExceeded {
        addr: String,
        #[source]
        source: Box<crate::backend::Error>,
    },

    #[error("pool: {0}")]
    Pool(#[from] crate::backend::pool::Error),

    #[error("router: {0}")]
    Router(#[from] crate::frontend::router::Error),
    #[error("sharding key lookup failed: {0}")]
    Lookup(String),

    #[error("net: {0}")]
    Net(#[from] crate::net::Error),

    #[error("type: {0}")]
    Type(#[from] pgdog_postgres_types::Error),

    #[error("transaction not started")]
    TransactionNotStarted,

    #[error("out of sync, got {0}")]
    OutOfSync(char),

    #[error("missing data")]
    MissingData,

    #[error("pg_error: {0}")]
    PgError(Box<ErrorResponse>),

    #[error("table \"{0}\".\"{1}\" has no replica identity")]
    NoReplicaIdentity(String, String),

    #[error("replication slot \"{0}\" doesn't exist, but it should")]
    MissingReplicationSlot(String),

    #[error("replication slot \"{0}\" lost its WAL and cannot be used")]
    ReplicationSlotWalLost(String),

    #[error("replication origin {0} doesn't exist, but it should")]
    MissingReplicationOrigin(String),

    #[error("parse int")]
    ParseInt(#[from] ParseIntError),

    #[error("shard has no primary")]
    NoPrimary,

    #[error("parser: {0}")]
    Parser(#[from] crate::frontend::router::parser::Error),

    #[error("replication timeout")]
    ReplicationTimeout,

    #[error("replication streams did not drain in time")]
    DrainTimeout,

    #[error("replication slot \"{0}\" was not dropped in time")]
    SlotDropTimeout(String),

    #[error("replication slot \"{0}\" is in use")]
    SlotInUse(String),

    #[error("replication slot name \"{name}\" is too long, it can have at most {max} bytes")]
    SlotNameTooLong { name: String, max: usize },

    #[error("replication slot \"{slot}\" confirmed {confirmed}, expected at least {expected}")]
    SlotLsnNotConfirmed {
        slot: String,
        expected: String,
        confirmed: String,
    },

    #[error("replication origin {0} is in use")]
    ReplicationOriginInUse(String),

    #[error("replication slots for \"{0}\" are already created")]
    SlotsAlreadyCreated(String),

    #[error("replication stopped before shutdown was requested")]
    ReplicationStreamStopped,

    #[error("publication \"{0}\" has no tables")]
    EmptyPublication(String),

    #[error("shard {0} has no replication slot")]
    NoReplicationSlot(usize),

    #[error("shard {0} has no replication origins")]
    NoReplicationOrigins(usize),

    #[error("shard {0} has no replication table entry")]
    NoReplicationTables(usize),

    #[error("parallel connection error")]
    ParallelConnection,

    #[error("pipelined connection task closed")]
    PipelineClosed,

    #[error("{0}")]
    TableValidation(TableValidationErrors),

    #[error("router returned incorrect command")]
    IncorrectCommand,

    #[error("schema: {0}")]
    SchemaSync(Box<crate::backend::schema::sync::error::SchemaSyncError>),

    #[error("tokio: {0}")]
    JoinError(#[from] tokio::task::JoinError),

    #[error("copy for table {0} been aborted")]
    CopyAborted(PublicationTable),

    #[error("data sync has been aborted")]
    DataSyncAborted,

    #[error("replication has been aborted")]
    ReplicationAborted,

    #[error("cutover abort timeout")]
    AbortTimeout,

    #[error("replication did not apply the source WAL written before the traffic stop in time")]
    CatchUpTimeout,

    #[error("the cutover did not finish in time")]
    CutoverTimeout,

    #[error("task is not a replication task")]
    NotReplication,

    #[error("binary format mismatch (likely int -> bigint), use text copy instead: {0}")]
    BinaryFormatMismatch(Box<ErrorResponse>),

    #[error("frontend: {0}")]
    Frontend(#[from] crate::frontend::Error),

    #[error("missing key in replication stream, out of sync")]
    MissingKey,

    #[error("Error while managing worker pool: {0}")]
    WorkerPoolError(#[from] worker_pool::Error),

    #[error("toasted identity column in UPDATE: {table} (oid {oid})")]
    ToastedIdentityColumn {
        table: String,
        oid: pgdog_postgres_types::Oid,
    },

    #[error("toasted column in PK-change UPDATE: {table} (oid {oid})")]
    ToastedRowMigration {
        table: String,
        oid: pgdog_postgres_types::Oid,
    },

    /// Source replica identity changed mid-stream: an UPDATE or DELETE arrived without an OLD pre-image
    /// while the destination expected one. Re-sync the table to recover.
    #[error(
        "FULL identity {op} on {table} (oid {oid}): missing OLD pre-image; source replica identity changed mid-stream"
    )]
    FullIdentityMissingOld {
        table: String,
        oid: pgdog_postgres_types::Oid,
        op: &'static str,
    },

    #[error("resharding {key} is owned by another session ({owner}); stop it with STOP_TASK first")]
    ReshardingLocked { key: String, owner: String },

    #[error("unsupported resharding state: {0}")]
    ReshardingFormat(String),

    #[error("resharding {key} is unfinished at stage {stage}; resume or abort it")]
    ReshardingExists { key: String, stage: String },

    #[error("only some replication slots \"{0}_<shard>\" exist; create all of them or none")]
    ReshardingSlotsPartial(String),

    #[error("no unfinished resharding {0}")]
    NoResharding(String),

    #[error("resharding {key} cannot resume at stage {stage}: {reason}")]
    ReshardingNotResumable {
        key: ReshardingKey,
        stage: Stage,
        reason: ResumeRefusal,
    },

    #[error("resharding {0} has a record on both clusters; delete the stale record by hand")]
    ReshardingRecordOnBothClusters(ReshardingKey),

    #[error(
        "destination shard {shard} has max_prepared_transactions = {max}; the table copy needs at least {required}"
    )]
    TooFewPreparedTransactions {
        shard: usize,
        max: i64,
        required: usize,
    },

    #[error(
        "copied table {table} is lost on destination shards {shards:?}; abort the resharding with WITH (abort) and start again"
    )]
    CopiedTableLost { table: String, shards: Vec<usize> },

    #[error(
        "copied tables were renamed on the source: {}; rename them back to resume",
        tables.join(", ")
    )]
    CopiedTablesRenamed { tables: Vec<String> },

    #[error(
        "replication cannot start: tables joined the publication after the copy started and have no copy: {}; resume to copy them",
        tables.join(", ")
    )]
    ReplicationWithoutCopy { tables: Vec<String> },

    #[error(
        "destination tables have rows that this resharding did not copy: {}; truncate them on the destination, then resume or restart the resharding",
        tables.join(", ")
    )]
    DestinationTablesNotEmpty { tables: Vec<String> },

    #[error(transparent)]
    RecordMismatch(#[from] RecordMismatch),
}

impl From<ErrorResponse> for Error {
    fn from(value: ErrorResponse) -> Self {
        Self::PgError(Box::new(value))
    }
}

impl From<crate::backend::schema::sync::SchemaSyncError> for Error {
    fn from(value: crate::backend::schema::sync::SchemaSyncError) -> Self {
        Self::SchemaSync(Box::new(value))
    }
}

impl From<TableValidationError> for Error {
    fn from(e: TableValidationError) -> Self {
        Self::TableValidation(TableValidationErrors(vec![e]))
    }
}

impl Error {
    /// Whether the table copy should be retried after this error.
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Net(inner) => inner.is_retryable(),
            Self::Pool(inner) => inner.is_retryable(),
            Self::Backend(inner) => inner.is_retryable(),
            // No connection yet, or primary is down.
            Self::NoPrimary => true,
            // Replication stalled; temporary slot is gone, next attempt starts fresh.
            Self::ReplicationTimeout => true,
            // Postgres sent a transient error (e.g. admin_shutdown, cannot_connect_now).
            Self::PgError(inner) => inner.is_retryable(),
            // TODO: escape-hatch when using ParallelConnection wrapper
            // the underlying error could be anything and to handler it properly
            // either the ParallelConnection wrapper should be removed or
            // the proper error should be propagated
            Self::ParallelConnection => true,
            // A pipelined shard task closed (write failed, socket died, or the
            // handle was dropped). The transaction is torn down; retry from a
            // fresh connection.
            Self::PipelineClosed => true,
            // Another session still holds the origin, e.g. a backend from
            // before a reconnect that has not exited yet.
            Self::ReplicationOriginInUse(_) => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::pool::Error as PE;
    use crate::backend::replication::publisher::PublicationTable;
    use crate::net::Error as NE;

    #[test]
    fn retryable() {
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        assert!(Error::Net(NE::Io(io)).is_retryable());
        assert!(Error::Net(NE::UnexpectedEof).is_retryable());
        assert!(Error::Pool(PE::NoPrimary).is_retryable());
        assert!(Error::Pool(PE::CheckoutTimeout).is_retryable());
        assert!(Error::NoPrimary.is_retryable());
        assert!(Error::ReplicationTimeout.is_retryable());
    }

    /// Regression: replication apply receives Postgres errors wrapped as
    /// `Backend(ExecutionError)` / `Backend(ConnectionError)`, not `PgError`.
    /// Before the fix, the Backend arm bypassed the SQLSTATE list and the publisher
    /// retry loop never fired on shard kill (57P01) -- see `copy_data/retry_test`.
    /// All three wrappers must route through `ErrorResponse::is_retryable`.
    #[test]
    fn sqlstate_classification_routes_through_all_wrappers() {
        use crate::backend::Error as BE;
        use crate::net::messages::ErrorResponse;

        fn resp(code: &str) -> ErrorResponse {
            ErrorResponse {
                code: code.into(),
                ..Default::default()
            }
        }

        type WrapperFn = fn(ErrorResponse) -> Error;
        type WrapperCase = (&'static str, WrapperFn);

        let wrappers: [WrapperCase; 3] = [
            ("PgError", |r| Error::PgError(Box::new(r))),
            ("Backend(ExecutionError)", |r| {
                Error::Backend(BE::ExecutionError(Box::new(r)))
            }),
            ("Backend(ConnectionError)", |r| {
                Error::Backend(BE::ConnectionError(Box::new(r)))
            }),
        ];

        for (label, wrap) in wrappers {
            // 57P01 admin_shutdown is the canonical retryable case (shard restart).
            assert!(
                wrap(resp("57P01")).is_retryable(),
                "{label}(57P01) must be retryable"
            );
            // 23505 unique_violation is a deterministic data error; retrying repeats it.
            assert!(
                !wrap(resp("23505")).is_retryable(),
                "{label}(23505) must NOT be retryable"
            );
        }
    }

    #[test]
    fn retryable_via_backend_wrapper() {
        use crate::backend::Error as BE;

        // IO reset wrapped as Backend — the common path for network drops during COPY.
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        assert!(Error::Backend(BE::Io(io)).is_retryable());

        // Pool couldn't hand out a connection.
        assert!(Error::Backend(BE::Pool(PE::CheckoutTimeout)).is_retryable());
        assert!(Error::Backend(BE::Pool(PE::NoPrimary)).is_retryable());
        assert!(Error::Backend(BE::Pool(PE::AllReplicasDown)).is_retryable());

        // Connection variants.
        assert!(Error::Backend(BE::NotConnected).is_retryable());
        assert!(Error::Backend(BE::ClusterNotConnected).is_retryable());
    }

    #[test]
    fn not_retryable_via_backend_wrapper() {
        use crate::backend::Error as BE;

        // Protocol violations are not transient.
        assert!(!Error::Backend(BE::ProtocolOutOfSync).is_retryable());
    }

    #[test]
    fn not_retryable() {
        assert!(!Error::CopyAborted(PublicationTable::default()).is_retryable());
        assert!(!Error::DataSyncAborted.is_retryable());
        assert!(
            !Error::from(TableValidationError {
                table_name: String::new(),
                kind: TableValidationErrorKind::NoIdentityColumns,
            })
            .is_retryable()
        );
        assert!(
            !Error::FullIdentityMissingOld {
                table: "test_table".to_string(),
                oid: pgdog_postgres_types::Oid::from(1234u32),
                op: "UPDATE",
            }
            .is_retryable()
        );
        assert!(!Error::NoReplicaIdentity("s".into(), "t".into()).is_retryable());
    }

    #[test]
    fn table_validation_error_display() {
        // Single error: header + one indented entry.
        let single = Error::from(TableValidationError {
            table_name: "\"public\".\"orders\"".into(),
            kind: TableValidationErrorKind::NoIdentityColumns,
        });
        assert_eq!(
            single.to_string(),
            "Table validation failed:\n\ttable \"public\".\"orders\": has no replica identity columns",
        );

        // Multiple errors: header + one indented line per entry.
        let multi = Error::TableValidation(TableValidationErrors(vec![
            TableValidationError {
                table_name: "\"public\".\"orders\"".into(),
                kind: TableValidationErrorKind::NoIdentityColumns,
            },
            TableValidationError {
                table_name: "\"public\".\"items\"".into(),
                kind: TableValidationErrorKind::ReplicaIdentityNothing,
            },
        ]));
        assert_eq!(
            multi.to_string(),
            "Table validation failed:\n\ttable \"public\".\"orders\": has no replica identity columns\n\ttable \"public\".\"items\": REPLICA IDENTITY NOTHING, UPDATE/DELETE carry no row identity and cannot be replicated; set it to DEFAULT, INDEX, or FULL",
        );
    }
}
