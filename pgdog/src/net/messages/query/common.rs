use once_cell::sync::Lazy;

use super::Query;

static COMMIT: Lazy<Query> = Lazy::new(|| Query::new("COMMIT"));
static ROLLBACK: Lazy<Query> = Lazy::new(|| Query::new("ROLLBACK"));
static GET_LSN: Lazy<Query> = Lazy::new(|| {
    Query::new(
        "SELECT
            CASE
                WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                ELSE pg_current_wal_lsn()
            END",
    )
});

impl Query {
    pub(crate) fn new_commit() -> Self {
        COMMIT.clone()
    }

    pub(crate) fn new_rollback() -> Self {
        ROLLBACK.clone()
    }

    pub(crate) fn new_get_lsn() -> Self {
        GET_LSN.clone()
    }
}
