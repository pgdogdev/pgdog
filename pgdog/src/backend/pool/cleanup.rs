//! Cleanup queries for servers altered by client behavior.
use std::borrow::Cow;

use once_cell::sync::Lazy;

use crate::net::{Close, Query};

use super::{super::Server, Guard};

static PREPARED: Lazy<Vec<Query>> = Lazy::new(|| vec![Query::new("DEALLOCATE ALL")]);
/// A dirty connection contains session state which can be safely discard because:
///
/// 1. It should never leak between sessions, e.g., advisory locks, temp tables
/// 2. Because we can re-create it when we check the connection out again, e.g., parameters.
///
static DIRTY: Lazy<Vec<Query>> = Lazy::new(|| {
    vec![
        // RESET ALL doesn't reset the role or session authorization.
        // Resetting the session authorization also resets the role.
        Query::new("SET SESSION AUTHORIZATION DEFAULT"),
        Query::new("RESET ALL"), // Reset all other parameters.
        Query::new("SELECT pg_advisory_unlock_all()"), // Remove all advisory locks.
        Query::new("DISCARD TEMP"), // Drop all temporary tables.
    ]
});

static ALL: Lazy<Vec<Query>> =
    Lazy::new(|| vec!["DISCARD ALL"].into_iter().map(Query::new).collect());
static NONE: Lazy<Vec<Query>> = Lazy::new(Vec::new);

/// Queries used to clean up server connections after
/// client modifications.
pub(crate) struct Cleanup {
    queries: Cow<'static, [Query]>,
    dirty: bool,
    close: Vec<Close>,
}

impl Default for Cleanup {
    fn default() -> Self {
        Self {
            queries: Cow::Borrowed(&NONE),
            dirty: false,
            close: vec![],
        }
    }
}

impl std::fmt::Display for Cleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            self.queries
                .iter()
                .map(|s| s.query())
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}

impl Cleanup {
    /// New cleanup operation.
    pub(crate) fn new(guard: &Guard, server: &mut Server) -> Self {
        // A client that prepared statements with SQL leaves them on the
        // connection. They belong to its session, so drop them before another
        // client gets the connection and collides with their names.
        let deallocate = server.schema_changed() || server.sync_prepared();

        let mut clean = if guard.reset {
            Self::all()
        } else if server.dirty() {
            let mut clean = Self::parameters();
            if deallocate {
                clean.add(&PREPARED);
            }
            clean
        } else if deallocate {
            Self::prepared_statements()
        } else {
            Self::none()
        };

        clean.close = server.ensure_prepared_capacity();

        clean
    }

    fn add(&mut self, queries: &'static [Query]) {
        self.queries.to_mut().extend_from_slice(queries);
    }

    /// Number of queries to run for cleanup.
    pub(crate) fn len(&self) -> usize {
        self.queries.len()
    }

    /// Cleanup prepared statements.
    pub(crate) fn prepared_statements() -> Self {
        Self {
            queries: Cow::Borrowed(&PREPARED),
            ..Default::default()
        }
    }

    /// Cleanup parameters.
    pub(crate) fn parameters() -> Self {
        Self {
            queries: Cow::Borrowed(&DIRTY),
            dirty: true,
            ..Default::default()
        }
    }

    /// Cleanup everything.
    pub(crate) fn all() -> Self {
        Self {
            dirty: true,
            queries: Cow::Borrowed(&ALL),
            close: vec![],
        }
    }

    /// Nothing to clean up.
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// Cleanup needed?
    pub(crate) fn needed(&self) -> bool {
        !self.queries.is_empty() || !self.close.is_empty()
    }

    /// Get queries to execute on the server to perform cleanup.
    pub(crate) fn queries(&self) -> &[Query] {
        &self.queries
    }

    /// Prepared statemens to close.
    pub(crate) fn close(&self) -> &[Close] {
        &self.close
    }

    pub(crate) fn is_reset_params(&self) -> bool {
        self.dirty
    }
}
