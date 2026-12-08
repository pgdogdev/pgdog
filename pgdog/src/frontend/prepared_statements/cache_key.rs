use crate::stats::memory::MemoryUsage;

use super::prelude::*;
use crate::frontend::router::parser::Scope;

/// Prepared statements cache key.
///
/// If two `Extended` keys match, it's effectively the same statement.
/// If they don't, e.g. client sent the same query but
/// with different data types, we can't re-use it and
/// need to plan a new one.
///
/// A `Simple` key comes from SQL `PREPARE`.
///
/// Both carry the [`Scope`] the statement is rewritten for, so a statement
/// rewritten for one cluster is never shared with another.
#[derive(Debug, Clone, PartialEq, Hash, Eq)]
pub(crate) enum CacheKey {
    Extended {
        query: Bytes,
        data_types: Bytes,
        scope: Scope,
    },
    Simple {
        query: Bytes,
        scope: Scope,
    },
}

impl MemoryUsage for CacheKey {
    fn memory_usage(&self) -> usize {
        // The Bytes alias the Parse in Statement, which counts them via Parse::len.
        std::mem::size_of::<Self>()
    }
}

impl CacheKey {
    /// Get a UTF-8 encoded query string
    /// stored in the cache.
    pub(crate) fn query(&self) -> Result<&str, crate::net::Error> {
        match self {
            Self::Extended { query, .. } => Ok(from_utf8(&query[0..query.len() - 1])?),
            Self::Simple { query, .. } => Ok(from_utf8(query)?), // Simple queries are regular Rust strings.
        }
    }

    /// Scope the statement is rewritten for.
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Extended { scope, .. } | Self::Simple { scope, .. } => *scope,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    impl CacheKey {
        pub(crate) fn query_ref(&self) -> &Bytes {
            match self {
                Self::Extended { query, .. } => query,
                Self::Simple { query, .. } => query,
            }
        }
    }
}
