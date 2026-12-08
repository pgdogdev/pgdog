//! AST cache key.
//!
//! A rewritten statement depends on the cluster's sharding config and the
//! loaded table schema, not just its text. The key carries the generations of
//! both, so a plan is only reused in the context it was built for.

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::backend::{Generation, Schema, ShardingSchema};

/// What a cache entry was built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Scope {
    /// Parsed without rewrites, so it doesn't depend on any cluster.
    Parsed,
    /// Parsed and rewritten for this sharding config and table schema.
    Rewritten {
        sharding: Generation,
        schema: Generation,
    },
}

impl Scope {
    /// Scope of statements rewritten for this sharding config and table schema.
    pub(crate) fn rewritten(sharding: &ShardingSchema, schema: &Schema) -> Self {
        Self::Rewritten {
            sharding: sharding.generation,
            schema: schema.generation(),
        }
    }
}

/// Key stored in the cache.
#[derive(Debug, Clone)]
pub(crate) struct CacheKey {
    scope: Scope,
    query: Arc<str>,
}

impl CacheKey {
    pub(crate) fn new(scope: Scope, query: Arc<str>) -> Self {
        Self { scope, query }
    }

    /// Query text, without comments.
    pub(crate) fn query(&self) -> &Arc<str> {
        &self.query
    }
}

/// Key used for lookups. Implemented by [`CacheKey`] and by `(Scope, &str)`,
/// so lookups borrow the query text instead of allocating a [`CacheKey`].
pub(crate) trait Key {
    fn scope(&self) -> Scope;
    fn query(&self) -> &str;
}

impl Key for CacheKey {
    fn scope(&self) -> Scope {
        self.scope
    }

    fn query(&self) -> &str {
        &self.query
    }
}

impl Key for (Scope, &str) {
    fn scope(&self) -> Scope {
        self.0
    }

    fn query(&self) -> &str {
        self.1
    }
}

impl Hash for dyn Key + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scope().hash(state);
        self.query().hash(state);
    }
}

impl PartialEq for dyn Key + '_ {
    fn eq(&self, other: &Self) -> bool {
        // Scope first: it's cheaper to compare than the text.
        self.scope() == other.scope() && self.query() == other.query()
    }
}

impl Eq for dyn Key + '_ {}

impl<'a> Borrow<dyn Key + 'a> for CacheKey {
    fn borrow(&self) -> &(dyn Key + 'a) {
        self
    }
}

// Must hash and compare the same as `dyn Key`, as required by `Borrow`.
impl Hash for CacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self as &dyn Key).hash(state)
    }
}

impl PartialEq for CacheKey {
    fn eq(&self, other: &Self) -> bool {
        (self as &dyn Key) == (other as &dyn Key)
    }
}

impl Eq for CacheKey {}
