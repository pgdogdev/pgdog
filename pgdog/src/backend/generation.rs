//! Generation numbers.
//!
//! A generation identifies one snapshot of state that cached query plans
//! depend on, like a cluster's sharding config or a loaded table schema.
//! It's assigned once when the snapshot is built and never changes,
//! so caches can key on it instead of hashing the state itself.

use std::sync::atomic::{AtomicU64, Ordering};

/// Next generation number. Starts at 1, so 0 is left for
/// the default (empty) snapshot.
static NEXT: AtomicU64 = AtomicU64::new(1);

/// Identifies one snapshot of plan-affecting state.
///
/// [`Generation::default`] is the empty snapshot, e.g. a schema
/// that hasn't been loaded yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub(crate) struct Generation(u64);

impl Generation {
    /// Take a new, unique generation.
    pub(crate) fn next() -> Self {
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_next_is_unique_and_not_default() {
        let first = Generation::next();
        let second = Generation::next();

        assert_ne!(first, second);
        assert_ne!(first, Generation::default());
        assert_ne!(second, Generation::default());
    }
}
