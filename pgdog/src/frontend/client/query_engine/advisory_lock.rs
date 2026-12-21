use fnv::FnvHashMap;

use crate::frontend::router::parser::{
    Shard,
    advisory_lock::{AdvisoryLock, AdvisoryLockId, LockScope},
};

/// Tracks advisory locks held by the current client across requests.
#[derive(Default, Debug)]
pub(crate) struct AdvisoryLocks {
    locks: FnvHashMap<(Shard, AdvisoryLockId), AdvisoryLock>,
}

impl AdvisoryLocks {
    pub(crate) fn merge<'a>(
        &mut self,
        shard: &Shard,
        locks: impl IntoIterator<Item = &'a AdvisoryLock>,
    ) {
        for lock in locks {
            if lock.unlock_all {
                self.locks.clear();
            } else if lock.unlock {
                // An unresolved individual unlock cannot release every tracked lock.
                if let Some(id) = lock.id {
                    self.locks.remove(&(shard.clone(), id));
                }
            } else if let Some(id) = lock.id
                && lock.scope == LockScope::Session
            {
                self.locks.entry((shard.clone(), id)).or_insert(*lock);
            }
        }
    }

    pub(crate) fn locked(&self) -> bool {
        !self.locks.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.locks.clear();
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, id: AdvisoryLockId) -> bool {
        self.locks.keys().any(|(_, tracked_id)| *tracked_id == id)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.locks.len()
    }
}
