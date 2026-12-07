use crate::stats::memory::MemoryUsage;

pub(crate) type Counter = usize;

/// Prefix of the statement names PgDog prepares on server connections.
pub(crate) const GLOBAL_NAME_PREFIX: &str = "__pgdog_";

pub(crate) fn global_name(counter: Counter) -> String {
    format!("{GLOBAL_NAME_PREFIX}{counter}")
}

#[derive(Debug, Copy, Clone)]
pub(crate) struct CachedStmt {
    pub(crate) counter: Counter,
    pub(crate) used: usize,
}

impl MemoryUsage for CachedStmt {
    fn memory_usage(&self) -> usize {
        self.counter.memory_usage() + self.used.memory_usage()
    }
}

impl CachedStmt {
    pub(crate) fn name(&self) -> String {
        global_name(self.counter)
    }
}
