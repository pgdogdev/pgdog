use lru::LruCache;
use once_cell::sync::Lazy;
use pg_raw_parse::normalize::normalize;
use pgdog_util::SharedStr;
use std::collections::HashMap;
use std::time::Duration;

use parking_lot::RwLock;
use pg_raw_parse::{Error as ParseError, deparse, nodes};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tracing::debug;

use super::super::{Error, Route};
use super::{super::parse_edge_comment, Ast, AstContext, AstQuery, ClientQuery};
use crate::frontend::{BufferedQuery, PreparedStatements};

static CACHE: Lazy<Cache> = Lazy::new(Cache::new);
static START: Lazy<std::time::Instant> = Lazy::new(std::time::Instant::now);

fn now_ms() -> u64 {
    START.elapsed().as_millis() as u64
}

/// Cache statistics.
#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct Stats {
    /// Cache hits.
    pub(crate) hits: usize,
    /// Cache misses (new queries).
    pub(crate) misses: usize,
    /// Direct shard queries.
    pub(crate) direct: usize,
    /// Multi-shard queries.
    pub(crate) multi: usize,
    /// Parse time.
    pub(crate) parse_time: Duration,
    /// Fingerprints calculated.
    pub(crate) fingerprints: usize,
    pub(crate) memory_allocated: usize,
}

impl Stats {
    /// Create new statistics record for an AST entry.
    pub(crate) fn new() -> Self {
        Self {
            hits: 1,
            ..Default::default()
        }
    }
}

/// Query cache entry: the AST plus bookkeeping for the memory budget
/// (`size`) and the idle-expiry sweep (`accessed`).
#[derive(Debug)]
struct Entry {
    ast: Arc<Ast>,
    /// Last access, milliseconds since process start. Touched on every hit,
    /// so the read path needs no write lock.
    accessed: AtomicU64,
    /// Parse tree allocation of the AST, the same figure the
    /// `query_cache_memory` metric sums.
    size: usize,
}

impl Entry {
    fn new(ast: Arc<Ast>) -> Self {
        Self {
            size: ast.stats.memory_allocated,
            accessed: AtomicU64::new(now_ms()),
            ast,
        }
    }

    fn touch(&self) {
        self.accessed.store(now_ms(), Ordering::Relaxed);
    }
}

/// Query cache, read by all clients at once.
#[derive(Debug)]
pub(super) struct Inner {
    /// Least-recently-used cache.
    queries: LruCache<SharedStr, Entry, crate::util::LruHasher>,
    /// Memory budget in bytes (0 = unlimited).
    byte_limit: usize,
    /// Sum of `size` over cached entries.
    bytes: usize,
    /// Idle expiry: entries untouched for longer than this are swept (None = off).
    idle_timeout: Option<Duration>,
    /// Cache global stats.
    pub(super) stats: Stats,
    /// Cache hits.
    hits: AtomicUsize,
}

impl Inner {
    /// Insert a statement, evicting one if the cache is full.
    /// Eviction follows the CLOCK (second-chance) policy:
    ///
    /// - cache hits mark the statement as used (instead of moving the statement to front of list)
    ///   allowing hits to just need the read lock
    ///
    /// - when the cache is full, used statements at the back of the list move to the front with the mark
    ///   cleared, and when the first **unmarked** statement is found, it's evicted.
    ///
    /// The memory budget (`byte_limit`) is enforced after the insert by evicting
    /// entries with the same CLOCK policy; a single statement larger than the
    /// budget is never inserted, so it's parsed but not cached.
    fn insert(&mut self, query: SharedStr, ast: Arc<Ast>) {
        let size = ast.stats.memory_allocated;
        if self.byte_limit > 0 && size > self.byte_limit {
            // Inserting it would evict everything else and still be over budget.
            return;
        }
        if let Some(old) = self.queries.pop(&query) {
            self.bytes = self.bytes.saturating_sub(old.size);
        } else if self.queries.len() == self.queries.cap().get() {
            while let Some((oldest, entry)) = self.queries.peek_lru()
                && entry.ast.used.swap(false, Ordering::Relaxed)
            {
                let oldest = oldest.clone();
                self.queries.promote(&oldest);
            }
            if let Some((_, evicted)) = self.queries.pop_lru() {
                self.bytes = self.bytes.saturating_sub(evicted.size);
            }
        }
        self.bytes = self.bytes.saturating_add(size);
        self.queries.put(query, Entry::new(ast));
        self.enforce();
    }

    /// Evict least-recently-used entries while over the memory budget,
    /// giving a second chance to entries that were hit since (CLOCK).
    fn enforce(&mut self) {
        while self.byte_limit > 0 && self.bytes > self.byte_limit {
            match self.queries.peek_lru() {
                Some((oldest, entry)) if entry.ast.used.swap(false, Ordering::Relaxed) => {
                    let oldest = oldest.clone();
                    self.queries.promote(&oldest);
                }
                Some((oldest, _)) => {
                    let oldest = oldest.clone();
                    if let Some(evicted) = self.queries.pop(&oldest) {
                        self.bytes = self.bytes.saturating_sub(evicted.size);
                    }
                }
                None => break,
            }
        }
    }

    fn sweep(&mut self) {
        let Some(idle_timeout) = self.idle_timeout else {
            return;
        };
        let now = now_ms();
        let idle_ms = idle_timeout.as_millis() as u64;
        // Two-pass: the LRU cache can't be mutated while iterating. `collect`
        // into an empty Vec does not allocate, so a sweep with nothing idle
        // (the common case) is allocation-free.
        let stale: Vec<SharedStr> = self
            .queries
            .iter()
            .filter(|(_, e)| now.saturating_sub(e.accessed.load(Ordering::Relaxed)) >= idle_ms)
            .map(|(k, _)| k.clone())
            .collect();
        for key in stale {
            if let Some(evicted) = self.queries.pop(&key) {
                self.bytes = self.bytes.saturating_sub(evicted.size);
            }
        }
    }
}

/// Statements parsed without being cached.
#[derive(Debug, Default)]
struct Uncached {
    parses: AtomicUsize,
    parse_time_nanos: AtomicU64,
}

/// AST cache shared through a static reference.
#[derive(Debug)]
pub(crate) struct Cache {
    inner: RwLock<Inner>,
    uncached: Uncached,
}

impl Cache {
    /// Create new cache. Should only be done once at pooler startup.
    fn new() -> Self {
        Self {
            inner: RwLock::new(Inner {
                queries: LruCache::unbounded_with_hasher(Default::default()),
                byte_limit: 0,
                bytes: 0,
                idle_timeout: None,
                stats: Stats::default(),
                hits: AtomicUsize::default(),
            }),
            uncached: Uncached::default(),
        }
    }

    /// Apply cache limits from configuration, evicting anything over the new
    /// caps. A `count`, `bytes`, or `idle_timeout_ms` of 0 disables that limit.
    ///
    /// `count` is the number of entries (`query_cache_limit`) and evicts via
    /// the CLOCK policy; the memory budget evicts plain LRU.
    pub(crate) fn configure(count: usize, bytes: usize, idle_timeout_ms: usize) {
        let mut guard = CACHE.inner.write();
        if count == 0 {
            if guard.queries.cap().get() != usize::MAX {
                let old = std::mem::replace(
                    &mut guard.queries,
                    LruCache::unbounded_with_hasher(Default::default()),
                );
                for (k, v) in old {
                    guard.queries.put(k, v);
                }
            }
        } else {
            guard.queries.resize(count.try_into().unwrap());
        }
        guard.byte_limit = bytes;
        guard.idle_timeout = if idle_timeout_ms == 0 {
            None
        } else {
            Some(Duration::from_millis(idle_timeout_ms as u64))
        };
        // Entries dropped by `resize` are not accounted by hand: recompute.
        guard.bytes = guard.queries.iter().map(|(_, e)| e.size).sum();
        guard.enforce();
        debug!(
            "ast cache limits: count={} bytes={} idle_timeout={}ms",
            count, bytes, idle_timeout_ms
        );
    }

    /// Drop entries idle for longer than `query_cache_idle_timeout`.
    pub(crate) fn sweep() {
        CACHE.inner.write().sweep();
    }

    /// Handle parsing a query.
    pub(crate) fn query(
        &self,
        query: &BufferedQuery,
        ctx: &AstContext<'_>,
        prepared_statements: &mut PreparedStatements,
    ) -> Result<ClientQuery, Error> {
        match query {
            BufferedQuery::Prepared(_) => self.parse(query, ctx, prepared_statements),
            BufferedQuery::Query(_) => self.simple(query, ctx, prepared_statements),
        }
    }

    /// Parse a statement by either getting it from cache
    /// or parsing it.
    ///
    /// N.B. There is a race here that allows multiple threads to
    /// parse the same query. That's better imo than locking the data structure
    /// while we parse the query.
    fn parse(
        &self,
        query: &BufferedQuery,
        ctx: &AstContext<'_>,
        prepared_statements: &mut PreparedStatements,
    ) -> Result<ClientQuery, Error> {
        // Separate query from comment, if one is present.
        let query_and_comment = parse_edge_comment(query.query(), ctx.sharding_schema)?;
        let ast = {
            let guard = self.inner.read();

            let ast = guard.queries.peek(query_and_comment.query).map(|entry| {
                entry.touch();
                entry.ast.record_hit();
                Ok::<_, Error>(Arc::clone(&entry.ast))
            });

            if ast.is_some() {
                guard.hits.fetch_add(1, Ordering::Relaxed);
            }

            ast
        }
        .unwrap_or_else(|| {
            // Parse query without holding lock.
            let ast = Arc::new(Ast::parse_and_rewrite(
                &AstQuery {
                    original_query: query,
                    query_without_comment: query_and_comment.query,
                },
                ctx,
                prepared_statements,
            )?);

            let parse_time = ast.stats.parse_time;

            let mut guard = self.inner.write();
            guard.insert(ast.query_without_comment.clone(), Arc::clone(&ast));
            guard.stats.misses += 1;
            guard.stats.parse_time += parse_time;

            Ok(ast)
        })?;

        Ok(ClientQuery {
            cached: true,
            comment: Arc::new(query_and_comment.comment),
            comment_spans: query_and_comment.spans,
            ast,
        })
    }

    /// Parse and rewrite a statement but do not store it in the cache,
    /// because it may contain parameter values.
    fn simple(
        &self,
        query: &BufferedQuery,
        ctx: &AstContext<'_>,
        prepared_statements: &mut PreparedStatements,
    ) -> Result<ClientQuery, Error> {
        let query_and_comment = parse_edge_comment(query.query(), ctx.sharding_schema)?;

        let ast = Arc::new(Ast::parse_and_rewrite(
            &AstQuery {
                original_query: query,
                query_without_comment: query_and_comment.query,
            },
            ctx,
            prepared_statements,
        )?);

        self.uncached.parses.fetch_add(1, Ordering::Relaxed);
        self.uncached
            .parse_time_nanos
            .fetch_add(ast.stats.parse_time.as_nanos() as u64, Ordering::Relaxed);

        Ok(ClientQuery {
            cached: false,
            comment: Arc::new(query_and_comment.comment),
            comment_spans: query_and_comment.spans,
            ast,
        })
    }

    pub(crate) fn record(&self, query: &str) -> Result<ClientQuery, ParseError> {
        let ast = {
            let mut guard = self.inner.write();
            guard.queries.get(query).map(|entry| {
                entry.touch();
                entry.ast.record_hit();
                Ok::<_, ParseError>(Arc::clone(&entry.ast))
            })
        }
        .unwrap_or_else(|| {
            let ast = Arc::new(Ast::parse(query)?);

            let mut guard = self.inner.write();
            guard.insert(query.into(), Arc::clone(&ast));
            guard.stats.misses += 1;

            Ok(ast)
        })?;

        Ok(ClientQuery {
            cached: true,
            comment: Default::default(),
            comment_spans: Default::default(),
            ast,
        })
    }

    /// Record a query sent over the simple protocol, while removing parameters.
    ///
    /// Used by dry run mode to keep stats on what queries are routed correctly,
    /// and which are not.
    ///
    pub(crate) fn record_normalized(
        &self,
        query: &nodes::RawStmt,
        route: &Route,
    ) -> Result<(), Error> {
        let normalized = normalize(query);
        let normalized = deparse(normalized.stmt())?;
        let normalized = normalized.as_str();

        {
            let mut guard = self.inner.write();
            if let Some(entry) = guard.queries.get_mut(normalized) {
                entry.touch();
                entry.ast.update_stats(route);
                guard.hits.fetch_add(1, Ordering::Relaxed);

                return Ok(());
            }
        }

        let entry = Ast::parse(normalized)?;
        entry.update_stats(route);

        let mut guard = self.inner.write();
        guard.insert(normalized.into(), Arc::new(entry));
        guard.stats.misses += 1;

        Ok(())
    }

    /// Get global cache instance.
    pub(crate) fn get() -> &'static Self {
        &CACHE
    }

    /// Get cache stats.
    pub(crate) fn stats() -> (Stats, usize) {
        let cache = Self::get();
        let (len, query_stats, mut stats) = {
            let guard = cache.inner.read();
            (
                guard.queries.len(),
                guard
                    .queries
                    .iter()
                    .map(|c| c.1.ast.stats())
                    .collect::<Vec<_>>(),
                Stats {
                    hits: guard.hits.load(Ordering::Relaxed),
                    ..guard.stats
                },
            )
        };
        stats.misses += cache.uncached.parses.load(Ordering::Relaxed);
        stats.parse_time +=
            Duration::from_nanos(cache.uncached.parse_time_nanos.load(Ordering::Relaxed));
        for stat in query_stats {
            stats.direct += stat.direct;
            stats.multi += stat.multi;
            stats.memory_allocated += stat.memory_allocated;
        }
        (stats, len)
    }

    /// Get a copy of all queries stored in the cache.
    pub(crate) fn queries() -> HashMap<SharedStr, Arc<Ast>> {
        Self::get()
            .inner
            .read()
            .queries
            .iter()
            .map(|i| (i.0.clone(), Arc::clone(&i.1.ast)))
            .collect()
    }

    /// Reset cache, removing all statements
    /// and setting stats to 0.
    pub(crate) fn reset() {
        let cache = Self::get();
        let mut guard = cache.inner.write();
        guard.queries.clear();
        guard.bytes = 0;
        guard.hits.store(0, Ordering::Relaxed);
        guard.stats.misses = 0;
        cache.uncached.parses.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// The cache here has a size of 2. We insert 1, 2, record a hit on 1, then insert 3.
    /// 2 should be evicted instead of 1, since we used 1 after 2.
    #[test]
    fn test_used_statement_survives_eviction() {
        let mut inner = Inner {
            queries: LruCache::with_hasher(2.try_into().unwrap(), Default::default()),
            byte_limit: 0,
            bytes: 0,
            idle_timeout: None,
            stats: Stats::default(),
            hits: AtomicUsize::default(),
        };

        let used = Arc::new(Ast::parse("SELECT 1").unwrap());

        inner.insert("SELECT 1".into(), Arc::clone(&used));
        inner.insert("SELECT 2".into(), Arc::new(Ast::parse("SELECT 2").unwrap()));
        used.record_hit();
        inner.insert("SELECT 3".into(), Arc::new(Ast::parse("SELECT 3").unwrap()));

        assert!(inner.queries.contains("SELECT 1"));
        assert!(!inner.queries.contains("SELECT 2"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tests below reconfigure the process-wide cache; serialize them.
    static TEST_CACHE_LOCK: Lazy<parking_lot::Mutex<()>> =
        Lazy::new(|| parking_lot::Mutex::new(()));

    fn ast(size: usize) -> Arc<Ast> {
        let mut parsed = Ast::parse("SELECT 1").expect("parse");
        parsed.stats.memory_allocated = size;
        Arc::new(parsed)
    }

    fn inner(count: Option<usize>, byte_limit: usize, idle_timeout: Option<Duration>) -> Inner {
        Inner {
            queries: match count {
                Some(n) => LruCache::with_hasher(n.try_into().unwrap(), Default::default()),
                None => LruCache::unbounded_with_hasher(Default::default()),
            },
            byte_limit,
            bytes: 0,
            idle_timeout,
            stats: Stats::default(),
            hits: AtomicUsize::default(),
        }
    }

    #[test]
    fn count_limit_caps_and_evicts_lru() {
        let mut c = inner(Some(3), 0, None);
        for i in 0..5 {
            c.insert(format!("q{i}").into(), ast(10));
        }
        assert_eq!(c.queries.len(), 3);
        assert!(c.queries.peek("q4").is_some(), "newest kept");
        assert!(c.queries.peek("q2").is_some());
        assert!(c.queries.peek("q1").is_none(), "oldest evicted");
        assert_eq!(c.bytes, 30, "byte total tracks surviving entries");
    }

    #[test]
    fn count_limit_zero_is_unlimited() {
        let mut c = inner(None, 0, None);
        for i in 0..1000 {
            c.insert(format!("q{i}").into(), ast(1));
        }
        assert_eq!(c.queries.len(), 1000);
        assert_eq!(c.bytes, 1000);
    }

    #[test]
    fn byte_limit_caps_and_evicts_lru() {
        let mut c = inner(None, 25, None);
        for i in 0..5 {
            c.insert(format!("q{i}").into(), ast(10));
        }
        assert!(c.bytes <= 25, "stays within byte budget");
        assert_eq!(c.queries.len(), 2);
        assert!(c.queries.peek("q4").is_some(), "newest kept");
        assert!(c.queries.peek("q0").is_none(), "oldest evicted");
    }

    #[test]
    fn entry_larger_than_byte_budget_is_not_cached() {
        let mut c = inner(None, 25, None);
        c.insert("big".into(), ast(100));
        assert_eq!(
            c.queries.len(),
            0,
            "an entry over the whole budget is evicted"
        );
        assert_eq!(c.bytes, 0);
    }

    #[test]
    fn replacing_a_key_updates_byte_total() {
        let mut c = inner(None, 0, None);
        c.insert("q".into(), ast(10));
        assert_eq!(c.bytes, 10);
        c.insert("q".into(), ast(30));
        assert_eq!(c.queries.len(), 1);
        assert_eq!(c.bytes, 30, "old size subtracted, new size added");
    }

    #[test]
    fn byte_total_saturates_instead_of_overflowing() {
        let mut c = inner(None, 0, None);
        c.insert("q1".into(), ast(usize::MAX));
        c.insert("q2".into(), ast(usize::MAX));
        assert_eq!(c.bytes, usize::MAX);
        assert_eq!(c.queries.len(), 2);
    }

    #[test]
    fn entry_size_is_the_parse_tree_allocation() {
        let mut c = inner(None, 0, None);
        let ast = Arc::new(Ast::parse("SELECT 1").expect("parse"));
        let allocated = ast.stats.memory_allocated;
        assert!(allocated > 0);
        c.insert("q".into(), ast);
        assert_eq!(c.bytes, allocated);
    }

    #[test]
    fn no_limits_keeps_everything() {
        let mut c = inner(None, 0, None);
        for i in 0..50 {
            c.insert(format!("q{i}").into(), ast(7));
        }
        assert_eq!(c.queries.len(), 50);
        assert_eq!(c.bytes, 350);
    }

    #[test]
    fn sweep_is_noop_when_idle_timeout_disabled() {
        let mut c = inner(None, 0, None);
        for i in 0..3 {
            c.insert(format!("q{i}").into(), ast(5));
        }
        c.sweep();
        assert_eq!(c.queries.len(), 3);
        assert_eq!(c.bytes, 15);
    }

    #[test]
    fn sweep_keeps_fresh_entries() {
        let mut c = inner(None, 0, Some(Duration::from_secs(3600)));
        for i in 0..3 {
            c.insert(format!("q{i}").into(), ast(5));
        }
        c.sweep();
        assert_eq!(c.queries.len(), 3);
        assert_eq!(c.bytes, 15);
    }

    #[test]
    fn sweep_drops_idle_entries_and_updates_bytes() {
        let mut c = inner(None, 0, Some(Duration::ZERO));
        for i in 0..3 {
            c.insert(format!("q{i}").into(), ast(5));
        }
        c.sweep();
        assert_eq!(c.queries.len(), 0);
        assert_eq!(c.bytes, 0);
    }

    #[test]
    fn configure_applies_limits_to_global_cache() {
        let _test_lock = TEST_CACHE_LOCK.lock();
        // The cache is a process-wide singleton, so save the live limits and
        // put them back at the end; assertions on entry counts are `<=` since
        // other tests may share the cache.
        let (count, bytes, idle) = {
            let guard = CACHE.inner.read();
            (
                guard.queries.cap().get(),
                guard.byte_limit,
                guard.idle_timeout,
            )
        };
        let keys: Vec<SharedStr> = (0..5).map(|i| format!("__configure_q{i}").into()).collect();

        Cache::configure(3, 500, 30_000);
        {
            let mut guard = CACHE.inner.write();
            assert_eq!(guard.queries.cap().get(), 3);
            assert_eq!(guard.byte_limit, 500);
            assert_eq!(guard.idle_timeout, Some(Duration::from_millis(30_000)));
            for key in &keys {
                guard.insert(key.clone(), ast(10));
            }
            assert!(guard.queries.len() <= 3, "configure() caps are enforced");
        }

        Cache::configure(1, 0, 0);
        {
            let guard = CACHE.inner.read();
            assert_eq!(guard.queries.cap().get(), 1);
            assert!(
                guard.queries.len() <= 1,
                "a smaller count limit evicts down to it"
            );
        }

        Cache::configure(
            count,
            bytes,
            idle.map(|d| d.as_millis() as usize).unwrap_or(0),
        );
        {
            let mut guard = CACHE.inner.write();
            assert_eq!(
                guard.idle_timeout, idle,
                "restored, including the None branch"
            );
            assert_eq!(guard.queries.cap().get(), count, "count limit restored");
            for key in &keys {
                if let Some(entry) = guard.queries.pop(key) {
                    guard.bytes = guard.bytes.saturating_sub(entry.size);
                }
            }
        }
    }

    #[test]
    fn configure_zero_count_is_unbounded() {
        let _test_lock = TEST_CACHE_LOCK.lock();
        Cache::configure(3, 0, 0);
        Cache::configure(0, 0, 0);
        {
            let guard = CACHE.inner.read();
            assert_eq!(
                guard.queries.cap().get(),
                usize::MAX,
                "count = 0 disables the count limit"
            );
        }
        Cache::configure(1_000, 0, 0);
        {
            let guard = CACHE.inner.read();
            assert_eq!(guard.queries.cap().get(), 1_000);
        }
    }

    #[test]
    fn oversized_entry_is_not_inserted() {
        let mut c = inner(None, 25, None);
        c.insert("a".into(), ast(10));
        c.insert("big".into(), ast(100));
        assert_eq!(c.queries.len(), 1, "oversized entry is not inserted");
        assert!(c.queries.peek("a").is_some(), "smaller entries survive");
        assert_eq!(c.bytes, 10);
    }

    #[test]
    fn byte_limit_eviction_gives_a_second_chance() {
        let mut c = inner(None, 20, None);
        c.insert("a".into(), ast(10));
        c.insert("b".into(), ast(10));
        // Hit "a" without touching the LRU order: it's marked as used
        // but stays at the eviction end of the list.
        if let Some(entry) = c.queries.peek("a") {
            entry.ast.record_hit();
        }
        c.insert("c".into(), ast(10));
        assert!(
            c.queries.peek("a").is_some(),
            "hot entry survives the byte-limit eviction"
        );
        assert!(c.queries.peek("b").is_none(), "cold entry is evicted");
    }
}
