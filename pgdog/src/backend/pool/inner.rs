//! Pool internals synchronized with a mutex.

use std::cmp::max;
use std::collections::VecDeque;
use std::fmt::Display;
use std::time::Duration;

use crate::backend::{ConnectReason, DisconnectReason};
use crate::backend::{Server, stats::Counts as BackendCounts};
use crate::net::messages::{BackendKeyData, BackendPid, FrontendPid};

use fnv::FnvHashSet;
use pgdog_config::Role;
use pgdog_stats::{Histogram, RoleSpecificConfig};
use tokio::time::Instant;

use super::{Config, Error, Pool, Request, Stats, Taken, Waiter, lsn_monitor::ReplicaLag};

/// Pool internals protected by a mutex.
#[derive(Default)]
pub(super) struct Inner {
    /// Idle server connections.
    #[allow(clippy::vec_box)]
    idle_connections: VecDeque<Box<Server>>,
    /// Server connections currently checked out.
    taken: Taken,
    /// Backends being cancelled.
    cancelled: FnvHashSet<i32>,
    /// Pool configuration.
    pub(super) config: Config,
    /// Number of clients waiting for a connection.
    pub(super) waiting: VecDeque<Waiter>,
    /// Pool is online and available to clients.
    pub(super) online: bool,
    /// Pool is paused.
    pub(super) paused: bool,
    /// Pool is in draining mode and is about to be shut down.
    /// Do not create new connections unless a client requests one. Close
    /// all checked-in connections immediately.
    pub(super) draining: bool,
    /// Track out of sync terminations.
    pub(super) out_of_sync: usize,
    /// How many times servers had to be re-synced
    /// after back check-in.
    pub(super) re_synced: usize,
    /// Number of connections that were force closed.
    pub(super) force_close: usize,
    /// Track connections closed with errors.
    pub(super) errors: usize,
    /// Stats
    pub(super) stats: Stats,
    /// The pool has been changed and connections should be returned
    /// to the new pool.
    moved: Option<Pool>,
    /// Unique pool identifier.
    id: u64,
    /// Replica lag.
    pub(super) replica_lag: ReplicaLag,
    /// Bumped each time Vault credentials rotate. Connections stamped with
    /// an older generation are closed on check-in rather than reused.
    pub(super) credentials_generation: u64,
    /// Pool role.
    pub(super) role: Role,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("paused", &self.paused)
            .field("taken", &self.taken.len())
            .field("idle_connections", &self.idle_connections.len())
            .field("waiting", &self.waiting.len())
            .field("online", &self.online)
            .finish()
    }
}

impl Inner {
    /// New inner structure.
    pub(super) fn new(config: Config, id: u64) -> Self {
        Self {
            idle_connections: Default::default(),
            taken: Taken::default(),
            cancelled: Default::default(),
            config,
            waiting: VecDeque::new(),
            online: false,
            paused: false,
            draining: false,
            force_close: 0,
            out_of_sync: 0,
            re_synced: 0,
            errors: 0,
            stats: Stats::default(),
            moved: None,
            id,
            replica_lag: ReplicaLag::default(),
            credentials_generation: 0,
            role: Role::Auto,
        }
    }
    /// Total number of connections managed by the pool.
    pub(super) fn total(&self) -> usize {
        self.idle() + self.checked_out()
    }

    /// The pool is full and will not
    /// create any more connections.
    pub(super) fn full(&self) -> bool {
        self.total() >= self.max()
    }

    /// Number of idle connections in the pool.
    pub(super) fn idle(&self) -> usize {
        self.idle_connections.len()
    }

    #[cfg(test)]
    pub(super) fn idle_conns(&self) -> &VecDeque<Box<Server>> {
        &self.idle_connections
    }

    /// Number of connections checked out of the pool
    /// by clients.
    pub(super) fn checked_out(&self) -> usize {
        self.taken.len()
    }

    /// Number of checked-out connections currently pinned to their client.
    pub(super) fn count_locked_connections(&self) -> usize {
        self.taken.locked_count()
    }

    /// Mark a checked-out backend as pinned (or release the pin)
    pub(super) fn set_locked(&mut self, backend: BackendPid, locked: bool) {
        self.taken.set_locked(backend, locked);
    }

    /// Cancel key for the server currently assigned to this client.
    pub(super) fn cancel_key(&mut self, client: FrontendPid) -> Option<&BackendKeyData> {
        let key = self.taken.cancel_key(client);
        if let Some(key) = key {
            // Only allow cancellation if there isn't one running already.
            let new = self.cancelled.insert(key.pid);
            if new { Some(key) } else { None }
        } else {
            None
        }
    }

    pub(super) fn cancel_done(&mut self, pid: &i32) {
        self.cancelled.remove(pid);
        let conn = self
            .idle_connections
            .iter()
            .position(|conn| conn.id().pid == *pid);
        if let Some(conn) = conn {
            let conn = self.idle_connections.remove(conn).unwrap();
            self.put(conn, Instant::now());
        }
    }

    /// All cancel keys for currently checked-out server connections.
    pub(super) fn cancel_keys(&self) -> impl Iterator<Item = &BackendKeyData> {
        self.taken.cancel_keys()
    }

    /// How many connections can be removed from the pool
    /// without affecting the minimum connection requirement.
    pub(super) fn can_remove(&self) -> usize {
        let total = self.total() as i64;
        let min = self.min() as i64;

        max(0, total - min) as usize
    }

    /// Minimum number of connections the pool should keep open.
    pub(super) fn min(&self) -> usize {
        RoleSpecificConfig {
            value: self.config.min,
            value_primary: self.config.min_primary,
            value_replica: self.config.min_replica,
        }
        .value(self.role)
    }

    /// Maximum number of connections in the pool.
    pub(super) fn max(&self) -> usize {
        RoleSpecificConfig {
            value: self.config.max,
            value_primary: self.config.max_primary,
            value_replica: self.config.max_replica,
        }
        .value(self.role)
    }

    /// Close connections that have been idle for longer than this.
    pub(super) fn idle_timeout(&self) -> Duration {
        RoleSpecificConfig {
            value: self.config.idle_timeout,
            value_primary: self.config.idle_timeout_primary,
            value_replica: self.config.idle_timeout_replica,
        }
        .value(self.role)
    }

    /// The pool should create more connections now.
    pub(super) fn should_create(&self) -> ShouldCreate {
        let below_min = self.total() < self.min();
        let below_max = self.total() < self.max();
        let maintain_min = !self.draining && below_min && below_max;
        let client_needs =
            below_max && !self.waiting.is_empty() && self.idle_connections.is_empty();
        let maintenance_on = self.online && !self.paused;

        // Clients from banned pools won't be able to request connections
        // unless it's a primary.
        let reason = if client_needs {
            ConnectReason::ClientWaiting
        } else if maintenance_on && maintain_min {
            ConnectReason::BelowMin
        } else {
            return ShouldCreate::No;
        };

        ShouldCreate::Yes {
            reason,
            min: self.min(),
            max: self.max(),
            idle: self.idle(),
            taken: self.checked_out(),
            waiting: self.waiting.len(),
        }
    }

    /// Close connections that have exceeded the max age.
    pub(crate) fn close_old(&mut self, now: Instant) -> usize {
        let base_max_age = self.config.max_age;
        let mut removed = 0;

        self.idle_connections.retain_mut(|c| {
            let age = c.age(now);
            let keep = age < c.effective_max_age(base_max_age);
            if !keep {
                removed += 1;
            }
            if !keep {
                c.disconnect_reason(DisconnectReason::Old);
            }
            keep
        });

        removed
    }

    /// Close connections that have been idle for too long
    /// without affecting the minimum pool size requirement.
    pub(crate) fn close_idle(&mut self, now: Instant) -> usize {
        let (mut remove, mut removed) = (self.can_remove(), 0);
        let idle_timeout = self.idle_timeout();

        self.idle_connections.retain_mut(|c| {
            let idle_for = c.idle_for(now);

            let keep = if remove > 0 && idle_for >= idle_timeout {
                remove -= 1;
                removed += 1;
                false
            } else {
                true
            };

            if !keep {
                c.disconnect_reason(DisconnectReason::Idle);
            }

            keep
        });

        removed
    }

    /// Pool configuration options.
    pub(super) fn config(&self) -> &Config {
        &self.config
    }

    /// Take connection from the idle pool.
    pub(super) fn take(&mut self, request: &Request) -> Result<Option<Box<Server>>, Error> {
        let conn = self.take_idle();
        if let Some(ref conn) = conn {
            self.taken.take(request.id, conn.id(), conn.key().clone());
        }
        Ok(conn)
    }

    /// Remove an idle connection that is not being cancelled.
    fn take_idle(&mut self) -> Option<Box<Server>> {
        let max = self.idle_connections.len();

        for _ in 0..max {
            match self.idle_connections.pop_back() {
                Some(conn) => {
                    if self.cancelled.contains(&conn.id().pid) {
                        // Push the connection to the front of the queue,
                        // so it's less likely to be picked by the next client.
                        self.idle_connections.push_front(conn);
                        continue;
                    }

                    return Some(conn);
                }
                _ => return None,
            }
        }

        None
    }

    /// Register a waiter and assign available connections under the same lock.
    pub(super) fn add_waiter(&mut self, waiter: Waiter, now: Instant) -> Result<(), Error> {
        self.waiting.push_back(waiter);
        while !self.waiting.is_empty() {
            let Some(conn) = self.take_idle() else {
                break;
            };
            self.put(conn, now);
        }
        Ok(())
    }

    /// Place connection back into the pool
    /// or give it to a waiting client.
    pub(super) fn put(&mut self, mut conn: Box<Server>, now: Instant) {
        // Try to give it to a client that's been waiting, if any.
        let cancel_key = conn.key().clone();
        let server_id = conn.id();
        let cancelled = self.cancelled.contains(&conn.id().pid);

        while !cancelled && let Some(waiter) = self.waiting.pop_front() {
            match waiter.tx.send(Ok(conn)) {
                Err(conn_ret) => {
                    conn = conn_ret.unwrap(); // SAFETY: We sent Ok(conn), we'll get back Ok(conn) if channel is closed.
                }
                _ => {
                    self.taken.take(waiter.request.id, server_id, cancel_key);
                    self.stats.counts.server_assignment_count += 1;
                    self.stats.counts.wait_time += now.duration_since(waiter.request.created_at);
                    return;
                }
            }
        }

        // No waiters, put connection in idle list.
        self.idle_connections.push_back(conn);
    }

    pub(super) fn set_taken(&mut self, taken: Taken) {
        self.taken = taken;
    }

    pub(super) fn credentials_generation(&self) -> u64 {
        self.credentials_generation
    }

    /// Rotate credentials generation: evict all idle connections and bump the
    /// counter so checked-out connections are closed on check-in.
    pub(super) fn bump_credentials_generation(&mut self) {
        self.credentials_generation += 1;
        self.dump_idle();
    }

    /// Dump all idle connections.
    pub(super) fn dump_idle(&mut self) -> usize {
        for conn in &mut self.idle_connections {
            conn.disconnect_reason(DisconnectReason::Offline);
        }
        let total = self.idle_connections.len();

        self.idle_connections.clear();

        total
    }

    /// Take all idle connections and tell active ones to
    /// be returned to a different pool instance.
    #[allow(clippy::vec_box)] // Server is a very large struct, reading it when moving between containers is expensive.
    pub(super) fn move_conns_to(&mut self, destination: &Pool) -> (VecDeque<Box<Server>>, Taken) {
        self.moved = Some(destination.clone());
        let mut idle = std::mem::take(&mut self.idle_connections);
        let taken = std::mem::take(&mut self.taken);

        for conn in idle.iter_mut() {
            conn.stats_mut().set_pool_id(destination.id());
            conn.replace_oids(&destination.inner().oids)
        }

        (idle, taken)
    }

    /// Check a connection back into the pool if it's ok to do so.
    /// Otherwise, drop the connection and close it.
    ///
    /// Return: true if the pool should be banned, false otherwise.
    pub(super) fn maybe_check_in(
        &mut self,
        mut server: Box<Server>,
        now: Instant,
        stats: BackendCounts,
        histogram: Histogram,
        moving: bool,
    ) -> Result<CheckInResult, Error> {
        let mut result = CheckInResult {
            server_error: false,
            replenish: true,
        };

        if let Some(ref moved) = self.moved {
            result.replenish = false;
            // Prevents deadlocks.
            if moved.id() != self.id {
                server.stats_mut().set_pool_id(moved.id());
                server.stats_mut().update();
                server.replace_oids(&moved.inner().oids);
                moved
                    .lock()
                    .maybe_check_in(server, now, stats, histogram, true)?;
                return Ok(result);
            }
        }

        self.taken.check_in(server.id())?;

        // Update stats.
        self.stats.check_in(stats, histogram);

        // Ban the pool from serving more clients.
        if server.error() {
            self.errors += 1;
            result.server_error = true;
            server.disconnect_reason(DisconnectReason::Error);

            return Ok(result);
        }

        // Pool is offline or paused, connection should be closed.
        if !self.online && !moving || self.paused || self.draining {
            result.replenish = false;
            return Ok(result);
        }

        // Close connections exceeding max age.
        if server.age(now) >= server.effective_max_age(self.config.max_age) {
            server.disconnect_reason(DisconnectReason::Old);
            return Ok(result);
        }

        // Force close the connection.
        if server.is_force_close() {
            self.force_close += 1;
            server.disconnect_reason(DisconnectReason::ForceClose);
            return Ok(result);
        }

        // Vault credentials rotated while this connection was checked out.
        // The old role will be revoked; close rather than reuse.
        if server.credentials_generation() != self.credentials_generation {
            server.disconnect_reason(DisconnectReason::CredentialsRefresh);
            return Ok(result);
        }

        // Close connections in replication mode,
        // they are generally not re-usable.
        if server.replication_mode() {
            server.disconnect_reason(DisconnectReason::ReplicationMode);
            return Ok(result);
        }

        if server.re_synced() {
            self.re_synced += 1;
            server.reset_re_synced();
        }

        // Finally, if the server is ok,
        // place the connection back into the idle list.
        if server.can_check_in() {
            self.put(server, now);
            result.replenish = false;
        } else {
            self.out_of_sync += 1;
            server.disconnect_reason(DisconnectReason::OutOfSync);
        }

        Ok(result)
    }

    /// Remove waiter from the queue.
    ///
    /// This happens if the waiter timed out, e.g. checkout timeout,
    /// or the caller got cancelled.
    pub(super) fn remove_waiter(&mut self, id: FrontendPid) {
        if let Some(waiter) = self.waiting.pop_front()
            && waiter.request.id != id
        {
            // Put me back.
            self.waiting.push_front(waiter);

            // Slow search, but we should be somewhere towards the front
            // if the runtime is doing scheduling correctly.
            for (i, waiter) in self.waiting.iter().enumerate() {
                if waiter.request.id == id {
                    self.waiting.remove(i);
                    break;
                }
            }
        }
    }

    pub(super) fn close_waiters(&mut self, err: Error) {
        for waiter in self.waiting.drain(..) {
            let _ = waiter.tx.send(Err(err));
        }
    }

    pub(super) fn set_role(&mut self, role: Role) -> bool {
        let changed = role != self.role;
        self.role = role;

        changed
    }
}

/// Result of connection check into the pool.
#[derive(Debug, Copy, Clone)]
pub(super) struct CheckInResult {
    pub(super) server_error: bool,
    pub(super) replenish: bool,
}

#[derive(Debug, Copy, Clone, PartialEq)]
pub(super) enum ShouldCreate {
    No,
    Yes {
        reason: ConnectReason,
        min: usize,
        max: usize,
        idle: usize,
        taken: usize,
        waiting: usize,
    },
}

impl ShouldCreate {
    pub(super) fn yes(&self) -> bool {
        matches!(self, Self::Yes { .. })
    }
}

impl Display for ShouldCreate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::No => write!(f, "no"),
            Self::Yes {
                reason,
                min,
                max,
                idle,
                taken,
                waiting,
            } => {
                write!(
                    f,
                    "reason={}, min={}, max={}, idle={}, taken={}, waiting={}",
                    reason, min, max, idle, taken, waiting
                )
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use tokio::sync::oneshot::channel;

    use crate::net::messages::{BackendKeyData, BackendPid, FrontendPid};

    use super::*;

    #[test]
    fn test_default_state() {
        let inner = Inner::default();

        assert_eq!(inner.idle(), 0);
        assert_eq!(inner.checked_out(), 0);
        assert_eq!(inner.total(), 0);
        assert!(!inner.online);
        assert!(!inner.paused);
    }

    /// `maybe_check_in` is glue; the merge itself is covered exhaustively by
    /// `pgdog_stats::pool::Stats::check_in`. This only proves the wire is
    /// connected, so a drained server histogram can't silently go nowhere.
    #[test]
    fn test_check_in_hands_the_server_histogram_to_the_pool() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        let mut histogram = Histogram::default();
        histogram.observe(Duration::from_millis(5));

        inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                histogram,
                false,
            )
            .unwrap();

        assert_eq!(inner.stats.query_time_histogram.count(), 1);
        assert_eq!(
            inner.stats.query_time_histogram.sum(),
            Duration::from_millis(5)
        );
    }

    #[test]
    fn test_offline_pool_behavior() {
        let mut inner = Inner::default();

        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        let result = inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();

        assert!(!result.server_error);
        assert_eq!(inner.idle(), 0); // pool offline, connection not added
        assert_eq!(inner.total(), 0);
    }

    #[test]
    fn test_paused_pool_behavior() {
        let mut inner = Inner {
            online: true,
            paused: true,
            ..Default::default()
        };

        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();

        assert_eq!(inner.total(), 0); // pool paused, connection not added
    }

    #[test]
    fn test_draining_pool_closes_returned_connection() {
        let pool = Pool::new_test();
        let server = {
            let mut inner = pool.lock();
            inner.online = true;
            inner.put(Box::new(Server::default()), Instant::now());
            inner
                .take(&Request::default())
                .expect("checkout should succeed")
                .expect("connection should be available")
        };

        assert_eq!(pool.lock().checked_out(), 1);
        assert_eq!(pool.drain(), 0);
        pool.checkin(server).expect("check-in should succeed");

        let inner = pool.lock();
        assert_eq!(inner.checked_out(), 0);
        assert_eq!(inner.idle(), 0);
    }

    #[test]
    fn test_online_pool_accepts_connections() {
        let mut inner = Inner {
            online: true,
            paused: false,
            ..Default::default()
        };

        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        let result = inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();

        assert!(!result.server_error);
        assert_eq!(inner.idle(), 1);
        assert_eq!(inner.total(), 1);
    }

    #[test]
    fn test_server_error_handling() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };

        let server = Box::new(Server::new_error());

        // Simulate server being checked out
        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());
        assert_eq!(inner.checked_out(), 1);

        let result = inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();
        assert!(result.server_error);

        assert_eq!(inner.checked_out(), 0); // Error server removed from taken
        assert_eq!(inner.idle(), 0); // Error server not added to idle
    }

    #[test]
    fn test_should_create_with_waiting_clients() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.max = 5;
        inner.config.min = 1;

        inner.waiting.push_back(Waiter {
            request: Request::default(),
            tx: channel().0,
        });

        assert_eq!(inner.idle(), 0);
        assert!(matches!(
            inner.should_create(),
            ShouldCreate::Yes {
                reason: ConnectReason::ClientWaiting,
                min: 1,
                max: 5,
                idle: 0,
                taken: 0,
                waiting: 1,
            }
        ));
    }

    #[test]
    fn test_should_create_below_minimum() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.min = 2;
        inner.config.max = 5;

        assert!(inner.total() < inner.min());
        assert!(inner.total() < inner.max());
        assert!(matches!(
            inner.should_create(),
            ShouldCreate::Yes {
                reason: ConnectReason::BelowMin,
                min: 2,
                max: 5,
                idle: 0,
                taken: 0,
                waiting: 0,
            }
        ));
    }

    #[test]
    fn test_role_specific_min_and_idle_timeout() {
        let mut inner = Inner {
            role: Role::Auto,
            ..Default::default()
        };
        inner.config.min = 1;
        inner.config.min_primary = Some(2);
        inner.config.min_replica = Some(3);
        inner.config.idle_timeout = Duration::from_millis(10);
        inner.config.idle_timeout_primary = Some(Duration::from_millis(20));
        inner.config.idle_timeout_replica = Some(Duration::from_millis(30));

        // Auto targets use replica settings until role detection completes.
        assert_eq!(inner.min(), 3);
        assert_eq!(inner.idle_timeout(), Duration::from_millis(30));

        inner.set_role(Role::Primary);
        assert_eq!(inner.min(), 2);
        assert_eq!(inner.idle_timeout(), Duration::from_millis(20));

        inner.set_role(Role::Replica);
        assert_eq!(inner.min(), 3);
        assert_eq!(inner.idle_timeout(), Duration::from_millis(30));
    }

    #[test]
    fn test_should_not_create_at_max() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.max = 3;

        assert!(!inner.full());

        // Add 2 idle connections and 1 checked out connection to reach max
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        inner.taken.take(
            FrontendPid::new(),
            BackendPid::for_test(1),
            BackendKeyData::random_legacy(),
        );

        assert_eq!(inner.idle(), 2);
        assert_eq!(inner.checked_out(), 1);
        assert_eq!(inner.total(), inner.config.max);
        assert!(inner.full());
        assert_eq!(inner.should_create(), ShouldCreate::No);
    }

    #[test]
    fn test_close_idle_respects_minimum() {
        let mut inner = Inner::default();
        inner.config.min = 2;
        inner.config.max = 3;
        inner.config.idle_timeout = Duration::from_millis(5_000);

        // Add connections to max
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));

        // Close idle connections - shouldn't close any initially
        inner.close_idle(Instant::now());
        assert_eq!(inner.idle(), inner.config.max);

        // Close after timeout - should respect minimum
        for _ in 0..10 {
            inner.close_idle(Instant::now() + Duration::from_secs(6));
        }
        assert_eq!(inner.idle(), inner.config.min);

        // Further closing should still respect minimum
        inner.config.min = 1;
        inner.close_idle(Instant::now() + Duration::from_secs(6));
        assert_eq!(inner.idle(), inner.config.min);
    }

    #[test]
    fn test_close_old_ignores_minimum() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.min = 1;
        inner.config.max_age = Duration::from_millis(60_000);

        // Add a connection
        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        inner
            .maybe_check_in(
                server,
                Instant::now(),
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();
        assert_eq!(inner.idle(), 1);

        // Close old connections before max age - should keep connection
        inner.close_old(Instant::now() + Duration::from_secs(59));
        assert_eq!(inner.idle(), 1);

        // Close old connections after max age - ignores minimum
        inner.close_old(Instant::now() + Duration::from_secs(61));
        assert_eq!(inner.idle(), 0);
    }

    #[test]
    fn test_connection_lifecycle() {
        let mut inner = Inner::default();

        assert_eq!(inner.total(), 0);

        // Simulate taking a connection
        inner.taken.take(
            FrontendPid::new(),
            BackendPid::for_test(1),
            BackendKeyData::random_legacy(),
        );
        assert_eq!(inner.total(), 1);
        assert_eq!(inner.checked_out(), 1);

        // Clear taken connections
        inner.taken.clear();
        assert_eq!(inner.total(), 0);
        assert_eq!(inner.checked_out(), 0);
    }

    #[test]
    fn test_max_age_enforcement_on_checkin() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.max_age = Duration::from_millis(60_000);

        let server = Box::new(Server::default());

        inner
            .taken
            .take(FrontendPid::new(), server.id(), server.key().clone());

        inner
            .maybe_check_in(
                server,
                Instant::now() + Duration::from_secs(61), // Exceeds max age
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();

        assert_eq!(inner.total(), 0); // Connection not added due to max age
    }

    #[test]
    fn test_peer_lookup() {
        let mut inner = Inner::default();
        let client_id = FrontendPid::new();
        let server_id = BackendPid::for_test(1);
        let cancel_key = BackendKeyData::legacy(server_id.pid, 0);

        assert_eq!(inner.cancel_key(client_id), None);

        inner.taken.take(client_id, server_id, cancel_key.clone());

        assert_eq!(inner.cancel_key(client_id), Some(&cancel_key));
    }

    #[test]
    fn test_taken_server_returns_server_when_mapped() {
        let mut taken = Taken::default();
        let client_id = FrontendPid::new();
        let server_id = BackendPid::for_test(1);
        let cancel_key = BackendKeyData::legacy(server_id.pid, 0);

        // No mapping yet
        assert_eq!(taken.cancel_key(client_id), None);

        // Add mapping
        taken.take(client_id, server_id, cancel_key.clone());

        // Cancel key should be returned for mapped client, pid matches server_id
        let stored = taken.cancel_key(client_id).unwrap();
        assert_eq!(stored.pid(), server_id.pid);
        assert_eq!(stored, &cancel_key);

        // Different client should return None
        let other_client = FrontendPid::new();
        assert_eq!(taken.cancel_key(other_client), None);
    }

    #[test]
    fn test_can_remove() {
        let mut inner = Inner::default();
        inner.config.min = 2;
        inner.config.max = 5;

        assert_eq!(inner.can_remove(), 0); // total=0, min=2

        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        assert_eq!(inner.can_remove(), 0); // total=1, min=2

        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        assert_eq!(inner.can_remove(), 0); // total=2, min=2

        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        assert_eq!(inner.can_remove(), 1); // total=3, min=2
    }

    #[test]
    fn test_take_connection() {
        let mut inner = Inner::default();
        let request = Request::default();

        assert!(inner.take(&request).unwrap().is_none());

        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        let server = inner.take(&request);
        assert!(server.unwrap().is_some());
        assert_eq!(inner.idle(), 0);
        assert_eq!(inner.checked_out(), 1);
    }

    #[test]
    fn test_put_connection_with_waiter() {
        let mut inner = Inner::default();
        let (tx, mut rx) = channel();
        let waiter_request = Request::default();

        inner.waiting.push_back(Waiter {
            request: waiter_request,
            tx,
        });

        let server = Box::new(Server::default());
        inner.put(server, Instant::now());

        assert_eq!(inner.idle(), 0); // Connection given to waiter, not idle
        assert_eq!(inner.checked_out(), 1); // Connection now checked out to waiter
        assert!(inner.waiting.is_empty()); // Waiter was served

        // Verify waiter received the connection
        assert!(rx.try_recv().is_ok());
    }

    #[test]
    fn test_put_connection_no_waiters() {
        let mut inner = Inner::default();
        let server = Box::new(Server::default());

        inner.put(server, Instant::now());

        assert_eq!(inner.idle(), 1); // Connection added to idle pool
        assert_eq!(inner.checked_out(), 0);
        assert!(inner.waiting.is_empty());
    }

    #[test]
    fn test_dump_idle() {
        let mut inner = Inner::default();
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));
        inner
            .idle_connections
            .push_back(Box::new(Server::default()));

        assert_eq!(inner.idle(), 2);
        inner.dump_idle();
        assert_eq!(inner.idle(), 0);
    }

    #[test]
    fn test_remove_waiter() {
        let mut inner = Inner::default();
        let (tx1, _) = channel();
        let (tx2, _) = channel();
        let (tx3, _) = channel();

        let req1 = Request::default();
        let req2 = Request::default();
        let req3 = Request::default();
        let target_id = req2.id;

        inner.waiting.push_back(Waiter {
            request: req1,
            tx: tx1,
        });
        inner.waiting.push_back(Waiter {
            request: req2,
            tx: tx2,
        });
        inner.waiting.push_back(Waiter {
            request: req3,
            tx: tx3,
        });

        assert_eq!(inner.waiting.len(), 3);
        inner.remove_waiter(target_id);
        assert_eq!(inner.waiting.len(), 2);
    }

    #[test]
    fn test_close_waiters() {
        let mut inner = Inner::default();
        let (tx1, mut rx1) = channel();
        let (tx2, mut rx2) = channel();

        inner.waiting.push_back(Waiter {
            request: Request::default(),
            tx: tx1,
        });
        inner.waiting.push_back(Waiter {
            request: Request::default(),
            tx: tx2,
        });

        assert_eq!(inner.waiting.len(), 2);
        inner.close_waiters(Error::CheckoutTimeout);
        assert_eq!(inner.waiting.len(), 0);

        // Verify waiters received the correct error
        assert_eq!(rx1.try_recv().unwrap().unwrap_err(), Error::CheckoutTimeout);
        assert_eq!(rx2.try_recv().unwrap().unwrap_err(), Error::CheckoutTimeout);
    }

    #[test]
    fn test_should_create_for_waiting_clients_even_above_minimum() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.min = 1;
        inner.config.max = 5;

        // Add connections above minimum but all are checked out (no idle)
        inner.taken.take(
            FrontendPid::new(),
            BackendPid::for_test(1),
            BackendKeyData::random_legacy(),
        );
        inner.taken.take(
            FrontendPid::new(),
            BackendPid::for_test(2),
            BackendKeyData::random_legacy(),
        );

        // Add a waiting client
        inner.waiting.push_back(Waiter {
            request: Request::default(),
            tx: channel().0,
        });

        assert!(inner.total() > inner.min()); // Above minimum
        assert!(inner.total() < inner.max()); // Below maximum
        assert_eq!(inner.idle(), 0); // No idle connections
        assert!(!inner.waiting.is_empty()); // Has waiting clients
        assert!(matches!(
            inner.should_create(),
            ShouldCreate::Yes {
                reason: ConnectReason::ClientWaiting,
                min: 1,
                max: 5,
                idle: 0,
                taken: 2,
                waiting: 1,
            }
        ));
    }

    #[test]
    fn test_should_not_create_offline() {
        let mut inner = Inner {
            online: false,
            ..Default::default()
        };
        inner.config.min = 2;

        assert!(inner.total() < inner.min());
        assert_eq!(inner.should_create(), ShouldCreate::No);
    }

    #[test]
    fn test_set_taken() {
        let mut inner = Inner::default();
        let client = FrontendPid::new();
        let server = BackendPid::for_test(1);

        assert_eq!(inner.checked_out(), 0);

        let mut taken = Taken::default();
        taken.take(client, server, BackendKeyData::legacy(server.pid, 0));

        inner.set_taken(taken);
        assert_eq!(inner.checked_out(), 1);
    }

    #[test]
    fn test_put_connection_skips_dropped_waiters() {
        let mut inner = Inner::default();
        let (tx1, _rx1) = channel(); // Will be dropped
        let (tx2, _rx2) = channel(); // Will be dropped
        let (tx3, mut rx3) = channel(); // Will remain active

        let req1 = Request::default();
        let req2 = Request::default();
        let req3 = Request::default();

        // Add three waiters to the queue
        inner.waiting.push_back(Waiter {
            request: req1,
            tx: tx1,
        });
        inner.waiting.push_back(Waiter {
            request: req2,
            tx: tx2,
        });
        inner.waiting.push_back(Waiter {
            request: req3,
            tx: tx3,
        });

        // Drop the first two receivers to simulate cancelled waiters
        drop(_rx1);
        drop(_rx2);

        assert_eq!(inner.waiting.len(), 3);

        let server = Box::new(Server::default());
        inner.put(server, Instant::now());

        // All waiters should be removed from queue since we tried each one
        assert_eq!(inner.waiting.len(), 0);
        // Connection should be given to the third waiter (the only one still listening)
        assert_eq!(inner.checked_out(), 1);
        assert_eq!(inner.idle(), 0);

        // Verify the third waiter received the connection
        assert!(rx3.try_recv().is_ok());
    }

    #[test]
    fn test_put_connection_all_waiters_dropped() {
        let mut inner = Inner::default();
        let (tx1, _rx1) = channel();
        let (tx2, _rx2) = channel();

        let req1 = Request::default();
        let req2 = Request::default();

        inner.waiting.push_back(Waiter {
            request: req1,
            tx: tx1,
        });
        inner.waiting.push_back(Waiter {
            request: req2,
            tx: tx2,
        });

        // Drop all receivers
        drop(_rx1);
        drop(_rx2);

        assert_eq!(inner.waiting.len(), 2);

        let server = Box::new(Server::default());
        inner.put(server, Instant::now());

        // All waiters should be removed since they were all dropped
        assert_eq!(inner.waiting.len(), 0);
        // Connection should go to idle pool since no waiters could receive it
        assert_eq!(inner.idle(), 1);
        assert_eq!(inner.checked_out(), 0);
    }

    #[test]
    fn test_same_client_checks_out_two_connections() {
        let mut inner = Inner {
            online: true,
            ..Default::default()
        };
        inner.config.max = 2;
        inner.config.min = 0;

        // Add two idle connections to the pool
        let server1 = Box::new(Server::default());
        let server1_id = server1.id();
        let server2 = Box::new(Server::default());
        let server2_id = server2.id();
        inner.idle_connections.push_back(server1);
        inner.idle_connections.push_back(server2);

        assert_eq!(inner.idle(), 2);
        assert_eq!(inner.checked_out(), 0);
        assert_eq!(inner.total(), 2);

        // Same client ID for both requests
        let client_id = FrontendPid::new();
        let request = Request::unrouted(client_id);

        // Check out first connection
        let conn1 = inner
            .take(&request)
            .unwrap()
            .expect("should get connection");
        assert_eq!(inner.idle(), 1);
        assert_eq!(inner.checked_out(), 1);
        assert_eq!(inner.total(), 2);

        // Check out second connection with the same client ID
        let conn2 = inner
            .take(&request)
            .unwrap()
            .expect("should get connection");
        assert_eq!(inner.idle(), 0);
        assert_eq!(inner.checked_out(), 2);
        assert_eq!(inner.total(), 2);

        // Verify the connections are different
        assert_ne!(conn1.id(), conn2.id());

        // Check in both connections
        let now = Instant::now();
        inner
            .maybe_check_in(
                conn1,
                now,
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();
        assert_eq!(inner.idle(), 1);
        assert_eq!(inner.checked_out(), 1);
        assert_eq!(inner.total(), 2);

        inner
            .maybe_check_in(
                conn2,
                now,
                BackendCounts::default(),
                Histogram::default(),
                false,
            )
            .unwrap();
        assert_eq!(inner.idle(), 2);
        assert_eq!(inner.checked_out(), 0);
        assert_eq!(inner.total(), 2);

        // Verify the specific servers are back in the idle pool
        let idle_ids: Vec<_> = inner.idle_conns().iter().map(|s| s.id()).collect();
        assert!(idle_ids.contains(&server1_id));
        assert!(idle_ids.contains(&server2_id));
    }
}
