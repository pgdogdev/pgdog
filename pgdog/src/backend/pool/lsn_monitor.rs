use std::{
    ops::{Deref, DerefMut},
    time::{Duration, SystemTime},
};

use tokio::{select, time::MissedTickBehavior};
use tracing::{debug, error, trace};

use crate::{
    backend::{ConnectReason, Server},
    net::DataRow,
    tasks,
};

use super::*;
use pgdog_postgres_types::Format;

use crate::util::{safe_interval, safe_sleep, safe_timeout};
use pgdog_stats::LsnStats as StatsLsnStats;
pub(crate) use pgdog_stats::replication::ReplicaLag;

static AURORA_DETECTION_QUERY: &str = "SELECT to_regproc('aurora_version') IS NOT NULL";

static LSN_QUERY: &str = "
WITH recovery AS MATERIALIZED (
    SELECT pg_is_in_recovery() AS replica
),
wal AS MATERIALIZED (
    SELECT
        replica,
        CASE
            WHEN replica THEN
                COALESCE(
                    pg_last_wal_replay_lsn(),
                    pg_last_wal_receive_lsn()
                )
            ELSE
                pg_current_wal_lsn()
        END AS lsn
    FROM recovery
)
SELECT
    replica,
    lsn,
    lsn - '0/0'::pg_lsn AS offset_bytes,
    CASE
        WHEN replica THEN
            COALESCE(pg_last_xact_replay_timestamp() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')
        ELSE
            now() AT TIME ZONE 'UTC'
    END AS timestamp,
    CASE
        WHEN replica THEN
            (pg_control_checkpoint()).timeline_id
        ELSE
            ('x' || substr(pg_walfile_name(lsn), 1, 8))::bit(32)::int
    END AS timeline
FROM wal
";

static AURORA_LSN_QUERY: &str = "
SELECT
    pg_is_in_recovery() AS replica,
    '0/0'::pg_lsn AS lsn,
    0::bigint AS offset_bytes,
    now() AS timestamp,
    1::integer
"; // Timeline doesn't matter on Aurora I don't think. We don't use it anyway.

/// LSN information.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LsnStats {
    inner: StatsLsnStats,
}

impl Deref for LsnStats {
    type Target = StatsLsnStats;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for LsnStats {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl From<StatsLsnStats> for LsnStats {
    fn from(value: StatsLsnStats) -> Self {
        Self { inner: value }
    }
}

impl LsnStats {
    /// How old the stats are.
    pub(crate) fn lsn_age(&self, now: SystemTime) -> Duration {
        now.duration_since(self.fetched).unwrap_or_default()
    }

    /// Stats contain real data.
    pub(crate) fn valid(&self) -> bool {
        self.inner.valid()
    }
}

impl LsnStats {
    /// Decode an LSN query row. Returns `None` if the replica, LSN, offset or
    /// timeline column is missing or malformed, or if the stats are not valid.
    /// The timestamp falls back to its default because its text form depends
    /// on the server's `DateStyle` and time zone, and must not block writer
    /// detection.
    fn from_row(value: DataRow, aurora: bool) -> Option<Self> {
        let stats: Self = StatsLsnStats {
            replica: value.get(0, Format::Text)?,
            lsn: value.get(1, Format::Text)?,
            offset_bytes: value.get(2, Format::Text)?,
            timestamp: value.get(3, Format::Text).unwrap_or_default(),
            fetched: SystemTime::now(),
            aurora,
            timeline: value.get(4, Format::Text)?,
        }
        .into();
        stats.valid().then_some(stats)
    }
}

/// LSN monitor loop.
pub(super) struct LsnMonitor {
    pool: Pool,
    /// Check interval while load balancer requests wait for an LSN.
    lsn_wait_interval: Duration,
}

impl LsnMonitor {
    pub(super) fn run(pool: &Pool, lsn_wait_interval: Duration) {
        let monitor = Self {
            pool: pool.clone(),
            lsn_wait_interval,
        };

        tasks::spawn("pool lsn monitor", async move {
            monitor.spawn().await;
        });
    }

    async fn run_query(&self, conn: &mut Server, query: &str) -> Option<DataRow> {
        match safe_timeout(self.pool.config().lsn_check_timeout, conn.fetch_all(query)).await {
            Ok(Ok(rows)) => rows.into_iter().next(),
            Ok(Err(err)) => {
                error!("lsn monitor query error: {} [{}]", err, self.pool.addr());
                None
            }
            Err(_) => {
                error!("lsn monitor query timeout [{}]", self.pool.addr());
                None
            }
        }
    }

    async fn detect_aurora(&self, conn: &mut Server) -> Option<bool> {
        match safe_timeout(
            self.pool.config().lsn_check_timeout,
            conn.fetch_all::<DataRow>(AURORA_DETECTION_QUERY),
        )
        .await
        {
            Ok(Ok(rows)) => {
                let row_count = rows.len();
                let is_aurora = if row_count == 1 {
                    rows.into_iter()
                        .next()
                        .and_then(|row| row.get::<bool>(0, Format::Text))
                } else {
                    None
                };
                match is_aurora {
                    Some(true) => debug!("aurora detected [{}]", self.pool.addr()),
                    Some(false) => {}
                    None => error!(
                        "lsn monitor aurora detection returned unexpected result ({} rows) [{}]",
                        row_count,
                        self.pool.addr()
                    ),
                }
                is_aurora
            }
            Ok(Err(err)) => {
                error!(
                    "lsn monitor aurora detection error: {} [{}]",
                    err,
                    self.pool.addr()
                );
                None
            }
            Err(_) => {
                error!(
                    "lsn monitor aurora detection timeout [{}]",
                    self.pool.addr()
                );
                None
            }
        }
    }

    async fn spawn(&self) {
        select! {
            _ = safe_sleep(self.pool.config().lsn_check_delay) => {},
            _ = self.pool.inner().lsn_wait.notified() => {},
            _ = self.pool.comms().shutdown.cancelled() => { return; }
        }

        debug!("lsn monitor loop is running [{}]", self.pool.addr());

        let mut aurora_detected: Option<bool> = None;
        let mut interval = safe_interval(self.pool.config().lsn_check_interval);
        // this could be created from MAX_DURATION effectively disabling the timer
        let mut wait_interval = safe_interval(self.lsn_wait_interval);
        wait_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let waiting = self.pool.inner().lsn.receiver_count() > 0;

            select! {
                _ = interval.tick() => {},
                _ = self.pool.inner().lsn_wait.notified(), if !waiting => {
                    // The permit can be left over from a reader that is gone.
                    if self.pool.inner().lsn.receiver_count() == 0 {
                        continue;
                    }
                    // trigger immediate lsn check if someone subscribed and
                    // we are not already having this interval enabled
                    wait_interval.reset();
                },
                // trigger fast checks only if anyone waiting for it
                _ = wait_interval.tick(), if waiting => {},
                _ = self.pool.comms().shutdown.cancelled() => { break; }
            }

            match self.run_check(aurora_detected).await {
                Ok(result) => aurora_detected = result,
                Err(Error::Offline) => break,
                Err(_) => continue,
            }
        }

        debug!("lsn monitor shutdown [{}]", self.pool.addr());
    }

    async fn run_check(&self, mut aurora_detected: Option<bool>) -> Result<Option<bool>, Error> {
        let mut conn = match self.get_connection().await {
            Ok(conn) => conn,
            Err(Error::Offline) => return Err(Error::Offline),
            Err(err) => {
                error!("lsn monitor checkout error: {} [{}]", err, self.pool.addr());
                self.invalidate_if_auto();
                return Err(err);
            }
        };

        if aurora_detected.is_none() {
            aurora_detected = self.detect_aurora(&mut conn).await;
        }

        // Aurora detection failed, try again next iteration.
        let Some(aurora) = aurora_detected else {
            self.invalidate_if_auto();
            return Ok(None);
        };

        let query = if aurora { AURORA_LSN_QUERY } else { LSN_QUERY };

        match self.run_query(&mut conn, query).await {
            Some(row) => {
                drop(conn);
                match LsnStats::from_row(row, aurora) {
                    Some(stats) => {
                        self.pool.set_lsn_stats(stats);
                        trace!("lsn monitor stats updated [{}]", self.pool.addr());
                    }
                    None => {
                        error!("lsn monitor malformed row [{}]", self.pool.addr());
                        self.invalidate_if_auto();
                    }
                }
            }
            None => self.invalidate_if_auto(),
        }

        Ok(aurora_detected)
    }

    /// Stale writer stats must not keep routing writes to a server whose
    /// role can no longer be confirmed, while preserving standby LSN samples
    /// for replica lag tracking.
    fn invalidate_if_auto(&self) {
        if self.pool.config().role_detection {
            self.pool.revoke_writer_evidence();
        }
    }

    async fn get_connection(&self) -> Result<LsnConnection, Error> {
        match self.pool.get(&Request::default()).await {
            Ok(conn) => Ok(LsnConnection::Guard(conn)),
            Err(Error::Offline) => Err(Error::Offline),
            Err(Error::CheckoutTimeout) => Ok(LsnConnection::Conn(Box::new(
                self.pool.standalone(ConnectReason::LsnCheck).await?,
            ))),
            Err(err) => Err(err),
        }
    }
}

enum LsnConnection {
    Guard(Guard),
    Conn(Box<Server>),
}

impl Deref for LsnConnection {
    type Target = Server;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Guard(guard) => guard.deref(),
            Self::Conn(server) => server,
        }
    }
}

impl DerefMut for LsnConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Guard(guard) => guard.deref_mut(),
            Self::Conn(server) => server,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use pgdog_config::MAX_DURATION;

    use pgdog_postgres_types::TimestampTz;
    use pgdog_stats::Lsn;
    use tokio::time::{sleep, timeout};

    #[test]
    fn test_lsn_stats_unsigned_offset() {
        let mut row = DataRow::new();
        row.add(true);
        row.add("FFFFFFFF/FFFFFFFF");
        row.add("18446744073709551615");
        row.add("2026-07-01 13:33:10.000000+00");
        row.add(1i64);
        let stats = LsnStats::from_row(row, false).expect("row should decode");
        assert_eq!(stats.lsn.lsn, u64::MAX);
        assert_eq!(stats.offset_bytes, u64::MAX);
    }

    #[tokio::test]
    async fn test_writer_evidence_cleared_on_failed_observation() {
        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config {
                role_detection: true,
                ..Config::default()
            },
        });
        let role_changed = || {
            timeout(
                Duration::from_millis(100),
                pool.inner().lsn_role_change.notified(),
            )
        };
        let stats = |replica| -> LsnStats {
            StatsLsnStats {
                replica,
                lsn: Lsn::from_u64(42),
                offset_bytes: 42,
                timestamp: TimestampTz::default(),
                fetched: SystemTime::now(),
                aurora: false,
                timeline: 1,
            }
            .into()
        };
        let lsn = pool.subscribe_lsn();

        // A malformed row (bad boolean, missing columns) is not an observation.
        let mut row = DataRow::new();
        row.add("not a bool");
        row.add("0/2A");
        assert!(LsnStats::from_row(row, false).is_none());

        for revoke in [false, true] {
            pool.set_lsn_stats(stats(false));
            assert!(pool.lsn_stats().valid());
            assert_eq!(*lsn.borrow(), 42);
            assert!(role_changed().await.is_ok());

            if revoke {
                assert!(pool.revoke_writer_evidence());
            } else {
                pool.invalidate_lsn_stats();
            }
            assert!(!pool.lsn_stats().valid());
            assert_eq!(*lsn.borrow(), 0);
            assert!(role_changed().await.is_ok(), "clearing should notify");
        }

        // A published standby observation is kept.
        pool.set_lsn_stats(stats(true));
        assert!(role_changed().await.is_ok());
        assert!(!pool.revoke_writer_evidence());
        assert!(pool.lsn_stats().valid());
        assert!(pool.lsn_stats().replica);
        assert_eq!(*lsn.borrow(), 42);
        assert!(role_changed().await.is_err());
    }

    // A launched pool against the local Postgres. The default `lsn_check_delay`
    // is `MAX_DURATION`, so the background LSN monitor spawned by `launch()`
    // stays asleep and never competes with the `run_check` calls below.
    fn monitor() -> LsnMonitor {
        crate::logger();
        let pool = Pool::new_test();
        pool.launch();
        LsnMonitor {
            pool,
            lsn_wait_interval: MAX_DURATION,
        }
    }

    #[tokio::test]
    async fn test_run_check_detects_non_aurora() {
        let monitor = monitor();

        // No prior detection: run_check must detect Aurora (false locally),
        // run the standard LSN query and update the stats.
        let result = monitor.run_check(None).await;
        assert_eq!(result, Ok(Some(false)));

        let stats = monitor.pool.lsn_stats();
        assert!(stats.valid(), "stats should be valid after a check");
        assert!(!stats.replica, "local Postgres is a primary");
        assert!(!stats.aurora, "local Postgres is not Aurora");
        assert!(stats.lsn.lsn > 0, "primary LSN should advance past 0");
        assert!(stats.offset_bytes > 0, "offset bytes should be positive");
        assert_eq!(
            stats.timestamp.offset,
            Some(0),
            "timestamp should be in UTC"
        );

        monitor.pool.shutdown();
    }

    #[tokio::test]
    async fn test_run_check_skips_aurora_detection_when_known() {
        let monitor = monitor();

        // Detection already done: run_check must reuse `Some(false)` and still
        // produce valid stats via the standard query.
        let result = monitor.run_check(Some(false)).await;
        assert_eq!(result, Ok(Some(false)));

        let stats = monitor.pool.lsn_stats();
        assert!(stats.valid());
        assert!(!stats.aurora);
        assert!(stats.lsn.lsn > 0);

        monitor.pool.shutdown();
    }

    #[tokio::test]
    async fn test_run_check_aurora_query_path() {
        let monitor = monitor();

        // When told the server is Aurora, run_check uses the Aurora query,
        // which reports a zero LSN. Aurora stats are still valid at LSN 0.
        let result = monitor.run_check(Some(true)).await;
        assert_eq!(result, Ok(Some(true)));

        let stats = monitor.pool.lsn_stats();
        assert!(stats.aurora, "stats should be flagged Aurora");
        assert!(stats.valid(), "Aurora stats are valid even at LSN 0");
        assert_eq!(stats.lsn.lsn, 0, "Aurora query reports zero LSN");
        assert_eq!(stats.offset_bytes, 0);
        assert!(!stats.replica);

        monitor.pool.shutdown();
    }

    #[tokio::test]
    async fn test_run_check_offline_returns_offline() {
        let monitor = monitor();
        monitor.pool.shutdown();

        // A shut-down pool can't hand out connections: checkout returns
        // Offline and run_check propagates it so the loop can break.
        let result = monitor.run_check(None).await;
        assert_eq!(result, Err(Error::Offline));
    }

    #[tokio::test]
    async fn test_run_check_notifies_on_role_change() {
        let monitor = monitor();

        // Seed the stats as if the server were previously seen as a replica.
        monitor.pool.set_lsn_stats(
            StatsLsnStats {
                replica: true,
                lsn: Lsn::default(),
                offset_bytes: 0,
                timestamp: TimestampTz::default(),
                fetched: SystemTime::now(),
                aurora: false,
                timeline: 0,
            }
            .into(),
        );

        // The check observes the local primary (replica = false), a role
        // change, so it must fire the role-change notification.
        let result = monitor.run_check(Some(false)).await;
        assert_eq!(result, Ok(Some(false)));
        assert!(!monitor.pool.lsn_stats().replica);

        assert!(
            timeout(
                Duration::from_millis(200),
                monitor.pool.inner().lsn_role_change.notified()
            )
            .await
            .is_ok(),
            "role change should have been notified"
        );

        monitor.pool.shutdown();
    }

    #[tokio::test]
    async fn test_run_check_no_notify_without_role_change() {
        let monitor = monitor();

        // Establish the current role first. The seed default is "replica",
        // so this first check flips to primary and fires one notification —
        // drain that stored permit before testing the steady state.
        assert_eq!(monitor.run_check(Some(false)).await, Ok(Some(false)));
        let _ = safe_timeout(
            Duration::from_millis(50),
            monitor.pool.inner().lsn_role_change.notified(),
        )
        .await;

        // A second check sees the same role, so no notification fires and
        // the `notified()` future stays pending until the timeout.
        assert_eq!(monitor.run_check(Some(false)).await, Ok(Some(false)));

        assert!(
            timeout(
                Duration::from_millis(100),
                monitor.pool.inner().lsn_role_change.notified()
            )
            .await
            .is_err(),
            "no role change should mean no notification"
        );

        monitor.pool.shutdown();
    }

    #[tokio::test]
    async fn test_get_connection_falls_back_to_standalone_when_saturated() {
        crate::logger();

        // Short enough to keep the test fast, long enough for the first
        // connection on a slow test host.
        let config = Config {
            max: 1,
            min: 1,
            checkout_timeout: Duration::from_millis(250),
            ..Config::default()
        };

        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config,
        });
        pool.launch();

        // Saturate the pool by holding its only connection.
        let _hold = pool.get(&Request::default()).await.unwrap();
        assert_eq!(pool.lock().idle(), 0);

        // get_connection returns a standalone connection only after its
        // pool checkout hits the checkout timeout.
        let monitor = LsnMonitor {
            pool: pool.clone(),
            lsn_wait_interval: MAX_DURATION,
        };
        let mut conn = monitor.get_connection().await.unwrap();
        assert!(
            matches!(conn, LsnConnection::Conn(_)),
            "saturated pool should yield a standalone connection"
        );

        // The standalone connection is usable.
        assert!(monitor.run_query(&mut conn, LSN_QUERY).await.is_some());

        pool.shutdown();
    }

    #[test]
    fn test_aurora_stats_valid_with_zero_lsn() {
        let stats: LsnStats = StatsLsnStats {
            replica: true,
            lsn: Lsn::default(),
            offset_bytes: 0,
            timestamp: TimestampTz::default(),
            fetched: SystemTime::now(),
            aurora: true,
            timeline: 0,
        }
        .into();

        assert!(
            stats.valid(),
            "Aurora stats should be valid even with zero LSN"
        );
    }

    #[test]
    fn test_non_aurora_stats_invalid_with_zero_lsn() {
        let stats: LsnStats = StatsLsnStats {
            replica: true,
            lsn: Lsn::default(),
            offset_bytes: 0,
            timestamp: TimestampTz::default(),
            fetched: SystemTime::now(),
            aurora: false,
            timeline: 0,
        }
        .into();

        assert!(
            !stats.valid(),
            "Non-Aurora stats should be invalid with zero LSN"
        );
    }

    #[tokio::test]
    async fn test_lsn_wait_first_subscriber_gets_update_inside_interval() {
        crate::logger();
        let interval = Duration::from_secs(1);
        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config {
                lsn_check_delay: Duration::ZERO,
                lsn_check_interval: Duration::from_secs(60),
                ..Config::default()
            },
        });
        pool.launch_with_lsn_wait(interval);

        // Let the startup check finish, so the monitor sleeps on its 60s tick.
        timeout(Duration::from_secs(5), async {
            while !pool.lsn_stats().valid() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("startup check should be done");

        // Move the LSN, so only a new check can report a change.
        pool.get(&Request::default())
            .await
            .unwrap()
            .execute("SELECT pg_logical_emit_message(true, 'pgdog', 'lsn_wait')")
            .await
            .unwrap();

        let mut receiver = pool.subscribe_lsn();
        assert!(
            timeout(interval / 2, receiver.changed()).await.is_ok(),
            "the first subscriber should get the new LSN before the first fast tick"
        );

        pool.shutdown();
    }

    #[tokio::test]
    async fn test_lsn_wait_subscriber_ends_check_delay() {
        crate::logger();
        // The default `lsn_check_delay` is `MAX_DURATION`, so only a subscriber
        // can start the monitor loop.
        let pool = Pool::new(&PoolConfig {
            address: Address::new_test(),
            config: Config::default(),
        });
        pool.launch_with_lsn_wait(Duration::from_secs(60));

        let mut receiver = pool.subscribe_lsn();
        assert!(
            timeout(Duration::from_secs(5), receiver.changed())
                .await
                .is_ok(),
            "a subscriber should start the LSN check during the delay"
        );
        assert!(pool.lsn_stats().valid());

        pool.shutdown();
    }
}
