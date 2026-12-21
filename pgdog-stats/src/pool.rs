use std::{
    ops::{Add, Div, Sub},
    time::Duration,
};

use pgdog_config::PoolerMode;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub use pgdog_config::pool::{PoolConfig, RoleSpecificConfig};

use crate::{Histogram, LsnStats, ReplicaLag, server::CheckIn};

/// Pool statistics.
///
/// These are updated after each connection check-in.
///
#[derive(Debug, Clone, Default, Copy, Serialize, Deserialize, JsonSchema)]
pub struct Counts {
    /// Number of committed transactions.
    pub xact_count: usize,
    /// Number of transactions committed with 2-phase commit.
    pub xact_2pc_count: usize,
    /// Number of executed queries.
    pub query_count: usize,
    /// How many times a server has been given to a client.
    /// In transaction mode, this equals to `xact_count`.
    pub server_assignment_count: usize,
    /// Number of bytes received by server connections.
    pub received: usize,
    /// Number of bytes sent to server connections.
    pub sent: usize,
    /// Total duration of all transactions.
    pub xact_time: Duration,
    /// Total time spent idling inside transactions.
    pub idle_xact_time: Duration,
    /// Total time spent executing queries.
    pub query_time: Duration,
    /// Total time clients spent waiting for a connection from the pool.
    pub wait_time: Duration,
    /// Total count of Parse messages sent to server connections.
    pub parse_count: usize,
    /// Total count of Bind messages sent to server connections.
    pub bind_count: usize,
    /// Number of times the pool had to rollback unfinished transactions.
    pub rollbacks: usize,
    /// Server connections terminated by Postgres with SQLSTATE `25P03`.
    pub idle_xact_timeouts: usize,
    /// Number of times the pool sent the health check query.
    pub healthchecks: usize,
    /// Total count of Close messages sent to server connections.
    pub close: usize,
    /// Total number of network-related errors detected on server connections.
    pub errors: usize,
    /// Total number of server connections that were cleaned after a dirty session.
    pub cleaned: usize,
    /// Total number of times servers had to synchronize prepared statements from Postgres'
    /// pg_prepared_statements view.
    pub prepared_sync: usize,
    /// Total time spent creating server connections.
    pub connect_time: Duration,
    /// Total number of times the pool attempted to create server connections.
    pub connect_count: usize,
    /// Number of read transactions.
    pub reads: usize,
    /// Number of write transactions.
    pub writes: usize,
    /// Password attempts.
    pub auth_attempts: usize,
    /// Rows reported affected by INSERT command tags.
    pub rows_inserted: usize,
    /// Rows reported affected by UPDATE command tags.
    pub rows_updated: usize,
    /// Rows reported affected by DELETE command tags.
    pub rows_deleted: usize,
    /// Rows reported by COPY command tags.
    pub rows_copied: usize,
    /// Tables created by successfully executed parsed statements.
    pub tables_created: usize,
    /// Tables dropped by successfully executed parsed statements.
    pub tables_dropped: usize,
    /// Successfully executed DDL commands identified by the query parser.
    pub ddl_commands: usize,
    /// Successfully executed DML commands identified by the query parser.
    pub dml_commands: usize,
    /// Checkout timeouts.
    pub checkout_timeouts: usize,
}

impl Sub for Counts {
    type Output = Counts;

    fn sub(self, rhs: Self) -> Self::Output {
        Self {
            xact_count: self.xact_count.saturating_sub(rhs.xact_count),
            xact_2pc_count: self.xact_2pc_count.saturating_sub(rhs.xact_2pc_count),
            query_count: self.query_count.saturating_sub(rhs.query_count),
            server_assignment_count: self
                .server_assignment_count
                .saturating_sub(rhs.server_assignment_count),
            received: self.received.saturating_sub(rhs.received),
            sent: self.sent.saturating_sub(rhs.sent),
            xact_time: self.xact_time.saturating_sub(rhs.xact_time),
            idle_xact_time: self.idle_xact_time.saturating_sub(rhs.idle_xact_time),
            query_time: self.query_time.saturating_sub(rhs.query_time),
            wait_time: self.wait_time.saturating_sub(rhs.wait_time),
            parse_count: self.parse_count.saturating_sub(rhs.parse_count),
            bind_count: self.bind_count.saturating_sub(rhs.bind_count),
            rollbacks: self.rollbacks.saturating_sub(rhs.rollbacks),
            idle_xact_timeouts: self
                .idle_xact_timeouts
                .saturating_sub(rhs.idle_xact_timeouts),
            healthchecks: self.healthchecks.saturating_sub(rhs.healthchecks),
            close: self.close.saturating_sub(rhs.close),
            errors: self.errors.saturating_sub(rhs.errors),
            cleaned: self.cleaned.saturating_sub(rhs.cleaned),
            prepared_sync: self.prepared_sync.saturating_sub(rhs.prepared_sync),
            connect_time: self.connect_time.saturating_sub(rhs.connect_time),
            connect_count: self.connect_count.saturating_sub(rhs.connect_count),
            reads: self.reads.saturating_sub(rhs.reads),
            writes: self.writes.saturating_sub(rhs.writes),
            auth_attempts: self.auth_attempts.saturating_sub(rhs.auth_attempts),
            rows_inserted: self.rows_inserted.saturating_sub(rhs.rows_inserted),
            rows_updated: self.rows_updated.saturating_sub(rhs.rows_updated),
            rows_deleted: self.rows_deleted.saturating_sub(rhs.rows_deleted),
            rows_copied: self.rows_copied.saturating_sub(rhs.rows_copied),
            tables_created: self.tables_created.saturating_sub(rhs.tables_created),
            tables_dropped: self.tables_dropped.saturating_sub(rhs.tables_dropped),
            ddl_commands: self.ddl_commands.saturating_sub(rhs.ddl_commands),
            dml_commands: self.dml_commands.saturating_sub(rhs.dml_commands),
            checkout_timeouts: self.checkout_timeouts.saturating_sub(rhs.checkout_timeouts),
        }
    }
}

impl Add for Counts {
    type Output = Counts;

    fn add(self, rhs: Self) -> Self::Output {
        Self {
            xact_count: self.xact_count.saturating_add(rhs.xact_count),
            xact_2pc_count: self.xact_2pc_count.saturating_add(rhs.xact_2pc_count),
            query_count: self.query_count.saturating_add(rhs.query_count),
            server_assignment_count: self
                .server_assignment_count
                .saturating_add(rhs.server_assignment_count),
            received: self.received.saturating_add(rhs.received),
            sent: self.sent.saturating_add(rhs.sent),
            xact_time: self.xact_time.saturating_add(rhs.xact_time),
            idle_xact_time: self.idle_xact_time.saturating_add(rhs.idle_xact_time),
            query_time: self.query_time.saturating_add(rhs.query_time),
            wait_time: self.wait_time.saturating_add(rhs.wait_time),
            parse_count: self.parse_count.saturating_add(rhs.parse_count),
            bind_count: self.bind_count.saturating_add(rhs.bind_count),
            rollbacks: self.rollbacks.saturating_add(rhs.rollbacks),
            idle_xact_timeouts: self
                .idle_xact_timeouts
                .saturating_add(rhs.idle_xact_timeouts),
            healthchecks: self.healthchecks.saturating_add(rhs.healthchecks),
            close: self.close.saturating_add(rhs.close),
            errors: self.errors.saturating_add(rhs.errors),
            cleaned: self.cleaned.saturating_add(rhs.cleaned),
            prepared_sync: self.prepared_sync.saturating_add(rhs.prepared_sync),
            connect_count: self.connect_count.saturating_add(rhs.connect_count),
            connect_time: self.connect_time.saturating_add(rhs.connect_time),
            reads: self.reads.saturating_add(rhs.reads),
            writes: self.writes.saturating_add(rhs.writes),
            auth_attempts: self.auth_attempts.saturating_add(rhs.auth_attempts),
            rows_inserted: self.rows_inserted.saturating_add(rhs.rows_inserted),
            rows_updated: self.rows_updated.saturating_add(rhs.rows_updated),
            rows_deleted: self.rows_deleted.saturating_add(rhs.rows_deleted),
            rows_copied: self.rows_copied.saturating_add(rhs.rows_copied),
            tables_created: self.tables_created.saturating_add(rhs.tables_created),
            tables_dropped: self.tables_dropped.saturating_add(rhs.tables_dropped),
            ddl_commands: self.ddl_commands.saturating_add(rhs.ddl_commands),
            dml_commands: self.dml_commands.saturating_add(rhs.dml_commands),
            checkout_timeouts: self.checkout_timeouts.saturating_add(rhs.checkout_timeouts),
        }
    }
}

impl Div<usize> for Counts {
    type Output = Counts;

    fn div(self, rhs: usize) -> Self::Output {
        Self {
            xact_count: self.xact_count.checked_div(rhs).unwrap_or(0),
            xact_2pc_count: self.xact_2pc_count.checked_div(rhs).unwrap_or(0),
            query_count: self.query_count.checked_div(rhs).unwrap_or(0),
            server_assignment_count: self.server_assignment_count.checked_div(rhs).unwrap_or(0),
            received: self.received.checked_div(rhs).unwrap_or(0),
            sent: self.sent.checked_div(rhs).unwrap_or(0),
            xact_time: self.xact_time.checked_div(rhs as u32).unwrap_or_default(),
            idle_xact_time: self
                .idle_xact_time
                .checked_div(rhs as u32)
                .unwrap_or_default(),
            query_time: self.query_time.checked_div(rhs as u32).unwrap_or_default(),
            wait_time: self.wait_time.checked_div(rhs as u32).unwrap_or_default(),
            parse_count: self.parse_count.checked_div(rhs).unwrap_or(0),
            bind_count: self.bind_count.checked_div(rhs).unwrap_or(0),
            rollbacks: self.rollbacks.checked_div(rhs).unwrap_or(0),
            idle_xact_timeouts: self.idle_xact_timeouts.checked_div(rhs).unwrap_or(0),
            healthchecks: self.healthchecks.checked_div(rhs).unwrap_or(0),
            close: self.close.checked_div(rhs).unwrap_or(0),
            errors: self.errors.checked_div(rhs).unwrap_or(0),
            cleaned: self.cleaned.checked_div(rhs).unwrap_or(0),
            prepared_sync: self.prepared_sync.checked_div(rhs).unwrap_or(0),
            connect_time: self
                .connect_time
                .checked_div(rhs as u32)
                .unwrap_or_default(),
            connect_count: self.connect_count.checked_div(rhs).unwrap_or(0),
            reads: self.reads.checked_div(rhs).unwrap_or(0),
            writes: self.writes.checked_div(rhs).unwrap_or(0),
            auth_attempts: self.auth_attempts.checked_div(rhs).unwrap_or(0),
            rows_inserted: self.rows_inserted.checked_div(rhs).unwrap_or(0),
            rows_updated: self.rows_updated.checked_div(rhs).unwrap_or(0),
            rows_deleted: self.rows_deleted.checked_div(rhs).unwrap_or(0),
            rows_copied: self.rows_copied.checked_div(rhs).unwrap_or(0),
            tables_created: self.tables_created.checked_div(rhs).unwrap_or(0),
            tables_dropped: self.tables_dropped.checked_div(rhs).unwrap_or(0),
            ddl_commands: self.ddl_commands.checked_div(rhs).unwrap_or(0),
            dml_commands: self.dml_commands.checked_div(rhs).unwrap_or(0),
            checkout_timeouts: self.checkout_timeouts.checked_div(rhs).unwrap_or(0),
        }
    }
}

#[derive(Debug, Clone, Default, Copy, Serialize, Deserialize, JsonSchema)]
pub struct Stats {
    // Total counts.
    pub counts: Counts,
    /// Counts since last average calculation.
    #[serde(skip)]
    last_counts: Counts,
    // Average counts.
    pub averages: Counts,
    /// Query duration histogram for the pool's lifetime. Never reset.
    pub query_time_histogram: Histogram,
}

impl Stats {
    /// Fold a checked-in server's stats into the pool totals.
    pub fn check_in(&mut self, stats: CheckIn) {
        self.counts = self.counts + stats.counts;
        self.query_time_histogram += stats.query_time_histogram;
    }

    /// Calculate averages.
    pub fn calc_averages(&mut self, time: Duration) {
        let secs = time.as_secs() as usize;
        if secs > 0 {
            let diff = self.counts - self.last_counts;
            self.averages = diff / secs;
            self.averages.query_time = diff.query_time
                / diff
                    .query_count
                    .try_into()
                    .unwrap_or(u32::MAX)
                    .clamp(1, u32::MAX);
            self.averages.xact_time = diff.xact_time
                / diff
                    .xact_count
                    .try_into()
                    .unwrap_or(u32::MAX)
                    .clamp(1, u32::MAX);
            self.averages.wait_time = diff.wait_time
                / diff
                    .server_assignment_count
                    .try_into()
                    .unwrap_or(u32::MAX)
                    .clamp(1, u32::MAX);
            self.averages.connect_time = diff.connect_time
                / diff
                    .connect_count
                    .try_into()
                    .unwrap_or(u32::MAX)
                    .clamp(1, u32::MAX);
            let queries_in_xact = diff
                .query_count
                .wrapping_sub(diff.xact_count)
                .clamp(1, u32::MAX as usize);
            self.averages.idle_xact_time =
                diff.idle_xact_time / queries_in_xact.try_into().unwrap_or(u32::MAX);
            self.averages.reads = diff.reads.checked_div(diff.xact_count).unwrap_or_default();
            self.averages.writes = diff.writes.checked_div(diff.xact_count).unwrap_or_default();

            self.last_counts = self.counts;
        }
    }
}

/// Real-time state of each connection pool.
/// Pool state.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, JsonSchema)]
pub struct State {
    /// Number of connections checked out.
    pub checked_out: usize,
    /// Number of idle connections.
    pub idle: usize,
    /// Total number of connections managed by the pool.
    pub total: usize,
    /// Is the pool online?
    pub online: bool,
    /// Pool has no idle connections.
    pub empty: bool,
    /// Pool configuration.
    #[serde(skip)]
    pub config: PoolConfig,
    /// The pool is paused.
    pub paused: bool,
    /// Number of clients waiting for a connection.
    pub waiting: usize,
    /// Errors.
    pub errors: usize,
    /// Out of sync
    pub out_of_sync: usize,
    /// Re-synced servers.
    pub re_synced: usize,
    /// Locked
    pub locked: usize,
    /// Statistics
    pub stats: Stats,
    /// Max wait.
    pub maxwait: Duration,
    /// Pool mode
    pub pooler_mode: PoolerMode,
    /// Lag
    pub replica_lag: ReplicaLag,
    /// Force closed.
    pub force_close: usize,
    // LSN stats.
    pub lsn_stats: LsnStats,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::histogram::Bounds;
    use crate::server::Counts as ServerCounts;

    fn statement_counts(value: usize) -> Counts {
        Counts {
            rows_copied: value,
            tables_created: value,
            tables_dropped: value,
            ddl_commands: value,
            dml_commands: value,
            ..Default::default()
        }
    }

    #[test]
    fn statement_metrics_support_count_arithmetic() {
        let sum = statement_counts(4) + statement_counts(2);
        assert_eq!(sum.rows_copied, 6);
        assert_eq!(sum.tables_created, 6);
        assert_eq!(sum.tables_dropped, 6);
        assert_eq!(sum.ddl_commands, 6);
        assert_eq!(sum.dml_commands, 6);

        let difference = statement_counts(4) - statement_counts(2);
        assert_eq!(difference.rows_copied, 2);
        assert_eq!(difference.tables_created, 2);
        assert_eq!(difference.tables_dropped, 2);
        assert_eq!(difference.ddl_commands, 2);
        assert_eq!(difference.dml_commands, 2);

        let average = statement_counts(4) / 2;
        assert_eq!(average.rows_copied, 2);
        assert_eq!(average.tables_created, 2);
        assert_eq!(average.tables_dropped, 2);
        assert_eq!(average.ddl_commands, 2);
        assert_eq!(average.dml_commands, 2);
    }

    /// Explicit bounds, so tests don't depend on the process-wide latch.
    fn bounds() -> Bounds {
        Bounds::try_from_millis(&[1.0, 10.0, 100.0]).expect("valid ladder")
    }

    fn samples(millis: &[u64]) -> Histogram {
        let bounds = bounds();
        let mut histogram = Histogram::default();
        for ms in millis {
            histogram.observe_with(Duration::from_millis(*ms), &bounds);
        }
        histogram
    }

    fn queries(count: usize, query_time: Duration) -> ServerCounts {
        ServerCounts {
            queries: count,
            query_time,
            ..Default::default()
        }
    }

    fn checked_in(counts: ServerCounts, query_time_histogram: Histogram) -> CheckIn {
        CheckIn {
            counts,
            query_time_histogram,
        }
    }

    #[test]
    fn check_in_adds_counts_and_merges_samples() {
        let mut stats = Stats::default();

        stats.check_in(checked_in(
            queries(2, Duration::from_millis(7)),
            samples(&[5, 2]),
        ));

        assert_eq!(stats.counts.query_count, 2);
        assert_eq!(stats.counts.query_time, Duration::from_millis(7));
        assert_eq!(stats.query_time_histogram.count(), 2);
        assert_eq!(stats.query_time_histogram.sum(), Duration::from_millis(7));
    }

    #[test]
    fn check_in_accumulates_across_servers() {
        let mut stats = Stats::default();

        stats.check_in(checked_in(
            queries(1, Duration::from_millis(5)),
            samples(&[5]),
        ));
        stats.check_in(checked_in(
            queries(3, Duration::from_millis(60)),
            samples(&[20, 20, 20]),
        ));

        assert_eq!(stats.counts.query_count, 4);
        assert_eq!(stats.query_time_histogram.count(), 4);
        assert_eq!(stats.query_time_histogram.sum(), Duration::from_millis(65));
    }

    #[test]
    fn check_in_preserves_the_bucket_distribution() {
        let mut stats = Stats::default();

        // Distinct counts per bucket, so a merge that mixed up slots is caught.
        stats.check_in(checked_in(ServerCounts::default(), samples(&[1])));
        stats.check_in(checked_in(ServerCounts::default(), samples(&[5, 5])));
        stats.check_in(checked_in(ServerCounts::default(), samples(&[50, 50, 50])));
        stats.check_in(checked_in(
            ServerCounts::default(),
            samples(&[500, 500, 500, 500]),
        ));

        // Per-bucket: <=1ms, <=10ms, <=100ms, +Inf.
        assert_eq!(
            stats.query_time_histogram.buckets(&bounds()),
            vec![1, 2, 3, 4]
        );
        assert_eq!(stats.query_time_histogram.count(), 10);
    }

    #[test]
    fn check_in_without_samples_leaves_the_histogram_alone() {
        let mut stats = Stats::default();
        stats.check_in(checked_in(
            queries(1, Duration::from_millis(5)),
            samples(&[5]),
        ));

        // A server can be checked in without having run a query.
        stats.check_in(CheckIn::default());

        assert_eq!(stats.query_time_histogram.count(), 1);
        assert_eq!(stats.query_time_histogram.sum(), Duration::from_millis(5));
    }

    #[test]
    fn calc_averages_does_not_disturb_the_histogram() {
        let mut stats = Stats::default();
        stats.check_in(checked_in(
            queries(2, Duration::from_millis(10)),
            samples(&[5, 5]),
        ));

        stats.calc_averages(Duration::from_secs(1));

        // Unlike `averages`, the histogram is never reset.
        assert_eq!(stats.query_time_histogram.count(), 2);
        assert_eq!(stats.query_time_histogram.sum(), Duration::from_millis(10));
        assert_eq!(stats.averages.query_count, 2);
    }
}
