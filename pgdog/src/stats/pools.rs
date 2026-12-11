use std::sync::Arc;

use pgdog_stats::histogram;

use crate::backend::{self, databases::databases};
use crate::util::millis;

use super::{HistogramMeasurement, Label, Measurement, Metric, MetricType, MetricUnit, OpenMetric};

pub(crate) struct PoolMetric {
    pub(crate) name: &'static str,
    pub(crate) measurements: Vec<Measurement>,
    pub(crate) help: &'static str,
    pub(crate) unit: Option<MetricUnit>,
    pub(crate) metric_type: MetricType,
}

impl OpenMetric for PoolMetric {
    fn help(&self) -> Option<&'static str> {
        Some(self.help)
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn measurements(&self) -> &[Measurement] {
        &self.measurements
    }

    fn unit(&self) -> Option<MetricUnit> {
        self.unit
    }

    fn metric_type(&self) -> MetricType {
        self.metric_type
    }
}

pub(crate) struct Pools {
    metrics: Vec<Metric>,
}

impl Pools {
    pub(crate) fn load() -> Pools {
        let databases = databases();
        let pool_count = databases
            .all()
            .values()
            .flat_map(|cluster| cluster.shards().iter())
            .map(|shard| shard.pool_iter().count())
            .sum::<usize>();

        let mut metrics = Vec::with_capacity(70); // How many metrics we record in total.

        let mut max_connections = Vec::with_capacity(pool_count);
        let mut min_connections = Vec::with_capacity(pool_count);
        let mut cl_waiting = Vec::with_capacity(pool_count);
        let mut sv_active = Vec::with_capacity(pool_count);
        let mut sv_idle = Vec::with_capacity(pool_count);
        let mut sv_locked = Vec::with_capacity(pool_count);
        let mut maxwait = Vec::with_capacity(pool_count);
        let mut errors = Vec::with_capacity(pool_count);
        let mut out_of_sync = Vec::with_capacity(pool_count);
        let mut banned = Vec::with_capacity(pool_count);
        let mut total_xact_count = Vec::with_capacity(pool_count);
        let mut total_xact_2pc_count = Vec::with_capacity(pool_count);
        let mut avg_xact_count = Vec::with_capacity(pool_count);
        let mut avg_xact_2pc_count = Vec::with_capacity(pool_count);
        let mut total_query_count = Vec::with_capacity(pool_count);
        let mut avg_query_count = Vec::with_capacity(pool_count);
        let mut total_sent = Vec::with_capacity(pool_count);
        let mut avg_sent = Vec::with_capacity(pool_count);
        let mut total_received = Vec::with_capacity(pool_count);
        let mut avg_received = Vec::with_capacity(pool_count);
        let mut total_xact_time = Vec::with_capacity(pool_count);
        let mut avg_xact_time = Vec::with_capacity(pool_count);
        let mut total_idle_xact_time = Vec::with_capacity(pool_count);
        let mut avg_idle_xact_time = Vec::with_capacity(pool_count);
        let mut total_query_time = Vec::with_capacity(pool_count);
        let mut avg_query_time = Vec::with_capacity(pool_count);
        let mut total_wait_time = Vec::with_capacity(pool_count);
        let mut avg_wait_time = Vec::with_capacity(pool_count);
        let mut total_close = Vec::with_capacity(pool_count);
        let mut avg_close = Vec::with_capacity(pool_count);
        let mut total_server_errors = Vec::with_capacity(pool_count);
        let mut avg_server_errors = Vec::with_capacity(pool_count);
        let mut total_cleaned = Vec::with_capacity(pool_count);
        let mut avg_cleaned = Vec::with_capacity(pool_count);
        let mut total_rollbacks = Vec::with_capacity(pool_count);
        let mut avg_rollbacks = Vec::with_capacity(pool_count);
        let mut total_idle_xact_timeouts = Vec::with_capacity(pool_count);
        let mut avg_idle_xact_timeouts = Vec::with_capacity(pool_count);
        let mut total_connect_time = Vec::with_capacity(pool_count);
        let mut avg_connect_time = Vec::with_capacity(pool_count);
        let mut total_connect_count = Vec::with_capacity(pool_count);
        let mut avg_connect_count = Vec::with_capacity(pool_count);
        let mut total_reads = Vec::with_capacity(pool_count);
        let mut avg_reads = Vec::with_capacity(pool_count);
        let mut total_writes = Vec::with_capacity(pool_count);
        let mut avg_writes = Vec::with_capacity(pool_count);
        let mut total_sv_xact_idle = Vec::with_capacity(pool_count);
        let mut total_auth_attempts = Vec::with_capacity(pool_count);
        let mut avg_auth_attempts = Vec::with_capacity(pool_count);
        let mut total_rows_inserted = Vec::with_capacity(pool_count);
        let mut avg_rows_inserted = Vec::with_capacity(pool_count);
        let mut total_rows_updated = Vec::with_capacity(pool_count);
        let mut avg_rows_updated = Vec::with_capacity(pool_count);
        let mut total_rows_deleted = Vec::with_capacity(pool_count);
        let mut avg_rows_deleted = Vec::with_capacity(pool_count);
        let mut total_rows_copied = Vec::with_capacity(pool_count);
        let mut avg_rows_copied = Vec::with_capacity(pool_count);
        let mut total_tables_created = Vec::with_capacity(pool_count);
        let mut avg_tables_created = Vec::with_capacity(pool_count);
        let mut total_tables_dropped = Vec::with_capacity(pool_count);
        let mut avg_tables_dropped = Vec::with_capacity(pool_count);
        let mut total_ddl_commands = Vec::with_capacity(pool_count);
        let mut avg_ddl_commands = Vec::with_capacity(pool_count);
        let mut total_dml_commands = Vec::with_capacity(pool_count);
        let mut avg_dml_commands = Vec::with_capacity(pool_count);
        let mut total_checkout_timeouts = Vec::with_capacity(pool_count);
        let mut avg_checkout_timeouts = Vec::with_capacity(pool_count);
        let mut query_time_histogram = Vec::with_capacity(pool_count);

        let histogram_bounds = histogram::bounds();
        // Bounds are process-constant, so convert to seconds once per scrape
        // and share the allocation across every pool's measurement.
        let histogram_bounds_seconds: Arc<[f64]> = histogram_bounds.seconds().into();

        let general = &crate::config::config().config.general;

        for (user, cluster) in databases.all() {
            for (shard_num, shard) in cluster.shards().iter().enumerate() {
                for (role, ban, pool) in shard.pools_with_roles_and_bans() {
                    let state = pool.state();
                    let labels = vec![
                        Label::new("user", user.user.clone()),
                        Label::new("database", user.database.clone()),
                        Label::new("host", pool.addr().host.clone()),
                        Label::new("port", pool.addr().port),
                        Label::new("shard", shard_num),
                        Label::new("role", role),
                    ];

                    max_connections.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.config.max.into(),
                    });

                    min_connections.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.config.min.into(),
                    });

                    cl_waiting.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.waiting.into(),
                    });

                    sv_active.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.checked_out.into(),
                    });

                    sv_idle.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.idle.into(),
                    });

                    sv_locked.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.locked.into(),
                    });

                    maxwait.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.maxwait.as_secs_f64().into(),
                    });

                    errors.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.errors.into(),
                    });

                    out_of_sync.push(Measurement {
                        labels: labels.clone(),
                        measurement: state.out_of_sync.into(),
                    });

                    banned.push(Measurement {
                        labels: labels.clone(),
                        measurement: (ban.banned() as i64).into(),
                    });

                    let stats = state.stats;
                    let totals = stats.counts;
                    let averages = stats.averages;

                    total_xact_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.xact_count.into(),
                    });

                    total_xact_2pc_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.xact_2pc_count.into(),
                    });

                    avg_xact_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.xact_count.into(),
                    });

                    avg_xact_2pc_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.xact_2pc_count.into(),
                    });

                    total_query_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.query_count.into(),
                    });

                    avg_query_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.query_count.into(),
                    });

                    total_received.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.received.into(),
                    });

                    avg_received.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.received.into(),
                    });

                    total_sent.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.sent.into(),
                    });

                    avg_sent.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.sent.into(),
                    });

                    total_xact_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(totals.xact_time).into(),
                    });

                    avg_xact_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(averages.xact_time).into(),
                    });

                    total_idle_xact_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(totals.idle_xact_time).into(),
                    });

                    avg_idle_xact_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(averages.idle_xact_time).into(),
                    });

                    total_query_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(totals.query_time).into(),
                    });

                    avg_query_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(averages.query_time).into(),
                    });

                    total_wait_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(totals.wait_time).into(),
                    });

                    avg_wait_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(averages.wait_time).into(),
                    });

                    total_close.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.close.into(),
                    });

                    avg_close.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.close.into(),
                    });

                    total_server_errors.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.errors.into(),
                    });

                    avg_server_errors.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.errors.into(),
                    });

                    total_cleaned.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.cleaned.into(),
                    });

                    avg_cleaned.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.cleaned.into(),
                    });

                    total_rollbacks.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.rollbacks.into(),
                    });

                    avg_rollbacks.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.rollbacks.into(),
                    });

                    total_idle_xact_timeouts.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.idle_xact_timeouts.into(),
                    });

                    avg_idle_xact_timeouts.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.idle_xact_timeouts.into(),
                    });

                    total_connect_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(totals.connect_time).into(),
                    });

                    avg_connect_time.push(Measurement {
                        labels: labels.clone(),
                        measurement: millis(averages.connect_time).into(),
                    });

                    total_connect_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.connect_count.into(),
                    });

                    avg_connect_count.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.connect_count.into(),
                    });

                    total_reads.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.reads.into(),
                    });

                    avg_reads.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.reads.into(),
                    });

                    total_writes.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.writes.into(),
                    });

                    avg_writes.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.writes.into(),
                    });

                    total_sv_xact_idle.push(Measurement {
                        labels: labels.clone(),
                        measurement: backend::stats::idle_in_transaction(&pool).into(),
                    });

                    total_auth_attempts.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.auth_attempts.into(),
                    });

                    avg_auth_attempts.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.auth_attempts.into(),
                    });

                    total_rows_inserted.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.rows_inserted.into(),
                    });

                    avg_rows_inserted.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.rows_inserted.into(),
                    });

                    total_rows_updated.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.rows_updated.into(),
                    });

                    avg_rows_updated.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.rows_updated.into(),
                    });

                    total_rows_deleted.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.rows_deleted.into(),
                    });

                    avg_rows_deleted.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.rows_deleted.into(),
                    });

                    total_rows_copied.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.rows_copied.into(),
                    });

                    avg_rows_copied.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.rows_copied.into(),
                    });

                    total_tables_created.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.tables_created.into(),
                    });

                    avg_tables_created.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.tables_created.into(),
                    });

                    total_tables_dropped.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.tables_dropped.into(),
                    });

                    avg_tables_dropped.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.tables_dropped.into(),
                    });

                    total_ddl_commands.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.ddl_commands.into(),
                    });

                    avg_ddl_commands.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.ddl_commands.into(),
                    });

                    total_dml_commands.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.dml_commands.into(),
                    });

                    avg_dml_commands.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.dml_commands.into(),
                    });

                    total_checkout_timeouts.push(Measurement {
                        labels: labels.clone(),
                        measurement: totals.checkout_timeouts.into(),
                    });

                    avg_checkout_timeouts.push(Measurement {
                        labels: labels.clone(),
                        measurement: averages.checkout_timeouts.into(),
                    });

                    let histogram = stats.query_time_histogram;
                    query_time_histogram.push(Measurement {
                        labels: labels.clone(),
                        measurement: HistogramMeasurement::new(
                            Arc::clone(&histogram_bounds_seconds),
                            histogram.buckets(histogram_bounds),
                            histogram.sum().as_secs_f64(),
                            histogram.count(),
                        )
                        .into(),
                    });
                }
            }
        }

        metrics.push(Metric::new(PoolMetric {
            name: "max_connections",
            measurements: max_connections,
            help: "Maximum number of allowed server connections",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "min_connections",
            measurements: min_connections,
            help: "Minimum number of server connections kept open",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "prepared_statements_limit",
            measurements: vec![Measurement {
                labels: vec![],
                measurement: general.prepared_statements_limit.into(),
            }],
            help: "Maximum number of prepared statements that can be cached",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "query_cache_limit",
            measurements: vec![Measurement {
                labels: vec![],
                measurement: general.query_cache_limit.into(),
            }],
            help: "Maximum number of queries that can be stored in the cache",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "cl_waiting",
            measurements: cl_waiting,
            help: "Clients waiting for a connection from a pool.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "sv_active",
            measurements: sv_active,
            help: "Servers currently serving client requests.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "sv_idle",
            measurements: sv_idle,
            help: "Servers available for clients to use.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "sv_locked",
            measurements: sv_locked,
            help: "Servers pinned to a client (advisory lock or manual pin), \
                   ineligible for transaction pooling.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "maxwait",
            measurements: maxwait,
            help: "How long clients have been waiting for a connection.",
            unit: Some(MetricUnit::Seconds),
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "errors",
            measurements: errors,
            help: "Errors connections in the pool have experienced.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "out_of_sync",
            measurements: out_of_sync,
            help: "Connections that have been returned to the pool in a broken state.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "banned",
            measurements: banned,
            help: "Whether the pool is currently banned from serving traffic (1 = banned, 0 = available).",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_xact_count",
            measurements: total_xact_count,
            help: "Total number of executed transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_xact_2pc_count",
            measurements: total_xact_2pc_count,
            help: "Total number of executed two-phase commit transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_xact_count",
            measurements: avg_xact_count,
            help: "Average number of executed transactions per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_xact_2pc_count",
            measurements: avg_xact_2pc_count,
            help: "Average number of executed two-phase commit transactions per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_query_count",
            measurements: total_query_count,
            help: "Total number of executed queries.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_query_count",
            measurements: avg_query_count,
            help: "Average number of executed queries per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_received",
            measurements: total_received,
            help: "Total number of bytes received.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_received",
            measurements: avg_received,
            help: "Average number of bytes received.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_sent",
            measurements: total_sent,
            help: "Total number of bytes sent.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_sent",
            measurements: avg_sent,
            help: "Average number of bytes sent.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_xact_time",
            measurements: total_xact_time,
            help: "Total time spent executing transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_xact_time",
            measurements: avg_xact_time,
            help: "Average time spent executing transactions.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_idle_xact_time",
            measurements: total_idle_xact_time,
            help: "Total time spent idling inside transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_idle_xact_time",
            measurements: avg_idle_xact_time,
            help: "Average time spent idling inside transactions.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_query_time",
            measurements: total_query_time,
            help: "Total time spent executing queries.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_query_time",
            measurements: avg_query_time,
            help: "Average time spent executing queries.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_wait_time",
            measurements: total_wait_time,
            help: "Total time spent waiting for connection.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_wait_time",
            measurements: avg_wait_time,
            help: "Average time spent waiting for connection.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_prepared_evictions",
            measurements: total_close,
            help: "Total number of prepared statements closed because of cache evictions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_prepared_evictions",
            measurements: avg_close,
            help: "Average number of prepared statements closed because of cache evictions.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_server_errors",
            measurements: total_server_errors,
            help: "Total number of errors returned by server connections.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_server_errors",
            measurements: avg_server_errors,
            help: "Average number of errors returned by server connections.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_cleaned",
            measurements: total_cleaned,
            help: "Total number of times server connections were cleaned from client parameters.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_cleaned",
            measurements: avg_cleaned,
            help: "Average number of times server connections were cleaned from client parameters.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_rollbacks",
            measurements: total_rollbacks,
            help:
                "Total number of abandoned transactions that had to be rolled back automatically.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_rollbacks",
            measurements: avg_rollbacks,
            help:
                "Average number of abandoned transactions that had to be rolled back automatically.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_idle_xact_timeouts",
            measurements: total_idle_xact_timeouts,
            help: "Total number of server connections terminated by Postgres with idle-in-transaction session timeout (25P03).",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_idle_xact_timeouts",
            measurements: avg_idle_xact_timeouts,
            help: "Average number of server connections terminated by Postgres with idle-in-transaction session timeout (25P03).",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_connect_time",
            measurements: total_connect_time,
            help: "Total time spent connecting to servers.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_connect_time",
            measurements: avg_connect_time,
            help: "Average time spent connecting to servers.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_connect_count",
            measurements: total_connect_count,
            help: "Total number of connections established to servers.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_connect_count",
            measurements: avg_connect_count,
            help: "Average number of connections established to servers.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_reads",
            measurements: total_reads,
            help: "Total number of read transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_reads",
            measurements: avg_reads,
            help: "Average number of read transactions per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_writes",
            measurements: total_writes,
            help: "Total number of write transactions.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_writes",
            measurements: avg_writes,
            help: "Average number of write transactions per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "sv_idle_xact",
            measurements: total_sv_xact_idle,
            help: "Servers currently idle in transaction.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_auth_attempts",
            measurements: total_auth_attempts,
            help: "Total number of server authentication attempts.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_auth_attempts",
            measurements: avg_auth_attempts,
            help: "Average number of server authentication attempts per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_rows_inserted",
            measurements: total_rows_inserted,
            help: "Total rows reported affected by INSERT command tags.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_rows_inserted",
            measurements: avg_rows_inserted,
            help: "Average rows inserted per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_rows_updated",
            measurements: total_rows_updated,
            help: "Total rows reported affected by UPDATE command tags.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_rows_updated",
            measurements: avg_rows_updated,
            help: "Average rows updated per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_rows_deleted",
            measurements: total_rows_deleted,
            help: "Total rows reported affected by DELETE command tags.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_rows_deleted",
            measurements: avg_rows_deleted,
            help: "Average rows deleted per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_rows_copied",
            measurements: total_rows_copied,
            help: "Total rows reported by COPY command tags.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_rows_copied",
            measurements: avg_rows_copied,
            help: "Average rows copied per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_tables_created",
            measurements: total_tables_created,
            help: "Total tables created by successfully executed parsed statements.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_tables_created",
            measurements: avg_tables_created,
            help: "Average tables created per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_tables_dropped",
            measurements: total_tables_dropped,
            help: "Total tables dropped by successfully executed parsed statements.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_tables_dropped",
            measurements: avg_tables_dropped,
            help: "Average tables dropped per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_ddl_commands",
            measurements: total_ddl_commands,
            help: "Total successfully executed DDL commands identified by the query parser.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_ddl_commands",
            measurements: avg_ddl_commands,
            help: "Average successfully executed DDL commands per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_dml_commands",
            measurements: total_dml_commands,
            help: "Total successfully executed DML commands identified by the query parser.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_dml_commands",
            measurements: avg_dml_commands,
            help: "Average successfully executed DML commands per statistics period.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "total_checkout_timeouts",
            measurements: total_checkout_timeouts,
            help: "Total number of connection pool checkout timeouts.",
            unit: None,
            metric_type: MetricType::Counter,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "avg_checkout_timeouts",
            measurements: avg_checkout_timeouts,
            help: "Average number of connection pool checkout timeouts.",
            unit: None,
            metric_type: MetricType::Gauge,
        }));

        metrics.push(Metric::new(PoolMetric {
            name: "query_time_seconds",
            measurements: query_time_histogram,
            help: "Distribution of query execution times.",
            unit: Some(MetricUnit::Seconds),
            metric_type: MetricType::Histogram,
        }));

        Pools { metrics }
    }

    pub(crate) fn into_metrics(self) -> Vec<Metric> {
        self.metrics
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{self, ConfigAndUsers};

    use super::*;

    #[test]
    fn pool_metric_defaults_to_gauge() {
        let metric = PoolMetric {
            name: "cl_waiting",
            measurements: vec![Measurement {
                labels: vec![],
                measurement: 3usize.into(),
            }],
            help: "Waiting clients per pool",
            unit: None,
            metric_type: MetricType::Gauge,
        };

        assert_eq!(metric.metric_type(), MetricType::Gauge);
        assert!(metric.unit().is_none());
        assert_eq!(metric.help(), Some("Waiting clients per pool"));
    }

    #[test]
    fn pool_metric_renders_labels_and_unit() {
        config::set(ConfigAndUsers::default()).unwrap();

        let metric = PoolMetric {
            name: "sv_active",
            measurements: vec![Measurement {
                labels: vec![Label::new("user", "alice"), Label::new("database", "app")],
                measurement: 5usize.into(),
            }],
            help: "Active servers per pool",
            unit: Some(MetricUnit::Connections),
            metric_type: MetricType::Gauge,
        };

        let rendered = Metric::new(metric).to_string();
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "# TYPE sv_active gauge");
        assert_eq!(lines[1], "# UNIT sv_active connections");
        assert_eq!(lines[2], "# HELP sv_active Active servers per pool");
        assert_eq!(lines[3], "sv_active{user=\"alice\",database=\"app\"} 5");
    }

    #[test]
    fn banned_metric_renders_as_gauge() {
        config::set(ConfigAndUsers::default()).unwrap();

        let metric = PoolMetric {
            name: "banned",
            measurements: vec![Measurement {
                labels: vec![Label::new("database", "app"), Label::new("role", "replica")],
                measurement: (true as i64).into(),
            }],
            help: "Whether the pool is currently banned from serving traffic (1 = banned, 0 = available).",
            unit: None,
            metric_type: MetricType::Gauge,
        };

        let rendered = Metric::new(metric).to_string();
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "# TYPE banned gauge");
        assert_eq!(
            lines[1],
            "# HELP banned Whether the pool is currently banned from serving traffic (1 = banned, 0 = available)."
        );
        assert_eq!(lines[2], "banned{database=\"app\",role=\"replica\"} 1");
    }
}

impl std::fmt::Display for Pools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for pool in &self.metrics {
            writeln!(f, "{}", pool)?
        }

        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_pools() {
        let pools = Pools {
            metrics: vec![Metric::new(PoolMetric {
                name: "maxwait",
                measurements: vec![Measurement {
                    measurement: 45.0.into(),
                    labels: vec![
                        Label::new("database", "test_db"),
                        Label::new("user", "test_user"),
                    ],
                }],
                help: "How long clients wait.",
                unit: Some(MetricUnit::Seconds),
                metric_type: MetricType::Counter, // Not correct, just testing display.
            })],
        };
        let rendered = pools.to_string();
        let mut lines = rendered.lines();
        assert_eq!(lines.next().unwrap(), "# TYPE maxwait counter");
        assert_eq!(lines.next().unwrap(), "# UNIT maxwait seconds");
        assert_eq!(
            lines.next().unwrap(),
            "# HELP maxwait How long clients wait."
        );
        assert_eq!(
            lines.next().unwrap(),
            r#"maxwait{database="test_db",user="test_user"} 45.000"#
        );
    }
}
