use crate::{
    frontend::{
        PreparedStatements,
        router::parser::{Cache, cache::Stats},
    },
    stats::memory::MemoryUsage,
};

use super::*;

pub(crate) struct QueryCacheMetric {
    name: &'static str,
    help: &'static str,
    measurement: Measurement,
    metric_type: MetricType,
}

pub(crate) struct QueryCache {
    stats: Stats,
    len: usize,
    prepared_statements: usize,
    prepared_statements_memory: usize,
}

impl QueryCache {
    pub(crate) fn load() -> Self {
        let (prepared_statements, prepared_statements_memory) = {
            let global = PreparedStatements::global();
            let guard = global.read();
            (guard.len(), guard.memory_usage())
        };

        let (stats, len) = Cache::stats();

        QueryCache {
            stats,
            len,
            prepared_statements,
            prepared_statements_memory,
        }
    }

    pub(crate) fn metrics(&self) -> Vec<Metric> {
        vec![
            Metric::new(QueryCacheMetric {
                name: "query_cache_hits",
                help: "Queries already present in the query cache",
                measurement: Measurement::new(self.stats.hits),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_misses",
                help: "New queries added to the query cache",
                measurement: Measurement::new(self.stats.misses),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_direct",
                help: "Queries sent directly to a single shard",
                measurement: Measurement::new(self.stats.direct),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_cross",
                help: "Queries sent to multiple or all shards",
                measurement: Measurement::new(self.stats.multi),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_size",
                help: "Number of queries in the cache",
                measurement: Measurement::new(self.len),
                metric_type: MetricType::Gauge,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_memory",
                help: "Amount of memory consumed by cached query ASTs",
                measurement: Measurement::new(self.stats.memory_allocated),
                metric_type: MetricType::Gauge,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_parse_time",
                help: "Time spent parsing queries due to cache misses",
                measurement: Measurement::new(self.stats.parse_time.as_millis() as usize),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "query_cache_fingerprints",
                help: "Number of query fingerprints calculated",
                measurement: Measurement::new(self.stats.fingerprints),
                metric_type: MetricType::Counter,
            }),
            Metric::new(QueryCacheMetric {
                name: "prepared_statements",
                help: "Number of prepared statements in the cache",
                measurement: Measurement::new(self.prepared_statements),
                metric_type: MetricType::Gauge,
            }),
            Metric::new(QueryCacheMetric {
                name: "prepared_statements_memory_used",
                help: "Amount of bytes used for the prepared statements cache",
                measurement: Measurement::new(self.prepared_statements_memory),
                metric_type: MetricType::Gauge,
            }),
        ]
    }
}

impl OpenMetric for QueryCacheMetric {
    fn name(&self) -> &'static str {
        self.name
    }

    fn metric_type(&self) -> MetricType {
        self.metric_type
    }

    fn help(&self) -> Option<&'static str> {
        Some(self.help)
    }

    fn measurements(&self) -> &[Measurement] {
        std::slice::from_ref(&self.measurement)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::config::{self, ConfigAndUsers};

    use super::*;

    #[test]
    fn query_cache_metric_renders_counter_and_gauge() {
        config::set(ConfigAndUsers::default()).unwrap();

        let counter_metric = QueryCacheMetric {
            name: "query_cache_hits",
            help: "Hits",
            measurement: Measurement::new(7usize),
            metric_type: MetricType::Counter,
        };
        let counter_render = Metric::new(counter_metric).to_string();
        let counter_lines: Vec<&str> = counter_render.lines().collect();
        assert_eq!(counter_lines[0], "# TYPE query_cache_hits counter");
        assert_eq!(counter_lines[2], "query_cache_hits 7");

        let gauge_metric = QueryCacheMetric {
            name: "query_cache_size",
            help: "Size",
            measurement: Measurement::new(3usize),
            metric_type: MetricType::Gauge,
        };
        let gauge_render = Metric::new(gauge_metric).to_string();
        let gauge_lines: Vec<&str> = gauge_render.lines().collect();
        assert_eq!(gauge_lines[0], "# TYPE query_cache_size gauge");
        assert_eq!(gauge_lines[2], "query_cache_size 3");
    }

    #[test]
    fn query_cache_metrics_expose_all_counters() {
        let cache = QueryCache {
            stats: Stats {
                hits: 1,
                misses: 2,
                direct: 3,
                multi: 4,
                parse_time: Duration::ZERO,
                fingerprints: 8,
                memory_allocated: 1024,
            },
            len: 5,
            prepared_statements: 6,
            prepared_statements_memory: 7,
        };

        let metrics = cache.metrics();
        let metric_names: Vec<String> = metrics
            .iter()
            .map(|metric| metric.name().to_string())
            .collect();
        assert_eq!(
            metric_names,
            vec![
                "query_cache_hits".to_string(),
                "query_cache_misses".to_string(),
                "query_cache_direct".to_string(),
                "query_cache_cross".to_string(),
                "query_cache_size".to_string(),
                "query_cache_memory".to_string(),
                "query_cache_parse_time".to_string(),
                "query_cache_fingerprints".to_string(),
                "prepared_statements".to_string(),
                "prepared_statements_memory_used".to_string(),
            ]
        );

        let hits_metric = &metrics[0];
        let hits_value = hits_metric
            .measurements()
            .first()
            .unwrap()
            .measurement
            .clone();
        match hits_value {
            MeasurementType::Integer(value) => assert_eq!(value, 1),
            other => panic!("expected integer measurement, got {:?}", other),
        }

        let fingerprints_metric = metrics
            .iter()
            .find(|m| m.name() == "query_cache_fingerprints")
            .unwrap();
        assert_eq!(fingerprints_metric.metric_type(), MetricType::Counter);
        let rendered = fingerprints_metric.to_string();
        assert!(rendered.contains("query_cache_fingerprints 8"));

        let memory_metric = metrics.last().unwrap();
        assert_eq!(memory_metric.metric_type(), MetricType::Gauge);
        let rendered = memory_metric.to_string();
        assert!(rendered.contains("prepared_statements_memory_used 7"));
    }
}
