//! Authentication token cache metrics.

use crate::auth::{AUTH_TOKEN_CACHE, token_cache::TokenCacheStats};

use super::{Measurement, Metric, MetricType, OpenMetric};

pub(crate) struct TokenCache {
    stats: TokenCacheStats,
}

impl TokenCache {
    pub(crate) fn load() -> Self {
        Self {
            stats: AUTH_TOKEN_CACHE.stats(),
        }
    }

    pub(crate) fn metrics(&self) -> Vec<Metric> {
        vec![
            Metric::new(TokenCacheMetric {
                name: "token_cache_entries",
                help: "Number of entries in the authentication token cache",
                measurement: Measurement::new(self.stats.entries),
                metric_type: MetricType::Gauge,
            }),
            Metric::new(TokenCacheMetric {
                name: "token_cache_evictions",
                help: "Number of entries evicted from the authentication token cache",
                measurement: Measurement::new(self.stats.evictions),
                metric_type: MetricType::Counter,
            }),
            Metric::new(TokenCacheMetric {
                name: "token_cache_hits",
                help: "Number of authentication token cache hits",
                measurement: Measurement::new(self.stats.hits),
                metric_type: MetricType::Counter,
            }),
            Metric::new(TokenCacheMetric {
                name: "token_cache_misses",
                help: "Number of authentication token cache misses",
                measurement: Measurement::new(self.stats.misses),
                metric_type: MetricType::Counter,
            }),
        ]
    }
}

struct TokenCacheMetric {
    name: &'static str,
    help: &'static str,
    measurement: Measurement,
    metric_type: MetricType,
}

impl OpenMetric for TokenCacheMetric {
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
