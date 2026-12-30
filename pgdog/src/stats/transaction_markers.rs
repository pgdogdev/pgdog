//! Transaction marker metrics.

use crate::backend::pool::lb::transaction_markers::{TransactionMarkerStats, stats};

use super::{Measurement, Metric, MetricType, OpenMetric};

pub(crate) struct TransactionMarkers {
    stats: TransactionMarkerStats,
}

impl TransactionMarkers {
    pub(crate) fn load() -> Self {
        Self { stats: stats() }
    }

    pub(crate) fn metrics(&self) -> Vec<Metric> {
        vec![
            Metric::new(TransactionMarkerMetric {
                name: "transaction_markers",
                help: "Number of transaction markers currently tracked",
                measurement: Measurement::new(self.stats.markers),
                metric_type: MetricType::Gauge,
            }),
            Metric::new(TransactionMarkerMetric {
                name: "transaction_marker_watermarks",
                help: "Number of transaction marker watermarks currently tracked",
                measurement: Measurement::new(self.stats.watermarks),
                metric_type: MetricType::Gauge,
            }),
        ]
    }
}

struct TransactionMarkerMetric {
    name: &'static str,
    help: &'static str,
    measurement: Measurement,
    metric_type: MetricType,
}

impl OpenMetric for TransactionMarkerMetric {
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
