//! Two-phase commit metrics.

use crate::frontend::client::query_engine::two_pc::Manager;

use super::{Measurement, Metric, MetricType, OpenMetric};

pub(crate) struct TwoPc {
    measurement: Measurement,
}

impl TwoPc {
    pub(crate) fn load() -> Metric {
        let stats = Manager::get().stats();
        Metric::new(Self {
            measurement: Measurement::new(stats.recovered_total()),
        })
    }
}

impl OpenMetric for TwoPc {
    fn name(&self) -> &'static str {
        "two_pc_recovered_total"
    }

    fn metric_type(&self) -> MetricType {
        MetricType::Counter
    }

    fn help(&self) -> Option<&'static str> {
        Some("Total number of in-flight 2PC transactions restored from the WAL during recovery.")
    }

    fn measurements(&self) -> &[Measurement] {
        std::slice::from_ref(&self.measurement)
    }
}
