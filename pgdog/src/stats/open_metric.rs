//! Open metrics.

use std::ops::Deref;

use crate::config::config;

/// OpenMetrics metric types.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum MetricType {
    #[default]
    Gauge,
    Counter,
}

impl std::fmt::Display for MetricType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Gauge => write!(f, "gauge"),
            Self::Counter => write!(f, "counter"),
        }
    }
}

/// OpenMetrics metric units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetricUnit {
    Seconds,
    #[allow(dead_code)] // used in tests
    Connections,
}

impl std::fmt::Display for MetricUnit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Seconds => write!(f, "seconds"),
            Self::Connections => write!(f, "connections"),
        }
    }
}

pub(crate) trait OpenMetric: Send + Sync {
    fn name(&self) -> &'static str;

    /// Metric measurement.
    fn measurements(&self) -> &[Measurement];

    /// Metric unit.
    fn unit(&self) -> Option<MetricUnit> {
        None
    }

    fn metric_type(&self) -> MetricType {
        MetricType::Gauge
    }

    fn help(&self) -> Option<&'static str> {
        None
    }
}

#[derive(Debug, Clone)]
pub(crate) enum MeasurementType {
    Float(f64),
    Integer(i64),
    Millis(u128),
}

impl From<f64> for MeasurementType {
    fn from(value: f64) -> Self {
        Self::Float(value)
    }
}

impl From<i64> for MeasurementType {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<u64> for MeasurementType {
    fn from(value: u64) -> Self {
        Self::Integer(value as i64)
    }
}

impl From<usize> for MeasurementType {
    fn from(value: usize) -> Self {
        Self::Integer(value as i64)
    }
}

impl From<u128> for MeasurementType {
    fn from(value: u128) -> Self {
        Self::Millis(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Label {
    pub(crate) key: &'static str,
    pub(crate) value: String,
}

impl Label {
    pub(crate) fn new(key: &'static str, value: impl Into<String>) -> Self {
        Self {
            key,
            value: value.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Measurement {
    pub(crate) labels: Vec<Label>,
    pub(crate) measurement: MeasurementType,
}

impl Measurement {
    pub(crate) fn new(measurement: impl Into<MeasurementType>) -> Self {
        Self {
            labels: Vec::new(),
            measurement: measurement.into(),
        }
    }

    pub(crate) fn render(&self, name: &str) -> String {
        let labels = if self.labels.is_empty() {
            "".into()
        } else {
            let labels = self
                .labels
                .iter()
                .map(|label| format!("{}=\"{}\"", label.key, label.value))
                .collect::<Vec<_>>();
            format!("{{{}}}", labels.join(","))
        };
        format!(
            "{}{} {}",
            name,
            labels,
            match self.measurement {
                MeasurementType::Float(f) => format!("{:.3}", f),
                MeasurementType::Integer(i) => i.to_string(),
                MeasurementType::Millis(i) => i.to_string(),
            }
        )
    }
}

pub(crate) struct Metric {
    metric: Box<dyn OpenMetric>,
}

impl Metric {
    pub(crate) fn new(metric: impl OpenMetric + 'static) -> Self {
        Self {
            metric: Box::new(metric),
        }
    }
}

impl Deref for Metric {
    type Target = Box<dyn OpenMetric>;

    fn deref(&self) -> &Self::Target {
        &self.metric
    }
}

impl std::fmt::Display for Metric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = self.name();
        let config = config();
        let prefix = config
            .config
            .general
            .openmetrics_namespace
            .as_deref()
            .unwrap_or("");
        writeln!(f, "# TYPE {}{} {}", prefix, name, self.metric_type())?;
        if let Some(unit) = self.unit() {
            writeln!(f, "# UNIT {}{} {}", prefix, name, unit)?;
        }
        if let Some(help) = self.help() {
            writeln!(f, "# HELP {}{} {}", prefix, name, help)?;
        }

        for measurement in self.measurements() {
            writeln!(f, "{}{}", prefix, measurement.render(name))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use crate::config::{self, ConfigAndUsers};

    use super::*;

    #[test]
    fn test_prefix() {
        struct TestMetric {
            measurement: Measurement,
        }

        impl OpenMetric for TestMetric {
            fn name(&self) -> &'static str {
                "test"
            }

            fn measurements(&self) -> &[Measurement] {
                std::slice::from_ref(&self.measurement)
            }
        }

        let metric = TestMetric {
            measurement: Measurement::new(5i64),
        };
        let render = Metric::new(metric).to_string();
        assert_eq!(render.lines().last().unwrap(), "test 5");

        let mut cfg = ConfigAndUsers::default();
        cfg.config.general.openmetrics_namespace = Some("pgdog.".into());
        config::set(cfg).unwrap();

        let metric = TestMetric {
            measurement: Measurement::new(5i64),
        };
        let render = Metric::new(metric).to_string();
        assert_eq!(render.lines().next().unwrap(), "# TYPE pgdog.test gauge");
        assert_eq!(render.lines().last().unwrap(), "pgdog.test 5");
    }

    #[test]
    fn measurement_render_formats_labels() {
        let measurement = Measurement {
            labels: vec![Label::new("role", "primary"), Label::new("shard", "0")],
            measurement: MeasurementType::Integer(42),
        };

        let rendered = measurement.render("pool_clients");
        assert_eq!(rendered, "pool_clients{role=\"primary\",shard=\"0\"} 42");
    }

    #[test]
    fn measurement_render_rounds_floats() {
        let measurement = Measurement {
            labels: vec![],
            measurement: MeasurementType::Float(1.23456),
        };

        let rendered = measurement.render("query_latency_seconds");
        assert_eq!(rendered, "query_latency_seconds 1.235");
    }
}
