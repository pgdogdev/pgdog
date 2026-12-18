use crate::backend::pub_sub::listener;

use super::{Label, Measurement, Metric, MetricType, OpenMetric};

pub(crate) struct Listeners;

impl Listeners {
    pub(crate) fn load() -> Vec<Metric> {
        let mut stats: Vec<_> = listener::stats().into_iter().collect();
        stats.sort_by(|a, b| a.0.cmp(&b.0));

        let mut listeners = vec![];
        let mut received = vec![];
        let mut dropped = vec![];

        for (key, stats) in stats {
            let labels = vec![
                Label::new("database", key.pool.database),
                Label::new("user", key.pool.user),
                Label::new("shard", key.pool.shard.to_string()),
                Label::new("channel", key.channel),
            ];

            listeners.push(Measurement {
                labels: labels.clone(),
                measurement: stats.listeners.into(),
            });
            received.push(Measurement {
                labels: labels.clone(),
                measurement: stats.recv.into(),
            });
            dropped.push(Measurement {
                labels,
                measurement: stats.dropped.into(),
            });
        }

        vec![
            Metric::new(ListenerMetric {
                name: "pub_sub_listeners",
                measurements: listeners,
                help: "Current number of clients listening on a pub/sub channel.",
                metric_type: MetricType::Gauge,
            }),
            Metric::new(ListenerMetric {
                name: "pub_sub_listener_received",
                measurements: received,
                help: "Total number of notifications received by pub/sub listeners.",
                metric_type: MetricType::Counter,
            }),
            Metric::new(ListenerMetric {
                name: "pub_sub_listener_dropped",
                measurements: dropped,
                help: "Total number of notifications dropped by lagging pub/sub listeners.",
                metric_type: MetricType::Counter,
            }),
        ]
    }
}

struct ListenerMetric {
    name: &'static str,
    measurements: Vec<Measurement>,
    help: &'static str,
    metric_type: MetricType,
}

impl OpenMetric for ListenerMetric {
    fn name(&self) -> &'static str {
        self.name
    }

    fn measurements(&self) -> &[Measurement] {
        &self.measurements
    }

    fn help(&self) -> Option<&'static str> {
        Some(self.help)
    }

    fn metric_type(&self) -> MetricType {
        self.metric_type
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listener_metrics_include_expected_series() {
        let metrics = Listeners::load();
        let names: Vec<_> = metrics.iter().map(|metric| metric.name()).collect();

        assert_eq!(
            names,
            [
                "pub_sub_listeners",
                "pub_sub_listener_received",
                "pub_sub_listener_dropped",
            ]
        );
        assert_eq!(metrics[0].metric_type(), MetricType::Gauge);
        assert_eq!(metrics[1].metric_type(), MetricType::Counter);
        assert_eq!(metrics[2].metric_type(), MetricType::Counter);
    }
}
