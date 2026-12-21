//! Clients metrics.

use crate::frontend::comms::comms;

use super::{Measurement, Metric, OpenMetric};

pub(crate) struct Clients {
    measurement: Measurement,
}

impl Clients {
    pub(crate) fn load() -> Metric {
        let total = comms().clients_len();
        Metric::new(Self {
            measurement: Measurement::new(total),
        })
    }
}

impl OpenMetric for Clients {
    fn name(&self) -> &'static str {
        "clients"
    }

    fn measurements(&self) -> &[Measurement] {
        std::slice::from_ref(&self.measurement)
    }

    fn help(&self) -> Option<&'static str> {
        Some("Total number of connected clients.")
    }
}

#[cfg(test)]
mod test {
    use crate::{
        config::{self, ConfigAndUsers},
        stats::Metric,
    };

    use super::*;

    #[test]
    fn test_clients() {
        let clients = Clients {
            measurement: Measurement::new(25usize),
        };
        let metric = Metric::new(clients);
        let metric = metric.to_string();
        let mut lines = metric.lines();
        assert_eq!(lines.next().unwrap(), "# TYPE clients gauge");
        assert_eq!(
            lines.next().unwrap(),
            "# HELP clients Total number of connected clients."
        );
        assert_eq!(lines.next().unwrap(), "clients 25");
    }

    #[test]
    fn clients_load_uses_global_state() {
        config::set(ConfigAndUsers::default()).unwrap();

        let metric = Clients::load();
        let rendered = metric.to_string();
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "# TYPE clients gauge");
        assert_eq!(
            lines[1],
            "# HELP clients Total number of connected clients."
        );
        assert_eq!(lines.last().copied(), Some("clients 0"));
    }
}
