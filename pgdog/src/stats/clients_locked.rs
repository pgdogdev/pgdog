//! Clients locked metrics.

use crate::frontend::comms::comms;

use super::{Measurement, Metric, OpenMetric};

pub(crate) struct ClientsLocked {
    measurement: Measurement,
}

impl ClientsLocked {
    pub(crate) fn load() -> Metric {
        let total_locked = comms().clients_locked_count();
        Metric::new(Self {
            measurement: Measurement::new(total_locked),
        })
    }
}

impl OpenMetric for ClientsLocked {
    fn name(&self) -> &'static str {
        "clients_locked"
    }

    fn measurements(&self) -> &[Measurement] {
        std::slice::from_ref(&self.measurement)
    }

    fn help(&self) -> Option<&'static str> {
        Some("Number of currently locked (pinned) clients.")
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
    fn test_clients_locked() {
        let clients = ClientsLocked {
            measurement: Measurement::new(25usize),
        };
        let metric = Metric::new(clients);
        let metric = metric.to_string();
        let mut lines = metric.lines();
        assert_eq!(lines.next().unwrap(), "# TYPE clients_locked gauge");
        assert_eq!(
            lines.next().unwrap(),
            "# HELP clients_locked Number of currently locked (pinned) clients."
        );
        assert_eq!(lines.next().unwrap(), "clients_locked 25");
    }

    #[test]
    fn clients_locked_load_uses_global_state() {
        config::set(ConfigAndUsers::default()).unwrap();

        let metric = ClientsLocked::load();
        let rendered = metric.to_string();
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "# TYPE clients_locked gauge");
        assert_eq!(
            lines[1],
            "# HELP clients_locked Number of currently locked (pinned) clients."
        );
        assert_eq!(lines.last().copied(), Some("clients_locked 0"));
    }
}
