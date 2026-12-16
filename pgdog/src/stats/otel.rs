//! OpenTelemetry Protocol (OTLP) JSON renderer.
//!
//! Converts the existing `OpenMetric` trait objects into the OTLP JSON format
//! (`ExportMetricsServiceRequest`) compatible with Datadog's OTLP ingest endpoint.

use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use once_cell::sync::Lazy;
use parking_lot::Mutex;
use serde::Serialize;

use crate::util::hostname;
use pgdog_config::OtelTemporality;

use super::open_metric::{
    HistogramMeasurement, Measurement, MeasurementType, Metric, OpenMetricType,
};

static RESOURCE_ATTRIBUTES: Lazy<Vec<KeyValue>> = Lazy::new(resource_attributes);

#[cfg(test)]
pub(crate) static TEST_LOCK: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));

/// Identity of a single counter data point for delta tracking.
#[derive(Hash, Eq, PartialEq, Clone)]
struct CounterKey {
    metric: String,
    labels: Vec<(String, String)>,
}

/// Previous cumulative values for delta computation.
static PREV_COUNTERS: Lazy<Mutex<HashMap<CounterKey, f64>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

/// Previous cumulative histograms for delta computation.
static PREV_HISTOGRAMS: Lazy<Mutex<HashMap<CounterKey, HistogramState>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

/// Bucket counts, sum and observation count for one histogram data point:
/// either a cumulative snapshot or a per-export delta. Bucket counts are
/// per-bucket, as OTLP expects, not the cumulative `le` counts the
/// OpenMetrics endpoint renders.
#[derive(Clone, Debug, PartialEq)]
struct HistogramState {
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl HistogramState {
    /// The change since `previous`, or `None` if anything went backwards
    /// (pool recreated) or the bucket layout differs.
    fn since(&self, previous: &HistogramState) -> Option<HistogramState> {
        if self.buckets.len() != previous.buckets.len() {
            return None;
        }

        let buckets = self
            .buckets
            .iter()
            .zip(&previous.buckets)
            .map(|(current, previous)| current.checked_sub(*previous))
            .collect::<Option<Vec<u64>>>()?;
        let count = self.count.checked_sub(previous.count)?;
        let sum = self.sum - previous.sum;

        (sum >= 0.0).then_some(HistogramState {
            buckets,
            sum,
            count,
        })
    }
}

pub(crate) static COUNTERS_START_TIME: Lazy<String> = Lazy::new(now_nanos);

pub(crate) fn now_nanos() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}

/// Top-level OTLP metrics export request.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExportMetricsServiceRequest {
    pub(crate) resource_metrics: Vec<ResourceMetrics>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResourceMetrics {
    pub(crate) resource: Resource,
    pub(crate) scope_metrics: Vec<ScopeMetrics>,
}

#[derive(Serialize)]
pub(crate) struct Resource {
    pub(crate) attributes: Vec<KeyValue>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScopeMetrics {
    pub(crate) scope: Scope,
    pub(crate) metrics: Vec<OtelMetric>,
}

#[derive(Serialize)]
pub(crate) struct Scope {
    pub(crate) name: String,
    pub(crate) version: String,
}

#[derive(Serialize)]
pub(crate) struct OtelMetric {
    pub(crate) name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    pub(crate) unit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gauge: Option<Gauge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) sum: Option<Sum>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) histogram: Option<Histogram>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Gauge {
    pub(crate) data_points: Vec<NumberDataPoint>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Sum {
    /// 1 = DELTA, 2 = CUMULATIVE
    pub(crate) aggregation_temporality: u32,
    pub(crate) is_monotonic: bool,
    pub(crate) data_points: Vec<NumberDataPoint>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NumberDataPoint {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) start_time_unix_nano: Option<String>,
    pub(crate) time_unix_nano: String,
    pub(crate) as_double: f64,
    pub(crate) attributes: Vec<KeyValue>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Histogram {
    /// 1 = DELTA, 2 = CUMULATIVE
    pub(crate) aggregation_temporality: u32,
    pub(crate) data_points: Vec<HistogramDataPoint>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HistogramDataPoint {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) start_time_unix_nano: Option<String>,
    pub(crate) time_unix_nano: String,
    #[serde(serialize_with = "u64_to_string")]
    pub(crate) count: u64,
    pub(crate) sum: f64,
    /// Per-bucket counts; one longer than `explicit_bounds`.
    #[serde(serialize_with = "u64s_to_strings")]
    pub(crate) bucket_counts: Vec<u64>,
    /// Upper bounds, excluding the implicit `+Inf` bucket. Shared with the
    /// source measurement rather than copied per data point.
    pub(crate) explicit_bounds: Arc<[f64]>,
    pub(crate) attributes: Vec<KeyValue>,
}

/// OTLP/JSON encodes 64-bit integers as decimal strings.
fn u64_to_string<S: serde::Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

/// Same, for a sequence of 64-bit integers.
fn u64s_to_strings<S: serde::Serializer>(values: &[u64], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(values.iter().map(u64::to_string))
}

#[derive(Serialize, Clone)]
pub(crate) struct KeyValue {
    pub(crate) key: String,
    pub(crate) value: AttributeValue,
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AttributeValue {
    pub(crate) string_value: String,
}

/// Build resource attributes from defaults, `OTEL_RESOURCE_ATTRIBUTES`, and `OTEL_SERVICE_NAME`.
///
/// Per the OpenTelemetry spec:
/// - `OTEL_RESOURCE_ATTRIBUTES` is a comma-separated list of `key=value` pairs
/// - `OTEL_SERVICE_NAME` overrides `service.name` from any other source
///
/// Later insertions override earlier ones (HashMap semantics).
fn resource_attributes() -> Vec<KeyValue> {
    let mut attrs: HashMap<String, String> = HashMap::new();

    // Defaults (OTEL semantic conventions).
    attrs.insert("service.name".into(), "pgdog".into());
    attrs.insert(
        "service.instance.id".into(),
        crate::util::instance_id().into(),
    );

    let host = hostname();
    if !host.is_empty() {
        attrs.insert("host.name".into(), host.to_string());
    }

    // OTEL_RESOURCE_ATTRIBUTES: key1=value1,key2=value2
    if let Ok(raw) = env::var("OTEL_RESOURCE_ATTRIBUTES") {
        for pair in raw.split(',') {
            let pair = pair.trim();
            if let Some((k, v)) = pair.split_once('=') {
                attrs.insert(percent_decode(k.trim()), percent_decode(v.trim()));
            }
        }
    }

    // OTEL_SERVICE_NAME takes highest precedence.
    if let Ok(name) = env::var("OTEL_SERVICE_NAME") {
        attrs.insert("service.name".into(), name);
    }

    attrs
        .into_iter()
        .map(|(key, value)| KeyValue {
            key,
            value: AttributeValue {
                string_value: value,
            },
        })
        .collect()
}

/// Decode percent-encoded characters in OTEL_RESOURCE_ATTRIBUTES keys/values.
fn percent_decode(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.bytes();
    while let Some(b) = chars.next() {
        if b == b'%' {
            let hi = chars.next();
            let lo = chars.next();
            if let (Some(hi), Some(lo)) = (hi, lo) {
                let hex = [hi, lo];
                if let Ok(s) = std::str::from_utf8(&hex)
                    && let Ok(byte) = u8::from_str_radix(s, 16)
                {
                    result.push(byte as char);
                    continue;
                }
            }
            // Malformed sequence — pass through as-is.
            result.push('%');
        } else {
            result.push(b as char);
        }
    }
    result
}

/// The scalar value of a measurement, or `None` for a histogram, which has no
/// single value and is never exported as a `NumberDataPoint`.
fn measurement_to_f64(m: &MeasurementType) -> Option<f64> {
    match m {
        MeasurementType::Float(f) => Some(*f),
        MeasurementType::Integer(i) => Some(*i as f64),
        MeasurementType::Millis(ms) => Some(*ms as f64),
        MeasurementType::Histogram(_) => None,
    }
}

/// OTLP's `AggregationTemporality` wire value.
fn aggregation_temporality(temporality: OtelTemporality) -> u32 {
    match temporality {
        OtelTemporality::Delta => 1,
        OtelTemporality::Cumulative => 2,
    }
}

/// A data point's attributes: its own labels, then the resource attributes.
fn data_point_attributes(labels: &[(String, String)], common_attrs: &[KeyValue]) -> Vec<KeyValue> {
    labels
        .iter()
        .map(|(k, v)| KeyValue {
            key: k.clone(),
            value: AttributeValue {
                string_value: v.clone(),
            },
        })
        .chain(common_attrs.iter().cloned())
        .collect()
}

/// Build one OTLP histogram data point from a measurement.
///
/// Pool histograms accumulate for the pool's lifetime, so the measurement is
/// always cumulative: the cumulative export passes it through, and the delta
/// export diffs it against the previous one.
///
/// Unlike delta counters, which report their running total on first sight,
/// the first delta export of a histogram only records it and sends nothing:
/// a lifetime distribution reported as one interval would skew that
/// interval's percentiles. A reset (anything going backwards) is treated the
/// same way.
fn histogram_data_point(
    metric_name: &str,
    measurement: &Measurement,
    histogram: &HistogramMeasurement,
    temporality: OtelTemporality,
    now: &str,
    common_attrs: &[KeyValue],
) -> Option<HistogramDataPoint> {
    let current = HistogramState {
        buckets: histogram.buckets.clone(),
        sum: histogram.sum,
        count: histogram.count,
    };

    let (values, start_time_unix_nano) = match temporality {
        OtelTemporality::Cumulative => (current, Some(COUNTERS_START_TIME.clone())),
        OtelTemporality::Delta => {
            let key = CounterKey {
                metric: metric_name.to_owned(),
                labels: measurement.labels.clone(),
            };
            let previous = PREV_HISTOGRAMS.lock().insert(key, current.clone())?;
            (current.since(&previous)?, None)
        }
    };

    Some(HistogramDataPoint {
        start_time_unix_nano,
        time_unix_nano: now.to_owned(),
        count: values.count,
        sum: values.sum,
        bucket_counts: values.buckets,
        explicit_bounds: histogram.bounds.clone(),
        attributes: data_point_attributes(&measurement.labels, common_attrs),
    })
}

/// Build an `ExportMetricsServiceRequest` from a collection of `Metric` objects.
pub(crate) fn build_request(metrics: &[&Metric], now: &str) -> ExportMetricsServiceRequest {
    let config = crate::config::config();
    let temporality = config.config.otel.temporality;
    let namespace = config
        .config
        .otel
        .namespace
        .as_deref()
        .unwrap_or("pgdog")
        .trim_end_matches(['.', '_']);
    let namespace = if namespace.is_empty() {
        "pgdog"
    } else {
        namespace
    };

    let common_attrs = &*RESOURCE_ATTRIBUTES;

    let otel_metrics: Vec<OtelMetric> = metrics
        .iter()
        .map(|metric| {
            let name = format!("{}.{}", namespace, metric.name());

            // A histogram data point shares no fields with `NumberDataPoint`,
            // so histograms take their own path.
            if metric.metric_type() == OpenMetricType::Histogram {
                let data_points = metric
                    .measurements()
                    .iter()
                    .filter_map(|m| {
                        let MeasurementType::Histogram(ref histogram) = m.measurement else {
                            return None;
                        };
                        histogram_data_point(&name, m, histogram, temporality, now, common_attrs)
                    })
                    .collect();

                return OtelMetric {
                    description: metric.help(),
                    unit: metric.unit().unwrap_or_else(|| "1".into()),
                    name,
                    gauge: None,
                    sum: None,
                    histogram: Some(Histogram {
                        aggregation_temporality: aggregation_temporality(temporality),
                        data_points,
                    }),
                };
            }

            let is_counter = matches!(metric.metric_type(), OpenMetricType::Counter);
            let is_delta_counter = is_counter && temporality == OtelTemporality::Delta;
            let is_cumulative_counter = is_counter && temporality == OtelTemporality::Cumulative;

            let data_points: Vec<NumberDataPoint> = metric
                .measurements()
                .iter()
                .filter_map(|m| {
                    let running_total = measurement_to_f64(&m.measurement)?;

                    let as_double = if is_delta_counter {
                        let key = CounterKey {
                            metric: name.clone(),
                            labels: m.labels.clone(),
                        };
                        let mut prev = PREV_COUNTERS.lock();
                        let delta = running_total - prev.get(&key).copied().unwrap_or(0.0);
                        prev.insert(key, running_total);

                        // Skip negative deltas (counter reset).
                        if delta < 0.0 {
                            return None;
                        }
                        delta
                    } else {
                        running_total
                    };

                    Some(NumberDataPoint {
                        start_time_unix_nano: is_cumulative_counter
                            .then(|| COUNTERS_START_TIME.clone()),
                        time_unix_nano: now.to_owned(),
                        as_double,
                        attributes: data_point_attributes(&m.labels, common_attrs),
                    })
                })
                .collect();

            let (gauge, sum) = if is_counter {
                (
                    None,
                    Some(Sum {
                        aggregation_temporality: aggregation_temporality(temporality),
                        is_monotonic: true,
                        data_points,
                    }),
                )
            } else {
                (Some(Gauge { data_points }), None)
            };

            OtelMetric {
                name,
                description: metric.help(),
                unit: metric.unit().unwrap_or_else(|| "1".into()),
                gauge,
                sum,
                histogram: None,
            }
        })
        .collect();

    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Resource {
                attributes: RESOURCE_ATTRIBUTES.clone(),
            },
            scope_metrics: vec![ScopeMetrics {
                scope: Scope {
                    name: namespace.into(),
                    version: env!("CARGO_PKG_VERSION").into(),
                },
                metrics: otel_metrics,
            }],
        }],
    }
}

#[cfg(test)]
mod test {
    use serde_json::json;

    use crate::stats::open_metric::{Measurement, MeasurementType};
    use crate::stats::pools::PoolMetric;

    use super::*;
    use crate::test_utils::*;

    #[test]
    fn gauge_metric_produces_gauge_json() {
        let _test_lock = TEST_LOCK.lock();

        let metric = Metric::new(PoolMetric {
            name: "sv_idle".into(),
            measurements: vec![Measurement {
                labels: vec![("user".into(), "alice".into())],
                measurement: MeasurementType::Integer(3),
            }],
            help: "Idle servers".into(),
            unit: None,
            metric_type: None,
        });

        let request = build_request(&[&metric], &now_nanos());
        let json = serde_json::to_string_pretty(&request).expect("serialize");

        assert!(json.contains("\"gauge\""));
        assert!(!json.contains("\"sum\""));
        assert!(json.contains("sv_idle"));
        assert!(json.contains("\"asDouble\": 3.0"));
        assert!(json.contains("\"alice\""));
    }

    #[test]
    fn counter_metric_produces_sum_json() {
        let _test_lock = TEST_LOCK.lock();

        let metric = Metric::new(PoolMetric {
            name: "total_query_count".into(),
            measurements: vec![Measurement {
                labels: vec![],
                measurement: MeasurementType::Integer(42),
            }],
            help: "Total queries".into(),
            unit: None,
            metric_type: Some(OpenMetricType::Counter),
        });

        let request = build_request(&[&metric], &now_nanos());
        let json = serde_json::to_string(&request).expect("serialize");

        assert!(json.contains("\"sum\""));
        assert!(!json.contains("\"gauge\""));
        assert!(json.contains("\"isMonotonic\":true"));
        assert!(json.contains("\"aggregationTemporality\":1"));
    }

    fn counter_with_total(name: &str, total: i64) -> Metric {
        Metric::new(PoolMetric {
            name: name.into(),
            measurements: vec![Measurement {
                labels: vec![],
                measurement: MeasurementType::Integer(total),
            }],
            help: "Counter".into(),
            unit: None,
            metric_type: Some(OpenMetricType::Counter),
        })
    }

    fn first_sum_as_json(request: &ExportMetricsServiceRequest) -> serde_json::Value {
        let sum = request.resource_metrics[0].scope_metrics[0].metrics[0]
            .sum
            .as_ref()
            .expect("sum");

        serde_json::to_value(sum).expect("serialize")
    }

    #[test]
    fn cumulative_counter_sends_running_total_and_start_time() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        let mut cfg = ConfigAndUsers::default();
        cfg.config.otel.temporality = OtelTemporality::Cumulative;
        config::set(cfg).expect("set config");

        build_request(&[&counter_with_total("cumulative_total", 5)], "20");
        let request = build_request(&[&counter_with_total("cumulative_total", 8)], "30");

        config::set(ConfigAndUsers::default()).expect("set config");

        assert_eq!(
            first_sum_as_json(&request),
            json!({
                "aggregationTemporality": 2,
                "isMonotonic": true,
                "dataPoints": [{
                    "startTimeUnixNano": *COUNTERS_START_TIME,
                    "timeUnixNano": "30",
                    "asDouble": 8.0,
                    "attributes": *RESOURCE_ATTRIBUTES,
                }],
            })
        );
    }

    #[test]
    fn delta_counter_sends_change_without_start_time() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        config::set(ConfigAndUsers::default()).expect("set config");

        build_request(&[&counter_with_total("delta_total", 5)], "20");
        let request = build_request(&[&counter_with_total("delta_total", 8)], "30");

        assert_eq!(
            first_sum_as_json(&request),
            json!({
                "aggregationTemporality": 1,
                "isMonotonic": true,
                "dataPoints": [{
                    "timeUnixNano": "30",
                    "asDouble": 3.0,
                    "attributes": *RESOURCE_ATTRIBUTES,
                }],
            })
        );
    }

    #[test]
    fn namespace_used_as_scope_name() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        let mut cfg = ConfigAndUsers::default();
        cfg.config.general.openmetrics_namespace = Some("openmetrics_".into());
        cfg.config.otel.namespace = Some("pgdog_".into());
        config::set(cfg).expect("set config");

        let metric = Metric::new(PoolMetric {
            name: "clients".into(),
            measurements: vec![Measurement {
                labels: vec![],
                measurement: MeasurementType::Integer(10),
            }],
            help: "Clients".into(),
            unit: None,
            metric_type: None,
        });

        let request = build_request(&[&metric], &now_nanos());
        let scope = &request.resource_metrics[0].scope_metrics[0].scope;
        assert_eq!(scope.name, "pgdog");

        let otel_metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        assert_eq!(otel_metric.name, "pgdog.clients");
    }

    #[test]
    fn multiple_data_points_with_labels() {
        let _test_lock = TEST_LOCK.lock();

        let metric = Metric::new(PoolMetric {
            name: "sv_active".into(),
            measurements: vec![
                Measurement {
                    labels: vec![
                        ("user".into(), "alice".into()),
                        ("shard".into(), "0".into()),
                    ],
                    measurement: MeasurementType::Integer(5),
                },
                Measurement {
                    labels: vec![("user".into(), "bob".into()), ("shard".into(), "1".into())],
                    measurement: MeasurementType::Integer(3),
                },
            ],
            help: "Active servers".into(),
            unit: Some("connections".into()),
            metric_type: None,
        });

        let request = build_request(&[&metric], &now_nanos());
        let scope = &request.resource_metrics[0].scope_metrics[0];
        let otel_metric = &scope.metrics[0];

        assert_eq!(otel_metric.unit, "connections");
        assert!(otel_metric.gauge.is_some());

        let points = &otel_metric.gauge.as_ref().expect("gauge").data_points;
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].as_double, 5.0);
        assert_eq!(points[1].as_double, 3.0);
        assert_eq!(points[0].attributes[0].key, "user");
        assert_eq!(points[0].attributes[0].value.string_value, "alice");
    }

    #[test]
    fn millis_measurement_converts_to_double() {
        let _test_lock = TEST_LOCK.lock();

        let metric = Metric::new(PoolMetric {
            name: "total_xact_time".into(),
            measurements: vec![Measurement {
                labels: vec![],
                measurement: MeasurementType::Millis(12345),
            }],
            help: "Transaction time".into(),
            unit: None,
            metric_type: Some(OpenMetricType::Counter),
        });

        let request = build_request(&[&metric], &now_nanos());
        let sum = &request.resource_metrics[0].scope_metrics[0].metrics[0]
            .sum
            .as_ref()
            .expect("sum");
        assert_eq!(sum.data_points[0].as_double, 12345.0);
    }

    #[test]
    fn float_measurement_preserves_value() {
        let _test_lock = TEST_LOCK.lock();

        let metric = Metric::new(PoolMetric {
            name: "maxwait".into(),
            measurements: vec![Measurement {
                labels: vec![],
                measurement: MeasurementType::Float(1.234),
            }],
            help: "Max wait".into(),
            unit: Some("seconds".into()),
            metric_type: None,
        });

        let request = build_request(&[&metric], &now_nanos());
        let gauge = &request.resource_metrics[0].scope_metrics[0].metrics[0]
            .gauge
            .as_ref()
            .expect("gauge");
        assert!((gauge.data_points[0].as_double - 1.234).abs() < f64::EPSILON);
    }

    #[test]
    fn service_name_and_scope() {
        let _test_lock = TEST_LOCK.lock();

        // Ensure no env overrides leak from other tests.
        let _guard = remove_env_var("OTEL_SERVICE_NAME");
        let _guard = remove_env_var("OTEL_RESOURCE_ATTRIBUTES");

        let metric = Metric::new(PoolMetric {
            name: "test".into(),
            measurements: vec![],
            help: "test".into(),
            unit: None,
            metric_type: None,
        });

        let request = build_request(&[&metric], &now_nanos());
        let resource = &request.resource_metrics[0].resource;

        let svc = resource
            .attributes
            .iter()
            .find(|a| a.key == "service.name")
            .unwrap();
        assert_eq!(svc.value.string_value, "pgdog");

        let inst = resource
            .attributes
            .iter()
            .find(|a| a.key == "service.instance.id")
            .unwrap();
        assert!(!inst.value.string_value.is_empty());

        let scope = &request.resource_metrics[0].scope_metrics[0].scope;
        assert_eq!(scope.name, "pgdog");
    }

    #[test]
    fn otel_env_var_overrides() {
        let _test_lock = TEST_LOCK.lock();

        // Clean slate.
        let _guard = remove_env_var("OTEL_SERVICE_NAME");
        let _guard = remove_env_var("OTEL_RESOURCE_ATTRIBUTES");

        // 1. OTEL_SERVICE_NAME overrides service.name.
        {
            let _guard = set_env_var("OTEL_SERVICE_NAME", "my-pgdog");
            let attrs = resource_attributes();
            let svc = attrs.iter().find(|a| a.key == "service.name").unwrap();
            assert_eq!(svc.value.string_value, "my-pgdog");
        }

        // 2. OTEL_RESOURCE_ATTRIBUTES adds and overrides.
        {
            let _guard = set_env_var("OTEL_RESOURCE_ATTRIBUTES", "env=prod,service.name=custom");
            let attrs = resource_attributes();
            let svc = attrs.iter().find(|a| a.key == "service.name").unwrap();
            assert_eq!(svc.value.string_value, "custom");
            let env_attr = attrs.iter().find(|a| a.key == "env").unwrap();
            assert_eq!(env_attr.value.string_value, "prod");
        }

        // 3. OTEL_SERVICE_NAME takes precedence over OTEL_RESOURCE_ATTRIBUTES.
        {
            let _guard = set_env_var("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs");
            let _guard = set_env_var("OTEL_SERVICE_NAME", "from-svc-name");
            let attrs = resource_attributes();
            let svc = attrs.iter().find(|a| a.key == "service.name").unwrap();
            assert_eq!(svc.value.string_value, "from-svc-name");
        }
    }

    fn histogram_with(name: &str, per_bucket: &[u64], sum: f64, count: u64) -> Metric {
        Metric::new(PoolMetric {
            name: name.into(),
            measurements: vec![Measurement {
                labels: vec![("database".into(), "app".into())],
                measurement: HistogramMeasurement::new(vec![0.001, 0.01], per_bucket, sum, count)
                    .into(),
            }],
            help: "Query time".into(),
            unit: Some("seconds".into()),
            metric_type: Some(OpenMetricType::Histogram),
        })
    }

    fn first_histogram_as_json(request: &ExportMetricsServiceRequest) -> serde_json::Value {
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        assert!(metric.gauge.is_none() && metric.sum.is_none());

        serde_json::to_value(metric.histogram.as_ref().expect("histogram")).expect("serialize")
    }

    fn histogram_attributes() -> Vec<KeyValue> {
        data_point_attributes(&[("database".into(), "app".into())], &RESOURCE_ATTRIBUTES)
    }

    #[test]
    fn cumulative_histogram_sends_running_totals_and_start_time() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        let mut cfg = ConfigAndUsers::default();
        cfg.config.otel.temporality = OtelTemporality::Cumulative;
        config::set(cfg).expect("set config");

        build_request(
            &[&histogram_with("cumulative_hist", &[1, 1, 1], 0.5, 3)],
            "20",
        );
        let request = build_request(
            &[&histogram_with("cumulative_hist", &[2, 1, 2], 1.5, 5)],
            "30",
        );

        config::set(ConfigAndUsers::default()).expect("set config");

        assert_eq!(
            first_histogram_as_json(&request),
            json!({
                "aggregationTemporality": 2,
                "dataPoints": [{
                    "startTimeUnixNano": *COUNTERS_START_TIME,
                    "timeUnixNano": "30",
                    "count": "5",
                    "sum": 1.5,
                    "bucketCounts": ["2", "1", "2"],
                    "explicitBounds": [0.001, 0.01],
                    "attributes": histogram_attributes(),
                }],
            })
        );
    }

    #[test]
    fn delta_histogram_first_export_is_skipped() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        config::set(ConfigAndUsers::default()).expect("set config");

        let request = build_request(&[&histogram_with("delta_first", &[1, 1, 1], 0.5, 3)], "20");

        assert_eq!(
            first_histogram_as_json(&request),
            json!({
                "aggregationTemporality": 1,
                "dataPoints": [],
            })
        );
    }

    #[test]
    fn delta_histogram_sends_change_without_start_time() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        config::set(ConfigAndUsers::default()).expect("set config");

        build_request(&[&histogram_with("delta_hist", &[1, 1, 1], 0.5, 3)], "20");
        let request = build_request(&[&histogram_with("delta_hist", &[2, 1, 2], 1.5, 5)], "30");

        assert_eq!(
            first_histogram_as_json(&request),
            json!({
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "30",
                    "count": "2",
                    "sum": 1.0,
                    "bucketCounts": ["1", "0", "1"],
                    "explicitBounds": [0.001, 0.01],
                    "attributes": histogram_attributes(),
                }],
            })
        );
    }

    #[test]
    fn delta_histogram_skips_reset_then_resumes() {
        let _test_lock = TEST_LOCK.lock();

        use crate::config::{self, ConfigAndUsers};

        config::set(ConfigAndUsers::default()).expect("set config");

        build_request(&[&histogram_with("delta_reset", &[2, 1, 2], 1.5, 5)], "20");

        // Pool recreated: counts went backwards. Skip rather than send negatives.
        let request = build_request(&[&histogram_with("delta_reset", &[1, 0, 0], 0.25, 1)], "30");
        assert_eq!(first_histogram_as_json(&request)["dataPoints"], json!([]));

        // The next export diffs against the post-reset snapshot.
        let request = build_request(&[&histogram_with("delta_reset", &[1, 1, 0], 0.75, 2)], "40");
        let point = &first_histogram_as_json(&request)["dataPoints"][0];
        assert_eq!(point["count"], "1");
        assert_eq!(point["sum"], 0.5);
        assert_eq!(point["bucketCounts"], json!(["0", "1", "0"]));
    }

    #[test]
    fn histogram_state_since_detects_resets() {
        let previous = HistogramState {
            buckets: vec![2, 1, 2],
            sum: 1.5,
            count: 5,
        };

        let grown = HistogramState {
            buckets: vec![3, 1, 2],
            sum: 1.6,
            count: 6,
        };
        assert_eq!(
            grown.since(&previous),
            Some(HistogramState {
                buckets: vec![1, 0, 0],
                sum: grown.sum - previous.sum,
                count: 1,
            })
        );

        // One bucket going backwards is a reset, even if the total grew.
        let shuffled = HistogramState {
            buckets: vec![1, 3, 2],
            sum: 1.6,
            count: 6,
        };
        assert_eq!(shuffled.since(&previous), None);

        // A different bucket layout can't be diffed.
        let relayout = HistogramState {
            buckets: vec![3, 1, 2, 0],
            sum: 1.6,
            count: 6,
        };
        assert_eq!(relayout.since(&previous), None);
    }

    #[test]
    fn percent_decode_handles_encoded_chars() {
        let _test_lock = TEST_LOCK.lock();

        assert_eq!(percent_decode("key%3Dname"), "key=name");
        assert_eq!(percent_decode("a%2Cb"), "a,b");
        assert_eq!(percent_decode("plain"), "plain");
    }
}
