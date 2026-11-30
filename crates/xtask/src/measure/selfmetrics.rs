//! Figures from the self-metrics that the receiver gets (design sections
//! 13.3 and 6.10): the p99 of `argus_self_query_last_duration_seconds` over
//! every export, the total of `argus_self_query_skips_total`, and the time
//! to send one whole snapshot, from the start of the first request of an
//! export to the arrival of its last one. The points of one export carry the
//! export time (section 9.5), which tells the exports apart.
//!
//! The observer keeps the last value of each counter series across windows;
//! [`SelfMetrics::reset`] starts a window, and a counter counts its rise
//! since then, from 0 for a series that appears later.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{NumberDataPoint, metric::Data, number_data_point};

/// The gauge of the last run duration of each job.
pub const LAST_DURATION: &str = "argus_self_query_last_duration_seconds";
/// The counter of skipped runs.
pub const SKIPS: &str = "argus_self_query_skips_total";
/// The counter of runs by outcome.
pub const RUNS: &str = "argus_self_query_runs_total";
/// The prefix of the self-metrics, whose sums the observer keeps.
const COUNTER_PREFIX: &str = "argus_self_";

/// A counter series: its name and point attributes, sorted.
type Key = (String, Vec<(String, String)>);

/// The state of the stress observer.
#[derive(Clone, Debug, Default)]
pub struct SelfMetrics {
    /// The last value of each counter series of the self-metrics.
    last: HashMap<Key, f64>,
    /// `last` when the window started.
    baseline: HashMap<Key, f64>,
    /// Values of [`LAST_DURATION`] in the window.
    durations: Vec<f64>,
    /// By export time: start of its first request, arrival of its last.
    exports: BTreeMap<u64, (Instant, Instant)>,
}

/// The figures of a window.
#[derive(Clone, Debug, PartialEq)]
pub struct Figures {
    /// Exports seen in the window.
    pub exports: u64,
    /// Points of [`LAST_DURATION`] in the window.
    pub durations: u64,
    /// Their p99 by nearest rank.
    pub run_p99_s: Option<f64>,
    /// The rise of [`SKIPS`] over every series.
    pub skips: u64,
    /// The longest time from the start of the first request of an export to
    /// the arrival of its last.
    pub snapshot_send_s: Option<f64>,
}

fn string_pairs(attributes: &[KeyValue]) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = attributes
        .iter()
        .map(|kv| {
            let value = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                Some(any_value::Value::StringValue(s)) => s.clone(),
                Some(other) => format!("{other:?}"),
                None => String::new(),
            };
            (kv.key.clone(), value)
        })
        .collect();
    pairs.sort();
    pairs
}

fn number(point: &NumberDataPoint) -> Option<f64> {
    match point.value? {
        number_data_point::Value::AsDouble(v) => Some(v),
        number_data_point::Value::AsInt(v) => Some(v as f64),
    }
}

impl SelfMetrics {
    /// Starts a window now. The export being received, the newest, keeps
    /// the start of its first request, so that its send time counts whole.
    pub fn reset(&mut self) {
        self.baseline = self.last.clone();
        self.durations.clear();
        let newest = self.exports.pop_last();
        self.exports.clear();
        self.exports.extend(newest);
    }

    /// The server restarted: its counters start from 0 again.
    pub fn restart(&mut self) {
        self.last.clear();
        self.baseline.clear();
    }

    /// Takes one request whose first byte came at `started` and whose body
    /// was read by `arrived`.
    pub fn observe(
        &mut self,
        request: &ExportMetricsServiceRequest,
        started: Instant,
        arrived: Instant,
    ) {
        let mut time = None;
        for resource in &request.resource_metrics {
            for scope in &resource.scope_metrics {
                for metric in &scope.metrics {
                    let points: &[NumberDataPoint] = match &metric.data {
                        Some(Data::Gauge(gauge)) => &gauge.data_points,
                        Some(Data::Sum(sum)) => &sum.data_points,
                        _ => &[],
                    };
                    for point in points {
                        time.get_or_insert(point.time_unix_nano);
                        let Some(value) = number(point) else { continue };
                        if metric.name == LAST_DURATION {
                            self.durations.push(value);
                        } else if metric.name.starts_with(COUNTER_PREFIX)
                            && matches!(metric.data, Some(Data::Sum(_)))
                        {
                            let key = (metric.name.clone(), string_pairs(&point.attributes));
                            self.last.insert(key, value);
                        }
                    }
                }
            }
        }
        if let Some(time) = time {
            let entry = self.exports.entry(time).or_insert((started, arrived));
            entry.0 = entry.0.min(started);
            entry.1 = entry.1.max(arrived);
        }
    }

    /// The rise since the window started of each series of the counter
    /// `name`, by its attributes, sorted.
    pub fn rises(&self, name: &str) -> Vec<(Vec<(String, String)>, f64)> {
        let mut rises: Vec<(Vec<(String, String)>, f64)> = self
            .last
            .iter()
            .filter(|((metric, _), _)| metric == name)
            .map(|(key, value)| {
                let base = self.baseline.get(key).copied().unwrap_or(0.0);
                (key.1.clone(), (value - base).max(0.0))
            })
            .collect();
        rises.sort_by(|a, b| a.0.cmp(&b.0));
        rises
    }

    /// The rise since the window started of the series of `name` whose
    /// attributes satisfy `keep`, added up.
    pub fn rise(&self, name: &str, keep: impl Fn(&[(String, String)]) -> bool) -> f64 {
        self.last
            .iter()
            .filter(|((metric, attributes), _)| metric == name && keep(attributes))
            .map(|(key, value)| (value - self.baseline.get(key).copied().unwrap_or(0.0)).max(0.0))
            .sum()
    }

    /// The figures of the window so far.
    pub fn figures(&self) -> Figures {
        let mut durations = self.durations.clone();
        let send = self
            .exports
            .values()
            .map(|(first, last)| last.saturating_duration_since(*first))
            .max();
        Figures {
            exports: u64::try_from(self.exports.len()).unwrap_or(u64::MAX),
            durations: u64::try_from(durations.len()).unwrap_or(u64::MAX),
            run_p99_s: super::p99(&mut durations),
            skips: self.rise(SKIPS, |_| true).round() as u64,
            snapshot_send_s: send.map(|d: Duration| d.as_secs_f64()),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::float_cmp,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; the figures are exact and small"
    )]

    use super::*;
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, ResourceMetrics, ScopeMetrics, Sum,
    };

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_owned())),
            }),
            ..KeyValue::default()
        }
    }

    fn point(time: u64, value: f64, attributes: Vec<KeyValue>) -> NumberDataPoint {
        NumberDataPoint {
            time_unix_nano: time,
            value: Some(number_data_point::Value::AsDouble(value)),
            attributes,
            ..NumberDataPoint::default()
        }
    }

    fn request(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics,
                    ..ScopeMetrics::default()
                }],
                ..ResourceMetrics::default()
            }],
        }
    }

    fn gauge(name: &str, points: Vec<NumberDataPoint>) -> Metric {
        Metric {
            name: name.to_owned(),
            data: Some(Data::Gauge(Gauge {
                data_points: points,
            })),
            ..Metric::default()
        }
    }

    fn sum(name: &str, points: Vec<NumberDataPoint>) -> Metric {
        Metric {
            name: name.to_owned(),
            data: Some(Data::Sum(Sum {
                data_points: points,
                aggregation_temporality: 2,
                is_monotonic: true,
            })),
            ..Metric::default()
        }
    }

    fn skips(time: u64, query: &str, value: f64) -> Metric {
        sum(
            SKIPS,
            vec![point(
                time,
                value,
                vec![kv("query", query), kv("reason", "no_slot")],
            )],
        )
    }

    #[test]
    fn self_metrics() {
        let t0 = Instant::now();
        let ms = |n: u64| t0 + Duration::from_millis(n);
        let mut state = SelfMetrics::default();
        // Before the window: a skip counter at 3.
        state.observe(&request(vec![skips(1, "a", 3.0)]), ms(0), ms(1));
        state.reset();
        // Export 2 in two requests: 10 ms to 250 ms.
        let durations: Vec<NumberDataPoint> = (1..=100)
            .map(|n| point(2, f64::from(n) / 1000.0, vec![]))
            .collect();
        state.observe(
            &request(vec![gauge(LAST_DURATION, durations), skips(2, "a", 4.0)]),
            ms(10),
            ms(40),
        );
        state.observe(&request(vec![skips(2, "b", 2.0)]), ms(200), ms(250));
        // Export 3 in one request of 30 ms.
        state.observe(&request(vec![skips(3, "a", 5.0)]), ms(1000), ms(1030));
        let figures = state.figures();
        // Export 1, the newest at the reset, stays in the window: 3.
        assert_eq!(figures.exports, 3);
        assert_eq!(figures.durations, 100);
        // Nearest rank: the 99th of 100 values.
        assert_eq!(figures.run_p99_s, Some(0.099));
        // a: 3 to 5, b: new at 2.
        assert_eq!(figures.skips, 4);
        assert_eq!(figures.snapshot_send_s, Some(0.24));
        // A window without a new export: export 3, the newest, only.
        state.reset();
        let empty = state.figures();
        assert_eq!(empty.exports, 1);
        assert_eq!(empty.run_p99_s, None);
        assert_eq!(empty.skips, 0);
        assert_eq!(empty.snapshot_send_s, Some(0.03));
        assert_eq!(
            state.rise(SKIPS, |attributes| attributes
                .contains(&("query".to_owned(), "a".to_owned()))),
            0.0
        );
    }

    #[test]
    fn reset_keeps_the_export_being_received() {
        let t0 = Instant::now();
        let ms = |n: u64| t0 + Duration::from_millis(n);
        let mut state = SelfMetrics::default();
        state.observe(&request(vec![skips(4, "a", 1.0)]), ms(0), ms(20));
        // Export 5 starts before the window and ends in it: its send time
        // runs from its first request, 2000 ms, to its last, 2400 ms.
        state.observe(&request(vec![skips(5, "a", 1.0)]), ms(2000), ms(2010));
        state.reset();
        state.observe(&request(vec![skips(5, "b", 1.0)]), ms(2300), ms(2400));
        let figures = state.figures();
        assert_eq!(figures.exports, 1);
        assert_eq!(figures.snapshot_send_s, Some(0.4));
    }

    #[test]
    fn restart_starts_counters_again() {
        let t0 = Instant::now();
        let mut state = SelfMetrics::default();
        state.observe(&request(vec![skips(1, "a", 3.0)]), t0, t0);
        // The server restarted: its counters start from 0 again.
        state.restart();
        state.reset();
        state.observe(&request(vec![skips(2, "a", 1.0)]), t0, t0);
        assert_eq!(state.figures().skips, 1);
    }

    #[test]
    fn every_self_counter_rises() {
        let t0 = Instant::now();
        let dropped = |time: u64, value: f64| {
            sum(
                "argus_self_export_dropped_points_total",
                vec![point(time, value, vec![])],
            )
        };
        let exports = |time: u64, outcome: &str, value: f64| {
            sum(
                "argus_self_exports_total",
                vec![point(time, value, vec![kv("outcome", outcome)])],
            )
        };
        let mut state = SelfMetrics::default();
        state.observe(
            &request(vec![dropped(1, 2.0), exports(1, "accepted", 1.0)]),
            t0,
            t0,
        );
        state.reset();
        state.observe(
            &request(vec![
                dropped(2, 5.0),
                exports(2, "accepted", 3.0),
                exports(2, "failed", 1.0),
            ]),
            t0,
            t0,
        );
        assert_eq!(
            state.rises("argus_self_export_dropped_points_total"),
            [(vec![], 3.0)]
        );
        let outcome = |o: &str| vec![("outcome".to_owned(), o.to_owned())];
        assert_eq!(
            state.rises("argus_self_exports_total"),
            [(outcome("accepted"), 2.0), (outcome("failed"), 1.0)]
        );
    }
}
