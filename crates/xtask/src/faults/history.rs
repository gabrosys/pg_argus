//! What the receiver got during the faults, export by export, and how it
//! answered each request. Every data point of one export carries the export
//! time (design section 9.5), so the export time tells the exports apart and
//! places each on the wall clock: the self-metric counters of an export
//! count the runs that ended before it.
//!
//! An export keeps the identity of each of its series, as a hash, the
//! self-metric counters (`argus_self_*` sums), and the gauges that the faults
//! read: [`LAST_DURATION`] and the queries of the faults, `argus_fault_*`.
//! The history is on only during the faults; it holds a few hundred bytes
//! per series and export.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash as _, Hasher as _};
use std::time::{Duration, Instant, SystemTime};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{NumberDataPoint, metric::Data, number_data_point};
use otlp_receiver::Reply;

use crate::measure::selfmetrics::LAST_DURATION;

/// The gauge of the series in the snapshot (design section 10.1).
pub const SNAPSHOT_SERIES: &str = "argus_self_series";

/// Whether `name` is a self-metric, which the snapshot does not count:
/// `argus_self_*` and the `otel.sdk.*` metrics of the exporter.
pub fn is_self_metric(name: &str) -> bool {
    name.starts_with("argus_self_") || name.starts_with("otel.")
}

/// The prefix of the metrics of the fault queries.
pub const FAULT_PREFIX: &str = "argus_fault_";

/// Point attributes, sorted.
pub type Attributes = Vec<(String, String)>;

/// A series of a counter or gauge: its name and point attributes.
pub type Key = (String, Attributes);

/// A filter on point attributes.
type Keep<'a> = &'a dyn Fn(&[(String, String)]) -> bool;

/// A gauge value: export time, attributes, value.
pub type GaugeValue = (u64, Attributes, f64);

/// One export.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Export {
    /// Its time, in nanoseconds since the Unix epoch.
    pub time_ns: u64,
    /// When its first and last requests arrived, on the wall clock.
    pub first_ns: u64,
    /// See `first_ns`.
    pub last_ns: u64,
    /// Requests that carried it, retries included.
    pub requests: u64,
    /// The identity of each series.
    pub series: HashSet<u64>,
    /// Those of the snapshot: every series but the self-metrics.
    pub snapshot: HashSet<u64>,
    /// [`SNAPSHOT_SERIES`]: the series in the snapshot of this export.
    pub snapshot_series: Option<f64>,
    /// The `argus_self_*` sums.
    pub counters: HashMap<Key, f64>,
    /// [`LAST_DURATION`] and the `argus_fault_*` gauges.
    pub gauges: HashMap<Key, f64>,
}

/// One request and its answer.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Answer {
    /// When it was answered.
    pub at: Instant,
    /// The time of its export.
    pub time_ns: Option<u64>,
    /// The answer.
    pub reply: Reply,
}

impl Answer {
    /// Whether pg_argus takes the answer as accepted (design section 9.3).
    pub fn accepted(&self) -> bool {
        let success = |status: u16| (200..300).contains(&status);
        match self.reply {
            Reply::Status(status) | Reply::Delay(_, status) | Reply::RetryAfter(status, _) => {
                success(status)
            }
            Reply::Partial(_) | Reply::RateLimit(_) => true,
            Reply::Hang | Reply::Reset | Reply::Refuse(_) => false,
        }
    }
}

/// The history of the exports.
#[derive(Clone, Debug, Default)]
pub struct History {
    enabled: bool,
    exports: BTreeMap<u64, Export>,
    answers: Vec<Answer>,
}

/// Nanoseconds since the Unix epoch of `wall`; 0 before it.
pub fn unix_ns(wall: SystemTime) -> u64 {
    wall.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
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

fn identity(name: &str, resource: &[(String, String)], attributes: &[(String, String)]) -> u64 {
    let mut hasher = DefaultHasher::new();
    (name, resource, attributes).hash(&mut hasher);
    hasher.finish()
}

impl History {
    /// Starts recording.
    pub fn enable(&mut self) {
        self.enabled = true;
    }

    /// Records `request`, answered `reply` at `at`, `wall` on the wall
    /// clock; nothing while the history is off.
    pub fn record(
        &mut self,
        request: &ExportMetricsServiceRequest,
        reply: Reply,
        at: Instant,
        wall: SystemTime,
    ) {
        if !self.enabled {
            return;
        }
        let wall_ns = unix_ns(wall);
        let mut time_ns = None;
        for resource_metrics in &request.resource_metrics {
            let resource = resource_metrics
                .resource
                .as_ref()
                .map(|r| string_pairs(&r.attributes))
                .unwrap_or_default();
            for scope in &resource_metrics.scope_metrics {
                for metric in &scope.metrics {
                    let (numbers, others): (&[NumberDataPoint], Vec<(u64, &[KeyValue])>) =
                        match &metric.data {
                            Some(Data::Gauge(gauge)) => (&gauge.data_points, Vec::new()),
                            Some(Data::Sum(sum)) => (&sum.data_points, Vec::new()),
                            Some(Data::Histogram(h)) => (
                                &[],
                                h.data_points
                                    .iter()
                                    .map(|p| (p.time_unix_nano, p.attributes.as_slice()))
                                    .collect(),
                            ),
                            _ => (&[], Vec::new()),
                        };
                    let points = numbers
                        .iter()
                        .map(|p| (p.time_unix_nano, p.attributes.as_slice(), Some(p)))
                        .chain(others.into_iter().map(|(t, a)| (t, a, None)));
                    for (time, attributes, point) in points {
                        time_ns.get_or_insert(time);
                        let entry = self.exports.entry(time).or_insert_with(|| Export {
                            time_ns: time,
                            first_ns: wall_ns,
                            last_ns: wall_ns,
                            ..Export::default()
                        });
                        let pairs = string_pairs(attributes);
                        let id = identity(&metric.name, &resource, &pairs);
                        entry.series.insert(id);
                        if !is_self_metric(&metric.name) {
                            entry.snapshot.insert(id);
                        }
                        if let Some(value) = point.and_then(number) {
                            let is_sum = matches!(metric.data, Some(Data::Sum(_)));
                            if is_sum && metric.name.starts_with("argus_self_") {
                                entry.counters.insert((metric.name.clone(), pairs), value);
                            } else if metric.name == SNAPSHOT_SERIES {
                                entry.snapshot_series = Some(value);
                            } else if !is_sum
                                && (metric.name == LAST_DURATION
                                    || metric.name.starts_with(FAULT_PREFIX))
                            {
                                entry.gauges.insert((metric.name.clone(), pairs), value);
                            }
                        }
                    }
                }
            }
        }
        // Every point of an export carries its time: the first is the
        // request's.
        if let Some(entry) = time_ns.and_then(|time| self.exports.get_mut(&time)) {
            entry.requests = entry.requests.saturating_add(1);
            entry.first_ns = entry.first_ns.min(wall_ns);
            entry.last_ns = entry.last_ns.max(wall_ns);
        }
        self.answers.push(Answer { at, time_ns, reply });
    }

    /// The exports, by time.
    pub fn exports(&self) -> impl Iterator<Item = &Export> {
        self.exports.values()
    }

    /// The exports whose time is in `from..to`, in nanoseconds since the
    /// Unix epoch.
    pub fn exports_in(&self, from: u64, to: u64) -> impl Iterator<Item = &Export> {
        self.exports.range(from..to).map(|(_, export)| export)
    }

    /// The answers, in order.
    pub fn answers(&self) -> &[Answer] {
        &self.answers
    }

    /// The answers since `since` given `reply`.
    pub fn answered_since(&self, since: Instant, reply: Reply) -> usize {
        self.answers
            .iter()
            .filter(|a| a.at >= since && a.reply == reply)
            .count()
    }

    /// The time from `since` to the first accepted answer after it.
    pub fn accepted_after(&self, since: Instant) -> Option<Duration> {
        self.answers
            .iter()
            .find(|a| a.at >= since && a.accepted())
            .map(|a| a.at.saturating_duration_since(since))
    }

    /// The value of each series of the counter `name` whose attributes
    /// satisfy `keep`, in the last export with a time before `until` that
    /// carries it.
    fn counters_at(&self, name: &str, keep: Keep<'_>, until: u64) -> HashMap<Attributes, f64> {
        let mut values = HashMap::new();
        for export in self.exports.range(..until).map(|(_, e)| e) {
            for ((metric, attributes), value) in &export.counters {
                if metric == name && keep(attributes) {
                    values.insert(attributes.clone(), *value);
                }
            }
        }
        values
    }

    /// The rise of the counter `name`, over its series whose attributes
    /// satisfy `keep`, from the last export before `from` to the last one
    /// before `to`; a series that appears in between rises from 0. The
    /// server runs throughout: its counters do not start again.
    pub fn rise(
        &self,
        name: &str,
        keep: impl Fn(&[(String, String)]) -> bool,
        from: u64,
        to: u64,
    ) -> f64 {
        let before = self.counters_at(name, &keep, from);
        self.counters_at(name, &keep, to)
            .iter()
            .map(|(attributes, value)| {
                (value - before.get(attributes).copied().unwrap_or(0.0)).max(0.0)
            })
            .sum::<f64>()
            // An empty sum is -0.
            .max(0.0)
    }

    /// Every value of the gauge `name` whose attributes satisfy `keep`, in
    /// the exports with a time in `from..to`: export time, attributes,
    /// value.
    pub fn gauges(
        &self,
        name: &str,
        keep: impl Fn(&[(String, String)]) -> bool,
        from: u64,
        to: u64,
    ) -> Vec<GaugeValue> {
        let mut values = Vec::new();
        for export in self.exports_in(from, to) {
            for ((metric, attributes), value) in &export.gauges {
                if metric == name && keep(attributes) {
                    values.push((export.time_ns, attributes.clone(), *value));
                }
            }
        }
        values.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        values
    }
}

/// Whether `attributes` has `key` = `value`.
pub fn has(attributes: &[(String, String)], key: &str, value: &str) -> bool {
    attributes.iter().any(|(k, v)| k == key && v == value)
}

/// The value of `key` in `attributes`.
pub fn get<'a>(attributes: &'a [(String, String)], key: &str) -> Option<&'a str> {
    attributes
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(
        clippy::float_cmp,
        clippy::unwrap_used,
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking; the figures are exact"
    )]

    use super::*;
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, ResourceMetrics, ScopeMetrics, Sum,
    };

    pub(crate) fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_owned())),
            }),
            ..KeyValue::default()
        }
    }

    fn point(time: u64, attributes: &[(&str, &str)], value: f64) -> NumberDataPoint {
        NumberDataPoint {
            attributes: attributes.iter().map(|(k, v)| kv(k, v)).collect(),
            time_unix_nano: time,
            value: Some(number_data_point::Value::AsDouble(value)),
            ..NumberDataPoint::default()
        }
    }

    /// Points of a test: metric name, attributes, value.
    type Points<'a> = &'a [(&'a str, &'a [(&'a str, &'a str)], f64)];

    /// A request of export `time` with these sums and gauges.
    pub(crate) fn request(
        time: u64,
        sums: Points<'_>,
        gauges: Points<'_>,
    ) -> ExportMetricsServiceRequest {
        let mut metrics = Vec::new();
        for (name, attributes, value) in sums {
            metrics.push(Metric {
                name: (*name).to_owned(),
                data: Some(Data::Sum(Sum {
                    data_points: vec![point(time, attributes, *value)],
                    aggregation_temporality: 2,
                    is_monotonic: true,
                })),
                ..Metric::default()
            });
        }
        for (name, attributes, value) in gauges {
            metrics.push(Metric {
                name: (*name).to_owned(),
                data: Some(Data::Gauge(Gauge {
                    data_points: vec![point(time, attributes, *value)],
                })),
                ..Metric::default()
            });
        }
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

    #[test]
    fn history_rises_and_answers() {
        const RUNS: &str = "argus_self_query_runs_total";
        let at = Instant::now();
        let wall = SystemTime::UNIX_EPOCH;
        let mut history = History::default();
        let ok = &[("query", "a"), ("outcome", "ok")][..];
        let timeout = &[("query", "a"), ("outcome", "timeout")][..];
        // Off: nothing kept.
        history.record(
            &request(10, &[(RUNS, ok, 1.0)], &[]),
            Reply::Status(200),
            at,
            wall,
        );
        assert_eq!(history.exports().count(), 0);
        history.enable();
        history.record(
            &request(10, &[(RUNS, ok, 5.0)], &[]),
            Reply::Status(429),
            at,
            wall,
        );
        history.record(
            &request(10, &[(RUNS, ok, 5.0)], &[]),
            Reply::Status(200),
            at,
            wall,
        );
        history.record(
            &request(
                20,
                &[(RUNS, ok, 5.0), (RUNS, timeout, 2.0)],
                &[(LAST_DURATION, &[("query", "a")], 1.1)],
            ),
            Reply::Hang,
            at,
            wall,
        );
        history.record(
            &request(
                30,
                &[(RUNS, ok, 7.0), (RUNS, timeout, 3.0)],
                &[("argus_fault_x_v", &[], 4.0)],
            ),
            Reply::RateLimit(0),
            at,
            wall,
        );
        let exports: Vec<&Export> = history.exports().collect();
        assert_eq!(exports.len(), 3);
        assert_eq!(exports[0].requests, 2);
        assert_eq!(exports[1].series.len(), 3);
        // From before export 20 to before 31: ok 5 -> 7, timeout 0 -> 3.
        assert_eq!(history.rise(RUNS, |a| has(a, "outcome", "ok"), 20, 31), 2.0);
        assert_eq!(
            history.rise(RUNS, |a| has(a, "outcome", "timeout"), 20, 31),
            3.0
        );
        assert_eq!(history.rise(RUNS, |_| true, 0, 25), 7.0);
        assert_eq!(
            history.gauges(LAST_DURATION, |a| has(a, "query", "a"), 0, 100),
            [(20, vec![("query".to_owned(), "a".to_owned())], 1.1)]
        );
        assert_eq!(history.gauges("argus_fault_x_v", |_| true, 0, 30), []);
        assert_eq!(history.answered_since(at, Reply::Status(429)), 1);
        assert_eq!(history.answers().iter().filter(|a| a.accepted()).count(), 2);
        assert_eq!(history.accepted_after(at), Some(Duration::ZERO));
        assert!(
            !Answer {
                at,
                time_ns: None,
                reply: Reply::Refuse(Duration::ZERO)
            }
            .accepted()
        );
        assert!(
            Answer {
                at,
                time_ns: None,
                reply: Reply::Delay(Duration::ZERO, 204)
            }
            .accepted()
        );
    }
}
