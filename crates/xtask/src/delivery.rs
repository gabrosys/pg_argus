//! What the delivery check of design section 13.5 reads, export by export:
//! the series received that `argus_self_series` counts, that gauge, and
//! `argus_self_export_dropped_points_total`.
//!
//! Every data point of one export carries the export time (section 9.5), so
//! the export time tells the exports apart. The [`Ledger`] keeps a rolling
//! state, not the history of the exports: the series of the export being
//! received and of the one before it, to name the series that an export
//! misses, and a few numbers per export.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash as _, Hasher as _};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    Metric, NumberDataPoint, metric::Data, number_data_point,
};

use crate::measure::selfmetrics::{RUNS, SKIPS};

/// The gauge of the series in the snapshot (design section 10.1).
pub const SNAPSHOT_SERIES: &str = "argus_self_series";

/// The counter of the points that an export did not deliver (section 10.1).
pub const DROPPED: &str = "argus_self_export_dropped_points_total";

/// The built-ins of design section 6.10 that the launcher computes ("Runs
/// in: launcher"), after `pg_argus.metric_prefix`.
const LAUNCHER_BUILTINS: [&str; 7] = [
    "_collector_up",
    "_collector_postgres_version",
    "_collector_collections_total",
    "_collector_collection_errors_total",
    "_collector_last_collection_error",
    "_collector_collection_duration_seconds",
    "_last_error",
];

/// Whether a series of the metric `name` is one that `argus_self_series`
/// counts, with `prefix` the `pg_argus.metric_prefix` of the server.
///
/// That gauge counts the series of the snapshot entries, one per (query,
/// database) (design sections 6.9 and 10.1). The self-metrics of section
/// 10.1, `argus_self_*` and the exporter's `otel.*`, and the built-ins that
/// the launcher computes (section 6.10) are not such entries. The built-ins
/// that run as SQL are.
pub fn counted(name: &str, prefix: &str) -> bool {
    if name.starts_with("argus_self_") || name.starts_with("otel.") {
        return false;
    }
    !name
        .strip_prefix(prefix)
        .is_some_and(|rest| LAUNCHER_BUILTINS.contains(&rest))
}

/// One data point of a request: of a gauge, a sum or a histogram, which is
/// what pg_argus sends.
#[derive(Clone, Copy, Debug)]
pub struct Point<'a> {
    /// Its metric.
    pub metric: &'a Metric,
    /// The attributes of its resource, sorted.
    pub resource: &'a [(String, String)],
    /// Its attributes.
    pub attributes: &'a [KeyValue],
    /// Its time: the export time.
    pub time_ns: u64,
    /// The point, for a gauge or a sum.
    pub number: Option<&'a NumberDataPoint>,
}

/// Calls `each` with every point of `request`.
pub fn points(request: &ExportMetricsServiceRequest, mut each: impl FnMut(Point<'_>)) {
    for resource_metrics in &request.resource_metrics {
        let resource = resource_metrics
            .resource
            .as_ref()
            .map(|r| string_pairs(&r.attributes))
            .unwrap_or_default();
        for scope in &resource_metrics.scope_metrics {
            for metric in &scope.metrics {
                let numbers: &[NumberDataPoint] = match &metric.data {
                    Some(Data::Gauge(gauge)) => &gauge.data_points,
                    Some(Data::Sum(sum)) => &sum.data_points,
                    Some(Data::Histogram(histogram)) => {
                        for point in &histogram.data_points {
                            each(Point {
                                metric,
                                resource: &resource,
                                attributes: &point.attributes,
                                time_ns: point.time_unix_nano,
                                number: None,
                            });
                        }
                        &[]
                    }
                    _ => &[],
                };
                for point in numbers {
                    each(Point {
                        metric,
                        resource: &resource,
                        attributes: &point.attributes,
                        time_ns: point.time_unix_nano,
                        number: Some(point),
                    });
                }
            }
        }
    }
}

/// Attributes as sorted pairs; a value that is not a string in its `Debug`
/// form.
pub fn string_pairs(attributes: &[KeyValue]) -> Vec<(String, String)> {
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

/// The value of a gauge or sum point.
pub fn number(point: &NumberDataPoint) -> Option<f64> {
    match point.value? {
        number_data_point::Value::AsDouble(v) => Some(v),
        number_data_point::Value::AsInt(v) => Some(v as f64),
    }
}

/// The identity of a series, as a hash.
pub fn identity(name: &str, resource: &[(String, String)], attributes: &[(String, String)]) -> u64 {
    let mut hasher = DefaultHasher::new();
    (name, resource, attributes).hash(&mut hasher);
    hasher.finish()
}

/// [`DROPPED`] in an export: the start time of the counter and its value.
pub type Dropped = Option<(u64, f64)>;

/// The rise of [`DROPPED`] from the export `from` to the export `to`. A
/// counter with another start time belongs to another process, a launcher
/// or server started since, and counts nothing of `from`.
pub fn dropped_rise(from: Dropped, to: Dropped) -> f64 {
    match (from, to) {
        (_, None) => 0.0,
        (None, Some((_, value))) => value.max(0.0),
        (Some((start, before)), Some((again, value))) if start == again => {
            (value - before).max(0.0)
        }
        (Some(_), Some(_)) => 0.0,
    }
}

/// One export, as the delivery check reads it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Count {
    /// The export time, in nanoseconds since the Unix epoch.
    pub time_ns: u64,
    /// The series received that `argus_self_series` counts ([`counted`]).
    pub received: u64,
    /// `argus_self_series` of the export.
    pub expected: Option<f64>,
    /// [`DROPPED`] of the export.
    pub dropped: Dropped,
    /// When fewer series came than `argus_self_series`: the series of the
    /// export before that this one lacks, by name and attributes, at most
    /// [`MISSING_SHOWN`].
    pub missing: Vec<String>,
    /// The entries stopped as of this export ([`Ledger`]), as `(query,
    /// database)`, sorted.
    pub stopped: Vec<(String, String)>,
}

/// The skip reasons after which an entry stops being exported (design
/// section 6.9, the row "`skipped` because no worker slot was free in time,
/// or because the role is a superuser"). The others leave the entry as it
/// is: `in_progress` and `run_budget` by the row "No change", and
/// `export_pending` and `empty_window`, which are skips of event queries
/// (section 6.8) that the table of 6.9 does not name.
const STOPPING_SKIPS: [&str; 2] = ["no_slot", "superuser"];

/// What a rise of a run or skip counter of an entry means for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    /// A run that ended `ok`: the entry is exported (6.9, row `ok`).
    Ok,
    /// A run that did not end `ok`, or a skip of [`STOPPING_SKIPS`]: the
    /// entry stops being exported (6.9, rows `capped`, `error`, `timeout`,
    /// `denied` and the first `skipped` row).
    Stop,
    /// Another skip: no change.
    Keep,
}

impl Event {
    fn of(metric: &str, label: &str) -> Self {
        match (metric, label) {
            (RUNS, "ok") => Self::Ok,
            (RUNS, _) => Self::Stop,
            (_, reason) if STOPPING_SKIPS.contains(&reason) => Self::Stop,
            _ => Self::Keep,
        }
    }
}

/// An entry, by query and database.
type Entry = (String, String);

/// A run or skip counter of an entry: the counter, and its outcome or
/// reason.
type Counter = (&'static str, String);

/// What the ledger knows of an entry.
#[derive(Clone, Debug, Default)]
struct EntryState {
    /// The start time and value of each counter, in the last export that
    /// carried it.
    counters: HashMap<Counter, (u64, f64)>,
    /// Whether its latest event stopped it.
    stopped: bool,
}

/// The missing series that a [`Count`] names at most.
pub const MISSING_SHOWN: usize = 10;

/// The export being received.
#[derive(Debug, Default)]
struct Open {
    time_ns: u64,
    series: HashMap<u64, String>,
    expected: Option<f64>,
    dropped: Dropped,
    /// The run and skip counters of the export: entry, counter, start time
    /// and value.
    counters: Vec<(Entry, Counter, u64, f64)>,
}

/// The rolling state of the delivery check, fed with every request that the
/// receiver accepts.
#[derive(Debug)]
pub struct Ledger {
    prefix: String,
    open: Option<Open>,
    /// The series of the export before the open one, by identity.
    previous: HashMap<u64, String>,
    counts: Vec<Count>,
    /// The entries seen in the run and skip counters.
    entries: HashMap<Entry, EntryState>,
    /// Points of an export older than the open one: late retries.
    late: u64,
}

impl Ledger {
    /// An empty ledger for a server whose `pg_argus.metric_prefix` is
    /// `prefix`.
    pub fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_owned(),
            open: None,
            previous: HashMap::new(),
            counts: Vec::new(),
            entries: HashMap::new(),
            late: 0,
        }
    }

    /// Adds the points of `request`.
    pub fn record(&mut self, request: &ExportMetricsServiceRequest) {
        points(request, |point| self.point(point));
    }

    fn point(&mut self, point: Point<'_>) {
        let time = point.time_ns;
        match &self.open {
            Some(open) if time < open.time_ns => {
                self.late = self.late.saturating_add(1);
                return;
            }
            Some(open) if time == open.time_ns => {}
            _ => {
                if let Some(done) = self.open.take() {
                    self.counts
                        .push(count(&done, &self.previous, &mut self.entries));
                    self.previous = done.series;
                }
                self.open = Some(Open {
                    time_ns: time,
                    ..Open::default()
                });
            }
        }
        let Some(open) = self.open.as_mut() else {
            return;
        };
        let name = point.metric.name.as_str();
        if counted(name, &self.prefix) {
            let pairs = string_pairs(point.attributes);
            open.series
                .entry(identity(name, point.resource, &pairs))
                .or_insert_with(|| format!("{name} {pairs:?}"));
        } else if name == SNAPSHOT_SERIES {
            open.expected = point.number.and_then(number);
        } else if name == DROPPED {
            open.dropped = point
                .number
                .and_then(|p| Some((p.start_time_unix_nano, number(p)?)));
        } else if let Some((metric, key)) = [(RUNS, "outcome"), (SKIPS, "reason")]
            .into_iter()
            .find(|(metric, _)| *metric == name)
        {
            let pairs = string_pairs(point.attributes);
            let get = |wanted: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| k == wanted)
                    .map(|(_, v)| v.clone())
            };
            if let (Some(query), Some(database), Some(label), Some(p)) =
                (get("query"), get("database"), get(key), point.number)
                && let Some(value) = number(p)
            {
                open.counters.push((
                    (query, database),
                    (metric, label),
                    p.start_time_unix_nano,
                    value,
                ));
            }
        }
    }

    /// Every export so far, the one being received last.
    pub fn counts(&self) -> Vec<Count> {
        let mut counts = self.counts.clone();
        if let Some(open) = &self.open {
            let mut entries = self.entries.clone();
            counts.push(count(open, &self.previous, &mut entries));
        }
        counts
    }

    /// Points of an export older than the one being received.
    pub fn late(&self) -> u64 {
        self.late
    }
}

/// Applies the run and skip counters of `open` to `entries`: an entry whose
/// counter of a stopping event rose in this export is stopped, one whose
/// `ok` counter alone rose is not, and the others stay as they were. A
/// counter with another start time than before belongs to a new process and
/// rises from 0.
fn apply(open: &Open, entries: &mut HashMap<Entry, EntryState>) {
    let mut rose: HashMap<&Entry, (bool, bool)> = HashMap::new();
    for (entry, counter, start, value) in &open.counters {
        let state = entries.entry(entry.clone()).or_default();
        let before = state
            .counters
            .insert(counter.clone(), (*start, *value))
            .filter(|(was, _)| was == start)
            .map_or(0.0, |(_, v)| v);
        if *value > before {
            let (ok, stop) = rose.entry(entry).or_insert((false, false));
            match Event::of(counter.0, &counter.1) {
                Event::Ok => *ok = true,
                Event::Stop => *stop = true,
                Event::Keep => {}
            }
        }
    }
    for (entry, (ok, stop)) in rose {
        if let Some(state) = entries.get_mut(entry) {
            if stop {
                state.stopped = true;
            } else if ok {
                state.stopped = false;
            }
        }
    }
}

/// The count of `open`, whose export follows the one of `previous`, after
/// its counters are applied to `entries`.
fn count(
    open: &Open,
    previous: &HashMap<u64, String>,
    entries: &mut HashMap<Entry, EntryState>,
) -> Count {
    apply(open, entries);
    let mut stopped: Vec<Entry> = entries
        .iter()
        .filter(|(_, state)| state.stopped)
        .map(|(entry, _)| entry.clone())
        .collect();
    stopped.sort();
    let received = u64::try_from(open.series.len()).unwrap_or(u64::MAX);
    let short = open
        .expected
        .is_some_and(|expected| (received as f64) < expected);
    let mut missing: Vec<String> = if short {
        previous
            .iter()
            .filter(|(id, _)| !open.series.contains_key(id))
            .map(|(_, name)| name.clone())
            .collect()
    } else {
        Vec::new()
    };
    missing.sort();
    missing.truncate(MISSING_SHOWN);
    Count {
        time_ns: open.time_ns,
        received,
        expected: open.expected,
        dropped: open.dropped,
        missing,
        stopped,
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        clippy::float_cmp,
        reason = "a test reports a failure by panicking; the figures are exact"
    )]

    use super::*;
    use crate::faults::history::tests::request;

    #[test]
    fn counted_series() {
        // Query series and the built-ins that run as SQL.
        for name in [
            "argus_pg_settings_setting",
            "argus_collector_lo_pages",
            "argus_collector_pg_wal",
            "argus_backends_total",
        ] {
            assert!(counted(name, "argus"), "{name}");
        }
        // Self-metrics and the built-ins of the launcher.
        for name in [
            "argus_self_series",
            "argus_self_export_dropped_points_total",
            "otel.sdk.exporter.metric_data_point.exported",
            "otel.sdk.exporter.operation.duration",
            "argus_collector_up",
            "argus_collector_postgres_version",
            "argus_collector_collections_total",
            "argus_collector_collection_errors_total",
            "argus_collector_last_collection_error",
            "argus_collector_collection_duration_seconds",
            "argus_last_error",
        ] {
            assert!(!counted(name, "argus"), "{name}");
        }
        // The prefix is the server's: with `cnpg`, the built-ins of the
        // launcher are `cnpg_*`, and an `argus_collector_up` is a query's.
        assert!(!counted("cnpg_collector_up", "cnpg"));
        assert!(!counted("cnpg_last_error", "cnpg"));
        assert!(counted("argus_collector_up", "cnpg"));
        assert!(!counted("argus_self_series", "cnpg"));
    }

    #[test]
    fn dropped_rises() {
        assert_eq!(dropped_rise(Some((1, 3.0)), Some((1, 5.0))), 2.0);
        assert_eq!(dropped_rise(Some((1, 3.0)), Some((1, 3.0))), 0.0);
        // Another start: another process.
        assert_eq!(dropped_rise(Some((1, 3.0)), Some((2, 5.0))), 0.0);
        assert_eq!(dropped_rise(None, Some((2, 5.0))), 5.0);
        assert_eq!(dropped_rise(Some((1, 3.0)), None), 0.0);
    }

    #[test]
    fn ledger_counts_each_export() {
        let a = &[("datname", "a")][..];
        let b = &[("datname", "b")][..];
        let mut ledger = Ledger::new("argus");
        // Export 10 in two requests: 2 series counted, the built-in and the
        // self-metrics not.
        ledger.record(&request(
            10,
            &[(DROPPED, &[], 0.0)],
            &[("argus_q_v", a, 1.0), (SNAPSHOT_SERIES, &[], 2.0)],
        ));
        ledger.record(&request(
            10,
            &[],
            &[("argus_q_v", b, 1.0), ("argus_collector_up", &[], 1.0)],
        ));
        // Export 20 lacks series b.
        ledger.record(&request(
            20,
            &[(DROPPED, &[], 1.0)],
            &[("argus_q_v", a, 1.0), (SNAPSHOT_SERIES, &[], 2.0)],
        ));
        // A late retry of export 10.
        ledger.record(&request(10, &[], &[("argus_q_v", a, 1.0)]));
        let counts = ledger.counts();
        assert_eq!(counts.len(), 2);
        assert_eq!(
            (counts[0].time_ns, counts[0].received, counts[0].expected),
            (10, 2, Some(2.0))
        );
        assert!(counts[0].missing.is_empty());
        assert_eq!(counts[0].dropped.map(|(_, v)| v), Some(0.0));
        assert_eq!(
            (counts[1].time_ns, counts[1].received, counts[1].expected),
            (20, 1, Some(2.0))
        );
        assert_eq!(counts[1].missing, [r#"argus_q_v [("datname", "b")]"#]);
        assert_eq!(ledger.late(), 1);
    }
}
