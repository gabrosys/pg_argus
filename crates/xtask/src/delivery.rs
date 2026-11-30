//! What the delivery check of design section 13.5 reads, export by export:
//! the series received that `argus_self_series` counts, that gauge, and
//! `argus_self_export_dropped_points_total`.
//!
//! Every data point of one export carries the export time (section 9.5), so
//! the export time tells the exports apart. The [`Ledger`] keeps a rolling
//! state, not the history of the exports: the series of the export being
//! received and of the one before it, to name the series that an export
//! misses, and a few numbers per export.
//!
//! # Stopped entries
//!
//! An entry is a (query, database) pair of the run and skip counters. It
//! stops being exported (section 6.9) when a run that does not end `ok`, or
//! a skip of [`STOPPING_SKIPS`], follows an `ok` run of the same launcher:
//! the export that carries the stopping rise also carries the entry's `ok`
//! counter above 0. Each counter series has a start time of its own, its
//! first observation (section 6.4), so the `ok` counter's start cannot be
//! matched with the stopping counter's; a launcher started since exports
//! no `ok` counter of the entry until its first `ok` run. An entry without
//! such a run holds no samples, and nothing of it can be missing. Its next
//! `ok` run exports it again.
//!
//! An entry that pg_argus deletes (section 6.9, a query or database no
//! longer planned) loses its run and skip counters with its snapshot entry,
//! and `argus_self_series` no longer counts it. The ledger forgets an entry
//! that an export carries no counter of, so a deleted entry excuses nothing.
//!
//! A stopped entry excuses at most the series that it carried in the last
//! export where it was exported. A series belongs to the query whose
//! metric it is: the metric names of each query come from the query files
//! that the harness configures ([`query_metrics`]), and a metric of no
//! configured query (the faults' own queries) belongs to the query seen in
//! the counters whose `<prefix>_<query>_` is its longest prefix. A query
//! that runs in more than one database is split by the series' `datname`
//! attribute, which the queries of every database carry (CNPG's
//! `pg_extensions` and the built-in `collector` take it from
//! `current_database()`). The mapping is an approximation where it cannot
//! be exact, always towards a larger bound: a metric that two queries
//! define counts for both, and a series of such a query without `datname`
//! counts for each of its databases.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash as _, Hasher as _};

use argus_core::definition::{CompileOptions, compile, parse_file};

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

/// The query file of the SQL built-ins of pg_argus (design section 6.10),
/// which every server runs besides the configured files.
pub const BUILTIN_QUERIES: &str = include_str!("../../pg_argus/src/builtin.yaml");

/// The query keys of each metric name that the query files `files` define,
/// for a server whose `pg_argus.metric_prefix` is `prefix`. A file that
/// does not parse, and a query that does not compile, define none.
pub fn query_metrics(prefix: &str, files: &[&[u8]]) -> HashMap<String, Vec<String>> {
    let options = CompileOptions {
        prefix: prefix.to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: usize::MAX,
    };
    let mut metrics: HashMap<String, Vec<String>> = HashMap::new();
    for file in files {
        let Ok(parsed) = parse_file(file) else {
            continue;
        };
        for (key, query) in &parsed.queries {
            let Ok(compiled) = compile(key, query, &options) else {
                continue;
            };
            for metric in compiled.metrics {
                let keys = metrics.entry(metric.name).or_default();
                if !keys.contains(key) {
                    keys.push(key.clone());
                }
            }
        }
    }
    metrics
}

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
    /// The series that the stopped entries carried in the last export where
    /// they were exported: the most that they can make this export miss.
    pub stopped_series: u64,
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
    /// A run that ended `capped`, `error`, `timeout` or `denied`, or a skip
    /// of [`STOPPING_SKIPS`]: the entry stops being exported (6.9, rows
    /// `capped`, `error`, `timeout`, `denied` and the first `skipped` row).
    Stop,
    /// Another skip, and the run outcome `skipped`, whose skip counter
    /// gives the reason that decides: no change.
    Keep,
}

impl Event {
    fn of(metric: &str, label: &str) -> Self {
        match (metric, label) {
            (RUNS, "ok") => Self::Ok,
            (RUNS, "skipped") => Self::Keep,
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
    /// Its series in the last export where it was exported.
    series: u64,
}

/// The missing series that a [`Count`] names at most.
pub const MISSING_SHOWN: usize = 10;

/// The export being received.
#[derive(Debug, Default)]
struct Open {
    time_ns: u64,
    series: HashMap<u64, String>,
    /// The metric name and `datname` attribute of each of `series`.
    owners: Vec<(String, Option<String>)>,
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
    /// The query keys of each metric name, from the query files.
    metrics: HashMap<String, Vec<String>>,
    /// The distinct series received that `argus_self_series` counts.
    distinct: HashSet<u64>,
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
            metrics: HashMap::new(),
            distinct: HashSet::new(),
        }
    }

    /// Sets the query keys of each metric name ([`query_metrics`]), which
    /// map the series to the entries.
    pub fn set_query_metrics(&mut self, metrics: HashMap<String, Vec<String>>) {
        self.metrics = metrics;
    }

    /// The distinct series received so far that `argus_self_series` counts.
    pub fn distinct_series(&self) -> u64 {
        u64::try_from(self.distinct.len()).unwrap_or(u64::MAX)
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
                    let owners = Owners {
                        prefix: &self.prefix,
                        metrics: &self.metrics,
                    };
                    self.counts
                        .push(count(&done, &self.previous, &mut self.entries, &owners));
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
            let id = identity(name, point.resource, &pairs);
            self.distinct.insert(id);
            if let std::collections::hash_map::Entry::Vacant(vacant) = open.series.entry(id) {
                vacant.insert(format!("{name} {pairs:?}"));
                let datname = pairs
                    .iter()
                    .find(|(k, _)| k == "datname")
                    .map(|(_, v)| v.clone());
                open.owners.push((name.to_owned(), datname));
            }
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
            let owners = Owners {
                prefix: &self.prefix,
                metrics: &self.metrics,
            };
            counts.push(count(open, &self.previous, &mut entries, &owners));
        }
        counts
    }

    /// Points of an export older than the one being received.
    pub fn late(&self) -> u64 {
        self.late
    }

    /// The time of the export being received, the latest.
    pub fn latest_time(&self) -> Option<u64> {
        self.open.as_ref().map(|open| open.time_ns)
    }
}

/// Applies the run and skip counters of `open` to `entries`: an entry whose
/// counter of a stopping event rose in this export is stopped when this
/// export carries its `ok` counter above 0 (see the module documentation),
/// one whose `ok` counter alone rose is not, and the others stay as they
/// were. A counter with another start time than before belongs to a new
/// process and rises from 0. An entry that this export carries no counter
/// of is forgotten (see the module documentation).
fn apply(open: &Open, entries: &mut HashMap<Entry, EntryState>) {
    let carried: HashSet<&Entry> = open.counters.iter().map(|(entry, ..)| entry).collect();
    entries.retain(|entry, _| carried.contains(entry));
    // Per entry: whether its `ok` counter rose, whether a stopping counter
    // rose, and whether this export has its `ok` counter above 0.
    let mut rose: HashMap<&Entry, (bool, bool, bool)> = HashMap::new();
    for (entry, counter, start, value) in &open.counters {
        let state = entries.entry(entry.clone()).or_default();
        let before = state
            .counters
            .insert(counter.clone(), (*start, *value))
            .filter(|(was, _)| was == start)
            .map_or(0.0, |(_, v)| v);
        let event = Event::of(counter.0, &counter.1);
        let (ok, stop, held) = rose.entry(entry).or_default();
        if event == Event::Ok && *value > 0.0 {
            *held = true;
        }
        if *value > before {
            match event {
                Event::Ok => *ok = true,
                Event::Stop => *stop = true,
                Event::Keep => {}
            }
        }
    }
    for (entry, (ok, stop, held)) in rose {
        if let Some(state) = entries.get_mut(entry) {
            if stop && held {
                state.stopped = true;
            } else if ok {
                state.stopped = false;
            }
        }
    }
}

/// What maps a series to its entries.
#[derive(Clone, Copy, Debug)]
struct Owners<'a> {
    prefix: &'a str,
    metrics: &'a HashMap<String, Vec<String>>,
}

impl Owners<'_> {
    /// The queries of the metric `name`: those of the query files, else the
    /// query of `queries` whose `<prefix>_<query>_` is its longest prefix.
    fn of<'q>(&self, name: &str, queries: &[&'q str]) -> Vec<&'q str> {
        if let Some(keys) = self.metrics.get(name) {
            return queries
                .iter()
                .copied()
                .filter(|q| keys.iter().any(|k| k == q))
                .collect();
        }
        queries
            .iter()
            .copied()
            .filter(|q| {
                name.strip_prefix(self.prefix)
                    .and_then(|rest| rest.strip_prefix('_'))
                    .and_then(|rest| rest.strip_prefix(q))
                    .is_some_and(|rest| rest.starts_with('_'))
            })
            .max_by_key(|q| q.len())
            .into_iter()
            .collect()
    }
}

/// Records the series of `open` in each entry that is exported: see the
/// module documentation.
fn record_series(open: &Open, entries: &mut HashMap<Entry, EntryState>, owners: &Owners<'_>) {
    let mut databases: HashMap<&str, usize> = HashMap::new();
    for (query, _) in entries.keys() {
        let n = databases.entry(query.as_str()).or_default();
        *n = n.saturating_add(1);
    }
    let queries: Vec<&str> = databases.keys().copied().collect();
    // Series per query and `datname`.
    let mut by_query: HashMap<(&str, Option<&str>), u64> = HashMap::new();
    for (name, datname) in &open.owners {
        for query in owners.of(name, &queries) {
            let n = by_query.entry((query, datname.as_deref())).or_default();
            *n = n.saturating_add(1);
        }
    }
    let mut carried: Vec<(Entry, u64)> = Vec::new();
    for ((query, database), state) in entries.iter() {
        if state.stopped {
            continue;
        }
        let split = databases.get(query.as_str()).is_some_and(|n| *n > 1);
        let series = by_query
            .iter()
            .filter(|((q, datname), _)| {
                *q == query.as_str() && (!split || datname.is_none_or(|d| d == database.as_str()))
            })
            .fold(0_u64, |sum, (_, n)| sum.saturating_add(*n));
        carried.push(((query.clone(), database.clone()), series));
    }
    for (entry, series) in carried {
        if let Some(state) = entries.get_mut(&entry) {
            state.series = series;
        }
    }
}

/// The count of `open`, whose export follows the one of `previous`, after
/// its counters are applied to `entries` and its series recorded in those
/// exported.
fn count(
    open: &Open,
    previous: &HashMap<u64, String>,
    entries: &mut HashMap<Entry, EntryState>,
    owners: &Owners<'_>,
) -> Count {
    apply(open, entries);
    record_series(open, entries, owners);
    let mut stopped: Vec<Entry> = Vec::new();
    let mut stopped_series = 0_u64;
    for (entry, state) in entries.iter().filter(|(_, state)| state.stopped) {
        stopped.push(entry.clone());
        stopped_series = stopped_series.saturating_add(state.series);
    }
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
        stopped_series,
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
        assert_eq!(ledger.distinct_series(), 2);
    }

    const POSTGRES: &str = "postgres";

    fn run(
        query: &'static str,
        database: &'static str,
        outcome: &'static str,
    ) -> Vec<(&'static str, &'static str)> {
        vec![
            ("query", query),
            ("database", database),
            ("outcome", outcome),
        ]
    }

    #[test]
    fn stopped_only_after_an_ok_run() {
        let (err_q, ok_r, ok_s) = (
            run("q", POSTGRES, "error"),
            run("r", POSTGRES, "ok"),
            run("s", POSTGRES, "ok"),
        );
        let (err_r, skipped_s) = (run("r", POSTGRES, "error"), run("s", POSTGRES, "skipped"));
        let busy_s = [
            ("query", "s"),
            ("database", POSTGRES),
            ("reason", "in_progress"),
        ];
        let (one, two) = (&[("x", "1")][..], &[("x", "2")][..]);
        let mut ledger = Ledger::new("argus");
        // Export 10: q has only failed, r and s ran ok; r has two series.
        ledger.record(&request(
            10,
            &[
                (RUNS, err_q.as_slice(), 1.0),
                (RUNS, ok_r.as_slice(), 1.0),
                (RUNS, ok_s.as_slice(), 1.0),
            ],
            &[
                ("argus_r_v", one, 1.0),
                ("argus_r_v", two, 1.0),
                ("argus_s_v", one, 1.0),
                (SNAPSHOT_SERIES, &[], 3.0),
            ],
        ));
        // Export 20: q fails again, r fails, s is skipped while in progress.
        ledger.record(&request(
            20,
            &[
                (RUNS, err_q.as_slice(), 2.0),
                (RUNS, ok_r.as_slice(), 1.0),
                (RUNS, err_r.as_slice(), 1.0),
                (RUNS, ok_s.as_slice(), 1.0),
                (RUNS, skipped_s.as_slice(), 1.0),
                (SKIPS, busy_s.as_slice(), 1.0),
            ],
            &[("argus_s_v", one, 1.0), (SNAPSHOT_SERIES, &[], 3.0)],
        ));
        let counts = ledger.counts();
        // q never held samples, s is not stopped by a skip in progress: only
        // r, which carried two series in export 10.
        assert_eq!(counts[1].stopped, [("r".to_owned(), POSTGRES.to_owned())]);
        assert_eq!(counts[1].stopped_series, 2);
        assert!(counts[0].stopped.is_empty());
    }

    /// `request`, with the start time of the run counter of `outcome` set
    /// to `start`.
    fn started(
        mut request: ExportMetricsServiceRequest,
        outcome: &str,
        start: u64,
    ) -> ExportMetricsServiceRequest {
        for scope in request
            .resource_metrics
            .iter_mut()
            .flat_map(|r| r.scope_metrics.iter_mut())
        {
            for metric in &mut scope.metrics {
                if let Some(Data::Sum(sum)) = &mut metric.data {
                    for point in &mut sum.data_points {
                        if string_pairs(&point.attributes)
                            .contains(&("outcome".to_owned(), outcome.to_owned()))
                        {
                            point.start_time_unix_nano = start;
                        }
                    }
                }
            }
        }
        request
    }

    #[test]
    fn stopped_with_counters_of_their_own_start() {
        // Each counter series starts at its first observation (design
        // section 6.4): the ok counter at 10, the error counter at 20.
        let (ok, err) = (run("r", POSTGRES, "ok"), run("r", POSTGRES, "error"));
        let one = &[("x", "1")][..];
        let mut ledger = Ledger::new("argus");
        ledger.record(&started(
            request(
                10,
                &[(RUNS, ok.as_slice(), 1.0)],
                &[("argus_r_v", one, 1.0)],
            ),
            "ok",
            10,
        ));
        let second = request(
            20,
            &[(RUNS, ok.as_slice(), 1.0), (RUNS, err.as_slice(), 1.0)],
            &[],
        );
        ledger.record(&started(started(second, "ok", 10), "error", 20));
        let counts = ledger.counts();
        assert_eq!(counts[1].stopped, [("r".to_owned(), POSTGRES.to_owned())]);
        assert_eq!(counts[1].stopped_series, 1);
    }

    #[test]
    fn deleted_entry_excuses_nothing() {
        let (ok_r, err_r, ok_s) = (
            run("r", POSTGRES, "ok"),
            run("r", POSTGRES, "error"),
            run("s", POSTGRES, "ok"),
        );
        let (one, two) = (&[("x", "1")][..], &[("x", "2")][..]);
        let mut ledger = Ledger::new("argus");
        // Export 10: r carries two series, s one.
        ledger.record(&request(
            10,
            &[(RUNS, ok_r.as_slice(), 1.0), (RUNS, ok_s.as_slice(), 1.0)],
            &[
                ("argus_r_v", one, 1.0),
                ("argus_r_v", two, 1.0),
                ("argus_s_v", one, 1.0),
                (SNAPSHOT_SERIES, &[], 3.0),
            ],
        ));
        // Export 20: r stops, its two series are excused.
        ledger.record(&request(
            20,
            &[
                (RUNS, ok_r.as_slice(), 1.0),
                (RUNS, err_r.as_slice(), 1.0),
                (RUNS, ok_s.as_slice(), 2.0),
            ],
            &[("argus_s_v", one, 1.0), (SNAPSHOT_SERIES, &[], 3.0)],
        ));
        // Export 30: r is deleted, so none of its counters is exported, and
        // the export is short by two series.
        ledger.record(&request(
            30,
            &[(RUNS, ok_s.as_slice(), 3.0)],
            &[("argus_s_v", one, 1.0), (SNAPSHOT_SERIES, &[], 3.0)],
        ));
        let counts = ledger.counts();
        assert_eq!(counts[1].stopped, [("r".to_owned(), POSTGRES.to_owned())]);
        assert_eq!(counts[1].stopped_series, 2);
        assert!(counts[2].stopped.is_empty(), "{:?}", counts[2]);
        assert_eq!(counts[2].stopped_series, 0);
        let checked = crate::compare::delivery(
            &counts[2..],
            &[(0, u64::MAX)],
            &otlp_receiver::Stats::default(),
            0,
        );
        assert_eq!(
            checked.verdict.result,
            crate::report::Outcome::Fail,
            "{checked:?}"
        );
    }

    #[test]
    fn skipped_run_keeps_the_entry() {
        // The run outcome `skipped` leaves the entry to its skip reason.
        assert_eq!(Event::of(RUNS, "skipped"), Event::Keep);
        assert_eq!(Event::of(SKIPS, "in_progress"), Event::Keep);
        assert_eq!(Event::of(SKIPS, "no_slot"), Event::Stop);
        assert_eq!(Event::of(RUNS, "timeout"), Event::Stop);
    }

    #[test]
    fn stopped_series_split_by_database() {
        let (ok_a, ok_b, err_b) = (
            run("p", "a", "ok"),
            run("p", "b", "ok"),
            run("p", "b", "timeout"),
        );
        let (a, b, b2) = (
            &[("datname", "a")][..],
            &[("datname", "b"), ("x", "1")][..],
            &[("datname", "b"), ("x", "2")][..],
        );
        let mut ledger = Ledger::new("argus");
        // A query of two databases: its series split by datname.
        ledger.set_query_metrics(query_metrics("argus", &[b"p:\n  query: \"SELECT 1\"\n  metrics:\n    - v:\n        usage: GAUGE\n        description: d\n"]));
        ledger.record(&request(
            10,
            &[(RUNS, ok_a.as_slice(), 1.0), (RUNS, ok_b.as_slice(), 1.0)],
            &[
                ("argus_p_v", a, 1.0),
                ("argus_p_v", b, 1.0),
                ("argus_p_v", b2, 1.0),
            ],
        ));
        ledger.record(&request(
            20,
            &[
                (RUNS, ok_a.as_slice(), 2.0),
                (RUNS, ok_b.as_slice(), 1.0),
                (RUNS, err_b.as_slice(), 1.0),
            ],
            &[("argus_p_v", a, 1.0)],
        ));
        let counts = ledger.counts();
        assert_eq!(counts[1].stopped, [("p".to_owned(), "b".to_owned())]);
        assert_eq!(counts[1].stopped_series, 2);
    }

    #[test]
    fn metrics_of_the_query_files() {
        let named = b"pg_stat_bgwriter_17:\n  name: pg_stat_bgwriter\n  query: \"SELECT 1 AS buffers_clean\"\n  metrics:\n    - buffers_clean:\n        usage: COUNTER\n        description: d\n";
        let metrics = query_metrics("argus", &[named, BUILTIN_QUERIES.as_bytes()]);
        assert_eq!(
            metrics.get("argus_pg_stat_bgwriter_buffers_clean"),
            Some(&vec!["pg_stat_bgwriter_17".to_owned()])
        );
        assert_eq!(
            metrics.get("argus_collector_lo_pages"),
            Some(&vec!["collector".to_owned()])
        );
        // A metric of no file: the longest query name that prefixes it.
        let owners = Owners {
            prefix: "argus",
            metrics: &metrics,
        };
        assert_eq!(
            owners.of(
                "argus_fault_swap_a_version",
                &["fault", "fault_swap_a", "fault_swap_b"]
            ),
            ["fault_swap_a"]
        );
        assert!(owners.of("argus_other_v", &["fault"]).is_empty());
    }
}
