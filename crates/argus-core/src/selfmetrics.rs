//! Self-metrics (design section 10.1) and the built-in metrics of the
//! launcher (section 6.10) as snapshot entries: one entry per set of
//! attribute names, since the series of an entry share its names.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::convert::LabelSet;
use crate::definition::{Kind, MetricDef};
use crate::result::{Dropped, RunResult, SampleValue, Series};
use crate::snapshot::{EntryKey, QueryDef};

/// A metric that the launcher computes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Desc {
    /// What the launcher calls it by, whatever the prefix.
    pub id: &'static str,
    /// The exported name.
    pub name: String,
    /// The instrument.
    pub kind: Kind,
    /// The attribute names, in order.
    pub labels: &'static [&'static str],
    /// The description.
    pub description: &'static str,
}

const fn d(
    id: &'static str,
    kind: Kind,
    labels: &'static [&'static str],
    description: &'static str,
) -> (&'static str, Kind, &'static [&'static str], &'static str) {
    (id, kind, labels, description)
}

const QD: &[&str] = &["query", "database"];
const OTEL: &[&str] = &[
    "otel.component.type",
    "otel.component.name",
    "server.address",
    "server.port",
];
const OTEL_ERROR: &[&str] = &[
    "error.type",
    "otel.component.type",
    "otel.component.name",
    "server.address",
    "server.port",
];
const OTEL_STATUS: &[&str] = &[
    "otel.component.type",
    "otel.component.name",
    "server.address",
    "server.port",
    "http.response.status_code",
];
const OTEL_ERROR_STATUS: &[&str] = &[
    "error.type",
    "otel.component.type",
    "otel.component.name",
    "server.address",
    "server.port",
    "http.response.status_code",
];

/// The self-metrics of phase 2, by name, which is also their id.
pub const SELF: &[(&str, Kind, &[&str], &str)] = &[
    d(
        "argus_self_check",
        Kind::Gauge,
        &["check"],
        "1 when the check fails",
    ),
    d(
        "argus_self_query_runs_total",
        Kind::Counter,
        &["query", "database", "outcome"],
        "Runs by outcome",
    ),
    d(
        "argus_self_query_skips_total",
        Kind::Counter,
        &["query", "database", "reason"],
        "Skipped runs by reason",
    ),
    d(
        "argus_self_query_last_duration_seconds",
        Kind::Gauge,
        QD,
        "Last run duration",
    ),
    d(
        "argus_self_query_last_success_timestamp_seconds",
        Kind::Gauge,
        QD,
        "Last ok run",
    ),
    d(
        "argus_self_query_capped_series",
        Kind::Gauge,
        QD,
        "Series a capped run would have produced",
    ),
    d(
        "argus_self_query_dropped_series_total",
        Kind::Counter,
        &["query", "database", "reason"],
        "Series dropped by reason",
    ),
    d(
        "argus_self_query_interval_seconds",
        Kind::Gauge,
        &["query"],
        "Effective interval",
    ),
    d(
        "argus_self_series",
        Kind::Gauge,
        &[],
        "Series in the snapshot",
    ),
    d(
        "argus_self_export_dropped_points_total",
        Kind::Counter,
        &[],
        "Points an export did not deliver",
    ),
    d(
        "argus_self_last_export_success_timestamp_seconds",
        Kind::Gauge,
        &[],
        "Last successful metric export",
    ),
    d(
        "argus_self_config_loads_total",
        Kind::Counter,
        &["source", "outcome"],
        "File loads",
    ),
    d(
        "argus_self_config_duplicate_queries_total",
        Kind::Counter,
        &["source"],
        "Duplicate query names",
    ),
    d(
        "argus_self_config_info",
        Kind::Gauge,
        &["generation", "hash"],
        "Always 1",
    ),
    d(
        "argus_self_exports_total",
        Kind::Counter,
        &["outcome"],
        "Metric export operations",
    ),
    d(
        "argus_self_collector_starts_total",
        Kind::Counter,
        &["outcome"],
        "Collector starts",
    ),
    d(
        "argus_self_collector_deadlines_total",
        Kind::Counter,
        &["phase"],
        "Collectors terminated at a deadline",
    ),
    d(
        "argus_self_collector_exits_total",
        Kind::Counter,
        &["code"],
        "Collector exits by code",
    ),
    d(
        "argus_self_text_replaced_total",
        Kind::Counter,
        &["signal"],
        "Values with invalid UTF-8 replaced",
    ),
    d(
        "otel.sdk.exporter.metric_data_point.exported",
        Kind::Counter,
        OTEL,
        "Points sent",
    ),
    d(
        "otel.sdk.exporter.metric_data_point.exported:error",
        Kind::Counter,
        OTEL_ERROR,
        "Points sent",
    ),
    d(
        "otel.sdk.exporter.log.exported",
        Kind::Counter,
        OTEL,
        "Log records sent",
    ),
    d(
        "otel.sdk.exporter.log.exported:error",
        Kind::Counter,
        OTEL_ERROR,
        "Log records sent",
    ),
    d(
        "otel.sdk.exporter.operation.duration",
        Kind::Histogram,
        OTEL_STATUS,
        "Export duration",
    ),
    d(
        "otel.sdk.exporter.operation.duration:error",
        Kind::Histogram,
        OTEL_ERROR_STATUS,
        "Export duration",
    ),
    d(
        "otel.sdk.exporter.operation.duration:error_no_status",
        Kind::Histogram,
        OTEL_ERROR,
        "Export duration",
    ),
];

/// The launcher's built-ins of design section 6.10, after `<prefix>_`.
pub const BUILTIN: &[(&str, Kind, &[&str], &str)] = &[
    d(
        "collector_up",
        Kind::Gauge,
        &["cluster"],
        "1 if PostgreSQL is up, 0 otherwise.",
    ),
    d(
        "collector_postgres_version",
        Kind::Gauge,
        &["full", "cluster"],
        "Postgres version",
    ),
    d(
        "collector_collections_total",
        Kind::Counter,
        &[],
        "Total number of times PostgreSQL was accessed for metrics.",
    ),
    d(
        "collector_collection_errors_total",
        Kind::Counter,
        &["collector"],
        "Total errors occurred accessing PostgreSQL for metrics.",
    ),
    d(
        "collector_last_collection_error",
        Kind::Gauge,
        &[],
        "1 if the last collection ended with error, 0 otherwise.",
    ),
    d(
        "collector_collection_duration_seconds",
        Kind::Gauge,
        &["collector"],
        "Collection time duration in seconds",
    ),
    d(
        "last_error",
        Kind::Gauge,
        &[],
        "1 if the last run of a metric query ended as error, timeout or denied",
    ),
];

/// The name of a self-metric whose id has a `:` variant for other attributes.
fn self_name(id: &str) -> String {
    id.split(':').next().unwrap_or(id).to_owned()
}

/// The self-metrics.
#[must_use]
pub fn self_descs() -> Vec<Desc> {
    SELF.iter()
        .map(|(id, kind, labels, description)| Desc {
            id,
            name: self_name(id),
            kind: *kind,
            labels,
            description,
        })
        .collect()
}

/// The launcher's built-ins with `prefix`.
#[must_use]
pub fn builtin_descs(prefix: &str) -> Vec<Desc> {
    BUILTIN
        .iter()
        .map(|(id, kind, labels, description)| Desc {
            id,
            name: format!("{prefix}_{id}"),
            kind: *kind,
            labels,
            description,
        })
        .collect()
}

/// A sample of a metric of a [`Table`].
#[derive(Debug, Clone, PartialEq)]
pub struct Point {
    /// [`Desc::id`]
    pub id: &'static str,
    /// The attribute values, in the order of [`Desc::labels`].
    pub values: Vec<String>,
    /// The sample.
    pub value: SampleValue,
}

impl Point {
    /// A number.
    #[must_use]
    pub fn new(id: &'static str, values: &[&str], value: f64) -> Self {
        Self {
            id,
            values: values.iter().map(|v| (*v).to_owned()).collect(),
            value: SampleValue::Number(value),
        }
    }
}

#[derive(Debug)]
struct Group {
    key: EntryKey,
    def: Arc<QueryDef>,
}

/// The entries of a set of metrics.
#[derive(Debug)]
pub struct Table {
    groups: Vec<Group>,
    /// The group and the metric index of each id.
    place: BTreeMap<&'static str, (usize, u32)>,
}

/// An entry and what it holds now.
#[derive(Debug)]
pub struct Built {
    /// Its key, with no database.
    pub key: EntryKey,
    /// Its definition, which stays the same for the same table.
    pub def: Arc<QueryDef>,
    /// Its series.
    pub result: RunResult,
}

impl Table {
    /// The metrics grouped by attribute names, in the order of `descs`. An
    /// entry's key is `key_prefix` and the id of its first metric, so that it
    /// stays when the prefix of the names changes.
    #[must_use]
    pub fn new(descs: &[Desc], key_prefix: &str) -> Self {
        let mut shapes: Vec<(&[&str], String, Vec<MetricDef>)> = Vec::new();
        let mut place = BTreeMap::new();
        for desc in descs {
            let at = match shapes.iter().position(|(l, _, _)| *l == desc.labels) {
                Some(at) => at,
                None => {
                    shapes.push((desc.labels, format!("{key_prefix}{}", desc.id), Vec::new()));
                    shapes.len().saturating_sub(1)
                }
            };
            if let Some((_, _, metrics)) = shapes.get_mut(at) {
                let index = u32::try_from(metrics.len()).unwrap_or(u32::MAX);
                metrics.push(MetricDef {
                    name: desc.name.clone(),
                    kind: desc.kind,
                    description: Arc::from(desc.description),
                });
                place.insert(desc.id, (at, index));
            }
        }
        let groups = shapes
            .into_iter()
            .map(|(labels, first, metrics)| Group {
                key: EntryKey::new(first, ""),
                def: Arc::new(QueryDef::self_metrics(
                    metrics,
                    labels.iter().map(|l| (*l).to_owned()).collect(),
                )),
            })
            .collect();
        Self { groups, place }
    }

    /// Every entry with the series of `points`; a point of an unknown id is
    /// left out.
    #[must_use]
    pub fn build(&self, points: Vec<Point>) -> Vec<Built> {
        let mut series: Vec<Vec<Series>> = self.groups.iter().map(|_| Vec::new()).collect();
        for point in points {
            let Some((group, metric)) = self.place.get(point.id) else {
                continue;
            };
            if let Some(list) = series.get_mut(*group) {
                list.push(Series {
                    metric: *metric,
                    labels: Arc::new(LabelSet::new(point.values)),
                    value: point.value,
                });
            }
        }
        self.groups
            .iter()
            .zip(series)
            .map(|(g, series)| Built {
                key: g.key.clone(),
                def: Arc::clone(&g.def),
                result: RunResult {
                    series,
                    dropped: Dropped::default(),
                    capped_series: None,
                },
            })
            .collect()
    }
}

/// The value of `<prefix>_collector_postgres_version`: the Go
/// implementation parses `major.patch` as a float, so 18.10 is 18.1.
#[must_use]
pub fn version_value(major: u64, patch: u64) -> (String, f64) {
    let text = format!("{major}.{patch}");
    let value = text.parse().unwrap_or(f64::NAN);
    (text, value)
}

/// The SQLSTATE of a packed code, as `unpack_sql_state` writes it.
#[must_use]
pub fn sqlstate(code: i32) -> String {
    [0, 6, 12, 18, 24]
        .into_iter()
        .map(|shift| {
            let six = (code >> shift) & 0x3F;
            char::from(u8::try_from(six).unwrap_or(0).saturating_add(b'0'))
        })
        .collect()
}

/// The `hash` of `argus_self_config_info`: of the queries in use, by key and
/// fingerprint, in key order.
#[must_use]
pub fn config_hash<'a>(queries: impl Iterator<Item = (&'a str, &'a [u8; 32])>) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let mut hash = Sha256::new();
    for (key, fingerprint) in queries {
        hash.update(key.as_bytes());
        hash.update([0]);
        hash.update(fingerprint);
    }
    hash.finalize().iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}
