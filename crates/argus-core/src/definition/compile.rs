//! Compiled queries: what the exporter needs of a [`Query`] (design sections
//! 6.1 to 6.3).
//!
//! [`compile`] derives the metric names, the labels and the number of result
//! columns as the Go implementation's `ToMetricMap` does, and refuses a query that gets no
//! metric.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use crate::pattern::Pattern;
use crate::version::Constraint;

use super::fingerprint;
use super::{Column, Query, Usage};

/// The prefix that the names of self-metrics keep (design section 10.1).
const RESERVED: &str = "argus_self_";

/// The settings that [`compile`] reads.
#[derive(Debug, Clone)]
pub struct CompileOptions {
    /// `pg_argus.metric_prefix`: the first component of every metric name.
    pub prefix: String,
    /// `pg_argus.exclude_metrics`: a value column whose metric name matches
    /// one of these is removed.
    pub exclude_metrics: Vec<Pattern>,
    /// The most label columns that a query may have.
    pub max_labels: usize,
}

/// The instrument of a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A monotonic cumulative sum: `COUNTER`.
    Counter,
    /// A gauge: `GAUGE`, `MAPPEDMETRIC` and `DURATION`.
    Gauge,
    /// An explicit-bounds histogram: `HISTOGRAM`.
    Histogram,
}

/// A metric that a query produces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricDef {
    /// The name, with prefix and namespace; `_milliseconds` ends that of a
    /// `DURATION`.
    pub name: String,
    /// The instrument.
    pub kind: Kind,
    /// The description of the column.
    pub description: Arc<str>,
}

/// What a result column is used for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// A label: the value of the column is an attribute of every metric.
    Label,
    /// A value column: the number is the sample of `metrics[n]`.
    Value(u32),
    /// The bounds of `metrics[n]`, a histogram (the column `h`).
    HistogramBounds(u32),
    /// The counts of `metrics[n]` (the column `h_bucket`).
    HistogramBuckets(u32),
    /// The sum of `metrics[n]` (the column `h_sum`).
    HistogramSum(u32),
    /// The count of `metrics[n]` (the column `h_count`).
    HistogramCount(u32),
    /// Counted, never read: `DISCARD`, a column that `exclude_metrics`
    /// removed, and a name that a histogram holds but another definition
    /// took over.
    Discard,
}

/// A result column that the query expects.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledColumn {
    /// The name of the column in the result.
    pub name: Arc<str>,
    /// The usage of the definition; [`Usage::Discard`] for a column that
    /// `exclude_metrics` removed.
    pub usage: Usage,
    /// What the column is used for.
    pub role: Role,
    /// The mapping of a [`Usage::MappedMetric`] column, empty otherwise.
    pub mapping: BTreeMap<Arc<str>, f64>,
}

/// A query that can run.
#[derive(Debug, Clone, PartialEq)]
pub struct Compiled {
    /// `<prefix>_<key, or name when not empty>`.
    pub namespace: String,
    /// The columns by name, each once, in the order of their last
    /// definition. A histogram has its four names one after the other.
    pub columns: Vec<CompiledColumn>,
    /// The number of columns the result must have: that of [`columns`]
    /// (design section 6.2). A column that `exclude_metrics` removed counts.
    ///
    /// [`columns`]: Self::columns
    pub expected_columns: usize,
    /// The names of the label columns, in the order of the file. The Go
    /// implementation lists every `LABEL` definition, also one that a later definition of the same
    /// name replaced. A name that [`column`](Self::column) does not give as a
    /// [`Role::Label`] (shadowed) has no column to take its value from: every
    /// row is dropped and the query exports nothing.
    pub labels: Vec<String>,
    /// The metrics, in the order of their columns.
    pub metrics: Vec<MetricDef>,
    /// The versions of the server that the query runs on. `None` when the
    /// query names none. Whether a server matches is for the caller to say.
    pub run_on_server: Option<Constraint>,
    /// The fingerprint of design section 6.5. It leaves out what does not
    /// change the series, such as `run_on_server`: when a reload gives an
    /// equal fingerprint, the caller still takes the new `Compiled`.
    pub fingerprint: [u8; 32],
    by_name: HashMap<Arc<str>, usize>,
}

impl Compiled {
    /// A query that the launcher compiled, as a collector decodes it.
    pub(crate) fn from_parts(
        namespace: String,
        columns: Vec<CompiledColumn>,
        labels: Vec<String>,
        metrics: Vec<MetricDef>,
        fingerprint: [u8; 32],
    ) -> Self {
        let by_name = columns
            .iter()
            .enumerate()
            .map(|(i, c)| (Arc::clone(&c.name), i))
            .collect();
        Self {
            namespace,
            expected_columns: columns.len(),
            columns,
            labels,
            metrics,
            run_on_server: None,
            fingerprint,
            by_name,
        }
    }

    /// The column of the result with this name.
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&CompiledColumn> {
        self.by_name.get(name).and_then(|&i| self.columns.get(i))
    }
}

/// Why a query gets no metric. When more than one reason applies, the first
/// in this order is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Disabled {
    /// The query text is empty.
    EmptyQuery,
    /// `runonserver` is not a valid range.
    InvalidRange,
    /// The query has more label columns than `max_labels`.
    TooManyLabels,
    /// A label name is empty, starts with `__` or is there twice.
    InvalidLabels,
    /// The metric names start with `argus_self_`, which self-metrics own.
    ReservedNamespace,
    /// No value column is left: there is none, or `exclude_metrics` removed
    /// them all.
    NoValueColumns,
}

impl fmt::Display for Disabled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EmptyQuery => "query text is empty",
            Self::InvalidRange => "runonserver is not a valid version range",
            Self::TooManyLabels => "query has more label columns than allowed",
            Self::InvalidLabels => "a label name is empty, starts with \"__\" or is repeated",
            Self::ReservedNamespace => "metric names start with \"argus_self_\"",
            Self::NoValueColumns => "query has no value column to export",
        })
    }
}

impl Error for Disabled {}

/// What a name of the result stands for before the roles are known.
enum Slot<'a> {
    /// A definition of the file, with a known usage.
    Defined(&'a Column, Usage),
    /// `_bucket`, `_sum` or `_count` of the histogram `base`.
    Part(Part, &'a str),
}

#[derive(Clone, Copy)]
enum Part {
    Bucket,
    Sum,
    Count,
}

impl Part {
    const ALL: [(&'static str, Self); 3] = [
        ("_bucket", Self::Bucket),
        ("_sum", Self::Sum),
        ("_count", Self::Count),
    ];

    const fn role(self, metric: u32) -> Role {
        match self {
            Self::Bucket => Role::HistogramBuckets(metric),
            Self::Sum => Role::HistogramSum(metric),
            Self::Count => Role::HistogramCount(metric),
        }
    }
}

/// Compiles the query with the key `key`.
///
/// # Errors
///
/// Returns why the query gets no metric.
pub fn compile(key: &str, q: &Query, o: &CompileOptions) -> Result<Compiled, Disabled> {
    if q.sql.is_empty() {
        return Err(Disabled::EmptyQuery);
    }
    let run_on_server = if q.run_on_server.is_empty() {
        None
    } else {
        Some(Constraint::parse(&q.run_on_server).map_err(|_| Disabled::InvalidRange)?)
    };
    let labels: Vec<String> = q
        .columns
        .iter()
        .filter(|c| c.usage == Some(Usage::Label))
        .map(|c| c.name.to_string())
        .collect();
    if labels.len() > o.max_labels {
        return Err(Disabled::TooManyLabels);
    }
    let mut seen = HashSet::new();
    if labels
        .iter()
        .any(|l| l.is_empty() || l.starts_with("__") || !seen.insert(l.as_str()))
    {
        return Err(Disabled::InvalidLabels);
    }
    let namespace = format!(
        "{}_{}",
        o.prefix,
        if q.name.is_empty() { key } else { &q.name }
    );
    // Every metric name starts with `<namespace>_`.
    if format!("{namespace}_").starts_with(RESERVED) {
        return Err(Disabled::ReservedNamespace);
    }

    let slots = last_definitions(q);
    // The roles of the defined names first: a part follows its histogram.
    let mut metrics: Vec<MetricDef> = Vec::new();
    let mut defined: HashMap<&str, (Role, bool)> = HashMap::new();
    for (name, slot) in &slots {
        if let Slot::Defined(def, usage) = slot {
            defined.insert(name, role_of(&namespace, def, *usage, o, &mut metrics));
        }
    }
    let mut columns = Vec::with_capacity(slots.len());
    for (name, slot) in &slots {
        columns.push(match slot {
            Slot::Defined(def, usage) => {
                let (role, excluded) = defined
                    .get(name.as_str())
                    .copied()
                    .unwrap_or((Role::Discard, false));
                CompiledColumn {
                    name: Arc::clone(&def.name),
                    usage: if excluded { Usage::Discard } else { *usage },
                    role,
                    mapping: if *usage == Usage::MappedMetric && !excluded {
                        def.mapping.clone()
                    } else {
                        BTreeMap::new()
                    },
                }
            }
            Slot::Part(part, base) => {
                // The histogram that set the name may be gone.
                let role = match defined.get(base) {
                    Some((Role::HistogramBounds(metric), _)) => part.role(*metric),
                    _ => Role::Discard,
                };
                CompiledColumn {
                    name: Arc::from(name.as_str()),
                    usage: if role == Role::Discard {
                        Usage::Discard
                    } else {
                        Usage::Histogram
                    },
                    role,
                    mapping: BTreeMap::new(),
                }
            }
        });
    }
    if metrics.is_empty() {
        return Err(Disabled::NoValueColumns);
    }
    // Every definition, also one that a later one replaced: the columns that
    // a histogram leaves behind depend on it.
    let entries: Vec<fingerprint::Entry<'_>> = q
        .columns
        .iter()
        .filter_map(|def| {
            let usage = def.usage?;
            Some(fingerprint::Entry {
                name: &def.name,
                usage,
                rename: &def.rename,
                description: &def.description,
                mapping: &def.mapping,
                excluded: metric_name(&namespace, def, usage)
                    .is_some_and(|name| o.exclude_metrics.iter().any(|p| p.matches(&name))),
            })
        })
        .collect();
    let fingerprint = fingerprint::compute(&namespace, &q.sql, &q.predicate, q.primary, &entries);
    let by_name = columns
        .iter()
        .enumerate()
        .map(|(i, c)| (Arc::clone(&c.name), i))
        .collect();
    Ok(Compiled {
        namespace,
        expected_columns: columns.len(),
        columns,
        labels,
        metrics,
        run_on_server,
        fingerprint,
        by_name,
    })
}

/// The name of the metric of a value column; `None` for a label or a
/// discarded column.
fn metric_name(namespace: &str, def: &Column, usage: Usage) -> Option<String> {
    if matches!(usage, Usage::Label | Usage::Discard) {
        return None;
    }
    let base = if def.rename.is_empty() {
        &def.name
    } else {
        &def.rename
    };
    let mut name = format!("{namespace}_{base}");
    if usage == Usage::Duration {
        name.push_str("_milliseconds");
    }
    Some(name)
}

/// The role of a defined column, and whether `exclude_metrics` removed it.
/// A value column adds its metric to `metrics`.
fn role_of(
    namespace: &str,
    def: &Column,
    usage: Usage,
    o: &CompileOptions,
    metrics: &mut Vec<MetricDef>,
) -> (Role, bool) {
    let kind = match usage {
        Usage::Label => return (Role::Label, false),
        Usage::Discard => return (Role::Discard, false),
        Usage::Counter => Kind::Counter,
        Usage::Gauge | Usage::MappedMetric | Usage::Duration => Kind::Gauge,
        Usage::Histogram => Kind::Histogram,
    };
    let Some(name) = metric_name(namespace, def, usage) else {
        return (Role::Discard, false);
    };
    if o.exclude_metrics.iter().any(|p| p.matches(&name)) {
        return (Role::Discard, true);
    }
    // The columns of a query are far fewer than a `u32` counts.
    let index = u32::try_from(metrics.len()).unwrap_or(u32::MAX);
    metrics.push(MetricDef {
        name,
        kind,
        description: Arc::clone(&def.description),
    });
    let role = if kind == Kind::Histogram {
        Role::HistogramBounds(index)
    } else {
        Role::Value(index)
    };
    (role, false)
}

/// The names of the result with what stands for each, in the order of the
/// definition that has it last. A column without a known usage is skipped, as
/// the Go implementation's map has no entry for it, and a histogram sets its four names.
fn last_definitions(q: &Query) -> Vec<(String, Slot<'_>)> {
    let mut by_name: HashMap<String, (usize, Slot<'_>)> = HashMap::new();
    let mut seq = 0_usize;
    for def in &q.columns {
        let Some(usage) = def.usage else { continue };
        by_name.insert(def.name.to_string(), (seq, Slot::Defined(def, usage)));
        seq = seq.saturating_add(1);
        if usage == Usage::Histogram {
            for (suffix, part) in Part::ALL {
                by_name.insert(
                    format!("{}{suffix}", def.name),
                    (seq, Slot::Part(part, &def.name)),
                );
                seq = seq.saturating_add(1);
            }
        }
    }
    let mut ordered: Vec<(String, (usize, Slot<'_>))> = by_name.into_iter().collect();
    ordered.sort_unstable_by_key(|(_, (seq, _))| *seq);
    ordered
        .into_iter()
        .map(|(name, (_, slot))| (name, slot))
        .collect()
}
