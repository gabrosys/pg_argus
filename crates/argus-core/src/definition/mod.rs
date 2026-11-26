//! Query definitions: the metric files of CNPG (design sections 5 and 6).

mod compile;
mod decode;
mod error;
mod fingerprint;

use std::collections::BTreeMap;
use std::sync::Arc;

pub use compile::{
    CompileOptions, Compiled, CompiledColumn, Disabled, Kind, MetricDef, Role, compile,
};
pub(crate) use fingerprint::of_shape;

pub use error::{DefinitionError, Warning, WarningKind};

use crate::yaml;

/// The queries of one file. `==` compares mappings as `f64` does, so compare
/// queries by the fingerprint of their [`Compiled`] form.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryFile {
    /// The queries by key.
    pub queries: BTreeMap<String, Query>,
    /// What the file has that is ignored, in the order in which it is read.
    /// A definition that a later one with the same key replaces counts too.
    pub warnings: Vec<Warning>,
}

/// A query. Under `==` a `.nan` in a mapping makes it unequal to itself: the
/// fingerprint of the compiled query is the comparison to use.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    /// `name`: replaces the key in metric names.
    pub name: Arc<str>,
    /// `query`: the SQL text. A query without it is disabled.
    pub sql: Arc<str>,
    /// `predicate_query`: SQL that decides whether the query runs.
    pub predicate: Arc<str>,
    /// `primary` or `master`: the query runs only outside recovery.
    pub primary: bool,
    /// `runonserver`: a range of server versions.
    pub run_on_server: Arc<str>,
    /// `target_databases`: the databases to run in, or patterns of them.
    pub target_databases: Vec<Arc<str>>,
    /// `metrics`: the columns, in the order of the file. A merged column
    /// follows those that its mapping states itself.
    pub columns: Vec<Column>,
}

/// The mapping of a column of a query result.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Column {
    /// The key: the name of the column in the result.
    pub name: Arc<str>,
    /// `usage`. `None` leaves the column unmapped.
    pub usage: Option<Usage>,
    /// `description`.
    pub description: Arc<str>,
    /// `metric_mapping` or `metrics_mapping`.
    pub mapping: BTreeMap<Arc<str>, f64>,
    /// `name`: replaces the column name in the metric name.
    pub rename: Arc<str>,
}

/// How a column is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Usage {
    /// `LABEL`
    Label,
    /// `COUNTER`
    Counter,
    /// `GAUGE`
    Gauge,
    /// `HISTOGRAM`
    Histogram,
    /// `MAPPEDMETRIC`
    MappedMetric,
    /// `DURATION`
    Duration,
    /// `DISCARD`
    Discard,
}

impl Usage {
    /// Each usage with its text in a file.
    const TEXTS: [(Self, &'static str); 7] = [
        (Self::Label, "LABEL"),
        (Self::Counter, "COUNTER"),
        (Self::Gauge, "GAUGE"),
        (Self::Histogram, "HISTOGRAM"),
        (Self::MappedMetric, "MAPPEDMETRIC"),
        (Self::Duration, "DURATION"),
        (Self::Discard, "DISCARD"),
    ];

    fn from_text(text: &str) -> Option<Self> {
        Self::TEXTS
            .iter()
            .find(|(_, t)| *t == text)
            .map(|(u, _)| *u)
    }

    fn text(self) -> &'static str {
        Self::TEXTS
            .iter()
            .find(|(u, _)| *u == self)
            .map_or("", |(_, t)| t)
    }
}

/// Reads a metric file. The caller limits the size of `input`.
pub fn parse_file(input: &[u8]) -> Result<QueryFile, DefinitionError> {
    decode::file(yaml::parse(input)?.as_ref())
}
