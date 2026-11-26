//! Query definitions: the metric files of CNPG (design sections 5 and 6).
//!
//! [`parse_file`] reads a file as CNPG does, which decodes it with
//! `go.yaml.in/yaml/v4` into its own types. A file that CNPG refuses is
//! refused, and the rest gives the same queries, except for what section 5,
//! appendix D and section 6 state. Beyond the limits of the reader
//! ([`yaml`]) these are:
//!
//! - `cache_seconds` is not read at all (6.1).
//! - `metrics_mapping`, which CNPG does not know, is read when there is no
//!   `metric_mapping` (6.2). One that cannot be read is ignored with a
//!   warning, as CNPG accepts the file.
//! - Only one error of a file is reported: of the keys that a mapping has, the
//!   first in the file, with a key that a mapping repeats, or that is not
//!   text, before the values of that mapping. The keys of the mappings that it
//!   merges come before its values too.
//!
//! What the texts mean is not checked here: whether the SQL is valid, whether
//! `runonserver` is a range, or whether a name can be sent to PostgreSQL. A
//! text can hold any character, also U+0000.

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

/// The queries of one file.
///
/// `==` compares the numbers of a mapping as `f64` does, so a query with a
/// `.nan` in `metric_mapping` is not equal to itself. Two queries are
/// compared by the fingerprint of their [`Compiled`] form.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryFile {
    /// The queries by key.
    pub queries: BTreeMap<String, Query>,
    /// What the file has that is ignored, in the order in which it is read.
    /// A definition that a later one with the same key replaces counts too.
    pub warnings: Vec<Warning>,
}

/// A query. An empty text is the same as an absent one.
///
/// The texts are shared: a file can use one many times with aliases.
///
/// A `.nan` in a mapping of a column makes a query unequal to itself under
/// `==`, as `f64` is. The fingerprint of the compiled query is the comparison
/// to use.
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
    /// `metric_mapping` or `metrics_mapping`: the numbers that the texts of a
    /// [`Usage::MappedMetric`] column stand for. A `.nan` is not equal to
    /// itself, so neither is the column.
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

/// Reads a metric file. An empty file has no queries. The caller limits the
/// size of `input`.
///
/// # Errors
///
/// Returns an error when the file is not one that pg_argus reads (design
/// section 5). No query of such a file is used, as in CNPG.
pub fn parse_file(input: &[u8]) -> Result<QueryFile, DefinitionError> {
    decode::file(yaml::parse(input)?.as_ref())
}
