//! The fingerprint of a compiled query (design section 6.5).
//!
//! SHA-256 over a canonical encoding. Every field is a tag byte, the length
//! of its bytes as a `u64` in little-endian order, and the bytes, so that
//! two splits of the same text give different input. The width holds any
//! length, so the encoding is injective for every input. The fields come in a
//! fixed order: namespace, SQL, predicate, primary flag, the number of
//! definitions, then each one in the order of the file with its name, usage,
//! rename, description, the pairs of its mapping sorted by key (for
//! `MAPPEDMETRIC` only) and its exclusion flag. A definition that a later one
//! replaces is part of it, because what it leaves behind (the other names of
//! a histogram, the list of labels) depends on it. A column without a known
//! usage is not: it changes nothing.
//!
//! The version range, the target databases and the interval are not part of
//! it, and neither is anything that does not change what a run does or
//! exports.

use std::collections::BTreeMap;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::{Kind, MetricDef, Usage};

const NAMESPACE: u8 = 1;
const SQL: u8 = 2;
const PREDICATE: u8 = 3;
const PRIMARY: u8 = 4;
const COLUMN: u8 = 5;
const USAGE: u8 = 6;
const RENAME: u8 = 7;
const DESCRIPTION: u8 = 8;
const MAPPING_KEY: u8 = 9;
const MAPPING_VALUE: u8 = 10;
const EXCLUDED: u8 = 11;
const COLUMN_COUNT: u8 = 12;
// Of `of_shape` only.
const METRIC_COUNT: u8 = 13;
const METRIC: u8 = 14;
const KIND: u8 = 15;
const LABEL: u8 = 16;

/// A column as the fingerprint sees it: the definition, and whether
/// `exclude_metrics` removed it.
pub(super) struct Entry<'a> {
    pub(super) name: &'a str,
    pub(super) usage: Usage,
    pub(super) rename: &'a str,
    pub(super) description: &'a str,
    pub(super) mapping: &'a BTreeMap<Arc<str>, f64>,
    pub(super) excluded: bool,
}

fn field(hash: &mut Sha256, tag: u8, bytes: &[u8]) {
    hash.update([tag]);
    hash.update((bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}

const fn usage_text(usage: Usage) -> &'static str {
    match usage {
        Usage::Label => "LABEL",
        Usage::Counter => "COUNTER",
        Usage::Gauge => "GAUGE",
        Usage::Histogram => "HISTOGRAM",
        Usage::MappedMetric => "MAPPEDMETRIC",
        Usage::Duration => "DURATION",
        Usage::Discard => "DISCARD",
    }
}

/// The fingerprint of a query. `columns` is in the order of the definition,
/// and a mapping is sorted by key because it is a [`BTreeMap`].
pub(super) fn compute(
    namespace: &str,
    sql: &str,
    predicate: &str,
    primary: bool,
    columns: &[Entry<'_>],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    field(&mut hash, NAMESPACE, namespace.as_bytes());
    field(&mut hash, SQL, sql.as_bytes());
    field(&mut hash, PREDICATE, predicate.as_bytes());
    field(&mut hash, PRIMARY, &[u8::from(primary)]);
    field(
        &mut hash,
        COLUMN_COUNT,
        &(columns.len() as u64).to_le_bytes(),
    );
    for column in columns {
        field(&mut hash, COLUMN, column.name.as_bytes());
        field(&mut hash, USAGE, usage_text(column.usage).as_bytes());
        field(&mut hash, RENAME, column.rename.as_bytes());
        field(&mut hash, DESCRIPTION, column.description.as_bytes());
        // Only a MAPPEDMETRIC reads its mapping.
        if column.usage == Usage::MappedMetric {
            for (key, value) in column.mapping {
                field(&mut hash, MAPPING_KEY, key.as_bytes());
                field(&mut hash, MAPPING_VALUE, &value.to_bits().to_le_bytes());
            }
        }
        field(&mut hash, EXCLUDED, &[u8::from(column.excluded)]);
    }
    hash.finalize().into()
}

const fn kind_text(kind: Kind) -> &'static str {
    match kind {
        Kind::Counter => "counter",
        Kind::Gauge => "gauge",
        Kind::Histogram => "histogram",
    }
}

/// The fingerprint of metrics that no query defines. It begins with another
/// field than [`compute`], so it is never that of a query.
pub(crate) fn of_shape(metrics: &[MetricDef], labels: &[String]) -> [u8; 32] {
    let mut hash = Sha256::new();
    field(
        &mut hash,
        METRIC_COUNT,
        &(metrics.len() as u64).to_le_bytes(),
    );
    for metric in metrics {
        field(&mut hash, METRIC, metric.name.as_bytes());
        field(&mut hash, KIND, kind_text(metric.kind).as_bytes());
        field(&mut hash, DESCRIPTION, metric.description.as_bytes());
    }
    for label in labels {
        field(&mut hash, LABEL, label.as_bytes());
    }
    hash.finalize().into()
}
