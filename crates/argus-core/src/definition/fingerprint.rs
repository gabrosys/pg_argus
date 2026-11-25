//! The fingerprint of a compiled query (design section 6.5).
//!
//! SHA-256 over a canonical encoding. Every field is a tag byte, the length
//! of its bytes as a `u64` in little-endian order, and the bytes, so that
//! two splits of the same text give different input. The width holds any
//! length, so the encoding is injective for every input. The fields come in a
//! fixed order: namespace, SQL, predicate, primary flag, the label list (a
//! count, then each name), then each column in
//! order with its name, usage, rename, description, the pairs of its mapping
//! sorted by key (for `MAPPEDMETRIC` only) and its exclusion flag.
//!
//! The version range, the target databases and the interval are not part of
//! it, and neither is anything that does not change what a run does or
//! exports.

use std::collections::BTreeMap;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::Usage;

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
const LABEL_COUNT: u8 = 12;
const LABEL: u8 = 13;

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
    labels: &[String],
    columns: &[Entry<'_>],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    field(&mut hash, NAMESPACE, namespace.as_bytes());
    field(&mut hash, SQL, sql.as_bytes());
    field(&mut hash, PREDICATE, predicate.as_bytes());
    field(&mut hash, PRIMARY, &[u8::from(primary)]);
    // The labels of CNPG's list, which a later definition of a name does not
    // change, in order.
    field(&mut hash, LABEL_COUNT, &(labels.len() as u64).to_le_bytes());
    for label in labels {
        field(&mut hash, LABEL, label.as_bytes());
    }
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
