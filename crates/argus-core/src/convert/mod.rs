//! Labels and sample values from a result row (design sections 6.2, 6.3 and
//! 4.3).

pub mod array;
pub mod histogram;

use std::cmp::Ordering;
use std::error::Error;
use std::fmt::{self, Write};

use crate::definition::{Compiled, CompiledColumn, Role, Usage};
use crate::gotext;
use crate::value::Value;

/// Go's `math.NaN()`, which `DBToFloat64` gives for a NULL. Its payload is
/// the one that CNPG exports.
const GO_NAN: u64 = 0x7ff8_0000_0000_0001;

/// Why a row is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RowError {
    /// A label value cannot be converted, or the result repeats a label
    /// column.
    Label,
    /// A label value is longer than the limit.
    LabelTooLong,
    /// The result has no column for a label.
    MissingLabel,
}

impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Label => "label value cannot be converted",
            Self::LabelTooLong => "label value is too long",
            Self::MissingLabel => "result has no column for a label",
        })
    }
}

impl Error for RowError {}

/// Why a sample is dropped; the other samples of the row stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SampleError {
    /// The value cannot be converted to a number.
    Conversion,
}

impl fmt::Display for SampleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("value cannot be converted to a number")
    }
}

impl Error for SampleError {}

/// Label values packed in one allocation, in YAML order. Two sets are ordered
/// value by value, as byte strings.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LabelSet {
    text: Box<str>,
    /// The end of each value in `text`.
    ends: Box<[u32]>,
}

/// The values of a [`LabelSet`] are longer than 4 GiB together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LabelsTooLong;

impl fmt::Display for LabelsTooLong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("label values are too long together")
    }
}

impl Error for LabelsTooLong {}

impl LabelSet {
    /// The set of these values, in this order.
    ///
    /// # Errors
    ///
    /// Returns [`LabelsTooLong`] when the values have more than [`u32::MAX`]
    /// bytes together, before the one that is too much is copied.
    pub fn new<I>(values: I) -> Result<Self, LabelsTooLong>
    where
        I: IntoIterator<Item: AsRef<str>>,
    {
        Self::limited(values, u32::MAX)
    }

    fn limited<I>(values: I, max_bytes: u32) -> Result<Self, LabelsTooLong>
    where
        I: IntoIterator<Item: AsRef<str>>,
    {
        let mut text = String::new();
        let mut ends = Vec::new();
        for value in values {
            let value = value.as_ref();
            let end = u32::try_from(text.len().saturating_add(value.len()))
                .ok()
                .filter(|end| *end <= max_bytes)
                .ok_or(LabelsTooLong)?;
            text.push_str(value);
            ends.push(end);
        }
        Ok(Self {
            text: text.into_boxed_str(),
            ends: ends.into_boxed_slice(),
        })
    }

    /// The number of labels.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// Whether there is no label.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// The value of the label at `index`, in YAML order.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&str> {
        let end = usize::try_from(*self.ends.get(index)?).ok()?;
        let start = match index.checked_sub(1) {
            Some(previous) => usize::try_from(*self.ends.get(previous)?).ok()?,
            None => 0,
        };
        self.text.get(start..end)
    }

    /// The bytes that the set allocates.
    pub(crate) fn heap_bytes(&self) -> usize {
        self.text
            .len()
            .saturating_add(size_of_val::<[u32]>(&self.ends))
    }

    /// The values in YAML order.
    pub fn iter(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.len()).filter_map(|i| self.get(i))
    }
}

impl Ord for LabelSet {
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

impl PartialOrd for LabelSet {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// What a result column holds for a label name.
enum Found {
    /// No column has the name, or the query defines the name as something
    /// other than a label.
    Missing,
    /// One column.
    One(usize),
    /// The result repeats the column.
    Repeated,
}

/// What is fixed for every row of a result: which column holds each label,
/// and which compiled column each result column is. Built once per result
/// from the names of its columns.
#[derive(Debug, Clone)]
pub struct ResultPlan<'c> {
    /// The compiled column of each result column, by name.
    resolved: Box<[Option<&'c CompiledColumn>]>,
    /// The result column of each label in [`Compiled::labels`], or why no row
    /// of this result has labels.
    label_columns: Result<Box<[usize]>, RowError>,
    /// The fewest values that a row needs to hold every label.
    min_row_len: usize,
}

impl<'c> ResultPlan<'c> {
    /// Plans a result with the column names `columns` of the query `c`.
    ///
    /// Each label takes the value of the column with its name, whatever its
    /// position; CNPG pairs them by position (design section 6.3). A label
    /// name whose column the query redefined with another usage counts as
    /// missing. A repeated label column is reported before a missing one.
    #[must_use]
    pub fn new(c: &'c Compiled, columns: &[&str]) -> Self {
        let resolved = columns.iter().map(|name| c.column(name)).collect();
        let mut missing = false;
        let mut found = Vec::with_capacity(c.labels.len());
        let mut verdict = None;
        for name in &c.labels {
            // A name that a later definition took over is no label column:
            // CNPG collects no value for it and exports nothing.
            if !c.column(name).is_some_and(|m| m.role == Role::Label) {
                missing = true;
                continue;
            }
            match find(columns, name) {
                Found::Repeated => {
                    verdict = Some(RowError::Label);
                    break;
                }
                Found::Missing => missing = true,
                Found::One(i) => found.push(i),
            }
        }
        let verdict = match verdict {
            Some(e) => Some(e),
            None if missing => Some(RowError::MissingLabel),
            None => None,
        };
        let min_row_len = found.iter().max().map_or(0, |last| last.saturating_add(1));
        Self {
            resolved,
            label_columns: verdict.map_or_else(|| Ok(found.into_boxed_slice()), Err),
            min_row_len,
        }
    }

    /// The compiled column that result column `index` is, or `None` when the
    /// query does not define its name or `index` is out of range. Use it to
    /// pick [`number`] or the histogram for a value.
    #[must_use]
    pub fn column(&self, index: usize) -> Option<&'c CompiledColumn> {
        self.resolved.get(index).copied().flatten()
    }

    /// The values of the label columns of a row, in the order of
    /// [`Compiled::labels`]. `row` has one value per column of the result.
    /// `max_len` is `pg_argus.max_label_value_length`, in bytes (section
    /// 4.3).
    ///
    /// Values convert as CNPG's `DBToString`: integers and Unix seconds in
    /// decimal, floats in Go's `%v` form, booleans as `true` or `false`,
    /// NULL as the empty string, text and bytes as they are.
    ///
    /// # Errors
    ///
    /// Returns why the row is dropped. The result decides first, as the plan
    /// found it: a repeated label column, then a missing one (also a row
    /// shorter than the result). Then the values in label order: one that
    /// cannot be converted, or that is too long.
    pub fn labels(&self, row: &[Value<'_>], max_len: usize) -> Result<LabelSet, RowError> {
        let columns = self.label_columns.as_ref().map_err(|e| *e)?;
        if row.len() < self.min_row_len {
            return Err(RowError::MissingLabel);
        }
        let mut text = String::with_capacity(capacity_hint(columns, row, max_len));
        let mut ends = Vec::with_capacity(columns.len());
        for i in columns.iter() {
            let value = row.get(*i).ok_or(RowError::MissingLabel)?;
            push_label(&mut text, value, max_len)?;
            ends.push(u32::try_from(text.len()).map_err(|_| RowError::LabelTooLong)?);
        }
        Ok(LabelSet {
            text: text.into_boxed_str(),
            ends: ends.into_boxed_slice(),
        })
    }
}

/// The values of the label columns of a row, in the order of
/// [`Compiled::labels`]. For many rows of a result, build a [`ResultPlan`]
/// once; this plans for this row alone.
///
/// `columns` are the names of the result and `row` its values, one per
/// column. See [`ResultPlan::labels`] for the rules.
///
/// # Errors
///
/// Returns why the row is dropped, as [`ResultPlan::labels`].
pub fn labels(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
    max_len: usize,
) -> Result<LabelSet, RowError> {
    ResultPlan::new(c, columns).labels(row, max_len)
}

/// Where the column `name` is in the result.
fn find(columns: &[&str], name: &str) -> Found {
    let mut found = Found::Missing;
    for (i, column) in columns.iter().enumerate() {
        if *column == name {
            if matches!(found, Found::One(_)) {
                return Found::Repeated;
            }
            found = Found::One(i);
        }
    }
    found
}

/// Bytes to reserve for the labels of a row: the text of each value, but no
/// more than `max_len`, since a longer one is refused. A number takes less
/// than its upper bound here, so a row of numbers shrinks once at the end.
fn capacity_hint(columns: &[usize], row: &[Value<'_>], max_len: usize) -> usize {
    columns
        .iter()
        .filter_map(|i| row.get(*i))
        .map(|v| {
            match v {
                Value::Text(t) => t.len(),
                Value::Bytes(b) => b.len(),
                Value::Null => 0,
                Value::Bool(_) => 5,
                Value::Int(_) | Value::UnixSeconds(_) => 20,
                Value::Float(_) => 24,
            }
            .min(max_len)
        })
        .fold(0, usize::saturating_add)
}

/// Appends the label text of `v` to `out`.
fn push_label(out: &mut String, v: &Value<'_>, max_len: usize) -> Result<(), RowError> {
    let start = out.len();
    match v {
        Value::Text(t) => push_limited(out, t, max_len)?,
        Value::Bytes(b) => {
            push_limited(
                out,
                std::str::from_utf8(b).map_err(|_| RowError::Label)?,
                max_len,
            )?;
        }
        Value::Null => {}
        Value::Int(i) | Value::UnixSeconds(i) => write!(out, "{i}").map_err(|_| RowError::Label)?,
        Value::Float(f) => out.push_str(&gotext::format_float(*f)),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
    }
    if out.len().saturating_sub(start) > max_len {
        return Err(RowError::LabelTooLong);
    }
    Ok(())
}

/// Appends `t` unless it is longer than `max_len`.
fn push_limited(out: &mut String, t: &str, max_len: usize) -> Result<(), RowError> {
    if t.len() > max_len {
        return Err(RowError::LabelTooLong);
    }
    out.push_str(t);
    Ok(())
}

/// The number of a value column, as CNPG converts it.
///
/// - `COUNTER` and `GAUGE`: `DBToFloat64`. Numbers and Unix seconds as they
///   are, booleans 1 or 0, NULL NaN, text and bytes parsed as a Go float.
/// - `MAPPEDMETRIC`: text found in the mapping. CNPG asserts a Go `string`,
///   so bytes do not map.
/// - `DURATION`: text or bytes in Go duration syntax, in whole milliseconds.
///   `-1` is refused.
///
/// A column that has no number (`LABEL`, `DISCARD`, a histogram part) gives
/// [`SampleError::Conversion`]. Bytes that are not UTF-8 never parse.
///
/// # Errors
///
/// Returns [`SampleError::Conversion`] when the sample is dropped.
pub fn number(m: &CompiledColumn, v: &Value<'_>) -> Result<f64, SampleError> {
    match m.usage {
        Usage::Counter | Usage::Gauge => to_float(v),
        Usage::MappedMetric => match v {
            // Go's YAML decoder reads `.nan` as `math.NaN()`.
            Value::Text(t) => m
                .mapping
                .get(*t)
                .map(|f| go_nan(*f))
                .ok_or(SampleError::Conversion),
            _ => Err(SampleError::Conversion),
        },
        Usage::Duration => {
            let text = match v {
                Value::Text(t) => t,
                Value::Bytes(b) => std::str::from_utf8(b).map_err(|_| SampleError::Conversion)?,
                _ => return Err(SampleError::Conversion),
            };
            if text == "-1" {
                return Err(SampleError::Conversion);
            }
            gotext::parse_duration_ms(text).ok_or(SampleError::Conversion)
        }
        Usage::Label | Usage::Histogram | Usage::Discard => Err(SampleError::Conversion),
    }
}

/// `DBToFloat64`.
fn to_float(v: &Value<'_>) -> Result<f64, SampleError> {
    let parsed = match v {
        // `float64(v)` rounds to nearest, as `as` does.
        #[allow(clippy::cast_precision_loss, reason = "rounds to nearest, as Go")]
        Value::Int(i) | Value::UnixSeconds(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Null => Some(f64::from_bits(GO_NAN)),
        Value::Text(t) => parse_text(t),
        Value::Bytes(b) => std::str::from_utf8(b).ok().and_then(parse_text),
    };
    parsed.ok_or(SampleError::Conversion)
}

/// `strconv.ParseFloat`, whose NaN is always `math.NaN()`.
fn parse_text(t: &str) -> Option<f64> {
    gotext::parse_float(t).map(go_nan)
}

/// `f`, with the payload of `math.NaN()` when it is a NaN.
fn go_nan(f: f64) -> f64 {
    if f.is_nan() {
        f64::from_bits(GO_NAN)
    } else {
        f
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;

    #[test]
    fn a_label_set_has_a_limit() {
        for (values, fits) in [
            (["ab", "cd", ""], true),
            (["ab", "cde", ""], false),
            (["abcde", "", ""], false),
            (["", "", "abcd"], true),
        ] {
            assert_eq!(LabelSet::limited(values, 4).is_ok(), fits, "{values:?}");
        }
        assert!(LabelSet::limited([""], 0).is_ok());
    }

    #[test]
    fn the_reservation_is_capped_at_the_limit() {
        let big = "x".repeat(16 << 20);
        let row = [Value::Text(&big), Value::Int(1), Value::Null];
        assert_eq!(capacity_hint(&[0], &row, 1024), 1024);
        assert_eq!(capacity_hint(&[0, 1, 2], &row, 1024), 1024 + 20);
        assert_eq!(capacity_hint(&[1], &row, 4), 4);
        assert_eq!(capacity_hint(&[9], &row, 4), 0);
        assert_eq!(capacity_hint(&[0], &row, usize::MAX), big.len());
    }
}
