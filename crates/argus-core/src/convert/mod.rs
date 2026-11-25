//! Labels and sample values from a result row (design sections 6.2, 6.3 and
//! 4.3).

pub mod array;
pub mod histogram;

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

/// Label values packed in one allocation, in YAML order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelSet {
    text: Box<str>,
    /// The end of each value in `text`.
    ends: Box<[u32]>,
}

impl LabelSet {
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

    /// The values in YAML order.
    pub fn iter(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.len()).filter_map(|i| self.get(i))
    }
}

/// The values of the label columns of a row, in the order of
/// [`Compiled::labels`].
///
/// `columns` are the names of the result and `row` its values, one per
/// column. Each label takes the value of the column with its name, whatever
/// its position; CNPG pairs them by position (design section 6.3). `max_len`
/// is `pg_argus.max_label_value_length`, in bytes (section 4.3).
///
/// Values convert as CNPG's `DBToString`: integers and Unix seconds in
/// decimal, floats in Go's `%v` form, booleans as `true` or `false`, NULL as
/// the empty string, text and bytes as they are.
///
/// # Errors
///
/// Returns why the row is dropped. A label name whose column the query
/// redefined with another usage counts as missing. A repeated label column
/// is reported before a missing one, and both before a value that cannot be converted
/// or is too long; those come in label order.
pub fn labels(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
    max_len: usize,
) -> Result<LabelSet, RowError> {
    // The first pass finds the columns, so that the errors of the result
    // outrank those of the values. It stores nothing.
    let mut missing = false;
    let mut size = 0_usize;
    for name in &c.labels {
        // A name that a later definition took over is no label column: CNPG
        // collects no value for it and exports nothing.
        if !is_label(c, name) {
            missing = true;
            continue;
        }
        match find(columns, name).map(|i| i.and_then(|i| row.get(i))) {
            None => return Err(RowError::Label),
            Some(None) => missing = true,
            Some(Some(v)) => size = size.saturating_add(size_hint(v)),
        }
    }
    if missing {
        return Err(RowError::MissingLabel);
    }
    let mut text = String::with_capacity(size);
    let mut ends = Vec::with_capacity(c.labels.len());
    for name in &c.labels {
        let value = find(columns, name)
            .flatten()
            .and_then(|i| row.get(i))
            .ok_or(RowError::MissingLabel)?;
        push_label(&mut text, value, max_len)?;
        ends.push(u32::try_from(text.len()).map_err(|_| RowError::LabelTooLong)?);
    }
    Ok(LabelSet {
        text: text.into_boxed_str(),
        ends: ends.into_boxed_slice(),
    })
}

/// Whether the column `name` of the query is a label.
fn is_label(c: &Compiled, name: &str) -> bool {
    c.column(name).is_some_and(|m| m.role == Role::Label)
}

/// The index of the column `name`: `Some(None)` when there is none, `None`
/// when the result repeats it.
#[allow(clippy::option_option, reason = "three outcomes, private")]
fn find(columns: &[&str], name: &str) -> Option<Option<usize>> {
    let mut found = None;
    for (i, column) in columns.iter().enumerate() {
        if *column == name && found.replace(i).is_some() {
            return None;
        }
    }
    Some(found)
}

/// Bytes that the text of a value takes, about.
fn size_hint(v: &Value<'_>) -> usize {
    match v {
        Value::Text(t) => t.len(),
        Value::Bytes(b) => b.len(),
        _ => 20,
    }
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
