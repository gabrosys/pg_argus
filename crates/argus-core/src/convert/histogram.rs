//! Histograms (design section 6.3).
//!
//! CNPG reads the bounds with lib/pq's `Float64Array` and the counts with
//! `Int64Array`, and exports Prometheus buckets: one cumulative count per
//! upper bound. OTLP wants one count per bucket and an overflow bucket, so
//! the counts are converted here.

use std::cmp::Ordering;

use super::array::scan;
use super::{SampleError, to_float};
use crate::definition::{Compiled, Kind, Role};
use crate::gotext;
use crate::value::Value;

/// The most elements that the bounds array may have, counted before any
/// bound is removed or merged (design section 6.3).
pub const MAX_BOUNDS: usize = 512;

/// A histogram as OTLP wants it: one count per bucket and an overflow bucket.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramValue {
    /// The upper bounds, strictly increasing and never `+Inf`.
    pub bounds: Box<[f64]>,
    /// The count of each bucket in the order of `bounds`, then that of the
    /// overflow bucket: one more than there are bounds.
    pub buckets: Box<[u64]>,
    /// The sum of the observations. NaN when the column is NULL.
    pub sum: f64,
    /// The number of observations: the sum of `buckets`.
    pub count: u64,
}

/// Builds the histogram of the four columns that hold it: the bounds
/// (`float8[]`), the cumulative counts (`int8[]`), the sum and the count.
///
/// - A bound without a count is ignored, and so is a count without a bound.
///   A repeated bound keeps its last count. A negative count becomes 0.
///   Bounds are sorted, and an explicit `+Inf` is removed.
/// - Each bucket is the difference between consecutive cumulative counts,
///   or 0 when that is negative. The overflow bucket is the count minus the
///   last cumulative count, or 0.
/// - The sum is a gauge value (NULL is NaN). The count is NULL as 0, text
///   through `ParseUint`, a float cut off toward zero, a boolean as 1 or 0.
///   When it is lower than the sum of the buckets, the sum of the buckets is
///   the count.
///
/// # Errors
///
/// Returns [`SampleError::Conversion`] when the histogram is dropped: an
/// array that is NULL, malformed, of several dimensions or has a NULL
/// element, a bound that is NaN, more than [`MAX_BOUNDS`] elements in the
/// bounds array, an element that is not a number, a sum or count that cannot
/// be converted, a count that is NaN, infinite, negative or above 2^64 - 1,
/// or buckets that add up to more than 2^64 - 1.
pub fn histogram(
    bounds: Value<'_>,
    counts: Value<'_>,
    sum: Value<'_>,
    count: Value<'_>,
) -> Result<HistogramValue, SampleError> {
    // The bounds come first: they are limited, so a huge array ends here
    // before anything else is read.
    let bounds = read_bounds(array_text(&bounds)?)?;
    let counts = read_counts(array_text(&counts)?, bounds.len())?;
    let sum = to_float(&sum)?;
    let count = to_count(&count)?;

    let mut pairs: Vec<(f64, u64)> = bounds.into_iter().zip(counts).collect();
    // No bound is NaN, so the order is total. The sort is stable: of equal
    // bounds the last one given stays last.
    pairs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
    let mut merged: Vec<(f64, u64)> = Vec::with_capacity(pairs.len());
    for pair in pairs {
        match merged.last_mut() {
            Some(last) if last.0 == pair.0 => *last = pair,
            _ => merged.push(pair),
        }
    }
    if merged.last().is_some_and(|last| last.0 == f64::INFINITY) {
        merged.pop();
    }

    let mut buckets = Vec::with_capacity(merged.len().saturating_add(1));
    let mut previous = 0_u64;
    for (_, cumulative) in &merged {
        buckets.push(cumulative.saturating_sub(previous));
        previous = *cumulative;
    }
    buckets.push(count.saturating_sub(previous));
    let total = buckets
        .iter()
        .try_fold(0_u64, |acc, n| acc.checked_add(*n))
        .ok_or(SampleError::Conversion)?;
    Ok(HistogramValue {
        bounds: merged.iter().map(|p| p.0).collect(),
        buckets: buckets.into_boxed_slice(),
        sum,
        count: count.max(total),
    })
}

/// The histograms of a result row, as `(metric, histogram)`, where the metric
/// is an index into [`Compiled::metrics`].
///
/// A histogram `h` takes the columns named `h`, `h_bucket`, `h_sum` and
/// `h_count`, found by name, whatever their definition and position; of a
/// name that the result repeats, the first column counts. A histogram whose
/// column is missing is dropped like one that cannot be converted. The other
/// columns of the row do not depend on the result.
#[must_use]
pub fn row_histograms(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
) -> Vec<(u32, Result<HistogramValue, SampleError>)> {
    let mut out = Vec::new();
    for (n, metric) in (0_u32..).zip(&c.metrics) {
        if metric.kind != Kind::Histogram {
            continue;
        }
        let Some(base) = c
            .columns
            .iter()
            .find(|m| m.role == Role::HistogramBounds(n))
            .map(|m| &*m.name)
        else {
            continue;
        };
        let part = |suffix: &str| {
            let i = columns
                .iter()
                .position(|name| name.strip_prefix(base) == Some(suffix))?;
            row.get(i).copied()
        };
        let result = match (part(""), part("_bucket"), part("_sum"), part("_count")) {
            (Some(bounds), Some(counts), Some(sum), Some(count)) => {
                histogram(bounds, counts, sum, count)
            }
            _ => Err(SampleError::Conversion),
        };
        out.push((n, result));
    }
    out
}

/// The text of an array column. pgx gives arrays as text; bytes are read as
/// text when they are UTF-8, as CNPG reads them.
fn array_text<'a>(v: &'a Value<'a>) -> Result<&'a str, SampleError> {
    match v {
        Value::Text(t) => Ok(t),
        Value::Bytes(b) => std::str::from_utf8(b).map_err(|_| SampleError::Conversion),
        _ => Err(SampleError::Conversion),
    }
}

/// `Float64Array.Scan`, with at most [`MAX_BOUNDS`] elements and no NaN.
fn read_bounds(text: &str) -> Result<Vec<f64>, SampleError> {
    let mut out = Vec::new();
    scan(text, MAX_BOUNDS, |e| {
        match e.as_deref().and_then(gotext::parse_float) {
            Some(f) if !f.is_nan() => {
                out.push(f);
                true
            }
            _ => false,
        }
    })
    .map_err(|_| SampleError::Conversion)?;
    Ok(out)
}

/// `Int64Array.Scan` (`ParseInt` in base 10), keeping the first `keep`
/// elements, with a negative one as 0. Every element is read, so that one that
/// is no number drops the histogram as in CNPG, but the memory held is that
/// of the bounds.
fn read_counts(text: &str, keep: usize) -> Result<Vec<u64>, SampleError> {
    let mut out = Vec::with_capacity(keep);
    scan(text, usize::MAX, |e| {
        // Rust's integer parser takes what Go's `ParseInt(s, 10, 64)` takes:
        // a sign, then ASCII digits.
        let Some(n) = e.as_deref().and_then(|s| s.parse::<i64>().ok()) else {
            return false;
        };
        if out.len() < keep {
            out.push(u64::try_from(n).unwrap_or(0));
        }
        true
    })
    .map_err(|_| SampleError::Conversion)?;
    Ok(out)
}

/// The count of a histogram, as `DBToUint64` converts it, except that what
/// Go would wrap or leave undefined is refused.
fn to_count(v: &Value<'_>) -> Result<u64, SampleError> {
    match v {
        Value::Null => Ok(0),
        Value::Int(i) | Value::UnixSeconds(i) => {
            u64::try_from(*i).map_err(|_| SampleError::Conversion)
        }
        Value::Bool(b) => Ok(u64::from(*b)),
        Value::Float(f) => float_count(*f),
        Value::Text(t) => gotext::parse_uint(t).ok_or(SampleError::Conversion),
        Value::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(gotext::parse_uint)
            .ok_or(SampleError::Conversion),
    }
}

/// A float cut off toward zero, when that is a `u64`.
fn float_count(f: f64) -> Result<u64, SampleError> {
    /// 2^64, the first float that is no `u64`.
    const LIMIT: f64 = 18_446_744_073_709_551_616.0;
    let t = f.trunc();
    // NaN fails both tests. A -0.5 has been cut to -0, which is not below 0.
    if (0.0..LIMIT).contains(&t) {
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a whole number in 0..2^64"
        )]
        return Ok(t as u64);
    }
    Err(SampleError::Conversion)
}
