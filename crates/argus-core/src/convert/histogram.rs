//! Histograms (design section 6.3).
//!
//! CNPG reads the bounds with lib/pq's `Float64Array` and the counts with
//! `Int64Array`, and exports Prometheus buckets: one cumulative count per
//! upper bound. OTLP wants one count per bucket and an overflow bucket, so
//! the counts are converted here.

use std::cmp::Ordering;
use std::collections::HashMap;

use super::array::{ArrayError, scan};
use super::{SampleError, to_float};
use crate::definition::{Compiled, Role};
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

impl HistogramValue {
    /// The bytes that the bounds and buckets allocate.
    pub(crate) fn heap_bytes(&self) -> usize {
        size_of_val::<[f64]>(&self.bounds).saturating_add(size_of_val::<[u64]>(&self.buckets))
    }
}

/// Why a histogram is dropped; the tests read the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dropped {
    /// The bounds column is no text, or its array cannot be read.
    Bounds,
    /// The bounds array has more than [`MAX_BOUNDS`] elements.
    TooManyBounds,
    /// A bound is NaN.
    NanBound,
    /// The counts column is no text, or its array cannot be read, or an
    /// element is no integer.
    Counts,
    /// The sum cannot be converted.
    Sum,
    /// The count cannot be converted.
    Count,
    /// The count is NaN, infinite, negative or above 2^64 - 1.
    CountRange,
    /// The buckets add up to more than 2^64 - 1.
    BucketOverflow,
    /// The result has no counts column.
    MissingBuckets,
    /// The result has no sum column.
    MissingSum,
    /// The result has no count column.
    MissingCount,
}

impl Dropped {
    #[cfg(feature = "test-support")]
    fn name(self) -> &'static str {
        match self {
            Self::Bounds => "bounds",
            Self::TooManyBounds => "too_many_bounds",
            Self::NanBound => "nan_bound",
            Self::Counts => "counts",
            Self::Sum => "sum",
            Self::Count => "count",
            Self::CountRange => "count_range",
            Self::BucketOverflow => "bucket_overflow",
            Self::MissingBuckets => "missing_buckets",
            Self::MissingSum => "missing_sum",
            Self::MissingCount => "missing_count",
        }
    }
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
    build(bounds, counts, sum, count).map_err(|_| SampleError::Conversion)
}

fn build(
    bounds: Value<'_>,
    counts: Value<'_>,
    sum: Value<'_>,
    count: Value<'_>,
) -> Result<HistogramValue, Dropped> {
    assemble(read(bounds, counts, sum, count)?)
}

/// The four columns, read but not put together.
struct Parts {
    bounds: Vec<f64>,
    /// Cumulative, at most one for each bound.
    counts: Vec<u64>,
    sum: f64,
    count: u64,
}

fn read(
    bounds: Value<'_>,
    counts: Value<'_>,
    sum: Value<'_>,
    count: Value<'_>,
) -> Result<Parts, Dropped> {
    // The bounds come first: they are limited, so a huge array ends here
    // before anything else is read.
    let bounds = read_bounds(array_text(&bounds).ok_or(Dropped::Bounds)?)?;
    let counts = read_counts(array_text(&counts).ok_or(Dropped::Counts)?, bounds.len())?;
    let sum = to_float(&sum).map_err(|_| Dropped::Sum)?;
    let count = to_count(&count)?;
    Ok(Parts {
        bounds,
        counts,
        sum,
        count,
    })
}

impl Parts {
    /// Whether the buckets cannot add up to more than 2^64 - 1. Each one is
    /// at most its cumulative count, and the overflow bucket is at most the
    /// count. `false` says nothing.
    fn surely_fits(&self) -> bool {
        self.counts
            .iter()
            .try_fold(self.count, |acc, n| acc.checked_add(*n))
            .is_some()
    }
}

fn assemble(parts: Parts) -> Result<HistogramValue, Dropped> {
    let Parts {
        bounds,
        counts,
        sum,
        count,
    } = parts;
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
        .ok_or(Dropped::BucketOverflow)?;
    Ok(HistogramValue {
        bounds: merged.iter().map(|p| p.0).collect(),
        buckets: buckets.into_boxed_slice(),
        sum,
        count: count.max(total),
    })
}

/// The histograms of a result and the columns that each is made of. Built
/// once per result from the names of its columns.
///
/// A histogram `h` takes the columns named `h`, `h_bucket`, `h_sum` and
/// `h_count`, found by name, whatever their definition and position; of a
/// name that the result repeats, the first column counts. A histogram whose
/// column is missing is dropped like one that cannot be converted, except
/// that a result with no bounds column gives no entry: CNPG makes a histogram
/// from that column.
#[derive(Debug, Clone)]
pub struct HistogramPlan {
    histograms: Box<[HistogramColumns]>,
}

/// The result columns of a histogram.
#[derive(Debug, Clone, Copy)]
pub struct HistogramColumns {
    metric: u32,
    bounds: usize,
    counts: Option<usize>,
    sum: Option<usize>,
    count: Option<usize>,
}

impl HistogramPlan {
    /// Plans a result with the column names `columns` of the query `c`.
    #[must_use]
    pub fn new(c: &Compiled, columns: &[&str]) -> Self {
        let mut first = HashMap::with_capacity(columns.len());
        for (i, name) in columns.iter().enumerate() {
            first.entry(*name).or_insert(i);
        }
        let part = |base: &str, suffix: &str| first.get(&*format!("{base}{suffix}")).copied();
        let mut histograms = Vec::new();
        for column in &c.columns {
            let Role::HistogramBounds(metric) = column.role else {
                continue;
            };
            let base = &*column.name;
            let Some(bounds) = first.get(base).copied() else {
                continue;
            };
            histograms.push(HistogramColumns {
                metric,
                bounds,
                counts: part(base, "_bucket"),
                sum: part(base, "_sum"),
                count: part(base, "_count"),
            });
        }
        histograms.sort_by_key(|h| h.metric);
        Self {
            histograms: histograms.into_boxed_slice(),
        }
    }

    /// The histograms, in the order of [`Compiled::metrics`].
    pub fn iter(&self) -> impl Iterator<Item = &HistogramColumns> {
        self.histograms.iter()
    }
}

impl HistogramColumns {
    /// The index of the histogram in [`Compiled::metrics`].
    #[must_use]
    pub const fn metric(&self) -> u32 {
        self.metric
    }

    /// The histogram of a row, as [`histogram`].
    ///
    /// # Errors
    ///
    /// Returns [`SampleError::Conversion`] when the histogram is dropped: it
    /// cannot be converted, or the result or the row lacks a column of it.
    pub fn value(&self, row: &[Value<'_>]) -> Result<HistogramValue, SampleError> {
        self.build(row).map_err(|_| SampleError::Conversion)
    }

    /// Whether the row has a histogram, for a caller that needs no value. The
    /// arrays are read, but as a rule nothing is sorted, merged or kept.
    ///
    /// # Errors
    ///
    /// As [`value`](Self::value).
    pub fn check(&self, row: &[Value<'_>]) -> Result<(), SampleError> {
        self.parts(row)
            .and_then(|parts| {
                if parts.surely_fits() {
                    return Ok(());
                }
                assemble(parts).map(|_| ())
            })
            .map_err(|_| SampleError::Conversion)
    }

    fn build(&self, row: &[Value<'_>]) -> Result<HistogramValue, Dropped> {
        assemble(self.parts(row)?)
    }

    fn parts(&self, row: &[Value<'_>]) -> Result<Parts, Dropped> {
        let cell =
            |i: Option<usize>, missing: Dropped| i.and_then(|i| row.get(i)).copied().ok_or(missing);
        // A short row lacks the bounds like any other part.
        let bounds = cell(Some(self.bounds), Dropped::Bounds)?;
        let counts = cell(self.counts, Dropped::MissingBuckets)?;
        let sum = cell(self.sum, Dropped::MissingSum)?;
        let count = cell(self.count, Dropped::MissingCount)?;
        read(bounds, counts, sum, count)
    }
}

/// The histograms of a result row, as `(metric, histogram)`, where the metric
/// is an index into [`Compiled::metrics`]. For many rows of a result, build a
/// [`HistogramPlan`] once; this plans for this row alone.
#[must_use]
pub fn row_histograms(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
) -> Vec<(u32, Result<HistogramValue, SampleError>)> {
    HistogramPlan::new(c, columns)
        .iter()
        .map(|h| (h.metric, h.value(row)))
        .collect()
}

/// The text of an array column. pgx gives arrays as text; bytes are read as
/// text when they are UTF-8, as CNPG reads them.
fn array_text<'a>(v: &'a Value<'a>) -> Option<&'a str> {
    match v {
        Value::Text(t) => Some(t),
        Value::Bytes(b) => std::str::from_utf8(b).ok(),
        _ => None,
    }
}

/// `Float64Array.Scan`, with at most [`MAX_BOUNDS`] elements and no NaN.
fn read_bounds(text: &str) -> Result<Vec<f64>, Dropped> {
    let mut out = Vec::new();
    let mut nan = false;
    scan(text, MAX_BOUNDS, |e| {
        match e.as_deref().and_then(gotext::parse_float) {
            Some(f) if f.is_nan() => {
                nan = true;
                false
            }
            Some(f) => {
                out.push(f);
                true
            }
            None => false,
        }
    })
    .map_err(|e| match e {
        ArrayError::TooManyElements => Dropped::TooManyBounds,
        ArrayError::Rejected if nan => Dropped::NanBound,
        _ => Dropped::Bounds,
    })?;
    Ok(out)
}

/// `Int64Array.Scan` (`ParseInt` in base 10), keeping the first `keep`
/// elements, with a negative one as 0. Every element is read, so that one that
/// is no number drops the histogram as in CNPG, but the memory held is that
/// of the bounds.
fn read_counts(text: &str, keep: usize) -> Result<Vec<u64>, Dropped> {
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
    .map_err(|_| Dropped::Counts)?;
    Ok(out)
}

/// The count of a histogram, as `DBToUint64` converts it, except that what
/// Go would wrap or leave undefined is refused.
fn to_count(v: &Value<'_>) -> Result<u64, Dropped> {
    match v {
        Value::Null => Ok(0),
        Value::Int(i) | Value::UnixSeconds(i) => u64::try_from(*i).map_err(|_| Dropped::CountRange),
        Value::Bool(b) => Ok(u64::from(*b)),
        Value::Float(f) => float_count(*f),
        Value::Text(t) => gotext::parse_uint(t).ok_or(Dropped::Count),
        Value::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(gotext::parse_uint)
            .ok_or(Dropped::Count),
    }
}

/// A float cut off toward zero, when that is a `u64`.
fn float_count(f: f64) -> Result<u64, Dropped> {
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
    Err(Dropped::CountRange)
}

/// As [`row_histograms`], with the reason of each drop, for the tests of the
/// crate.
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[must_use]
pub fn row_histograms_why(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
) -> Vec<(u32, Result<HistogramValue, &'static str>)> {
    HistogramPlan::new(c, columns)
        .iter()
        .map(|h| (h.metric, h.build(row).map_err(Dropped::name)))
        .collect()
}
