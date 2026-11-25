//! The result of one run of a query (design sections 4.3, 6.2, 6.3, 6.8 and
//! 6.9).
//!
//! A [`RunBuilder`] takes the column names of the result, then its rows, and
//! turns them into the series of the run: labels and numbers through
//! [`crate::convert`], duplicates removed, [`Limits::max_series`] enforced.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::convert::histogram::{HistogramPlan, HistogramValue};
use crate::convert::{LabelSet, ResultPlan, RowError, number};
use crate::definition::{Compiled, CompiledColumn, Role};
use crate::value::Value;

/// The limits of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// `pg_argus.max_series_per_query`: the series that a run may have.
    pub max_series: usize,
    /// `pg_argus.max_label_value_length`, in bytes.
    pub max_label_len: usize,
}

/// The result has another number of columns than the query defines (design
/// section 6.2). The run ends with outcome `error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnMismatch {
    /// The columns that the query defines.
    pub expected: usize,
    /// The columns of the result.
    pub actual: usize,
}

impl fmt::Display for ColumnMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "query result has {} columns but its definition has {}",
            self.actual, self.expected
        )
    }
}

impl Error for ColumnMismatch {}

/// What a run dropped, by reason. Each drop is one row, sample or column.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Dropped {
    /// Rows whose label cannot be converted, or that lack a label column or
    /// repeat one.
    pub label: u64,
    /// Rows with a label value longer than [`Limits::max_label_len`].
    pub label_too_long: u64,
    /// Samples and histograms that cannot be converted.
    pub conversion: u64,
    /// Series that an earlier row has already given, and result columns that
    /// repeat an earlier one.
    pub duplicate: u64,
}

/// The value of a series.
#[derive(Debug, Clone, PartialEq)]
pub enum SampleValue {
    /// A `COUNTER`, `GAUGE`, `MAPPEDMETRIC` or `DURATION`.
    Number(f64),
    /// A `HISTOGRAM`.
    Histogram(Box<HistogramValue>),
}

/// A series of a run. The time of the run is not part of it.
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    /// The index of the metric in [`Compiled::metrics`].
    pub metric: u32,
    /// The label values, in YAML order. The series of a row share them, so
    /// that a row with many value columns holds its labels once.
    pub labels: Arc<LabelSet>,
    /// The sample.
    pub value: SampleValue,
}

/// What a run gave.
#[derive(Debug, Clone, PartialEq)]
pub struct RunResult {
    /// The series, sorted by metric, then by label values compared one by one
    /// as byte strings in YAML order. Empty when the run is capped or the
    /// columns did not match.
    pub series: Vec<Series>,
    /// What was dropped.
    pub dropped: Dropped,
    /// Set when the run produced more than [`Limits::max_series`] series: the
    /// number of series that the rows would give, with no series kept. It is
    /// an upper bound: past the limit a sample counts as a new series unless
    /// it repeats one of the first `max_series` series, which are remembered,
    /// so a series that repeats past the limit and was never stored counts
    /// each time. It is exact when no series repeats among the rows past the
    /// limit.
    pub capped_series: Option<u64>,
}

/// What the builder knows once it has the columns.
struct Ready<'c> {
    plan: ResultPlan<'c>,
    /// The value columns that give a number, in result order. Of a repeated
    /// name only the first is here.
    numbers: Vec<NumberColumn<'c>>,
    histograms: HistogramPlan,
    /// The columns that repeat the name of an earlier one and would be
    /// samples: each row counts them as duplicates.
    repeated: u64,
}

struct NumberColumn<'c> {
    index: usize,
    column: &'c CompiledColumn,
    metric: u32,
}

enum Stage<'c> {
    /// No columns yet.
    Start,
    Ready(Ready<'c>),
    Failed(ColumnMismatch),
}

/// Builds a [`RunResult`]: [`columns`](Self::columns) once, then
/// [`row`](Self::row) for each row of the result, then
/// [`finish`](Self::finish).
///
/// Of a series that repeats (same metric and labels) the first row stays, and
/// so does the first of a result column that repeats a name (design section
/// 6.3).
///
/// Past [`Limits::max_series`] the builder stops storing series and goes on
/// counting those that the rows would give, without remembering them: it
/// holds at most `max_series` series however many rows follow, so no result
/// size makes its memory grow (design section 6.9). The values of the stored
/// series are dropped at that point; their labels stay, so that a repeat of
/// one is still a duplicate. See [`RunResult::capped_series`] for what the
/// count means.
#[derive(Debug)]
pub struct RunBuilder<'c> {
    c: &'c Compiled,
    max_label_len: usize,
    stage: Stage<'c>,
    sink: Sink,
}

impl fmt::Debug for Stage<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Start => "Start",
            Self::Ready(_) => "Ready",
            Self::Failed(_) => "Failed",
        })
    }
}

/// The series of a run: stored until the limit, counted after it.
#[derive(Debug)]
struct Sink {
    max_series: usize,
    /// The series by metric, then by labels. Empty once capped.
    stored: Vec<HashMap<Arc<LabelSet>, SampleValue>>,
    stored_len: usize,
    /// The samples counted since the limit was passed, once capped.
    beyond: Option<u64>,
    dropped: Dropped,
}

impl<'c> RunBuilder<'c> {
    /// Starts the run of the query `c`.
    #[must_use]
    pub fn new(c: &'c Compiled, limits: Limits) -> Self {
        Self {
            c,
            max_label_len: limits.max_label_len,
            stage: Stage::Start,
            sink: Sink {
                max_series: limits.max_series,
                stored: c.metrics.iter().map(|_| HashMap::new()).collect(),
                stored_len: 0,
                beyond: None,
                dropped: Dropped::default(),
            },
        }
    }

    /// Takes the column names of the result. Call it once, before the rows;
    /// a later call changes nothing and gives the same answer.
    ///
    /// A name that the query does not define is ignored. A result with the
    /// right number of columns but without one of the value columns still
    /// exports the other metrics.
    ///
    /// # Errors
    ///
    /// Returns [`ColumnMismatch`] when the number of columns is not
    /// [`Compiled::expected_columns`] (design section 6.2). The run then
    /// exports nothing, and [`row`](Self::row) stops it.
    pub fn columns(&mut self, names: &[&str]) -> Result<(), ColumnMismatch> {
        match &self.stage {
            Stage::Ready(_) => return Ok(()),
            Stage::Failed(e) => return Err(*e),
            Stage::Start => {}
        }
        if names.len() != self.c.expected_columns {
            let e = ColumnMismatch {
                expected: self.c.expected_columns,
                actual: names.len(),
            };
            self.stage = Stage::Failed(e);
            return Err(e);
        }
        let plan = ResultPlan::new(self.c, names);
        let mut seen = HashSet::new();
        let mut numbers = Vec::new();
        let mut repeated = 0_u64;
        for (index, name) in names.iter().enumerate() {
            let Some(column) = plan.column(index) else {
                continue;
            };
            let is_sample = match column.role {
                Role::Value(_) => true,
                Role::HistogramBounds(_)
                | Role::HistogramBuckets(_)
                | Role::HistogramSum(_)
                | Role::HistogramCount(_) => true,
                Role::Label | Role::Discard => false,
            };
            if !is_sample {
                continue;
            }
            if !seen.insert(*name) {
                repeated = repeated.saturating_add(1);
            } else if let Role::Value(metric) = column.role {
                numbers.push(NumberColumn {
                    index,
                    column,
                    metric,
                });
            }
        }
        self.stage = Stage::Ready(Ready {
            plan,
            numbers,
            histograms: HistogramPlan::new(self.c, names),
            repeated,
        });
        Ok(())
    }

    /// Takes one row of the result, one value for each column.
    ///
    /// The labels come first (design section 6.3): a row that cannot be
    /// labelled is dropped with all its samples, and counted in
    /// [`Dropped::label`] or [`Dropped::label_too_long`]. Then each value
    /// column gives a sample, in the order of the result, and a histogram
    /// one more. A sample that cannot be converted is counted in
    /// [`Dropped::conversion`] and the others stay.
    ///
    /// Returns [`ControlFlow::Break`] when no row can change the outcome:
    /// the columns did not match, or [`columns`](Self::columns) has not run.
    /// A capped run goes on, as it still counts.
    pub fn row(&mut self, row: &[Value<'_>]) -> ControlFlow<()> {
        let Stage::Ready(ready) = &self.stage else {
            return ControlFlow::Break(());
        };
        let labels = match ready.plan.labels(row, self.max_label_len) {
            Ok(labels) => Arc::new(labels),
            Err(RowError::LabelTooLong) => {
                self.sink.dropped.label_too_long =
                    self.sink.dropped.label_too_long.saturating_add(1);
                return ControlFlow::Continue(());
            }
            Err(_) => {
                self.sink.dropped.label = self.sink.dropped.label.saturating_add(1);
                return ControlFlow::Continue(());
            }
        };
        let dropped = &mut self.sink.dropped;
        dropped.duplicate = dropped.duplicate.saturating_add(ready.repeated);
        for n in &ready.numbers {
            let sample = row
                .get(n.index)
                .and_then(|v| number(n.column, v).ok())
                .map(SampleValue::Number);
            match sample {
                Some(value) => self.sink.add(n.metric, &labels, value),
                None => dropped_conversion(&mut self.sink.dropped),
            }
        }
        for h in ready.histograms.iter() {
            // A histogram that cannot be stored only counts, so its value is
            // not built.
            let sample = if self.sink.is_full() {
                h.check(row).map(|()| SampleValue::Number(0.0))
            } else {
                h.value(row).map(|h| SampleValue::Histogram(Box::new(h)))
            };
            match sample {
                Ok(value) => self.sink.add(h.metric(), &labels, value),
                Err(_) => dropped_conversion(&mut self.sink.dropped),
            }
        }
        ControlFlow::Continue(())
    }

    /// The series that the builder holds, never more than
    /// [`Limits::max_series`].
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[must_use]
    pub fn held_series(&self) -> usize {
        self.sink.held()
    }

    /// Ends the run.
    #[must_use]
    pub fn finish(self) -> RunResult {
        let Sink {
            stored,
            stored_len,
            beyond,
            dropped,
            ..
        } = self.sink;
        if let Some(beyond) = beyond {
            let held = u64::try_from(stored_len).unwrap_or(u64::MAX);
            return RunResult {
                series: Vec::new(),
                dropped,
                capped_series: Some(held.saturating_add(beyond)),
            };
        }
        let mut series = Vec::new();
        for (metric, by_labels) in (0_u32..).zip(stored) {
            let start = series.len();
            series.extend(by_labels.into_iter().map(|(labels, value)| Series {
                metric,
                labels,
                value,
            }));
            // Equal labels cannot repeat within a metric, so the order is
            // total and the result does not depend on the hash map.
            if let Some(of_metric) = series.get_mut(start..) {
                of_metric.sort_unstable_by(|a, b| a.labels.cmp(&b.labels));
            }
        }
        RunResult {
            series,
            dropped,
            capped_series: None,
        }
    }
}

fn dropped_conversion(d: &mut Dropped) {
    d.conversion = d.conversion.saturating_add(1);
}

impl Sink {
    /// Whether no series can be stored any more: a sample is a duplicate or
    /// counts, and its value is not used.
    const fn is_full(&self) -> bool {
        self.beyond.is_some() || self.stored_len >= self.max_series
    }

    /// Adds a series unless the run has it. The limit is checked before
    /// anything is stored.
    fn add(&mut self, metric: u32, labels: &Arc<LabelSet>, value: SampleValue) {
        let full = self.is_full();
        let Some(of_metric) = usize::try_from(metric)
            .ok()
            .and_then(|i| self.stored.get_mut(i))
        else {
            return;
        };
        if of_metric.contains_key(labels) {
            self.dropped.duplicate = self.dropped.duplicate.saturating_add(1);
        } else if !full {
            of_metric.insert(Arc::clone(labels), value);
            self.stored_len = self.stored_len.saturating_add(1);
        } else {
            self.count_beyond();
        }
    }

    /// Counts a series over the limit. The first one frees the values of the
    /// stored series.
    fn count_beyond(&mut self) {
        if self.beyond.is_none() {
            for by_labels in &mut self.stored {
                for value in by_labels.values_mut() {
                    *value = SampleValue::Number(0.0);
                }
            }
        }
        self.beyond = Some(self.beyond.unwrap_or(0).saturating_add(1));
    }

    /// The series held: at most the limit.
    #[cfg(feature = "test-support")]
    fn held(&self) -> usize {
        self.stored_len
    }
}
