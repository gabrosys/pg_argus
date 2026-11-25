//! The snapshot: the series that an export sends (design sections 6.3, 6.4,
//! 6.5 and 6.9).
//!
//! A [`Snapshot`] keeps one entry per (query, database): the samples of its
//! last successful run, their start times, and their share of
//! `pg_argus.max_series_total`. [`Snapshot::apply`] takes the result of a run,
//! [`Snapshot::fail`] a run without one, and [`Snapshot::iter`] gives what is
//! exported.
//!
//! # Memory
//!
//! A series takes 32 bytes, and its labels, which the series of a row share.
//! On a 64-bit system, with the sizes that are asked of the allocator (glibc
//! adds 8 bytes to each allocation and rounds up to 16, at least 32):
//!
//! - A counter in a row with 2 labels and 20 counters: 32 bytes, and a
//!   twentieth of the labels (56 bytes and their text): 36 bytes with 16 bytes
//!   of text.
//! - A series with 4 labels of 32 bytes of its own: 32 + 64 + 128 = 224 bytes.
//! - A histogram with 15 bounds: 32 + 48 + 120 + 128 = 328 bytes, and its
//!   labels.
//! - A counter whose last value is NaN: 24 bytes more.
//!
//! An entry that is not exported keeps all of this. The entry itself takes
//! 72 bytes in a tree node, and its definition is shared by the databases of a
//! query.
//!
//! Which series are dropped as duplicates is one bit per exported series. It
//! is computed by the first reader after a change of the exported series, and
//! kept until the next one: an export of several requests, or a run that
//! gives the same series with new values, does not compute it again.
//! Computing it takes 8 bytes per exported series and 8 per exported entry
//! that has series, so at most 16 per series, freed at once.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::mem;
use std::ops::Bound;
use std::sync::atomic::{AtomicU32, Ordering as Memory};
use std::sync::{Arc, OnceLock};

use crate::convert::LabelSet;
use crate::convert::histogram::HistogramValue;
use crate::definition::{Compiled, Kind, MetricDef};
use crate::result::{RunResult, SampleValue, Series};

/// What identifies an entry. Entries are ordered by query, then by database.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryKey {
    /// The key of the query.
    pub query: Arc<str>,
    /// The name of the database.
    pub database: Arc<str>,
}

impl EntryKey {
    /// The key of `query` in `database`.
    #[must_use]
    pub fn new(query: impl Into<Arc<str>>, database: impl Into<Arc<str>>) -> Self {
        Self {
            query: query.into(),
            database: database.into(),
        }
    }
}

/// What the export needs of a query. The entries of a query share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryDef {
    /// [`Compiled::fingerprint`]
    pub fingerprint: [u8; 32],
    /// [`Compiled::metrics`]
    pub metrics: Vec<MetricDef>,
    /// [`Compiled::labels`]
    pub labels: Vec<String>,
}

impl QueryDef {
    /// The definition of a compiled query.
    #[must_use]
    pub fn new(c: &Compiled) -> Self {
        Self {
            fingerprint: c.fingerprint,
            metrics: c.metrics.clone(),
            labels: c.labels.clone(),
        }
    }

    fn metric(&self, index: u32) -> Option<&MetricDef> {
        self.metrics.get(usize::try_from(index).ok()?)
    }
}

/// What [`Snapshot::apply`] did with a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a capped run has another outcome"]
pub enum Applied {
    /// The entry holds the series of the result and is exported.
    Replaced,
    /// The result is capped: the outcome of the run is `capped`, and the
    /// entry is not exported.
    Capped,
}

/// Why a run gave no result. Each stops the export of its entry (design
/// section 6.9).
///
/// A run that is skipped because the previous one is still going, or by the
/// run budget, is no failure: it changes nothing and is not reported to the
/// snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunFailure {
    /// Outcome `error`.
    Error,
    /// Outcome `timeout`.
    Timeout,
    /// Outcome `denied`.
    Denied,
    /// Outcome `capped`, found before there was a result. A result that is
    /// capped goes to [`Snapshot::apply`].
    Capped,
    /// Outcome `skipped`: no worker slot was free in time.
    SkippedNoSlot,
    /// Outcome `skipped`: the role is a superuser.
    SkippedSuperuser,
}

/// The state of a counter whose last value is NaN.
#[derive(Debug)]
struct NanCounter {
    /// The NaN, bit by bit.
    value: f64,
    start: u64,
    /// The last value that is not NaN, or NaN when there was none.
    last: f64,
}

/// The sample of a series and its start time. The metric is in here because
/// it fits beside the tag.
#[derive(Debug)]
enum Sample {
    Gauge {
        metric: u32,
        value: f64,
    },
    /// A counter whose value is not NaN, and so is the last one.
    Counter {
        metric: u32,
        value: f64,
        start: u64,
    },
    NanCounter {
        metric: u32,
        state: Box<NanCounter>,
    },
    Histogram {
        metric: u32,
        value: Box<HistogramValue>,
        start: u64,
    },
}

impl Sample {
    const fn metric(&self) -> u32 {
        let (Self::Gauge { metric, .. }
        | Self::Counter { metric, .. }
        | Self::NanCounter { metric, .. }
        | Self::Histogram { metric, .. }) = self;
        *metric
    }

    const fn start(&self) -> Option<u64> {
        match self {
            Self::Gauge { .. } => None,
            Self::Counter { start, .. } | Self::Histogram { start, .. } => Some(*start),
            Self::NanCounter { state, .. } => Some(state.start),
        }
    }

    fn value(&self) -> SampleRef<'_> {
        match self {
            Self::Gauge { value, .. } | Self::Counter { value, .. } => SampleRef::Number(*value),
            Self::NanCounter { state, .. } => SampleRef::Number(state.value),
            Self::Histogram { value, .. } => SampleRef::Histogram(value),
        }
    }

    /// The last value of a counter that is not NaN.
    fn last(&self) -> Option<f64> {
        match self {
            Self::Counter { value, .. } => Some(*value),
            Self::NanCounter { state, .. } if !state.last.is_nan() => Some(state.last),
            _ => None,
        }
    }

    /// The sample of a run observed at `observed`. `old` is the sample that
    /// the series had, and its observation.
    fn new(
        metric: u32,
        kind: Option<Kind>,
        value: SampleValue,
        observed: u64,
        old: Option<(&Self, u64)>,
    ) -> Self {
        let start = |reset: bool| match old {
            Some((_, previous)) if reset => previous.min(observed),
            Some((sample, _)) => sample.start().map_or(observed, |s| s.min(observed)),
            None => observed,
        };
        match value {
            SampleValue::Histogram(value) => {
                let reset = match old {
                    Some((Self::Histogram { value: last, .. }, _)) => value.count < last.count,
                    _ => false,
                };
                Self::Histogram {
                    metric,
                    value,
                    start: start(reset),
                }
            }
            SampleValue::Number(value) if kind == Some(Kind::Counter) => {
                let last = old.and_then(|(sample, _)| sample.last());
                // Not lower when the value is NaN.
                let start = start(last.is_some_and(|last| value < last));
                if value.is_nan() {
                    Self::NanCounter {
                        metric,
                        state: Box::new(NanCounter {
                            value,
                            start,
                            last: last.unwrap_or(f64::NAN),
                        }),
                    }
                } else {
                    Self::Counter {
                        metric,
                        value,
                        start,
                    }
                }
            }
            SampleValue::Number(value) => Self::Gauge { metric, value },
        }
    }
}

#[derive(Debug)]
struct Stored {
    labels: Arc<LabelSet>,
    sample: Sample,
}

const _: () = assert!(size_of::<Stored>() <= 32, "a series takes 32 bytes");

impl Stored {
    /// Compares in the order of [`RunResult::series`].
    fn cmp_series(&self, metric: u32, labels: &LabelSet) -> Ordering {
        (self.sample.metric(), &*self.labels).cmp(&(metric, labels))
    }
}

#[derive(Debug)]
struct Entry {
    def: Arc<QueryDef>,
    /// The series of the last successful run. Their number is the share of
    /// the entry.
    series: Box<[Stored]>,
    /// The observation of that run. It is the observation before for all of
    /// `series`, because a series that a run does not give starts again.
    observed: u64,
    exported: bool,
    /// The place of the first series among those of all exported entries.
    /// [`View::new`] sets it, and it holds as long as that view. It is here
    /// so that the view needs no table of it.
    place: AtomicU32,
}

impl Entry {
    fn place(&self) -> usize {
        usize::try_from(self.place.load(Memory::Relaxed)).unwrap_or(usize::MAX)
    }

    /// The metric of a series, and its attributes.
    fn identity<'a>(&'a self, series: &'a Stored) -> Option<(&'a MetricDef, Labels<'a>)> {
        let metric = self.def.metric(series.sample.metric())?;
        let labels = Labels {
            names: &self.def.labels,
            values: &series.labels,
        };
        Some((metric, labels))
    }
}

/// The attributes of an exported series, in YAML order.
#[derive(Debug, Clone, Copy)]
pub struct Labels<'a> {
    names: &'a [String],
    values: &'a Arc<LabelSet>,
}

impl<'a> Labels<'a> {
    /// The number of attributes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.names.len().min(self.values.len())
    }

    /// Whether there is no attribute.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The attributes as names and values.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a str)> + use<'a> {
        self.names
            .iter()
            .map(String::as_str)
            .zip(self.values.iter())
    }

    /// Whether the two have the same attributes, in any order. No name is
    /// there twice.
    fn same(&self, other: &Self) -> bool {
        if self.names == other.names {
            return self.values == other.values;
        }
        self.len() == other.len()
            && self
                .iter()
                .all(|mine| other.iter().any(|theirs| mine == theirs))
    }
}

/// The value of an exported series.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SampleRef<'a> {
    /// A counter or a gauge.
    Number(f64),
    /// A histogram.
    Histogram(&'a HistogramValue),
}

/// A series that is exported.
#[derive(Debug, Clone, Copy)]
pub struct Exported<'a> {
    /// The entry of the series.
    pub key: &'a EntryKey,
    /// The metric.
    pub metric: &'a MetricDef,
    /// Its index in the definition.
    metric_index: u32,
    /// The attributes.
    pub labels: Labels<'a>,
    /// The sample.
    pub value: SampleRef<'a>,
    /// The start time of a counter or histogram, in nanoseconds of the system
    /// clock: never later than the observation of the sample.
    pub start_unix_nanos: Option<u64>,
}

impl Exported<'_> {
    /// Where the series is.
    #[must_use]
    pub fn position(&self) -> Position {
        Position {
            key: self.key.clone(),
            metric: self.metric_index,
            labels: Arc::clone(self.labels.values),
        }
    }

    /// Whether the series comes after `position` in the order of the export.
    #[must_use]
    pub fn is_after(&self, position: &Position) -> bool {
        (self.key, self.metric_index, self.labels.values)
            > (&position.key, position.metric, &position.labels)
    }
}

/// The place of a series in the order of the export, for an export that goes
/// on later ([`Snapshot::iter_after`], design section 9.3).
///
/// It is the identity of the series, not an index, and borrows nothing, so
/// the snapshot may change in between. The export goes on with what comes
/// after it in the order of the snapshot at that time:
///
/// - A series that stays is on the same side of the position, whatever is
///   added to its entry or removed from it.
/// - The series of the position may be gone, or its whole entry, or the entry
///   no longer exported: what comes after its place follows.
/// - A changed definition numbers its metrics anew, so after a reload the
///   place in that entry is only approximate. Its series are new ones (design
///   section 6.5).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    /// The entry.
    pub key: EntryKey,
    /// The index of the metric in the definition.
    pub metric: u32,
    /// The label values.
    pub labels: Arc<LabelSet>,
}

/// The samples to export (design section 6.9). See the [module](self) for its
/// memory.
#[derive(Debug)]
pub struct Snapshot {
    max_series_total: usize,
    entries: BTreeMap<EntryKey, Entry>,
    /// The series of all entries.
    total: usize,
    /// What is dropped, unset by every change of the exported series.
    view: OnceLock<View>,
}

impl Snapshot {
    /// An empty snapshot that holds at most `max_series_total` series, and
    /// never more than [`u32::MAX`].
    #[must_use]
    pub fn new(max_series_total: usize) -> Self {
        let mut snapshot = Self {
            max_series_total: 0,
            entries: BTreeMap::new(),
            total: 0,
            view: OnceLock::new(),
        };
        snapshot.set_max_series_total(max_series_total);
        snapshot
    }

    /// Changes the limit of [`new`](Self::new), for planning that reserves
    /// room for self-metrics. Nothing that is held is dropped: a limit below
    /// [`series_total`](Self::series_total) makes the next calls of
    /// [`apply`](Self::apply) capped until entries are replaced by smaller
    /// results or removed.
    pub fn set_max_series_total(&mut self, max_series_total: usize) {
        let most = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
        self.max_series_total = max_series_total.min(most);
    }

    /// Takes the result of a run that ended, observed at
    /// `observed_unix_nanos` (the start of the run by the system clock).
    /// `result` is as [`RunBuilder::finish`] gives it, with indexes of
    /// `def.metrics`. One that is not sorted is sorted first.
    ///
    /// The result replaces the entry, also when it has no series. Start times
    /// follow design section 6.4: a counter or histogram series starts at the
    /// observation of its first sample, and a value lower than the last one
    /// that is not NaN (the count of a histogram) moves the start to the
    /// observation before. A series that is not in the result loses its
    /// start time.
    ///
    /// When the system clock went back, the start can be later than the new
    /// observation. It then becomes that observation, also when the value is
    /// lower, and stays there when the clock returns.
    ///
    /// The result is capped when it says so, or when the series of all
    /// entries would be more than the limit, where those that the entry holds
    /// now do not count. This is decided before anything is allocated. The
    /// entry then stops being exported and keeps its series, start times and
    /// share until its next successful run. A capped run of an unknown entry
    /// makes none.
    ///
    /// When the fingerprint of `def` is not that of the entry, the entry
    /// starts fresh: its series and start times go, also when the result is
    /// capped.
    ///
    /// [`RunBuilder::finish`]: crate::result::RunBuilder::finish
    pub fn apply(
        &mut self,
        key: EntryKey,
        def: Arc<QueryDef>,
        observed_unix_nanos: u64,
        result: RunResult,
    ) -> Applied {
        let held = self.entries.get(&key);
        let share = held.map_or(0, |e| e.series.len());
        let same_query = held.filter(|e| e.def.fingerprint == def.fingerprint);
        let total = self
            .total
            .saturating_sub(share)
            .saturating_add(result.series.len());
        if result.capped_series.is_some() || total > self.max_series_total {
            if same_query.is_some() {
                self.stop(&key);
            } else {
                self.remove(&key);
            }
            return Applied::Capped;
        }
        let len = result.series.len();
        let mut matched = 0_usize;
        let series = merge(same_query, &def, observed_unix_nanos, result, &mut matched);
        // The same series as before: what is dropped is the same too.
        let unchanged =
            same_query.is_some_and(|e| e.exported && e.series.len() == len && matched == len);
        let place = match same_query {
            Some(e) if unchanged => e.place.load(Memory::Relaxed),
            _ => {
                self.view.take();
                0
            }
        };
        self.total = total;
        self.entries.insert(
            key,
            Entry {
                def,
                series,
                observed: observed_unix_nanos,
                exported: true,
                place: AtomicU32::new(place),
            },
        );
        Applied::Replaced
    }

    /// Takes a run that gave no result. The entry stops being exported, and
    /// keeps its series, start times and share of the total until its next
    /// successful run. Without such an entry nothing happens.
    pub fn fail(&mut self, key: &EntryKey, failure: RunFailure) {
        match failure {
            RunFailure::Error
            | RunFailure::Timeout
            | RunFailure::Denied
            | RunFailure::Capped
            | RunFailure::SkippedNoSlot
            | RunFailure::SkippedSuperuser => self.stop(key),
        }
    }

    /// Removes the entries for which `keep` is false, with their start times
    /// and shares. `keep` gets the key and the fingerprint of an entry, so
    /// that a reload can drop the entries of a changed query.
    pub fn retain(&mut self, keep: &dyn Fn(&EntryKey, &[u8; 32]) -> bool) {
        let mut exported = false;
        let mut total = self.total;
        self.entries.retain(|key, entry| {
            let kept = keep(key, &entry.def.fingerprint);
            if !kept {
                exported |= entry.exported;
                total = total.saturating_sub(entry.series.len());
            }
            kept
        });
        self.total = total;
        if exported {
            self.view.take();
        }
    }

    /// The series that count against the limit: those of all entries, also of
    /// the ones that are not exported, and also the duplicates.
    #[must_use]
    pub const fn series_total(&self) -> usize {
        self.total
    }

    /// How many series [`iter`](Self::iter) leaves out now, because an
    /// earlier one has the same metric name and attributes, or has the metric
    /// name with another instrument kind. It is not a sum over time.
    #[must_use]
    pub fn dropped_duplicates(&self) -> usize {
        self.view().count
    }

    /// The exported series, by query, database, metric and labels.
    ///
    /// Of the series with the same metric name and attributes, whatever the
    /// order of the attributes, the first is exported. The first series with
    /// a metric name decides its instrument kind, and those of another kind
    /// are left out. Both hold within an entry too. See
    /// [`dropped_duplicates`](Self::dropped_duplicates).
    pub fn iter(&self) -> impl Iterator<Item = Exported<'_>> {
        self.export(None)
    }

    /// The exported series after `position`, to the end of the order. An
    /// export that began there ends with those of [`iter`](Self::iter) until
    /// the first that [is after](Exported::is_after) it.
    pub fn iter_after<'a>(
        &'a self,
        position: &Position,
    ) -> impl Iterator<Item = Exported<'a>> + use<'a> {
        self.export(Some(position))
    }

    fn export<'a>(
        &'a self,
        after: Option<&Position>,
    ) -> impl Iterator<Item = Exported<'a>> + use<'a> {
        let view = self.view();
        // The entry to begin with, and the series to skip in it.
        let (from, mut skip) = match after {
            None => (Bound::Unbounded, 0),
            Some(p) => {
                let here = self.entries.get(&p.key).filter(|e| e.exported);
                let skip = here.map_or(0, |e| {
                    e.series
                        .partition_point(|s| s.cmp_series(p.metric, &p.labels) != Ordering::Greater)
                });
                (Bound::Included(&p.key), skip)
            }
        };
        exported(self.entries.range((from, Bound::Unbounded))).flat_map(move |(key, entry)| {
            entry
                .series
                .iter()
                .zip(entry.place()..)
                .skip(mem::take(&mut skip))
                .filter(|(_, place)| !view.is_dropped(*place))
                .filter_map(move |(stored, _)| {
                    let (metric, labels) = entry.identity(stored)?;
                    Some(Exported {
                        key,
                        metric,
                        metric_index: stored.sample.metric(),
                        labels,
                        value: stored.sample.value(),
                        start_unix_nanos: stored.sample.start(),
                    })
                })
        })
    }

    fn view(&self) -> &View {
        self.view.get_or_init(|| View::new(&self.entries))
    }

    fn stop(&mut self, key: &EntryKey) {
        if let Some(entry) = self.entries.get_mut(key)
            && mem::take(&mut entry.exported)
        {
            self.view.take();
        }
    }

    fn remove(&mut self, key: &EntryKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.total = self.total.saturating_sub(entry.series.len());
            self.view.take();
        }
    }
}

fn exported<'a>(
    entries: impl Iterator<Item = (&'a EntryKey, &'a Entry)>,
) -> impl Iterator<Item = (&'a EntryKey, &'a Entry)> {
    entries.filter(|(_, entry)| entry.exported)
}

const fn order(series: &Series) -> (u32, &Arc<LabelSet>) {
    (series.metric, &series.labels)
}

/// The series of `result`, with the start times of those that `old` has.
/// Both are sorted the same way, so they are read side by side. `matched`
/// gets the number of series that both have.
fn merge(
    old: Option<&Entry>,
    def: &QueryDef,
    observed: u64,
    result: RunResult,
    matched: &mut usize,
) -> Box<[Stored]> {
    let (held, previous) = old.map_or((&[][..], 0), |e| (&*e.series, e.observed));
    let mut held = held.iter().peekable();
    let mut series = result.series;
    // The order is what the merge and the positions rest on.
    if !series.is_sorted_by(|a, b| order(a) <= order(b)) {
        series.sort_by(|a, b| order(a).cmp(&order(b)));
    }
    series
        .into_iter()
        .map(|new| {
            while held
                .next_if(|o| o.cmp_series(new.metric, &new.labels) == Ordering::Less)
                .is_some()
            {}
            let before = held.next_if(|o| o.cmp_series(new.metric, &new.labels) == Ordering::Equal);
            if before.is_some() {
                *matched = matched.saturating_add(1);
            }
            Stored {
                sample: Sample::new(
                    new.metric,
                    def.metric(new.metric).map(|m| m.kind),
                    new.value,
                    observed,
                    before.map(|o| (&o.sample, previous)),
                ),
                labels: new.labels,
            }
        })
        .collect()
}

/// Which of the exported series are left out. A series is its place among the
/// series of all exported entries, in the order of the export.
#[derive(Debug)]
struct View {
    /// One bit per series.
    dropped: Box<[u64]>,
    count: usize,
}

/// A hash and the series it is of, 8 bytes. The order puts equal hashes
/// together, and of those the first series first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Hashed {
    hash: u32,
    series: u32,
}

impl Hashed {
    /// The total of a snapshot is at most `u32::MAX`, so `series` fits.
    fn new(hash: u64, series: usize) -> Option<Self> {
        Some(Self {
            hash: u32::try_from(hash >> 32).ok()?,
            series: u32::try_from(series).ok()?,
        })
    }

    fn series(self) -> usize {
        usize::try_from(self.series).unwrap_or(usize::MAX)
    }
}

impl View {
    fn new(entries: &BTreeMap<EntryKey, Entry>) -> Self {
        let places = Places::new(entries);
        let mut view = Self {
            dropped: vec![0; places.len.div_ceil(64)].into_boxed_slice(),
            count: 0,
        };
        // One buffer for both passes.
        let mut hashed = Vec::with_capacity(places.len);
        let hasher = RandomState::new();
        view.drop_kinds(&places, &mut hashed, &hasher);
        hashed.clear();
        view.drop_repeated(&places, &mut hashed, &hasher);
        view
    }

    fn is_dropped(&self, series: usize) -> bool {
        self.dropped
            .get(series / 64)
            .is_some_and(|word| word & bit(series) != 0)
    }

    fn set_dropped(&mut self, series: usize) {
        if let Some(word) = self.dropped.get_mut(series / 64) {
            if *word & bit(series) == 0 {
                self.count = self.count.saturating_add(1);
            }
            *word |= bit(series);
        }
    }

    /// Drops the series whose metric name an earlier one has with another
    /// kind. One hash stands for the series of a metric in an entry.
    fn drop_kinds(&mut self, places: &Places<'_>, hashed: &mut Vec<Hashed>, hasher: &RandomState) {
        for (first, entry) in places.entries() {
            let mut start = first;
            for group in entry.series.chunk_by(same_metric) {
                if let Some((metric, _)) = group.first().and_then(|s| entry.identity(s)) {
                    hashed.extend(Hashed::new(hasher.hash_one(&metric.name), start));
                }
                start = start.saturating_add(group.len());
            }
        }
        hashed.sort_unstable();
        for equal in hashed.chunk_by(|a, b| a.hash == b.hash) {
            for item in equal.iter().skip(1) {
                let Some((metric, _)) = places.identity(item.series()) else {
                    continue;
                };
                // The first with the name; a hash that collides is passed by.
                let first = equal
                    .iter()
                    .filter_map(|other| places.identity(other.series()))
                    .find(|(other, _)| other.name == metric.name);
                if first.is_some_and(|(other, _)| other.kind != metric.kind) {
                    for series in places.group(item.series()) {
                        self.set_dropped(series);
                    }
                }
            }
        }
    }

    /// Drops the series that have the name and attributes of an earlier one.
    fn drop_repeated(
        &mut self,
        places: &Places<'_>,
        hashed: &mut Vec<Hashed>,
        hasher: &RandomState,
    ) {
        for (first, entry) in places.entries() {
            let mut start = first;
            for group in entry.series.chunk_by(same_metric) {
                let mut name = None;
                for (series, stored) in (start..).zip(group) {
                    if self.is_dropped(series) {
                        continue;
                    }
                    let Some((metric, labels)) = entry.identity(stored) else {
                        continue;
                    };
                    let name = *name.get_or_insert_with(|| hasher.hash_one(&metric.name));
                    // A sum, so that the order of the attributes does not matter.
                    let hash = labels
                        .iter()
                        .map(|label| hasher.hash_one(label))
                        .fold(name, u64::wrapping_add);
                    hashed.extend(Hashed::new(hash, series));
                }
                start = start.saturating_add(group.len());
            }
        }
        hashed.sort_unstable();
        for equal in hashed.chunk_by(|a, b| a.hash == b.hash) {
            for (n, item) in equal.iter().enumerate().skip(1) {
                let Some((metric, labels)) = places.identity(item.series()) else {
                    continue;
                };
                // Of many that are the same, the first one matches.
                let repeated = equal
                    .iter()
                    .take(n)
                    .filter_map(|other| places.identity(other.series()))
                    .any(|(m, l)| m.name == metric.name && l.same(&labels));
                if repeated {
                    self.set_dropped(item.series());
                }
            }
        }
    }
}

const fn bit(series: usize) -> u64 {
    1 << (series % 64)
}

fn same_metric(a: &Stored, b: &Stored) -> bool {
    a.sample.metric() == b.sample.metric()
}

/// The exported entries that have series, in the order of the export.
struct Places<'a> {
    entries: Vec<&'a Entry>,
    /// The series of all of them.
    len: usize,
}

impl<'a> Places<'a> {
    /// Sets the place of every exported entry.
    fn new(entries: &'a BTreeMap<EntryKey, Entry>) -> Self {
        let mut len = 0_usize;
        let mut with_series = 0_usize;
        for (_, entry) in exported(entries.iter()) {
            // The total of a snapshot is at most `u32::MAX`.
            let place = u32::try_from(len).unwrap_or(u32::MAX);
            entry.place.store(place, Memory::Relaxed);
            len = len.saturating_add(entry.series.len());
            with_series = with_series.saturating_add(usize::from(!entry.series.is_empty()));
        }
        let mut places = Vec::with_capacity(with_series);
        places.extend(
            exported(entries.iter())
                .map(|(_, entry)| entry)
                .filter(|entry| !entry.series.is_empty()),
        );
        Self {
            entries: places,
            len,
        }
    }

    fn entries(&self) -> impl Iterator<Item = (usize, &'a Entry)> {
        self.entries.iter().map(|entry| (entry.place(), *entry))
    }

    /// The entry of a series, and the index of the series in it.
    fn find(&self, series: usize) -> Option<(&'a Entry, usize)> {
        let after = self.entries.partition_point(|e| e.place() <= series);
        let entry = *self.entries.get(after.checked_sub(1)?)?;
        Some((entry, series.checked_sub(entry.place())?))
    }

    fn identity(&self, series: usize) -> Option<(&'a MetricDef, Labels<'a>)> {
        let (entry, index) = self.find(series)?;
        entry.identity(entry.series.get(index)?)
    }

    /// The places from `series` on that have its metric, within its entry.
    fn group(&self, series: usize) -> impl Iterator<Item = usize> + use<'a> {
        let rest = self
            .find(series)
            .and_then(|(entry, index)| entry.series.get(index..))
            .unwrap_or_default();
        let len = rest.chunk_by(same_metric).next().map_or(0, <[Stored]>::len);
        (series..).take(len)
    }
}
