//! The snapshot: the series that an export sends (design sections 6.3, 6.4,
//! 6.5 and 6.9).

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::hash::BuildHasher;
use std::mem;
use std::ops::Bound;
use std::sync::atomic::{AtomicU32, Ordering as Memory};
use std::sync::{Arc, OnceLock};

use crate::convert::LabelSet;
use crate::convert::histogram::HistogramValue;
use crate::definition::{Compiled, Kind, MetricDef, of_shape};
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

/// What an entry holds, which decides how its series are limited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryClass {
    /// The series of a query, within
    /// [`Snapshot::query_series_limit`].
    Query,
    /// Self-metrics (design section 10.1), which are never rejected and use
    /// the [reserve](Snapshot::set_reserved).
    SelfMetrics,
}

/// What the export needs of a query, or of a set of self-metrics. The entries
/// of a query share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryDef {
    /// What identifies the definition: [`Compiled::fingerprint`] for a query.
    pub fingerprint: [u8; 32],
    /// [`Compiled::metrics`]
    pub metrics: Vec<MetricDef>,
    /// [`Compiled::labels`]. No name is there twice.
    pub labels: Vec<String>,
    /// What an entry with this definition holds.
    pub class: EntryClass,
}

impl QueryDef {
    /// The definition of a compiled query.
    #[must_use]
    pub fn new(c: &Compiled) -> Self {
        Self {
            fingerprint: c.fingerprint,
            metrics: c.metrics.clone(),
            labels: c.labels.clone(),
            class: EntryClass::Query,
        }
    }

    /// The definition of self-metrics. Their entry needs a key that no query
    /// has, for example one with an empty database name.
    #[must_use]
    pub fn self_metrics(metrics: Vec<MetricDef>, labels: Vec<String>) -> Self {
        Self {
            fingerprint: of_shape(&metrics, &labels),
            metrics,
            labels,
            class: EntryClass::SelfMetrics,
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
    /// The result is not of the definition the entry was last told to hold, or
    /// there is no such entry: it is discarded (design section 6.5).
    Outdated,
}

/// What [`Snapshot::fail`] did with a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failed {
    /// The entry is not exported.
    Stopped,
    /// The run is not of the definition that the entry was last told to hold,
    /// or there is no such entry: nothing changed.
    Outdated,
}

/// The sample of a series and its start time. The metric is in here because
/// it fits beside the tag.
#[derive(Debug)]
enum Sample {
    Gauge {
        metric: u32,
        value: f64,
    },
    Counter {
        metric: u32,
        value: f64,
        start: u64,
        /// The last value that is not NaN, or NaN when there was none.
        last: f64,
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
        | Self::Histogram { metric, .. }) = self;
        *metric
    }

    const fn start(&self) -> Option<u64> {
        match self {
            Self::Gauge { .. } => None,
            Self::Counter { start, .. } | Self::Histogram { start, .. } => Some(*start),
        }
    }

    fn value(&self) -> SampleRef<'_> {
        match self {
            Self::Gauge { value, .. } | Self::Counter { value, .. } => SampleRef::Number(*value),
            Self::Histogram { value, .. } => SampleRef::Histogram(value),
        }
    }

    /// The bytes that a sample takes besides [`Stored`], as
    /// [`new`](Self::new) stores it.
    fn heap_bytes(value: &SampleValue) -> usize {
        match value {
            SampleValue::Histogram(h) => size_of::<HistogramValue>().saturating_add(h.heap_bytes()),
            SampleValue::Number(_) => 0,
        }
    }

    fn last(&self) -> Option<f64> {
        match self {
            Self::Counter { last, .. } if !last.is_nan() => Some(*last),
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
                Self::Counter {
                    metric,
                    value,
                    start,
                    last: if value.is_nan() {
                        last.unwrap_or(f64::NAN)
                    } else {
                        value
                    },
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

const _: () = assert!(size_of::<Stored>() <= 40, "a series takes 40 bytes");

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
    /// [`stored_bytes`] of `series`, zero for self-metrics.
    bytes: usize,
    /// The observation of that run. It is the observation before for all of
    /// `series`, because a series that a run does not give starts again.
    observed: u64,
    exported: bool,
    /// Set by [`View::new`] and valid as long as that view, so that the view
    /// needs no table of places.
    place: AtomicU32,
}

impl Entry {
    fn empty(def: Arc<QueryDef>) -> Self {
        Self {
            def,
            series: Box::default(),
            bytes: 0,
            observed: 0,
            exported: false,
            place: AtomicU32::new(0),
        }
    }

    fn share(&self) -> Share {
        Share {
            series: self.series.len(),
            bytes: self.bytes,
        }
    }

    fn place(&self) -> usize {
        usize::try_from(self.place.load(Memory::Relaxed)).unwrap_or(usize::MAX)
    }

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
        self.place() > (&position.key, position.metric, &position.labels)
    }

    /// [`position`](Self::position), borrowed.
    pub(crate) const fn place(&self) -> (&EntryKey, u32, &Arc<LabelSet>) {
        (self.key, self.metric_index, self.labels.values)
    }
}

/// The place of a series in the order of the export, for an export that goes
/// on later. An identity, not an index, so the snapshot may change in between.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    /// The entry.
    pub key: EntryKey,
    /// The index of the metric in the definition.
    pub metric: u32,
    /// The label values.
    pub labels: Arc<LabelSet>,
}

/// The samples to export (design section 6.9). Fingerprints have no order,
/// so a result is outdated exactly when its fingerprint is not the one held.
#[derive(Debug)]
pub struct Snapshot {
    max_series_total: usize,
    max_bytes: usize,
    /// The room kept for self-metrics.
    reserved: usize,
    entries: BTreeMap<EntryKey, Entry>,
    totals: Totals,
    /// What is dropped, unset by every change of the exported series.
    view: OnceLock<Arc<View>>,
}

/// What an entry, or a result in its place, counts against the limits.
#[derive(Debug, Clone, Copy, Default)]
struct Share {
    series: usize,
    bytes: usize,
}

impl Share {
    /// The total of which `before` is replaced by `after`.
    const fn replace(self, before: Self, after: Self) -> Self {
        Self {
            series: replace(self.series, before.series, after.series),
            bytes: replace(self.bytes, before.bytes, after.bytes),
        }
    }
}

const fn replace(total: usize, before: usize, after: usize) -> usize {
    total.saturating_sub(before).saturating_add(after)
}

/// One that takes no more than the entry holds pushes nothing over, wherever
/// the total is.
const fn pushes_over(total: usize, held: usize, new: usize, limit: usize) -> bool {
    new > held && replace(total, held, new) > limit
}

#[derive(Debug, Clone, Copy, Default)]
struct Totals {
    queries: Share,
    self_metrics: Share,
}

impl Totals {
    const fn change(&mut self, class: EntryClass, before: Share, after: Share) {
        let total = match class {
            EntryClass::Query => &mut self.queries,
            EntryClass::SelfMetrics => &mut self.self_metrics,
        };
        *total = total.replace(before, after);
    }
}

impl Snapshot {
    /// The default of `pg_argus.max_snapshot_bytes` (design section 4.3).
    pub const DEFAULT_MAX_BYTES: usize = 32 * 1024 * 1024;

    /// An empty snapshot that holds at most `max_series_total` series, and never
    /// more than [`u32::MAX`].
    #[must_use]
    pub fn new(max_series_total: usize) -> Self {
        let mut snapshot = Self {
            max_series_total: 0,
            max_bytes: Self::DEFAULT_MAX_BYTES,
            reserved: 0,
            entries: BTreeMap::new(),
            totals: Totals::default(),
            view: OnceLock::new(),
        };
        snapshot.set_max_series_total(max_series_total);
        snapshot
    }

    /// Changes `pg_argus.max_series_total`. Nothing held is dropped: the total
    /// comes down as results get smaller and entries are removed.
    pub fn set_max_series_total(&mut self, max_series_total: usize) {
        let most = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
        self.max_series_total = max_series_total.min(most);
    }

    /// Changes `pg_argus.max_snapshot_bytes`, the limit of
    /// [`bytes_total`](Self::bytes_total).
    pub const fn set_max_bytes(&mut self, max_bytes: usize) {
        self.max_bytes = max_bytes;
    }

    /// Keeps room for `series` series of self-metrics (design section 6.9).
    pub const fn set_reserved(&mut self, series: usize) {
        self.reserved = series;
    }

    /// The series that the queries may have now; zero when a plan leaves no
    /// room for queries.
    #[must_use]
    pub fn query_series_limit(&self) -> usize {
        self.max_series_total
            .saturating_sub(self.reserved.max(self.totals.self_metrics.series))
    }

    /// Tells the entry of `key` to hold `def`, and makes the entry when there is
    /// none.
    pub fn hold(&mut self, key: EntryKey, def: Arc<QueryDef>) {
        let Some(entry) = self.entries.get_mut(&key) else {
            self.entries.insert(key, Entry::empty(def));
            return;
        };
        if entry.def == def {
            entry.def = def;
            return;
        }
        self.totals
            .change(entry.def.class, entry.share(), Share::default());
        if entry.exported {
            self.view.take();
        }
        *entry = Entry::empty(def);
    }

    /// Takes the result of a run, observed at `observed_unix_nanos` (the start
    /// of the run by the system clock); see design sections 6.4 and 6.9.
    pub fn apply(
        &mut self,
        key: &EntryKey,
        fingerprint: &[u8; 32],
        observed_unix_nanos: u64,
        result: RunResult,
    ) -> Applied {
        let limit = self.query_series_limit();
        let Some(entry) = self.entries.get_mut(key) else {
            return Applied::Outdated;
        };
        if entry.def.fingerprint != *fingerprint {
            return Applied::Outdated;
        }
        let (total, held) = (self.totals.queries, entry.share());
        let mut new = Share {
            series: result.series.len(),
            bytes: 0,
        };
        let mut over = false;
        if entry.def.class == EntryClass::Query && result.capped_series.is_none() {
            over = pushes_over(total.series, held.series, new.series, limit);
            if !over {
                new.bytes = stored_bytes(&result.series);
                over = pushes_over(total.bytes, held.bytes, new.bytes, self.max_bytes);
            }
        }
        if result.capped_series.is_some() || over {
            self.stop(key);
            return Applied::Capped;
        }
        let mut matched = 0_usize;
        let series = merge(entry, observed_unix_nanos, result, &mut matched);
        // The same series as before: what is dropped is the same too.
        let unchanged = entry.exported && held.series == new.series && matched == new.series;
        entry.series = series;
        entry.bytes = new.bytes;
        entry.observed = observed_unix_nanos;
        entry.exported = true;
        self.totals.change(entry.def.class, held, new);
        if !unchanged {
            self.view.take();
        }
        Applied::Replaced
    }

    /// Takes a run that gave no result. `fingerprint` is that of the definition
    /// that ran, as for [`apply`](Self::apply).
    pub fn fail(&mut self, key: &EntryKey, fingerprint: &[u8; 32]) -> Failed {
        let held = self
            .entries
            .get(key)
            .is_some_and(|e| e.def.fingerprint == *fingerprint);
        if !held {
            return Failed::Outdated;
        }
        self.stop(key);
        Failed::Stopped
    }

    /// Removes the entries of queries for which `keep` is false. Self-metrics
    /// stay: a superuser role, which drops every query, is reported by them.
    pub fn retain(&mut self, keep: &dyn Fn(&EntryKey, &[u8; 32]) -> bool) {
        let mut exported = false;
        let totals = &mut self.totals;
        self.entries.retain(|key, entry| {
            let kept =
                entry.def.class == EntryClass::SelfMetrics || keep(key, &entry.def.fingerprint);
            if !kept {
                exported |= entry.exported;
                totals.change(entry.def.class, entry.share(), Share::default());
            }
            kept
        });
        if exported {
            self.view.take();
        }
    }

    /// Makes the query entries those of a plan (design section 6.5): an entry
    /// of the same definition keeps its samples and start times, one of a
    /// changed definition starts empty, and one not planned is removed, so a
    /// later result of the older version is [`Applied::Outdated`].
    pub fn set_plan(&mut self, planned: Vec<(EntryKey, Arc<QueryDef>)>) {
        let held: BTreeMap<&EntryKey, [u8; 32]> =
            planned.iter().map(|(k, d)| (k, d.fingerprint)).collect();
        self.retain(&|key, fingerprint| held.get(key) == Some(fingerprint));
        drop(held);
        for (key, def) in planned {
            self.hold(key, def);
        }
    }

    /// The series that count against the limit: those of all queries, also of
    /// the entries that are not exported, and also the duplicates.
    #[must_use]
    pub const fn series_total(&self) -> usize {
        self.totals.queries.series
    }

    /// The bytes that the series of [`series_total`](Self::series_total)
    /// take. The [module](self) says what is counted.
    #[must_use]
    pub const fn bytes_total(&self) -> usize {
        self.totals.queries.bytes
    }

    /// The series of the self-metrics.
    #[must_use]
    pub const fn self_metrics_total(&self) -> usize {
        self.totals.self_metrics.series
    }

    /// How many series of an entry [`iter`](Self::iter) leaves out now. The
    /// level now, not a sum: a caller adds it once per export.
    #[must_use]
    pub fn dropped_duplicates(&self, key: &EntryKey) -> usize {
        let view = self.view();
        let Some(entry) = self.entries.get(key).filter(|e| e.exported) else {
            return 0;
        };
        (entry.place()..)
            .take(entry.series.len())
            .filter(|series| view.is_dropped(*series))
            .count()
    }

    /// [`dropped_duplicates`](Self::dropped_duplicates) of all entries.
    #[must_use]
    pub fn dropped_duplicates_total(&self) -> usize {
        self.view().count
    }

    /// The exported series, by query, database, metric and labels.
    pub fn iter(&self) -> impl Iterator<Item = Exported<'_>> {
        self.every(None)
            .filter_map(|(item, dropped)| (!dropped).then_some(item))
    }

    /// The series of the exported entries after `position`, and whether each
    /// is left out.
    pub(crate) fn every<'a>(
        &'a self,
        after: Option<&Position>,
    ) -> impl Iterator<Item = (Exported<'a>, bool)> + use<'a> {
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
                .filter_map(move |(stored, place)| {
                    let (metric, labels) = entry.identity(stored)?;
                    let item = Exported {
                        key,
                        metric,
                        metric_index: stored.sample.metric(),
                        labels,
                        value: stored.sample.value(),
                        start_unix_nanos: stored.sample.start(),
                    };
                    Some((item, view.is_dropped(place)))
                })
        })
    }

    fn view(&self) -> &Arc<View> {
        self.view.get_or_init(|| Arc::new(View::new(&self.entries)))
    }

    /// What is left out now. It is the same one, by address, until the
    /// exported series change.
    pub(crate) fn view_now(&self) -> Arc<View> {
        Arc::clone(self.view())
    }

    fn stop(&mut self, key: &EntryKey) {
        if let Some(entry) = self.entries.get_mut(key)
            && mem::take(&mut entry.exported)
        {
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

fn stored_bytes(series: &[Series]) -> usize {
    let mut shared = HashSet::new();
    let mut bytes = size_of::<Stored>().saturating_mul(series.len());
    for s in series {
        bytes = bytes.saturating_add(Sample::heap_bytes(&s.value));
        // The series of a row share their set, and are not next to each
        // other. A set that nothing else holds needs no look.
        if Arc::strong_count(&s.labels) == 1 || shared.insert(Arc::as_ptr(&s.labels)) {
            bytes = bytes
                .saturating_add(ARC_LABELS)
                .saturating_add(s.labels.heap_bytes());
        }
    }
    bytes
}

/// An `Arc<LabelSet>` allocates its two counts with the set.
const ARC_LABELS: usize = 2 * size_of::<usize>() + size_of::<LabelSet>();

/// Both are sorted the same way, so they are read side by side.
fn merge(entry: &Entry, observed: u64, result: RunResult, matched: &mut usize) -> Box<[Stored]> {
    let def = &entry.def;
    let mut held = entry.series.iter().peekable();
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
                    before.map(|o| (&o.sample, entry.observed)),
                ),
                labels: new.labels,
            }
        })
        .collect()
}

/// Which of the exported series are left out. A series is its place among the
/// series of all exported entries, in the order of the export.
#[derive(Debug)]
pub(crate) struct View {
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
    /// `None` for a series past `u32::MAX`, which no process has the memory
    /// for: it is not dropped.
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

    /// Drops the series whose metric name one that wins over it
    /// ([`Places::rank`]) has with another kind. One hash stands for the
    /// series of a metric in an entry.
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
        let mut named = Vec::new();
        for equal in hashed.chunk_by(|a, b| a.hash == b.hash) {
            if equal.len() < 2 {
                continue;
            }
            named.clear();
            named.extend(equal.iter().filter_map(|item| {
                let (metric, _) = places.identity(item.series())?;
                Some((metric, places.rank(item.series()), item.series()))
            }));
            // By name, so that a hash that collides is passed by, and of a
            // name the first one first.
            named.sort_unstable_by(|(a, a_rank, _), (b, b_rank, _)| {
                a.name.cmp(&b.name).then(a_rank.cmp(b_rank))
            });
            for same in named.chunk_by(|(a, ..), (b, ..)| a.name == b.name) {
                let Some((first, ..)) = same.first() else {
                    continue;
                };
                for (metric, _, series) in same {
                    if metric.kind != first.kind {
                        for series in places.group(*series) {
                            self.set_dropped(series);
                        }
                    }
                }
            }
        }
    }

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
        let mut ranked = Vec::new();
        let mut kept: Vec<(&MetricDef, Labels<'_>)> = Vec::new();
        for equal in hashed.chunk_by(|a, b| a.hash == b.hash) {
            if equal.len() < 2 {
                continue;
            }
            ranked.clear();
            ranked.extend(
                equal
                    .iter()
                    .map(|item| (places.rank(item.series()), item.series())),
            );
            ranked.sort_unstable();
            // The first in rank of each name and labels that the hash stands
            // for: more than one only for a hash that collides. Being the
            // same is transitive, so a series repeats one of these or none.
            kept.clear();
            for &(_, series) in &ranked {
                let Some((metric, labels)) = places.identity(series) else {
                    continue;
                };
                if kept
                    .iter()
                    .any(|(m, l)| m.name == metric.name && l.same(&labels))
                {
                    self.set_dropped(series);
                } else {
                    kept.push((metric, labels));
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
    fn new(entries: &'a BTreeMap<EntryKey, Entry>) -> Self {
        let mut len = 0_usize;
        let mut with_series = 0_usize;
        for (_, entry) in exported(entries.iter()) {
            // Self-metrics alone can pass the limit of `u32::MAX`, which no
            // process has the memory for.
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

    fn find(&self, series: usize) -> Option<(&'a Entry, usize)> {
        let after = self.entries.partition_point(|e| e.place() <= series);
        let entry = *self.entries.get(after.checked_sub(1)?)?;
        Some((entry, series.checked_sub(entry.place())?))
    }

    /// Which of two series wins: the launcher's own entries (built-ins and
    /// self-metrics) before those of queries (design section 6.10), then
    /// the order of the export.
    fn rank(&self, series: usize) -> (bool, usize) {
        let query = self
            .find(series)
            .is_none_or(|(entry, _)| entry.def.class == EntryClass::Query);
        (query, series)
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

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking, and its sizes are small constants"
    )]

    use std::time::{Duration, Instant};

    use super::*;
    use crate::testing::within;

    /// The default of `pg_argus.max_series_total` (design section 4.3).
    const MAX_SERIES_TOTAL: usize = 50_000;

    fn def(kind: Kind, class: EntryClass) -> Arc<QueryDef> {
        named("m", kind, class)
    }

    /// One metric, `name`, with the label `l`.
    fn named(name: &str, kind: Kind, class: EntryClass) -> Arc<QueryDef> {
        Arc::new(QueryDef {
            fingerprint: [0; 32],
            metrics: vec![MetricDef {
                name: name.to_owned(),
                kind,
                description: Arc::from(""),
            }],
            labels: vec!["l".to_owned()],
            class,
        })
    }

    /// An exported entry of `def` with one series, of label `label`.
    fn entry(def: &Arc<QueryDef>, label: &str) -> Entry {
        let mut entry = Entry::empty(Arc::clone(def));
        entry.series = Box::new([Stored {
            labels: Arc::new(LabelSet::new([label])),
            sample: Sample::Gauge {
                metric: 0,
                value: 1.0,
            },
        }]);
        entry.exported = true;
        entry
    }

    fn query(i: usize) -> EntryKey {
        EntryKey::new("q", format!("{i:05}"))
    }

    /// The time that the view of `s` takes to build.
    fn build(s: &Snapshot) -> Duration {
        let t = Instant::now();
        s.view();
        t.elapsed()
    }

    #[test]
    fn kinds_view_is_bounded() {
        let (gauge, counter) = (
            def(Kind::Gauge, EntryClass::Query),
            def(Kind::Counter, EntryClass::Query),
        );
        let other = MAX_SERIES_TOTAL / 2;
        let mut s = Snapshot::new(MAX_SERIES_TOTAL);
        for i in 0..MAX_SERIES_TOTAL {
            let def = if i == other { &counter } else { &gauge };
            s.entries.insert(query(i), entry(def, &i.to_string()));
        }
        let took = build(&s);
        assert!(took < within(Duration::from_millis(100)), "{took:?}");
        assert_eq!(s.dropped_duplicates_total(), 1);
        assert_eq!(s.dropped_duplicates(&query(other)), 1);
        assert_eq!(s.iter().count(), MAX_SERIES_TOTAL - 1);
        assert!(s.iter().all(|e| *e.key != query(other)));
    }

    #[test]
    fn repeated_view_is_bounded() {
        let gauge = def(Kind::Gauge, EntryClass::Query);
        let mut s = Snapshot::new(MAX_SERIES_TOTAL);
        for i in 0..MAX_SERIES_TOTAL - 1 {
            s.entries.insert(query(i), entry(&gauge, "x"));
        }
        // Last in the order of the export, and first in rank.
        let own = EntryKey::new("z", "");
        let own_def = def(Kind::Gauge, EntryClass::SelfMetrics);
        s.entries.insert(own.clone(), entry(&own_def, "x"));
        let took = build(&s);
        assert!(took < within(Duration::from_millis(100)), "{took:?}");
        assert_eq!(s.dropped_duplicates_total(), MAX_SERIES_TOTAL - 1);
        let kept: Vec<&EntryKey> = s.iter().map(|e| e.key).collect();
        assert_eq!(kept, [&own]);
    }

    #[test]
    fn kind_conflict_order() {
        use crate::selfmetrics::{Point, Table, builtin_descs};

        let table = Table::new(&builtin_descs("argus"), "builtin:");
        let builtin = table
            .build(vec![Point::new("collector_up", &["c"], 1.0)])
            .into_iter()
            .find(|b| !b.result.series.is_empty())
            .unwrap();
        assert_eq!(&*builtin.key.query, "builtin:collector_up");
        let query = EntryKey::new("a", "app");
        assert!(query < builtin.key, "the query entry comes first");
        let mut s = Snapshot::new(100);
        // The name of a gauge built-in, as a counter.
        let counter = named("argus_collector_up", Kind::Counter, EntryClass::Query);
        s.entries.insert(query.clone(), entry(&counter, "x"));
        s.hold(builtin.key.clone(), Arc::clone(&builtin.def));
        assert_eq!(
            s.apply(&builtin.key, &builtin.def.fingerprint, 1, builtin.result),
            Applied::Replaced
        );
        let exported: Vec<(&EntryKey, &str, Kind)> = s
            .iter()
            .map(|e| (e.key, e.metric.name.as_str(), e.metric.kind))
            .collect();
        assert_eq!(
            exported,
            [(&builtin.key, "argus_collector_up", Kind::Gauge)]
        );
        assert_eq!(s.dropped_duplicates(&query), 1);
        assert_eq!(s.dropped_duplicates(&builtin.key), 0);
        assert_eq!(s.dropped_duplicates_total(), 1);
    }
}
