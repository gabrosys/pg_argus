//! Which of several series with one metric name and attributes an export
//! sends (design sections 6.3 and 9.3).

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

use crate::definition::Kind;
use crate::snapshot::{Exported, Snapshot, View};

/// The winners of the snapshot as an export found it, kept until its end.
///
/// It holds hashes and no series, so nothing that leaves the snapshot stays
/// in memory. A series takes 12 bytes, and so does a metric name. Two
/// different series with the same 64-bit hash would count as the same: the
/// later one would wait for the next export. The keys of the hash are random.
#[derive(Debug, Clone)]
pub(super) struct Winners {
    hasher: RandomState,
    /// What the snapshot dropped then. While it has the same, its own answer
    /// is the one that was kept.
    view: Arc<View>,
    /// The kind of each metric name, by hash.
    names: Box<[Record]>,
    /// The place of the winner of each name and attributes, by hash.
    series: Box<[Record]>,
    /// The same for what was added during the export and sent.
    added: HashMap<u64, u32>,
    /// The most records of `added`, apart from those of one request.
    room: usize,
}

/// A hash, and what belongs to it. In halves, to take 12 bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Record {
    id: [u32; 2],
    tag: u32,
}

impl Record {
    fn new((id, tag): (u64, u32)) -> Self {
        Self {
            id: halves(id),
            tag,
        }
    }
}

fn halves(id: u64) -> [u32; 2] {
    let [a, b, c, d, e, f, g, h] = id.to_be_bytes();
    [
        u32::from_be_bytes([a, b, c, d]),
        u32::from_be_bytes([e, f, g, h]),
    ]
}

fn find(records: &[Record], id: u64) -> Option<u32> {
    let at = records.binary_search_by_key(&halves(id), |r| r.id).ok()?;
    records.get(at).map(|r| r.tag)
}

impl Winners {
    /// The winners of `snapshot` now.
    pub(super) fn new(snapshot: &Snapshot) -> Self {
        let hasher = RandomState::new();
        let mut names: Vec<Record> = Vec::new();
        let mut series = Vec::with_capacity(snapshot.iter().count());
        let mut last = None;
        for item in snapshot.iter() {
            if last != Some(&item.metric.name) {
                names.push(Record::new(of_name(&hasher, &item)));
                last = Some(&item.metric.name);
            }
            series.push(Record::new(of_series(&hasher, &item)));
        }
        names.sort_unstable();
        names.dedup();
        series.sort_unstable();
        Self {
            hasher,
            view: snapshot.view_now(),
            names: names.into_boxed_slice(),
            series: series.into_boxed_slice(),
            added: HashMap::new(),
            room: snapshot.query_series_limit(),
        }
    }

    /// Whether nothing that decides the winners has changed in `snapshot`.
    pub(super) fn are_of(&self, snapshot: &Snapshot) -> bool {
        Arc::ptr_eq(&self.view, &snapshot.view_now())
    }

    /// Whether the export sends `item`, which the snapshot now drops as a
    /// duplicate, or not.
    pub(super) fn admit(&self, item: &Exported<'_>, dropped: bool) -> bool {
        let (name, kind) = of_name(&self.hasher, item);
        if self.name(name).is_some_and(|k| k != kind) {
            return false;
        }
        let (id, place) = of_series(&self.hasher, item);
        match self.place(id) {
            Some(winner) => winner == place,
            None => !dropped && self.added.len() < self.room,
        }
    }

    /// What to [`add`](Self::add) when `item` is sent.
    pub(super) fn unknown(&self, item: &Exported<'_>) -> impl Iterator<Item = (u64, u32)> {
        let name = of_name(&self.hasher, item);
        let series = of_series(&self.hasher, item);
        let name = self.name(name.0).is_none().then_some(name);
        let series = self.place(series.0).is_none().then_some(series);
        name.into_iter().chain(series)
    }

    pub(super) fn add(&mut self, records: Vec<(u64, u32)>) {
        self.added.extend(records);
    }

    fn name(&self, id: u64) -> Option<u32> {
        find(&self.names, id).or_else(|| self.added.get(&id).copied())
    }

    fn place(&self, id: u64) -> Option<u32> {
        find(&self.series, id).or_else(|| self.added.get(&id).copied())
    }
}

/// Keeps the hashes of names and of series apart.
const NAME: u8 = 0;
const SERIES: u8 = 1;

/// The metric name, and its kind.
fn of_name(hasher: &RandomState, item: &Exported<'_>) -> (u64, u32) {
    let kind = match item.metric.kind {
        Kind::Counter => 0,
        Kind::Gauge => 1,
        Kind::Histogram => 2,
    };
    (hash(hasher, (NAME, &item.metric.name)), kind)
}

/// The metric name and the attributes, in any order, and the place in the
/// snapshot that has them.
fn of_series(hasher: &RandomState, item: &Exported<'_>) -> (u64, u32) {
    let id = item
        .labels
        .iter()
        .map(|label| hash(hasher, label))
        .fold(hash(hasher, (SERIES, &item.metric.name)), u64::wrapping_add);
    let [_, place] = halves(hash(hasher, item.place()));
    (id, place)
}

fn hash(hasher: &RandomState, what: impl Hash) -> u64 {
    hasher.hash_one(what)
}
