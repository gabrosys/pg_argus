//! Memory and encoding of the snapshot (design S5, P10 and appendix B.7).
//!
//! `cargo bench --bench snapshot_memory` builds two shapes of 50 000 series
//! through the public API (compile, `RunBuilder`, `Snapshot::apply`,
//! `Encoder`), and the first shape again at 500 000 series. A scenario runs
//! every query twice, the second time with other values, and S5 holds for the
//! highest resident growth of the two rounds and their exports; at 500 000
//! series, where the byte limit is raised as tier L does, the figure per
//! series of design section 13.4 holds instead. Each one runs
//! in a child process of its own, so that the resident figures of one do not
//! carry the heap of another. With `--bench` and a scenario name only that
//! scenario runs: `mix`, `own-labels`, `mix-500k`, `bytes`,
//! `wide-histograms`.
//!
//! `bytes` asserts that `Snapshot::bytes_total` is what the snapshot has
//! allocated, to the byte. `wide-histograms` offers 50 000 histograms of 512
//! bounds and asserts that the snapshot stays within its byte limit (design
//! section 4.3).
//!
//! The counting allocator below is the only `unsafe` code of the crate. It
//! sits in this bench target and never in the library, which forbids it.
//!
//! Resident memory comes from `/proc/self/statm`. `malloc_trim` is not
//! available (the crate links no libc binding), so memory that glibc has
//! freed but not returned to the system is part of the resident figure, as it
//! is for the launcher in production.
#![allow(
    unsafe_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::cast_precision_loss,
    clippy::print_stdout,
    reason = "a bench reports a failure by panicking and prints its figures"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::fmt::Write as _;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use argus_core::definition::{CompileOptions, Compiled, compile, parse_file};
use argus_core::otlp::{Cursor, Encoder, Resource, ResourceInput};
use argus_core::result::{Limits, RunBuilder, RunResult};
use argus_core::snapshot::{Applied, EntryKey, QueryDef, RunFailure, Snapshot};
use argus_core::value::Value;
use rustix::param::page_size;

/// The system allocator, counting what is live, its peak and the calls.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);

fn grow(by: usize) {
    let now = LIVE.fetch_add(by, Ordering::Relaxed).saturating_add(by);
    PEAK.fetch_max(now, Ordering::Relaxed);
}

// SAFETY: every method forwards to `System` with the arguments it was given
// and returns its result unchanged, so the contract of `GlobalAlloc` is
// `System`'s. The counters are atomics and take no lock, so the allocator
// never allocates or blocks itself.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds the contract of `GlobalAlloc::alloc`,
        // which is that of `System::alloc`.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            CALLS.fetch_add(1, Ordering::Relaxed);
            grow(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: as in `alloc`.
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            CALLS.fetch_add(1, Ordering::Relaxed);
            grow(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` and `layout` are those of an earlier allocation of
        // this allocator, which `System` made, as the caller guarantees.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `ptr` and `layout` are those of an earlier allocation of
        // this allocator and `new_size` is valid, as the caller guarantees.
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            CALLS.fetch_add(1, Ordering::Relaxed);
            if new_size >= layout.size() {
                grow(new_size - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// Starts a new peak at the live bytes now.
fn reset_peak() {
    PEAK.store(live(), Ordering::Relaxed);
}

fn peak() -> usize {
    PEAK.load(Ordering::Relaxed)
}

/// Resident bytes of this process, which the kernel counts in pages.
fn resident() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    pages * page_size()
}

const SCENARIOS: [&str; 5] = ["mix", "own-labels", "mix-500k", "bytes", "wide-histograms"];

/// The label names of [`Kind::Own`], 10 bytes each as in real queries.
const OWN_LABELS: [&str; 4] = ["tablespace", "schemaname", "clientaddr", "backend_id"];

/// S5: the private memory of the launcher at 50 000 series.
const S5_BYTES: usize = 96 * 1024 * 1024;

/// What tier L sets for `max_snapshot_bytes`: its 500 000 series take
/// 33 782 000 bytes, above the default of 32 MiB.
const TIER_L_BYTES: usize = 64 * 1024 * 1024;

/// The most resident memory of a series in the mix of tier L. A series with
/// labels of its own takes more: the figures of design appendix B.7.
const RESIDENT_PER_SERIES: usize = 505;

/// How a row is made.
#[derive(Clone, Copy)]
enum Kind {
    /// 2 labels and 20 counters.
    Table,
    /// 4 labels and 1 gauge.
    Backend,
    /// 2 labels and 1 histogram of 15 bounds.
    Histogram,
    /// 4 labels of about 32 bytes, all of its own, and 1 counter.
    Own,
}

/// The rows of one entry (query and database).
struct Part {
    query: &'static str,
    database: String,
    kind: Kind,
    rows: usize,
}

impl Kind {
    fn yaml(self, query: &str) -> String {
        let mut y = format!("{query}:\n  query: q\n  metrics:\n");
        let label = |y: &mut String, n: &str| {
            let _ = writeln!(y, "  - {n}: {{usage: LABEL}}");
        };
        match self {
            Self::Table => {
                label(&mut y, "schemaname");
                label(&mut y, "relname");
                for i in 0..20 {
                    let _ = writeln!(y, "  - c{i:02}: {{usage: COUNTER}}");
                }
            }
            Self::Backend => {
                for n in ["datname", "usename", "state", "application_name"] {
                    label(&mut y, n);
                }
                y.push_str("  - n: {usage: GAUGE}\n");
            }
            Self::Histogram => {
                label(&mut y, "datname");
                label(&mut y, "bucket_of");
                y.push_str("  - h: {usage: HISTOGRAM}\n");
            }
            Self::Own => {
                for n in OWN_LABELS {
                    label(&mut y, n);
                }
                y.push_str("  - v: {usage: COUNTER}\n");
            }
        }
        y
    }

    /// The column names, as the result gives them.
    fn columns(self) -> Vec<String> {
        let s = |v: &[&str]| v.iter().map(|x| (*x).to_owned()).collect();
        match self {
            Self::Table => {
                let mut c: Vec<String> = s(&["schemaname", "relname"]);
                c.extend((0..20).map(|i| format!("c{i:02}")));
                c
            }
            Self::Backend => s(&["datname", "usename", "state", "application_name", "n"]),
            Self::Histogram => s(&["datname", "bucket_of", "h", "h_bucket", "h_sum", "h_count"]),
            Self::Own => {
                let mut c = s(&OWN_LABELS);
                c.push("v".to_owned());
                c
            }
        }
    }
}

enum Cell {
    Text(String),
    Int(i64),
    Float(f64),
}

/// The cells of row `i`, in the order of [`Kind::columns`]. `add` is added to
/// the values, so that a later run has the same series with other values.
fn row(kind: Kind, part: usize, i: usize, add: i64) -> Vec<Cell> {
    let t = |s: String| Cell::Text(s);
    match kind {
        Kind::Table => {
            let mut r = vec![t("public".to_owned()), t(format!("table_{part}_{i:07}"))];
            r.extend((0..20).map(|k| Cell::Int(add + (i * 31 + k) as i64)));
            r
        }
        Kind::Backend => vec![
            t(format!("db{}", i % 40)),
            t(format!("user{}", i % 250)),
            t(["active", "idle", "idle in transaction"][i % 3].to_owned()),
            t(format!("app_{i:06}")),
            Cell::Int(add + i as i64),
        ],
        Kind::Histogram => {
            let bounds: Vec<String> = (0..15)
                .map(|k| format!("{}", 0.001 * 2f64.powi(k)))
                .collect();
            let counts: Vec<String> = (0..15)
                .map(|k| (k as usize * 3 + i % 7).to_string())
                .collect();
            vec![
                t(format!("db{}", i % 40)),
                t(format!("hist_{i:07}")),
                t(format!("{{{}}}", bounds.join(","))),
                t(format!("{{{}}}", counts.join(","))),
                Cell::Float(i as f64 * 0.25),
                Cell::Int(add + 100 + i as i64),
            ]
        }
        // 32 bytes each: "x" + 31 characters that differ per row and label.
        Kind::Own => ["a", "b", "c", "d"]
            .iter()
            .map(|n| t(format!("{n}{i:031}")))
            .chain([Cell::Int(add + i as i64)])
            .collect(),
    }
}

fn options() -> CompileOptions {
    CompileOptions {
        prefix: "bench".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    }
}

fn compiled(yaml: &str) -> Compiled {
    let file = parse_file(yaml.as_bytes()).unwrap();
    let (key, q) = file.queries.into_iter().next().unwrap();
    compile(&key, &q, &options()).unwrap()
}

/// The parts of a shape that has `series` series. Each value column of a
/// row, and each histogram, is one series.
fn shape(name: &str, series: usize) -> (Vec<Part>, String) {
    let part = |query, database: &str, kind, rows| Part {
        query,
        database: database.to_owned(),
        kind,
        rows,
    };
    match name {
        "own-labels" => (
            vec![part("own", "a", Kind::Own, series)],
            format!("{series} rows of 4 labels of 32 bytes and 1 counter"),
        ),
        _ => {
            // 80 % counters of table rows, 15 % gauges of backend rows, 5 %
            // histograms.
            let table_rows = series * 8 / 10 / 20;
            let backend_rows = series * 15 / 100;
            let histograms = series - table_rows * 20 - backend_rows;
            let per_db = table_rows / 4;
            let mut parts: Vec<Part> = (0..4)
                .map(|d| part("table", &format!("db{d}"), Kind::Table, per_db))
                .collect();
            parts.push(part("backend", "db0", Kind::Backend, backend_rows));
            parts.push(part("hist", "db0", Kind::Histogram, histograms));
            (
                parts,
                format!(
                    "{} counters in {} table rows (2 labels, 20 counters, 4 databases), \
                     {backend_rows} gauges in backend rows (4 labels), \
                     {histograms} histograms of 15 bounds (2 labels)",
                    per_db * 4 * 20,
                    per_db * 4
                ),
            )
        }
    }
}

fn median(mut v: Vec<Duration>) -> Duration {
    v.sort();
    v[v.len() / 2]
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// Runs every query of the shape once and applies the results. Gives the
/// time that `apply` takes. The rows are those from `first` on, so that another
/// `first` gives other series.
fn run_all(
    snapshot: &mut Snapshot,
    parts: &[Part],
    series: usize,
    at: u64,
    add: i64,
    first: usize,
) -> Duration {
    let mut apply_time = Duration::ZERO;
    let mut defs: Vec<(&str, Arc<QueryDef>, Compiled)> = Vec::new();
    for (n, p) in parts.iter().enumerate() {
        if !defs.iter().any(|d| d.0 == p.query) {
            let c = compiled(&p.kind.yaml(p.query));
            defs.push((p.query, Arc::new(QueryDef::new(&c)), c));
        }
        let (_, def, c) = defs.iter().find(|d| d.0 == p.query).unwrap();
        let cols = p.kind.columns();
        let names: Vec<&str> = cols.iter().map(String::as_str).collect();
        let limits = Limits {
            max_series: 10 * series,
            max_label_len: 1024,
        };
        let mut b = RunBuilder::new(c, limits);
        b.columns(&names).unwrap();
        for i in 0..p.rows {
            let cells = row(p.kind, n, first + i, add);
            let values: Vec<Value<'_>> = cells
                .iter()
                .map(|c| match c {
                    Cell::Text(s) => Value::Text(s),
                    Cell::Int(i) => Value::Int(*i),
                    Cell::Float(f) => Value::Float(*f),
                })
                .collect();
            assert!(b.row(&values).is_continue());
        }
        let result = b.finish();
        let started = Instant::now();
        let key = EntryKey::new(p.query, p.database.as_str());
        snapshot.hold(key.clone(), Arc::clone(def));
        let applied = snapshot.apply(&key, &def.fingerprint, at, result);
        assert_eq!(applied, Applied::Replaced);
        apply_time += started.elapsed();
    }
    apply_time
}

/// The highest resident growth that a scenario saw.
struct Resident {
    start: usize,
    highest: usize,
}

impl Resident {
    /// Starts at the resident memory now and prints the page size, which the
    /// figures are multiples of.
    fn start() -> Self {
        println!("page size: {} B", page_size());
        Self {
            start: resident(),
            highest: 0,
        }
    }

    /// Prints the growth at this point.
    fn note(&mut self, when: &str, series: usize) {
        let growth = resident().saturating_sub(self.start);
        self.highest = self.highest.max(growth);
        println!(
            "resident growth {when}: {growth} B total ({:.1} MiB), {:.0} B per series",
            mib(growth),
            growth as f64 / series as f64
        );
    }
}

fn scenario(name: &str) {
    let series = if name == "mix-500k" { 500_000 } else { 50_000 };
    let (parts, text) = shape(name, series);
    println!("== {name}: {series} series");
    println!("shape: {text}");

    let live0 = live();
    let mut memory = Resident::start();
    let calls0 = CALLS.load(Ordering::Relaxed);
    let mut snapshot = Snapshot::new(10 * series);
    if name == "mix-500k" {
        snapshot.set_max_bytes(TIER_L_BYTES);
    }
    let apply_time = run_all(&mut snapshot, &parts, series, 1_000, 0, 0);
    let held = snapshot.series_total();
    assert_eq!(held, series, "the shape gave another number of series");
    let allocated = live() - live0;
    let calls = CALLS.load(Ordering::Relaxed) - calls0;
    println!(
        "allocated: {allocated} B total, {:.0} B per series ({calls} allocator calls)",
        allocated as f64 / series as f64
    );
    memory.note("after the first round", series);
    println!("Snapshot::apply, all entries: {:.1} ms", ms(apply_time));

    // The first reader after a change computes what is dropped as duplicates;
    // the second finds it kept (design section 6.9).
    let before = live();
    reset_peak();
    let started = Instant::now();
    let first = snapshot.iter().count();
    let first_time = started.elapsed();
    let iter_extra = peak().saturating_sub(before);
    let started = Instant::now();
    let second = snapshot.iter().count();
    let second_time = started.elapsed();
    assert_eq!(first, second);
    println!(
        "iter: first {:.1} ms (duplicate bookkeeping, peak +{} B), second {:.1} ms; \
         {first} series exported",
        ms(first_time),
        iter_extra,
        ms(second_time)
    );

    memory.note("after the first iteration", series);

    let encoder = Encoder {
        max_points: 2_000,
        max_bytes: 4 * 1024 * 1024,
        version: "0",
    };
    let resource = Resource::new(&ResourceInput::default());
    let (mut times, mut bytes, mut points, mut largest, mut requests) =
        (Vec::new(), 0_usize, 0_usize, 0_usize, 0_usize);
    let mut encode_extra = 0_usize;
    for round in 0..5 {
        let before = live();
        reset_peak();
        let mut cursor = Cursor::start_after(None);
        let started = Instant::now();
        let (mut b, mut p, mut l, mut r) = (0_usize, 0_usize, 0_usize, 0_usize);
        while let Some(req) = encoder.next_request(&snapshot, &resource, 2_000_000_000, &mut cursor)
        {
            b += req.body.len();
            p += req.points;
            l = l.max(req.body.len());
            r += 1;
        }
        times.push(started.elapsed());
        assert!(cursor.is_done());
        if round == 0 {
            (bytes, points, largest, requests) = (b, p, l, r);
            encode_extra = peak().saturating_sub(before);
        }
    }
    println!(
        "encoding: {requests} requests of at most 2000 points, {points} points, {bytes} B; \
         {:.0} B per point",
        bytes as f64 / points as f64
    );
    println!(
        "encode all requests: median of 5 {:.1} ms (runs: {})",
        ms(median(times.clone())),
        times
            .iter()
            .map(|t| format!("{:.1}", ms(*t)))
            .collect::<Vec<_>>()
            .join(" ")
    );
    println!("largest request: {largest} B");
    println!(
        "extra memory during export: {encode_extra} B encoding (one request at a time), \
         {iter_extra} B first iter"
    );
    memory.note("after the encoding", series);

    // The same series with other values: each result is merged into its
    // entry, and the series it replaces are released.
    let before = live();
    reset_peak();
    let apply_time = run_all(&mut snapshot, &parts, series, 2_000, 1, 0);
    assert_eq!(snapshot.series_total(), series);
    let extra = peak().saturating_sub(before);
    let left = live().abs_diff(before);
    println!(
        "second round: Snapshot::apply, all entries {:.1} ms; peak +{extra} B (one result at a \
         time, with its rows); {left} B differ after the release",
        ms(apply_time)
    );
    // The counters go on, and the kept bookkeeping fits the new series.
    assert!(
        snapshot
            .iter()
            .filter_map(|e| e.start_unix_nanos)
            .all(|start| start == 1_000)
    );
    assert_eq!(snapshot.iter().count(), series);
    // No series is held twice.
    assert!(left < allocated / 100, "{left} B are not released");
    memory.note("after the second round", series);
    let mut cursor = Cursor::start_after(None);
    while encoder
        .next_request(&snapshot, &resource, 3_000_000_000, &mut cursor)
        .is_some()
    {}
    memory.note("after its encoding", series);

    // An entry goes after the first request: the rest of the export has the
    // winners it began with (design section 6.3).
    let gone = snapshot.iter().next().unwrap().key.clone();
    let before = live();
    reset_peak();
    let mut cursor = Cursor::start_after(None);
    let started = Instant::now();
    let first = encoder
        .next_request(&snapshot, &resource, 3_000_000_000, &mut cursor)
        .unwrap();
    let first_time = started.elapsed();
    drop(first);
    let kept = live().saturating_sub(before);
    snapshot.retain(&|k, _| *k != gone);
    let started = Instant::now();
    assert!(snapshot.iter().count() < series);
    let view_time = started.elapsed();
    let started = Instant::now();
    while encoder
        .next_request(&snapshot, &resource, 3_000_000_000, &mut cursor)
        .is_some()
    {}
    println!(
        "export with a change after its first request: first {:.1} ms, duplicate bookkeeping \
         {:.1} ms, the rest {:.1} ms; {kept} B kept for the winners",
        ms(first_time),
        ms(view_time),
        ms(started.elapsed())
    );
    memory.note("after a change during an export", series);

    // Every series is another one after the first request: what is sent of
    // them is remembered until the end of the export.
    run_all(&mut snapshot, &parts, series, 4_000, 2, 0);
    let mut cursor = Cursor::start_after(None);
    let mut next = |snapshot: &Snapshot| {
        let request = encoder.next_request(snapshot, &resource, 4_000_000_000, &mut cursor);
        request.map(|r| r.points)
    };
    let sent = next(&snapshot).unwrap();
    run_all(&mut snapshot, &parts, series, 5_000, 3, series);
    assert_eq!(snapshot.iter().count(), series);
    // Once the export is done, nothing is kept for it.
    let before = live();
    let started = Instant::now();
    let (mut added, mut most) = (0, before);
    while let Some(points) = next(&snapshot) {
        added += points;
        most = most.max(live());
    }
    let time = started.elapsed();
    println!(
        "export with other series after its first request of {sent} points: {added} points added; \
         at most {} B kept for the export, {} B of them for what was added; the rest {:.1} ms",
        most.saturating_sub(live()),
        most - before,
        ms(time)
    );
    assert!(added >= series - sent && added <= series, "{added}");
    memory.note("after other series during an export", series);
    drop(snapshot);

    let resident_growth = memory.highest;
    if name != "mix-500k" {
        assert!(
            resident_growth < S5_BYTES,
            "S5: resident growth {resident_growth} B is not below 96 MiB"
        );
        println!(
            "S5: highest resident growth {:.1} MiB, below 96 MiB: ok",
            mib(resident_growth)
        );
    } else {
        assert!(
            resident_growth <= RESIDENT_PER_SERIES * series,
            "tier L: resident growth {resident_growth} B"
        );
        println!(
            "tier L: highest resident growth {:.1} MiB, at most {RESIDENT_PER_SERIES} B per \
             series: ok; S5 does not apply at 500 000 series",
            mib(resident_growth)
        );
    }
}

/// The result of a run that gave `rows`.
fn result(c: &Compiled, names: &[&str], rows: &[Vec<Cell>]) -> RunResult {
    let limits = Limits {
        max_series: 1_000_000,
        max_label_len: 1024,
    };
    let mut b = RunBuilder::new(c, limits);
    b.columns(names).unwrap();
    for cells in rows {
        let values: Vec<Value<'_>> = cells
            .iter()
            .map(|c| match c {
                Cell::Text(s) => Value::Text(s),
                Cell::Int(i) => Value::Int(*i),
                Cell::Float(f) => Value::Float(*f),
            })
            .collect();
        assert!(b.row(&values).is_continue());
    }
    b.finish()
}

/// An array of `n` numbers, for the bounds and the cumulative counts of a
/// histogram.
fn array(n: usize) -> String {
    let list: Vec<String> = (0..n).map(|i| i.to_string()).collect();
    format!("{{{}}}", list.join(","))
}

/// Every kind of allocation that a series has.
const BYTES_QUERIES: [(&str, &str); 3] = [
    (
        "shared",
        "shared:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n  - h: {usage: HISTOGRAM}\n",
    ),
    (
        "single",
        "single:\n  query: q\n  metrics:\n  - c: {usage: COUNTER}\n",
    ),
    (
        "long",
        "long:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - g: {usage: GAUGE}\n",
    ),
];

/// The rows of a query of [`BYTES_QUERIES`].
fn bytes_rows(query: &str, round: usize) -> (Vec<&'static str>, Vec<Vec<Cell>>) {
    let text = |s: String| Cell::Text(s);
    match query {
        "shared" => {
            let rows = (0..500).map(|i| {
                let array = array((i * 7 + round) % 60);
                // Some labels are empty, and some values are not a number.
                let first = "x".repeat(i % 40);
                let counter = if (i + round).is_multiple_of(3) {
                    f64::NAN
                } else {
                    i as f64
                };
                vec![
                    text(first),
                    text(i.to_string()),
                    Cell::Float(counter),
                    Cell::Float(f64::NAN),
                    text(array.clone()),
                    text(array),
                    Cell::Float(1.0),
                    Cell::Int(1_000_000),
                ]
            });
            (
                vec!["l", "m", "c", "g", "h", "h_bucket", "h_sum", "h_count"],
                rows.collect(),
            )
        }
        "single" => (vec!["c"], vec![vec![Cell::Float(f64::NAN)]]),
        _ => {
            let rows = (0..300 - 100 * round).map(|i| {
                let label = format!("{i:0width$}", width = 1024 - i % 5);
                vec![text(label), Cell::Float(1.0)]
            });
            (vec!["l", "g"], rows.collect())
        }
    }
}

/// [`Snapshot::bytes_total`] is the allocated size, to the byte.
fn bytes() {
    println!("== bytes: the count of the snapshot and what it allocates");
    let compiled: Vec<(EntryKey, Arc<QueryDef>, Compiled)> = BYTES_QUERIES
        .iter()
        .map(|(query, yaml)| {
            let c = compiled(yaml);
            (EntryKey::new(*query, "a"), Arc::new(QueryDef::new(&c)), c)
        })
        .collect();
    let mut snapshot = Snapshot::new(100_000);
    for (key, def, _) in &compiled {
        snapshot.hold(key.clone(), Arc::clone(def));
    }
    let empty = live();
    let check = |snapshot: &Snapshot, when: &str| {
        let (counted, allocated) = (snapshot.bytes_total(), live() - empty);
        println!(
            "{when}: {counted} B counted, {allocated} B allocated, {} series",
            snapshot.series_total()
        );
        assert_eq!(counted, allocated, "{when}");
    };
    // The texts are not made in the loop: they would be counted.
    for (round, when) in ["first round", "second round", "third round"]
        .into_iter()
        .enumerate()
    {
        for (key, def, c) in &compiled {
            let r = {
                let (names, rows) = bytes_rows(&key.query, round);
                result(c, &names, &rows)
            };
            let applied = snapshot.apply(key, &def.fingerprint, 1, r);
            assert_eq!(applied, Applied::Replaced);
        }
        check(&snapshot, when);
    }
    let (key, def, c) = &compiled[0];
    let _ = snapshot.fail(key, &def.fingerprint, RunFailure::Error);
    check(&snapshot, "after a failure");
    snapshot.set_max_bytes(1);
    let r = {
        let (names, rows) = bytes_rows("shared", 40);
        result(c, &names, &rows)
    };
    let applied = snapshot.apply(key, &def.fingerprint, 1, r);
    assert_eq!(applied, Applied::Capped);
    check(&snapshot, "after a capped result");
}

/// 50 000 histograms of 512 bounds, 8.3 KB each, in 50 entries.
fn wide_histograms() {
    const ENTRIES: usize = 50;
    const PER_ENTRY: usize = 1_000;
    println!("== wide-histograms: {ENTRIES} entries of {PER_ENTRY} histograms of 512 bounds");
    let c = compiled(&Kind::Histogram.yaml("hist"));
    let def = Arc::new(QueryDef::new(&c));
    let columns = Kind::Histogram.columns();
    let names: Vec<&str> = columns.iter().map(String::as_str).collect();
    let keys: Vec<EntryKey> = (0..ENTRIES)
        .map(|i| EntryKey::new("hist", format!("db{i:02}")))
        .collect();
    let mut snapshot = Snapshot::new(50_000);
    for key in &keys {
        snapshot.hold(key.clone(), Arc::clone(&def));
    }
    let empty = live();
    let mut memory = Resident::start();
    reset_peak();
    let mut largest_result = 0;
    // The second round has all entries again, and the third one smaller
    // results that all fit.
    for (round, per_entry) in [PER_ENTRY, PER_ENTRY, 100].into_iter().enumerate() {
        let (mut replaced, mut capped, mut time) = (0, 0, Duration::ZERO);
        for key in &keys {
            let before = live();
            // The result row by row, as the launcher has it, so that the peak
            // is the snapshot and one result.
            let limits = Limits {
                max_series: PER_ENTRY,
                max_label_len: 1024,
            };
            let mut b = RunBuilder::new(&c, limits);
            b.columns(&names).unwrap();
            let array = array(512);
            for i in 0..per_entry {
                let name = format!("hist_{}_{i:06}", key.database);
                let values = [
                    Value::Text(&key.database),
                    Value::Text(&name),
                    Value::Text(&array),
                    Value::Text(&array),
                    Value::Float(1.0),
                    Value::Int(1_000_000 + round as i64),
                ];
                assert!(b.row(&values).is_continue());
            }
            let r = b.finish();
            drop(array);
            largest_result = largest_result.max(live() - before);
            let started = Instant::now();
            match snapshot.apply(key, &def.fingerprint, 1, r) {
                Applied::Replaced => replaced += 1,
                Applied::Capped => capped += 1,
                Applied::Outdated => panic!("outdated"),
            }
            time += started.elapsed();
            assert!(snapshot.bytes_total() <= Snapshot::DEFAULT_MAX_BYTES);
            assert_eq!(snapshot.bytes_total(), live() - empty);
        }
        println!(
            "round {round}: {replaced} results of {per_entry} replaced, {capped} capped; \
             {} series, {} B counted and allocated ({:.1} MiB); apply {:.1} ms in all",
            snapshot.series_total(),
            snapshot.bytes_total(),
            mib(snapshot.bytes_total()),
            ms(time)
        );
        memory.note("after the round", PER_ENTRY * ENTRIES);
    }
    let highest = peak() - empty;
    println!(
        "peak allocated: {highest} B ({:.1} MiB), with one result of {largest_result} B \
         ({:.1} MiB); all 50 000 would take {:.1} MiB",
        mib(highest),
        mib(largest_result),
        mib(largest_result * ENTRIES)
    );
    // One result is in memory besides the snapshot. Building it also takes the
    // table that its series come from, and a row.
    let slack = 1024 * 1024;
    assert!(highest <= Snapshot::DEFAULT_MAX_BYTES + largest_result + slack);
    let growth = memory.highest;
    assert!(growth < S5_BYTES, "S5: {growth} B is not below 96 MiB");
}

fn main() {
    let arg = std::env::args().skip(1).find(|a| !a.starts_with("--"));
    match arg.as_deref() {
        Some("bytes") => bytes(),
        Some("wide-histograms") => wide_histograms(),
        Some(name) if SCENARIOS.contains(&name) => scenario(name),
        Some(other) if other != "all" => panic!("unknown scenario {other}"),
        _ => {
            let exe = std::env::current_exe().unwrap();
            for name in SCENARIOS {
                let status = Command::new(&exe).arg(name).status().unwrap();
                assert!(status.success(), "scenario {name} failed: {status}");
                println!();
            }
        }
    }
}
