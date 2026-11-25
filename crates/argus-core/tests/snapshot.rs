//! Tests of the snapshot (design sections 6.3 to 6.5, 6.9 and 9.3).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]
#![allow(
    unused_must_use,
    reason = "a test that looks at the export needs no outcome"
)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use argus_core::convert::LabelSet;
use argus_core::convert::histogram::HistogramValue;
use argus_core::definition::{Compiled, Kind, MetricDef};
use argus_core::result::{Dropped, Limits, RunBuilder, RunResult, SampleValue, Series};
use argus_core::snapshot::{
    Applied, EntryClass, EntryKey, Exported, Failed, Position, QueryDef, RunFailure, SampleRef,
    Snapshot,
};
use argus_core::value::Value;
use common::{Planned, built};

/// One label and the counter `c`.
const COUNTER: &str =
    "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n";
const FAILURES: [RunFailure; 6] = [
    RunFailure::Error,
    RunFailure::Timeout,
    RunFailure::Denied,
    RunFailure::Capped,
    RunFailure::SkippedNoSlot,
    RunFailure::SkippedSuperuser,
];

fn run_limited(
    c: &Compiled,
    names: &[&str],
    rows: &[Vec<Value<'_>>],
    max_series: usize,
) -> RunResult {
    let limits = Limits {
        max_series,
        max_label_len: 1024,
    };
    let mut b = RunBuilder::new(c, limits);
    b.columns(names).unwrap();
    for row in rows {
        assert!(b.row(row).is_continue());
    }
    b.finish()
}

fn run(c: &Compiled, names: &[&str], rows: &[Vec<Value<'_>>]) -> RunResult {
    run_limited(c, names, rows, 1_000_000)
}

/// A run of [`COUNTER`].
fn counters(c: &Compiled, rows: &[(&str, f64)]) -> RunResult {
    let rows: Vec<Vec<Value<'_>>> = rows
        .iter()
        .map(|(l, v)| vec![Value::Text(l), Value::Float(*v)])
        .collect();
    run(c, &["l", "c"], &rows)
}

fn key(query: &str, database: &str) -> EntryKey {
    EntryKey::new(query, database)
}

fn def(c: &Compiled) -> Arc<QueryDef> {
    Arc::new(QueryDef::new(c))
}

/// A snapshot with one entry of [`COUNTER`].
struct One {
    c: Compiled,
    d: Arc<QueryDef>,
    s: Snapshot,
}

impl One {
    fn new() -> Self {
        Self::with_max(100)
    }

    fn with_max(max: usize) -> Self {
        let c = built(COUNTER);
        Self {
            d: def(&c),
            c,
            s: Snapshot::new(max),
        }
    }

    fn apply(&mut self, at: u64, rows: &[(&str, f64)]) -> Applied {
        let r = counters(&self.c, rows);
        self.s
            .hold_and_apply(key("q", "a"), Arc::clone(&self.d), at, r)
    }

    /// The start time of each exported series, by label.
    fn starts(&self) -> Vec<(String, u64)> {
        starts(&self.s)
    }
}

fn starts(s: &Snapshot) -> Vec<(String, u64)> {
    s.iter()
        .map(|e| {
            (
                e.labels.iter().map(|(_, v)| v).collect::<String>(),
                e.start_unix_nanos.unwrap(),
            )
        })
        .collect()
}

fn got(pairs: &[(String, u64)]) -> Vec<(&str, u64)> {
    pairs.iter().map(|(l, t)| (l.as_str(), *t)).collect()
}

fn number(e: &Exported<'_>) -> f64 {
    match e.value {
        SampleRef::Number(f) => f,
        SampleRef::Histogram(_) => panic!("a histogram"),
    }
}

/// (query, database, metric, labels) of every exported series.
fn view(s: &Snapshot) -> Vec<String> {
    s.iter().map(|e| line(&e)).collect()
}

fn line(e: &Exported<'_>) -> String {
    let labels: Vec<String> = e.labels.iter().map(|(n, v)| format!("{n}={v}")).collect();
    format!(
        "{}/{} {} {} {}",
        e.key.query,
        e.key.database,
        e.metric.name,
        labels.join(","),
        match e.value {
            SampleRef::Number(f) => f.to_string(),
            SampleRef::Histogram(h) => format!("h{}", h.count),
        }
    )
}

// --- shared labels -------------------------------------------------------

#[test]
fn the_series_of_a_row_share_their_labels() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - a: {usage: GAUGE}\n  - b: {usage: COUNTER}\n  - h: {usage: HISTOGRAM}\n",
    );
    let r = run(
        &c,
        &["l", "a", "b", "h", "h_bucket", "h_sum", "h_count"],
        &[vec![
            Value::Text("x"),
            Value::Int(1),
            Value::Int(2),
            Value::Text("{1}"),
            Value::Text("{1}"),
            Value::Float(1.0),
            Value::Int(1),
        ]],
    );
    assert_eq!(r.series.len(), 3);
    let first = &r.series[0].labels;
    assert!(r.series.iter().all(|s| Arc::ptr_eq(&s.labels, first)));
    // And only they hold them.
    assert_eq!(Arc::strong_count(first), 3);
}

// --- start times ---------------------------------------------------------

#[test]
fn the_first_sample_starts_at_its_observation() {
    let mut o = One::new();
    assert_eq!(o.apply(100, &[("x", 5.0)]), Applied::Replaced);
    assert_eq!(got(&o.starts()), [("x", 100)]);
    assert_eq!(o.apply(200, &[("x", 6.0), ("y", 1.0)]), Applied::Replaced);
    assert_eq!(got(&o.starts()), [("x", 100), ("y", 200)]);
}

#[test]
fn a_lower_value_moves_the_start_to_the_observation_before() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0), ("y", 5.0)]);
    o.apply(200, &[("x", 7.0), ("y", 7.0)]);
    o.apply(300, &[("x", 6.0), ("y", 8.0)]);
    assert_eq!(got(&o.starts()), [("x", 200), ("y", 100)]);
    // Lower than the last one, not lower than the highest.
    o.apply(400, &[("x", 6.5), ("y", 9.0)]);
    assert_eq!(got(&o.starts()), [("x", 200), ("y", 100)]);
    o.apply(500, &[("x", 6.0), ("y", 9.0)]);
    assert_eq!(got(&o.starts()), [("x", 400), ("y", 100)]);
}

#[test]
fn equal_and_nan_values_do_not_move_the_start() {
    let mut o = One::new();
    for (at, v) in [
        (100, 5.0),
        (200, 5.0),
        (300, f64::NAN),
        (400, f64::NAN),
        (500, 5.0),
    ] {
        o.apply(at, &[("x", v)]);
        assert_eq!(got(&o.starts()), [("x", 100)], "at {at}");
    }
    o.apply(600, &[("x", 0.0)]);
    assert_eq!(got(&o.starts()), [("x", 500)]);
    // Negative zero is not lower than zero.
    o.apply(700, &[("x", -0.0)]);
    assert_eq!(got(&o.starts()), [("x", 500)]);
}

#[test]
fn a_reset_over_nan_starts_at_the_observation_just_before() {
    let mut o = One::new();
    o.apply(100, &[("x", 10.0)]);
    o.apply(200, &[("x", f64::NAN)]);
    o.apply(300, &[("x", f64::NAN)]);
    o.apply(400, &[("x", 5.0)]);
    assert_eq!(got(&o.starts()), [("x", 300)]);
    // The comparison goes on from 5.
    o.apply(500, &[("x", 4.0)]);
    assert_eq!(got(&o.starts()), [("x", 400)]);
}

#[test]
fn a_series_that_begins_with_nan_starts_there() {
    let mut o = One::new();
    o.apply(100, &[("x", f64::NAN)]);
    assert_eq!(got(&o.starts()), [("x", 100)]);
    o.apply(200, &[("x", -5.0)]);
    assert_eq!(got(&o.starts()), [("x", 100)]);
    o.apply(300, &[("x", -6.0)]);
    assert_eq!(got(&o.starts()), [("x", 200)]);
}

#[test]
fn a_nan_is_exported_with_its_bits() {
    let mut o = One::new();
    let odd = f64::from_bits(0x7ff8_0000_0000_0123);
    let mut r = counters(&o.c, &[("x", 1.0)]);
    r.series[0].value = argus_core::result::SampleValue::Number(odd);
    o.s.hold_and_apply(key("q", "a"), Arc::clone(&o.d), 1, r);
    let bits: Vec<u64> = o.s.iter().map(|e| number(&e).to_bits()).collect();
    assert_eq!(bits, [odd.to_bits()]);
}

#[test]
fn infinities_compare_as_numbers() {
    let mut o = One::new();
    o.apply(100, &[("x", f64::INFINITY)]);
    o.apply(200, &[("x", f64::INFINITY)]);
    assert_eq!(got(&o.starts()), [("x", 100)]);
    o.apply(300, &[("x", 1.0)]);
    assert_eq!(got(&o.starts()), [("x", 200)]);
    o.apply(400, &[("x", f64::NEG_INFINITY)]);
    assert_eq!(got(&o.starts()), [("x", 300)]);
}

#[test]
fn gauges_have_no_start_time() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - g: {usage: GAUGE}\n  - m: {usage: MAPPEDMETRIC, metric_mapping: {on: 1}}\n  - d: {usage: DURATION}\n",
    );
    let mut s = Snapshot::new(10);
    for at in [1, 2] {
        let r = run(
            &c,
            &["g", "m", "d"],
            &[vec![Value::Int(1), Value::Text("on"), Value::Text("1s")]],
        );
        s.hold_and_apply(key("q", "a"), def(&c), at, r);
        let starts: Vec<Option<u64>> = s.iter().map(|e| e.start_unix_nanos).collect();
        assert_eq!(starts, [None, None, None]);
    }
}

#[test]
fn a_histogram_resets_on_its_count() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    let d = def(&c);
    let mut s = Snapshot::new(10);
    let mut at = |t: u64, sum: f64, count: i64| {
        let r = run(
            &c,
            &["h", "h_bucket", "h_sum", "h_count"],
            &[vec![
                Value::Text("{1}"),
                Value::Text("{0}"),
                Value::Float(sum),
                Value::Int(count),
            ]],
        );
        s.hold_and_apply(key("q", "a"), Arc::clone(&d), t, r);
        let e = s.iter().next().unwrap();
        assert_eq!(e.metric.kind, Kind::Histogram);
        let SampleRef::Histogram(h) = e.value else {
            panic!("a number");
        };
        assert_eq!(h.count, u64::try_from(count).unwrap());
        e.start_unix_nanos.unwrap()
    };
    assert_eq!(at(100, 9.0, 5), 100);
    // A lower or missing sum is no reset, and neither is an equal count.
    assert_eq!(at(200, 1.0, 5), 100);
    assert_eq!(at(300, f64::NAN, 6), 100);
    assert_eq!(at(400, 9.0, 6), 100);
    assert_eq!(at(500, 9.0, 4), 400);
}

#[test]
fn a_clock_that_went_back_never_gives_a_start_after_the_observation() {
    // A series that goes on: the start moves back to the observation, and
    // stays there when the clock returns.
    let mut o = One::new();
    o.apply(1000, &[("x", 5.0)]);
    o.apply(600, &[("x", 6.0)]);
    assert_eq!(got(&o.starts()), [("x", 600)]);
    o.apply(1200, &[("x", 7.0)]);
    assert_eq!(got(&o.starts()), [("x", 600)]);
    // A reset: the observation before is later than this one.
    o.apply(1100, &[("x", 1.0)]);
    assert_eq!(got(&o.starts()), [("x", 1100)]);
    o.apply(1300, &[("x", 0.5)]);
    assert_eq!(got(&o.starts()), [("x", 1100)]);
    // The extremes.
    o.apply(u64::MAX, &[("x", 1.0)]);
    o.apply(0, &[("x", f64::NAN)]);
    assert_eq!(got(&o.starts()), [("x", 0)]);
    // A step back that leaves the start in the past changes nothing.
    let mut o = One::new();
    o.apply(100, &[("x", 1.0)]);
    o.apply(1000, &[("x", 2.0)]);
    o.apply(900, &[("x", 3.0)]);
    assert_eq!(got(&o.starts()), [("x", 100)]);
}

#[test]
fn a_series_missing_from_a_run_restarts() {
    let mut o = One::new();
    o.apply(100, &[("a", 1.0), ("b", 1.0), ("c", 1.0)]);
    o.apply(200, &[("a", 2.0), ("c", 2.0)]);
    o.apply(300, &[("a", 3.0), ("b", 3.0), ("c", 3.0), ("d", 1.0)]);
    assert_eq!(
        got(&o.starts()),
        [("a", 100), ("b", 300), ("c", 100), ("d", 300)]
    );
}

// --- failures ------------------------------------------------------------

#[test]
fn a_failed_run_stops_the_export_and_keeps_starts_and_share() {
    for failure in FAILURES {
        let mut o = One::with_max(3);
        o.apply(100, &[("x", 5.0), ("y", 9.0)]);
        o.s.fail(&key("q", "a"), &o.c.fingerprint, failure);
        assert_eq!(o.s.iter().count(), 0, "{failure:?}");
        assert_eq!(o.s.series_total(), 2, "{failure:?}");
        // The share is held against the other entries.
        let r = counters(&o.c, &[("z", 1.0), ("w", 1.0)]);
        assert_eq!(
            o.s.hold_and_apply(key("q", "b"), Arc::clone(&o.d), 150, r),
            Applied::Capped,
            "{failure:?}"
        );
        o.s.fail(&key("q", "a"), &o.c.fingerprint, failure);
        // The next success goes on, with the observation of the last success.
        o.apply(300, &[("x", 6.0), ("y", 1.0)]);
        assert_eq!(got(&o.starts()), [("x", 100), ("y", 100)], "{failure:?}");
        o.s.fail(&key("q", "a"), &o.c.fingerprint, failure);
        o.apply(400, &[("x", 5.0), ("y", 1.0)]);
        assert_eq!(got(&o.starts()), [("x", 300), ("y", 100)], "{failure:?}");
    }
}

#[test]
fn a_failure_of_an_unknown_entry_does_nothing() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0)]);
    for failure in FAILURES {
        o.s.fail(&key("q", "zz"), &o.c.fingerprint, failure);
    }
    assert_eq!(o.s.iter().count(), 1);
    assert_eq!(o.s.series_total(), 1);
    assert!(Snapshot::new(1).iter().next().is_none());
}

#[test]
fn a_run_without_series_replaces_the_entry_with_nothing() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0)]);
    assert_eq!(o.apply(200, &[]), Applied::Replaced);
    assert_eq!(o.s.iter().count(), 0);
    assert_eq!(o.s.series_total(), 0);
    o.apply(300, &[("x", 6.0)]);
    assert_eq!(got(&o.starts()), [("x", 300)]);
}

#[test]
fn a_run_capped_by_the_builder_is_capped() {
    let mut o = One::new();
    let rows = [
        vec![Value::Text("x"), Value::Int(1)],
        vec![Value::Text("y"), Value::Int(1)],
    ];
    let capped = run_limited(&o.c, &["l", "c"], &rows, 1);
    assert_eq!(capped.capped_series, Some(2));
    // An entry without series has nothing to keep.
    assert_eq!(
        o.s.hold_and_apply(key("q", "a"), Arc::clone(&o.d), 50, capped.clone()),
        Applied::Capped
    );
    assert_eq!(o.s.series_total(), 0);
    o.apply(100, &[("x", 5.0)]);
    assert_eq!(
        o.s.hold_and_apply(key("q", "a"), Arc::clone(&o.d), 200, capped),
        Applied::Capped
    );
    assert_eq!(o.s.iter().count(), 0);
    assert_eq!(o.s.series_total(), 1);
    // The observation of the capped run is none of its series.
    o.apply(300, &[("x", 4.0)]);
    assert_eq!(got(&o.starts()), [("x", 100)]);
}

#[test]
fn a_result_over_the_total_is_capped_and_stops_the_export() {
    let mut o = One::with_max(3);
    assert_eq!(o.apply(100, &[("x", 1.0), ("y", 1.0)]), Applied::Replaced);
    let r = counters(&o.c, &[("a", 1.0), ("b", 1.0)]);
    let other = key("q", "b");
    assert_eq!(
        o.s.hold_and_apply(other.clone(), Arc::clone(&o.d), 100, r),
        Applied::Capped
    );
    assert_eq!(o.s.series_total(), 2);
    let r = counters(&o.c, &[("a", 1.0)]);
    assert_eq!(
        o.s.hold_and_apply(other, Arc::clone(&o.d), 110, r),
        Applied::Replaced
    );
    assert_eq!(o.s.series_total(), 3);
    // The share of the entry itself does not count against it.
    assert_eq!(o.apply(200, &[("x", 2.0), ("y", 2.0)]), Applied::Replaced);
    assert_eq!(
        o.apply(300, &[("x", 3.0), ("y", 3.0), ("z", 3.0)]),
        Applied::Capped
    );
    assert_eq!(o.s.series_total(), 3);
    assert_eq!(got(&o.starts()), [("a", 110)]);
    assert_eq!(o.apply(400, &[("x", 4.0), ("y", 1.0)]), Applied::Replaced);
    assert_eq!(got(&o.starts()), [("x", 100), ("y", 200), ("a", 110)]);
}

#[test]
fn a_total_of_zero_caps_all_but_empty_runs() {
    let mut o = One::with_max(0);
    assert_eq!(o.apply(1, &[("x", 1.0)]), Applied::Capped);
    assert_eq!(o.apply(1, &[]), Applied::Replaced);
    assert_eq!(o.s.series_total(), 0);
}

// --- reloads -------------------------------------------------------------

#[test]
fn a_new_fingerprint_restarts_every_series() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0)]);
    let changed = built(&COUNTER.replace("query: q", "query: r"));
    assert_ne!(changed.fingerprint, o.c.fingerprint);
    let r = counters(&changed, &[("x", 6.0)]);
    assert_eq!(
        o.s.hold_and_apply(key("q", "a"), def(&changed), 200, r),
        Applied::Replaced
    );
    assert_eq!(got(&o.starts()), [("x", 200)]);
}

#[test]
fn a_new_fingerprint_drops_the_old_series_even_when_capped() {
    let mut o = One::with_max(2);
    o.apply(100, &[("x", 5.0), ("y", 5.0)]);
    let changed = built(&COUNTER.replace("query: q", "query: r"));
    let r = counters(&changed, &[("x", 6.0), ("y", 6.0), ("z", 6.0)]);
    assert_eq!(
        o.s.hold_and_apply(key("q", "a"), def(&changed), 200, r),
        Applied::Capped
    );
    assert_eq!(o.s.iter().count(), 0);
    assert_eq!(o.s.series_total(), 0);
    o.apply(300, &[("x", 7.0)]);
    assert_eq!(got(&o.starts()), [("x", 300)]);
}

#[test]
fn an_equal_fingerprint_takes_the_new_definition() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0)]);
    let again = def(&built(COUNTER));
    let r = counters(&o.c, &[("x", 6.0)]);
    o.s.hold_and_apply(key("q", "a"), Arc::clone(&again), 200, r);
    assert_eq!(got(&o.starts()), [("x", 100)]);
    assert_eq!(Arc::strong_count(&again), 2);
    assert_eq!(Arc::strong_count(&o.d), 1);
}

#[test]
fn retain_sees_key_and_fingerprint() {
    let a = built(COUNTER);
    let b = built(&COUNTER.replace("query: q", "query: r"));
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "a"), def(&a), 1, counters(&a, &[("x", 1.0)]));
    s.hold_and_apply(key("q", "b"), def(&a), 1, counters(&a, &[("y", 1.0)]));
    s.hold_and_apply(key("r", "a"), def(&b), 1, counters(&b, &[("z", 1.0)]));
    s.fail(&key("q", "b"), &a.fingerprint, RunFailure::Error);
    s.retain(&|_, _| true);
    assert_eq!(s.series_total(), 3);
    s.retain(&|k, f| &*k.database != "b" && *f == a.fingerprint);
    assert_eq!(s.series_total(), 1);
    assert_eq!(view(&s), ["q/a cnpg_q_c l=x 1"]);
    s.retain(&|_, _| false);
    assert_eq!(s.series_total(), 0);
    // The starts went with the entries.
    s.hold_and_apply(key("q", "a"), def(&a), 9, counters(&a, &[("x", 2.0)]));
    assert_eq!(got(&starts(&s)), [("x", 9)]);
}

// --- the export view -----------------------------------------------------

#[test]
fn the_definition_is_that_of_the_compiled_query() {
    let c = built(COUNTER);
    let d = QueryDef::new(&c);
    assert_eq!(d.fingerprint, c.fingerprint);
    assert_eq!(d.metrics, c.metrics);
    assert_eq!(d.labels, c.labels);
}

#[test]
fn the_export_is_ordered_by_query_database_metric_and_labels() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - b: {usage: GAUGE}\n  - a: {usage: GAUGE}\n",
    );
    let mut s = Snapshot::new(100);
    // Differing label `m` so that no two entries share a series.
    for (n, (q, db)) in [("r", "a"), ("q", "b"), ("q", "a"), ("q", "")]
        .iter()
        .enumerate()
    {
        let m = n.to_string();
        let rows: Vec<Vec<Value<'_>>> = ["y", "x"]
            .iter()
            .map(|l| {
                vec![
                    Value::Text(l),
                    Value::Text(&m),
                    Value::Int(1),
                    Value::Int(2),
                ]
            })
            .collect();
        s.hold_and_apply(
            key(q, db),
            def(&c),
            1,
            run(&c, &["l", "m", "b", "a"], &rows),
        );
    }
    let want: Vec<String> = [("q/", 3), ("q/a", 2), ("q/b", 1), ("r/a", 0)]
        .iter()
        .flat_map(|(entry, m)| {
            [("b", "x", 1), ("b", "y", 1), ("a", "x", 2), ("a", "y", 2)]
                .map(|(name, l, v)| format!("{entry} cnpg_q_{name} l={l},m={m} {v}"))
        })
        .collect();
    assert_eq!(view(&s), want);
    assert_eq!(s.dropped_duplicates_total(), 0);
}

#[test]
fn the_second_entry_with_the_same_series_is_dropped_and_counted() {
    let c = built(COUNTER);
    let d = def(&c);
    let mut s = Snapshot::new(100);
    let apply = |s: &mut Snapshot, db: &str, at: u64, rows: &[(&str, f64)]| {
        s.hold_and_apply(key("q", db), Arc::clone(&d), at, counters(&c, rows));
    };
    apply(&mut s, "b", 1, &[("x", 2.0), ("y", 2.0)]);
    assert_eq!(s.dropped_duplicates_total(), 0);
    apply(&mut s, "a", 1, &[("x", 1.0)]);
    apply(&mut s, "c", 1, &[("x", 3.0), ("z", 3.0)]);
    assert_eq!(
        view(&s),
        [
            "q/a cnpg_q_c l=x 1",
            "q/b cnpg_q_c l=y 2",
            "q/c cnpg_q_c l=z 3"
        ]
    );
    assert_eq!(s.dropped_duplicates_total(), 2);
    // They count in the total.
    assert_eq!(s.series_total(), 5);
    // The same series again: same view, new values.
    apply(&mut s, "a", 2, &[("x", 10.0)]);
    apply(&mut s, "b", 2, &[("x", 20.0), ("y", 20.0)]);
    assert_eq!(
        view(&s),
        [
            "q/a cnpg_q_c l=x 10",
            "q/b cnpg_q_c l=y 20",
            "q/c cnpg_q_c l=z 3"
        ]
    );
    // When the first stops, the next takes its place.
    s.fail(&key("q", "a"), &d.fingerprint, RunFailure::Error);
    assert_eq!(
        view(&s),
        [
            "q/b cnpg_q_c l=x 20",
            "q/b cnpg_q_c l=y 20",
            "q/c cnpg_q_c l=z 3"
        ]
    );
    assert_eq!(s.dropped_duplicates_total(), 1);
    s.retain(&|k, _| &*k.database != "b");
    assert_eq!(view(&s), ["q/c cnpg_q_c l=x 3", "q/c cnpg_q_c l=z 3"]);
    assert_eq!(s.dropped_duplicates_total(), 0);
    // Back again, with the series of the last success.
    apply(&mut s, "a", 3, &[("x", 11.0)]);
    assert_eq!(view(&s), ["q/a cnpg_q_c l=x 11", "q/c cnpg_q_c l=z 3"]);
    // As many series, another label.
    apply(&mut s, "a", 4, &[("w", 11.0)]);
    assert_eq!(s.dropped_duplicates_total(), 0);
    assert_eq!(s.iter().count(), 3);
}

#[test]
fn attributes_are_the_same_whatever_their_order() {
    let a = built(
        "a:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: GAUGE}\n",
    );
    let b = built(
        "b:\n  query: q\n  name: n\n  metrics:\n  - m: {usage: LABEL}\n  - l: {usage: LABEL}\n  - c: {usage: GAUGE}\n",
    );
    let row = |x, y| vec![Value::Text(x), Value::Text(y), Value::Int(1)];
    let mut s = Snapshot::new(100);
    s.hold_and_apply(
        key("a", "d"),
        def(&a),
        1,
        run(&a, &["l", "m", "c"], &[row("1", "2"), row("3", "4")]),
    );
    s.hold_and_apply(
        key("b", "d"),
        def(&b),
        1,
        // m = 2 and l = 1 is the first of `a`; m = 3 and l = 4 is another.
        run(&b, &["m", "l", "c"], &[row("2", "1"), row("3", "4")]),
    );
    assert_eq!(
        view(&s),
        [
            "a/d cnpg_n_c l=1,m=2 1",
            "a/d cnpg_n_c l=3,m=4 1",
            "b/d cnpg_n_c m=3,l=4 1"
        ]
    );
    assert_eq!(s.dropped_duplicates_total(), 1);
}

#[test]
fn another_label_name_is_another_series() {
    let a = built(
        "a:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: GAUGE}\n",
    );
    let b = built(
        "b:\n  query: q\n  name: n\n  metrics:\n  - m: {usage: LABEL}\n  - c: {usage: GAUGE}\n",
    );
    let e = built("e:\n  query: q\n  name: n\n  metrics:\n  - c: {usage: GAUGE}\n");
    let mut s = Snapshot::new(100);
    let row = [vec![Value::Text(""), Value::Int(1)]];
    s.hold_and_apply(key("a", "d"), def(&a), 1, run(&a, &["l", "c"], &row));
    s.hold_and_apply(key("b", "d"), def(&b), 1, run(&b, &["m", "c"], &row));
    s.hold_and_apply(
        key("e", "d"),
        def(&e),
        1,
        run(&e, &["c"], &[vec![Value::Int(1)]]),
    );
    assert_eq!(s.dropped_duplicates_total(), 0);
    assert_eq!(s.iter().count(), 3);
}

#[test]
fn a_later_kind_of_the_same_name_is_dropped() {
    let gauge = built(
        "a:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: GAUGE}\n",
    );
    let counter = built(
        "b:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - other: {usage: COUNTER}\n",
    );
    let mut s = Snapshot::new(100);
    s.hold_and_apply(
        key("b", "d"),
        def(&counter),
        1,
        run(
            &counter,
            &["l", "c", "other"],
            &[
                vec![Value::Text("x"), Value::Int(1), Value::Int(9)],
                vec![Value::Text("y"), Value::Int(2), Value::Int(9)],
            ],
        ),
    );
    assert_eq!(s.iter().count(), 4);
    s.hold_and_apply(
        key("a", "d"),
        def(&gauge),
        1,
        run(
            &gauge,
            &["l", "c"],
            &[vec![Value::Text("x"), Value::Int(5)]],
        ),
    );
    // Also the point that would be no duplicate.
    assert_eq!(
        view(&s),
        [
            "a/d cnpg_n_c l=x 5",
            "b/d cnpg_n_other l=x 9",
            "b/d cnpg_n_other l=y 9"
        ]
    );
    assert_eq!(s.dropped_duplicates_total(), 2);
    // An entry that is not exported decides nothing.
    s.fail(&key("a", "d"), &gauge.fingerprint, RunFailure::Timeout);
    assert_eq!(s.iter().count(), 4);
    assert_eq!(s.dropped_duplicates_total(), 0);
    // Neither does one whose metric has no point.
    s.hold_and_apply(key("a", "d"), def(&gauge), 2, run(&gauge, &["l", "c"], &[]));
    assert_eq!(s.iter().count(), 4);
}

#[test]
fn one_query_with_a_name_twice_exports_the_first_metric() {
    let same = built(
        "q:\n  query: q\n  metrics:\n  - a: {usage: COUNTER, name: x}\n  - b: {usage: COUNTER, name: x}\n",
    );
    let kinds = built(
        "r:\n  query: q\n  metrics:\n  - a: {usage: COUNTER, name: x}\n  - b: {usage: GAUGE, name: x}\n",
    );
    let row = [vec![Value::Int(1), Value::Int(2)]];
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "d"), def(&same), 1, run(&same, &["a", "b"], &row));
    s.hold_and_apply(
        key("r", "d"),
        def(&kinds),
        1,
        run(&kinds, &["a", "b"], &row),
    );
    assert_eq!(view(&s), ["q/d cnpg_q_x  1", "r/d cnpg_r_x  1"]);
    assert_eq!(s.dropped_duplicates_total(), 2);
}

#[test]
fn a_series_of_an_unknown_metric_is_not_exported() {
    let mut o = One::new();
    let mut r = counters(&o.c, &[("x", 1.0), ("y", 1.0)]);
    r.series[1].metric = 7;
    o.s.hold_and_apply(key("q", "a"), Arc::clone(&o.d), 1, r);
    assert_eq!(view(&o.s), ["q/a cnpg_q_c l=x 1"]);
}

// --- positions -----------------------------------------------------------

fn after(s: &Snapshot, p: &Position) -> Vec<String> {
    s.iter_after(p).map(|e| line(&e)).collect()
}

#[test]
fn an_export_resumes_after_any_position() {
    let c = built(COUNTER);
    let d = def(&c);
    let mut s = Snapshot::new(100);
    for (db, rows) in [
        ("a", &[("x", 1.0), ("y", 1.0)][..]),
        ("b", &[("x", 1.0), ("z", 1.0)]),
        ("c", &[("y", 1.0), ("z", 1.0), ("zz", 1.0)]),
        ("d", &[]),
        ("e", &[("q", 1.0)]),
    ] {
        s.hold_and_apply(key("q", db), Arc::clone(&d), 1, counters(&c, rows));
    }
    let all = view(&s);
    assert_eq!(all.len(), 5);
    let positions: Vec<Position> = s.iter().map(|e| e.position()).collect();
    assert!(positions.is_sorted());
    for (i, p) in positions.iter().enumerate() {
        assert_eq!(after(&s, p), all[i + 1..], "after {p:?}");
        for (j, e) in s.iter().enumerate() {
            assert_eq!(e.is_after(p), j > i);
        }
    }
    // The export that begins after a position and wraps around sends all.
    for p in &positions {
        let wrapped = after(&s, p)
            .into_iter()
            .chain(s.iter().take_while(|e| !e.is_after(p)).map(|e| line(&e)));
        let mut wrapped: Vec<String> = wrapped.collect();
        wrapped.sort();
        let mut want = all.clone();
        want.sort();
        assert_eq!(wrapped, want);
    }
}

#[test]
fn a_position_outlives_its_entry_and_its_series() {
    let c = built(COUNTER);
    let d = def(&c);
    let mut s = Snapshot::new(100);
    let rows = |labels: &[&str]| -> RunResult {
        let rows: Vec<(&str, f64)> = labels.iter().map(|l| (*l, 1.0)).collect();
        counters(&c, &rows)
    };
    /// The place of the label `l` in the database `db`.
    fn place(c: &Compiled, db: &str, l: &str) -> Position {
        let mut s = Snapshot::new(1);
        s.hold_and_apply(key("q", db), def(c), 1, counters(c, &[(l, 1.0)]));
        s.iter().next().unwrap().position()
    }
    s.hold_and_apply(key("q", "a"), Arc::clone(&d), 1, rows(&["a0"]));
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 1, rows(&["b0", "b1", "b2"]));
    s.hold_and_apply(key("q", "c"), Arc::clone(&d), 1, rows(&["c0"]));
    let p = place(&c, "b", "b1");
    assert_eq!(
        after(&s, &p),
        ["q/b cnpg_q_c l=b2 1", "q/c cnpg_q_c l=c0 1"]
    );
    // Series before the position come and go.
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 2, rows(&["b2"]));
    assert_eq!(after(&s, &p)[0], "q/b cnpg_q_c l=b2 1");
    s.hold_and_apply(
        key("q", "b"),
        Arc::clone(&d),
        3,
        rows(&["b", "b0", "b00", "b1", "b2"]),
    );
    assert_eq!(after(&s, &p)[0], "q/b cnpg_q_c l=b2 1");
    // So do the series of the position and those after it.
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 4, rows(&["b0", "b10", "b2"]));
    assert_eq!(after(&s, &p)[0], "q/b cnpg_q_c l=b10 1");
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 5, rows(&["b0", "b1"]));
    assert_eq!(after(&s, &p), ["q/c cnpg_q_c l=c0 1"]);
    // Not exported, then gone.
    s.fail(&key("q", "b"), &d.fingerprint, RunFailure::Error);
    assert_eq!(after(&s, &p)[0], "q/c cnpg_q_c l=c0 1");
    s.retain(&|k, _| &*k.database != "b");
    assert_eq!(after(&s, &p)[0], "q/c cnpg_q_c l=c0 1");
    // An entry that comes between is found.
    s.hold_and_apply(key("q", "bb"), Arc::clone(&d), 6, rows(&["0"]));
    assert_eq!(after(&s, &p)[0], "q/bb cnpg_q_c l=0 1");
    // Past the end, before the beginning, and the extremes.
    let mut last = place(&c, "c", "c0");
    assert!(after(&s, &last).is_empty());
    last.metric = u32::MAX;
    assert!(after(&s, &last).is_empty());
    assert!(after(&s, &place(&c, "cc", "")).is_empty());
    assert_eq!(after(&s, &place(&c, "", "zz")), view(&s));
}

#[test]
fn a_result_that_is_not_sorted_is_sorted() {
    let mut o = One::new();
    o.apply(100, &[("a", 1.0), ("b", 2.0), ("c", 3.0)]);
    let sorted = view(&o.s);
    let mut r = counters(&o.c, &[("a", 1.0), ("b", 2.0), ("c", 3.0)]);
    r.series.reverse();
    o.s.hold_and_apply(key("q", "a"), Arc::clone(&o.d), 200, r);
    assert_eq!(view(&o.s), sorted);
    assert_eq!(got(&o.starts()), [("a", 100), ("b", 100), ("c", 100)]);
}

// --- against a naive model -----------------------------------------------

/// A linear congruential generator: the same runs every time.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[derive(Clone)]
struct ModelSeries {
    metric: MetricDef,
    attributes: BTreeMap<String, String>,
    value: f64,
    start: u64,
    last: f64,
}

struct ModelEntry {
    series: BTreeMap<(u32, Vec<String>), ModelSeries>,
    observed: u64,
    exported: bool,
    fingerprint: [u8; 32],
}

type Line = (
    String,
    String,
    String,
    BTreeMap<String, String>,
    u64,
    Option<u64>,
);

fn model_view(model: &BTreeMap<(String, String), ModelEntry>) -> (Vec<Line>, usize) {
    let mut kinds: BTreeMap<String, Kind> = BTreeMap::new();
    let mut seen = Vec::new();
    let mut lines = Vec::new();
    let mut dropped = 0;
    for ((q, db), e) in model.iter().filter(|(_, e)| e.exported) {
        for s in e.series.values() {
            let kind = *kinds.entry(s.metric.name.clone()).or_insert(s.metric.kind);
            let id = (s.metric.name.clone(), s.attributes.clone());
            if kind != s.metric.kind || seen.contains(&id) {
                dropped += 1;
                continue;
            }
            seen.push(id);
            lines.push((
                q.clone(),
                db.clone(),
                s.metric.name.clone(),
                s.attributes.clone(),
                s.value.to_bits(),
                (s.metric.kind == Kind::Counter).then_some(s.start),
            ));
        }
    }
    (lines, dropped)
}

#[test]
fn random_runs_match_a_naive_model() {
    const MAX: usize = 30;
    // Three queries of one name, with labels in two orders and one kind apart.
    let queries: Vec<Compiled> = [
        "a:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n",
        "b:\n  query: q\n  name: n\n  metrics:\n  - m: {usage: LABEL}\n  - l: {usage: LABEL}\n  - g: {usage: GAUGE}\n  - c: {usage: COUNTER}\n",
        "c:\n  query: q\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: GAUGE}\n  - d: {usage: COUNTER}\n",
        "a:\n  query: changed\n  name: n\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n",
    ]
    .iter()
    .map(|y| built(y))
    .collect();
    let keys = ["a", "b", "c", "a"];
    let mut rng = Lcg(7);
    let mut snapshot = Snapshot::new(MAX);
    let mut model: BTreeMap<(String, String), ModelEntry> = BTreeMap::new();
    let (mut capped, mut duplicates) = (0, 0);
    for step in 1..2000_u64 {
        let which = usize::try_from(rng.below(4)).unwrap();
        let c = &queries[which];
        let db = ["x", "y", "z"][usize::try_from(rng.below(3)).unwrap()];
        let id = (keys[which].to_owned(), db.to_owned());
        let at = step * 10;
        match rng.below(10) {
            0 => {
                // Of an older definition, a failure changes nothing.
                let same = model
                    .get_mut(&id)
                    .filter(|e| e.fingerprint == c.fingerprint);
                let want = match same {
                    Some(e) => {
                        e.exported = false;
                        Failed::Stopped
                    }
                    None => Failed::Outdated,
                };
                let failure = RunFailure::Error;
                let failed = snapshot.fail(&key(&id.0, &id.1), &c.fingerprint, failure);
                assert_eq!(failed, want);
            }
            1 if rng.below(4) == 0 => {
                snapshot.retain(&|k, _| *k != key(&id.0, &id.1));
                model.remove(&id);
            }
            _ => {
                let n = rng.below(7);
                let cells: Vec<[String; 2]> = (0..n)
                    .map(|_| [rng.below(3).to_string(), rng.below(3).to_string()])
                    .collect();
                let values: Vec<[f64; 2]> = (0..n)
                    .map(|_| {
                        [0; 2].map(|_| match rng.below(8) {
                            0 => f64::NAN,
                            v => v as f64,
                        })
                    })
                    .collect();
                let rows: Vec<Vec<Value<'_>>> = cells
                    .iter()
                    .zip(&values)
                    .map(|(l, v)| {
                        vec![
                            Value::Text(&l[0]),
                            Value::Text(&l[1]),
                            Value::Float(v[0]),
                            Value::Float(v[1]),
                        ]
                    })
                    .collect();
                let names: Vec<&str> = c.columns.iter().map(|x| &*x.name).collect();
                let r = run(c, &names, &rows);
                let old = model.remove(&id).filter(|e| e.fingerprint == c.fingerprint);
                let total: usize = model.values().map(|e| e.series.len()).sum();
                let over = total + r.series.len() > MAX;
                let series = r.series.iter().map(|s: &Series| {
                    let MetricValue(value) = MetricValue::of(s);
                    let labels: Vec<String> = s.labels.iter().map(str::to_owned).collect();
                    let before = old.as_ref().and_then(|e| {
                        Some((e.observed, e.series.get(&(s.metric, labels.clone()))?))
                    });
                    let (start, last) = match before {
                        None => (at, value),
                        Some((observed, b)) => (
                            if value < b.last { observed } else { b.start },
                            if value.is_nan() { b.last } else { value },
                        ),
                    };
                    let attributes = c.labels.iter().cloned().zip(labels.clone()).collect();
                    (
                        (s.metric, labels),
                        ModelSeries {
                            metric: c.metrics[s.metric as usize].clone(),
                            attributes,
                            value,
                            start,
                            last,
                        },
                    )
                });
                let new = ModelEntry {
                    series: series.collect(),
                    observed: at,
                    exported: true,
                    fingerprint: c.fingerprint,
                };
                if over {
                    capped += 1;
                    let mut e = old.unwrap_or(ModelEntry {
                        series: BTreeMap::new(),
                        ..new
                    });
                    e.exported = false;
                    model.insert(id.clone(), e);
                } else {
                    model.insert(id.clone(), new);
                }
                let want = if over {
                    Applied::Capped
                } else {
                    Applied::Replaced
                };
                assert_eq!(
                    snapshot.hold_and_apply(key(&id.0, &id.1), def(c), at, r),
                    want
                );
            }
        }
        // Not read after every step, so that changes also add up.
        if rng.below(3) != 0 {
            let (lines, dropped) = model_view(&model);
            let got: Vec<Line> = snapshot
                .iter()
                .map(|e| {
                    (
                        e.key.query.to_string(),
                        e.key.database.to_string(),
                        e.metric.name.clone(),
                        e.labels
                            .iter()
                            .map(|(n, v)| (n.to_owned(), v.to_owned()))
                            .collect(),
                        number(&e).to_bits(),
                        e.start_unix_nanos,
                    )
                })
                .collect();
            assert_eq!(got, lines, "step {step}");
            assert_eq!(snapshot.dropped_duplicates_total(), dropped, "step {step}");
            let by_entry: usize = model
                .keys()
                .map(|(q, db)| snapshot.dropped_duplicates(&key(q, db)))
                .sum();
            assert_eq!(by_entry, dropped, "step {step}");
            duplicates += dropped;
        }
        let total: usize = model.values().map(|e| e.series.len()).sum();
        assert_eq!(snapshot.series_total(), total, "step {step}");
    }
    // The run reached what it is for.
    assert!(capped > 50, "{capped}");
    assert!(duplicates > 1000, "{duplicates}");
}

struct MetricValue(f64);

impl MetricValue {
    fn of(s: &Series) -> Self {
        match &s.value {
            argus_core::result::SampleValue::Number(f) => Self(*f),
            argus_core::result::SampleValue::Histogram(_) => panic!("a histogram"),
        }
    }
}

// --- the limit changes -------------------------------------------------------

#[test]
fn a_lower_series_limit_drops_nothing_held_and_caps_larger_results() {
    let mut o = One::new();
    o.apply(1, &[("x", 1.0), ("y", 2.0), ("z", 3.0)]);
    o.s.set_max_series_total(2);
    assert_eq!(o.s.series_total(), 3);
    assert_eq!(view(&o.s).len(), 3);
    // Another entry would push the total further over the new limit.
    let r = counters(&o.c, &[("w", 1.0)]);
    assert_eq!(
        o.s.hold_and_apply(key("q", "b"), Arc::clone(&o.d), 2, r),
        Applied::Capped
    );
    assert_eq!(o.s.series_total(), 3);
    assert_eq!(view(&o.s).len(), 3);
    // The entry itself, with as many series again, pushes nothing over.
    assert_eq!(
        o.apply(3, &[("x", 1.0), ("y", 2.0), ("w", 3.0)]),
        Applied::Replaced
    );
    assert_eq!(view(&o.s).len(), 3);
    // With one more it does: capped, and stopped, with its share kept.
    assert_eq!(
        o.apply(4, &[("w", 1.0), ("x", 1.0), ("y", 2.0), ("z", 3.0)]),
        Applied::Capped
    );
    assert!(view(&o.s).is_empty());
    assert_eq!(o.s.series_total(), 3);
    // A smaller result shrinks the total, and what it gave up is gone.
    assert_eq!(o.apply(5, &[("x", 1.0)]), Applied::Replaced);
    assert_eq!(o.s.series_total(), 1);
    assert_eq!(
        o.apply(6, &[("x", 1.0), ("y", 2.0), ("z", 3.0)]),
        Applied::Capped
    );
    assert_eq!(o.apply(7, &[("x", 1.0), ("y", 2.0)]), Applied::Replaced);
    // A higher limit lets more in.
    o.s.set_max_series_total(10);
    assert_eq!(
        o.apply(8, &[("x", 1.0), ("y", 2.0), ("z", 3.0)]),
        Applied::Replaced
    );
    // As for a new snapshot, the limit never passes what the index can hold.
    o.s.set_max_series_total(usize::MAX);
    assert_eq!(o.apply(9, &[("x", 1.0)]), Applied::Replaced);
}

const DATABASES: [&str; 10] = ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"];

/// Runs `q` in `database` with `n` series that no other database has.
fn apply_first(o: &mut One, database: &str, at: u64, n: usize) -> Applied {
    let labels: Vec<String> = (0..n).map(|i| format!("{database}/{i:02}")).collect();
    let rows: Vec<(&str, f64)> = labels.iter().map(|l| (l.as_str(), 1.0)).collect();
    let r = counters(&o.c, &rows);
    o.s.hold_and_apply(key("q", database), Arc::clone(&o.d), at, r)
}

/// Ten entries of ten series, as many as the limit.
fn full() -> One {
    let mut o = One::with_max(100);
    for db in DATABASES {
        assert_eq!(apply_first(&mut o, db, 1, 10), Applied::Replaced);
    }
    o
}

#[test]
fn a_grown_reserve_at_capacity_stops_no_query() {
    let mut o = full();
    o.s.set_reserved(1);
    assert_eq!(o.s.query_series_limit(), 99);
    for round in 2..5 {
        for db in DATABASES {
            assert_eq!(
                apply_first(&mut o, db, round, 10),
                Applied::Replaced,
                "{db}"
            );
        }
        assert_eq!((o.s.iter().count(), o.s.series_total()), (100, 100));
    }
    // A result larger than its entry is capped while the total is over, and
    // the entry is exported again with its next run.
    assert_eq!(apply_first(&mut o, "3", 5, 11), Applied::Capped);
    assert_eq!((o.s.iter().count(), o.s.series_total()), (90, 100));
    assert_eq!(apply_first(&mut o, "3", 6, 10), Applied::Replaced);
    assert_eq!((o.s.iter().count(), o.s.series_total()), (100, 100));
    assert!(o.s.iter().all(|e| e.start_unix_nanos == Some(1)));
}

#[test]
fn a_lower_limit_at_capacity_is_reached_as_the_entries_shrink() {
    let mut o = full();
    o.s.set_max_series_total(80);
    // Smaller results, though the total stays over the limit.
    for (n, db) in (1..).zip(&DATABASES[..4]) {
        assert_eq!(apply_first(&mut o, db, 2, 5), Applied::Replaced);
        assert_eq!(o.s.series_total(), 100 - 5 * n);
    }
    // At the limit, not over it: an entry that grows is over again.
    assert_eq!(o.s.series_total(), 80);
    assert_eq!(apply_first(&mut o, "0", 3, 6), Applied::Capped);
    assert_eq!(apply_first(&mut o, "1", 3, 1), Applied::Replaced);
    assert_eq!(apply_first(&mut o, "0", 4, 9), Applied::Replaced);
    assert_eq!(apply_first(&mut o, "0", 5, 10), Applied::Capped);
    assert_eq!(o.s.series_total(), 80);
    // Entries that are gone count too.
    o.s.retain(&|k, _| &*k.database != "9");
    assert_eq!(apply_first(&mut o, "0", 6, 10), Applied::Replaced);
    assert_eq!(o.s.series_total(), 71);
}

#[test]
fn an_entry_without_series_that_is_over_the_limit_gets_none() {
    let mut o = full();
    o.s.set_max_series_total(0);
    assert_eq!(apply_first(&mut o, "new", 2, 1), Applied::Capped);
    assert_eq!(apply_first(&mut o, "new", 2, 0), Applied::Replaced);
    for n in (0..=10).rev() {
        for db in DATABASES {
            assert_eq!(apply_first(&mut o, db, 2, n), Applied::Replaced);
        }
    }
    assert_eq!(o.s.series_total(), 0);
    assert_eq!(apply_first(&mut o, "0", 3, 1), Applied::Capped);
}

// --- bytes -------------------------------------------------------------------

/// Two labels, and a counter, a gauge and a histogram for each row.
const ROW: &str = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n  - h: {usage: HISTOGRAM}\n";

/// What a series takes besides its labels and what hangs on its sample.
const SERIES: usize = 32;
/// What a set of labels takes besides its text and 4 bytes per label.
const LABELS: usize = 48;
/// What a histogram takes besides 8 bytes per bound and bucket.
const HISTOGRAM: usize = 48;
/// What a counter takes more when its value is NaN.
const NAN_COUNTER: usize = 24;

fn histogram_bytes(h: &HistogramValue) -> usize {
    HISTOGRAM + 8 * (h.bounds.len() + h.buckets.len())
}

fn label_bytes(l: &LabelSet) -> usize {
    LABELS + l.iter().map(str::len).sum::<usize>() + 4 * l.len()
}

/// The documented size of an entry that holds `series`.
fn bytes_of(c: &Compiled, series: &[Series]) -> usize {
    let mut sets = BTreeMap::new();
    let mut bytes = 0;
    for s in series {
        sets.insert(Arc::as_ptr(&s.labels), label_bytes(&s.labels));
        bytes += SERIES;
        bytes += match &s.value {
            SampleValue::Histogram(h) => histogram_bytes(h),
            SampleValue::Number(v)
                if v.is_nan() && c.metrics[s.metric as usize].kind == Kind::Counter =>
            {
                NAN_COUNTER
            }
            SampleValue::Number(_) => 0,
        };
    }
    bytes + sets.values().sum::<usize>()
}

/// The size of what the snapshot exports of each entry, counted afresh.
fn exported_bytes(s: &Snapshot) -> BTreeMap<EntryKey, usize> {
    let mut entries: BTreeMap<EntryKey, usize> = BTreeMap::new();
    let mut sets = BTreeMap::new();
    for e in s.iter() {
        let bytes = entries.entry(e.key.clone()).or_default();
        *bytes += SERIES;
        *bytes += match e.value {
            SampleRef::Histogram(h) => histogram_bytes(h),
            SampleRef::Number(v) if v.is_nan() && e.metric.kind == Kind::Counter => NAN_COUNTER,
            SampleRef::Number(_) => 0,
        };
        let labels = e.position().labels;
        if sets
            .insert((e.key.clone(), Arc::as_ptr(&labels)), ())
            .is_none()
        {
            *bytes += label_bytes(&labels);
        }
    }
    entries
}

/// A run of [`ROW`] with a row for each of `labels`, a histogram of `bounds`
/// bounds in each.
fn row_run(c: &Compiled, labels: &[[String; 2]], counter: f64, bounds: usize) -> RunResult {
    let list = |f: &dyn Fn(usize) -> usize| {
        let items: Vec<String> = (0..bounds).map(|i| f(i).to_string()).collect();
        format!("{{{}}}", items.join(","))
    };
    let (edges, counts) = (list(&|i| i), list(&|i| i));
    let rows: Vec<Vec<Value<'_>>> = labels
        .iter()
        .map(|[l, m]| {
            vec![
                Value::Text(l),
                Value::Text(m),
                Value::Float(counter),
                Value::Float(f64::NAN),
                Value::Text(&edges),
                Value::Text(&counts),
                Value::Float(1.0),
                Value::Int(1000),
            ]
        })
        .collect();
    run(
        c,
        &["l", "m", "c", "g", "h", "h_bucket", "h_sum", "h_count"],
        &rows,
    )
}

/// `n` rows of labels that begin with `prefix`.
fn labels(prefix: &str, n: usize) -> Vec<[String; 2]> {
    (0..n)
        .map(|i| [format!("{prefix}{i}"), "m".to_owned()])
        .collect()
}

#[test]
fn the_default_limit_is_64_mib() {
    assert_eq!(Snapshot::DEFAULT_MAX_BYTES, 64 * 1024 * 1024);
    let c = built(COUNTER);
    let text = "x".repeat(1024);
    let rows: Vec<String> = (0..65_000).map(|i| format!("{i:08}{text}")).collect();
    let rows: Vec<(&str, f64)> = rows.iter().map(|l| (l.as_str(), 1.0)).collect();
    let mut b = RunBuilder::new(
        &c,
        Limits {
            max_series: 100_000,
            max_label_len: 2048,
        },
    );
    b.columns(&["l", "c"]).unwrap();
    for (l, v) in &rows {
        assert!(b.row(&[Value::Text(l), Value::Float(*v)]).is_continue());
    }
    let r = b.finish();
    assert!(bytes_of(&c, &r.series) > Snapshot::DEFAULT_MAX_BYTES);
    let mut s = Snapshot::new(1_000_000);
    assert_eq!(
        s.hold_and_apply(key("q", "a"), def(&c), 1, r.clone()),
        Applied::Capped
    );
    s.set_max_bytes(bytes_of(&c, &r.series));
    assert_eq!(
        s.hold_and_apply(key("q", "a"), def(&c), 1, r),
        Applied::Replaced
    );
}

#[test]
fn the_bytes_are_those_of_what_is_stored() {
    let c = built(ROW);
    let d = def(&c);
    let mut s = Snapshot::new(1000);
    assert_eq!(s.bytes_total(), 0);
    // Three series of one row share a set of 2 labels of 6 bytes together;
    // the histogram has 3 bounds (and 4 buckets).
    let r = row_run(&c, &labels("row_", 1), 1.0, 3);
    s.hold_and_apply(key("q", "a"), Arc::clone(&d), 1, r);
    let row = 3 * 32 + (48 + 6 + 8) + (48 + 24 + 32);
    assert_eq!(s.bytes_total(), row);
    // A NaN counter has a state of its own, a NaN gauge has none.
    let r = row_run(&c, &labels("row_", 1), f64::NAN, 3);
    s.hold_and_apply(key("q", "a"), Arc::clone(&d), 2, r);
    assert_eq!(s.bytes_total(), row + 24);
    // An entry that is not exported keeps its bytes.
    s.fail(&key("q", "a"), &c.fingerprint, RunFailure::Error);
    assert_eq!(s.bytes_total(), row + 24);
    // Ten rows elsewhere, then nothing.
    let r = row_run(&c, &labels("row_", 10), 1.0, 0);
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 2, r);
    let no_bounds = 3 * 32 + (48 + 6 + 8) + (48 + 8);
    assert_eq!(s.bytes_total(), row + 24 + 10 * no_bounds);
    let r = row_run(&c, &[], 1.0, 0);
    s.hold_and_apply(key("q", "b"), Arc::clone(&d), 3, r);
    assert_eq!(s.bytes_total(), row + 24);
    s.retain(&|k, _| &*k.database != "a");
    assert_eq!(s.bytes_total(), 0);
}

#[test]
fn a_label_set_is_counted_once_however_it_is_shared() {
    let c = built(ROW);
    let mut s = Snapshot::new(1000);
    let r = row_run(&c, &labels("row_", 100), 1.0, 1);
    // Each set is that of three series that are not next to each other.
    assert!(!Arc::ptr_eq(&r.series[0].labels, &r.series[1].labels));
    let want = bytes_of(&c, &r.series);
    s.hold_and_apply(key("q", "a"), def(&c), 1, r.clone());
    assert_eq!(s.bytes_total(), want);
    // Each series with a set of its own.
    let mut own = r;
    for series in &mut own.series {
        series.labels = Arc::new(LabelSet::clone(&series.labels));
    }
    let sets: usize = own.series.iter().map(|s| label_bytes(&s.labels)).sum();
    s.hold_and_apply(key("q", "a"), def(&c), 2, own.clone());
    assert_eq!(s.bytes_total(), want - sets / 3 + sets);
    // That the caller has them too makes no difference.
    drop(own);
    // A row with a series missing: its set is shared by two.
    let mut r = row_run(&c, &labels("row_", 100), 1.0, 1);
    let want = bytes_of(&c, &r.series);
    r.series.swap_remove(0);
    s.hold_and_apply(key("q", "a"), def(&c), 3, r);
    assert_eq!(s.bytes_total(), want - SERIES);
}

#[test]
fn long_labels_are_limited_by_bytes() {
    let c = built(COUNTER);
    let d = def(&c);
    let text = "x".repeat(1022);
    let of = |from: usize, n: usize| {
        let rows: Vec<String> = (from..from + n).map(|i| format!("{i:02}{text}")).collect();
        let rows: Vec<(&str, f64)> = rows.iter().map(|l| (l.as_str(), 1.0)).collect();
        counters(&c, &rows)
    };
    let one = 32 + 48 + 4 + 1024;
    let mut s = Snapshot::new(1000);
    s.set_max_bytes(10 * one);
    let (a, b) = (key("q", "a"), key("q", "b"));
    assert_eq!(
        s.hold_and_apply(a.clone(), Arc::clone(&d), 1, of(0, 6)),
        Applied::Replaced
    );
    assert_eq!(
        s.hold_and_apply(b.clone(), Arc::clone(&d), 1, of(20, 5)),
        Applied::Capped
    );
    assert_eq!((s.bytes_total(), s.iter().count()), (6 * one, 6));
    assert_eq!(
        s.hold_and_apply(b.clone(), Arc::clone(&d), 2, of(20, 4)),
        Applied::Replaced
    );
    assert_eq!((s.bytes_total(), s.iter().count()), (10 * one, 10));
    // Capped, and it keeps its share and its starts.
    assert_eq!(
        s.hold_and_apply(b.clone(), Arc::clone(&d), 3, of(20, 5)),
        Applied::Capped
    );
    assert_eq!((s.bytes_total(), s.iter().count()), (10 * one, 6));
    assert_eq!(
        s.hold_and_apply(b, Arc::clone(&d), 4, of(20, 4)),
        Applied::Replaced
    );
    assert_eq!(starts(&s)[9].1, 2);
    // A lower limit: what is no larger goes on, what is smaller shrinks.
    s.set_max_bytes(0);
    assert_eq!((s.bytes_total(), s.iter().count()), (10 * one, 10));
    assert_eq!(
        s.hold_and_apply(a.clone(), Arc::clone(&d), 5, of(0, 6)),
        Applied::Replaced
    );
    assert_eq!(
        s.hold_and_apply(a.clone(), Arc::clone(&d), 6, of(0, 2)),
        Applied::Replaced
    );
    assert_eq!(s.bytes_total(), 6 * one);
    assert_eq!(s.hold_and_apply(a, d, 7, of(0, 3)), Applied::Capped);
    assert_eq!(s.bytes_total(), 6 * one);
}

#[test]
fn each_limit_has_its_own_measure_of_larger() {
    // More series in fewer bytes: the byte limit that is passed does not cap
    // it, the series limit does, and the other way round.
    let c = built(COUNTER);
    let d = def(&c);
    let long = "x".repeat(1000);
    let few = || counters(&c, &[(&*long, 1.0)]);
    let many = || counters(&c, &[("a", 1.0), ("b", 1.0)]);
    let k = key("q", "a");
    let mut s = Snapshot::new(10);
    s.hold_and_apply(k.clone(), Arc::clone(&d), 1, few());
    s.set_max_bytes(1);
    assert_eq!(s.apply(&k, &d.fingerprint, 2, many()), Applied::Replaced);
    assert_eq!(s.apply(&k, &d.fingerprint, 3, few()), Applied::Capped);
    s.set_max_bytes(usize::MAX);
    s.set_max_series_total(1);
    assert_eq!(s.apply(&k, &d.fingerprint, 4, few()), Applied::Replaced);
    s.set_max_series_total(0);
    assert_eq!(s.apply(&k, &d.fingerprint, 5, few()), Applied::Replaced);
    assert_eq!(s.apply(&k, &d.fingerprint, 6, many()), Applied::Capped);
}

#[test]
fn self_metrics_have_no_bytes() {
    let mut o = One::new();
    o.s.set_max_bytes(0);
    let d = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    let k = key("argus_self", "");
    let r = self_result(&[(0, &["q"], f64::NAN)]);
    assert_eq!(
        o.s.hold_and_apply(k.clone(), Arc::clone(&d), 1, r),
        Applied::Replaced
    );
    assert_eq!((o.s.bytes_total(), o.s.self_metrics_total()), (0, 1));
    // An entry that changes its class changes what it counts.
    o.s.set_max_bytes(1000);
    assert_eq!(
        o.s.hold_and_apply(
            k.clone(),
            Arc::clone(&o.d),
            2,
            counters(&o.c, &[("x", 1.0)])
        ),
        Applied::Replaced
    );
    assert_eq!(o.s.bytes_total(), 32 + 48 + 4 + 1);
    o.s.hold(k, d);
    assert_eq!(o.s.bytes_total(), 0);
}

struct Held {
    fingerprint: [u8; 32],
    class: EntryClass,
    series: usize,
    bytes: usize,
    exported: bool,
}

#[test]
#[allow(clippy::too_many_lines, reason = "one random walk")]
fn the_bytes_equal_a_fresh_count_after_any_change() {
    let queries: Vec<Compiled> = [
        ROW.to_owned(),
        ROW.replace("query: q", "query: changed"),
        ROW.replace("q:\n", "r:\n"),
    ]
    .iter()
    .map(|y| built(y))
    .collect();
    let names = ["q", "q", "r"];
    let self_d = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    let mut rng = Lcg(11);
    let mut pick = |n: usize| usize::try_from(rng.below(n as u64)).unwrap();
    let mut s = Snapshot::new(60);
    let (mut max_bytes, mut max_series, mut reserved) = (20_000, 60, 0);
    s.set_max_bytes(max_bytes);
    let mut model: BTreeMap<EntryKey, Held> = BTreeMap::new();
    let (mut by_bytes, mut by_series, mut shrunk, mut outdated, mut replaced) = (0, 0, 0, 0, 0);
    for step in 1..=20_000_u64 {
        let which = pick(3);
        let c = &queries[which];
        let k = key(names[which], ["x", "y", "z"][pick(3)]);
        let held_series = |m: &BTreeMap<EntryKey, Held>, class| -> usize {
            m.values()
                .filter(|e| e.class == class)
                .map(|e| e.series)
                .sum()
        };
        let held_bytes =
            |m: &BTreeMap<EntryKey, Held>| -> usize { m.values().map(|e| e.bytes).sum() };
        let hold = |s: &mut Snapshot, m: &mut BTreeMap<EntryKey, Held>, d: Arc<QueryDef>| {
            let fresh = Held {
                fingerprint: d.fingerprint,
                class: d.class,
                series: 0,
                bytes: 0,
                exported: false,
            };
            if m.get(&k).is_none_or(|e| e.fingerprint != d.fingerprint) {
                m.insert(k.clone(), fresh);
            }
            s.hold(k.clone(), d);
        };
        match pick(20) {
            0 | 1 => {
                s.fail(&k, &c.fingerprint, RunFailure::Timeout);
                if let Some(e) = model.get_mut(&k)
                    && e.fingerprint == c.fingerprint
                {
                    e.exported = false;
                }
            }
            2 => hold(&mut s, &mut model, def(c)),
            3 => {
                s.retain(&|key, _| *key != k);
                model.retain(|key, e| *key != k || e.class == EntryClass::SelfMetrics);
            }
            4 => {
                max_bytes = pick(30_000);
                s.set_max_bytes(max_bytes);
            }
            5 => {
                max_series = 20 + pick(60);
                s.set_max_series_total(max_series);
            }
            6 => {
                reserved = pick(10);
                s.set_reserved(reserved);
            }
            7 => {
                hold(&mut s, &mut model, Arc::clone(&self_d));
                let n = pick(3);
                let rows = [(0, &["a"][..], f64::NAN), (0, &["b"][..], 1.0)];
                let r = self_result(&rows[..n]);
                let done = s.apply(&k, &self_d.fingerprint, step, r);
                assert_eq!(done, Applied::Replaced, "step {step}");
                let e = model.get_mut(&k).unwrap();
                (e.series, e.exported) = (n, true);
            }
            _ => {
                // Labels of the entry alone, so that no series is dropped as
                // a duplicate.
                let pad = "p".repeat(pick(60));
                let labels = labels(&format!("{}{}{pad}", k.query, k.database), pick(8));
                let counter = [1.0, f64::NAN][pick(2)];
                let mut r = row_run(c, &labels, counter, pick(30));
                if pick(20) == 0 {
                    r.series.reverse();
                }
                if pick(4) == 0 && !r.series.is_empty() {
                    r.series.remove(pick(r.series.len()));
                }
                if pick(30) == 0 {
                    r.capped_series = Some(9);
                    r.series.clear();
                }
                if pick(10) != 0 {
                    hold(&mut s, &mut model, def(c));
                }
                let (series, bytes) = (r.series.len(), bytes_of(c, &r.series));
                let self_total = held_series(&model, EntryClass::SelfMetrics);
                let series_limit = max_series - reserved.max(self_total).min(max_series);
                let others = held_series(&model, EntryClass::Query);
                let total_bytes = held_bytes(&model);
                let want = match model.get_mut(&k) {
                    Some(e) if e.fingerprint == c.fingerprint => {
                        let over_series =
                            series > e.series && others - e.series + series > series_limit;
                        let over_bytes =
                            bytes > e.bytes && total_bytes - e.bytes + bytes > max_bytes;
                        by_series += usize::from(over_series && !over_bytes);
                        by_bytes += usize::from(over_bytes && !over_series);
                        e.exported = r.capped_series.is_none() && !over_series && !over_bytes;
                        if e.exported {
                            shrunk += usize::from(bytes < e.bytes && total_bytes > max_bytes);
                            (e.series, e.bytes) = (series, bytes);
                            replaced += 1;
                            Applied::Replaced
                        } else {
                            Applied::Capped
                        }
                    }
                    _ => {
                        outdated += 1;
                        Applied::Outdated
                    }
                };
                let done = s.apply(&k, &c.fingerprint, step, r);
                assert_eq!(done, want, "step {step}");
            }
        }
        assert_eq!(s.bytes_total(), held_bytes(&model), "step {step}");
        let series = held_series(&model, EntryClass::Query);
        assert_eq!(s.series_total(), series, "step {step}");
        let mut fresh = exported_bytes(&s);
        for (k, e) in &model {
            if e.class == EntryClass::Query && e.exported {
                assert_eq!(fresh.remove(k).unwrap_or(0), e.bytes, "step {step} {k:?}");
            }
        }
    }
    // The walk reached what it is for.
    for n in [by_bytes, by_series, shrunk, outdated] {
        assert!(n > 100, "{by_bytes} {by_series} {shrunk} {outdated}");
    }
    assert!(replaced > 5000, "{replaced}");
}

// --- definitions -------------------------------------------------------------

#[test]
fn a_result_of_another_definition_is_refused() {
    let a = built(COUNTER);
    let b = built(&COUNTER.replace("query: q", "query: r"));
    let k = key("q", "a");
    let mut s = Snapshot::new(100);
    let late = |s: &mut Snapshot, at| s.apply(&k, &a.fingerprint, at, counters(&a, &[("x", 1.0)]));
    // An entry that was never planned.
    assert_eq!(late(&mut s, 1), Applied::Outdated);
    assert_eq!(
        s.fail(&k, &a.fingerprint, RunFailure::Error),
        Failed::Outdated
    );
    s.hold(k.clone(), def(&a));
    assert_eq!(late(&mut s, 2), Applied::Replaced);
    // A reload to `b`: the series of `a` go at once, and what is left of its
    // runs is refused, before and after the first run of `b`.
    s.hold(k.clone(), def(&b));
    assert_eq!((s.iter().count(), s.series_total()), (0, 0));
    assert_eq!(late(&mut s, 3), Applied::Outdated);
    assert_eq!(
        s.apply(&k, &b.fingerprint, 4, counters(&b, &[("x", 5.0)])),
        Applied::Replaced
    );
    assert_eq!(late(&mut s, 5), Applied::Outdated);
    assert_eq!(
        s.fail(&k, &a.fingerprint, RunFailure::Timeout),
        Failed::Outdated
    );
    assert_eq!(view(&s), ["q/a cnpg_q_c l=x 5"]);
    assert_eq!(got(&starts(&s)), [("x", 4)]);
    assert_eq!(
        s.fail(&k, &b.fingerprint, RunFailure::Timeout),
        Failed::Stopped
    );
    assert_eq!(s.iter().count(), 0);
    // Removed: results that arrive later are refused, capped ones too.
    s.retain(&|_, _| false);
    let mut capped = counters(&b, &[]);
    capped.capped_series = Some(9);
    assert_eq!(s.apply(&k, &b.fingerprint, 6, capped), Applied::Outdated);
    assert_eq!(s.series_total(), 0);
}

#[test]
fn holding_the_same_definition_again_keeps_everything() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0), ("y", 5.0)]);
    let again = def(&built(COUNTER));
    o.s.hold(key("q", "a"), Arc::clone(&again));
    assert_eq!(got(&o.starts()), [("x", 100), ("y", 100)]);
    assert_eq!(o.s.series_total(), 2);
    // The new definition is the one that is held.
    assert_eq!(Arc::strong_count(&again), 2);
    assert_eq!(Arc::strong_count(&o.d), 1);
    // Also while the entry is not exported.
    o.s.fail(&key("q", "a"), &o.c.fingerprint, RunFailure::Error);
    o.s.hold(key("q", "a"), Arc::clone(&o.d));
    assert_eq!(o.s.series_total(), 2);
    assert_eq!(o.s.iter().count(), 0);
}

#[test]
fn a_held_definition_frees_the_place_of_a_duplicate() {
    let a = built(COUNTER);
    let b = built(&COUNTER.replace("query: q", "query: r"));
    let mut s = Snapshot::new(100);
    for db in ["a", "b"] {
        s.hold_and_apply(key("q", db), def(&a), 1, counters(&a, &[("x", 1.0)]));
    }
    assert_eq!(view(&s), ["q/a cnpg_q_c l=x 1"]);
    s.hold(key("q", "a"), def(&b));
    assert_eq!(view(&s), ["q/b cnpg_q_c l=x 1"]);
    assert_eq!(s.dropped_duplicates_total(), 0);
}

// --- duplicates by entry -----------------------------------------------------

#[test]
fn duplicates_are_counted_for_the_entry_that_loses() {
    let c = built(COUNTER);
    let d = def(&c);
    let mut s = Snapshot::new(100);
    let apply = |s: &mut Snapshot, db: &str, rows: &[(&str, f64)]| {
        s.hold_and_apply(key("q", db), Arc::clone(&d), 1, counters(&c, rows));
    };
    apply(&mut s, "a", &[("m", 1.0), ("x", 1.0)]);
    // Dropped in the middle, at the end, and all of them.
    apply(&mut s, "b", &[("b", 2.0), ("m", 2.0), ("n", 2.0)]);
    apply(&mut s, "c", &[("c", 3.0), ("x", 3.0)]);
    apply(&mut s, "d", &[("m", 4.0), ("x", 4.0)]);
    apply(&mut s, "e", &[]);
    let by_entry = |s: &Snapshot| {
        ["a", "b", "c", "d", "e", "zz"].map(|db| s.dropped_duplicates(&key("q", db)))
    };
    assert_eq!(by_entry(&s), [0, 1, 1, 2, 0, 0]);
    assert_eq!(s.dropped_duplicates_total(), 4);
    // The level now, not a sum: reading it changes nothing.
    assert_eq!(by_entry(&s), [0, 1, 1, 2, 0, 0]);
    // An entry that is not exported drops nothing, and the next one wins.
    s.fail(&key("q", "a"), &d.fingerprint, RunFailure::Error);
    assert_eq!(by_entry(&s), [0, 0, 0, 2, 0, 0]);
    s.fail(&key("q", "d"), &d.fingerprint, RunFailure::Error);
    assert_eq!(by_entry(&s), [0; 6]);
    // More series than a word of the bitmap, all dropped.
    let labels: Vec<String> = (0..200).map(|i| format!("{i:03}")).collect();
    let many: Vec<(&str, f64)> = labels.iter().map(|l| (l.as_str(), 1.0)).collect();
    let mut s = Snapshot::new(1000);
    apply(&mut s, "a", &many);
    apply(&mut s, "b", &many);
    apply(&mut s, "c", &many[..70]);
    assert_eq!(by_entry(&s), [0, 200, 70, 0, 0, 0]);
}

// --- self-metrics --------------------------------------------------------------

fn self_def(names: &[(&str, Kind)], labels: &[&str]) -> Arc<QueryDef> {
    let metrics = names
        .iter()
        .map(|(name, kind)| MetricDef {
            name: (*name).to_owned(),
            kind: *kind,
            description: Arc::from(""),
        })
        .collect();
    let labels = labels.iter().map(|l| (*l).to_owned()).collect();
    Arc::new(QueryDef::self_metrics(metrics, labels))
}

fn self_result(rows: &[(u32, &[&str], f64)]) -> RunResult {
    RunResult {
        series: rows
            .iter()
            .map(|(metric, labels, v)| Series {
                metric: *metric,
                labels: Arc::new(LabelSet::new(*labels).unwrap()),
                value: SampleValue::Number(*v),
            })
            .collect(),
        dropped: Dropped::default(),
        capped_series: None,
    }
}

const RUNS: &str = "argus_self_query_runs_total";

#[test]
fn self_metrics_are_exported_like_the_others() {
    let mut o = One::new();
    o.apply(100, &[("x", 5.0)]);
    let d = self_def(
        &[(RUNS, Kind::Counter), ("argus_self_check", Kind::Gauge)],
        &["query"],
    );
    assert_eq!(d.class, EntryClass::SelfMetrics);
    assert_eq!(o.d.class, EntryClass::Query);
    let k = key("argus_self", "");
    let r = self_result(&[(0, &["q"], 3.0), (1, &["c"], 1.0)]);
    assert_eq!(
        o.s.hold_and_apply(k.clone(), Arc::clone(&d), 200, r),
        Applied::Replaced
    );
    assert_eq!(
        view(&o.s),
        [
            "argus_self/ argus_self_query_runs_total query=q 3",
            "argus_self/ argus_self_check query=c 1",
            "q/a cnpg_q_c l=x 5"
        ]
    );
    // Start times as for queries.
    let r = self_result(&[(0, &["q"], 1.0)]);
    assert_eq!(o.s.apply(&k, &d.fingerprint, 300, r), Applied::Replaced);
    assert_eq!(o.s.iter().next().unwrap().start_unix_nanos, Some(200));
    // Their own total.
    assert_eq!((o.s.series_total(), o.s.self_metrics_total()), (1, 1));
    // A superuser drops the queries, not these.
    o.s.retain(&|_, _| false);
    assert_eq!((o.s.series_total(), o.s.self_metrics_total()), (0, 1));
    assert_eq!(o.s.iter().count(), 1);
}

#[test]
fn kinds_and_duplicates_hold_for_self_metrics() {
    let gauges = self_def(&[("cnpg_q_c", Kind::Gauge)], &["l"]);
    let counters_def = self_def(&[("cnpg_q_c", Kind::Counter)], &["l"]);
    let mut o = One::new();
    o.apply(100, &[("x", 5.0), ("y", 5.0)]);
    let r = || self_result(&[(0, &["x"], 1.0)]);
    o.s.hold_and_apply(key("z", ""), Arc::clone(&counters_def), 1, r());
    assert_eq!(o.s.dropped_duplicates(&key("z", "")), 1);
    o.s.hold_and_apply(key("a", ""), gauges, 1, r());
    assert_eq!(o.s.dropped_duplicates(&key("q", "a")), 2);
    assert_eq!(view(&o.s), ["a/ cnpg_q_c l=x 1"]);
}

#[test]
fn self_metrics_are_never_rejected_and_take_their_reserve() {
    let mut o = One::with_max(5);
    let d = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    let k = key("argus_self", "");
    let of = |n: usize| {
        let names: Vec<String> = (0..n).map(|i| i.to_string()).collect();
        let rows: Vec<[&str; 1]> = names.iter().map(|n| [n.as_str()]).collect();
        let rows: Vec<(u32, &[&str], f64)> = rows.iter().map(|l| (0, &l[..], 1.0)).collect();
        self_result(&rows)
    };
    assert_eq!(o.s.query_series_limit(), 5);
    o.s.set_reserved(3);
    assert_eq!(o.s.query_series_limit(), 2);
    assert_eq!(
        o.apply(1, &[("x", 1.0), ("y", 1.0), ("z", 1.0)]),
        Applied::Capped
    );
    assert_eq!(o.apply(1, &[("x", 1.0), ("y", 1.0)]), Applied::Replaced);
    // Within the reserve, nothing changes for the queries.
    o.s.hold_and_apply(k.clone(), Arc::clone(&d), 1, of(3));
    assert_eq!((o.s.query_series_limit(), o.s.self_metrics_total()), (2, 3));
    assert_eq!(o.apply(2, &[("x", 1.0), ("y", 1.0)]), Applied::Replaced);
    // Past the reserve and the whole limit: not rejected, and the queries
    // have what is left.
    assert_eq!(o.s.apply(&k, &d.fingerprint, 2, of(4)), Applied::Replaced);
    assert_eq!(o.s.query_series_limit(), 1);
    assert_eq!(o.apply(3, &[("x", 1.0), ("y", 1.0)]), Applied::Replaced);
    assert_eq!(
        o.apply(3, &[("x", 1.0), ("y", 1.0), ("z", 1.0)]),
        Applied::Capped
    );
    assert_eq!(o.s.apply(&k, &d.fingerprint, 3, of(9)), Applied::Replaced);
    assert_eq!((o.s.query_series_limit(), o.s.self_metrics_total()), (0, 9));
    assert_eq!(o.s.series_total(), 2);
    // Fewer again.
    assert_eq!(o.s.apply(&k, &d.fingerprint, 4, of(0)), Applied::Replaced);
    assert_eq!((o.s.query_series_limit(), o.s.self_metrics_total()), (2, 0));
    assert_eq!(o.apply(5, &[("x", 1.0), ("y", 1.0)]), Applied::Replaced);
    // The limit and the reserve are set apart.
    o.s.set_max_series_total(10);
    assert_eq!(o.s.query_series_limit(), 7);
    o.s.set_reserved(usize::MAX);
    assert_eq!(o.s.query_series_limit(), 0);
    o.s.set_reserved(0);
    assert_eq!(o.s.query_series_limit(), 10);
}

#[test]
fn an_entry_that_changes_its_class_changes_its_total() {
    let mut o = One::new();
    o.apply(1, &[("x", 1.0), ("y", 1.0)]);
    let d = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    let k = key("q", "a");
    o.s.hold_and_apply(
        k.clone(),
        Arc::clone(&d),
        2,
        self_result(&[(0, &["q"], 1.0)]),
    );
    assert_eq!((o.s.series_total(), o.s.self_metrics_total()), (0, 1));
    o.apply(3, &[("x", 1.0), ("y", 1.0)]);
    assert_eq!((o.s.series_total(), o.s.self_metrics_total()), (2, 0));
}

#[test]
fn self_metrics_of_another_shape_have_another_fingerprint() {
    let base = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    for other in [
        self_def(&[(RUNS, Kind::Gauge)], &["query"]),
        self_def(&[("argus_self_x", Kind::Counter)], &["query"]),
        self_def(&[(RUNS, Kind::Counter)], &["database"]),
        self_def(&[(RUNS, Kind::Counter)], &["query", "database"]),
        self_def(&[(RUNS, Kind::Counter); 2], &["query"]),
        self_def(&[], &[RUNS, "query"]),
    ] {
        assert_ne!(base.fingerprint, other.fingerprint);
    }
    let again = self_def(&[(RUNS, Kind::Counter)], &["query"]);
    assert_eq!(base.fingerprint, again.fingerprint);
}
