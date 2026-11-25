//! Tests of the result of a run (design sections 4.3, 6.3, 6.8 and 6.9).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

mod common;

use std::ops::ControlFlow;
use std::time::Instant;

use argus_core::convert::histogram::MAX_BOUNDS;
use argus_core::definition::Compiled;
use argus_core::result::{ColumnMismatch, Limits, RunBuilder, RunResult, SampleValue};
use argus_core::value::Value;
use common::built;

const LIMITS: Limits = Limits {
    max_series: 100,
    max_label_len: 1024,
};

const ONE_LABEL: &str = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - a: {usage: GAUGE}\n  - b: {usage: COUNTER}\n";

/// Runs `rows` of a result with the columns `names`.
fn run(c: &Compiled, limits: Limits, names: &[&str], rows: &[Vec<Value<'_>>]) -> RunResult {
    let mut b = RunBuilder::new(c, limits);
    b.columns(names).unwrap();
    for row in rows {
        assert!(b.row(row).is_continue());
    }
    b.finish()
}

fn number(v: &SampleValue) -> f64 {
    match v {
        SampleValue::Number(f) => *f,
        SampleValue::Histogram(_) => panic!("a histogram"),
    }
}

fn labels_of(s: &argus_core::result::Series) -> Vec<&str> {
    s.labels.iter().collect()
}

#[test]
fn a_row_gives_one_series_per_value_column() {
    let c = built(ONE_LABEL);
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "b"],
        &[vec![Value::Text("x"), Value::Int(1), Value::Float(2.5)]],
    );
    assert_eq!(r.series.len(), 2);
    assert_eq!((r.series[0].metric, number(&r.series[0].value)), (0, 1.0));
    assert_eq!((r.series[1].metric, number(&r.series[1].value)), (1, 2.5));
    assert_eq!(labels_of(&r.series[0]), ["x"]);
    assert_eq!(r.capped_series, None);
    assert_eq!(r.dropped, argus_core::result::Dropped::default());
}

#[test]
fn a_column_count_mismatch_is_an_error_and_exports_nothing() {
    let c = built(ONE_LABEL);
    let mut b = RunBuilder::new(&c, LIMITS);
    let e = b.columns(&["l", "a"]).unwrap_err();
    assert_eq!(
        e,
        ColumnMismatch {
            expected: 3,
            actual: 2
        }
    );
    assert!(e.to_string().contains('2') && e.to_string().contains('3'));
    assert!(b.row(&[Value::Text("x"), Value::Int(1)]).is_break());
    let r = b.finish();
    assert!(r.series.is_empty());
    assert_eq!(r.capped_series, None);
}

#[test]
fn rows_before_the_columns_are_ignored() {
    let c = built(ONE_LABEL);
    let mut b = RunBuilder::new(&c, LIMITS);
    assert!(
        b.row(&[Value::Text("x"), Value::Int(1), Value::Int(1)])
            .is_break()
    );
    assert!(b.finish().series.is_empty());
}

#[test]
fn a_missing_value_column_exports_the_other_metrics() {
    let c = built(ONE_LABEL);
    // Three columns, as expected, but `b` is another name.
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "other"],
        &[vec![Value::Text("x"), Value::Int(1), Value::Int(9)]],
    );
    assert_eq!(r.series.len(), 1);
    assert_eq!(r.series[0].metric, 0);
}

#[test]
fn a_repeated_series_keeps_the_first_and_counts_one() {
    let c = built(ONE_LABEL);
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "b"],
        &[
            vec![Value::Text("x"), Value::Int(1), Value::Int(10)],
            vec![Value::Text("x"), Value::Int(2), Value::Int(20)],
        ],
    );
    assert_eq!(r.series.len(), 2);
    assert_eq!(number(&r.series[0].value), 1.0);
    assert_eq!(number(&r.series[1].value), 10.0);
    // One per metric of the second row.
    assert_eq!(r.dropped.duplicate, 2);
}

#[test]
fn a_repeated_result_column_keeps_the_first() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - a: {usage: GAUGE}\n  - z: {usage: DISCARD}\n",
    );
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "a"],
        &[vec![Value::Text("x"), Value::Int(1), Value::Int(2)]],
    );
    assert_eq!(r.series.len(), 1);
    assert_eq!(number(&r.series[0].value), 1.0);
    assert_eq!(r.dropped.duplicate, 1);
}

#[test]
fn the_same_labels_under_two_metrics_are_two_series() {
    let c = built(ONE_LABEL);
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "b"],
        &[vec![Value::Text("x"), Value::Int(1), Value::Int(1)]],
    );
    assert_eq!(r.series.len(), 2);
    assert_eq!(r.dropped.duplicate, 0);
}

#[test]
fn the_series_are_sorted_by_metric_then_labels_as_bytes() {
    let c = built(ONE_LABEL);
    let rows: Vec<Vec<Value<'_>>> = ["b", "é", "a", "B", ""]
        .iter()
        .map(|l| vec![Value::Text(l), Value::Int(1), Value::Int(1)])
        .collect();
    let r = run(&c, LIMITS, &["l", "a", "b"], &rows);
    let got: Vec<(u32, Vec<&str>)> = r.series.iter().map(|s| (s.metric, labels_of(s))).collect();
    let want: Vec<(u32, Vec<&str>)> = [0, 1]
        .iter()
        .flat_map(|m| ["", "B", "a", "b", "é"].iter().map(move |l| (*m, vec![*l])))
        .collect();
    assert_eq!(got, want);
}

#[test]
fn labels_compare_value_by_value_in_yaml_order() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
    );
    let rows = [("ab", "a"), ("a", "bz"), ("a", "b")]
        .iter()
        .map(|(a, b)| vec![Value::Text(a), Value::Text(b), Value::Int(1)])
        .collect::<Vec<_>>();
    let r = run(&c, LIMITS, &["a", "b", "v"], &rows);
    let got: Vec<Vec<&str>> = r.series.iter().map(labels_of).collect();
    assert_eq!(got, [vec!["a", "b"], vec!["a", "bz"], vec!["ab", "a"]]);
}

#[test]
fn rows_that_cannot_be_labelled_are_counted_by_reason() {
    let c = built(ONE_LABEL);
    let long = "x".repeat(5);
    let limits = Limits {
        max_series: 100,
        max_label_len: 4,
    };
    let r = run(
        &c,
        limits,
        &["l", "a", "b"],
        &[
            vec![Value::Text(&long), Value::Int(1), Value::Int(1)],
            vec![Value::Bytes(&[0xff]), Value::Int(1), Value::Int(1)],
            vec![Value::Text("ok"), Value::Int(1), Value::Int(1)],
        ],
    );
    assert_eq!(r.series.len(), 2);
    assert_eq!(r.dropped.label_too_long, 1);
    assert_eq!(r.dropped.label, 1);
    // A repeated or missing label column drops every row as `label`.
    let r = run(
        &c,
        LIMITS,
        &["l", "l", "a"],
        &[vec![Value::Text("x"), Value::Text("y"), Value::Int(1)]],
    );
    assert!(r.series.is_empty());
    assert_eq!(r.dropped.label, 1);
    let r = run(
        &c,
        LIMITS,
        &["x", "a", "b"],
        &[vec![Value::Text("x"), Value::Int(1), Value::Int(1)]],
    );
    assert_eq!(r.dropped.label, 1);
}

#[test]
fn a_sample_that_cannot_be_converted_leaves_the_others() {
    let c = built(ONE_LABEL);
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "b"],
        &[vec![Value::Text("x"), Value::Text("nope"), Value::Int(3)]],
    );
    assert_eq!(r.series.len(), 1);
    assert_eq!(r.series[0].metric, 1);
    assert_eq!(r.dropped.conversion, 1);
}

#[test]
fn a_histogram_is_a_series() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n",
    );
    let names = ["l", "h", "h_bucket", "h_sum", "h_count", "g"];
    let good = [
        Value::Text("x"),
        Value::Text("{1,2}"),
        Value::Text("{1,3}"),
        Value::Float(4.5),
        Value::Int(5),
        Value::Int(7),
    ];
    let bad = [
        Value::Text("y"),
        Value::Text("{1,2"),
        Value::Text("{1,3}"),
        Value::Float(4.5),
        Value::Int(5),
        Value::Int(8),
    ];
    let r = run(&c, LIMITS, &names, &[good.to_vec(), bad.to_vec()]);
    assert_eq!(r.series.len(), 3);
    let SampleValue::Histogram(h) = &r.series[0].value else {
        panic!("not a histogram");
    };
    assert_eq!(&*h.bounds, &[1.0, 2.0]);
    assert_eq!(&*h.buckets, &[1, 2, 2]);
    assert_eq!(r.series[0].metric, 0);
    assert_eq!(r.series[1].metric, 1);
    assert_eq!(r.dropped.conversion, 1);
    // Repeated labels give a duplicate histogram too.
    let r = run(&c, LIMITS, &names, &[good.to_vec(), good.to_vec()]);
    assert_eq!(r.series.len(), 2);
    assert_eq!(r.dropped.duplicate, 2);
}

#[test]
fn a_row_of_a_histogram_with_too_many_bounds_is_a_conversion() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    let bounds = format!(
        "{{{}}}",
        (0..=MAX_BOUNDS)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let r = run(
        &c,
        LIMITS,
        &["h", "h_bucket", "h_sum", "h_count"],
        &[vec![
            Value::Text(&bounds),
            Value::Text("{}"),
            Value::Int(0),
            Value::Int(0),
        ]],
    );
    assert!(r.series.is_empty());
    assert_eq!(r.dropped.conversion, 1);
}

fn many(c: &Compiled, limits: Limits, n: usize, repeat: usize) -> RunResult {
    let names = ["l", "a", "b"];
    let mut b = RunBuilder::new(c, limits);
    b.columns(&names).unwrap();
    for _ in 0..repeat {
        for i in 0..n {
            let label = format!("k{i}");
            assert!(
                b.row(&[Value::Text(&label), Value::Int(1), Value::Int(1)])
                    .is_continue()
            );
        }
    }
    b.finish()
}

#[test]
fn up_to_the_limit_all_series_stay() {
    let c = built(ONE_LABEL);
    let limits = Limits {
        max_series: 6,
        max_label_len: 1024,
    };
    let r = many(&c, limits, 3, 1);
    assert_eq!(r.series.len(), 6);
    assert_eq!(r.capped_series, None);
}

#[test]
fn past_the_limit_storing_stops_and_counting_goes_on() {
    let c = built(ONE_LABEL);
    let limits = Limits {
        max_series: 5,
        max_label_len: 1024,
    };
    // 20 labels and two metrics are 40 series, 5 of them stored. The second
    // pass repeats them: the 5 stored ones are duplicates, and the 35 that
    // were never stored count again, so the count is an upper bound.
    let r = many(&c, limits, 20, 2);
    assert!(r.series.is_empty());
    assert_eq!(r.capped_series, Some(75));
    assert_eq!(r.dropped.duplicate, 5);
    // Without repeats past the limit the count is exact.
    let r = many(&c, limits, 20, 1);
    assert_eq!(r.capped_series, Some(40));
    assert_eq!(r.dropped.duplicate, 0);
}

#[test]
fn counting_past_the_limit_holds_no_more_than_the_limit() {
    let c = built(ONE_LABEL);
    let limits = Limits {
        max_series: 10,
        max_label_len: 1024,
    };
    let mut b = RunBuilder::new(&c, limits);
    b.columns(&["l", "a", "b"]).unwrap();
    // 500 000 rows of two samples each.
    for i in 0..500_000 {
        let l = i.to_string();
        assert!(
            b.row(&[Value::Text(&l), Value::Int(1), Value::Int(1)])
                .is_continue()
        );
        assert!(b.held_series() <= 10);
    }
    assert_eq!(b.held_series(), 10);
    assert_eq!(b.finish().capped_series, Some(1_000_000));
}

#[test]
fn a_limit_of_zero_caps_the_first_series() {
    let c = built(ONE_LABEL);
    let limits = Limits {
        max_series: 0,
        max_label_len: 1024,
    };
    let r = many(&c, limits, 1, 1);
    assert!(r.series.is_empty());
    assert_eq!(r.capped_series, Some(2));
}

#[test]
fn a_row_keeps_flowing_while_counting() {
    let c = built(ONE_LABEL);
    let limits = Limits {
        max_series: 1,
        max_label_len: 1024,
    };
    let mut b = RunBuilder::new(&c, limits);
    b.columns(&["l", "a", "b"]).unwrap();
    for i in 0..4 {
        let l = i.to_string();
        let flow = b.row(&[Value::Text(&l), Value::Int(1), Value::Int(1)]);
        assert_eq!(flow, ControlFlow::Continue(()));
    }
    assert_eq!(b.finish().capped_series, Some(8));
}

#[test]
fn unix_nanos_are_not_part_of_the_series() {
    // The same labels at two moments are one series: the builder has no time.
    let c = built(ONE_LABEL);
    let r = run(
        &c,
        LIMITS,
        &["l", "a", "b"],
        &[
            vec![Value::Text("x"), Value::Int(1), Value::Int(1)],
            vec![Value::Text("x"), Value::Int(1), Value::Int(1)],
        ],
    );
    assert_eq!(r.series.len(), 2);
    assert_eq!(r.dropped.duplicate, 2);
}

/// `n` histograms without labels, and the columns of their result.
fn histograms(n: usize) -> (Compiled, Vec<String>) {
    let mut yaml = String::from("q:\n  query: q\n  metrics:\n");
    let mut names = Vec::new();
    for i in 0..n {
        yaml.push_str(&format!("  - h{i:03}: {{usage: HISTOGRAM}}\n"));
        for part in ["", "_bucket", "_sum", "_count"] {
            names.push(format!("h{i:03}{part}"));
        }
    }
    (built(&yaml), names)
}

fn histogram_row(n: usize) -> Vec<Value<'static>> {
    let one = [
        Value::Text("{1,2}"),
        Value::Text("{1,2}"),
        Value::Float(1.0),
        Value::Int(2),
    ];
    one.repeat(n)
}

#[test]
fn the_columns_of_histograms_are_resolved_once() {
    // The time of a row grows with its histograms, not with their square:
    // the columns are looked up when the result begins.
    let time = |n: usize| {
        let (c, names) = histograms(n);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let row = histogram_row(n);
        let mut b = RunBuilder::new(&c, LIMITS);
        b.columns(&names).unwrap();
        let runs = (0..5).map(|_| {
            let started = Instant::now();
            for _ in 0..40 {
                assert!(b.row(&row).is_continue());
            }
            started.elapsed()
        });
        runs.min().unwrap()
    };
    let (few, many) = (time(10), time(100));
    assert!(
        !common::timing_enforced() || many < few * 20,
        "10 histograms {few:?}, 100 {many:?}"
    );
}

#[test]
fn histograms_past_the_limit_are_counted_as_before() {
    let (c, names) = histograms(3);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let good = histogram_row(3);
    // The second histogram of the row cannot be converted.
    let mut bad = histogram_row(3);
    bad[4] = Value::Text("{1,2");
    let of = |max_series: usize, rows: &[Vec<Value<'_>>]| {
        let limits = Limits {
            max_series,
            max_label_len: 10,
        };
        run(&c, limits, &names, rows)
    };
    // Never stored: past the limit of 0, and of 2 for the third histogram.
    let r = of(0, &[good.clone(), bad.clone()]);
    assert_eq!((r.capped_series, r.dropped.conversion), (Some(5), 1));
    assert_eq!(r.dropped.duplicate, 0);
    let r = of(2, &[good.clone(), bad.clone()]);
    assert_eq!((r.capped_series, r.dropped.conversion), (Some(4), 1));
    assert_eq!(r.dropped.duplicate, 1);
    // A histogram that repeats, or that fails, at the limit exactly.
    let r = of(3, &[good.clone(), bad, good]);
    assert_eq!((r.capped_series, r.dropped.conversion), (None, 1));
    assert_eq!((r.series.len(), r.dropped.duplicate), (3, 5));
}
