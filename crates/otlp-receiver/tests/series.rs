//! The per-series checks: gaps, counter decreases, vanished series and the
//! OTLP schema (design section 13.3).
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

mod common;

use common::{counter, gauge, request};
use opentelemetry_proto::tonic::metrics::v1::Metric;
use otlp_receiver::Tracker;

const S: u64 = 1_000_000_000;

/// Export `n` (from 1) of `series`, each a gauge with attribute `database`.
fn export(tracker: &mut Tracker, n: u64, databases: &[&str]) {
    let metrics = databases
        .iter()
        .map(|d| gauge("argus_rows", &[("database", d)], n * S, 1.0))
        .collect();
    tracker.observe(&request(metrics));
}

#[test]
fn gap_is_counted() {
    let mut tracker = Tracker::default();
    export(&mut tracker, 1, &["a", "b"]);
    export(&mut tracker, 2, &["a"]);
    export(&mut tracker, 3, &["a", "b"]);
    let stats = tracker.stats();
    assert_eq!(stats.exports, 3);
    assert_eq!(stats.series, 2);
    assert_eq!(stats.gaps, 1);
    let gapped = tracker.gapped();
    assert_eq!(gapped.len(), 1);
    assert_eq!(gapped[0].0.attribute("database"), Some("b"));
    assert_eq!(gapped[0].1, 1);

    // The run of database b ended in export 2: its absence there is no gap.
    let mut tracker = Tracker::default();
    tracker.run_ended(2, |s| s.attribute("database") == Some("b"));
    export(&mut tracker, 1, &["a", "b"]);
    export(&mut tracker, 2, &["a"]);
    export(&mut tracker, 3, &["a", "b"]);
    assert_eq!(tracker.stats().gaps, 0);
}

#[test]
fn restart_is_no_gap() {
    // A series that the server exports again only some exports after its
    // restart missed no export; a gap after the restart still counts.
    let mut tracker = Tracker::default();
    export(&mut tracker, 1, &["a", "b"]);
    tracker.restart();
    export(&mut tracker, 2, &["a"]);
    // The series of the run before the restart still count.
    assert_eq!(tracker.stats().series, 2);
    export(&mut tracker, 3, &["a", "b"]);
    assert_eq!(tracker.stats().gaps, 0);
    export(&mut tracker, 4, &["a"]);
    export(&mut tracker, 5, &["a", "b"]);
    let stats = tracker.stats();
    assert_eq!(stats.gaps, 1);
    assert_eq!(stats.exports, 5);
    assert_eq!(stats.series, 2);
}

#[test]
fn counter_decrease_without_new_start() {
    let mut tracker = Tracker::default();
    tracker.observe(&request(vec![counter("c", &[], S, 2 * S, 10.0)]));
    tracker.observe(&request(vec![counter("c", &[], S, 3 * S, 5.0)]));
    assert_eq!(tracker.stats().decreases, 1);

    let mut tracker = Tracker::default();
    tracker.observe(&request(vec![counter("c", &[], S, 2 * S, 10.0)]));
    tracker.observe(&request(vec![counter("c", &[], 2 * S, 3 * S, 5.0)]));
    assert_eq!(tracker.stats().decreases, 0);
}

#[test]
fn vanished_series_is_flagged() {
    let mut tracker = Tracker::default();
    tracker.observe(&request(vec![
        gauge("x", &[("database", "gone")], S, 1.0),
        gauge("x", &[("database", "kept")], S, 1.0),
    ]));
    tracker.expect_gone(|s| s.name == "x" && s.attribute("database") == Some("gone"));
    assert_eq!(tracker.stats().vanished, 0);
    tracker.observe(&request(vec![
        gauge("x", &[("database", "gone")], 2 * S, 1.0),
        gauge("x", &[("database", "kept")], 2 * S, 1.0),
    ]));
    assert_eq!(tracker.stats().vanished, 1);
}

#[test]
fn vanished_after_a_time() {
    // Gone only from the exports after 3 s: a server that drops the series
    // at a later round still exports them until then.
    let mut tracker = Tracker::default();
    tracker.expect_gone_after(3 * S, |s| s.attribute("database") == Some("gone"));
    for n in 1..=4 {
        tracker.observe(&request(vec![
            gauge("x", &[("database", "gone")], n * S, 1.0),
            gauge("x", &[("database", "kept")], n * S, 1.0),
        ]));
        assert_eq!(tracker.stats().vanished, n.saturating_sub(3), "export {n}");
    }
}

#[test]
fn schema_violations_counted() {
    let errors = |metric: Metric| {
        let mut tracker = Tracker::default();
        tracker.observe(&request(vec![metric]));
        tracker.stats().schema_errors
    };
    assert_eq!(errors(gauge("", &[], S, 1.0)), 1, "empty name");
    let mut no_data = gauge("g", &[], S, 1.0);
    no_data.data = None;
    assert_eq!(errors(no_data), 1, "no data");
    assert_eq!(errors(gauge("g", &[], 0, 1.0)), 1, "time 0");
    assert_eq!(
        errors(counter("c", &[], 3 * S, 2 * S, 1.0)),
        1,
        "start after time"
    );
    assert_eq!(errors(gauge("g", &[("a", "b")], S, 1.0)), 0, "valid gauge");
    assert_eq!(errors(counter("c", &[], S, 2 * S, 1.0)), 0, "valid counter");
}
