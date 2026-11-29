//! The self-metrics of the exporters kept in shared memory (design section
//! 10.1), on a server.
#![cfg(feature = "test-hooks")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    missing_docs,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use harness::{Options, Server};

const DURATION: &str = "otel.sdk.exporter.operation.duration";

/// The duration series after `pairs` failed operations, each of its own
/// status and `error.type`, then `successes` successful ones: the series id,
/// its count and its attribute values, one line each. No metrics exporter
/// runs, so these are the only operations.
fn durations(pairs: u32, successes: u32) -> (Server, String) {
    let server = Server::start(&Options {
        conf: vec!["pg_argus.otlp_metrics_endpoint = 'http://127.0.0.1:9/v1/metrics'".to_owned()],
        ..Options::default()
    });
    server
        .psql(
            "CREATE FUNCTION exporter_durations(int, int) RETURNS text LANGUAGE c STRICT
                AS 'pg_argus', 'pg_argus_test_exporter_durations_wrapper';",
        )
        .expect("create the function");
    let text = server
        .psql(&format!("SELECT exporter_durations({pairs}, {successes})"))
        .unwrap();
    (server, text)
}

fn parse(text: &str) -> Vec<(&str, u64, &str)> {
    let series: Vec<(&str, u64, &str)> = text
        .lines()
        .map(|line| {
            let mut parts = line.splitn(3, ' ');
            let id = parts.next().unwrap();
            let count = parts.next().unwrap().parse().unwrap();
            (id, count, parts.next().unwrap_or_default())
        })
        .collect();
    assert!(
        series.iter().all(|(id, ..)| id.starts_with(DURATION)),
        "{text}"
    );
    series
}

/// Design 10.1: 40 operations, each of its own status and `error.type`. The
/// first 30 take a series each; one series is kept for a success, and the
/// last one for the 10 others, as `error.type="_OTHER"` without
/// `http.response.status_code`.
#[test]
fn duration_overflow_is_other() {
    let (server, text) = durations(40, 0);
    let series = parse(&text);
    let total: u64 = series.iter().map(|(_, count, _)| count).sum();
    assert_eq!(total, 40, "{text}");
    assert_eq!(series.len(), 31, "{text}");
    let other = format!("{DURATION}:error_no_status");
    let overflow: Vec<_> = series.iter().filter(|(id, ..)| *id == other).collect();
    assert_eq!(
        overflow,
        [&(
            other.as_str(),
            10,
            "_OTHER,otlp_http_metric_exporter,pg_argus_metrics_exporter,127.0.0.1,9"
        )],
        "{text}"
    );
    let with_status = format!("{DURATION}:error");
    assert_eq!(
        series
            .iter()
            .filter(|(id, count, _)| *id == with_status && *count == 1)
            .count(),
        30,
        "{text}"
    );
    server.assert_no_crash_restart();
}

/// Design 10.1: a success has no `error.type`, also once the errors have
/// taken every other series.
#[test]
fn success_is_never_overflow() {
    let (server, text) = durations(40, 1);
    let series = parse(&text);
    let total: u64 = series.iter().map(|(_, count, _)| count).sum();
    assert_eq!(total, 41, "{text}");
    let success: Vec<_> = series
        .iter()
        .filter(|(id, ..)| *id == DURATION)
        .map(|(_, count, _)| *count)
        .collect();
    assert_eq!(success, [1], "{text}");
    server.assert_no_crash_restart();
}
