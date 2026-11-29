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

/// Design 10.1: 40 operations, each of its own status and `error.type`. The
/// first 31 take a series each; the last series is kept for the 9 others, as
/// `error.type="_OTHER"` without `http.response.status_code`. No metrics
/// exporter runs, so these are the only operations.
#[test]
fn duration_overflow_is_other() {
    let server = Server::start(&Options {
        conf: vec!["pg_argus.otlp_metrics_endpoint = 'http://127.0.0.1:9/v1/metrics'".to_owned()],
        ..Options::default()
    });
    server
        .psql(
            "CREATE FUNCTION exporter_durations(int) RETURNS text LANGUAGE c STRICT
                AS 'pg_argus', 'pg_argus_test_exporter_durations_wrapper';",
        )
        .expect("create the function");
    let text = server.psql("SELECT exporter_durations(40)").unwrap();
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
    let total: u64 = series.iter().map(|(_, count, _)| count).sum();
    assert_eq!(total, 40, "{text}");
    assert_eq!(series.len(), 32, "{text}");
    let other = format!("{DURATION}:error_no_status");
    let overflow: Vec<_> = series.iter().filter(|(id, ..)| *id == other).collect();
    assert_eq!(
        overflow,
        [&(
            other.as_str(),
            9,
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
        31,
        "{text}"
    );
    server.assert_no_crash_restart();
}
