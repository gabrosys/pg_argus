//! The export tick of the launcher and the settings of the metrics exporter
//! (design sections 3.4, 4.6 and 9.3), on a server: a test launcher exports
//! synthetic gauges through the extension's exporter to an in-test receiver.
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

use std::thread::sleep;
use std::time::Duration;

use harness::{Options, Server, State};
use otlp_receiver::{Received, Recording as Receiver, Reply};

const LAUNCHER: &str = "pg_argus test export launcher";

const FUNCTIONS: &str = "
CREATE FUNCTION export_series(bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_series_wrapper';
CREATE FUNCTION export_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_state_wrapper';
CREATE FUNCTION fault(text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_fault_wrapper';
CREATE FUNCTION export_self_metrics(bool) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_self_metrics_wrapper';
CREATE FUNCTION exporter_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_set_wrapper';
CREATE FUNCTION export_refuse_offer(bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_refuse_offer_wrapper';
CREATE FUNCTION export_refuse_series(bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_refuse_series_wrapper';
";

const EXPORTED: &str = "otel.sdk.exporter.metric_data_point.exported";

/// An export interval whose deadline, 108 s after the tick, leaves the requests of
/// an export far more time than they take: the outcomes then do not depend on how
/// fast a loaded machine runs. The test launcher's first tick comes at once.
const LONG: &str = "pg_argus.export_interval = '120s'";

/// Longer than the deadline: an attempt ends at the deadline, and is not retried.
const LONG_ATTEMPT: &str = "pg_argus.otlp_timeout = '200s'";

/// A server whose exporter sends to `receiver`, and a test launcher that
/// exports `series` gauges.
fn start(receiver: &Receiver, series: u64, conf: &[&str], before: &str) -> Server {
    let mut lines = vec![
        "pg_argus.test_exporter = on".to_owned(),
        format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url()),
    ];
    lines.extend(conf.iter().map(|line| (*line).to_owned()));
    let server = Server::start(&Options {
        conf: lines,
        ..Options::default()
    });
    server
        .psql(&format!("{}{FUNCTIONS}", harness::HANDOFF_SQL))
        .expect("create the functions");
    assert_eq!(
        server
            .psql(&format!("SELECT export_series({series})"))
            .as_deref(),
        Ok("t")
    );
    if !before.is_empty() {
        assert_eq!(server.psql(before).as_deref(), Ok("t"), "{before}");
    }
    harness::start_test_launcher(
        &server,
        LAUNCHER,
        || Ok(harness::handoff_state(&server)?.pid("launcher_pid")),
        || {
            let started = server.psql(&format!(
                "SELECT start_handoff('pg_argus_test_export_launcher_main', '{LAUNCHER}', 0)"
            ));
            assert_eq!(started.as_deref(), Ok("t"));
        },
    );
    server
}

fn state(server: &Server) -> Result<State, String> {
    Ok(State::parse(&server.psql("SELECT export_state()")?))
}

fn wait_state(server: &Server, what: &str, condition: impl Fn(&State) -> bool) -> State {
    harness::wait_state(what, || state(server), condition)
}

fn labels(receiver: &Receiver, request: usize) -> Vec<String> {
    receiver.received()[request].attribute("l")
}

fn wait_received(receiver: &Receiver, what: &str, condition: impl Fn(&[Received]) -> bool) {
    harness::wait_until(what, || condition(&receiver.received()));
}

/// The value of the series of `metric` whose attribute `key` is `value`, or
/// that has no `key` when `value` is `None`.
fn number(r: &Received, metric: &str, key: &str, value: Option<&str>) -> Option<f64> {
    r.numbers(metric)
        .into_iter()
        .find(|(attributes, _)| {
            attributes
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
                == value
        })
        .map(|(_, v)| v)
}

/// The points of `EXPORTED` that a request reports: without and with `error.type`.
fn exported(r: &Received) -> (Option<f64>, Option<f64>) {
    (
        number(r, EXPORTED, "error.type", None),
        number(r, EXPORTED, "error.type", Some("rejected")),
    )
}

#[test]
fn every_request_of_an_export_has_the_tick_deadline() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    let server = start(
        &receiver,
        50,
        &[
            LONG,
            LONG_ATTEMPT,
            "pg_argus.otlp_max_points_per_request = 10",
        ],
        "",
    );
    let s = wait_state(&server, "one export ended", |s| s.n("ok") >= 1);
    let received = receiver.received();
    let first: Vec<_> = received
        .iter()
        .take(5)
        .map(otlp_receiver::Received::points)
        .collect();
    assert_eq!(first, [10; 5], "the requests of the first export");
    assert_eq!(s.n("partial") + s.n("error"), 0, "{s:?}");
    for id in 1..=5 {
        assert_eq!(
            s.n(&format!("offset_{id}")),
            108_000_000_000,
            "request {id}: deadline minus tick; {s:?}"
        );
    }
    server.assert_no_crash_restart();
}

#[test]
fn the_slot_carries_the_point_count() {
    // The request of the gauges is answered with 2 points rejected, that of
    // the self-metrics is accepted.
    let receiver = Receiver::start(|_, request| {
        let gauges = request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .any(|m| m.name.starts_with("test_"));
        if gauges {
            Reply::Partial(2)
        } else {
            Reply::Status(200)
        }
    })
    .unwrap();
    let server = start(
        &receiver,
        7,
        &[
            LONG,
            LONG_ATTEMPT,
            "pg_argus.otlp_max_points_per_request = 7",
        ],
        "SELECT export_self_metrics(true)",
    );
    wait_received(&receiver, "two exports", |r| r.len() >= 4);
    let r = receiver.received();
    assert_eq!(r[0].points(), 7, "the gauges: {:?}", r[0]);
    assert_eq!(r[0].attribute("l").len(), 7, "the gauges: {:?}", r[0]);
    assert_eq!(exported(&r[1]), (Some(5.0), Some(2.0)), "{:?}", r[1]);
    // Cumulative: the second export adds 5 and 2 again, after the points of
    // the accepted self-metrics.
    let accepted = r[1].points() as f64;
    assert_eq!(r[2].attribute("l").len(), 7, "the gauges: {:?}", r[2]);
    assert_eq!(
        exported(&r[3]),
        (Some(10.0 + accepted), Some(4.0)),
        "{:?}",
        r[3]
    );
    server.assert_no_crash_restart();
}

#[test]
fn a_busy_slot_skips_the_tick() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    // The exporter holds the request it took, as a hung exporter would.
    let server = start(
        &receiver,
        5,
        &["pg_argus.export_interval = '1s'"],
        "SELECT fault('send:pause', 0) AND export_self_metrics(true)",
    );
    let s = wait_state(&server, "a tick is skipped", |s| s.n("skipped") >= 1);
    assert_eq!(s.n("offset_2"), 0, "a second request was offered: {s:?}");
    assert_eq!(receiver.count(), 0, "the paused exporter sent: {s:?}");
    // The skips reach the receiver once the exporter goes on.
    assert_eq!(
        server.psql("SELECT exporter_set('resume', 1)").as_deref(),
        Ok("t")
    );
    let skipped = |r: &Received| {
        number(r, "argus_self_exports_total", "outcome", Some("skipped")).is_some_and(|v| v >= 1.0)
    };
    wait_received(&receiver, "skipped >= 1 exported", |r| {
        r.iter().any(skipped)
    });
    assert!(receiver.max_in_flight() <= 1);
    server.assert_no_crash_restart();
}

#[test]
fn a_cut_export_resumes_after_the_last_sent_series() {
    // Odd requests are accepted, even ones hang: one request per export. The
    // attempt limit is past the deadline, so a hanging request is not retried.
    let receiver = Receiver::start(|n, _| {
        if n % 2 == 1 {
            Reply::Status(200)
        } else {
            Reply::Hang
        }
    })
    .unwrap();
    let server = start(
        &receiver,
        50,
        &[
            LONG,
            LONG_ATTEMPT,
            "pg_argus.otlp_max_points_per_request = 10",
        ],
        "",
    );
    let s = wait_state(&server, "two exports were cut", |s| s.n("partial") >= 2);
    let second = &labels(&receiver, 1);
    let third = &labels(&receiver, 2);
    assert_eq!(
        labels(&receiver, 0).first().map(String::as_str),
        Some("000000")
    );
    assert_eq!(second.first().map(String::as_str), Some("000010"));
    assert_eq!(
        third.first().map(String::as_str),
        Some("000020"),
        "the second export starts after the last series sent"
    );
    assert_eq!(s.n("ok") + s.n("error"), 0, "{s:?}");
    // 30 left at each deadline, 10 given up with each hanging request.
    assert!(s.n("dropped") >= 60, "{s:?}");
    assert!(s.n("undelivered") >= 10, "{s:?}");
    server.assert_no_crash_restart();
}

#[test]
fn a_failed_offer_resumes_at_the_unsent_request() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    // Five requests of 10 points per export; the second one is never handed over.
    let server = start(
        &receiver,
        50,
        &[
            LONG,
            LONG_ATTEMPT,
            "pg_argus.otlp_max_points_per_request = 10",
        ],
        "SELECT export_refuse_offer(2)",
    );
    let s = wait_state(&server, "the cut export and the next one", |s| {
        s.n("partial") >= 1 && s.n("ok") >= 1
    });
    assert_eq!((s.n("partial"), s.n("error")), (1, 0), "{s:?}");
    let first = labels(&receiver, 0);
    assert_eq!(first.len(), 10, "{first:?}");
    assert_eq!(first.first().map(String::as_str), Some("000000"));
    let next = labels(&receiver, 1);
    assert_eq!(
        next.first().map(String::as_str),
        Some("000010"),
        "the next export starts with the 11th point: {next:?}"
    );
    server.assert_no_crash_restart();
}

/// Design 9.3: the request that holds the first series is never handed over;
/// the next export starts after it, and the other series reach the endpoint.
#[test]
fn refused_first_offer_moves_on() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    // Five requests of 10 points per export; the first one is refused at
    // every offer.
    let server = start(
        &receiver,
        50,
        &[
            LONG,
            LONG_ATTEMPT,
            "pg_argus.otlp_max_points_per_request = 10",
        ],
        "SELECT export_refuse_series(0)",
    );
    wait_received(&receiver, "the four other requests", |r| r.len() >= 4);
    let s = state(&server).unwrap();
    assert!(s.n("skipped") >= 1, "the refused first request: {s:?}");
    let first = labels(&receiver, 0);
    assert_eq!(
        first.first().map(String::as_str),
        Some("000010"),
        "the next export starts after the refused request: {first:?}"
    );
    let sent: Vec<String> = (0..4).flat_map(|i| labels(&receiver, i)).collect();
    let expected: Vec<String> = (10..50).map(|i| format!("{i:06}")).collect();
    assert_eq!(sent, expected, "{s:?}");
    server.assert_no_crash_restart();
}

/// Design 4.6: the two settings reach the exporter. The first request hangs and
/// the others are accepted.
#[test]
fn otlp_max_request_bytes_and_timeout_reach_the_exporter() {
    let receiver = Receiver::start(|n, _| {
        if n == 1 {
            Reply::Hang
        } else {
            Reply::Status(200)
        }
    })
    .unwrap();
    let server = start(
        &receiver,
        300,
        &[
            LONG,
            "pg_argus.otlp_max_request_bytes = '4kB'",
            "pg_argus.otlp_timeout = '500ms'",
        ],
        "",
    );
    let s = wait_state(&server, "one export ended", |s| s.n("ok") >= 1);
    let sizes = receiver.sizes();
    assert!(
        sizes.len() >= 3,
        "the 300 series need several requests: {sizes:?}"
    );
    assert!(sizes.iter().all(|n| *n <= 4096), "{sizes:?}");
    let points: usize = receiver.received()[1..].iter().map(Received::points).sum();
    assert!(
        points >= 300,
        "every series after the hang: {points}; {s:?}"
    );
    let hung = receiver.hung();
    eprintln!("sizes {sizes:?}, hung {hung:?}");
    assert_eq!(hung.len(), 1, "{hung:?}");
    if harness::timing() {
        assert!(
            hung[0] >= Duration::from_millis(250) && hung[0] <= Duration::from_millis(1500),
            "the hanging request ended after {:?}",
            hung[0]
        );
    }
    server.assert_no_crash_restart();
}

/// Design 9.3: a 429 with `Retry-After: 2`, then 503 until the deadline. The first
/// wait is the `Retry-After`, longer than the first backoff; the backoff then grows
/// from its second step, each wait from half to all of 1 s doubled per step.
#[test]
fn retry_rules_in_a_worker() {
    let receiver = Receiver::start(|n, _| {
        if n == 1 {
            Reply::RetryAfter(429, 2)
        } else {
            Reply::Status(503)
        }
    })
    .unwrap();
    let server = start(
        &receiver,
        5,
        &[
            "pg_argus.export_interval = '20s'",
            "pg_argus.otlp_timeout = '5s'",
        ],
        "",
    );
    wait_state(&server, "the export ended", |s| s.n("error") >= 1);
    let r = receiver.received();
    let gaps: Vec<Duration> = r.windows(2).map(|w| w[1].at - w[0].at).collect();
    eprintln!("waits {gaps:?}");
    // Before the deadline at 18 s: 2 s, then from 1, 2 and 4 s up to 2, 4 and 8 s. The
    // lower bounds hold on any machine; the count and the upper bounds need one that
    // keeps time.
    assert!(!gaps.is_empty(), "no retry: {gaps:?}");
    let slack = Duration::from_secs(1);
    let early = Duration::from_millis(20);
    assert!(
        gaps[0] + early >= Duration::from_secs(2),
        "Retry-After: {gaps:?}"
    );
    for (step, gap) in gaps.iter().enumerate().skip(1).take(3) {
        let base = Duration::from_secs(1 << step);
        assert!(*gap + early >= base / 2, "wait {step}: {gaps:?}");
    }
    if harness::timing() {
        assert!(gaps.len() >= 4, "{gaps:?}");
        assert!(
            gaps[0] <= Duration::from_secs(2) + slack,
            "Retry-After: {gaps:?}"
        );
        for (step, gap) in gaps.iter().enumerate().skip(1).take(3) {
            let base = Duration::from_secs(1 << step);
            assert!(*gap <= base + slack, "wait {step}: {gaps:?}");
        }
    }
    server.assert_no_crash_restart();
}

/// Design 10.1 and 9.3: a request that an unreadable headers file fails is
/// dropped with its points, in the counter that the launcher adds to
/// `argus_self_export_dropped_points_total`: every point not exported.
#[test]
fn a_bad_headers_file_counts_as_undelivered() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    let server = start(&receiver, 5, &["pg_argus.export_interval = '1s'"], "");
    let file = server.data().join("no-such-headers");
    server
        .psql(&format!(
            "ALTER SYSTEM SET pg_argus.otlp_headers_file = '{}'; SELECT pg_reload_conf();",
            file.display()
        ))
        .unwrap();
    let s = wait_state(&server, "requests failed by the headers file", |s| {
        s.n("error") >= 2 && s.n("undelivered") >= 5 && s.n("undelivered") == s.n("not_exported")
    });
    assert_eq!(s.n("undelivered") % 5, 0, "{s:?}");
    server.assert_no_crash_restart();
}

/// A root that rustls can parse; the connector does not check its dates.
const ROOT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBkTCCATegAwIBAgIUKKJI0rubp+FhUEqAuwFP89mpqqkwCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwScGdfYXJndXMgdGVzdCByb290MCAXDTI2MTEyOTA0MzkxOFoY
DzIxMjYxMTA1MDQzOTE4WjAdMRswGQYDVQQDDBJwZ19hcmd1cyB0ZXN0IHJvb3Qw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAASI/EFC6DY3kTrlXDmMxqUbr/THWJhF
cTlHdDvDrg6EiNYtlBRrKD1DarsvDQK4qIU0MVRz1p+GSwuBMjdYiZzWo1MwUTAd
BgNVHQ4EFgQUCVHl7Y8znIX5wO+BlUwo1ofUX3swHwYDVR0jBBgwFoAUCVHl7Y8z
nIX5wO+BlUwo1ofUX3swDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNIADBF
AiEAktPCq6I8tHc8qzY4SjJypilRsGaT1yWhnr+uhofPwmQCIFUiJA3tHn7nLoLp
ENc3y8Ob6CaSlqvMXtW1aiBQHiNB
-----END CERTIFICATE-----
";

/// Design 9.4 and 10.2: a file of `SSL_CERT_DIR` with no PEM block is one
/// warning naming it, at start and again at each reload; the other root is kept.
#[test]
fn a_root_file_without_pem_block_is_logged_at_start_and_reload() {
    let certs = harness::new_directory().join("certs");
    std::fs::create_dir(&certs).unwrap();
    std::fs::write(certs.join("root.pem"), ROOT_PEM).unwrap();
    let notes = certs.join("notes.txt");
    std::fs::write(&notes, "not a certificate\n").unwrap();
    let mut server = Server::start(&Options {
        conf: vec![
            "pg_argus.test_exporter = on".to_owned(),
            "pg_argus.otlp_metrics_endpoint = 'https://127.0.0.1:9/v1/metrics'".to_owned(),
        ],
        env: vec![("SSL_CERT_DIR".to_owned(), certs.display().to_string())],
        ..Options::default()
    });
    let name = format!("\"{}\"", notes.display());
    let warnings = |server: &Server| {
        server
            .log()
            .lines()
            .filter(|l| l.contains("WARNING:") && l.contains("pg_argus: ") && l.contains(&name))
            .count()
    };
    harness::wait_until("the warning at start", || warnings(&server) >= 1);
    sleep(Duration::from_secs(1));
    assert_eq!(warnings(&server), 1, "{}", server.log());
    server.kill_postmaster(harness::SIGHUP);
    harness::wait_until("the warning after the reload", || warnings(&server) >= 2);
    sleep(Duration::from_secs(1));
    assert_eq!(warnings(&server), 2, "{}", server.log());
    let log = server.log();
    assert!(!log.contains("could not set up the client"), "{log}");
    server.assert_no_crash_restart();
}

/// Design 9.4: the root files are read again at each reload, also when no
/// setting changed: a file that loses its PEM block is then a warning.
#[test]
fn the_root_files_are_read_again_at_a_reload() {
    let certs = harness::new_directory().join("certs");
    std::fs::create_dir(&certs).unwrap();
    std::fs::write(certs.join("root.pem"), ROOT_PEM).unwrap();
    let other = certs.join("other.pem");
    std::fs::write(&other, ROOT_PEM).unwrap();
    let mut server = Server::start(&Options {
        conf: vec![
            "pg_argus.test_exporter = on".to_owned(),
            "pg_argus.otlp_metrics_endpoint = 'https://127.0.0.1:9/v1/metrics'".to_owned(),
            "pg_argus.export_interval = '1s'".to_owned(),
        ],
        env: vec![("SSL_CERT_DIR".to_owned(), certs.display().to_string())],
        ..Options::default()
    });
    let name = format!("\"{}\"", other.display());
    let warnings = |server: &Server| {
        server
            .log()
            .lines()
            .filter(|l| l.contains("WARNING:") && l.contains("pg_argus: ") && l.contains(&name))
            .count()
    };
    // A failed export: the exporter has built its client.
    harness::wait_log(&server, "pg_argus: metric export failed");
    assert_eq!(warnings(&server), 0, "{}", server.log());
    std::fs::write(&other, "not a certificate\n").unwrap();
    server.kill_postmaster(harness::SIGHUP);
    harness::wait_until("the warning after the reload", || warnings(&server) >= 1);
    server.assert_no_crash_restart();
}
