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
#[path = "harness/receiver.rs"]
mod receiver;

use std::thread::sleep;
use std::time::Duration;

use harness::{Options, Server, State};
use receiver::{Receiver, Reply};

const LAUNCHER: &str = "pg_argus test export launcher";

const FUNCTIONS: &str = "
CREATE FUNCTION export_series(bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_series_wrapper';
CREATE FUNCTION export_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_state_wrapper';
CREATE FUNCTION fault(text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_fault_wrapper';
";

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

#[test]
fn every_request_of_an_export_has_the_tick_deadline() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let server = start(
        &receiver,
        50,
        &[
            "pg_argus.export_interval = '2s'",
            "pg_argus.otlp_max_points_per_request = 10",
        ],
        "",
    );
    let s = wait_state(&server, "one export ended", |s| s.n("ok") >= 1);
    let received = receiver.received();
    let first: Vec<_> = received
        .iter()
        .take(5)
        .map(receiver::Received::points)
        .collect();
    assert_eq!(first, [10; 5], "the requests of the first export");
    assert_eq!(s.n("partial") + s.n("error"), 0, "{s:?}");
    for id in 1..=5 {
        assert_eq!(
            s.n(&format!("offset_{id}")),
            1_800_000_000,
            "request {id}: deadline minus tick; {s:?}"
        );
    }
    server.assert_no_crash_restart();
}

#[test]
fn the_slot_carries_the_point_count() {
    let receiver = Receiver::start(|_, _| Reply::Partial(2));
    let server = start(&receiver, 7, &["pg_argus.export_interval = '1s'"], "");
    let s = wait_state(&server, "one export ended", |s| {
        s.n("partial") >= 1 && s.n("exported") >= 5
    });
    assert_eq!(receiver.received()[0].points(), 7);
    let exports = s.n("partial");
    assert_eq!(s.n("exported"), 5 * exports, "{s:?}");
    assert_eq!(s.n("not_exported"), 2 * exports, "{s:?}");
    server.assert_no_crash_restart();
}

#[test]
fn a_busy_slot_skips_the_tick() {
    let receiver = Receiver::start(|_, _| Reply::Hang);
    // The exporter holds the request it took, as a hung exporter would.
    let server = start(
        &receiver,
        5,
        &["pg_argus.export_interval = '1s'"],
        "SELECT fault('send:pause', 0)",
    );
    sleep(Duration::from_secs(3));
    let s = state(&server).unwrap();
    assert!(s.n("skipped") >= 1, "{s:?}");
    assert_eq!(s.n("offset_2"), 0, "a second request was offered: {s:?}");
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
    });
    let server = start(
        &receiver,
        50,
        &[
            "pg_argus.export_interval = '2s'",
            "pg_argus.otlp_max_points_per_request = 10",
            "pg_argus.otlp_timeout = '10s'",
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
