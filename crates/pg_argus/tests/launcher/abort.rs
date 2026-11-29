//! A SIGTERM that arrives while the abort of a failed round runs, and the ERROR
//! that `dsm_create` raises for a segment that does not fit (design sections
//! 3.3 and 9.3).

use super::*;

primary!(sigterm_during_the_abort_of_a_round, sigterm_in_abort);

fn sigterm_in_abort(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid("pid");
    // An abort before the failing round is impossible, so the armed signal waits for it.
    set(server, "term_on_abort", 1);
    set(server, "fail_rounds", 1);
    wait_until("the launcher ends", || !runs_in(pid, &server.data()));
    let after = wait_state(server, "a new launcher", |s| {
        s.n("starts") == before.n("starts") + 1 && s.n("pid") == s.n("block_pid")
    });
    assert_eq!(after.n("epoch"), before.n("epoch") + 1, "{after:?}");
    assert_eq!(after.n("fail_rounds_left"), 0, "{after:?}");
    let log = server.log();
    assert!(
        log.contains(&format!(
            "[{pid}] LOG:  pg_argus test: SIGTERM sent during the abort"
        )),
        "{log}"
    );
    assert!(
        log.contains(&format!(
            "[{pid}] FATAL:  terminating background worker \"{NAME}\" due to administrator command"
        )),
        "{log}"
    );
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    server.assert_no_crash_restart();
}

primary!(
    a_dsm_error_fails_one_start_and_keeps_the_launcher,
    dsm_error
);

fn dsm_error(standby: bool) {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let dir = plan::query_dir();
    plan::write(&dir.join("a.yaml"), &plan::gauge("q", "SELECT 1 AS v", ""));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let cluster = plan::cluster(
        standby,
        &dir,
        &[
            endpoint.as_str(),
            "pg_argus.test_exporter = on",
            "pg_argus.export_interval = 1s",
        ],
    );
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid("pid");
    let starts = |t: &str, outcome: &str| {
        self_value(
            t,
            "argus_self_collector_starts_total",
            &format!("{{outcome={outcome}}}"),
        )
        .unwrap_or(0.0)
    };
    let exports = |t: &str, outcome: &str| {
        self_value(
            t,
            "argus_self_exports_total",
            &format!("{{outcome={outcome}}}"),
        )
        .unwrap_or(0.0)
    };
    let text = plan::wait_observed(server, "a collector start and an export", |t| {
        starts(t, "started") >= 1.0 && exports(t, "ok") >= 1.0
    });
    let (failed, skipped) = (starts(&text, "failed"), exports(&text, "skipped"));
    set(server, "fail_run_segment", 1);
    set(server, "fail_request_segment", 1);
    let raised = wait_state(server, "both segments raised", |s| {
        s.n("fail_run_segments") + s.n("fail_request_segments") == 0
    });
    assert_eq!(raised.pid("pid"), pid, "{raised:?}");
    let text = plan::wait_observed(server, "the failed start and the skipped tick", |t| {
        starts(t, "failed") > failed && exports(t, "skipped") > skipped
    });
    assert_eq!(starts(&text, "failed"), failed + 1.0, "{text}");
    // The launcher goes on: later starts and exports succeed.
    let (started, ok) = (starts(&text, "started"), exports(&text, "ok"));
    plan::wait_observed(server, "a start and an export after the errors", |t| {
        starts(t, "started") > started && exports(t, "ok") > ok
    });
    // Each failed create frees what it allocated: 50 more leave
    // TopMemoryContext as it was, where each would keep a descriptor.
    set(server, "dsm_burst", 50);
    let burst = wait_state(server, "50 failed creates", |s| s.n("dsm_bursts") == 1);
    assert!(burst.n("dsm_growth") < 1024, "{burst:?}");
    let after = state(server);
    assert_eq!(after.pid("pid"), pid, "{after:?}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
    assert_eq!(server.worker_pid(NAME), Some(pid));
    let log = server.log();
    assert!(!log.contains("exited with exit code 1"), "{log}");
    server.assert_no_crash_restart();
}

/// Design 10.2: failed creates are logged when they start and when they clear.
#[test]
fn segment_failure_logged_once() {
    let dir = plan::query_dir();
    plan::write(&dir.join("a.yaml"), &plan::gauge("q", "SELECT 1 AS v", ""));
    let cluster = plan::cluster(false, &dir, &[]);
    let server = &cluster.primary;
    let starts = |t: &str, outcome: &str| {
        self_value(
            t,
            "argus_self_collector_starts_total",
            &format!("{{outcome={outcome}}}"),
        )
        .unwrap_or(0.0)
    };
    let text = plan::wait_observed(server, "a collector start", |t| starts(t, "started") >= 1.0);
    let failed = starts(&text, "failed");
    set(server, "fail_run_segment", 3);
    let text = plan::wait_observed(server, "3 failed starts", |t| {
        starts(t, "failed") >= failed + 3.0
    });
    assert_eq!(starts(&text, "failed"), failed + 3.0, "{text}");
    let started = starts(&text, "started");
    plan::wait_observed(server, "a start after the failures", |t| {
        starts(t, "started") > started
    });
    let failure = "pg_argus: could not create a shared memory segment: ";
    let cleared = "pg_argus: shared memory segments can be created again";
    wait_log(server, cleared);
    let log = server.log();
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| l.contains(failure) || l.contains(cleared))
        .collect();
    assert_eq!(lines.len(), 2, "{log}");
    let (_, message) = lines[0].split_once(failure).expect("the start line first");
    assert!(!message.trim().is_empty(), "{log}");
    assert!(lines[1].contains(cleared), "{log}");
}

/// Design 10.2: export segments that fail at every export while collector
/// segments are created log one start line and no clear line.
#[test]
fn request_segment_failure_logged_once() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let dir = plan::query_dir();
    plan::write(&dir.join("a.yaml"), &plan::gauge("q", "SELECT 1 AS v", ""));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let cluster = plan::cluster(
        false,
        &dir,
        &[
            endpoint.as_str(),
            "pg_argus.test_exporter = on",
            "pg_argus.export_interval = 1s",
        ],
    );
    let server = &cluster.primary;
    let starts = |t: &str| {
        self_value(t, "argus_self_collector_starts_total", "{outcome=started}").unwrap_or(0.0)
    };
    let skipped =
        |t: &str| self_value(t, "argus_self_exports_total", "{outcome=skipped}").unwrap_or(0.0);
    let text = plan::wait_observed(server, "a collector start and an export", |t| {
        starts(t) >= 1.0
            && self_value(t, "argus_self_exports_total", "{outcome=ok}").unwrap_or(0.0) >= 1.0
    });
    let (started, before) = (starts(&text), skipped(&text));
    set(server, "fail_request_segment", 1_000_000);
    plan::wait_observed(server, "3 skipped exports and a collector start", |t| {
        skipped(t) >= before + 3.0 && starts(t) > started
    });
    let failure = "pg_argus: could not create a shared memory segment: ";
    let cleared = "pg_argus: shared memory segments can be created again";
    wait_log(server, failure);
    let log = server.log();
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| l.contains(failure) || l.contains(cleared))
        .collect();
    assert_eq!(lines.len(), 1, "{log}");
    assert!(lines[0].contains(failure), "{log}");
}
