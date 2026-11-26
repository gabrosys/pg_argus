//! The hand-off slot in shared memory (design section 3.4), driven by the
//! test launcher and the test exporter of the test hooks.
#![cfg(feature = "test-hooks")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    missing_docs,
    reason = "a test reports a failure by panicking"
)]
#![allow(
    unsafe_code,
    reason = "clock_gettime, to compare with the monotonic times of the hooks"
)]

mod harness;

use std::path::Path;
use std::thread::sleep;
use std::time::Duration;

use harness::{Options, Server, State, kill, start_worker, wait_until};

/// The test launcher; `harness::LAUNCHER` is the extension's.
const TEST_LAUNCHER: &str = "pg_argus test launcher";
const EXPORTER: &str = "pg_argus test exporter";
const SIGTERM: i32 = 15;
/// Restart time of the test exporter: that of the exporters (design 3.1).
const EXPORTER_RESTART: i32 = 10;

/// Besides `harness::HANDOFF_SQL`.
const FUNCTIONS: &str = "
CREATE FUNCTION set_flag(text, bool) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_set_wrapper';
CREATE FUNCTION offer_twice() RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_offer_twice_wrapper';
CREATE FUNCTION publish_twice() RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_publish_twice_wrapper';
CREATE FUNCTION handoff_missing() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_missing_wrapper';
";

fn server() -> Server {
    let server = Server::start(&Options::default());
    server
        .psql(&format!("{}{FUNCTIONS}", harness::HANDOFF_SQL))
        .expect("create the functions");
    server
}

/// CLOCK_MONOTONIC in nanoseconds, the clock of `Mono` in the hooks.
fn monotonic_ns() -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid timespec for the call to write.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) };
    assert_eq!(rc, 0);
    u64::try_from(now.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap()
}

fn try_state(server: &Server) -> Result<State, String> {
    harness::handoff_state(server)
}

fn state(server: &Server) -> State {
    try_state(server).unwrap_or_else(|error| panic!("read the state: {error}"))
}

/// Waits until `condition` holds for the state, and returns that state.
fn wait_state(server: &Server, what: &str, condition: impl Fn(&State) -> bool) -> State {
    harness::wait_state(what, || try_state(server), condition)
}

fn sql_true(server: &Server, sql: &str) {
    assert_eq!(server.psql(sql).as_deref(), Ok("t"), "{sql}");
}

fn start(server: &Server, function: &str, name: &str, restart: i32) {
    sql_true(
        server,
        &format!("SELECT start_handoff('{function}', '{name}', {restart})"),
    );
}

fn start_launcher(server: &Server, restart: i32) {
    let before = state(server).n("launcher_starts");
    harness::start_test_launcher(
        server,
        TEST_LAUNCHER,
        || try_state(server).map(|s| s.pid("launcher_pid")),
        || {
            start(
                server,
                "pg_argus_test_launcher_main",
                TEST_LAUNCHER,
                restart,
            )
        },
    );
    wait_state(server, "the launcher runs", |s| {
        s.n("launcher_starts") == before + 1
    });
}

fn start_exporter(server: &Server) -> State {
    let before = state(server).n("exporter_starts");
    start(
        server,
        "pg_argus_test_exporter_main",
        EXPORTER,
        EXPORTER_RESTART,
    );
    wait_state(server, "the exporter runs", |s| {
        s.n("exporter_starts") == before + 1 && s.n("exporter_pid") != 0
    })
}

fn request(server: &Server, death: &str, deadline_ms: u64) {
    sql_true(server, &format!("SELECT request('{death}', {deadline_ms})"));
}

fn set(server: &Server, flag: &str, on: bool) {
    sql_true(server, &format!("SELECT set_flag('{flag}', {on})"));
}

/// Waits for the outcome of the request after the one of `before`.
fn outcome(server: &Server, before: &State) -> State {
    let id = before.n("last_id");
    let epoch = before.n("last_epoch");
    wait_state(server, "the outcome of the next request", |s| {
        (s.n("last_id") > id || s.n("last_epoch") > epoch) && s.n("last_outcome") != 0
    })
}

/// One request without a death is delivered and accepted.
fn deliver(server: &Server) {
    let before = state(server);
    request(server, "", 0);
    let after = outcome(server, &before);
    assert_eq!(after.n("last_outcome"), 1, "accepted: {after:?}");
    assert_eq!(after.n("delivered"), before.n("delivered") + 1, "{after:?}");
    assert_eq!(after.n("last_failed_by_launcher"), 0, "{after:?}");
    wait_gone(after.n("last_handle"));
}

fn segment_file(handle: u64) -> String {
    format!("/dev/shm/PostgreSQL.{handle}")
}

fn wait_gone(handle: u64) {
    let file = segment_file(handle);
    wait_until(&format!("{file} is removed"), || !Path::new(&file).exists());
}

/// The exporter dies with a request at each stage, in the way `kind` says
/// (`sigterm`, `fatal`, `error`, `panic`).
fn exporter_dies(kind: &str) {
    let server = server();
    start_launcher(&server, 0);
    start_exporter(&server);
    deliver(&server);
    let baseline = server.segments();
    for (index, stage) in ["take", "attach", "send"].into_iter().enumerate() {
        let before = state(&server);
        let pid = before.pid("exporter_pid");
        if kind == "sigterm" {
            request(&server, &format!("{stage}:pause"), 0);
            let paused = wait_state(&server, "the exporter pauses", |s| {
                s.n("paused_at") == index as u64 + 1
            });
            // Control: the segment exists while the request is out.
            let file = segment_file(paused.n("last_handle"));
            assert!(Path::new(&file).exists(), "{file}");
            assert_eq!(server.segments(), baseline + 1, "{stage}");
            kill(pid, SIGTERM);
        } else {
            request(&server, &format!("{stage}:{kind}"), 0);
        }
        let after = outcome(&server, &before);
        let case = format!("{kind} after {stage}: {after:?}");
        assert_eq!(after.n("last_outcome"), 2, "failed, {case}");
        assert_eq!(
            after.n("last_failed_by_launcher"),
            2,
            "by the launcher, {case}"
        );
        assert_eq!(after.n("last_alive"), 0, "no exporter PID, {case}");
        assert_eq!(
            after.n("exporter_starts_at_end"),
            before.n("exporter_starts"),
            "before a new exporter, {case}"
        );
        assert_eq!(after.n("exporter_pid"), 0, "PID cleared, {case}");
        assert_eq!(
            after.n("failed_by_launcher"),
            before.n("failed_by_launcher") + 1,
            "{case}"
        );
        assert_eq!(
            after.n("failed_by_new_exporter"),
            before.n("failed_by_new_exporter"),
            "{case}"
        );
        assert_eq!(after.text("state"), "free", "{case}");
        assert_eq!(server.worker_pid(EXPORTER), None, "{case}");
        wait_gone(after.n("last_handle"));
        assert_eq!(server.segments(), baseline, "{case}");

        let restarted = wait_state(&server, "the exporter restarts", |s| {
            s.n("exporter_starts") == before.n("exporter_starts") + 1 && s.n("exporter_pid") != 0
        });
        assert_ne!(restarted.pid("exporter_pid"), pid, "{case}");
        assert_eq!(
            restarted.n("last_reaped"),
            0,
            "a free slot is left alone, {case}"
        );
        assert_eq!(
            restarted.n("failed_by_new_exporter"),
            before.n("failed_by_new_exporter"),
            "{case}"
        );
        deliver(&server);
    }
    let log = server.log();
    let expected = match kind {
        "sigterm" => "terminating background worker \"pg_argus test exporter\"",
        "fatal" => "FATAL:  pg_argus test exporter: FATAL as asked",
        "error" => "requested tranche is not registered",
        _ => "pg_argus test exporter: panic as asked",
    };
    assert_eq!(log.matches(expected).count(), 3, "{expected}\n{log}");
    assert_eq!(
        log.lines()
            .filter(|line| line.contains("\"pg_argus test exporter\"")
                && line.contains("exited with exit code 1"))
            .count(),
        3,
        "{log}"
    );
    server.assert_no_crash_restart();
}

#[test]
fn an_exporter_ended_by_sigterm_loses_its_request_only() {
    exporter_dies("sigterm");
}

#[test]
fn an_exporter_ended_by_fatal_loses_its_request_only() {
    exporter_dies("fatal");
}

#[test]
fn an_exporter_ended_by_error_loses_its_request_only() {
    exporter_dies("error");
}

#[test]
fn an_exporter_ended_by_a_panic_loses_its_request_only() {
    exporter_dies("panic");
}

#[test]
fn a_new_exporter_fails_the_request_its_predecessor_took() {
    let server = server();
    start_launcher(&server, 0);
    let first = start_exporter(&server);
    deliver(&server);
    let before = state(&server);
    request(&server, "take:pause", 0);
    wait_state(&server, "the exporter pauses", |s| s.n("paused_at") == 1);
    // The launcher must not find the dead exporter first.
    set(&server, "launcher_hold", true);
    kill(first.pid("exporter_pid"), SIGTERM);
    let reaped = wait_state(&server, "the exporter restarts", |s| {
        s.n("exporter_starts") == before.n("exporter_starts") + 1 && s.n("exporter_pid") != 0
    });
    assert_eq!(reaped.n("last_reaped"), 1, "{reaped:?}");
    assert_eq!(reaped.text("state"), "failed", "{reaped:?}");
    assert_eq!(
        reaped.n("failed_by_new_exporter"),
        before.n("failed_by_new_exporter") + 1,
        "{reaped:?}"
    );
    assert_eq!(
        reaped.n("failed_by_launcher"),
        before.n("failed_by_launcher"),
        "{reaped:?}"
    );
    set(&server, "launcher_hold", false);
    let after = outcome(&server, &before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    assert_eq!(after.n("last_failed_by_launcher"), 0, "{after:?}");
    assert_eq!(
        after.n("failed_by_launcher"),
        before.n("failed_by_launcher")
    );
    assert_eq!(after.text("state"), "free");
    wait_gone(after.n("last_handle"));
    deliver(&server);
    server.assert_no_crash_restart();
}

#[test]
fn a_new_launcher_discards_the_requests_of_the_old_one() {
    let server = server();
    start_launcher(&server, 1);
    start_exporter(&server);
    deliver(&server);

    // A ready request: freed by the new launcher at its first wake.
    set(&server, "exporter_hold", true);
    request(&server, "", 0);
    let ready = wait_state(&server, "the request is ready", |s| {
        s.text("state") == "ready"
    });
    let old = ready.n("epoch");
    assert_eq!(ready.n("slot_epoch"), old);
    assert!(Path::new(&segment_file(ready.n("last_handle"))).exists());
    kill(ready.pid("launcher_pid"), SIGTERM);
    let new = wait_state(&server, "a new launcher", |s| {
        s.n("launcher_starts") == ready.n("launcher_starts") + 1 && s.n("launcher_pid") != 0
    });
    assert_eq!(new.n("epoch"), old + 1, "{new:?}");
    assert_eq!(new.text("state"), "free", "{new:?}");
    wait_gone(ready.n("last_handle"));
    set(&server, "exporter_hold", false);
    deliver(&server);
    let delivered = state(&server);
    assert_eq!(delivered.n("last_epoch"), old + 1);
    assert_eq!(delivered.n("last_id"), 1, "IDs start again in a new epoch");

    // A taken request stays until its exporter ends it: here it cannot
    // attach, since its launcher is gone, and fails it; the new launcher
    // then discards the outcome.
    let before = state(&server);
    request(&server, "take:pause", 0);
    let taken = wait_state(&server, "the exporter pauses", |s| s.n("paused_at") == 1);
    kill(taken.pid("launcher_pid"), SIGTERM);
    let new = wait_state(&server, "a new launcher", |s| {
        s.n("launcher_starts") == taken.n("launcher_starts") + 1 && s.n("launcher_pid") != 0
    });
    assert_eq!(new.n("epoch"), old + 2, "{new:?}");
    // Several wakes of the new launcher pass.
    sleep(Duration::from_millis(500));
    let kept = state(&server);
    assert_eq!(kept.text("state"), "taken", "{kept:?}");
    assert_eq!(kept.n("slot_epoch"), old + 1, "{kept:?}");
    wait_gone(taken.n("last_handle"));
    set(&server, "resume", true);
    let discarded = wait_state(&server, "the outcome is discarded", |s| {
        s.text("state") == "free" && s.n("stale_discards") == before.n("stale_discards") + 1
    });
    assert_eq!(
        discarded.n("attach_errors"),
        before.n("attach_errors") + 1,
        "{discarded:?}"
    );
    assert_eq!(discarded.n("refused_finish"), before.n("refused_finish"));
    assert_eq!(discarded.pid("exporter_pid"), taken.pid("exporter_pid"));
    assert_eq!(discarded.n("exporter_starts"), before.n("exporter_starts"));
    deliver(&server);
    server.assert_no_crash_restart();
}

#[test]
fn a_ready_request_fails_at_its_deadline_without_an_exporter() {
    let server = server();
    start_launcher(&server, 0);
    let before = state(&server);
    request(&server, "", 1500);
    let ready = wait_state(&server, "the request is ready", |s| {
        s.text("state") == "ready"
    });
    sleep(Duration::from_millis(300));
    let early = state(&server);
    assert_eq!(
        early.text("state"),
        "ready",
        "not before the deadline: {early:?}"
    );
    let after = outcome(&server, &before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    assert_eq!(after.n("last_failed_by_launcher"), 1, "ready: {after:?}");
    assert!(
        after.n("last_end") >= after.n("last_deadline"),
        "at the deadline or later: {after:?}"
    );
    assert_ne!(ready.n("last_deadline"), 0);
    assert_eq!(after.n("failed_by_launcher"), 1);
    wait_gone(after.n("last_handle"));

    // Without a deadline it waits for the exporter.
    let before = state(&server);
    request(&server, "", 0);
    wait_state(&server, "the request is ready", |s| {
        s.text("state") == "ready" && s.n("last_id") == before.n("last_id") + 1
    });
    sleep(Duration::from_secs(2));
    let waiting = state(&server);
    assert_eq!(waiting.text("state"), "ready", "{waiting:?}");
    assert_eq!(waiting.n("last_outcome"), 0, "{waiting:?}");
    start_exporter(&server);
    let after = outcome(&server, &before);
    assert_eq!(after.n("last_outcome"), 1, "{after:?}");
    server.assert_no_crash_restart();
}

#[test]
fn a_segment_header_of_another_request_fails_it() {
    let server = server();
    start_launcher(&server, 0);
    start_exporter(&server);
    let before = state(&server);
    set(&server, "bad_header", true);
    request(&server, "", 0);
    let after = outcome(&server, &before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    assert_eq!(after.n("last_failed_by_launcher"), 0, "{after:?}");
    assert_eq!(after.n("attach_errors"), before.n("attach_errors") + 1);
    assert_eq!(after.n("delivered"), before.n("delivered"), "nothing sent");
    assert_eq!(after.pid("exporter_pid"), before.pid("exporter_pid"));
    wait_gone(after.n("last_handle"));
    set(&server, "bad_header", false);
    deliver(&server);
    server.assert_no_crash_restart();
}

#[test]
fn an_error_with_the_lock_held_leaves_it_free() {
    let server = server();
    start_launcher(&server, 0);
    start_exporter(&server);

    // Caught outside a transaction: still held, until LWLockReleaseAll.
    start_worker(&server, "pg_argus_test_caught_error_main");
    harness::wait_log(
        &server,
        "pg_argus test: lock held after the catch: true, after the release: false",
    );
    deliver(&server);

    // Not caught: the worker ends, and shmem_exit releases the lock.
    start_worker(&server, "pg_argus_test_uncaught_error_main");
    wait_until("the worker ends with exit code 1", || {
        server.log().lines().any(|line| {
            line.contains("\"pg_argus_test_uncaught_error_main\"")
                && line.contains("exited with exit code 1")
        })
    });
    deliver(&server);
    assert_eq!(
        server
            .log()
            .matches("requested tranche is not registered")
            .count(),
        1,
        "the caught ERROR is not logged, the other one is"
    );
    server.assert_no_crash_restart();
}

#[test]
fn a_key_is_offered_once_and_an_exporter_publishes_once() {
    let server = server();
    let offer = server.psql("SELECT offer_twice()");
    let publish = server.psql("SELECT publish_twice()");
    if cfg!(debug_assertions) {
        let error = offer.expect_err("the assertion");
        assert!(error.contains("a launcher offers each key once"), "{error}");
        let error = publish.expect_err("the assertion");
        assert!(
            error.contains("an exporter publishes its PID once"),
            "{error}"
        );
    } else {
        // The second offer is refused by the slot, the second publication
        // reaps nothing.
        assert_eq!(offer.as_deref(), Ok("t"));
        assert_eq!(publish.as_deref(), Ok("f"));
    }
    server.assert_no_crash_restart();
}

/// A request that a newer launcher discarded is missing for the launcher
/// that offered it, on the logs exporter's slot.
#[test]
fn a_request_discarded_by_a_newer_launcher_is_missing() {
    let server = server();
    assert_eq!(
        server.psql("SELECT handoff_missing()").as_deref(),
        Ok("offered=true discarded=true own=missing failed=No slot=Free")
    );
    server.assert_no_crash_restart();
}

/// Design 3.4: the launcher fails a taken request whose exporter PID is
/// cleared, also one of an older epoch, and then discards it. Here the
/// launcher restarts while the exporter holds a request, then the exporter
/// dies: the new launcher frees the slot before any exporter starts again.
#[test]
fn a_new_launcher_fails_an_older_taken_request_when_its_exporter_dies() {
    let server = server();
    start_launcher(&server, 1);
    start_exporter(&server);
    deliver(&server);
    request(&server, "take:pause", 0);
    let taken = wait_state(&server, "the exporter pauses", |s| s.n("paused_at") == 1);
    kill(taken.pid("launcher_pid"), SIGTERM);
    let new = wait_state(&server, "a new launcher", |s| {
        s.n("launcher_starts") == taken.n("launcher_starts") + 1 && s.n("launcher_pid") != 0
    });
    assert_eq!(new.text("state"), "taken", "{new:?}");
    assert!(new.n("slot_epoch") < new.n("epoch"), "{new:?}");
    // The exporter dies; it is restarted only after 10 s, so the counters
    // below show the launcher failed it, not a new exporter. The times are
    // the hooks' own (CLOCK_MONOTONIC, as `Mono`): the reads of the test can
    // stall on a loaded disk, the launcher does not wait for them.
    let killed = monotonic_ns();
    kill(taken.pid("exporter_pid"), SIGTERM);
    let freed = wait_state(&server, "the request is failed and freed", |s| {
        s.text("state") == "free"
            && (s.n("failed_by_launcher") > taken.n("failed_by_launcher")
                || s.n("failed_by_new_exporter") > taken.n("failed_by_new_exporter"))
    });
    // The launcher reacts to the exporter's exit, which follows the kill
    // after the FATAL is written to the log: a write that a loaded disk can
    // hold for seconds. The bound is on the launcher, from the exit.
    let exited = freed.n("exporter_exit_at");
    let failed = freed.n("stale_failed_at");
    eprintln!(
        "the exporter exited {:?} after the kill, the request failed {:?} after the exit",
        Duration::from_nanos(exited.saturating_sub(killed)),
        Duration::from_nanos(failed.saturating_sub(exited))
    );
    assert!(killed <= exited && exited <= failed, "{freed:?}");
    let took = Duration::from_nanos(failed - exited);
    assert!(took < Duration::from_secs(5), "{took:?} {freed:?}");
    assert_eq!(
        freed.n("failed_by_launcher"),
        taken.n("failed_by_launcher") + 1,
        "{freed:?}"
    );
    assert_eq!(
        freed.n("failed_by_new_exporter"),
        taken.n("failed_by_new_exporter"),
        "{freed:?}"
    );
    assert_eq!(
        freed.n("stale_discards"),
        new.n("stale_discards") + 1,
        "{freed:?}"
    );
    server.assert_no_crash_restart();
}
