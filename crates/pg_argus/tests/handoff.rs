//! The hand-off slot in shared memory (design section 3.4), driven by the
//! test launcher and the test exporter of the test hooks.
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
";

fn state(server: &Server) -> State {
    harness::handoff_state(server).unwrap_or_else(|error| panic!("read the state: {error}"))
}

/// Waits until `condition` holds for the state, and returns that state.
fn wait_state(server: &Server, what: &str, condition: impl Fn(&State) -> bool) -> State {
    harness::wait_state(what, || harness::handoff_state(server), condition)
}

fn sql_true(server: &Server, sql: &str) {
    assert_eq!(server.psql(sql).as_deref(), Ok("t"), "{sql}");
}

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
        || harness::handoff_state(server).map(|s| s.pid("launcher_pid")),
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

/// The state and the wait channel of `pid`.
fn wait_of(pid: i32) -> String {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().next().map(str::to_owned))
        .unwrap_or_else(|| "gone".to_owned());
    let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
    format!("{state} {wchan}")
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
    let exporter = taken.pid("exporter_pid");
    let killed = monotonic_ns();
    kill(exporter, SIGTERM);
    // What the exporter waits in while the test polls: state and wait
    // channel, each value once.
    let mut seen = std::collections::BTreeSet::new();
    let freed = harness::wait_state(
        "the request is failed and freed",
        || {
            seen.insert(wait_of(exporter));
            harness::handoff_state(&server)
        },
        |s| {
            s.text("state") == "free"
                && (s.n("failed_by_launcher") > taken.n("failed_by_launcher")
                    || s.n("failed_by_new_exporter") > taken.n("failed_by_new_exporter"))
        },
    );
    // The launcher reacts to the exporter's exit, which follows the kill
    // after the FATAL is written to the log: a write that a loaded disk can
    // hold for seconds. The bound is on the launcher, from the exit.
    let exited = freed.n("exporter_exit_at");
    let failed = freed.n("stale_failed_at");
    let emitted = freed.n("fatal_emit_at");
    eprintln!(
        "kill to the FATAL {:?}, the FATAL to the exit {:?}, the exit to the failure {:?}; \
         the exporter waited in {seen:?}",
        Duration::from_nanos(emitted.saturating_sub(killed)),
        Duration::from_nanos(exited.saturating_sub(emitted)),
        Duration::from_nanos(failed.saturating_sub(exited))
    );
    assert!(
        killed <= emitted && emitted <= exited && exited <= failed,
        "{freed:?}"
    );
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

/// The exit of an exporter, and with it the launcher's failure of its
/// request, waits for the emission of its FATAL: a write that the storage
/// holds delays both, and the launcher's bound runs from the exit. The test
/// exporter holds its FATAL until the test clears `hold_fatal`, at the point
/// just before the write of the line.
#[test]
fn an_exporter_whose_fatal_write_stalls_is_failed_after_its_exit() {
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
    set(&server, "hold_fatal", true);
    let killed = monotonic_ns();
    kill(taken.pid("exporter_pid"), SIGTERM);
    let held = wait_state(&server, "the FATAL is held", |s| s.n("fatal_emit_at") != 0);
    assert_eq!(
        held.n("exporter_exit_at"),
        new.n("exporter_exit_at"),
        "{held:?}"
    );
    assert_eq!(held.text("state"), "taken", "{held:?}");
    assert_eq!(
        held.n("failed_by_launcher"),
        taken.n("failed_by_launcher"),
        "{held:?}"
    );
    set(&server, "hold_fatal", false);
    let freed = wait_state(&server, "the request is failed and freed", |s| {
        s.text("state") == "free" && s.n("failed_by_launcher") > taken.n("failed_by_launcher")
    });
    let (emitted, exited, failed) = (
        freed.n("fatal_emit_at"),
        freed.n("exporter_exit_at"),
        freed.n("stale_failed_at"),
    );
    assert!(
        killed <= emitted && emitted <= exited && exited <= failed,
        "{freed:?}"
    );
    let took = Duration::from_nanos(failed - exited);
    assert!(took < Duration::from_secs(5), "{took:?} {freed:?}");
    server.assert_no_crash_restart();
}
