//! The hand-off slot in shared memory (design section 3.4), driven by the test
//! launcher and the test exporter of the hooks.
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
#[path = "harness/receiver.rs"]
mod receiver;

use std::path::Path;
use std::thread::sleep;
use std::time::Duration;

use harness::{Options, Server, State, kill, start_worker, wait_until};
use receiver::{Receiver, Reply};

const TEST_LAUNCHER: &str = "pg_argus test launcher";
const EXPORTER: &str = "pg_argus test exporter";
const SIGTERM: i32 = 15;
/// That of the exporters (design 3.1).
const EXPORTER_RESTART: i32 = 10;

const FUNCTIONS: &str = "
CREATE FUNCTION set_flag(text, bool) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_set_wrapper';
";

fn state(server: &Server) -> State {
    harness::handoff_state(server).unwrap_or_else(|error| panic!("read the state: {error}"))
}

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

/// The clock of `Mono` in the hooks.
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
    start_exporter_with(server, EXPORTER_RESTART)
}

/// With `restart` 0 the exporter is not started again after it ends.
fn start_exporter_with(server: &Server, restart: i32) -> State {
    let before = state(server).n("exporter_starts");
    start(server, "pg_argus_test_exporter_main", EXPORTER, restart);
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

fn outcome(server: &Server, before: &State) -> State {
    let id = before.n("last_id");
    let epoch = before.n("last_epoch");
    wait_state(server, "the outcome of the next request", |s| {
        (s.n("last_id") > id || s.n("last_epoch") > epoch) && s.n("last_outcome") != 0
    })
}

fn wait_of(pid: i32) -> String {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().next().map(str::to_owned))
        .unwrap_or_else(|| "gone".to_owned());
    let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
    format!("{state} {wchan}")
}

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

    // A taken request stays until its exporter ends it: it cannot attach, since its
    // launcher is gone, and fails it; the new launcher then discards the outcome.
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
    // A window of the 1500 ms deadline.
    if harness::timing() {
        sleep(Duration::from_millis(300));
        let early = state(&server);
        assert_eq!(
            early.text("state"),
            "ready",
            "not before the deadline: {early:?}"
        );
    }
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

/// Design 3.4: the launcher fails a taken request whose exporter PID is cleared,
/// also one of an older epoch, before any exporter starts again.
#[test]
fn a_new_launcher_fails_an_older_taken_request_when_its_exporter_dies() {
    let server = server();
    start_launcher(&server, 1);
    // Not started again: only the launcher can fail the request.
    start_exporter_with(&server, 0);
    deliver(&server);
    request(&server, "take:pause", 0);
    let taken = wait_state(&server, "the exporter pauses", |s| s.n("paused_at") == 1);
    kill(taken.pid("launcher_pid"), SIGTERM);
    let new = wait_state(&server, "a new launcher", |s| {
        s.n("launcher_starts") == taken.n("launcher_starts") + 1 && s.n("launcher_pid") != 0
    });
    assert_eq!(new.text("state"), "taken", "{new:?}");
    assert!(new.n("slot_epoch") < new.n("epoch"), "{new:?}");
    // The hooks' own times: the reads of the test can stall on a loaded disk.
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
    // The exit follows the FATAL's write to the log, which a loaded disk can hold for
    // seconds: the bound is on the launcher, from the exit.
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
    if harness::timing() {
        assert!(took < Duration::from_secs(5), "{took:?} {freed:?}");
    }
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

/// Design 3.4: a write that the storage holds delays the exit and the failure; the
/// launcher's bound runs from the exit.
#[test]
fn an_exporter_whose_fatal_write_stalls_is_failed_after_its_exit() {
    let server = server();
    start_launcher(&server, 1);
    // Not started again: only the launcher can fail the request.
    start_exporter_with(&server, 0);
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
    if harness::timing() {
        assert!(took < Duration::from_secs(5), "{took:?} {freed:?}");
    }
    server.assert_no_crash_restart();
}

const METRICS_EXPORTER: &str = "pg_argus metrics exporter";

const EXPORTER_FUNCTIONS: &str = "
CREATE FUNCTION fault(text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_fault_wrapper';
CREATE FUNCTION exporter_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_set_wrapper';
CREATE FUNCTION exporter_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_state_wrapper';
CREATE FUNCTION launcher_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_set_wrapper';
";

/// The highest `argus_self_exports_total{outcome}` that reached the receiver.
fn exports(receiver: &Receiver, outcome: &str) -> f64 {
    receiver
        .received()
        .iter()
        .flat_map(|r| r.numbers("argus_self_exports_total"))
        .filter(|(labels, _)| labels.iter().any(|(k, v)| k == "outcome" && v == outcome))
        .map(|(_, value)| value)
        .fold(0.0, f64::max)
}

/// Design 3.4 with the extension's launcher and metrics exporter: an exporter that
/// dies while it holds the request of an export, by SIGTERM and by FATAL, fails
/// that request only, and the next export goes through the new exporter. No
/// export starts from before the death until the new exporter has published
/// itself, so no other request waits in the slot with no exporter to end it.
#[test]
fn exporter_death_against_the_real_launcher() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let server = Server::start(&Options::conf(&[
        "pg_argus.test_exporter = on",
        &format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url()),
        "pg_argus.export_interval = '30s'",
    ]));
    server
        .psql(&format!("{}{EXPORTER_FUNCTIONS}", harness::HANDOFF_SQL))
        .expect("create the functions");
    let exporter_state =
        || -> Result<State, String> { Ok(State::parse(&server.psql("SELECT exporter_state()")?)) };
    let launcher = server.titled_pid(harness::LAUNCHER).unwrap();
    let mut pid = wait_state(&server, "the exporter publishes its PID", |s| {
        s.pid("launcher_pid") == launcher && s.pid("exporter_pid") != 0
    })
    .pid("exporter_pid");
    for (round, (kind, stage, paused_at)) in [("sigterm", "take", 1), ("fatal", "send", 3)]
        .into_iter()
        .enumerate()
    {
        let case = format!("{kind} after {stage}");
        let before = state(&server);
        let accepted = exporter_state().unwrap().n("accepted");
        sql_true(&server, &format!("SELECT fault('{stage}:pause', 0)"));
        harness::wait_state(&case, exporter_state, |s| s.n("paused_at") == paused_at);
        let sent = receiver.count();
        // The paused request keeps any export from starting until the launcher
        // reads its outcome, after the death: from here to the release, no
        // export starts.
        sql_true(&server, "SELECT launcher_set('hold_exports', 1)");
        if kind == "sigterm" {
            kill(pid, SIGTERM);
        } else {
            sql_true(&server, &format!("SELECT fault('{stage}:{kind}', 0)"));
            sql_true(&server, "SELECT exporter_set('resume', 1)");
        }
        let failed = |s: &State| s.n("failed_by_launcher") + s.n("failed_by_new_exporter");
        wait_state(&server, "the request fails", |s| {
            failed(s) > failed(&before)
        });
        assert_eq!(receiver.count(), sent, "{case}: the request was sent");
        let new = wait_state(&server, "a new exporter", |s| {
            s.pid("exporter_pid") != 0
                && s.pid("exporter_pid") != pid
                && server.worker_pid(METRICS_EXPORTER) == Some(s.pid("exporter_pid"))
        });
        pid = new.pid("exporter_pid");
        sql_true(&server, "SELECT launcher_set('hold_exports', 0)");
        let after = harness::wait_state(&case, exporter_state, |s| s.n("accepted") > accepted);
        let errors = (round + 1) as f64;
        wait_until(&format!("{case}: the error is exported"), || {
            exports(&receiver, "error") >= errors
        });
        let now = state(&server);
        assert_eq!(
            failed(&now),
            failed(&before) + 1,
            "{case}: {now:?} {after:?}"
        );
        assert_eq!(exports(&receiver, "error"), errors, "{case}");
    }
    // Every export since the second death is accepted.
    let ok = exports(&receiver, "ok");
    wait_until("one more export", || exports(&receiver, "ok") > ok);
    assert_eq!(exports(&receiver, "error"), 2.0);
    server.assert_no_crash_restart();
}
