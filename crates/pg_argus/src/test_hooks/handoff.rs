//! Test workers that drive the hand-off slot of the metrics exporter: a
//! launcher and an exporter that move requests through the slot, die where a
//! test says, and record what they saw in [`CONTROL`]. They are scaffolding,
//! not the launcher and exporters of the extension.
//!
//! A test starts them with `pg_argus_test_start_handoff_worker`, drives them
//! with `pg_argus_test_handoff_request` and `pg_argus_test_handoff_set`, and
//! reads `pg_argus_test_handoff_state`.

use std::ffi::c_int;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::clock::{Deadline, Mono};
use argus_core::handoff::{Failed, Outcome, RequestKey, SlotState};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::shmem::{self, Attached, Counters, Created, Exporter, Own};

/// Where the test exporter stops or dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Take = 1,
    Attach = 2,
    Send = 3,
}

/// What it does there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Waits, checking interrupts, until the test resumes it or signals it.
    Pause = 1,
    Fatal = 2,
    /// An ERROR raised by PostgreSQL, in C.
    Error = 3,
    Panic = 4,
}

fn death(text: &str) -> Option<u32> {
    if text.is_empty() {
        return Some(0);
    }
    let (stage, kind) = text.split_once(':')?;
    let stage = match stage {
        "take" => Stage::Take,
        "attach" => Stage::Attach,
        "send" => Stage::Send,
        _ => return None,
    };
    let kind = match kind {
        "pause" => Kind::Pause,
        "fatal" => Kind::Fatal,
        "error" => Kind::Error,
        "panic" => Kind::Panic,
        _ => return None,
    };
    Some(((stage as u32) << 8) | kind as u32)
}

/// Shared state of the test workers. Each field is written by one side.
#[derive(Debug, Default)]
pub(crate) struct Control {
    // Written by the test.
    wanted: AtomicU64,
    death: AtomicU32,
    deadline_ms: AtomicU64,
    bad_header: AtomicBool,
    launcher_hold: AtomicBool,
    exporter_hold: AtomicBool,
    resume: AtomicBool,
    // Written by the launcher.
    launcher_starts: AtomicU32,
    offered: AtomicU64,
    last_id: AtomicU64,
    last_epoch: AtomicU64,
    last_handle: AtomicU32,
    last_deadline: AtomicU64,
    /// 0 pending, 1 accepted, 2 failed, 3 other.
    last_outcome: AtomicU32,
    /// 0 not by the launcher, 1 ready, 2 taken.
    last_failed_by_launcher: AtomicU32,
    last_alive: AtomicBool,
    last_end: AtomicU64,
    exporter_starts_at_end: AtomicU32,
    stale_discards: AtomicU32,
    /// When this launcher last failed an older epoch's taken request, on the
    /// monotonic clock.
    stale_failed_at: AtomicU64,
    /// When the test exporter last reached its exit callbacks, after the
    /// FATAL of its end is logged, on the monotonic clock.
    exporter_exit_at: AtomicU64,
    missing: AtomicU32,
    // Written by the exporter.
    exporter_starts: AtomicU32,
    last_reaped: AtomicBool,
    paused_at: AtomicU32,
    attach_errors: AtomicU32,
    delivered: AtomicU64,
    refused_finish: AtomicU32,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Control {}

// SAFETY: no other structure of the server has this name.
static CONTROL: PgAtomic<Control> = unsafe { PgAtomic::new(c"pg_argus test handoff") };

/// Requests the shared memory of the test workers.
pub(crate) fn init_shmem() {
    pg_shmem_init!(CONTROL);
}

fn control() -> &'static Control {
    CONTROL.get()
}

// ------------------------------------------------------------- SQL functions

/// Starts a test worker of this module, restarted `restart` seconds after it
/// exits with code 1, or never when `restart` is 0.
#[pg_extern(sql = false)]
fn pg_argus_test_start_handoff_worker(function: &str, name: &str, restart: i32) -> bool {
    let restart = u64::try_from(restart)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs);
    BackgroundWorkerBuilder::new(name)
        .set_library("pg_argus")
        .set_function(function)
        .enable_shmem_access(None)
        .set_restart_time(restart)
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .load_dynamic()
        .is_ok()
}

/// Asks the test launcher for one more request; `death` says where the
/// exporter dies with it (`take:fatal`, ...), `deadline_ms` is its deadline
/// from the offer, 0 for none.
#[pg_extern(sql = false)]
fn pg_argus_test_handoff_request(death_at: &str, deadline_ms: i64) -> bool {
    let Some(code) = death(death_at) else {
        return false;
    };
    let control = control();
    control.death.store(code, SeqCst);
    control
        .deadline_ms
        .store(u64::try_from(deadline_ms).unwrap_or(0), SeqCst);
    control.wanted.fetch_add(1, SeqCst);
    shmem::wake_launcher();
    true
}

/// Sets a flag of the test workers and wakes both.
#[pg_extern(sql = false)]
fn pg_argus_test_handoff_set(flag: &str, on: bool) -> bool {
    let control = control();
    let cell = match flag {
        "launcher_hold" => &control.launcher_hold,
        "exporter_hold" => &control.exporter_hold,
        "resume" => &control.resume,
        "bad_header" => &control.bad_header,
        _ => return false,
    };
    cell.store(on, SeqCst);
    shmem::wake_launcher();
    shmem::wake_exporter(Exporter::Metrics);
    true
}

/// The state of the block and of the test workers, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_handoff_state() -> String {
    let (slot, exporter_pid, launcher_pid, epoch) = shmem::with_block(|block| {
        (
            block.slot(Exporter::Metrics),
            block.exporter_pid(Exporter::Metrics),
            block.launcher_pid(),
            block.epoch(),
        )
    });
    let state = match slot.state() {
        SlotState::Free => "free",
        SlotState::Ready => "ready",
        SlotState::Taken => "taken",
        SlotState::Done(Outcome::Failed) => "failed",
        SlotState::Done(_) => "done",
    };
    let counters = shmem::COUNTERS.get();
    let c = control();
    let values: [(&str, u64); 30] = [
        ("epoch", epoch),
        ("launcher_pid", u64::try_from(launcher_pid).unwrap_or(0)),
        ("exporter_pid", u64::try_from(exporter_pid).unwrap_or(0)),
        ("slot_epoch", slot.key().map_or(0, |key| key.epoch)),
        ("slot_id", slot.key().map_or(0, |key| key.id)),
        (
            "failed_by_launcher",
            Counters::get(&counters.failed_by_launcher, Exporter::Metrics),
        ),
        (
            "failed_by_new_exporter",
            Counters::get(&counters.failed_by_new_exporter, Exporter::Metrics),
        ),
        ("launcher_starts", c.launcher_starts.load(SeqCst).into()),
        ("offered", c.offered.load(SeqCst)),
        ("last_id", c.last_id.load(SeqCst)),
        ("last_epoch", c.last_epoch.load(SeqCst)),
        ("last_handle", c.last_handle.load(SeqCst).into()),
        ("last_deadline", c.last_deadline.load(SeqCst)),
        ("last_outcome", c.last_outcome.load(SeqCst).into()),
        (
            "last_failed_by_launcher",
            c.last_failed_by_launcher.load(SeqCst).into(),
        ),
        ("last_alive", c.last_alive.load(SeqCst).into()),
        ("last_end", c.last_end.load(SeqCst)),
        (
            "exporter_starts_at_end",
            c.exporter_starts_at_end.load(SeqCst).into(),
        ),
        ("stale_discards", c.stale_discards.load(SeqCst).into()),
        ("stale_failed_at", c.stale_failed_at.load(SeqCst)),
        ("exporter_exit_at", c.exporter_exit_at.load(SeqCst)),
        ("missing", c.missing.load(SeqCst).into()),
        ("exporter_starts", c.exporter_starts.load(SeqCst).into()),
        ("last_reaped", c.last_reaped.load(SeqCst).into()),
        ("paused_at", c.paused_at.load(SeqCst).into()),
        ("attach_errors", c.attach_errors.load(SeqCst).into()),
        ("delivered", c.delivered.load(SeqCst)),
        ("refused_finish", c.refused_finish.load(SeqCst).into()),
        ("wanted", c.wanted.load(SeqCst)),
        ("now", Mono::now().as_nanos()),
    ];
    let mut text = format!("state={state}\n");
    for (name, value) in values {
        let _ = writeln!(text, "{name}={value}");
    }
    text
}

// ------------------------------------------------------------------ signals

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "die"]
    fn c_die(signal: c_int);
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "die"]
    fn c_die(signal: c_int, info: *const pg_sys::pg_signal_info);
}

/// SIGTERM runs `die`, then the worker takes signals.
fn unblock_signals() {
    // SAFETY: called at the start of a worker, on its only thread, while
    // signals are still blocked; `die` has the signature of pqsigfunc.
    unsafe {
        pg_sys::pqsignal_be(SIGTERM, Some(c_die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// SIGTERM on Linux.
const SIGTERM: c_int = 15;

/// Waits on the latch, at most `timeout` when there is one, then checks
/// interrupts. No other timeout: a wake that is lost hangs the test.
fn wait(timeout: Option<Duration>) {
    let mut events = pg_sys::WL_LATCH_SET | pg_sys::WL_EXIT_ON_PM_DEATH;
    let mut ms: std::ffi::c_long = -1;
    if let Some(timeout) = timeout {
        events |= pg_sys::WL_TIMEOUT;
        ms = std::ffi::c_long::try_from(timeout.as_millis())
            .unwrap_or(std::ffi::c_long::MAX)
            .max(1);
    }
    // SAFETY: MyLatch is this process's latch, and the wait watches it and
    // the postmaster.
    unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            events as c_int,
            ms,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
    pgrx::check_for_interrupts();
}

// ----------------------------------------------------------------- launcher

/// The test launcher: offers the requests the test asks for, one at a time,
/// and records their outcomes.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_launcher_main(_arg: pg_sys::Datum) {
    unblock_signals();
    let c = control();
    let epoch = shmem::launcher_start();
    c.launcher_starts.fetch_add(1, SeqCst);
    let mut next_id: u64 = 0;
    let mut current: Option<(RequestKey, Created, Deadline)> = None;
    loop {
        if !c.launcher_hold.load(SeqCst) {
            let own = current.as_ref().map(|(key, _, _)| *key);
            let checked = shmem::launcher_check(Exporter::Metrics, epoch, own, Mono::now());
            if checked.discarded_stale {
                c.stale_discards.fetch_add(1, SeqCst);
            }
            if checked.failed_stale {
                c.stale_failed_at.store(Mono::now().as_nanos(), SeqCst);
            }
            match checked.own {
                Some(Own::Ended(outcome)) => {
                    c.exporter_starts_at_end
                        .store(c.exporter_starts.load(SeqCst), SeqCst);
                    c.last_alive.store(checked.exporter_alive, SeqCst);
                    c.last_failed_by_launcher.store(
                        match checked.failed {
                            Failed::No => 0,
                            Failed::Ready => 1,
                            Failed::Taken => 2,
                        },
                        SeqCst,
                    );
                    c.last_end.store(Mono::now().as_nanos(), SeqCst);
                    c.last_outcome.store(
                        match outcome {
                            Outcome::Accepted => 1,
                            Outcome::Failed => 2,
                            _ => 3,
                        },
                        SeqCst,
                    );
                    if let Some((_, segment, _)) = current.take() {
                        segment.detach();
                    }
                }
                Some(Own::Missing) => {
                    c.missing.fetch_add(1, SeqCst);
                }
                Some(Own::Pending) | None => {}
            }
            if current.is_none() && c.wanted.load(SeqCst) > c.offered.load(SeqCst) {
                next_id = next_id.saturating_add(1);
                current = offer(epoch, next_id);
            }
        }
        let now = Mono::now();
        let timeout = current
            .as_ref()
            .map(|(_, _, deadline)| *deadline)
            .filter(|deadline| !deadline.has_passed(now))
            .and_then(|deadline| deadline.remaining(now));
        wait(timeout);
    }
}

fn offer(epoch: u64, id: u64) -> Option<(RequestKey, Created, Deadline)> {
    let c = control();
    let key = RequestKey { epoch, id };
    let header = if c.bad_header.load(SeqCst) {
        RequestKey {
            epoch,
            id: id.saturating_add(1000),
        }
    } else {
        key
    };
    let segment = Created::new(header, b"pg_argus test request")?;
    let deadline = match c.deadline_ms.load(SeqCst) {
        0 => Deadline::None,
        ms => Deadline::At(Mono::now().saturating_add(Duration::from_millis(ms))),
    };
    c.last_outcome.store(0, SeqCst);
    c.last_id.store(id, SeqCst);
    c.last_epoch.store(epoch, SeqCst);
    c.last_handle.store(segment.handle(), SeqCst);
    c.last_deadline.store(deadline.to_raw(), SeqCst);
    if shmem::offer(Exporter::Metrics, key, segment.handle(), deadline) {
        c.offered.fetch_add(1, SeqCst);
        Some((key, segment, deadline))
    } else {
        segment.detach();
        None
    }
}

// ----------------------------------------------------------------- exporter

/// The test exporter: takes requests, "sends" them by reading them, and
/// finishes them as accepted, unless the test says where to die.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_exporter_main(_arg: pg_sys::Datum) {
    unblock_signals();
    let c = control();
    let reaped = shmem::exporter_start(Exporter::Metrics);
    // SAFETY: on the single thread of the worker, outside shmem_exit; the
    // callback has the type of pg_on_exit_callback. Registered after
    // `exporter_start`'s, it runs before it (callbacks run in reverse).
    unsafe { pg_sys::before_shmem_exit(Some(exporter_exiting), pg_sys::Datum::from(0)) };
    c.last_reaped.store(reaped, SeqCst);
    c.exporter_starts.fetch_add(1, SeqCst);
    loop {
        if !c.exporter_hold.load(SeqCst)
            && let Some(taken) = shmem::exporter_take(Exporter::Metrics)
        {
            let death = c.death.swap(0, SeqCst);
            at(Stage::Take, death);
            let outcome = match Attached::new(&taken) {
                Ok(segment) => {
                    at(Stage::Attach, death);
                    let sent = std::hint::black_box(segment.payload()).len();
                    at(Stage::Send, death);
                    segment.detach();
                    c.delivered.fetch_add(1, SeqCst);
                    if sent > 0 {
                        Outcome::Accepted
                    } else {
                        Outcome::Rejected
                    }
                }
                Err(_) => {
                    c.attach_errors.fetch_add(1, SeqCst);
                    Outcome::Failed
                }
            };
            if !shmem::exporter_finish(Exporter::Metrics, taken.key, outcome) {
                c.refused_finish.fetch_add(1, SeqCst);
            }
        }
        wait(None);
    }
}

/// Records when the test exporter starts its exit, just before its PID is
/// cleared.
#[pg_guard]
unsafe extern "C-unwind" fn exporter_exiting(_code: c_int, _arg: pg_sys::Datum) {
    control()
        .exporter_exit_at
        .store(Mono::now().as_nanos(), SeqCst);
}

/// Stops or dies at `stage` when `death` says so.
fn at(stage: Stage, death: u32) {
    if death >> 8 != stage as u32 {
        return;
    }
    let kind = death & 0xff;
    if kind == Kind::Pause as u32 {
        let c = control();
        c.resume.store(false, SeqCst);
        c.paused_at.store(stage as u32, SeqCst);
        while !c.resume.load(SeqCst) {
            wait(None);
        }
        c.paused_at.store(0, SeqCst);
    } else if kind == Kind::Fatal as u32 {
        ereport!(
            FATAL,
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_argus test exporter: FATAL as asked"
        );
    } else if kind == Kind::Error as u32 {
        raise_c_error();
    } else if kind == Kind::Panic as u32 {
        rust_panic();
    }
}

/// Raises an ERROR inside PostgreSQL: the lookup of a tranche that does not
/// exist (lwlock.c, the same message on 18 and 19).
fn raise_c_error() {
    // SAFETY: the function only reads the tranche list, and raises an ERROR
    // for a name that is not there, which pgrx's guard turns into a panic.
    unsafe {
        pg_sys::GetNamedLWLockTranche(c"pg_argus test: no such tranche".as_ptr());
    }
}

#[expect(clippy::panic, reason = "the test injects a Rust panic")]
fn rust_panic() {
    panic!("pg_argus test exporter: panic as asked");
}

// ------------------------------------------------------------ caught ERROR

/// Takes the lock, raises a C ERROR under it and catches it outside a
/// transaction, then releases what the catch left. Logs what it found.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_caught_error_main(_arg: pg_sys::Datum) {
    unblock_signals();
    PgTryBuilder::new(|| shmem::with_block(|_| raise_c_error()))
        .catch_others(|_| ())
        .execute();
    let after_catch = shmem::lock_held_by_me();
    shmem::release_after_caught_error();
    let after_release = shmem::lock_held_by_me();
    // The lock is free: this would wait forever otherwise.
    let epoch = shmem::with_block(|block| block.epoch());
    warning!(
        "pg_argus test: lock held after the catch: {after_catch}, after the release: {after_release}, epoch {epoch}"
    );
}

/// Takes the lock and raises a C ERROR under it, which ends the worker.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_uncaught_error_main(_arg: pg_sys::Datum) {
    unblock_signals();
    shmem::with_block(|_| raise_c_error());
}

// ------------------------------------------------------ debug assertions

/// Offers the same key twice from a backend, which the debug assertion of
/// `shmem::offer` refuses.
#[pg_extern(sql = false)]
fn pg_argus_test_offer_twice() -> bool {
    let key = RequestKey { epoch: 0, id: 7 };
    let first = shmem::offer(Exporter::Logs, key, 0, Deadline::None);
    let second = shmem::offer(Exporter::Logs, key, 0, Deadline::None);
    first || second
}

/// Publishes this backend as the logs exporter twice, which the debug
/// assertion of `shmem::exporter_start` refuses.
#[pg_extern(sql = false)]
fn pg_argus_test_publish_twice() -> bool {
    shmem::exporter_start(Exporter::Logs) || shmem::exporter_start(Exporter::Logs)
}

// ---------------------------------------------------------- a missing key

/// A launcher's request that a newer launcher discarded is missing from the
/// logs exporter's slot: this backend offers it with epoch 0, then checks
/// the slot as a launcher of epoch 1 and as the one of epoch 0. The text has
/// what each check found.
#[pg_extern(sql = false)]
fn pg_argus_test_handoff_missing() -> String {
    let key = RequestKey { epoch: 0, id: 1 };
    let offered = shmem::offer(Exporter::Logs, key, 0, Deadline::None);
    let newer = shmem::launcher_check(Exporter::Logs, 1, None, Mono::now());
    let older = shmem::launcher_check(Exporter::Logs, 0, Some(key), Mono::now());
    let state = shmem::with_block(|block| block.slot(Exporter::Logs).state());
    let own = match older.own {
        Some(Own::Missing) => "missing",
        Some(Own::Pending) => "pending",
        Some(Own::Ended(_)) => "ended",
        None => "none",
    };
    format!(
        "offered={offered} discarded={} own={own} failed={:?} slot={state:?}",
        newer.discarded_stale, older.failed
    )
}
