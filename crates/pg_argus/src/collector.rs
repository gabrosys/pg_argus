//! Collector processes (design section 3.3).
//!
//! The parts of a collector that do not depend on its segment: its signal
//! handling, its connection, the superuser check, its jobs, and the worker
//! that the launcher registers. The launcher ends a collector at its
//! deadlines, `argus_core::collector::Deadlines`, with
//! `TerminateBackgroundWorker`.
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(
        dead_code,
        reason = "nothing starts a collector without the test hooks yet: the launcher does not plan runs, and the collector's main comes with its segment"
    )
)]
#![expect(
    unsafe_code,
    reason = "signals, connection and registration through pg_sys"
)]

use std::ffi::{CStr, c_int};

use pgrx::pg_sys;

use crate::job::{JobResult, JobSpec, Outcome, RowSink, run_job};

/// `bgw_name` and `bgw_type` of a collector, and so its process title.
pub(crate) const NAME: &CStr = c"pg_argus collector";

// The C function: the binding of the same name is a Rust wrapper, which
// cannot be a signal handler. Signature: tcop/tcopprot.h.
#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    #[link_name = "die"]
    fn die(signal: c_int);
}
#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    #[link_name = "die"]
    fn die(signal: c_int, info: *const pg_sys::pg_signal_info);
}

/// SIGTERM to `die`, as in a regular backend, then the signals unblocked.
/// Before the connection: a worker starts with every signal blocked, and
/// SIGALRM would stay pending, so no timer would fire.
pub(crate) fn prepare_signals() {
    // SAFETY: in the main thread of the worker, before any Rust code that a
    // signal could interrupt. `die` only sets flags and the latch.
    unsafe {
        pg_sys::pqsignal_be(pg_sys::SIGTERM.cast_signed(), Some(die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// Connects to `database` as `role`, a role without LOGIN too. A wait for
/// the database lock here is bounded by the connect deadline.
pub(crate) fn connect(database: &CStr, role: &CStr) {
    // SAFETY: once, in a worker registered with the database connection
    // flag, after `prepare_signals`. Both strings are NUL-terminated.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(
            database.as_ptr(),
            role.as_ptr(),
            pg_sys::BGWORKER_BYPASS_ROLELOGINCHECK,
        );
    }
}

/// Whether the session role, the role of the connection, is a superuser.
/// Such a collector runs no job (S7).
pub(crate) fn session_is_superuser() -> bool {
    // SAFETY: after `connect`, which set the session user and whether it is
    // a superuser, from `rolsuper` at the connection.
    unsafe { pg_sys::GetSessionUserIsSuperuser() }
}

/// Runs `jobs` in order and calls `report` after each. Ends the process
/// with exit code 1 after an error in step 6 of a job, so the jobs after it
/// do not run.
pub(crate) fn run_jobs<'a, S: RowSink>(
    jobs: impl IntoIterator<Item = (JobSpec<'a>, S)>,
    mut report: impl FnMut(&JobSpec<'a>, &S, Option<Outcome>),
) {
    for (job, mut sink) in jobs {
        match run_job(&job, &mut sink) {
            JobResult::Continue(outcome) => report(&job, &sink, Some(outcome)),
            JobResult::Exit => {
                report(&job, &sink, None);
                // SAFETY: outside a transaction, from the worker's main
                // thread; proc_exit runs the exit callbacks.
                unsafe { pg_sys::proc_exit(1) };
            }
        }
    }
}

/// The worker that runs `function` of this library as a collector of the
/// calling launcher: database connection, never restarted, started also on
/// a standby, and on PostgreSQL 19 ended by the database commands of S4.
pub(crate) fn worker(function: &CStr, argument: pg_sys::Datum) -> pg_sys::BackgroundWorker {
    let mut worker = pg_sys::BackgroundWorker {
        bgw_flags: c_int::try_from(
            pg_sys::BGWORKER_SHMEM_ACCESS | pg_sys::BGWORKER_BACKEND_DATABASE_CONNECTION,
        )
        .unwrap_or(0),
        bgw_start_time: pg_sys::BgWorkerStartTime::BgWorkerStart_ConsistentState,
        bgw_restart_time: pg_sys::BGW_NEVER_RESTART,
        bgw_main_arg: argument,
        // SAFETY: a plain read, written at the start of the process.
        bgw_notify_pid: unsafe { pg_sys::MyProcPid },
        ..pg_sys::BackgroundWorker::default()
    };
    #[cfg(feature = "pg19")]
    {
        worker.bgw_flags |= c_int::try_from(pg_sys::BGWORKER_INTERRUPTIBLE).unwrap_or(0);
    }
    copy(&mut worker.bgw_name, NAME);
    copy(&mut worker.bgw_type, NAME);
    copy(&mut worker.bgw_library_name, c"pg_argus");
    copy(&mut worker.bgw_function_name, function);
    worker
}

/// Copies `text` into a fixed field, cut to leave its NUL.
fn copy(field: &mut [std::ffi::c_char], text: &CStr) {
    let bytes = text.to_bytes();
    let room = field.len().saturating_sub(1);
    for (slot, byte) in field.iter_mut().zip(bytes.iter().take(room)) {
        // c_char is i8 on x86_64 and u8 on aarch64 Linux.
        *slot = std::ffi::c_char::from_ne_bytes([*byte]);
    }
    if let Some(end) = field.get_mut(bytes.len().min(room)) {
        *end = 0;
    }
}
