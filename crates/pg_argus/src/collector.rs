//! Collector processes (design section 3.3).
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

pub(crate) const NAME: &CStr = c"pg_argus collector";

/// Before the connection: a worker starts with every signal blocked, and a
/// pending SIGALRM would fire no timer.
pub(crate) fn prepare_signals() {
    // SAFETY: in the main thread of the worker, before any Rust code that a
    // signal could interrupt. `die` only sets flags and the latch.
    unsafe {
        pg_sys::pqsignal_be(crate::signals::SIGTERM, Some(crate::signals::die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// A wait for the database lock here is bounded by the connect deadline.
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

pub(crate) fn session_is_superuser() -> bool {
    // SAFETY: after `connect`, which set the session user and whether it is
    // a superuser, from `rolsuper` at the connection.
    unsafe { pg_sys::GetSessionUserIsSuperuser() }
}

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
