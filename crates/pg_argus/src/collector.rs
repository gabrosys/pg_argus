//! Collector processes (design section 3.3).
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "some items are used only by the test hooks")
)]
#![expect(
    unsafe_code,
    reason = "signals, connection and registration through pg_sys"
)]

use std::ffi::{CStr, CString, c_int};
use std::time::{Duration, Instant};

use argus_core::definition::{Compiled, Role};
use argus_core::result::{Limits, RunBuilder};
use argus_core::value::Value;
use argus_core::wire::{self, JobDef, Message, RunDef, SkipReason};
use pgrx::prelude::*;

use crate::job::{Column, Flow, JobResult, JobSpec, Outcome, RowLimits, RowSink, run_job};
use crate::segment::Segment;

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

/// The collector's main (design section 3.3); its argument is the handle of
/// the run's segment.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_collector_main(argument: pg_sys::Datum) {
    prepare_signals();
    // Step 1. Without a segment there is no one to report to.
    let handle = u32::try_from(argument.value()).unwrap_or(0);
    let Some(segment) = Segment::attach(handle) else {
        log!("pg_argus collector: the segment of the run is gone or of another version");
        return;
    };
    let run = match wire::decode_run(segment.jobs()) {
        Ok(run) => run,
        Err(error) => {
            log!("pg_argus collector: the jobs of the run cannot be read: {error}");
            return;
        }
    };
    crate::hooks::collector::before_attach();
    let queue = segment.send_queue();
    // Steps 2 and 3.
    let (Ok(database), Ok(role)) = (
        CString::new(run.database.as_str()),
        CString::new(run.role.as_str()),
    ) else {
        return;
    };
    connect(&database, &role);
    set_application_name(&run.application_name);
    // Step 4.
    segment.mark_connected();
    let connected = Instant::now();
    let superuser = session_is_superuser();
    // Step 5.
    for (index, job) in (0_u32..).zip(&run.jobs) {
        let skip = if superuser {
            Some(SkipReason::Superuser)
        } else if connected.elapsed() >= run.limits.run_budget {
            Some(SkipReason::RunBudget)
        } else {
            None
        };
        let result = match skip {
            Some(reason) => skipped(index, reason),
            None => match run_one(&run, job, index) {
                Some(result) => result,
                None => {
                    // SAFETY: outside a transaction, from the worker's
                    // main thread; proc_exit runs the exit callbacks.
                    unsafe { pg_sys::proc_exit(1) };
                    return;
                }
            },
        };
        let sent = send(queue, &Message::Result(result)) && {
            crate::hooks::collector::before_end(&run.database);
            send(queue, &Message::End { job: index })
        };
        if !sent {
            // The launcher detached: no one reads the rest.
            return;
        }
    }
}

fn empty() -> argus_core::result::RunResult {
    argus_core::result::RunResult {
        series: Vec::new(),
        dropped: argus_core::result::Dropped::default(),
        capped_series: None,
    }
}

fn skipped(job: u32, reason: SkipReason) -> wire::JobResult {
    wire::JobResult {
        job,
        outcome: wire::Outcome::Skipped(reason),
        rows: 0,
        duration: Duration::ZERO,
        text_replaced: 0,
        result: empty(),
    }
}

/// `None` after an error in step 6, which ends the collector.
fn run_one(run: &RunDef, job: &JobDef, index: u32) -> Option<wire::JobResult> {
    let limits = &run.limits;
    let (Ok(name), Ok(query)) = (
        CString::new(job.name.as_str()),
        CString::new(job.sql.as_str()),
    ) else {
        return Some(failed(index));
    };
    let predicate = if job.predicate.is_empty() {
        None
    } else {
        match CString::new(job.predicate.as_str()) {
            Ok(predicate) => Some(predicate),
            Err(_) => return Some(failed(index)),
        }
    };
    let spec = JobSpec {
        name: &name,
        predicate: predicate.as_deref(),
        query: &query,
        query_timeout: limits.query_timeout,
        lock_timeout: limits.lock_timeout,
        reads_settings: job.reads_settings,
        limits: RowLimits {
            max_rows: limits.max_rows,
            max_bytes: limits.max_bytes,
            max_label_len: limits.max_label_len,
        },
    };
    let mut sink = WireSink::new(&job.query, limits);
    let started = Instant::now();
    match run_job(&spec, &mut sink) {
        JobResult::Exit => None,
        JobResult::Continue(outcome) => Some(sink.finish(index, outcome, started.elapsed())),
    }
}

/// A job whose text has a NUL, which no SQL can hold.
fn failed(job: u32) -> wire::JobResult {
    wire::JobResult {
        job,
        outcome: wire::Outcome::Error { sqlstate: 0 },
        rows: 0,
        duration: Duration::ZERO,
        text_replaced: 0,
        result: empty(),
    }
}

/// False when the launcher has detached.
fn send(queue: *mut pg_sys::shm_mq_handle, message: &Message) -> bool {
    let bytes = wire::encode_message(message);
    // SAFETY: the sender's handle of this process; the wait inside watches
    // the latch and checks for interrupts (shm_mq.c on 18.7 and 19.0).
    let status =
        unsafe { pg_sys::shm_mq_send(queue, bytes.len(), bytes.as_ptr().cast(), false, true) };
    status == pg_sys::shm_mq_result::SHM_MQ_SUCCESS
}

/// Design 3.3 step 3: the assign hook reports it to pg_stat_activity.
fn set_application_name(name: &str) {
    let Ok(name) = CString::new(name) else {
        return;
    };
    // SAFETY: after the connection, outside a transaction; both strings are
    // NUL-terminated. An invalid value raises an ERROR, which ends the
    // collector before any job.
    unsafe {
        pg_sys::SetConfigOption(
            c"application_name".as_ptr(),
            name.as_ptr(),
            pg_sys::GucContext::PGC_USERSET,
            pg_sys::GucSource::PGC_S_SESSION,
        );
    }
}

/// Buffers a job's result within its limits until it is sent.
struct WireSink<'c> {
    query: &'c Compiled,
    builder: RunBuilder<'c>,
    mismatch: bool,
    label_too_long: u64,
    text_replaced: u64,
}

impl<'c> WireSink<'c> {
    fn new(query: &'c Compiled, limits: &wire::RunLimits) -> WireSink<'c> {
        let size = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
        WireSink {
            query,
            builder: RunBuilder::new(
                query,
                Limits {
                    max_series: size(limits.max_series),
                    max_label_len: size(limits.max_label_len),
                },
            ),
            mismatch: false,
            label_too_long: 0,
            text_replaced: 0,
        }
    }

    fn finish(self, job: u32, outcome: Outcome, duration: Duration) -> wire::JobResult {
        let mut result = self.builder.finish();
        result.dropped.label_too_long = result
            .dropped
            .label_too_long
            .saturating_add(self.label_too_long);
        let (outcome, rows) = match outcome {
            _ if self.mismatch => (wire::Outcome::Error { sqlstate: 0 }, 0),
            Outcome::Ok { rows } if result.capped_series.is_some() => (wire::Outcome::Capped, rows),
            Outcome::Ok { rows } => (wire::Outcome::Ok, rows),
            Outcome::Capped => (wire::Outcome::Capped, 0),
            Outcome::Error { sqlstate } => (wire::Outcome::Error { sqlstate }, 0),
            Outcome::Timeout { sqlstate } => (wire::Outcome::Timeout { sqlstate }, 0),
            Outcome::Denied => (wire::Outcome::Denied, 0),
        };
        // Design 6.8: only an `ok` run exports.
        if outcome != wire::Outcome::Ok {
            result.series.clear();
        }
        wire::JobResult {
            job,
            outcome,
            rows,
            duration,
            text_replaced: self.text_replaced,
            result,
        }
    }
}

impl RowSink for WireSink<'_> {
    fn typed(&self) -> bool {
        true
    }

    fn columns(&mut self, columns: &[Column<'_>], labels: &mut [bool]) -> Flow {
        let names: Vec<&str> = columns.iter().map(|column| column.name).collect();
        if self.builder.columns(&names).is_err() {
            self.mismatch = true;
            return Flow::Cap;
        }
        for (label, column) in labels.iter_mut().zip(columns) {
            *label = self
                .query
                .column(column.name)
                .is_some_and(|defined| defined.role == Role::Label);
        }
        Flow::Continue
    }

    fn row(&mut self, values: &[Value<'_>]) -> Flow {
        if self.builder.row(values).is_break() {
            Flow::Cap
        } else {
            Flow::Continue
        }
    }

    fn label_too_long(&mut self) {
        self.label_too_long = self.label_too_long.saturating_add(1);
    }

    fn text_replaced(&mut self) {
        self.text_replaced = self.text_replaced.saturating_add(1);
    }
}
