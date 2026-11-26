//! A launcher and a collector for the server tests of the job runner and
//! the deadlines, without the segment of a run.
//!
//! `collect()` puts a request in shared memory and starts the test launcher.
//! The launcher registers a collector as the real one does and ends it with
//! `TerminateBackgroundWorker` at a deadline on `CLOCK_MONOTONIC`. The
//! collector connects, marks itself connected in the request, and runs the
//! jobs of its script with the job runner. Both write `pg_argus test: run N
//! ...` lines at LOG level, which the test servers keep.
//!
//! Script: one job per line, fields separated by tabs: name, query timeout
//! in ms, lock timeout in ms, 1 if it reads the settings views, flags,
//! predicate (empty for none), query. Flags, separated by commas: `keep=N`
//! rows written in the line (3), `spin=US` of busy work per row without an
//! interrupt check, `cap=N` rows, `mark` a line at the first row, `fail6` an
//! ERROR before the commit of the job, `term_abort` a SIGTERM to the collector
//! inside the abort of the job's transaction, `slow_start` 5 ms of busy work
//! between the start of the job's transaction and step 2: a wait, without
//! an interrupt check, until the transaction timer has fired.

use std::ffi::{CStr, CString, c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use argus_core::clock::Mono;
use argus_core::collector::{Deadlines, Phase};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::lwlock::PgLwLock;
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::collector;
use crate::job::{Flow, JobSpec, Outcome, RowSink};
use crate::wait::latch_wait;

const NAME_BYTES: usize = 64;
const SCRIPT_BYTES: usize = 16 * 1024;

/// The request of the current run.
#[derive(Clone, Copy)]
#[repr(C)]
struct Request {
    run: u32,
    database: [u8; NAME_BYTES],
    role: [u8; NAME_BYTES],
    connect_ms: u32,
    run_ms: u32,
    hold_ms: u32,
    /// The session's `transaction_timeout` after the connection, 0 for none.
    txn_timeout_ms: u32,
    script_len: u32,
    script: [u8; SCRIPT_BYTES],
    /// `Mono` of the connection in nanoseconds, 0 before it.
    connected: u64,
    /// PID of the launcher, whose latch the collector sets.
    launcher: i32,
}

impl Request {
    const EMPTY: Request = Request {
        run: 0,
        database: [0; NAME_BYTES],
        role: [0; NAME_BYTES],
        connect_ms: 0,
        run_ms: 0,
        hold_ms: 0,
        txn_timeout_ms: 0,
        script_len: 0,
        script: [0; SCRIPT_BYTES],
        connected: 0,
        launcher: 0,
    };

    fn script(&self) -> &[u8] {
        let len = usize::try_from(self.script_len).unwrap_or(0);
        self.script.get(..len).unwrap_or_default()
    }
}

// SAFETY: plain integers and byte arrays, no pointer: valid in every
// process at any address.
unsafe impl PGRXSharedMemory for Request {}

// SAFETY: the name is used by no other shared memory of the library.
static REQUEST: PgLwLock<Request> = unsafe { PgLwLock::new(c"pg_argus_test_collector") };

/// Every hold of the lock of [`REQUEST`]: none allocates, formats, logs or
/// panics.
mod locked {
    #![deny(
        clippy::disallowed_methods,
        clippy::disallowed_macros,
        clippy::disallowed_types
    )]

    use super::{REQUEST, Request};

    /// Stores `request` as the next run, and returns its number.
    pub(super) fn store(mut request: Request) -> u32 {
        let mut shared = REQUEST.exclusive();
        request.run = shared.run.wrapping_add(1);
        *shared = request;
        request.run
    }

    /// Records the launcher's PID; the request.
    pub(super) fn launcher_takes(pid: i32) -> Request {
        let mut shared = REQUEST.exclusive();
        shared.launcher = pid;
        *shared
    }

    /// The request.
    pub(super) fn read() -> Request {
        *REQUEST.share()
    }

    /// Records the time of the connection.
    pub(super) fn connected(nanos: u64) {
        REQUEST.exclusive().connected = nanos;
    }
}

/// Times that the test reads without the lock, on CLOCK_MONOTONIC in
/// nanoseconds as `Mono`, 0 before.
#[derive(Debug, Default)]
struct Times {
    /// The collector's receipt of SIGTERM, from its handler.
    sigterm_at: AtomicU64,
    /// The first interrupt check of the job runner that saw
    /// `ProcDiePending`, and the rows converted before it.
    die_seen_at: AtomicU64,
    die_seen_row: AtomicU64,
    /// Rows converted after that check.
    rows_after_die: AtomicU64,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Times {}

// SAFETY: no other structure of the server has this name.
static TIMES: PgAtomic<Times> = unsafe { PgAtomic::new(c"pg_argus test collector times") };

/// The time on CLOCK_MONOTONIC in nanoseconds, async-signal-safe.
fn monotonic_ns() -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the structure, which lives for the call.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) } != 0 {
        return 0;
    }
    u64::try_from(now.tv_sec)
        .unwrap_or(0)
        .saturating_mul(1_000_000_000)
        .saturating_add(u64::try_from(now.tv_nsec).unwrap_or(0))
}

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" fn timed_die(signal: c_int) {
    let _ = TIMES
        .get()
        .sigterm_at
        .compare_exchange(0, monotonic_ns(), Relaxed, Relaxed);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::die(signal) }
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" fn timed_die(signal: c_int, info: *const pg_sys::pg_signal_info) {
    let _ = TIMES
        .get()
        .sigterm_at
        .compare_exchange(0, monotonic_ns(), Relaxed, Relaxed);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::die(signal, info) }
}

/// The collector's signals: `die` after its receipt time is recorded.
fn prepare_timed_signals() {
    // SAFETY: first in the worker's main function, signals still blocked;
    // the handler only stores an atomic and calls `die`.
    unsafe {
        pg_sys::pqsignal_be(crate::signals::SIGTERM, Some(timed_die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// The state and wait channel of `pid`.
fn wait_of(pid: i32) -> String {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().next().map(str::to_owned))
        .unwrap_or_else(|| "gone".to_owned());
    let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
    format!("{pid} {state} {wchan}")
}

/// Number of interrupt checks of the job runner.
static INTERRUPT_CHECKS: AtomicU64 = AtomicU64::new(0);

/// Rows the current job's sink has converted.
static SINK_ROWS: AtomicU64 = AtomicU64::new(0);

/// At each interrupt check of the job runner, before the check itself,
/// which raises the FATAL of a pending SIGTERM: the first check that sees
/// it pending is recorded here, since no row callback runs after it.
pub(crate) fn interrupt_checked() {
    INTERRUPT_CHECKS.fetch_add(1, Relaxed);
    let times = TIMES.get();
    if times.die_seen_at.load(Relaxed) != 0 {
        return;
    }
    // SAFETY: a sig_atomic_t of this process that `die` sets; a volatile
    // read sees its last store.
    if unsafe { (&raw const pg_sys::ProcDiePending).read_volatile() != 0 } {
        times.die_seen_row.store(SINK_ROWS.load(Relaxed), Relaxed);
        times.die_seen_at.store(monotonic_ns(), Relaxed);
    }
}

/// The job of the current job's commit to fail.
static FAIL_AT_COMMIT: AtomicBool = AtomicBool::new(false);

/// The current job's transaction waits after its start, before step 2.
static SLOW_START: AtomicBool = AtomicBool::new(false);

/// Called by the job runner right after the start of a job's transaction:
/// for a job with `slow_start`, a wait without an interrupt check until the
/// transaction timer has fired, so that it fires before the job resets it,
/// every time.
pub(crate) fn after_start() {
    if !SLOW_START.swap(false, Relaxed) {
        return;
    }
    let start = Instant::now();
    // SAFETY: a sig_atomic_t of this process that the timer's handler sets;
    // a volatile read sees its last store.
    let fired = || unsafe { (&raw const pg_sys::TransactionTimeoutPending).read_volatile() != 0 };
    while !fired() {
        if start.elapsed() > Duration::from_secs(10) {
            error!("pg_argus test: the transaction timer did not fire");
        }
        std::hint::spin_loop();
    }
    let name = SLOW_START_JOB.with_borrow(Clone::clone);
    log!(
        "pg_argus test: run {} job {name}: the transaction timer fired",
        RUN.get()
    );
}

thread_local! {
    /// The run and the name of the job of `slow_start`, for its line.
    static RUN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static SLOW_START_JOB: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// Requests the shared memory. Called from `_PG_init`.
pub(crate) fn register() {
    pg_shmem_init!(REQUEST = Request::EMPTY);
    pg_shmem_init!(TIMES);
}

fn fixed(text: &str) -> [u8; NAME_BYTES] {
    let mut field = [0; NAME_BYTES];
    if text.len() >= NAME_BYTES || text.contains('\0') {
        error!("name too long or with a NUL: {text}");
    }
    for (slot, byte) in field.iter_mut().zip(text.bytes()) {
        *slot = byte;
    }
    field
}

fn name(field: &[u8; NAME_BYTES]) -> CString {
    let len = field
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(NAME_BYTES);
    CString::new(field.get(..len).unwrap_or_default()).unwrap_or_default()
}

/// Starts a run: puts the request in shared memory and starts the test
/// launcher. Returns the number of the run. A test creates it with
/// `CREATE FUNCTION collect(text, text, text, int, int, int, int) RETURNS int
/// LANGUAGE c STRICT AS 'pg_argus', 'pg_argus_test_collect_wrapper'`.
#[pg_extern(sql = false)]
fn pg_argus_test_collect(
    database: &str,
    role: &str,
    script: &str,
    connect_ms: i32,
    run_ms: i32,
    hold_ms: i32,
    txn_timeout_ms: i32,
) -> i32 {
    let mut request = Request::EMPTY;
    request.database = fixed(database);
    request.role = fixed(role);
    let millis = |value: i32| u32::try_from(value).unwrap_or(0);
    request.connect_ms = millis(connect_ms);
    request.run_ms = millis(run_ms);
    request.hold_ms = millis(hold_ms);
    request.txn_timeout_ms = millis(txn_timeout_ms);
    let Some(target) = request.script.get_mut(..script.len()) else {
        error!("script longer than {SCRIPT_BYTES} bytes");
    };
    target.copy_from_slice(script.as_bytes());
    request.script_len = u32::try_from(script.len()).unwrap_or(0);
    let run = locked::store(request);
    let times = TIMES.get();
    for cell in [
        &times.sigterm_at,
        &times.die_seen_at,
        &times.die_seen_row,
        &times.rows_after_die,
    ] {
        cell.store(0, Relaxed);
    }
    let started = BackgroundWorkerBuilder::new("pg_argus test launcher")
        .set_library("pg_argus")
        .set_function("pg_argus_test_collector_launcher_main")
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(None)
        .load_dynamic();
    if started.is_err() {
        error!("could not start the test launcher");
    }
    i32::try_from(run).unwrap_or(i32::MAX)
}

fn duration_ms(ms: u32) -> Duration {
    Duration::from_millis(u64::from(ms))
}

fn millis(duration: Duration) -> u128 {
    duration.as_millis()
}

/// The test launcher: registers one collector and ends it at a deadline.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_collector_launcher_main(_arg: pg_sys::Datum) {
    collector::prepare_signals();
    // SAFETY: once, in a worker with the database connection flag; no
    // database, as the launcher.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(std::ptr::null(), std::ptr::null(), 0);
    }
    // SAFETY: a plain read, written at the start of the process.
    let request = locked::launcher_takes(unsafe { pg_sys::MyProcPid });
    let run = request.run;
    let deadlines = Deadlines {
        connect: duration_ms(request.connect_ms),
        run: duration_ms(request.run_ms),
    };
    let mut worker = collector::worker(c"pg_argus_test_collector_main", pg_sys::Datum::from(0));
    let mut handle: *mut pg_sys::BackgroundWorkerHandle = std::ptr::null_mut();
    // SAFETY: `worker` is complete; the handle is allocated in the current
    // context, TopMemoryContext, which lasts as long as the process.
    let registered = unsafe {
        let caller = pg_sys::MemoryContextSwitchTo(pg_sys::TopMemoryContext);
        let registered = pg_sys::RegisterDynamicBackgroundWorker(&mut worker, &mut handle);
        pg_sys::MemoryContextSwitchTo(caller);
        registered
    };
    if !registered {
        log!("pg_argus test: run {run} no worker slot");
        log!("pg_argus test: run {run} launcher done");
        return;
    }
    let mut started: Option<Mono> = None;
    let mut terminated: Option<Mono> = None;
    // While a deadline's end is pending: what the postmaster, the collector
    // and this process wait in, each change once.
    let mut samples: Vec<String> = Vec::new();
    loop {
        let mut pid: pg_sys::pid_t = 0;
        // SAFETY: `handle` came from the registration above.
        let status = unsafe { pg_sys::GetBackgroundWorkerPid(handle, &mut pid) };
        let now = Mono::now();
        if status == pg_sys::BgwHandleStatus::BGWH_STARTED && started.is_none() {
            started = Some(now);
        }
        if status == pg_sys::BgwHandleStatus::BGWH_STOPPED
            || status == pg_sys::BgwHandleStatus::BGWH_POSTMASTER_DIED
        {
            match terminated {
                Some(at) => {
                    let total = now.saturating_since(at);
                    let raw = TIMES.get().sigterm_at.load(Relaxed);
                    let received = (raw != 0).then(|| Mono::from_nanos(raw));
                    let to_receipt = received.map_or(-1, |r| {
                        i128::try_from(millis(r.saturating_since(at))).unwrap_or(-1)
                    });
                    let to_exit = received.map_or(-1, |r| {
                        i128::try_from(millis(now.saturating_since(r))).unwrap_or(-1)
                    });
                    log!(
                        "pg_argus test: run {run} collector stopped {} ms after the deadline: SIGTERM received after {to_receipt} ms, exit {to_exit} ms after it",
                        millis(total)
                    );
                    if total > Duration::from_secs(1) {
                        log!(
                            "pg_argus test: run {run} waits after the deadline: {}",
                            samples.join("; ")
                        );
                    }
                }
                None => log!("pg_argus test: run {run} collector stopped"),
            }
            break;
        }
        let raw = locked::read().connected;
        let connected = (raw != 0).then(|| Mono::from_nanos(raw));
        let next = deadlines.next(started, connected);
        if terminated.is_none()
            && let Some((phase, at)) = next
            && now >= at
        {
            let (what, from) = match phase {
                Phase::Connect => ("connect", started),
                Phase::Run => ("run", connected),
            };
            let since = from.map_or(Duration::ZERO, |from| now.saturating_since(from));
            // SAFETY: `handle` came from the registration; the call only
            // marks the slot, and does nothing once the worker has ended.
            unsafe { pg_sys::TerminateBackgroundWorker(handle) };
            // After the call, and the line after it: the launcher's own log
            // write is not in the window that ends at the collector's exit.
            terminated = Some(Mono::now());
            log!(
                "pg_argus test: run {run} deadline {what} passed {} ms after the {}",
                millis(since),
                if phase == Phase::Connect {
                    "start"
                } else {
                    "connection"
                }
            );
        }
        if terminated.is_some() {
            // SAFETY: a plain read, written before any child starts.
            let postmaster = unsafe { pg_sys::PostmasterPid };
            // SAFETY: as above.
            let me = unsafe { pg_sys::MyProcPid };
            let now = format!(
                "{} | {} | {}",
                wait_of(postmaster),
                wait_of(pid),
                wait_of(me)
            );
            if samples.last() != Some(&now) {
                samples.push(now);
            }
        }
        let wait = match (terminated, next) {
            (None, Some((_, at))) => at.saturating_since(now),
            // Every 10 ms while the end of a deadline is pending.
            (Some(_), _) => Duration::from_millis(10),
            (None, None) => Duration::from_secs(1),
        };
        // The postmaster sets the latch when the collector starts or ends,
        // the collector when it connects.
        let wait = wait.clamp(Duration::from_millis(1), Duration::from_secs(1));
        latch_wait(Some(wait), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
    log!("pg_argus test: run {run} launcher done");
}

/// One job of the script.
struct TestJob {
    name: CString,
    query: CString,
    predicate: Option<CString>,
    query_timeout: Duration,
    lock_timeout: Duration,
    reads_settings: bool,
    flags: String,
}

impl TestJob {
    fn parse(line: &str) -> Option<TestJob> {
        let mut fields = line.splitn(7, '\t');
        let name = CString::new(fields.next()?).ok()?;
        let query_ms: u32 = fields.next()?.parse().ok()?;
        let lock_ms: u32 = fields.next()?.parse().ok()?;
        let reads_settings = fields.next()? == "1";
        let flags = fields.next()?.to_owned();
        let predicate = fields.next()?;
        let predicate = if predicate.is_empty() {
            None
        } else {
            Some(CString::new(predicate).ok()?)
        };
        Some(TestJob {
            name,
            query: CString::new(fields.next()?).ok()?,
            predicate,
            query_timeout: duration_ms(query_ms),
            lock_timeout: duration_ms(lock_ms),
            reads_settings,
            flags,
        })
    }

    fn spec(&self) -> JobSpec<'_> {
        JobSpec {
            name: &self.name,
            predicate: self.predicate.as_deref(),
            query: &self.query,
            query_timeout: self.query_timeout,
            lock_timeout: self.lock_timeout,
            reads_settings: self.reads_settings,
        }
    }

    fn flag(&self, name: &str) -> Option<&str> {
        self.flags.split(',').find_map(|flag| {
            let (key, value) = flag.split_once('=').unwrap_or((flag, ""));
            (key == name).then_some(value)
        })
    }
}

/// Keeps a few rows as text, the peak of the memory, and the time.
struct TestSink {
    run: u32,
    name: String,
    keep: u64,
    spin: Duration,
    cap: Option<u64>,
    mark: bool,
    rows: u64,
    peak: usize,
    values: Vec<String>,
    started: Instant,
    checks_before: u64,
}

impl TestSink {
    fn new(run: u32, job: &TestJob) -> TestSink {
        let number = |flag: &str| job.flag(flag).and_then(|value| value.parse::<u64>().ok());
        FAIL_AT_COMMIT.store(job.flag("fail6").is_some(), Relaxed);
        SLOW_START.store(job.flag("slow_start").is_some(), Relaxed);
        RUN.set(run);
        SINK_ROWS.store(0, Relaxed);
        SLOW_START_JOB.with_borrow_mut(|name| *name = job.name.to_string_lossy().into_owned());
        if job.flag("term_abort").is_some() {
            super::abort::arm();
        }
        TestSink {
            run,
            name: job.name.to_string_lossy().into_owned(),
            keep: number("keep").unwrap_or(3),
            spin: Duration::from_micros(number("spin").unwrap_or(0)),
            cap: number("cap"),
            mark: job.flag("mark").is_some(),
            rows: 0,
            peak: 0,
            values: Vec::new(),
            started: Instant::now(),
            checks_before: INTERRUPT_CHECKS.load(Relaxed),
        }
    }
}

/// Sets `transaction_timeout` for the rest of the session. Outside a
/// transaction the assign hook arms nothing, and every later transaction
/// start arms the timer of this value, as the server's value would.
fn session_transaction_timeout(ms: u32) {
    let Ok(value) = CString::new(format!("{ms}ms")) else {
        return;
    };
    // SAFETY: outside a transaction, after the connection; both strings are
    // NUL-terminated. An invalid value raises an ERROR.
    unsafe {
        pg_sys::SetConfigOption(
            c"transaction_timeout".as_ptr(),
            value.as_ptr(),
            pg_sys::GucContext::PGC_SUSET,
            pg_sys::GucSource::PGC_S_SESSION,
        );
    }
}

fn memory() -> usize {
    // SAFETY: TopMemoryContext exists in every process.
    unsafe { pg_sys::MemoryContextMemAllocated(pg_sys::TopMemoryContext, true) }
}

impl RowSink for TestSink {
    fn row(&mut self, values: &[Option<&[u8]>]) -> Flow {
        self.rows = self.rows.saturating_add(1);
        SINK_ROWS.store(self.rows, Relaxed);
        let times = TIMES.get();
        if times.die_seen_at.load(Relaxed) != 0 {
            times.rows_after_die.fetch_add(1, Relaxed);
        }
        if self.rows == 1 && self.mark {
            log!(
                "pg_argus test: run {} job {}: first row",
                self.run,
                self.name
            );
        }
        if self.rows % 100 == 1 {
            self.peak = self.peak.max(memory());
        }
        if self.rows <= self.keep {
            let row: Vec<String> = values
                .iter()
                .map(|value| {
                    value.map_or_else(
                        || "NULL".to_owned(),
                        |text| String::from_utf8_lossy(text).into_owned(),
                    )
                })
                .collect();
            self.values.push(row.join("|"));
        }
        let start = Instant::now();
        while start.elapsed() < self.spin {
            std::hint::spin_loop();
        }
        if self.cap == Some(self.rows) {
            Flow::Cap
        } else {
            Flow::Continue
        }
    }
}

fn sqlstate(code: i32) -> String {
    // SAFETY: unpack_sql_state writes into a static buffer and returns it;
    // it is copied before any other call.
    unsafe { CStr::from_ptr(pg_sys::unpack_sql_state(code)) }
        .to_string_lossy()
        .into_owned()
}

fn report(sink: &TestSink, outcome: Option<Outcome>) {
    let Some(outcome) = outcome else {
        log!("pg_argus test: run {} job {}: exit", sink.run, sink.name);
        return;
    };
    let kind = match outcome {
        Outcome::Ok { .. } => "ok".to_owned(),
        Outcome::Capped => "capped".to_owned(),
        Outcome::Denied => "denied".to_owned(),
        Outcome::Error { sqlstate: code } => format!("error {}", sqlstate(code)),
        Outcome::Timeout { sqlstate: code } => format!("timeout {}", sqlstate(code)),
    };
    let rows = match outcome {
        Outcome::Ok { rows } => rows,
        _ => sink.rows,
    };
    log!(
        "pg_argus test: run {} job {}: {kind} rows={rows} ms={} peak={} checks={} values={}",
        sink.run,
        sink.name,
        millis(sink.started.elapsed()),
        sink.peak,
        INTERRUPT_CHECKS
            .load(Relaxed)
            .wrapping_sub(sink.checks_before),
        sink.values.join(";")
    );
}

/// The times of the current run, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_collector_times() -> String {
    let t = TIMES.get();
    format!(
        "sigterm_at={}\ndie_seen_at={}\ndie_seen_row={}\nrows_after_die={}\n",
        t.sigterm_at.load(Relaxed),
        t.die_seen_at.load(Relaxed),
        t.die_seen_row.load(Relaxed),
        t.rows_after_die.load(Relaxed)
    )
}

/// Raises an ERROR before the commit of a job with `fail6`.
#[pg_guard]
unsafe extern "C-unwind" fn fail_at_commit(event: pg_sys::XactEvent::Type, _arg: *mut c_void) {
    if event == pg_sys::XactEvent::XACT_EVENT_PRE_COMMIT && FAIL_AT_COMMIT.swap(false, Relaxed) {
        error!("pg_argus test: commit fails");
    }
}

/// Waits `ms` before the connection, checking interrupts, as a collector
/// that hangs before it is connected.
fn hold(ms: u32) {
    let start = Instant::now();
    while start.elapsed() < duration_ms(ms) {
        latch_wait(Some(Duration::from_millis(100)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

/// The test collector.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_collector_main(_arg: pg_sys::Datum) {
    prepare_timed_signals();
    let request = locked::read();
    let run = request.run;
    // SAFETY: a plain read, written at the start of the process.
    log!("pg_argus test: run {run} collector pid {}", unsafe {
        pg_sys::MyProcPid
    });
    hold(request.hold_ms);
    collector::connect(&name(&request.database), &name(&request.role));
    locked::connected(Mono::now().as_nanos());
    // SAFETY: BackendPidGetProc returns null or the PGPROC of a live
    // process, whose latch is in shared memory.
    unsafe {
        let launcher = pg_sys::BackendPidGetProc(request.launcher);
        if !launcher.is_null() {
            pg_sys::SetLatch(&raw mut (*launcher).procLatch);
        }
    }
    log!("pg_argus test: run {run} connected");
    if request.txn_timeout_ms > 0 {
        session_transaction_timeout(request.txn_timeout_ms);
    }
    if collector::session_is_superuser() {
        log!("pg_argus test: run {run} superuser session role, no job runs");
        return;
    }
    let script = String::from_utf8_lossy(request.script()).into_owned();
    let Some(jobs) = script
        .lines()
        .map(TestJob::parse)
        .collect::<Option<Vec<TestJob>>>()
    else {
        error!("invalid script");
    };
    // SAFETY: a guarded function of the right signature, registered once
    // per process.
    unsafe { pg_sys::RegisterXactCallback(Some(fail_at_commit), std::ptr::null_mut()) };
    super::abort::register();
    collector::run_jobs(
        jobs.iter().map(|job| (job.spec(), TestSink::new(run, job))),
        |_, sink, outcome| report(sink, outcome),
    );
    log!("pg_argus test: run {run} done");
}
