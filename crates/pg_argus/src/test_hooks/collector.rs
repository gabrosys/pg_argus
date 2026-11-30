//! A test launcher and collector that run the job runner and the deadlines without
//! the segment of a real run, so that a test drives each job by a script line.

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
use crate::job::{Flow, JobSpec, Outcome, RowLimits, RowSink};
use crate::wait::latch_wait;

const NAME_BYTES: usize = 64;
const SCRIPT_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy)]
#[repr(C)]
struct Request {
    run: u32,
    database: [u8; NAME_BYTES],
    role: [u8; NAME_BYTES],
    connect_ms: u32,
    run_ms: u32,
    hold_ms: u32,
    txn_timeout_ms: u32,
    /// Seconds that the collector moves the wall clock by at the start of its
    /// hold, 0 for none.
    hold_shift: i64,
    script_len: u32,
    script: [u8; SCRIPT_BYTES],
    connected: u64,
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
        hold_shift: 0,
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

/// A run of the real collector over its segment, from a query file.
#[derive(Clone, Copy)]
#[repr(C)]
struct WireRequest {
    run: u32,
    database: [u8; NAME_BYTES],
    role: [u8; NAME_BYTES],
    max_rows: u64,
    max_bytes: u64,
    max_label: u64,
    query_ms: u32,
    run_budget_ms: u32,
    application_name: [u8; NAME_BYTES],
    exit_before_attach: u32,
    yaml_len: u32,
    yaml: [u8; SCRIPT_BYTES],
}

impl WireRequest {
    const EMPTY: WireRequest = WireRequest {
        run: 0,
        database: [0; NAME_BYTES],
        role: [0; NAME_BYTES],
        max_rows: 0,
        max_bytes: 0,
        max_label: 0,
        query_ms: 0,
        run_budget_ms: 0,
        application_name: [0; NAME_BYTES],
        exit_before_attach: 0,
        yaml_len: 0,
        yaml: [0; SCRIPT_BYTES],
    };
}

// SAFETY: plain integers and byte arrays, no pointer.
unsafe impl PGRXSharedMemory for WireRequest {}

// SAFETY: the name is used by no other shared memory of the library.
static WIRE: PgLwLock<WireRequest> = unsafe { PgLwLock::new(c"pg_argus_test_wire") };

/// Every hold of the lock of [`REQUEST`]: none allocates, formats, logs or
/// panics.
mod locked {
    #![deny(
        clippy::disallowed_methods,
        clippy::disallowed_macros,
        clippy::disallowed_types
    )]

    use super::{REQUEST, Request, WIRE, WireRequest};

    pub(super) fn store(mut request: Request) -> u32 {
        let mut shared = REQUEST.exclusive();
        request.run = shared.run.wrapping_add(1);
        *shared = request;
        request.run
    }

    pub(super) fn launcher_takes(pid: i32) -> Request {
        let mut shared = REQUEST.exclusive();
        shared.launcher = pid;
        *shared
    }

    pub(super) fn read() -> Request {
        *REQUEST.share()
    }

    pub(super) fn connected(nanos: u64) {
        REQUEST.exclusive().connected = nanos;
    }

    pub(super) fn wire_store(mut request: WireRequest) -> u32 {
        let mut shared = WIRE.exclusive();
        request.run = shared.run.wrapping_add(1);
        *shared = request;
        request.run
    }

    pub(super) fn wire_read() -> WireRequest {
        *WIRE.share()
    }
}

/// On CLOCK_MONOTONIC as `Mono`, so that the test can read them without the lock.
#[derive(Debug, Default)]
struct Times {
    sigterm_at: AtomicU64,
    die_seen_at: AtomicU64,
    die_seen_row: AtomicU64,
    rows_after_die: AtomicU64,
    /// When the real collector ended itself before attaching its queue.
    exit_at: AtomicU64,
    /// When the test launcher saw the collector start, 0 before.
    started_at: AtomicU64,
    /// When the collector moved the wall clock, 0 before.
    shifted_at: AtomicU64,
    /// The bits of the `i64` seconds of the next request's `hold_shift`.
    hold_shift: AtomicU64,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Times {}

// SAFETY: no other structure of the server has this name.
static TIMES: PgAtomic<Times> = unsafe { PgAtomic::new(c"pg_argus test collector times") };

/// Async-signal-safe: the SIGTERM handler calls it.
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

fn prepare_timed_signals() {
    // SAFETY: first in the worker's main function, signals still blocked;
    // the handler only stores an atomic and calls `die`.
    unsafe {
        pg_sys::pqsignal_be(crate::signals::SIGTERM, Some(timed_die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

fn wait_of(pid: i32) -> String {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().next().map(str::to_owned))
        .unwrap_or_else(|| "gone".to_owned());
    let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
    format!("{pid} {state} {wchan}")
}

static INTERRUPT_CHECKS: AtomicU64 = AtomicU64::new(0);

static SINK_ROWS: AtomicU64 = AtomicU64::new(0);

/// Before the check itself, which raises the FATAL of a pending SIGTERM: no row
/// callback runs after it, so the first check that sees it is recorded here.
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

static FAIL_AT_COMMIT: AtomicBool = AtomicBool::new(false);

static SLOW_START: AtomicBool = AtomicBool::new(false);

static COLLIDE: AtomicBool = AtomicBool::new(false);

static BARRIER: AtomicBool = AtomicBool::new(false);

/// For `slow_start`: no interrupt check until the transaction timer has fired,
/// so that it fires before the job resets it, every time.
pub(crate) fn after_start() {
    if BARRIER.swap(false, Relaxed) {
        let name = SLOW_START_JOB.with_borrow(Clone::clone);
        log!(
            "pg_argus test: run {} job {name}: barrier pending {}",
            RUN.get(),
            crate::signals::barrier_pending()
        );
    }
    if COLLIDE.swap(false, Relaxed) {
        collide();
    }
    if !SLOW_START.swap(false, Relaxed) {
        return;
    }
    let start = Instant::now();
    // SAFETY: a sig_atomic_t of this process that the timer's handler sets;
    // a volatile read sees its last store.
    let fired = || unsafe { (&raw const pg_sys::TransactionTimeoutPending).read_volatile() != 0 };
    while !fired() {
        // A hang guard, as long as that of the tests: a loaded machine can hold
        // the timer's signal for seconds.
        if start.elapsed() > Duration::from_secs(600) {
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

/// For `collide`: the job's statement cancel and a barrier pending at one
/// interrupt check (`super::meet_barrier`); the check raises the cancel.
fn collide() {
    let run = RUN.get();
    let name = SLOW_START_JOB.with_borrow(Clone::clone);
    super::meet_barrier(
        || log!("pg_argus test: run {run} job {name}: interrupts held"),
        |met| log!("pg_argus test: run {run} job {name}: barrier pending {met}"),
    );
    pgrx::check_for_interrupts();
}

thread_local! {
    static RUN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static SLOW_START_JOB: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

pub(crate) fn register() {
    pg_shmem_init!(REQUEST = Request::EMPTY);
    pg_shmem_init!(WIRE = WireRequest::EMPTY);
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
    request.hold_shift = TIMES.get().hold_shift.swap(0, Relaxed).cast_signed();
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
        &times.started_at,
        &times.shifted_at,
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
            TIMES.get().started_at.store(now.as_nanos(), Relaxed);
            if request.hold_shift != 0 {
                // The start is taken: a deadline of the wall clock would move
                // with the shift, one of `Mono` does not.
                wait_for_times("the clock shift", |times| &times.shifted_at);
            }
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
            limits: RowLimits::NONE,
        }
    }

    fn flag(&self, name: &str) -> Option<&str> {
        self.flags.split(',').find_map(|flag| {
            let (key, value) = flag.split_once('=').unwrap_or((flag, ""));
            (key == name).then_some(value)
        })
    }
}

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
        COLLIDE.store(job.flag("collide").is_some(), Relaxed);
        BARRIER.store(job.flag("barrier").is_some(), Relaxed);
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

/// Outside a transaction the assign hook arms nothing, and every later transaction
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
    fn typed(&self) -> bool {
        false
    }

    fn row(&mut self, values: &[argus_core::value::Value<'_>]) -> Flow {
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
                .map(|value| match value {
                    argus_core::value::Value::Text(text) => (*text).to_owned(),
                    _ => "NULL".to_owned(),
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

#[pg_guard]
unsafe extern "C-unwind" fn fail_at_commit(event: pg_sys::XactEvent::Type, _arg: *mut c_void) {
    if event == pg_sys::XactEvent::XACT_EVENT_PRE_COMMIT && FAIL_AT_COMMIT.swap(false, Relaxed) {
        error!("pg_argus test: commit fails");
    }
}

/// Writes `seconds` to the clock file of `tests/clockshim.c`, in place: a
/// truncated file would make the shim's mapping fault.
fn shift_clock(seconds: i64) {
    use std::os::unix::fs::FileExt as _;
    let Some(path) = std::env::var_os("PG_ARGUS_TEST_CLOCK_FILE") else {
        error!("pg_argus test: no clock file");
    };
    let written = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .and_then(|file| file.write_all_at(&seconds.to_ne_bytes(), 0));
    if let Err(failure) = written {
        error!("pg_argus test: the clock file: {failure}");
    }
}

/// Sets the wall clock of the server `seconds` away from the system's, at once:
/// a query of a job that calls it moves the clock after the job's timers are set.
#[pg_extern(sql = false)]
fn pg_argus_test_shift_clock(seconds: i64) -> bool {
    shift_clock(seconds);
    true
}

/// Sets the wall clock `seconds` away when the collector of the next request
/// starts its hold, after the test launcher has taken the start and before it
/// looks at its deadlines again.
#[pg_extern(sql = false)]
fn pg_argus_test_shift_clock_at_hold(seconds: i64) -> bool {
    TIMES
        .get()
        .hold_shift
        .store(seconds.cast_unsigned(), Relaxed);
    true
}

/// Waits until the time that `cell` gives is set; a hang guard as long as that
/// of the tests ends a wait for an event that never comes.
fn wait_for_times(what: &str, cell: impl Fn(&Times) -> &AtomicU64) {
    let start = Instant::now();
    while cell(TIMES.get()).load(Relaxed) == 0 {
        if start.elapsed() > Duration::from_secs(600) {
            error!("pg_argus test: no {what}");
        }
        latch_wait(Some(Duration::from_millis(10)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

/// As a collector that hangs before it is connected.
fn hold(request: &Request) {
    if request.hold_ms > 0 && request.hold_shift != 0 {
        wait_for_times("start seen by the launcher", |times| &times.started_at);
        shift_clock(request.hold_shift);
        TIMES.get().shifted_at.store(monotonic_ns(), Relaxed);
        log!("pg_argus test: run {} clock shifted", request.run);
    }
    let ms = request.hold_ms;
    let start = Instant::now();
    while start.elapsed() < duration_ms(ms) {
        latch_wait(Some(Duration::from_millis(100)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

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
    hold(&request);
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

/// As a collector that dies before it attaches to its queue.
pub(crate) fn before_attach() {
    if locked::wire_read().exit_before_attach != 0 {
        TIMES.get().exit_at.store(monotonic_ns(), Relaxed);
        log!("pg_argus test: collector exits before attaching its queue");
        // SAFETY: outside a transaction, from the worker's main thread.
        unsafe { pg_sys::proc_exit(1) };
    }
}

/// Holds each end marker while `../pg_argus_test_hold_end_<database>` exists
/// beside the data directory, and writes `../pg_argus_test_at_end_<database>`
/// first, so that a test knows that the result is in the queue without its end.
pub(crate) fn before_end(database: &str) {
    let gate = format!("../pg_argus_test_hold_end_{database}");
    if !std::path::Path::new(&gate).exists() {
        return;
    }
    let _ = std::fs::write(format!("../pg_argus_test_at_end_{database}"), b"");
    while std::path::Path::new(&gate).exists() {
        latch_wait(Some(Duration::from_millis(10)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

pub(crate) fn label_rejected_raw() {
    log!("pg_argus test: label rejected before detoast");
}

#[pg_extern(sql = false)]
#[expect(clippy::too_many_arguments, reason = "one SQL function per test run")]
fn pg_argus_test_wire(
    database: &str,
    role: &str,
    yaml: &str,
    max_rows: i64,
    max_bytes: i64,
    max_label: i64,
    query_ms: i32,
    run_budget_ms: i32,
    application_name: &str,
    exit_before_attach: bool,
) -> i32 {
    let mut request = WireRequest::EMPTY;
    request.database = fixed(database);
    request.role = fixed(role);
    let count = |value: i64| u64::try_from(value).unwrap_or(0);
    request.max_rows = count(max_rows);
    request.max_bytes = count(max_bytes);
    request.max_label = count(max_label);
    request.query_ms = u32::try_from(query_ms).unwrap_or(0);
    request.run_budget_ms = u32::try_from(run_budget_ms).unwrap_or(0);
    request.application_name = fixed(application_name);
    request.exit_before_attach = u32::from(exit_before_attach);
    let Some(target) = request.yaml.get_mut(..yaml.len()) else {
        error!("query file longer than {SCRIPT_BYTES} bytes");
    };
    target.copy_from_slice(yaml.as_bytes());
    request.yaml_len = u32::try_from(yaml.len()).unwrap_or(0);
    let run = locked::wire_store(request);
    TIMES.get().exit_at.store(0, Relaxed);
    let started = BackgroundWorkerBuilder::new("pg_argus test wire launcher")
        .set_library("pg_argus")
        .set_function("pg_argus_test_wire_launcher_main")
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(None)
        .load_dynamic();
    if started.is_err() {
        error!("could not start the test wire launcher");
    }
    i32::try_from(run).unwrap_or(i32::MAX)
}

fn wire_def(request: &WireRequest) -> argus_core::wire::RunDef {
    use argus_core::definition::{CompileOptions, compile, parse_file};
    let len = usize::try_from(request.yaml_len).unwrap_or(0);
    let yaml = request.yaml.get(..len).unwrap_or_default();
    let file = parse_file(yaml).unwrap_or_else(|e| error!("invalid query file: {e}"));
    let options = CompileOptions {
        prefix: "t".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    };
    let jobs = file
        .queries
        .iter()
        .map(|(key, query)| argus_core::wire::JobDef {
            name: key.clone(),
            sql: query.sql.to_string(),
            predicate: query.predicate.to_string(),
            reads_settings: false,
            query: compile(key, query, &options).unwrap_or_else(|e| error!("{key}: {e}")),
        })
        .collect();
    argus_core::wire::RunDef {
        database: name(&request.database).to_string_lossy().into_owned(),
        role: name(&request.role).to_string_lossy().into_owned(),
        application_name: name(&request.application_name)
            .to_string_lossy()
            .into_owned(),
        limits: argus_core::wire::RunLimits {
            query_timeout: duration_ms(request.query_ms),
            lock_timeout: Duration::from_secs(1),
            run_budget: duration_ms(request.run_budget_ms),
            max_rows: request.max_rows,
            max_bytes: request.max_bytes,
            max_series: 10_000,
            max_label_len: request.max_label,
        },
        jobs,
    }
}

fn wire_outcome(outcome: argus_core::wire::Outcome) -> String {
    use argus_core::wire::{Outcome, SkipReason};
    match outcome {
        Outcome::Ok => "ok".to_owned(),
        Outcome::Error { sqlstate: 0 } => "error".to_owned(),
        Outcome::Error { sqlstate: code } => format!("error {}", sqlstate(code)),
        Outcome::Timeout { sqlstate: code } => format!("timeout {}", sqlstate(code)),
        Outcome::Capped => "capped".to_owned(),
        Outcome::Denied => "denied".to_owned(),
        Outcome::Skipped(SkipReason::RunBudget) => "skipped run_budget".to_owned(),
        Outcome::Skipped(SkipReason::Superuser) => "skipped superuser".to_owned(),
    }
}

fn hex(text: &str) -> String {
    text.bytes().map(|byte| format!("{byte:02x}")).collect()
}

#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_wire_launcher_main(_arg: pg_sys::Datum) {
    use crate::runs::{Poll, Run};
    collector::prepare_signals();
    // SAFETY: once, in a worker with the database connection flag; no
    // database, as the launcher.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(std::ptr::null(), std::ptr::null(), 0);
    }
    let request = locked::wire_read();
    let run_number = request.run;
    let def = wire_def(&request);
    let prefix = format!("pg_argus test: wire {run_number}");
    let Some(mut run) = Run::create(&def) else {
        log!("{prefix} no segment");
        log!("{prefix} launcher done");
        return;
    };
    if !run.start(c"pg_argus_collector_main") {
        log!("{prefix} no worker slot");
        run.close();
        log!("{prefix} launcher done");
        return;
    }
    let started = Instant::now();
    let mut connected = false;
    let mut pending: u64 = 0;
    let mut longest = Duration::ZERO;
    let mut results = Vec::new();
    loop {
        let before = Instant::now();
        let poll = run.poll();
        longest = longest.max(before.elapsed());
        match poll {
            Poll::Done(missing) => {
                results.extend(missing);
                results.sort_by_key(|r| r.job);
                break;
            }
            Poll::Result(result) => {
                results.push(result);
                continue;
            }
            Poll::Pending => pending = pending.saturating_add(1),
        }
        if !connected && run.connected().is_some() {
            connected = true;
            log!("{prefix} connected");
        }
        if started.elapsed() > Duration::from_secs(90) {
            run.terminate();
        }
        if started.elapsed() > Duration::from_secs(100) {
            log!("{prefix} gave up");
            results.clear();
            break;
        }
        latch_wait(Some(Duration::from_millis(100)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
    let done = Mono::now();
    let exit_at = TIMES.get().exit_at.load(Relaxed);
    if exit_at != 0 {
        log!(
            "{prefix} detached {} ms after the exit",
            millis(done.saturating_since(Mono::from_nanos(exit_at)))
        );
    }
    let (results_seen, ends_seen) = run.received();
    log!(
        "{prefix} received results={results_seen} ends={ends_seen} pending_polls={pending} longest_poll_ms={}",
        millis(longest)
    );
    for result in &results {
        let name = usize::try_from(result.job)
            .ok()
            .and_then(|job| def.jobs.get(job))
            .map_or("?", |job| job.name.as_str());
        let labels: Vec<String> = result
            .result
            .series
            .iter()
            .map(|series| series.labels.iter().map(hex).collect::<Vec<_>>().join(","))
            .collect();
        let d = &result.result.dropped;
        log!(
            "{prefix} job {name}: {} series={} labels={} dropped={},{},{},{} capped={} replaced={}",
            wire_outcome(result.outcome),
            result.result.series.len(),
            labels.join(";"),
            d.label,
            d.label_too_long,
            d.conversion,
            d.duplicate,
            result.result.capped_series.map_or(-1, i128::from),
            result.text_replaced
        );
    }
    run.close();
    log!("{prefix} launcher done");
}
