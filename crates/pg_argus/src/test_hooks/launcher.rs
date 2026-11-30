//! Hooks of the launcher for the server tests. `skip_acl` and `keep_timeouts` act
//! when a launcher starts: a test sets them and then restarts the launcher.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::clock::Mono;
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::launcher::{Catalogs, Failure, Launcher};
use crate::segment::Purpose;
use crate::shmem;
use crate::wait::latch_wait;

/// Each field is written by one side.
#[derive(Debug, Default)]
pub(crate) struct Control {
    nocheck: AtomicBool,
    round_ms: AtomicU64,
    tick_ms: AtomicU64,
    cold: AtomicBool,
    round_timer: AtomicBool,
    probes: AtomicU64,
    inner_start: AtomicBool,
    inner_hold: AtomicBool,
    die: AtomicU32,
    gap_reset: AtomicU64,
    fail_rounds: AtomicU64,
    term_on_abort: AtomicBool,
    scan_hold: AtomicBool,
    scans_held: AtomicU64,
    conflicts: AtomicU64,
    skip_acl: AtomicBool,
    keep_timeouts: AtomicBool,
    hold_start: AtomicBool,
    hold_rounds: AtomicBool,
    hold_exports: AtomicBool,
    pass_rounds: AtomicU64,
    rounds_held: AtomicU64,
    starts: AtomicU32,
    pid: AtomicI32,
    epoch: AtomicU64,
    timeouts_zero: AtomicBool,
    rounds_started: AtomicU64,
    rounds_ok: AtomicU64,
    rounds_failed: AtomicU64,
    rounds_timed_out: AtomicU64,
    last_code: AtomicU64,
    last_ok_round: AtomicU64,
    acl_ready: AtomicBool,
    databases: AtomicU64,
    role_exists: AtomicBool,
    role_super: AtomicBool,
    role_super_privileges: AtomicBool,
    role_monitor: AtomicBool,
    reloads: AtomicU64,
    reload_at: AtomicU64,
    reload_round: AtomicU64,
    sighups: AtomicU64,
    round_interval_ms: AtomicU64,
    spawn_at: AtomicU64,
    exit_at: AtomicU64,
    acl_calls: AtomicU64,
    probes_done: AtomicU64,
    probe_end: AtomicU64,
    inner_active: AtomicBool,
    inner_end: AtomicU64,
    max_gap_us: AtomicU64,
    log_since_check: AtomicU64,
    round_start: AtomicU64,
    round_end: AtomicU64,
    log_in_round: AtomicU64,
    round_faults: AtomicU64,
    max_round_less_log_us: AtomicU64,
    max_round_log_us: AtomicU64,
    max_round_faults: AtomicU64,
    max_gap_less_log_us: AtomicU64,
    gap_reset_seen: AtomicU64,
    last_check: AtomicU64,
    checks: AtomicU64,
    checks_at_busy: AtomicU64,
    waiting: AtomicBool,
    encoded: AtomicU64,
    fail_run_segments: AtomicU64,
    fail_request_segments: AtomicU64,
    hold_reads: AtomicBool,
    dsm_burst: AtomicU64,
    dsm_bursts: AtomicU64,
    dsm_growth: AtomicU64,
    queue_at_check: AtomicU64,
    busy_ms: AtomicU64,
    busy_done: AtomicU64,
    max_gap_queue_us: AtomicU64,
    round_queue: AtomicU64,
    max_round_queue_us: AtomicU64,
    collide: AtomicBool,
    colliding: AtomicBool,
    collisions: AtomicU64,
    collided_with_barrier: AtomicBool,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Control {}

// SAFETY: no other structure of the server has this name.
static CONTROL: PgAtomic<Control> = unsafe { PgAtomic::new(c"pg_argus test launcher") };

fn control() -> &'static Control {
    CONTROL.get()
}

pub(crate) fn init() {
    pg_shmem_init!(CONTROL);
}

pub(crate) fn skip_acl() -> bool {
    control().skip_acl.load(SeqCst)
}

pub(crate) fn keep_timeouts() -> bool {
    control().keep_timeouts.load(SeqCst)
}

pub(crate) fn checks_interrupts() -> bool {
    !control().nocheck.load(SeqCst)
}

/// A round that is due while `hold_rounds` is set is skipped and counted, so that a
/// test knows when no round runs and none can start; `pass_rounds` lets that many
/// run through the hold.
pub(crate) fn rounds_run() -> bool {
    let c = control();
    if c.hold_rounds.load(SeqCst)
        && c.pass_rounds
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_err()
    {
        c.rounds_held.fetch_add(1, SeqCst);
        return false;
    }
    checks_interrupts()
}

/// A metric export that is due while `hold_exports` is set does not start: its
/// tick passes, so the first export after the release has its whole deadline.
pub(crate) fn exports_start() -> bool {
    !control().hold_exports.load(SeqCst)
}

pub(crate) fn pending() -> bool {
    let c = control();
    checks_interrupts()
        && (c.probes.load(SeqCst) > c.probes_done.load(SeqCst)
            || c.die.load(SeqCst) != 0
            || c.inner_start.load(SeqCst))
}

pub(crate) fn plan_interval() -> Option<Duration> {
    match control().round_ms.load(SeqCst) {
        0 => None,
        ms => Some(Duration::from_millis(ms)),
    }
}

/// The interval that the launcher scheduled its next round with.
pub(crate) fn round_scheduled(interval: Duration) {
    control().round_interval_ms.store(
        u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
        SeqCst,
    );
}

/// Longer than any test waits, so that only a test about the round timer, which
/// sets `round_timer`, meets it: a loaded runner could otherwise end any round by
/// its timer and add a failed round to the counts and the log lines that a test
/// asserts.
const NO_ROUND_TIMER: Duration = Duration::from_secs(3600);

pub(crate) fn round_timeout(timeout: Duration) -> Duration {
    if control().round_timer.load(SeqCst) {
        timeout
    } else {
        NO_ROUND_TIMER
    }
}

pub(crate) fn tick(timeout: Duration) -> Duration {
    match control().tick_ms.load(SeqCst) {
        0 => timeout,
        ms => timeout.min(Duration::from_millis(ms)),
    }
}

fn setting_is_zero(name: &std::ffi::CStr) -> bool {
    // SAFETY: a setting of every supported major; the result points to the
    // value, which stays valid until the next change of the setting.
    unsafe {
        let value = pg_sys::GetConfigOption(name.as_ptr(), false, false);
        !value.is_null() && std::ffi::CStr::from_ptr(value).to_bytes() == b"0"
    }
}

fn record_timeouts() {
    let zero = [
        c"statement_timeout",
        c"lock_timeout",
        c"idle_in_transaction_session_timeout",
        c"transaction_timeout",
    ]
    .into_iter()
    .all(setting_is_zero);
    control().timeouts_zero.store(zero, SeqCst);
}

static SIGTERM_AT: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" fn timed_die(signal: std::ffi::c_int) {
    super::record_time(&SIGTERM_AT);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::die(signal) }
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" fn timed_die(
    signal: std::ffi::c_int,
    info: *const pg_sys::pg_signal_info,
) {
    super::record_time(&SIGTERM_AT);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::die(signal, info) }
}

/// Records the time before `die`, so that a stop test can time the launcher from
/// its receipt of the signal to its exit.
pub(crate) fn sigterm_handler() -> pg_sys::pqsigfunc {
    Some(timed_die)
}

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" fn counted_reload(signal: std::ffi::c_int) {
    control().sighups.fetch_add(1, SeqCst);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::on_config_reload(signal) }
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" fn counted_reload(
    signal: std::ffi::c_int,
    info: *const pg_sys::pg_signal_info,
) {
    control().sighups.fetch_add(1, SeqCst);
    // SAFETY: PostgreSQL's handler, with the arguments of this one.
    unsafe { crate::signals::on_config_reload(signal, info) }
}

/// Counts each SIGHUP as it arrives, before its handler sets the latch, so that a
/// test knows that a signal came while the launcher waited inside PostgreSQL.
pub(crate) fn sighup_handler() -> pg_sys::pqsigfunc {
    Some(counted_reload)
}

/// From the exit callbacks: `die` ends the launcher by FATAL, so no code of its
/// loop sees the signal. The time of the exit is a lower bound of the postmaster's
/// reap, from which the restart delay counts.
#[pg_guard]
unsafe extern "C-unwind" fn exiting(_code: std::ffi::c_int, _arg: pg_sys::Datum) {
    control().exit_at.store(Mono::now().as_nanos(), SeqCst);
    if let Some(at) = super::time_of_day(SIGTERM_AT.load(SeqCst)) {
        log!("pg_argus test: launcher SIGTERM at {at}");
    }
}

/// So that a test sees the state between the old launcher's exit and the new one's
/// start; the latch is not published yet, so the wait polls the flag every 100 ms.
pub(crate) fn hold_start() {
    control().spawn_at.store(Mono::now().as_nanos(), SeqCst);
    while control().hold_start.load(SeqCst) {
        latch_wait(Some(Duration::from_millis(100)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

pub(crate) fn started(epoch: u64) {
    // SAFETY: on the launcher's only thread, outside shmem_exit; the
    // callback is guarded and has the type of pg_on_exit_callback.
    unsafe { pg_sys::before_shmem_exit(Some(exiting), pg_sys::Datum::from(0)) };
    let c = control();
    record_timeouts();
    c.epoch.store(epoch, SeqCst);
    // SAFETY: set at process start, by its single thread.
    c.pid.store(unsafe { pg_sys::MyProcPid }, SeqCst);
    c.acl_ready.store(false, SeqCst);
    c.acl_calls.store(0, SeqCst);
    super::abort::register();
    c.starts.fetch_add(1, SeqCst);
    log!("pg_argus test: launcher started with epoch {epoch}");
}

pub(crate) fn reloaded() {
    record_timeouts();
    let c = control();
    c.reload_at.store(Mono::now().as_nanos(), SeqCst);
    c.reload_round.store(c.rounds_started.load(SeqCst), SeqCst);
    c.reloads.fetch_add(1, SeqCst);
}

pub(crate) fn logged(took: Duration) {
    let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
    let c = control();
    c.log_since_check.fetch_add(us, SeqCst);
    c.log_in_round.fetch_add(us, SeqCst);
}

fn major_faults() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the command name, which ends with the last ')',
    // start at field 3.
    stat.rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().nth(9)?.parse().ok())
        .unwrap_or(0)
}

/// The time that a process spent runnable but not running, in microseconds: the
/// second field of `schedstat` (Documentation/scheduler/sched-stats.rst). The
/// scheduler's delay is no work of the launcher, so the gaps and rounds leave it out.
fn run_queue_us(pid: &str) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/schedstat"))
        .ok()
        .and_then(|stat| stat.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map_or(0, |ns| ns / 1000)
}

pub(crate) fn acl_called() {
    control().acl_calls.fetch_add(1, SeqCst);
}

pub(crate) fn in_round() {
    let c = control();
    c.round_start.store(Mono::now().as_nanos(), SeqCst);
    c.log_in_round.store(0, SeqCst);
    c.round_faults.store(major_faults(), SeqCst);
    c.round_queue.store(run_queue_us("self"), SeqCst);
    c.rounds_started.fetch_add(1, SeqCst);
    // The round that takes the arm fails, so its abort is the one that gets the
    // signal.
    let term = c.term_on_abort.swap(false, SeqCst);
    if term {
        super::abort::arm();
    }
    let left = c.fail_rounds.load(SeqCst);
    if term || left > 0 {
        c.fail_rounds.store(left.saturating_sub(1), SeqCst);
        ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_argus test launcher: round fails as asked"
        );
    }
    if c.collide.swap(false, SeqCst) {
        collide();
    }
    if c.cold.load(SeqCst) {
        // Only the catalog caches of pg_authid: the role lookup goes to the
        // index, and the relation caches stay as in production.
        // SAFETY: in the round's transaction, as a cache invalidation is.
        unsafe { pg_sys::CatalogCacheFlushCatalog(pg_sys::AuthIdRelationId) };
    }
}

/// The round timer's cancel and a barrier pending at one interrupt check
/// (`super::meet_barrier`), as the timer's handler would set the flags.
fn collide() {
    let c = control();
    super::meet_barrier(
        || c.colliding.store(true, SeqCst),
        |met| c.collided_with_barrier.store(met, SeqCst),
    );
    c.collisions.fetch_add(1, SeqCst);
    c.colliding.store(false, SeqCst);
    pgrx::check_for_interrupts();
}

/// Holds the scan's snapshot and buffer pin while it checks interrupts, until the
/// test clears `scan_hold`, so that a recovery conflict can cancel the scan.
pub(crate) fn in_scan() {
    let c = control();
    if !c.scan_hold.load(SeqCst) {
        return;
    }
    c.scans_held.fetch_add(1, SeqCst);
    while c.scan_hold.load(SeqCst) {
        latch_wait(Some(Duration::from_millis(5)), pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}

pub(crate) fn round_ended(launcher: &Launcher, result: &Result<Catalogs, Failure>) {
    let c = control();
    // The round's time less its log writes, which a stalled disk holds and
    // no timer bounds (3.1), and less its run-queue wait; its condition line
    // is written in the round.
    let took = Mono::now()
        .as_nanos()
        .saturating_sub(c.round_start.load(SeqCst))
        / 1000;
    c.round_end.store(Mono::now().as_nanos(), SeqCst);
    let log = c.log_in_round.load(SeqCst);
    let queue = run_queue_us("self").saturating_sub(c.round_queue.load(SeqCst));
    let less = took.saturating_sub(log).saturating_sub(queue);
    if c.max_round_less_log_us.fetch_max(less, SeqCst) < less {
        c.max_round_log_us.store(log, SeqCst);
        c.max_round_queue_us.store(queue, SeqCst);
        c.max_round_faults.store(
            major_faults().saturating_sub(c.round_faults.load(SeqCst)),
            SeqCst,
        );
    }
    match result {
        Ok(catalogs) => {
            c.acl_ready.store(true, SeqCst);
            let usable = catalogs
                .databases
                .iter()
                .filter(|d| d.connectable && !d.template)
                .count();
            c.databases
                .store(u64::try_from(usable).unwrap_or(u64::MAX), SeqCst);
            let role = catalogs.role.unwrap_or_default();
            c.role_exists.store(catalogs.role.is_some(), SeqCst);
            c.role_super.store(role.superuser, SeqCst);
            c.role_super_privileges
                .store(role.superuser_privileges, SeqCst);
            c.role_monitor.store(role.monitor, SeqCst);
            c.last_ok_round.store(c.rounds_started.load(SeqCst), SeqCst);
            c.rounds_ok.fetch_add(1, SeqCst);
        }
        Err(failure) => {
            c.last_code.store(failure.code as u64, SeqCst);
            if failure.message.contains("conflict with recovery") {
                c.conflicts.fetch_add(1, SeqCst);
            }
            if failure.is_timeout() {
                c.rounds_timed_out.fetch_add(1, SeqCst);
            }
            c.rounds_failed.fetch_add(1, SeqCst);
        }
    }
    debug_assert!(result.is_err() || launcher.last().is_some());
}

/// An interrupt check of the launcher: the gap since the one before, less its log
/// writes, which a stalled disk holds and no timer bounds (3.1), and less its
/// run-queue wait.
pub(crate) fn checked() {
    let c = control();
    c.checks.fetch_add(1, SeqCst);
    let now = Mono::now().as_nanos();
    let reset = c.gap_reset.load(SeqCst);
    let last = c.last_check.swap(now, SeqCst);
    let logged = c.log_since_check.swap(0, SeqCst);
    let queue = run_queue_us("self");
    let queued = queue.saturating_sub(c.queue_at_check.swap(queue, SeqCst));
    if c.gap_reset_seen.swap(reset, SeqCst) != reset {
        c.max_gap_us.store(0, SeqCst);
        c.max_gap_less_log_us.store(0, SeqCst);
        c.max_gap_queue_us.store(0, SeqCst);
        c.max_round_queue_us.store(0, SeqCst);
        c.max_round_less_log_us.store(0, SeqCst);
        c.max_round_log_us.store(0, SeqCst);
        c.max_round_faults.store(0, SeqCst);
    } else if last != 0 {
        let gap = now.saturating_sub(last) / 1000;
        c.max_gap_us.fetch_max(gap, SeqCst);
        c.max_gap_less_log_us
            .fetch_max(gap.saturating_sub(logged).saturating_sub(queued), SeqCst);
        c.max_gap_queue_us.fetch_max(queued, SeqCst);
    }
}

/// A latch wait, or a round, whose lock wait checks interrupts at every latch wake
/// under the round timer (3.2): its time is no gap. `round_ended` bounds the round.
pub(crate) fn wait_begins() {
    control().waiting.store(true, SeqCst);
}

pub(crate) fn wait_ends() {
    let c = control();
    c.last_check.store(Mono::now().as_nanos(), SeqCst);
    c.log_since_check.store(0, SeqCst);
    c.queue_at_check.store(run_queue_us("self"), SeqCst);
    c.waiting.store(false, SeqCst);
}

pub(crate) fn request_encoded() {
    control().encoded.fetch_add(1, SeqCst);
}

/// The gap open now, with and without its log writes and run-queue wait; read by
/// another process, so from the launcher's `schedstat`.
fn open_gap(c: &Control) -> (u64, u64) {
    if c.waiting.load(SeqCst) {
        return (0, 0);
    }
    let open = Mono::now()
        .as_nanos()
        .saturating_sub(c.last_check.load(SeqCst))
        / 1000;
    let queued =
        run_queue_us(&c.pid.load(SeqCst).to_string()).saturating_sub(c.queue_at_check.load(SeqCst));
    (
        open,
        open.saturating_sub(c.log_since_check.load(SeqCst))
            .saturating_sub(queued),
    )
}

pub(crate) fn on_wake() {
    let c = control();
    if !checks_interrupts() {
        return;
    }
    let busy = c.busy_ms.swap(0, SeqCst);
    if busy != 0 {
        spin(Duration::from_millis(busy));
        // The next check records the gap of the work.
        c.checks_at_busy.store(c.checks.load(SeqCst), SeqCst);
        c.busy_done.fetch_add(1, SeqCst);
    }
    if c.inner_start.swap(false, SeqCst) {
        inner_wait();
        c.inner_end.store(Mono::now().as_nanos(), SeqCst);
        // It checks interrupts at every wake.
        c.last_check.store(Mono::now().as_nanos(), SeqCst);
    }
    if c.probes.load(SeqCst) > c.probes_done.load(SeqCst) {
        probe();
        c.probe_end.store(Mono::now().as_nanos(), SeqCst);
        c.probes_done.fetch_add(1, SeqCst);
        // The probe took time: no gap of its own.
        c.last_check.store(Mono::now().as_nanos(), SeqCst);
    }
    let burst = c.dsm_burst.swap(0, SeqCst);
    if burst != 0 {
        c.dsm_growth.store(failed_creates(burst), SeqCst);
        c.dsm_bursts.fetch_add(1, SeqCst);
        c.last_check.store(Mono::now().as_nanos(), SeqCst);
    }
    match c.die.swap(0, SeqCst) {
        1 => {
            ereport!(
                FATAL,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test launcher: FATAL as asked"
            );
        }
        2 => {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test launcher: ERROR as asked"
            );
        }
        4 => rust_panic(),
        _ => {}
    }
}

fn thread_cpu() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: a valid clock and a timespec that the call fills.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut now) };
    Duration::new(
        u64::try_from(now.tv_sec).unwrap_or(0),
        u32::try_from(now.tv_nsec).unwrap_or(0),
    )
}

/// Work between two interrupt checks: `length` of the launcher's own CPU time,
/// however long the scheduler makes it wait.
fn spin(length: Duration) {
    let end = thread_cpu().saturating_add(length);
    while thread_cpu() < end {
        std::hint::spin_loop();
    }
}

/// Far more than any `/dev/shm` holds.
const UNFIT: usize = 1 << 40;

/// A size that does not fit, once per count set, so that `dsm_create` raises
/// its own ERROR: ENOSPC from `posix_fallocate` (dsm_impl.c:309 on 18.7).
pub(crate) fn dsm_size(purpose: Purpose, size: usize) -> usize {
    let c = control();
    let left = match purpose {
        Purpose::Run => &c.fail_run_segments,
        Purpose::Request => &c.fail_request_segments,
    };
    if left
        .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
        .is_ok()
    {
        UNFIT
    } else {
        size
    }
}

/// The bytes in use in TopMemoryContext itself, without its children.
fn top_used() -> usize {
    let mut counters = pg_sys::MemoryContextCounters::default();
    // SAFETY: TopMemoryContext lives as long as the process; without a print
    // function, `stats` only reads the context and adds to `counters`.
    unsafe {
        let top = pg_sys::TopMemoryContext;
        if let Some(stats) = (*(*top).methods).stats {
            stats(top, None, std::ptr::null_mut(), &mut counters, false);
        }
    }
    counters.totalspace.saturating_sub(counters.freespace)
}

/// The growth of TopMemoryContext over `n` creates that fail, after one that
/// is not counted.
fn failed_creates(n: u64) -> u64 {
    let fail = || {
        if let Some(seg) = crate::segment::create(UNFIT, Purpose::Request) {
            // SAFETY: the mapping that the call above made.
            unsafe { pg_sys::dsm_detach(seg) };
        }
    };
    fail();
    let before = top_used();
    for _ in 0..n {
        fail();
    }
    u64::try_from(top_used().saturating_sub(before)).unwrap_or(u64::MAX)
}

pub(crate) fn run_started(database: &str) {
    log!(
        "pg_argus test: run started in {database} at {} ms",
        Mono::now().as_nanos() / 1_000_000
    );
}

/// The time from the collector's own mark in the segment header, for the
/// deadline test; a collector that never connected has no line.
pub(crate) fn collector_ended(connected: Option<Mono>, terminated: bool, at: Mono) {
    if let Some(connected) = connected {
        let what = if terminated { "terminated" } else { "ended" };
        log!(
            "pg_argus test: collector {what} {} ms after it connected",
            at.saturating_since(connected).as_millis()
        );
    }
}

thread_local! {
    static OBSERVED: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
    /// The decoded results that the launcher holds now, and the most at once.
    static HELD: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
    /// Every result decoded.
    static DECODED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A result decoded from a collector's queue.
pub(crate) fn result_decoded() {
    DECODED.with(|d| d.set(d.get().saturating_add(1)));
    HELD.with(|h| {
        let (now, most) = h.get();
        let now = now.saturating_add(1);
        h.set((now, most.max(now)));
    });
}

/// While `hold_reads` is set, the launcher reads no queue, so that a test has
/// messages wait in several queues at once.
pub(crate) fn reads_queues() -> bool {
    !control().hold_reads.load(SeqCst)
}

/// A decoded result applied to the snapshot or discarded.
pub(crate) fn result_released() {
    HELD.with(|h| {
        let (now, most) = h.get();
        h.set((now.saturating_sub(1), most));
    });
}

/// The plan, the outcomes and the exported snapshot, as a file in the data
/// directory that the tests read; written when it changes.
pub(crate) fn observe(launcher: &Launcher) {
    use argus_core::snapshot::SampleRef;
    let mut text = String::new();
    for job in launcher.jobs() {
        let _ = writeln!(text, "job {} {}", job.query, job.database);
    }
    for ((query, database), outcome) in launcher.outcomes() {
        let _ = writeln!(text, "outcome {query} {database} {outcome}");
    }
    for series in launcher.snapshot().iter() {
        let labels: Vec<String> = series
            .labels
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let value = match series.value {
            SampleRef::Number(n) => n.to_string(),
            SampleRef::Histogram(_) => "histogram".to_owned(),
        };
        let _ = writeln!(
            text,
            "series {} {} {} {{{}}} {value} start={}",
            series.key.query,
            series.key.database,
            series.metric.name,
            labels.join(","),
            series.start_unix_nanos.unwrap_or(0)
        );
    }
    if let Some(catalogs) = launcher.last() {
        for (name, value) in &catalogs.reported {
            let _ = writeln!(text, "reported {name}={value}");
        }
    }
    let round = control();
    let _ = writeln!(
        text,
        "round {} ended={}",
        round.rounds_started.load(SeqCst),
        round.round_end.load(SeqCst)
    );
    let c = launcher.counters();
    let _ = writeln!(
        text,
        "counters started={} no_slot={} failed={} deadline_connect={} deadline_run={} exits={}",
        c.started, c.no_slot, c.failed, c.deadline_connect, c.deadline_run, c.exits
    );
    // The round whose plan the jobs above are: a later round that failed keeps it.
    let _ = writeln!(text, "plan_round {}", round.last_ok_round.load(SeqCst));
    let _ = writeln!(text, "held most={}", HELD.with(|h| h.get().1));
    let _ = writeln!(text, "decoded {}", DECODED.with(std::cell::Cell::get));
    // A reader that does not find this last line read the file in part.
    let _ = writeln!(text, "end");
    let changed = OBSERVED.with(|o| {
        let mut o = o.borrow_mut();
        let changed = *o != text;
        if changed {
            o.clone_from(&text);
        }
        changed
    });
    // Beside the data directory, not in it: on ntfs3 a rename in a directory can make a
    // concurrent readdir return an entry twice, and a base backup then fails on `base`.
    // A write that the storage holds, as a log write (3.1), and the hook's own,
    // which no production launcher makes: its time is no gap. Its run-queue wait
    // stays in, since the gap leaves out the run-queue wait of the whole gap.
    if changed {
        let start = Mono::now();
        let queue = run_queue_us("self");
        let _ = std::fs::write("../pg_argus_test_launcher.tmp", &text).and_then(|()| {
            std::fs::rename(
                "../pg_argus_test_launcher.tmp",
                "../pg_argus_test_launcher.txt",
            )
        });
        let queued = Duration::from_micros(run_queue_us("self").saturating_sub(queue));
        logged(Mono::now().saturating_since(start).saturating_sub(queued));
    }
}

#[expect(clippy::panic, reason = "the test injects a Rust panic")]
fn rust_panic() {
    panic!("pg_argus test launcher: panic as asked");
}

/// As a wait inside PostgreSQL does: each wake resets the latch and the wait goes
/// on, so that a signal's wake is consumed. It ends when the test clears
/// `inner_hold`, which sets no latch: the wait sees it at its next poll.
fn inner_wait() {
    let c = control();
    c.inner_active.store(true, SeqCst);
    while c.inner_hold.load(SeqCst) {
        latch_wait(Some(Duration::from_millis(10)), pg_sys::PG_WAIT_TIMEOUT);
        pgrx::check_for_interrupts();
    }
    c.inner_active.store(false, SeqCst);
}

/// Without the round timeout, so that a lock on `pg_database` makes the launcher wait.
fn probe() {
    // SAFETY: outside a transaction, on the process's only thread; the
    // relation is opened and closed in the transaction.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        let rel = pg_sys::table_open(
            pg_sys::DatabaseRelationId,
            pg_sys::AccessShareLock as pg_sys::LOCKMODE,
        );
        pg_sys::table_close(rel, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        pg_sys::CommitTransactionCommand();
    }
}

#[pg_extern(sql = false)]
fn pg_argus_test_launcher_set(name: &str, value: i64) -> bool {
    let c = control();
    let value = u64::try_from(value).unwrap_or(0);
    match name {
        "nocheck" => c.nocheck.store(value != 0, SeqCst),
        "round_ms" => c.round_ms.store(value, SeqCst),
        "tick_ms" => c.tick_ms.store(value, SeqCst),
        "cold" => c.cold.store(value != 0, SeqCst),
        "round_timer" => c.round_timer.store(value != 0, SeqCst),
        "collide" => c.collide.store(value != 0, SeqCst),
        "busy_ms" => c.busy_ms.store(value, SeqCst),
        "fail_rounds" => c.fail_rounds.store(value, SeqCst),
        "term_on_abort" => c.term_on_abort.store(value != 0, SeqCst),
        "scan_hold" => c.scan_hold.store(value != 0, SeqCst),
        "skip_acl" => c.skip_acl.store(value != 0, SeqCst),
        "keep_timeouts" => c.keep_timeouts.store(value != 0, SeqCst),
        "hold_start" => c.hold_start.store(value != 0, SeqCst),
        "hold_rounds" => c.hold_rounds.store(value != 0, SeqCst),
        "hold_exports" => c.hold_exports.store(value != 0, SeqCst),
        "pass_rounds" => c.pass_rounds.store(value, SeqCst),
        "inner" => {
            if value == 0 {
                // No wake: a wake would rescue the one that the wait consumed.
                c.inner_hold.store(false, SeqCst);
                return true;
            }
            c.inner_hold.store(true, SeqCst);
            c.inner_start.store(true, SeqCst);
        }
        "probe" => {
            c.probes.fetch_add(1, SeqCst);
        }
        "die" => c.die.store(u32::try_from(value).unwrap_or(0), SeqCst),
        "fail_run_segment" => c.fail_run_segments.store(value, SeqCst),
        "fail_request_segment" => c.fail_request_segments.store(value, SeqCst),
        "hold_reads" => c.hold_reads.store(value != 0, SeqCst),
        "dsm_burst" => c.dsm_burst.store(value, SeqCst),
        "gap_reset" => {
            c.gap_reset.fetch_add(1, SeqCst);
        }
        _ => return false,
    }
    shmem::wake_launcher();
    true
}

fn values() -> [(&'static str, u64); 67] {
    let block = shmem::snapshot(shmem::Exporter::Metrics);
    let (block_pid, block_epoch) = (block.launcher_pid, block.epoch);
    let c = control();
    let open = open_gap(c);
    [
        ("block_pid", u64::try_from(block_pid).unwrap_or(0)),
        ("block_epoch", block_epoch),
        ("starts", c.starts.load(SeqCst).into()),
        ("pid", u64::try_from(c.pid.load(SeqCst)).unwrap_or(0)),
        ("epoch", c.epoch.load(SeqCst)),
        ("timeouts_zero", c.timeouts_zero.load(SeqCst).into()),
        ("rounds_started", c.rounds_started.load(SeqCst)),
        ("rounds_held", c.rounds_held.load(SeqCst)),
        ("rounds_ok", c.rounds_ok.load(SeqCst)),
        ("rounds_failed", c.rounds_failed.load(SeqCst)),
        ("rounds_timed_out", c.rounds_timed_out.load(SeqCst)),
        ("last_code", c.last_code.load(SeqCst)),
        ("last_ok_round", c.last_ok_round.load(SeqCst)),
        ("acl_ready", c.acl_ready.load(SeqCst).into()),
        ("databases", c.databases.load(SeqCst)),
        ("role_exists", c.role_exists.load(SeqCst).into()),
        ("role_super", c.role_super.load(SeqCst).into()),
        (
            "role_super_privileges",
            c.role_super_privileges.load(SeqCst).into(),
        ),
        ("role_monitor", c.role_monitor.load(SeqCst).into()),
        ("reloads", c.reloads.load(SeqCst)),
        ("reload_round", c.reload_round.load(SeqCst)),
        ("sighups", c.sighups.load(SeqCst)),
        ("round_interval_ms", c.round_interval_ms.load(SeqCst)),
        ("spawn_at", c.spawn_at.load(SeqCst)),
        ("exit_at", c.exit_at.load(SeqCst)),
        ("checks", c.checks.load(SeqCst)),
        ("checks_at_busy", c.checks_at_busy.load(SeqCst)),
        ("round_timer", c.round_timer.load(SeqCst).into()),
        ("pass_rounds_left", c.pass_rounds.load(SeqCst)),
        ("scan_hold", c.scan_hold.load(SeqCst).into()),
        ("probes_done", c.probes_done.load(SeqCst)),
        ("probe_end", c.probe_end.load(SeqCst)),
        ("max_gap_us", c.max_gap_us.load(SeqCst)),
        ("open_gap_us", open.0),
        ("open_gap_less_log_us", open.1),
        ("encoded", c.encoded.load(SeqCst)),
        ("max_gap_less_log_us", c.max_gap_less_log_us.load(SeqCst)),
        ("fail_rounds_left", c.fail_rounds.load(SeqCst)),
        ("scans_held", c.scans_held.load(SeqCst)),
        ("conflicts", c.conflicts.load(SeqCst)),
        (
            "max_round_less_log_us",
            c.max_round_less_log_us.load(SeqCst),
        ),
        ("max_round_log_us", c.max_round_log_us.load(SeqCst)),
        ("max_round_faults", c.max_round_faults.load(SeqCst)),
        ("inner_active", c.inner_active.load(SeqCst).into()),
        ("inner_hold", c.inner_hold.load(SeqCst).into()),
        ("inner_end", c.inner_end.load(SeqCst)),
        ("nocheck", c.nocheck.load(SeqCst).into()),
        ("round_ms", c.round_ms.load(SeqCst)),
        ("tick_ms", c.tick_ms.load(SeqCst)),
        ("cold", c.cold.load(SeqCst).into()),
        ("die", c.die.load(SeqCst).into()),
        (
            "query_canceled",
            PgSqlErrorCode::ERRCODE_QUERY_CANCELED as u64,
        ),
        ("reload_at", c.reload_at.load(SeqCst)),
        ("acl_calls", c.acl_calls.load(SeqCst)),
        ("fail_run_segments", c.fail_run_segments.load(SeqCst)),
        (
            "fail_request_segments",
            c.fail_request_segments.load(SeqCst),
        ),
        ("dsm_bursts", c.dsm_bursts.load(SeqCst)),
        ("dsm_growth", c.dsm_growth.load(SeqCst)),
        ("max_gap_queue_us", c.max_gap_queue_us.load(SeqCst)),
        ("busy_done", c.busy_done.load(SeqCst)),
        ("gap_resets", c.gap_reset.load(SeqCst)),
        ("gap_resets_seen", c.gap_reset_seen.load(SeqCst)),
        ("max_round_queue_us", c.max_round_queue_us.load(SeqCst)),
        ("colliding", c.colliding.load(SeqCst).into()),
        ("collisions", c.collisions.load(SeqCst)),
        (
            "collided_with_barrier",
            c.collided_with_barrier.load(SeqCst).into(),
        ),
        ("now", Mono::now().as_nanos()),
    ]
}

#[pg_extern(sql = false)]
fn pg_argus_test_launcher_state() -> String {
    let mut text = String::new();
    for (name, value) in values() {
        let _ = writeln!(text, "{name}={value}");
    }
    text
}

#[pg_extern(sql = false)]
fn pg_argus_test_launcher_value(name: &str) -> i64 {
    values()
        .into_iter()
        .find(|(known, _)| *known == name)
        .map_or(-1, |(_, value)| i64::try_from(value).unwrap_or(i64::MAX))
}
