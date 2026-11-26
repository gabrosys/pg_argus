//! Hooks of the launcher for the server tests: switches that a test sets
//! through SQL, faults to inject, and what the launcher saw, all in
//! [`CONTROL`]. Two switches act when a launcher starts, `skip_acl` and
//! `keep_timeouts`: a test sets them and then restarts the launcher.
//!
//! A test drives them with `pg_argus_test_launcher_set(name, value)` and
//! reads `pg_argus_test_launcher_state()`.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::clock::Mono;
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::launcher::{Catalogs, Failure, Launcher};
use crate::shmem;

/// Shared state of the hooks. Each field is written by one side.
#[derive(Debug, Default)]
pub(crate) struct Control {
    // Written by the test.
    /// The launcher never checks for interrupts and runs no round.
    nocheck: AtomicBool,
    /// Interval of the rounds in ms, 0 for the default.
    round_ms: AtomicU64,
    /// The loop wakes at least this often, in ms; 0 for no tick.
    tick_ms: AtomicU64,
    /// Every round starts with empty catalog caches of pg_authid.
    cold: AtomicBool,
    /// Lock probes asked for.
    probes: AtomicU64,
    /// Length in ms of an inner wait that the test asks for: a latch wait
    /// that resets the latch at each wake and ends at its timeout only.
    inner_ms: AtomicU64,
    /// How the launcher dies at its next wake: 1 FATAL, 2 C ERROR, 3 ERROR
    /// from Rust, 4 panic.
    die: AtomicU32,
    /// Each change restarts the measure of the largest gap.
    gap_reset: AtomicU64,
    /// Rounds left that fail with an ERROR of their own.
    fail_rounds: AtomicU64,
    /// The abort of the next failed round sends SIGTERM to the launcher.
    term_on_abort: AtomicBool,
    /// Each round waits this long at the first row of pg_database, with
    /// the scan's snapshot held, checking interrupts.
    scan_ms: AtomicU64,
    /// Rounds that waited in the scan.
    scans_held: AtomicU64,
    /// Rounds that failed by a conflict with recovery.
    conflicts: AtomicU64,
    /// A new launcher does not call initialize_acl().
    skip_acl: AtomicBool,
    /// A new launcher keeps the timeouts of the server.
    keep_timeouts: AtomicBool,
    // Written by the launcher.
    starts: AtomicU32,
    pid: AtomicI32,
    epoch: AtomicU64,
    timeouts_zero: AtomicBool,
    rounds_started: AtomicU64,
    rounds_ok: AtomicU64,
    rounds_failed: AtomicU64,
    rounds_timed_out: AtomicU64,
    /// SQLSTATE of the last failed round, as PostgreSQL encodes it.
    last_code: AtomicU64,
    /// Number of the last round that succeeded, counted by `rounds_started`.
    last_ok_round: AtomicU64,
    acl_ready: AtomicBool,
    databases: AtomicU64,
    role_exists: AtomicBool,
    role_super: AtomicBool,
    role_super_privileges: AtomicBool,
    role_monitor: AtomicBool,
    reloads: AtomicU64,
    /// When the last reload was handled, on the monotonic clock.
    reload_at: AtomicU64,
    /// Calls of initialize_acl() by this launcher.
    acl_calls: AtomicU64,
    probes_done: AtomicU64,
    probe_end: AtomicU64,
    /// The inner wait runs; when it ended, on the monotonic clock.
    inner_active: AtomicBool,
    inner_end: AtomicU64,
    max_gap_us: AtomicU64,
    /// When the largest gap ended, on the monotonic clock.
    max_gap_end: AtomicU64,
    /// When the current round started.
    round_start: AtomicU64,
    /// The longest round since the gap reset, when it ended, its CPU time in
    /// clock ticks and its major page faults.
    max_round_us: AtomicU64,
    max_round_end: AtomicU64,
    max_round_cpu: AtomicU64,
    max_round_faults: AtomicU64,
    round_cpu: AtomicU64,
    /// The longest write of a log line by the launcher, in us.
    max_log_us: AtomicU64,
    /// Time spent writing log lines since the last wake, in us.
    log_since_wake: AtomicU64,
    /// The largest gap between two wakes less the log writes inside it,
    /// since the gap reset, in us.
    max_gap_less_log_us: AtomicU64,
    round_faults: AtomicU64,
    gap_reset_seen: AtomicU64,
    last_wake: AtomicU64,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Control {}

// SAFETY: no other structure of the server has this name.
static CONTROL: PgAtomic<Control> = unsafe { PgAtomic::new(c"pg_argus test launcher") };

fn control() -> &'static Control {
    CONTROL.get()
}

/// Requests the shared memory of the hooks. Called from `_PG_init`.
pub(crate) fn init() {
    pg_shmem_init!(CONTROL);
}

// ------------------------------------------------------ called by the launcher

pub(crate) fn skip_acl() -> bool {
    control().skip_acl.load(SeqCst)
}

pub(crate) fn keep_timeouts() -> bool {
    control().keep_timeouts.load(SeqCst)
}

pub(crate) fn checks_interrupts() -> bool {
    !control().nocheck.load(SeqCst)
}

pub(crate) fn rounds_run() -> bool {
    checks_interrupts()
}

/// A probe or a death that the test asked for and the launcher has not run.
pub(crate) fn pending() -> bool {
    let c = control();
    checks_interrupts()
        && (c.probes.load(SeqCst) > c.probes_done.load(SeqCst)
            || c.die.load(SeqCst) != 0
            || c.inner_ms.load(SeqCst) != 0)
}

pub(crate) fn plan_interval() -> Option<Duration> {
    match control().round_ms.load(SeqCst) {
        0 => None,
        ms => Some(Duration::from_millis(ms)),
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

pub(crate) fn started(epoch: u64) {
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
    c.reloads.fetch_add(1, SeqCst);
}

/// CPU time of this process in clock ticks, user and system, and its major
/// page faults, from `/proc/self/stat`; zeros when it cannot be read.
fn usage() -> (u64, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the command name, which ends with the last ')'.
    let fields: Vec<u64> = stat
        .rsplit_once(')')
        .map(|(_, rest)| {
            rest.split_whitespace()
                .map(|f| f.parse().unwrap_or(0))
                .collect()
        })
        .unwrap_or_default();
    // Fields 12, 14 and 15 of proc(5), counted from the state, field 3.
    let at = |n: usize| fields.get(n.wrapping_sub(3)).copied().unwrap_or(0);
    (at(14).saturating_add(at(15)), at(12))
}

pub(crate) fn logged(took: Duration) {
    let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
    let c = control();
    c.max_log_us.fetch_max(us, SeqCst);
    c.log_since_wake.fetch_add(us, SeqCst);
}

pub(crate) fn acl_called() {
    control().acl_calls.fetch_add(1, SeqCst);
}

pub(crate) fn in_round() {
    let c = control();
    c.round_start.store(Mono::now().as_nanos(), SeqCst);
    let (cpu, faults) = usage();
    c.round_cpu.store(cpu, SeqCst);
    c.round_faults.store(faults, SeqCst);
    c.rounds_started.fetch_add(1, SeqCst);
    if c.term_on_abort.swap(false, SeqCst) {
        super::abort::arm();
    }
    let left = c.fail_rounds.load(SeqCst);
    if left > 0 {
        c.fail_rounds.store(left.saturating_sub(1), SeqCst);
        ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_argus test launcher: round fails as asked"
        );
    }
    if c.cold.load(SeqCst) {
        // Only the catalog caches of pg_authid: the role lookup goes to the
        // index, and the relation caches stay as in production.
        // SAFETY: in the round's transaction, as a cache invalidation is.
        unsafe { pg_sys::CatalogCacheFlushCatalog(pg_sys::AuthIdRelationId) };
    }
}

/// Called by a round at the first row of its scan of pg_database: waits
/// `scan_ms`, with the scan's snapshot and its buffer pin held, and checks
/// interrupts, so that a recovery conflict can cancel the scan. The round
/// timeout still bounds the wait.
pub(crate) fn in_scan() {
    let c = control();
    let ms = c.scan_ms.load(SeqCst);
    if ms == 0 {
        return;
    }
    c.scans_held.fetch_add(1, SeqCst);
    let start = Mono::now();
    while Mono::now().saturating_since(start) < Duration::from_millis(ms) {
        // SAFETY: MyLatch is this process's latch.
        unsafe {
            pg_sys::WaitLatch(
                pg_sys::MyLatch,
                (pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH)
                    .cast_signed(),
                5,
                pg_sys::PG_WAIT_EXTENSION,
            );
            pg_sys::ResetLatch(pg_sys::MyLatch);
        }
        pgrx::check_for_interrupts();
    }
}

pub(crate) fn round_ended(launcher: &Launcher, result: &Result<Catalogs, Failure>) {
    let c = control();
    let now = Mono::now().as_nanos();
    let took = now.saturating_sub(c.round_start.load(SeqCst)) / 1000;
    if c.max_round_us.fetch_max(took, SeqCst) < took {
        c.max_round_end.store(now, SeqCst);
        let (cpu, faults) = usage();
        c.max_round_cpu
            .store(cpu.saturating_sub(c.round_cpu.load(SeqCst)), SeqCst);
        c.max_round_faults
            .store(faults.saturating_sub(c.round_faults.load(SeqCst)), SeqCst);
    }
    match result {
        Ok(catalogs) => {
            c.acl_ready.store(true, SeqCst);
            c.databases.store(catalogs.databases.into(), SeqCst);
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

/// At every wake: the largest gap between two wakes, the lock probe, and
/// the deaths.
pub(crate) fn on_wake() {
    let c = control();
    let now = Mono::now().as_nanos();
    let reset = c.gap_reset.load(SeqCst);
    let last = c.last_wake.swap(now, SeqCst);
    let logged = c.log_since_wake.swap(0, SeqCst);
    if c.gap_reset_seen.swap(reset, SeqCst) != reset {
        c.max_gap_us.store(0, SeqCst);
        c.max_gap_less_log_us.store(0, SeqCst);
        c.max_round_us.store(0, SeqCst);
    } else if last != 0 {
        let gap = now.saturating_sub(last) / 1000;
        if c.max_gap_us.fetch_max(gap, SeqCst) < gap {
            c.max_gap_end.store(now, SeqCst);
        }
        c.max_gap_less_log_us
            .fetch_max(gap.saturating_sub(logged), SeqCst);
    }
    if !checks_interrupts() {
        return;
    }
    let inner = c.inner_ms.swap(0, SeqCst);
    if inner != 0 {
        inner_wait(Duration::from_millis(inner));
        c.inner_end.store(Mono::now().as_nanos(), SeqCst);
        c.last_wake.store(Mono::now().as_nanos(), SeqCst);
    }
    if c.probes.load(SeqCst) > c.probes_done.load(SeqCst) {
        probe();
        c.probe_end.store(Mono::now().as_nanos(), SeqCst);
        c.probes_done.fetch_add(1, SeqCst);
        // The probe took time: no gap of its own.
        c.last_wake.store(Mono::now().as_nanos(), SeqCst);
    }
    match c.die.swap(0, SeqCst) {
        1 => {
            ereport!(
                FATAL,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test launcher: FATAL as asked"
            );
        }
        // SAFETY: the lookup of a tranche that does not exist raises an
        // ERROR (lwlock.c, the same on 18 and 19), outside a transaction.
        2 => unsafe {
            pg_sys::GetNamedLWLockTranche(c"pg_argus test: no such tranche".as_ptr());
        },
        3 => {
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

#[expect(clippy::panic, reason = "the test injects a Rust panic")]
fn rust_panic() {
    panic!("pg_argus test launcher: panic as asked");
}

/// Waits on the latch for `length` as a wait inside PostgreSQL does: each
/// wake resets the latch and the wait goes on, so a signal's wake is
/// consumed. Its wait event is of the class Timeout.
fn inner_wait(length: Duration) {
    let c = control();
    c.inner_active.store(true, SeqCst);
    let end = Mono::now().saturating_add(length);
    loop {
        let left = end.saturating_since(Mono::now());
        if left.is_zero() {
            break;
        }
        let ms = std::ffi::c_long::try_from(left.as_millis())
            .unwrap_or(std::ffi::c_long::MAX)
            .max(1);
        let events = pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH;
        // SAFETY: the process's own latch, watched with the postmaster.
        unsafe {
            pg_sys::WaitLatch(
                pg_sys::MyLatch,
                events as std::ffi::c_int,
                ms,
                pg_sys::PG_WAIT_TIMEOUT,
            );
            pg_sys::ResetLatch(pg_sys::MyLatch);
        }
        pgrx::check_for_interrupts();
    }
    c.inner_active.store(false, SeqCst);
}

/// Opens `pg_database` in a transaction, without the round timeout, so that
/// a lock on it makes the launcher wait.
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

// ------------------------------------------------------------ SQL functions

/// Sets a switch of the hooks and wakes the launcher. False for an unknown
/// name.
#[pg_extern(sql = false)]
fn pg_argus_test_launcher_set(name: &str, value: i64) -> bool {
    let c = control();
    let value = u64::try_from(value).unwrap_or(0);
    match name {
        "nocheck" => c.nocheck.store(value != 0, SeqCst),
        "round_ms" => c.round_ms.store(value, SeqCst),
        "tick_ms" => c.tick_ms.store(value, SeqCst),
        "cold" => c.cold.store(value != 0, SeqCst),
        "fail_rounds" => c.fail_rounds.store(value, SeqCst),
        "term_on_abort" => c.term_on_abort.store(value != 0, SeqCst),
        "scan_ms" => c.scan_ms.store(value, SeqCst),
        "skip_acl" => c.skip_acl.store(value != 0, SeqCst),
        "keep_timeouts" => c.keep_timeouts.store(value != 0, SeqCst),
        "inner_ms" => c.inner_ms.store(value, SeqCst),
        "probe" => {
            c.probes.fetch_add(1, SeqCst);
        }
        "die" => c.die.store(u32::try_from(value).unwrap_or(0), SeqCst),
        "gap_reset" => {
            c.gap_reset.fetch_add(1, SeqCst);
        }
        _ => return false,
    }
    shmem::wake_launcher();
    true
}

/// The values of the state.
fn values() -> [(&'static str, u64); 46] {
    let (block_pid, block_epoch) = shmem::with_block(|block| (block.launcher_pid(), block.epoch()));
    let c = control();
    [
        ("block_pid", u64::try_from(block_pid).unwrap_or(0)),
        ("block_epoch", block_epoch),
        ("starts", c.starts.load(SeqCst).into()),
        ("pid", u64::try_from(c.pid.load(SeqCst)).unwrap_or(0)),
        ("epoch", c.epoch.load(SeqCst)),
        ("timeouts_zero", c.timeouts_zero.load(SeqCst).into()),
        ("rounds_started", c.rounds_started.load(SeqCst)),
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
        ("probes", c.probes.load(SeqCst)),
        ("probes_done", c.probes_done.load(SeqCst)),
        ("probe_end", c.probe_end.load(SeqCst)),
        ("max_gap_us", c.max_gap_us.load(SeqCst)),
        ("last_wake", c.last_wake.load(SeqCst)),
        ("max_gap_end", c.max_gap_end.load(SeqCst)),
        ("max_round_us", c.max_round_us.load(SeqCst)),
        ("max_round_end", c.max_round_end.load(SeqCst)),
        ("max_round_cpu", c.max_round_cpu.load(SeqCst)),
        ("max_round_faults", c.max_round_faults.load(SeqCst)),
        ("max_log_us", c.max_log_us.load(SeqCst)),
        ("max_gap_less_log_us", c.max_gap_less_log_us.load(SeqCst)),
        ("fail_rounds_left", c.fail_rounds.load(SeqCst)),
        ("scans_held", c.scans_held.load(SeqCst)),
        ("conflicts", c.conflicts.load(SeqCst)),
        ("log_since_wake", c.log_since_wake.load(SeqCst)),
        ("inner_active", c.inner_active.load(SeqCst).into()),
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
        ("now", Mono::now().as_nanos()),
    ]
}

/// The state of the launcher, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_launcher_state() -> String {
    let mut text = String::new();
    for (name, value) in values() {
        let _ = writeln!(text, "{name}={value}");
    }
    text
}

/// One value of the state, -1 for an unknown name.
#[pg_extern(sql = false)]
fn pg_argus_test_launcher_value(name: &str) -> i64 {
    values()
        .into_iter()
        .find(|(known, _)| *known == name)
        .map_or(-1, |(_, value)| i64::try_from(value).unwrap_or(i64::MAX))
}
