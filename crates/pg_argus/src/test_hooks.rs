//! Worker functions and fault injection of the server tests.
//!
//! Notes for the end-to-end tests:
//!
//! - In a test-hooks build the real exporter registers only when
//!   `pg_argus.test_exporter = on`, so an end-to-end test must set it.
//! - A debug build cannot export 50 000 series within a 1 s interval (the
//!   exports are cut), so that test runs in release only.
//! - The `observe` hook of the launcher keeps a text copy of the whole snapshot
//!   and rewrites a file on every change, which is costly for a large snapshot.
#![expect(
    unsafe_code,
    reason = "exported worker functions and GUC hooks of the tests"
)]

pub(crate) mod abort;
pub(crate) mod export;
pub(crate) mod exporter;
pub(crate) mod handoff;
pub(crate) mod launcher;
pub(crate) mod wait;

use std::alloc::{Layout, alloc, dealloc};
use std::ffi::c_void;
use std::hint::black_box;
use std::sync::atomic::{AtomicI32, Ordering::Relaxed};

use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;

pub(crate) mod collector;

static FAILING_PID: AtomicI32 = AtomicI32::new(0);

static FAIL_POSTMASTER_ALLOC: GucSetting<bool> = GucSetting::<bool>::new(false);
static ALLOC_IN_HOOK: GucSetting<bool> = GucSetting::<bool>::new(false);

pub(crate) fn allocation_fails() -> bool {
    let pid = FAILING_PID.load(Relaxed);
    // SAFETY: MyProcPid is written before any code of this library runs in
    // the process, and only by its single thread.
    pid != 0 && pid == unsafe { pg_sys::MyProcPid }
}

/// A cancel and a barrier pending at one interrupt check: with interrupts held
/// until a barrier is pending, this sets the flags of a cancel, and the caller's
/// check makes `ProcessInterrupts` raise the cancel before it reaches the barrier
/// (postgres.c:3414 and 3532 on 18.7, 3489 and 3607 on 19.0), leaving
/// `InterruptPending` clear. `holding` runs once interrupts are held, `met` with
/// whether the barrier came within 120 s, both before the flags are set.
pub(crate) fn meet_barrier(holding: impl FnOnce(), met: impl FnOnce(bool)) {
    // SAFETY: HOLD_INTERRUPTS, on the process's only thread.
    unsafe {
        let holdoff = &raw mut pg_sys::InterruptHoldoffCount;
        holdoff.write_volatile(holdoff.read_volatile().saturating_add(1));
    }
    holding();
    let start = std::time::Instant::now();
    while !crate::signals::barrier_pending()
        && start.elapsed() < std::time::Duration::from_secs(120)
    {
        crate::wait::latch_wait(
            Some(std::time::Duration::from_millis(5)),
            pg_sys::PG_WAIT_EXTENSION,
        );
    }
    met(crate::signals::barrier_pending());
    // SAFETY: RESUME_INTERRUPTS of the count raised above; the two flags are the
    // sig_atomic_t that `StatementCancelHandler` writes.
    unsafe {
        let holdoff = &raw mut pg_sys::InterruptHoldoffCount;
        holdoff.write_volatile(holdoff.read_volatile().saturating_sub(1));
        (&raw mut pg_sys::QueryCancelPending).write_volatile(1);
        (&raw mut pg_sys::InterruptPending).write_volatile(1);
    }
}

fn in_postmaster() -> bool {
    // SAFETY: both are written at process start, by its single thread.
    unsafe { pg_sys::IsPostmasterEnvironment && !pg_sys::IsUnderPostmaster }
}

unsafe extern "C-unwind" fn assign_fail_postmaster_alloc(newval: bool, _extra: *mut c_void) {
    if !in_postmaster() {
        return;
    }
    // SAFETY: see `allocation_fails`.
    let pid = unsafe { pg_sys::MyProcPid };
    FAILING_PID.store(if newval { pid } else { 0 }, Relaxed);
}

/// Control: breaks the rule of `guc` and allocates in the postmaster.
unsafe extern "C-unwind" fn assign_alloc_in_hook(newval: bool, _extra: *mut c_void) {
    if newval && in_postmaster() {
        allocate(64);
    }
}

pub(crate) fn register_gucs() {
    collector::register();
    // SAFETY: called from _PG_init. Both hooks have the signature of
    // GucBoolAssignHook and do not raise; the second one ends the postmaster
    // when its allocation fails, which is its purpose.
    unsafe {
        GucRegistry::define_bool_guc_with_hooks(
            c"pg_argus.test_fail_postmaster_alloc",
            c"Makes every allocation of the postmaster fail.",
            c"",
            &FAIL_POSTMASTER_ALLOC,
            GucContext::Sighup,
            GucFlags::empty(),
            None,
            Some(assign_fail_postmaster_alloc),
            None,
        );
        GucRegistry::define_bool_guc_with_hooks(
            c"pg_argus.test_alloc_in_hook",
            c"Allocates in the assign hook, in the postmaster.",
            c"",
            &ALLOC_IN_HOOK,
            GucContext::Sighup,
            GucFlags::empty(),
            None,
            Some(assign_alloc_in_hook),
            None,
        );
    }
}

/// Async-signal-safe (one `clock_gettime`, one atomic store): the SIGTERM
/// handlers of the stop tests call it.
pub(crate) fn record_time(cell: &std::sync::atomic::AtomicU64) {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the structure, which lives for the call.
    if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &raw mut now) } == 0 {
        let ns = u64::try_from(now.tv_sec)
            .unwrap_or(0)
            .saturating_mul(1_000_000_000)
            .saturating_add(u64::try_from(now.tv_nsec).unwrap_or(0));
        let _ = cell.compare_exchange(0, ns, Relaxed, Relaxed);
    }
}

/// `ns` on the system clock as the local time of day that `%m` writes,
/// `HH:MM:SS.mmm`; None for 0.
pub(crate) fn time_of_day(ns: u64) -> Option<String> {
    if ns == 0 {
        return None;
    }
    let seconds = libc::time_t::try_from(ns / 1_000_000_000).ok()?;
    let mut tm = std::mem::MaybeUninit::<libc::tm>::uninit();
    // SAFETY: localtime_r writes the structure when it returns it.
    if unsafe { libc::localtime_r(&raw const seconds, tm.as_mut_ptr()) }.is_null() {
        return None;
    }
    // SAFETY: filled by localtime_r above.
    let tm = unsafe { tm.assume_init() };
    Some(format!(
        "{:02}:{:02}:{:02}.{:03}",
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        (ns % 1_000_000_000) / 1_000_000
    ))
}

fn allocate(size: usize) {
    let Ok(layout) = Layout::from_size_align(black_box(size), 16) else {
        return;
    };
    // SAFETY: the callers pass a size that is not zero, and the block is
    // freed with the layout it was allocated with.
    unsafe { dealloc(black_box(alloc(layout)), layout) };
}

/// Worker that allocates 2^62 bytes, more than any address space has.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_huge_alloc_main(_arg: pg_sys::Datum) {
    allocate(1 << 62);
}

/// Control of the crash checks: worker that ends with exit code 3.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_exit_main(_arg: pg_sys::Datum) {
    // SAFETY: on the single thread of a worker that holds nothing of Rust.
    unsafe { pg_sys::proc_exit(3) };
}

/// Control of the crash check of a stop: worker that waits until it is told
/// to end, and then ends by SIGABRT, from an exit callback.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_abort_at_exit_main(_arg: pg_sys::Datum) {
    // SAFETY: on the single thread of the worker, before it unblocks signals.
    // The callback has the type of pg_on_exit_callback.
    unsafe {
        pg_sys::before_shmem_exit(Some(abort_at_exit), pg_sys::Datum::from(0));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
    loop {
        crate::wait::latch_wait(
            Some(std::time::Duration::from_secs(1)),
            pg_sys::PG_WAIT_EXTENSION,
        );
        // SIGTERM ends the worker with FATAL here on 19, in the handler on 18.
        check_for_interrupts();
    }
}

/// Breaks the rule for exit callbacks on purpose: the crash it makes during
/// a stop is what the test looks for.
#[pg_guard]
unsafe extern "C-unwind" fn abort_at_exit(_code: std::ffi::c_int, _arg: pg_sys::Datum) {
    std::process::abort();
}

/// Control of the crash checks: worker that ends by SIGABRT.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_abort_main(_arg: pg_sys::Datum) {
    std::process::abort();
}

#[pg_extern(sql = false)]
fn pg_argus_test_start_worker(function: &str) -> bool {
    BackgroundWorkerBuilder::new(function)
        .set_library("pg_argus")
        .set_function(function)
        .enable_shmem_access(None)
        .set_restart_time(None)
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .load_dynamic()
        .is_ok()
}
