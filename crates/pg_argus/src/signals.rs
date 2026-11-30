//! PostgreSQL's signal handlers, bound by link name: pgrx's bindings of these
//! names are wrappers that set a jump point, which a signal handler must not.
#![expect(unsafe_code, reason = "signal handlers and flags of PostgreSQL")]

use std::ffi::c_int;

use pgrx::pg_sys;

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    #[link_name = "die"]
    pub(crate) fn die(signal: c_int);
    #[link_name = "SignalHandlerForConfigReload"]
    pub(crate) fn on_config_reload(signal: c_int);
    #[link_name = "SignalHandlerForShutdownRequest"]
    pub(crate) fn on_shutdown_request(signal: c_int);
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    #[link_name = "die"]
    pub(crate) fn die(signal: c_int, info: *const pg_sys::pg_signal_info);
    #[link_name = "SignalHandlerForConfigReload"]
    pub(crate) fn on_config_reload(signal: c_int, info: *const pg_sys::pg_signal_info);
    #[link_name = "SignalHandlerForShutdownRequest"]
    pub(crate) fn on_shutdown_request(signal: c_int, info: *const pg_sys::pg_signal_info);
}

unsafe extern "C-unwind" {
    #[link_name = "SetLatch"]
    pub(crate) fn set_latch(latch: *mut pg_sys::Latch);
}

pub(crate) const SIGHUP: c_int = 1;
pub(crate) const SIGINT: c_int = 2;
pub(crate) const SIGTERM: c_int = 15;

/// A barrier whose `InterruptPending` an earlier `ProcessInterrupts` cleared: a
/// cancel raises its ERROR before the barrier's turn (postgres.c:3414 and 3532 on
/// 18.7, 3489 and 3607 on 19.0), and no later `CHECK_FOR_INTERRUPTS` sees it. The
/// autovacuum launcher reads the flag itself in the same way (autovacuum.c:777,
/// 821 on 19.0).
pub(crate) fn absorb_barrier() {
    if barrier_pending() {
        // SAFETY: outside a critical section, on the process's only thread, as
        // `ProcessMainLoopInterrupts` calls it (interrupt.c:36).
        unsafe { pg_sys::ProcessProcSignalBarrier() };
    }
}

pub(crate) fn barrier_pending() -> bool {
    // SAFETY: a sig_atomic_t that the SIGUSR1 handler sets; a plain load.
    unsafe { (&raw const pg_sys::ProcSignalBarrierPending).read_volatile() != 0 }
}

pub(crate) fn take_reload() -> bool {
    // SAFETY: a sig_atomic_t that the SIGHUP handler of this process sets and
    // only this thread clears.
    unsafe {
        let pending = (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0;
        if pending {
            (&raw mut pg_sys::ConfigReloadPending).write_volatile(0);
        }
        pending
    }
}
