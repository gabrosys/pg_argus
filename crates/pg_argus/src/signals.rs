//! PostgreSQL's own signal handlers, which the workers install (design
//! sections 3.1 and 3.3), and the flag of a pending reload.
//!
//! The bindings of the same names in pgrx are Rust wrappers that set a jump
//! point, which a signal handler must not do. Signatures: tcop/tcopprot.h,
//! postmaster/interrupt.h and storage/latch.h; on 19 a handler also takes the
//! signal information.
#![expect(unsafe_code, reason = "signal handlers and flags of PostgreSQL")]

use std::ffi::c_int;

use pgrx::pg_sys;

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    /// SIGTERM of a backend: FATAL at the next interrupt check.
    #[link_name = "die"]
    pub(crate) fn die(signal: c_int);
    /// Sets `ConfigReloadPending` and the latch.
    #[link_name = "SignalHandlerForConfigReload"]
    pub(crate) fn on_config_reload(signal: c_int);
    /// Sets `ShutdownRequestPending` and the latch.
    #[link_name = "SignalHandlerForShutdownRequest"]
    pub(crate) fn on_shutdown_request(signal: c_int);
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    /// SIGTERM of a backend: FATAL at the next interrupt check.
    #[link_name = "die"]
    pub(crate) fn die(signal: c_int, info: *const pg_sys::pg_signal_info);
    /// Sets `ConfigReloadPending` and the latch.
    #[link_name = "SignalHandlerForConfigReload"]
    pub(crate) fn on_config_reload(signal: c_int, info: *const pg_sys::pg_signal_info);
    /// Sets `ShutdownRequestPending` and the latch.
    #[link_name = "SignalHandlerForShutdownRequest"]
    pub(crate) fn on_shutdown_request(signal: c_int, info: *const pg_sys::pg_signal_info);
}

unsafe extern "C-unwind" {
    /// `SetLatch` itself, which a signal handler may call.
    #[link_name = "SetLatch"]
    pub(crate) fn set_latch(latch: *mut pg_sys::Latch);
}

pub(crate) const SIGHUP: c_int = 1;
pub(crate) const SIGINT: c_int = 2;
pub(crate) const SIGTERM: c_int = 15;

/// Whether a SIGHUP is pending; clears it.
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
