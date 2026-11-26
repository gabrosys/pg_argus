//! A SIGTERM that arrives while `AbortCurrentTransaction` runs.
//!
//! A process registers [`register`] once; after [`arm`], its next
//! transaction abort calls the XACT_EVENT_ABORT callback, which sends SIGTERM
//! to the process itself. `die` then runs inside the abort, which holds
//! interrupts, and the process must end at its next interrupt check with
//! exit code 1.

use std::ffi::{c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use pgrx::prelude::*;

/// The next abort of this process sends the signal.
static ARMED: AtomicBool = AtomicBool::new(false);

// pgrx binds neither; signal.h, pid_t is an int on the supported systems.
unsafe extern "C" {
    fn kill(pid: c_int, signal: c_int) -> c_int;
}

/// Registers the callback in this process.
pub(crate) fn register() {
    // SAFETY: a guarded function with the signature of XactCallback, on the
    // process's only thread.
    unsafe { pg_sys::RegisterXactCallback(Some(term_at_abort), std::ptr::null_mut()) };
}

/// The next transaction abort of this process sends it SIGTERM.
pub(crate) fn arm() {
    ARMED.store(true, SeqCst);
}

#[pg_guard]
unsafe extern "C-unwind" fn term_at_abort(event: pg_sys::XactEvent::Type, _arg: *mut c_void) {
    if event == pg_sys::XactEvent::XACT_EVENT_ABORT && ARMED.swap(false, SeqCst) {
        // SAFETY: a signal to this process. Its handler, `die`, only sets
        // flags and the latch; kill returns after the handler has run.
        unsafe {
            kill(pg_sys::MyProcPid, pg_sys::SIGTERM.cast_signed());
        }
        // The abort holds interrupts, so this line cannot act on the signal.
        log!("pg_argus test: SIGTERM sent during the abort");
    }
}
