//! A SIGTERM during `AbortCurrentTransaction`: `die` runs while the abort holds
//! interrupts, so the process must end at its next interrupt check, exit code 1.

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use pgrx::prelude::*;

static ARMED: AtomicBool = AtomicBool::new(false);

pub(crate) fn register() {
    // SAFETY: a guarded function with the signature of XactCallback, on the
    // process's only thread.
    unsafe { pg_sys::RegisterXactCallback(Some(term_at_abort), std::ptr::null_mut()) };
}

pub(crate) fn arm() {
    ARMED.store(true, SeqCst);
}

#[pg_guard]
unsafe extern "C-unwind" fn term_at_abort(event: pg_sys::XactEvent::Type, _arg: *mut c_void) {
    if event == pg_sys::XactEvent::XACT_EVENT_ABORT && ARMED.swap(false, SeqCst) {
        // SAFETY: a signal to this process. Its handler, `die`, only sets
        // flags and the latch; kill returns after the handler has run.
        unsafe {
            libc::kill(pg_sys::MyProcPid, libc::SIGTERM);
        }
        // The abort holds interrupts, so this line cannot act on the signal.
        log!("pg_argus test: SIGTERM sent during the abort");
    }
}
