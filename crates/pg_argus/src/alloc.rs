//! Global allocator that ends the process with FATAL when an allocation fails.
//!
//! Rust's default is to abort, which the postmaster treats as a crash of the
//! whole server.
#![expect(
    unsafe_code,
    reason = "implements GlobalAlloc and reports to PostgreSQL"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::ffi::{c_char, c_int};

use pgrx::pg_sys;

// pgrx binds neither errstart nor errfinish, and its error reports unwind,
// which an allocator must not do. Signatures: utils/elog.h and storage/ipc.h,
// the same on 18 and 19.
unsafe extern "C-unwind" {
    fn errstart(elevel: c_int, domain: *const c_char) -> bool;
    fn errcode(sqlerrcode: c_int) -> c_int;
    fn errmsg(fmt: *const c_char, ...) -> c_int;
    fn errdetail(fmt: *const c_char, ...) -> c_int;
    fn errfinish(filename: *const c_char, lineno: c_int, funcname: *const c_char);
    fn proc_exit(code: c_int) -> !;
}

/// The system allocator, with FATAL instead of a null pointer.
pub(crate) struct PgFatalAlloc;

#[global_allocator]
pub(crate) static ALLOC: PgFatalAlloc = PgFatalAlloc;

#[cold]
fn fatal(size: usize) -> ! {
    // SAFETY: an allocation happens on the single thread of a PostgreSQL
    // process, after its ErrorContext exists: PostgreSQL loads this library
    // later. The format strings match their arguments, and errmsg copies into
    // ErrorContext, which is preallocated. FATAL ends the process inside
    // errfinish, through proc_exit, without a longjmp or an unwind (PANIC,
    // which errstart makes of it in a critical section, ends it too). Nothing
    // that errfinish runs can lower that, because errstart raises every nested
    // report to the level of the one in progress. So errfinish does not
    // return; proc_exit gives the function its type.
    unsafe {
        if errstart(pg_sys::FATAL as c_int, std::ptr::null()) {
            errcode(pg_sys::ERRCODE_OUT_OF_MEMORY as c_int);
            errmsg(c"pg_argus: out of memory".as_ptr());
            errdetail(c"Failed on request of size %zu.".as_ptr(), size);
            errfinish(
                c"alloc.rs".as_ptr(),
                line!().cast_signed(),
                c"fatal".as_ptr(),
            );
        }
        proc_exit(1)
    }
}

/// Passes `block` through, and ends the process when it is null.
#[inline]
fn checked(block: *mut u8, size: usize) -> *mut u8 {
    if block.is_null() {
        fatal(size);
    }
    block
}

/// Fault injection of the server tests.
#[inline]
fn injected_failure() -> bool {
    #[cfg(feature = "test-hooks")]
    return crate::test_hooks::allocation_fails();
    #[cfg(not(feature = "test-hooks"))]
    false
}

// SAFETY: every method calls the one of System with the arguments it got, and
// returns its result, or ends the process. None unwinds: see `fatal`.
unsafe impl GlobalAlloc for PgFatalAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if injected_failure() {
            return checked(std::ptr::null_mut(), layout.size());
        }
        // SAFETY: the caller keeps the contract of `alloc`.
        checked(unsafe { System.alloc(layout) }, layout.size())
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if injected_failure() {
            return checked(std::ptr::null_mut(), layout.size());
        }
        // SAFETY: the caller keeps the contract of `alloc_zeroed`.
        checked(unsafe { System.alloc_zeroed(layout) }, layout.size())
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if injected_failure() {
            return checked(std::ptr::null_mut(), new_size);
        }
        // SAFETY: the caller keeps the contract of `realloc`.
        checked(unsafe { System.realloc(block, layout, new_size) }, new_size)
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // SAFETY: the caller keeps the contract of `dealloc`.
        unsafe { System.dealloc(block, layout) }
    }
}
