//! Settings.
//!
//! A check or assign hook runs in the postmaster too, at each reload, where an
//! error or a failed allocation ends the server. A hook of this crate
//! therefore makes no Rust allocation, reads no `GucSetting`, uses no
//! `GucCheckError` and never raises. pgrx defines a setting without hooks by
//! passing no hook at all.
#![expect(unsafe_code, reason = "calls PostgreSQL")]

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::pg_sys;

/// `pg_argus.enabled`: planning and export run.
pub(crate) static ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);

/// Defines the settings and reserves the prefix.
pub(crate) fn register() {
    GucRegistry::define_bool_guc(
        c"pg_argus.enabled",
        c"Enables planning and export.",
        c"The workers stay registered when this is off.",
        &ENABLED,
        GucContext::Sighup,
        GucFlags::empty(),
    );
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::register_gucs();
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::exporter::register_gucs();

    // SAFETY: called from _PG_init, in the only thread of the process, with a
    // static NUL-terminated string. An ERROR becomes a panic in pgrx's
    // wrapper, which the guard of _PG_init turns back into an ERROR.
    unsafe { pg_sys::MarkGUCPrefixReserved(c"pg_argus".as_ptr()) };
}
