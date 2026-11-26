//! Settings. A check or assign hook also runs in the postmaster, where an
//! error or a failed allocation ends the server: it must not allocate or raise.
#![expect(unsafe_code, reason = "calls PostgreSQL")]

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::pg_sys;

pub(crate) static ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);

pub(crate) fn register() {
    GucRegistry::define_bool_guc(
        c"pg_argus.enabled",
        c"Enables planning and export.",
        c"The workers stay registered when this is off.",
        &ENABLED,
        GucContext::Sighup,
        GucFlags::empty(),
    );
    crate::hooks::register_gucs();
    crate::hooks::exporter::register_gucs();

    // SAFETY: called from _PG_init, in the only thread of the process, with a
    // static NUL-terminated string. An ERROR becomes a panic in pgrx's
    // wrapper, which the guard of _PG_init turns back into an ERROR.
    unsafe { pg_sys::MarkGUCPrefixReserved(c"pg_argus".as_ptr()) };
}
