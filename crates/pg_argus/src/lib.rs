//! pg_argus: exports PostgreSQL metrics and logs over OTLP.

#![deny(clippy::undocumented_unsafe_blocks)]
// The lints of `clippy.toml`, which forbid what allocates, formats, logs or
// panics, apply only to the code that runs under an LWLock: `shmem` and the
// lock of the test collector deny them.
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types
)]

// A panic must unwind: an abort is a crash for the postmaster (design S1).
#[cfg(panic = "abort")]
compile_error!("pg_argus must be built with panic = \"unwind\" (design S1)");

mod alloc;
mod collector;
mod exporter;
mod guc;
#[cfg(not(feature = "test-hooks"))]
mod hooks;
mod job;
mod launcher;
mod shmem;
mod signals;
#[cfg(feature = "test-hooks")]
mod test_hooks;
#[cfg(feature = "test-hooks")]
use test_hooks as hooks;
mod wait;

use pgrx::prelude::*;

::pgrx::pg_module_magic!(name, version);

// Without this statement CREATE EXTENSION would succeed on a server that did
// not preload the library.
extension_sql!("LOAD 'MODULE_PATHNAME';", name = "load_library");

/// Entry point of the library, called by PostgreSQL when it loads it.
#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    if !preloading() {
        ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            "pg_argus must be loaded via \"shared_preload_libraries\""
        );
    }
    guc::register();
    shmem::init();
    exporter::read_subreaper_flag();
    register_workers();
}

/// Registers the static background workers.
pub(crate) fn register_workers() {
    launcher::register_launcher();
    // A build with the test hooks registers the exporter only when a test
    // asks for it.
    if hooks::exporter::register() {
        exporter::register();
    }
}

/// The report of a caught ERROR, of PostgreSQL or of a panic.
pub(crate) fn caught_report(
    caught: &pg_sys::panic::CaughtError,
) -> &pg_sys::panic::ErrorReportWithLevel {
    match caught {
        pg_sys::panic::CaughtError::PostgresError(report)
        | pg_sys::panic::CaughtError::ErrorReport(report)
        | pg_sys::panic::CaughtError::RustPanic {
            ereport: report, ..
        } => report,
    }
}

/// Whether PostgreSQL is loading `shared_preload_libraries`.
#[expect(unsafe_code, reason = "reads a variable of PostgreSQL")]
fn preloading() -> bool {
    // SAFETY: a plain bool that only the single thread of the process writes.
    unsafe { pg_sys::process_shared_preload_libraries_in_progress }
}
