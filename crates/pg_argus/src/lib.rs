//! pg_argus: exports PostgreSQL metrics and logs over OTLP.

#![deny(clippy::undocumented_unsafe_blocks)]

mod alloc;
mod collector;
mod exporter;
mod guc;
mod job;
mod launcher;
mod shmem;
#[cfg(feature = "test-hooks")]
mod test_hooks;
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
    register_workers();
}

/// Registers the static background workers.
pub(crate) fn register_workers() {
    launcher::register_launcher();
    // A build with the test hooks registers the exporter only when a test
    // asks for it.
    #[cfg(feature = "test-hooks")]
    let exporter = test_hooks::exporter::register();
    #[cfg(not(feature = "test-hooks"))]
    let exporter = true;
    if exporter {
        exporter::register();
    }
}

/// Whether PostgreSQL is loading `shared_preload_libraries`.
#[expect(unsafe_code, reason = "reads a variable of PostgreSQL")]
fn preloading() -> bool {
    // SAFETY: a plain bool that only the single thread of the process writes.
    unsafe { pg_sys::process_shared_preload_libraries_in_progress }
}
