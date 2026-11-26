//! The hook points of the server tests in a build without them: each does
//! nothing, or gives what the code does without a test. A build with the
//! `test-hooks` feature uses `test_hooks` under this name instead.

/// Allocations of this process fail.
#[inline]
pub(crate) fn allocation_fails() -> bool {
    false
}

#[inline]
pub(crate) fn register_gucs() {}

pub(crate) mod launcher {
    use std::time::Duration;

    use crate::launcher::{Catalogs, Failure, Launcher};

    #[inline]
    pub(crate) fn init() {}
    /// The SIGTERM handler of the launcher.
    #[inline]
    pub(crate) fn sigterm_handler() -> pgrx::pg_sys::pqsigfunc {
        Some(crate::signals::die)
    }
    #[inline]
    pub(crate) fn keep_timeouts() -> bool {
        false
    }
    #[inline]
    pub(crate) fn skip_acl() -> bool {
        false
    }
    #[inline]
    pub(crate) fn acl_called() {}
    #[inline]
    pub(crate) fn checks_interrupts() -> bool {
        true
    }
    #[inline]
    pub(crate) fn rounds_run() -> bool {
        true
    }
    #[inline]
    pub(crate) fn pending() -> bool {
        false
    }
    #[inline]
    pub(crate) fn plan_interval() -> Option<Duration> {
        None
    }
    #[inline]
    pub(crate) fn tick(timeout: Duration) -> Duration {
        timeout
    }
    #[inline]
    pub(crate) fn started(_epoch: u64) {}
    #[inline]
    pub(crate) fn hold_start() {}
    #[inline]
    pub(crate) fn reloaded() {}
    #[inline]
    pub(crate) fn in_round() {}
    #[inline]
    pub(crate) fn in_scan() {}
    #[inline]
    pub(crate) fn round_ended(_launcher: &Launcher, _result: &Result<Catalogs, Failure>) {}
    #[inline]
    pub(crate) fn on_wake() {}
    #[inline]
    pub(crate) fn logged(_took: Duration) {}
}

pub(crate) mod exporter {
    use std::borrow::Cow;
    use std::ffi::c_int;

    use argus_core::handoff::Outcome;
    use argus_core::http::retry::SendOutcome;

    use crate::exporter::{Method, Settings};

    /// Where a fault of the exporter fires.
    #[derive(Debug, Clone, Copy)]
    pub(crate) enum Stage {
        Take,
        Attach,
        Send,
    }

    /// The SIGTERM handler of the exporter.
    #[inline]
    pub(crate) fn sigterm_handler() -> pgrx::pg_sys::pqsigfunc {
        Some(crate::signals::on_shutdown_request)
    }
    #[inline]
    pub(crate) fn stopping() {}

    /// Whether the exporter is registered.
    #[inline]
    pub(crate) fn register() -> bool {
        true
    }
    #[inline]
    pub(crate) fn register_gucs() {}
    #[inline]
    pub(crate) fn settings() -> Option<Settings> {
        None
    }
    #[inline]
    pub(crate) fn close_on_exec() -> Option<Result<Method, String>> {
        None
    }
    #[inline]
    pub(crate) fn before_spawn() {}
    #[inline]
    pub(crate) fn reloaded() {}
    #[inline]
    pub(crate) fn on_wake() {}
    #[inline]
    pub(crate) fn at(_stage: Stage) {}
    #[inline]
    pub(crate) fn body(payload: &[u8]) -> Cow<'_, [u8]> {
        Cow::Borrowed(payload)
    }
    #[inline]
    pub(crate) fn sent(_sent: &SendOutcome) {}
    #[inline]
    pub(crate) fn finished(_outcome: Outcome) {}
    #[inline]
    pub(crate) fn in_wait(_socket: c_int) {}
    #[inline]
    pub(crate) fn latch_reset() {}
}

pub(crate) mod collector {
    #[inline]
    pub(crate) fn after_start() {}
    #[inline]
    pub(crate) fn interrupt_checked() {}
}

pub(crate) mod handoff {
    #[inline]
    pub(crate) fn init_shmem() {}
}
