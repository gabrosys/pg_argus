//! The hook points of the server tests, as no-ops; the `test-hooks` feature
//! uses `test_hooks` under this name instead.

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
    #[inline]
    pub(crate) fn sigterm_handler() -> pgrx::pg_sys::pqsigfunc {
        Some(crate::signals::die)
    }
    #[inline]
    pub(crate) fn sighup_handler() -> pgrx::pg_sys::pqsigfunc {
        Some(crate::signals::on_config_reload)
    }
    #[inline]
    pub(crate) fn round_timeout(timeout: Duration) -> Duration {
        timeout
    }
    #[inline]
    pub(crate) fn round_scheduled(_interval: Duration) {}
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
    pub(crate) fn exports_start() -> bool {
        true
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
    pub(crate) fn run_started(_database: &str) {}
    #[inline]
    pub(crate) fn collector_ended(
        _connected: Option<argus_core::clock::Mono>,
        _terminated: bool,
        _at: argus_core::clock::Mono,
    ) {
    }
    #[inline]
    pub(crate) fn result_decoded() {}
    #[inline]
    pub(crate) fn result_released() {}
    #[inline]
    pub(crate) fn reads_queues() -> bool {
        true
    }
    #[inline]
    pub(crate) fn observe(_launcher: &Launcher) {}
    #[inline]
    pub(crate) fn on_wake() {}
    #[inline]
    pub(crate) fn checked() {}
    #[inline]
    pub(crate) fn wait_begins() {}
    #[inline]
    pub(crate) fn wait_ends() {}
    #[inline]
    pub(crate) fn request_encoded() {}
    #[inline]
    pub(crate) fn logged(_took: Duration) {}
    #[inline]
    pub(crate) fn dsm_size(_purpose: crate::segment::Purpose, size: usize) -> usize {
        size
    }
}

pub(crate) mod export {
    #[inline]
    pub(crate) fn offer_refused(_id: u64, _body: &[u8]) -> bool {
        false
    }
}

pub(crate) mod exporter {
    use std::borrow::Cow;
    use std::ffi::c_int;

    use argus_core::handoff::Outcome;
    use argus_core::http::retry::SendOutcome;

    use crate::exporter::{Method, Settings};

    #[derive(Debug, Clone, Copy)]
    pub(crate) enum Stage {
        Take,
        Attach,
        Send,
    }

    #[inline]
    pub(crate) fn sigterm_handler() -> pgrx::pg_sys::pqsigfunc {
        Some(crate::signals::on_shutdown_request)
    }
    #[inline]
    pub(crate) fn stopping() {}

    #[inline]
    pub(crate) fn register() -> bool {
        true
    }
    #[inline]
    pub(crate) fn register_gucs() {}
    #[inline]
    pub(crate) fn adjust(_settings: &mut Settings) {}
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
    #[inline]
    pub(crate) fn before_attach() {}
    #[inline]
    pub(crate) fn label_rejected_raw() {}
    #[inline]
    pub(crate) fn before_end(_database: &str) {}
}

pub(crate) mod handoff {
    #[inline]
    pub(crate) fn init_shmem() {}
}
