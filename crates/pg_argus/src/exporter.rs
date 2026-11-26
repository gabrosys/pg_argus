//! The metrics exporter (design sections 3.1, 3.4 and 9).
//!
//! A static background worker without a database connection. It takes the
//! requests that the launcher puts into its hand-off slot, sends them with
//! argus-core's [`Sender`] and writes the outcome back. Every wait goes
//! through [`PgWait`]; a name lookup runs `getent` in a child process, whose
//! PID [`CHILD`] holds for the exit callback.
//!
//! - SIGTERM runs PostgreSQL's `SignalHandlerForShutdownRequest`, which sets
//!   a flag and the latch, never `die`: a handler that raised FATAL between
//!   the start of a child and the store of its PID would leave the child.
//!   SIGHUP runs `SignalHandlerForConfigReload`. Both are installed before
//!   the signals are unblocked; SIGCHLD keeps its default action, so the
//!   exporter reaps its child itself.
//! - An ERROR is not caught anywhere, a wait included: it ends the worker
//!   with exit code 1, and the postmaster restarts it after 10 s.
//! - The exporter never waits for another worker.
#![expect(
    unsafe_code,
    reason = "signal handlers, exit callbacks and the main function of a worker"
)]

mod descriptors;

use std::borrow::Cow;
use std::ffi::c_int;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicI32;
use std::time::Duration;

use argus_core::clock::{Deadline, SystemClock};
use argus_core::handoff::Outcome;
use argus_core::http::client::{Client, ClientOptions, Compression};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::getent::{Getent, Options, kill_and_reap};
use argus_core::http::lookup::AddressCache;
use argus_core::http::retry::{Failure, Request, SendOutcome, Sender, State};
use argus_core::http::tls::TlsSettings;
use argus_core::http::wait::{Interrupt, Wait};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::prelude::*;

use crate::shmem::{self, Attached, Exporter, Taken};
use crate::wait::{PgWait, shutdown_pending};

pub(crate) use descriptors::close_on_exec;
#[cfg(feature = "test-hooks")]
pub(crate) use descriptors::{Method, close_on_exec_with, close_range};

/// The PID of the lookup child that is not reaped yet, else 0.
pub(crate) static CHILD: AtomicI32 = AtomicI32::new(0);

/// How long the exit callback waits for a killed child (design 9.1).
const EXIT_REAP: Duration = Duration::from_millis(100);

/// `pg_argus.otlp_timeout` until the settings of section 4.6 exist: the
/// lower of 10 s and half the export interval, whose default is 30 s.
pub(crate) const OTLP_TIMEOUT: Duration = Duration::from_secs(10);

/// `pg_argus.otlp_max_request_bytes` by default (section 4.6).
const MAX_REQUEST_BYTES: usize = 16_000_000;

/// The name of the worker, which is its process title.
pub(crate) const NAME: &str = "pg_argus metrics exporter";

/// Registers the metrics exporter: a static worker without a database,
/// restarted 10 s after it exits with code 1.
pub(crate) fn register() {
    BackgroundWorkerBuilder::new(NAME)
        .set_type(NAME)
        .set_library("pg_argus")
        .set_function("pg_argus_metrics_exporter_main")
        .enable_shmem_access(None)
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(Some(Duration::from_secs(10)))
        .load();
}

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handlers themselves, not the guarded wrappers of pgrx.
    #[link_name = "SignalHandlerForShutdownRequest"]
    fn on_shutdown_request(signal: c_int);
    #[link_name = "SignalHandlerForConfigReload"]
    fn on_config_reload(signal: c_int);
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handlers themselves, not the guarded wrappers of pgrx.
    #[link_name = "SignalHandlerForShutdownRequest"]
    fn on_shutdown_request(signal: c_int, info: *const pg_sys::pg_signal_info);
    #[link_name = "SignalHandlerForConfigReload"]
    fn on_config_reload(signal: c_int, info: *const pg_sys::pg_signal_info);
}

const SIGHUP: c_int = 1;
const SIGTERM: c_int = 15;

/// Installs the handlers of SIGTERM and SIGHUP, then unblocks the signals.
/// Called first by the main function of the exporter and of its test
/// workers.
pub(crate) fn install_handlers() {
    // SAFETY: at the start of a worker, on its only thread, while the
    // postmaster's mask still blocks the signals. Both handlers have the
    // signature of pqsigfunc on this major and only set a flag and the latch.
    unsafe {
        pg_sys::pqsignal_be(SIGTERM, Some(on_shutdown_request));
        pg_sys::pqsignal_be(SIGHUP, Some(on_config_reload));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// Kills and reaps a lookup child that is left when the process ends, by
/// FATAL or after the postmaster's death. It allocates nothing.
#[pg_guard]
unsafe extern "C-unwind" fn kill_child(_code: c_int, _arg: pg_sys::Datum) {
    kill_and_reap(&CHILD, EXIT_REAP);
}

/// What the exporter sends to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    /// The full metrics URL; none while export is off.
    pub(crate) url: Option<String>,
    /// The program that looks names up, when not `getent`.
    pub(crate) getent: Option<PathBuf>,
    /// The limit of one attempt.
    pub(crate) otlp_timeout: Duration,
}

impl Settings {
    /// The settings of this server. The settings of section 4.6 are not
    /// defined yet, so export is off unless a test sets an endpoint.
    fn current() -> Settings {
        #[cfg(feature = "test-hooks")]
        {
            crate::test_hooks::exporter::settings()
        }
        #[cfg(not(feature = "test-hooks"))]
        {
            Settings {
                url: None,
                getent: None,
                otlp_timeout: OTLP_TIMEOUT,
            }
        }
    }
}

/// The client of one set of settings, and the cache of addresses that
/// outlives it.
struct Transport {
    settings: Settings,
    sender: Result<Sender, String>,
}

/// Whether the postmaster is PID 1: no lookup starts then (design 9.1).
fn postmaster_is_init() -> bool {
    // SAFETY: set before any child process starts and never changed.
    unsafe { pg_sys::PostmasterPid == 1 }
}

/// Runs before each start of a lookup child.
fn before_spawn() -> Result<(), String> {
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::exporter::before_spawn();
    close_on_exec().map(|_| ())
}

impl Transport {
    fn new(settings: Settings, wait: &Arc<dyn Wait>) -> Transport {
        let sender = Transport::sender(&settings, wait);
        Transport { settings, sender }
    }

    fn sender(settings: &Settings, wait: &Arc<dyn Wait>) -> Result<Sender, String> {
        let url = settings
            .url
            .as_deref()
            .ok_or_else(|| "no endpoint is set".to_owned())?;
        let endpoint = Endpoint::full(url).map_err(|e| format!("invalid endpoint: {e}"))?;
        let mut options = Options::new(postmaster_is_init(), &CHILD);
        options.before_spawn = before_spawn;
        if let Some(getent) = &settings.getent {
            options.executables = vec![getent.clone()];
        }
        let cache = Arc::new(AddressCache::new(
            Getent::new(Arc::clone(wait), options),
            SystemClock,
            Arc::clone(wait),
            settings.otlp_timeout,
        ));
        let client = Client::new(
            ClientOptions {
                endpoint,
                signal: Signal::Metrics,
                compression: Compression::Gzip,
                tls: TlsSettings::default(),
                otlp_timeout: settings.otlp_timeout,
                version: env!("CARGO_PKG_VERSION"),
            },
            Arc::clone(wait),
            cache,
        )
        .map_err(|e| format!("could not set up the client: {e}"))?;
        Ok(Sender::new(client, Arc::clone(wait), settings.otlp_timeout))
    }
}

/// The text of a failure, for the log.
fn describe(failure: Option<&Failure>) -> String {
    match failure {
        Some(Failure::Status(status)) => format!("the endpoint answered with status {status}"),
        Some(Failure::Error(error)) => error.to_string(),
        Some(Failure::TooLarge) => "a point is above the request size limit".to_owned(),
        Some(Failure::Undecodable) => "the request cannot be split".to_owned(),
        Some(_) | None => "no reason was given".to_owned(),
    }
}

/// The outcome for the slot. A request has one item until the slot carries
/// the number of points.
pub(crate) fn outcome(sent: &SendOutcome, items: u64) -> Outcome {
    let refused = sent.rejected.saturating_add(sent.dropped);
    match sent.state {
        State::Done if sent.accepted >= items => Outcome::Accepted,
        State::Done if sent.accepted == 0 => Outcome::Rejected,
        _ if sent.accepted > 0 => Outcome::PartiallyAccepted {
            accepted: sent.accepted,
            rejected: refused,
        },
        _ => Outcome::Failed,
    }
}

/// The state of the exporter between requests.
struct Worker {
    wait: Arc<dyn Wait>,
    transport: Transport,
    /// Whether the last request failed, so that a failure is logged when it
    /// starts and when it clears (design 10.2).
    failing: bool,
}

impl Worker {
    /// Applies a reload: the client is made again when the settings changed.
    fn reload(&mut self) {
        let settings = Settings::current();
        if settings != self.transport.settings {
            self.transport = Transport::new(settings, &self.wait);
        }
    }

    /// Sends a request that the exporter took and records its outcome.
    fn handle(&mut self, taken: &Taken) {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Take);
        let outcome = match Attached::new(taken) {
            Ok(segment) => {
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Attach);
                let outcome = self.send(segment.payload(), taken.deadline);
                segment.detach();
                outcome
            }
            Err(_) => Outcome::Failed,
        };
        // False when the slot no longer holds the request: a new launcher
        // has discarded it, and nobody reads the outcome.
        let _recorded = shmem::exporter_finish(Exporter::Metrics, taken.key, outcome);
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::finished(outcome);
    }

    fn send(&mut self, payload: &[u8], deadline: Deadline) -> Outcome {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Send);
        let sender = match &self.transport.sender {
            Ok(sender) => sender,
            Err(why) => {
                let why = why.clone();
                self.failed(&why);
                return Outcome::Failed;
            }
        };
        #[cfg(feature = "test-hooks")]
        let body: Cow<'_, [u8]> = crate::test_hooks::exporter::body(payload);
        #[cfg(not(feature = "test-hooks"))]
        let body: Cow<'_, [u8]> = Cow::Borrowed(payload);
        let headers = Headers::default();
        let sent = sender.send(
            &Request {
                body: &body,
                items: 1,
                max_bytes: MAX_REQUEST_BYTES,
                signal: Signal::Metrics,
                deadline,
                headers: &headers,
                mode: Interrupt::OnShutdown,
            },
            &mut (),
        );
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::sent(&sent);
        let outcome = outcome(&sent, 1);
        match outcome {
            Outcome::Failed if sent.state != State::Stopped => {
                self.failed(&describe(sent.last_failure.as_ref()));
            }
            Outcome::Failed => {}
            _ => self.recovered(),
        }
        outcome
    }

    fn failed(&mut self, why: &str) {
        if !self.failing {
            self.failing = true;
            warning!("pg_argus: metric export failed: {why}");
        }
    }

    fn recovered(&mut self) {
        if self.failing {
            self.failing = false;
            log!("pg_argus: metric export works again");
        }
    }
}

/// Waits for the latch or the postmaster's death, and resets the latch.
fn wait_for_work() {
    // SAFETY: MyLatch is this process's latch; the wait has no timeout and
    // watches the postmaster.
    unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            (pg_sys::WL_LATCH_SET | pg_sys::WL_EXIT_ON_PM_DEATH) as c_int,
            -1,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
}

/// Whether a SIGHUP is pending; clears it.
fn take_reload() -> bool {
    // SAFETY: a sig_atomic_t that the SIGHUP handler of this process sets;
    // only this thread clears it.
    unsafe {
        let pending = (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0;
        if pending {
            (&raw mut pg_sys::ConfigReloadPending).write_volatile(0);
        }
        pending
    }
}

/// Ends the process with exit code 1, which the postmaster restarts. It does
/// not return.
fn exit() {
    // SAFETY: on the only thread, outside a critical section, holding no
    // lock and no Rust state that an exit callback reads.
    unsafe { pg_sys::proc_exit(1) }
}

/// The main function of the metrics exporter.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_metrics_exporter_main(_arg: pg_sys::Datum) {
    install_handlers();
    // Descriptors that the postmaster inherited from its starter; checked
    // again before each start of a child.
    if let Err(why) = close_on_exec() {
        warning!("pg_argus: {why}");
    }
    // SAFETY: on the only thread, before any child exists; the callback is
    // guarded and has the signature of pg_on_exit_callback.
    unsafe { pg_sys::on_proc_exit(Some(kill_child), pg_sys::Datum::from(0_usize)) };
    shmem::exporter_start(Exporter::Metrics);
    // SAFETY: the main function of the worker, after the handler of SIGTERM.
    let wait: Arc<dyn Wait> = Arc::new(unsafe { PgWait::new() });
    let transport = Transport::new(Settings::current(), &wait);
    let mut worker = Worker {
        wait,
        transport,
        failing: false,
    };
    loop {
        if shutdown_pending() {
            exit();
        }
        if take_reload() {
            // SAFETY: on the only thread, outside a transaction; an ERROR
            // ends the worker.
            unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
            worker.reload();
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::exporter::reloaded();
        }
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::on_wake();
        if let Some(taken) = shmem::exporter_take(Exporter::Metrics) {
            worker.handle(&taken);
            // The state is read again before the next wait.
            continue;
        }
        wait_for_work();
        pgrx::check_for_interrupts();
    }
}
