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
use argus_core::http::client::PostError;
use argus_core::http::client::{Client, ClientOptions, Compression};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::getent::{Getent, Options, kill_and_reap};
use argus_core::http::lookup::AddressCache;
use argus_core::http::retry::{
    Action, Class, Failure, Leftover, Request, SendOutcome, Sender, State, Watch,
};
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
///
/// # Safety
///
/// Called once, at the start of a background worker's main function, on
/// its only thread, while the signals are still blocked as the postmaster
/// leaves them, and before anything relies on another SIGTERM handler.
pub(crate) unsafe fn install_handlers() {
    // SAFETY: the caller's guarantee. Both handlers have the signature of
    // pqsigfunc on this major and only set a flag and the latch.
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
    /// How request bodies are encoded.
    pub(crate) compression: Compression,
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
                compression: Compression::Gzip,
            }
        }
    }
}

/// The client of one set of settings. The cache of addresses is kept across
/// a change of the settings that keeps the lookup program: it holds the
/// addresses and the failure memory by host (design 9.1).
struct Transport {
    settings: Settings,
    cache: Arc<AddressCache>,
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
    /// The transport of `settings`, with the cache of `old` when the lookup
    /// program is the same.
    fn new(settings: Settings, wait: &Arc<dyn Wait>, old: Option<&Transport>) -> Transport {
        let cache = match old {
            Some(old) if old.settings.getent == settings.getent => Arc::clone(&old.cache),
            _ => Transport::cache(&settings, wait),
        };
        let sender = Transport::sender(&settings, wait, &cache);
        Transport {
            settings,
            cache,
            sender,
        }
    }

    fn cache(settings: &Settings, wait: &Arc<dyn Wait>) -> Arc<AddressCache> {
        let mut options = Options::new(postmaster_is_init(), &CHILD);
        options.before_spawn = before_spawn;
        if let Some(getent) = &settings.getent {
            options.executables = vec![getent.clone()];
        }
        Arc::new(AddressCache::new(
            Getent::new(Arc::clone(wait), options),
            SystemClock,
            Arc::clone(wait),
            settings.otlp_timeout,
        ))
    }

    /// The sender; `Client::new` sets the attempt limit on the cache.
    fn sender(
        settings: &Settings,
        wait: &Arc<dyn Wait>,
        cache: &Arc<AddressCache>,
    ) -> Result<Sender, String> {
        let url = settings
            .url
            .as_deref()
            .ok_or_else(|| "no endpoint is set".to_owned())?;
        let endpoint = Endpoint::full(url).map_err(|e| format!("invalid endpoint: {e}"))?;
        let client = Client::new(
            ClientOptions {
                endpoint,
                signal: Signal::Metrics,
                compression: settings.compression,
                tls: TlsSettings::default(),
                otlp_timeout: settings.otlp_timeout,
                version: env!("CARGO_PKG_VERSION"),
            },
            Arc::clone(wait),
            Arc::clone(cache),
        )
        .map_err(|e| format!("could not set up the client: {e}"))?;
        Ok(Sender::new(client, Arc::clone(wait), settings.otlp_timeout))
    }
}

/// The text of a failure, for the log.
fn describe(failure: &Failure) -> String {
    match failure {
        Failure::Status(status) => format!("the endpoint answered with status {status}"),
        Failure::Error(error) => error.to_string(),
        Failure::TooLarge => "a point is above the request size limit".to_owned(),
        Failure::Undecodable => "the request cannot be split".to_owned(),
        _ => "no reason was given".to_owned(),
    }
}

/// The condition of design 10.2 that a failure belongs to. Failures of one
/// condition, such as 502 and 503 in turn, or a refused connection and a
/// timeout, are logged once, when the condition starts.
fn kind(failure: &Failure) -> &'static str {
    match failure {
        // The endpoint cannot be reached or does not take data now: the
        // statuses that 9.3 retries, and the errors of the connection.
        Failure::Status(429 | 502 | 503 | 504)
        | Failure::Error(PostError::Connect(_) | PostError::Timeout(_)) => "unavailable",
        Failure::Error(PostError::Tls(_)) => "tls",
        Failure::Error(PostError::Lookup(_) | PostError::LookupUnavailable(_)) => "lookup",
        Failure::Error(_) => "exchange",
        // The last row of 9.3, and a point refused alone.
        Failure::Status(_) => "refused",
        Failure::TooLarge => "too large",
        Failure::Undecodable => "undecodable",
        _ => "other",
    }
}

/// The failure condition of the exporter, logged when it starts or changes
/// kind and when it clears, not at every attempt (design 10.2).
#[derive(Debug, Default)]
struct Condition {
    /// The kind of the failure that was logged last, while it lasts.
    failing: Option<String>,
}

impl Condition {
    fn failed(&mut self, kind: &str, why: &str) {
        if self.failing.as_deref() != Some(kind) {
            self.failing = Some(kind.to_owned());
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::exporter::before_warning();
            warning!("pg_argus: metric export failed: {why}");
        }
    }

    fn failure(&mut self, failure: &Failure) {
        self.failed(kind(failure), &describe(failure));
    }

    fn recovered(&mut self) {
        if self.failing.take().is_some() {
            log!("pg_argus: metric export works again");
        }
    }
}

/// Reads the configuration files again, after a SIGHUP.
fn apply_config_file() {
    // SAFETY: on the only thread, outside a transaction and a critical
    // section; an ERROR ends the worker.
    unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::exporter::reloaded();
}

/// What a send looks at between its steps: a pending reload ends it, and
/// what it left is sent again after the reload (design 9.3), whether or not
/// a setting changed; a failed attempt starts the failure condition at once
/// (10.2), unless it leads to a split.
struct SendWatch<'a> {
    condition: &'a mut Condition,
    /// A reload was taken and applied to the configuration.
    reloaded: bool,
}

impl Watch for SendWatch<'_> {
    fn cancelled(&mut self) -> bool {
        // The wait of the send has reset the latch of the SIGHUP; its flag
        // stays until it is taken here or in the main loop.
        if !self.reloaded && take_reload() {
            apply_config_file();
            self.reloaded = true;
        }
        self.reloaded
    }

    fn attempt_failed(&mut self, class: Class, failure: &Failure) {
        // A 400 or 413 that halves the request is no failure of the export;
        // a point still refused alone is logged when the request ends.
        if class.action != Action::Split {
            self.condition.failure(failure);
        }
    }
}

/// What the sends of one request added up to.
#[derive(Debug, Default)]
struct Totals {
    accepted: u64,
    rejected: u64,
    dropped: u64,
    unsent: u64,
    /// The part of `unsent` that the deadline left: of the unsent points,
    /// only these are undelivered in the sense of design 10.1. Those of a
    /// shutdown are sent again at the next start (9.3).
    expired: u64,
    /// Every send ended in `Done`: nothing was left for later.
    all_done: bool,
    /// A shutdown ended a send.
    stopped: bool,
    last_failure: Option<Failure>,
}

impl Totals {
    fn add(&mut self, sent: &SendOutcome) {
        self.accepted = self.accepted.saturating_add(sent.accepted);
        self.rejected = self.rejected.saturating_add(sent.rejected);
        self.dropped = self.dropped.saturating_add(sent.dropped);
        if sent.last_failure.is_some() {
            self.last_failure.clone_from(&sent.last_failure);
        }
        match sent.state {
            State::Done => {}
            // What a cancel left is sent again.
            State::Cancelled => self.all_done = false,
            State::Stopped => {
                self.stopped = true;
                self.all_done = false;
                self.unsent = self.unsent.saturating_add(sent.unsent);
            }
            State::Expired => {
                self.all_done = false;
                self.unsent = self.unsent.saturating_add(sent.unsent);
                self.expired = self.expired.saturating_add(sent.unsent);
            }
            _ => {
                self.all_done = false;
                self.unsent = self.unsent.saturating_add(sent.unsent);
            }
        }
    }

    /// The outcome for the slot, for a request of `items` points.
    ///
    /// `PartiallyAccepted` carries the points the endpoint rejected; the
    /// dropped ones and those unsent at the deadline go to the counter of
    /// undelivered points, which the slot has no field for.
    fn outcome(&self, items: u64) -> Outcome {
        let delivered =
            self.accepted >= items && self.rejected == 0 && self.dropped == 0 && self.unsent == 0;
        if self.stopped {
            Outcome::Failed
        } else if delivered && self.all_done {
            Outcome::Accepted
        } else if self.accepted > 0 {
            Outcome::PartiallyAccepted {
                accepted: self.accepted,
                rejected: self.rejected,
            }
        } else if self.all_done {
            // Everything was refused or dropped; nothing was left.
            Outcome::Rejected
        } else {
            Outcome::Failed
        }
    }
}

/// The state of the exporter between requests.
struct Worker {
    wait: Arc<dyn Wait>,
    transport: Transport,
    condition: Condition,
}

impl Worker {
    /// Applies a reload: the client is made again when the settings changed.
    fn reload(&mut self) {
        let settings = Settings::current();
        if settings != self.transport.settings {
            self.transport = Transport::new(settings, &self.wait, Some(&self.transport));
        }
    }

    /// Sends a request that the exporter took and records its outcome. As
    /// design 3.4 has it: the outcome, the detach, then the launcher's latch.
    fn handle(&mut self, taken: &Taken) {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Take);
        match Attached::new(taken) {
            Ok(segment) => {
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Attach);
                let outcome = self.send(segment.payload(), taken.deadline);
                self.finish(taken, outcome);
                segment.detach();
            }
            Err(_) => self.finish(taken, Outcome::Failed),
        }
        // `exporter_finish` set the latch already; this wake follows the
        // detach. The launcher destroys a segment only when no process maps
        // it, so the earlier wake does no harm.
        shmem::wake_launcher();
    }

    fn finish(&mut self, taken: &Taken, outcome: Outcome) {
        // False when the slot no longer holds the request: a new launcher
        // has discarded it, and nobody reads the outcome.
        let _recorded = shmem::exporter_finish(Exporter::Metrics, taken.key, outcome);
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::finished(outcome);
    }

    /// Sends `payload` until its deadline. A reload that changes the settings
    /// ends a send; what it left is sent again with the new settings, within
    /// the same deadline (design 9.3).
    fn send(&mut self, payload: &[u8], deadline: Deadline) -> Outcome {
        #[cfg(feature = "test-hooks")]
        crate::test_hooks::exporter::at(crate::test_hooks::exporter::Stage::Send);
        #[cfg(feature = "test-hooks")]
        let body: Cow<'_, [u8]> = crate::test_hooks::exporter::body(payload);
        #[cfg(not(feature = "test-hooks"))]
        let body: Cow<'_, [u8]> = Cow::Borrowed(payload);
        #[cfg(feature = "test-hooks")]
        let max_bytes = crate::test_hooks::exporter::max_bytes().unwrap_or(MAX_REQUEST_BYTES);
        #[cfg(not(feature = "test-hooks"))]
        let max_bytes = MAX_REQUEST_BYTES;
        let items = 1;
        let headers = Headers::default();
        let mut totals = Totals {
            all_done: true,
            ..Totals::default()
        };
        let mut todo: Vec<(Cow<'_, [u8]>, u64)> = vec![(body, items)];
        loop {
            let Worker {
                transport,
                condition,
                ..
            } = self;
            let sender = match &transport.sender {
                Ok(sender) => sender,
                Err(why) => {
                    condition.failed("setup", why);
                    let left: u64 = todo.iter().map(|(_, n)| *n).sum();
                    totals.unsent = totals.unsent.saturating_add(left);
                    totals.all_done = false;
                    break;
                }
            };
            let mut watch = SendWatch {
                condition,
                reloaded: false,
            };
            let mut next = Vec::new();
            for (part, n) in todo {
                if watch.reloaded || totals.stopped {
                    next.push((part, n));
                    continue;
                }
                let sent = sender.send(
                    &Request {
                        body: &part,
                        items: n,
                        max_bytes,
                        signal: Signal::Metrics,
                        deadline,
                        headers: &headers,
                        mode: Interrupt::OnShutdown,
                    },
                    &mut watch,
                );
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::exporter::sent(&sent);
                totals.add(&sent);
                if sent.state == State::Cancelled {
                    match sent.leftover {
                        Leftover::Whole => next.push((part, n)),
                        Leftover::Parts(parts) => next.extend(
                            parts
                                .into_iter()
                                .map(|left| (Cow::Owned(left.body), left.items)),
                        ),
                        _ => {}
                    }
                }
            }
            let reloaded = watch.reloaded;
            // A reload that the watch took is applied also when the send it
            // came in ended otherwise: the main loop no longer sees it.
            if reloaded {
                self.reload();
            }
            if totals.stopped || next.is_empty() {
                break;
            }
            if !reloaded {
                // Only a reload cancels; what a cancel without one would
                // leave counts as not sent.
                let left: u64 = next.iter().map(|(_, n)| *n).sum();
                totals.unsent = totals.unsent.saturating_add(left);
                break;
            }
            todo = next;
            totals.all_done = true;
        }
        self.account(&totals);
        totals.outcome(items)
    }

    /// Counts what was not delivered, as design 10.1 has it (dropped alone,
    /// above the limit or with a request, and unsent at the deadline), and
    /// logs the condition.
    fn account(&mut self, totals: &Totals) {
        shmem::Counters::add_n(
            &shmem::COUNTERS.get().undelivered,
            Exporter::Metrics,
            totals.dropped.saturating_add(totals.expired),
        );
        if totals.stopped {
            return;
        }
        match (&totals.last_failure, totals.all_done) {
            // A status of the last row of 9.3, or a point alone above the
            // limit: the request was dropped.
            (Some(failure), true) if totals.dropped > 0 => self.condition.failure(failure),
            // Delivered; points that the endpoint listed in partial_success
            // are its verdict on the data, not a failure of the export.
            (_, true) => self.condition.recovered(),
            (Some(failure), false) => self.condition.failure(failure),
            (None, false) => {}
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
///
/// # Safety
///
/// Called on the process's only thread, outside a critical section, with no
/// LWLock held and no Rust state that an exit callback reads half written.
unsafe fn exit() {
    // SAFETY: the caller's guarantee.
    unsafe { pg_sys::proc_exit(1) }
}

/// The main function of the metrics exporter.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_metrics_exporter_main(_arg: pg_sys::Datum) {
    // SAFETY: first thing in the worker's main function, signals blocked.
    unsafe { install_handlers() };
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
    let transport = Transport::new(Settings::current(), &wait, None);
    let mut worker = Worker {
        wait,
        transport,
        condition: Condition::default(),
    };
    loop {
        if shutdown_pending() {
            // SAFETY: the main loop holds no lock and is between requests.
            unsafe { exit() };
        }
        if take_reload() {
            apply_config_file();
            worker.reload();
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
