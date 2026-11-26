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
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::Relaxed};
use std::time::Duration;

use argus_core::clock::{Deadline, SystemClock};
use argus_core::export::{Condition, Log, Totals};
use argus_core::handoff::Outcome;
use argus_core::http::client::{Client, ClientOptions, Compression};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::getent::{Getent, Options, kill_and_reap};
use argus_core::http::lookup::{AddressCache, HostName, Lookup, LookupError};
use argus_core::http::retry::{Action, Class, Failure, Leftover, Request, Sender, State, Watch};
use argus_core::http::tls::TlsSettings;
use argus_core::http::wait::{Interrupt, Wait};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::prelude::*;

use crate::hooks::exporter as hooks;
use crate::shmem::{self, Attached, Exporter, Taken};
use crate::signals;
use crate::wait::{PgWait, shutdown_pending};

pub(crate) use descriptors::{Method, close_on_exec};
#[cfg(feature = "test-hooks")]
pub(crate) use descriptors::{close_on_exec_with, close_range};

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
        pg_sys::pqsignal_be(signals::SIGTERM, hooks::sigterm_handler());
        pg_sys::pqsignal_be(signals::SIGHUP, Some(signals::on_config_reload));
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
        hooks::settings().unwrap_or(Settings {
            url: None,
            getent: None,
            otlp_timeout: OTLP_TIMEOUT,
            compression: Compression::Gzip,
        })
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

/// Whether the postmaster is a child subreaper, read once in `_PG_init`,
/// which the postmaster runs: it adopts orphans as PID 1 does, so no lookup
/// starts either (design 9.1).
static POSTMASTER_IS_SUBREAPER: AtomicBool = AtomicBool::new(false);

/// Reads the subreaper flag of the calling process, the postmaster, for
/// the exporters that it starts later.
pub(crate) fn read_subreaper_flag() {
    let mut flag: libc::c_int = 0;
    // SAFETY: PR_GET_CHILD_SUBREAPER writes an int through the pointer,
    // which points to `flag`; the other arguments are not read.
    let read = unsafe {
        libc::prctl(
            libc::PR_GET_CHILD_SUBREAPER,
            &raw mut flag,
            0_u64,
            0_u64,
            0_u64,
        )
    };
    POSTMASTER_IS_SUBREAPER.store(read == 0 && flag != 0, Relaxed);
}

/// The lookup of a postmaster that is a child subreaper: refused, as the
/// lookup of a postmaster that is PID 1 is.
#[derive(Debug)]
struct Refused;

impl Lookup for Refused {
    fn lookup(&self, _host: &HostName, _limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        Err(LookupError::Unavailable(
            "the postmaster is a child subreaper".to_owned(),
        ))
    }
}

/// Runs before each start of a lookup child.
fn before_spawn() -> Result<(), String> {
    hooks::before_spawn();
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
        let cache = if POSTMASTER_IS_SUBREAPER.load(Relaxed) {
            AddressCache::new(
                Refused,
                SystemClock,
                Arc::clone(wait),
                settings.otlp_timeout,
            )
        } else {
            AddressCache::new(
                Getent::new(Arc::clone(wait), options),
                SystemClock,
                Arc::clone(wait),
                settings.otlp_timeout,
            )
        };
        Arc::new(cache)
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

/// Writes what the failure condition logs (design 10.2).
fn write(log: Option<Log>) {
    match log {
        Some(Log::Failed(why)) => warning!("pg_argus: metric export failed: {why}"),
        Some(Log::Recovered) => log!("pg_argus: metric export works again"),
        None => {}
    }
}

/// Reads the configuration files again, after a SIGHUP.
fn apply_config_file() {
    // SAFETY: on the only thread, outside a transaction and a critical
    // section; an ERROR ends the worker.
    unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
    hooks::reloaded();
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
        if !self.reloaded && signals::take_reload() {
            apply_config_file();
            self.reloaded = true;
        }
        self.reloaded
    }

    fn attempt_failed(&mut self, class: Class, failure: &Failure) {
        // A 400 or 413 that halves the request is no failure of the export;
        // a point still refused alone is logged when the request ends.
        if class.action != Action::Split {
            write(self.condition.failure(failure));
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
        hooks::at(hooks::Stage::Take);
        match Attached::new(taken) {
            Ok(segment) => {
                hooks::at(hooks::Stage::Attach);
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
        hooks::finished(outcome);
    }

    /// Sends `payload` until its deadline. A pending reload ends a send; what
    /// it left is sent again after the reload, within the same deadline
    /// (design 9.3).
    fn send(&mut self, payload: &[u8], deadline: Deadline) -> Outcome {
        hooks::at(hooks::Stage::Send);
        let body = hooks::body(payload);
        let items = 1;
        let headers = Headers::default();
        let mut totals = Totals::default();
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
                    write(condition.failed("setup", why));
                    totals.leave(todo.iter().map(|(_, n)| *n).sum());
                    break;
                }
            };
            let mut watch = SendWatch {
                condition,
                reloaded: false,
            };
            let mut next = Vec::new();
            for (part, n) in todo {
                if watch.reloaded || totals.stopped() {
                    next.push((part, n));
                    continue;
                }
                let sent = sender.send(
                    &Request {
                        body: &part,
                        items: n,
                        max_bytes: MAX_REQUEST_BYTES,
                        signal: Signal::Metrics,
                        deadline,
                        headers: &headers,
                        mode: Interrupt::OnShutdown,
                    },
                    &mut watch,
                );
                hooks::sent(&sent);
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
            if totals.stopped() || next.is_empty() {
                break;
            }
            if !reloaded {
                // Only a reload cancels; what a cancel without one would
                // leave counts as not sent.
                totals.leave(next.iter().map(|(_, n)| *n).sum());
                break;
            }
            todo = next;
            totals.next_round();
        }
        self.account(&totals);
        totals.outcome(items)
    }

    /// Counts what was not delivered (design 10.1) and logs the condition.
    fn account(&mut self, totals: &Totals) {
        shmem::Counters::add_n(
            &shmem::COUNTERS.get().undelivered,
            Exporter::Metrics,
            totals.undelivered(),
        );
        write(self.condition.ended(totals));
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
            hooks::stopping();
            // SAFETY: the main loop holds no lock and is between requests.
            unsafe { exit() };
        }
        if signals::take_reload() {
            apply_config_file();
            worker.reload();
        }
        hooks::on_wake();
        if let Some(taken) = shmem::exporter_take(Exporter::Metrics) {
            worker.handle(&taken);
            // The state is read again before the next wait.
            continue;
        }
        crate::wait::latch_wait(None, pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}
