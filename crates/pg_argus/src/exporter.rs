//! The metrics exporter (design sections 3.1, 3.4 and 9).
#![expect(
    unsafe_code,
    reason = "signal handlers, exit callbacks and the main function of a worker"
)]

mod descriptors;

use std::borrow::Cow;
use std::ffi::{CStr, c_int};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::Relaxed};
use std::time::Duration;

use argus_core::clock::{Deadline, Mono, SystemClock};
use argus_core::export::{self, Condition, Log, Totals};
use argus_core::handoff::Outcome;
use argus_core::http::client::{Client, ClientOptions, Compression};
use argus_core::http::endpoint::{Headers, Signal};
use argus_core::http::getent::{Getent, Options, kill_and_reap};
use argus_core::http::lookup::{AddressCache, HostName, Lookup, LookupError};
use argus_core::http::retry::{Action, Class, Failure, Leftover, Request, Sender, State, Watch};
use argus_core::http::tls::TlsVersion;
use argus_core::http::wait::{Interrupt, Wait};
use argus_core::read;
use argus_core::settings::{self, Export, Gucs, HeaderSource, Target};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::prelude::*;

use crate::guc;
use crate::hooks::exporter as hooks;
use crate::shmem::{self, Attached, Exporter, Taken};
use crate::signals;
use crate::wait::{PgWait, shutdown_pending};

pub(crate) use descriptors::{Method, close_on_exec};
#[cfg(feature = "test-hooks")]
pub(crate) use descriptors::{close_on_exec_with, close_range};

/// The lookup child not reaped yet, else 0, for the exit callback.
pub(crate) static CHILD: AtomicI32 = AtomicI32::new(0);

const EXIT_REAP: Duration = Duration::from_millis(100);

pub(crate) const NAME: &str = "pg_argus metrics exporter";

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

/// SIGTERM never runs `die`: a FATAL between the start of a lookup child and
/// the store of its PID would leave the child.
///
/// # Safety
///
/// Called once, first in a background worker's main function, while the
/// signals are still blocked as the postmaster leaves them.
pub(crate) unsafe fn install_handlers() {
    // SAFETY: the caller's guarantee. Both handlers have the signature of
    // pqsigfunc on this major and only set a flag and the latch.
    unsafe {
        pg_sys::pqsignal_be(signals::SIGTERM, hooks::sigterm_handler());
        pg_sys::pqsignal_be(signals::SIGHUP, Some(signals::on_config_reload));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn kill_child(_code: c_int, _arg: pg_sys::Datum) {
    kill_and_reap(&CHILD, EXIT_REAP);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    pub(crate) target: Option<Target>,
    pub(crate) getent: Option<PathBuf>,
    pub(crate) otlp_timeout: Duration,
    pub(crate) compression: Compression,
    pub(crate) max_request_bytes: usize,
}

impl Settings {
    fn current() -> Settings {
        let export = resolve();
        for warning in &export.warnings {
            warning!("pg_argus: {warning}");
        }
        let mut settings = Settings {
            target: export.metrics,
            getent: None,
            otlp_timeout: export.otlp_timeout,
            compression: export.compression,
            max_request_bytes: export.max_request_bytes,
        };
        hooks::adjust(&mut settings);
        settings
    }
}

/// Whether a setting has a value other than its default, which an enum
/// setting cannot tell by its value.
fn is_set(name: &CStr) -> bool {
    // SAFETY: on the only thread, outside a hook; with `skip_errors` and no
    // placeholder, find_option neither raises nor allocates, and returns
    // NULL or an entry of the GUC table, which lives as long as the process.
    unsafe {
        let option = pg_sys::find_option(name.as_ptr(), false, true, pg_sys::ERROR as c_int);
        !option.is_null() && (*option).source > pg_sys::GucSource::PGC_S_DYNAMIC_DEFAULT
    }
}

fn host_name() -> String {
    let mut buf = [0_u8; 256];
    // SAFETY: gethostname writes at most `buf.len()` bytes into `buf`.
    let done = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } == 0;
    let name = buf.split(|b| *b == 0).next().unwrap_or_default();
    if done {
        String::from_utf8_lossy(name).into_owned()
    } else {
        String::new()
    }
}

/// The settings of sections 4.6 and 9.6, from the settings and the
/// environment of the server; the launcher and the exporters read them.
pub(crate) fn resolve() -> Export {
    let text = |setting| guc::text(setting).to_string_lossy().into_owned();
    // SAFETY: both are set before any worker starts; `cluster_name` is NULL
    // or a NUL-terminated string that the GUC machinery owns.
    let (cluster_name, port) = unsafe {
        let name = pg_sys::cluster_name;
        let name = if name.is_null() {
            String::new()
        } else {
            CStr::from_ptr(name).to_string_lossy().into_owned()
        };
        (name, u16::try_from(pg_sys::PostPortNumber).unwrap_or(0))
    };
    let gucs = Gucs {
        endpoint: text(&guc::OTLP_ENDPOINT),
        metrics_endpoint: text(&guc::OTLP_METRICS_ENDPOINT),
        logs_endpoint: text(&guc::OTLP_LOGS_ENDPOINT),
        headers_file: text(&guc::OTLP_HEADERS_FILE),
        compression: is_set(c"pg_argus.otlp_compression").then(|| {
            match guc::OTLP_COMPRESSION.get() {
                guc::Compression::Gzip => Compression::Gzip,
                guc::Compression::None => Compression::None,
            }
        }),
        otlp_timeout: guc::millis(&guc::OTLP_TIMEOUT),
        ca_file: text(&guc::OTLP_CA_FILE),
        client_cert_file: text(&guc::OTLP_CLIENT_CERT_FILE),
        client_key_file: text(&guc::OTLP_CLIENT_KEY_FILE),
        tls_server_name: text(&guc::OTLP_TLS_SERVER_NAME),
        tls_min_version: match guc::OTLP_TLS_MIN_VERSION.get() {
            guc::TlsVersion::Tls12 => TlsVersion::Tls12,
            guc::TlsVersion::Tls13 => TlsVersion::Tls13,
        },
        max_points: usize::try_from(guc::count(&guc::OTLP_MAX_POINTS_PER_REQUEST)).unwrap_or(1),
        max_request_bytes: usize::try_from(guc::count(&guc::OTLP_MAX_REQUEST_BYTES))
            .unwrap_or(usize::MAX),
        export_interval: guc::seconds(&guc::EXPORT_INTERVAL),
        service_name: text(&guc::SERVICE_NAME),
        resource_attributes: text(&guc::RESOURCE_ATTRIBUTES),
        cluster_name,
        host_name: host_name(),
        port,
    };
    settings::resolve(&gucs, &|name| {
        std::env::var_os(name).and_then(|value| value.into_string().ok())
    })
}

/// The headers of one export: the file is read at every export (4.6).
fn headers(source: &HeaderSource) -> Result<Headers, String> {
    let list = match source {
        HeaderSource::None => return Ok(Headers::default()),
        HeaderSource::Value(list) => Cow::Borrowed(list.as_str()),
        HeaderSource::File(path) => {
            let bytes = read::read_file(path)
                .map_err(|e| format!("could not read the headers file: {e}"))?;
            Cow::Owned(
                String::from_utf8(bytes)
                    .map_err(|_| "the headers file is not valid UTF-8".to_owned())?,
            )
        }
    };
    Headers::parse(list.trim_end_matches(['\n', '\r'])).map_err(|e| e.to_string())
}

/// The address cache, with the failure memory by host, is kept across a change
/// of the settings that keeps the lookup program.
struct Transport {
    settings: Settings,
    cache: Arc<AddressCache>,
    sender: Result<Sender, String>,
    /// What failed while the system roots were read, for the warnings.
    root_warnings: Vec<String>,
}

fn postmaster_is_init() -> bool {
    // SAFETY: set before any child process starts and never changed.
    unsafe { pg_sys::PostmasterPid == 1 }
}

/// Read in `_PG_init`, which the postmaster runs.
static POSTMASTER_IS_SUBREAPER: AtomicBool = AtomicBool::new(false);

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

#[derive(Debug)]
struct Refused;

impl Lookup for Refused {
    fn lookup(&self, _host: &HostName, _limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        Err(LookupError::Unavailable(
            "the postmaster is a child subreaper".to_owned(),
        ))
    }
}

fn before_spawn() -> Result<(), String> {
    hooks::before_spawn();
    close_on_exec().map(|_| ())
}

impl Transport {
    fn new(settings: Settings, wait: &Arc<dyn Wait>, old: Option<&Transport>) -> Transport {
        let cache = match old {
            Some(old) if old.settings.getent == settings.getent => Arc::clone(&old.cache),
            _ => Transport::cache(&settings, wait),
        };
        let (sender, root_warnings) = match Transport::sender(&settings, wait, &cache) {
            Ok((sender, warnings)) => (Ok(sender), warnings),
            Err(why) => (Err(why), Vec::new()),
        };
        Transport {
            settings,
            cache,
            sender,
            root_warnings,
        }
    }

    /// The warnings of the TLS roots, at start and at each reload (design
    /// sections 9.4 and 10.2).
    fn warn(&self) {
        for warning in &self.root_warnings {
            warning!("pg_argus: {warning}");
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

    /// `Client::new` sets the attempt limit on the cache.
    fn sender(
        settings: &Settings,
        wait: &Arc<dyn Wait>,
        cache: &Arc<AddressCache>,
    ) -> Result<(Sender, Vec<String>), String> {
        let target = settings
            .target
            .as_ref()
            .ok_or_else(|| "no endpoint is set".to_owned())?;
        let client = Client::new(
            ClientOptions {
                endpoint: target.endpoint.clone(),
                signal: Signal::Metrics,
                compression: settings.compression,
                tls: target.tls.clone(),
                otlp_timeout: settings.otlp_timeout,
                version: env!("CARGO_PKG_VERSION"),
            },
            Arc::clone(wait),
            Arc::clone(cache),
        )
        .map_err(|e| format!("could not set up the client: {e}"))?;
        let warnings = client
            .root_errors()
            .iter()
            .map(ToString::to_string)
            .collect();
        Ok((
            Sender::new(client, Arc::clone(wait), settings.otlp_timeout),
            warnings,
        ))
    }
}

fn write(log: Option<Log>) {
    match log {
        Some(Log::Failed(why)) => warning!("pg_argus: metric export failed: {why}"),
        Some(Log::Recovered) => log!("pg_argus: metric export works again"),
        None => {}
    }
}

fn apply_config_file() {
    // SAFETY: on the only thread, outside a transaction and a critical
    // section; an ERROR ends the worker.
    unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
    hooks::reloaded();
}

struct SendWatch<'a> {
    condition: &'a mut Condition,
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

struct Worker {
    wait: Arc<dyn Wait>,
    transport: Transport,
    condition: Condition,
}

impl Worker {
    fn reload(&mut self) {
        // Built again also with the same settings: the TLS files are read at
        // each reload (design section 9.4).
        self.transport = Transport::new(Settings::current(), &self.wait, Some(&self.transport));
        self.transport.warn();
    }

    fn handle(&mut self, taken: &Taken) {
        hooks::at(hooks::Stage::Take);
        match Attached::new(taken) {
            Ok(segment) => {
                hooks::at(hooks::Stage::Attach);
                let outcome = self.send(segment.payload(), segment.points(), taken.deadline);
                self.finish(taken, outcome);
                segment.detach();
            }
            Err(_) => self.finish(taken, Outcome::Failed),
        }
        // The wake of `exporter_finish` came before the detach; it does no
        // harm, as the launcher destroys only a segment that nobody maps.
        shmem::wake_launcher();
    }

    fn finish(&mut self, taken: &Taken, outcome: Outcome) {
        // False when the slot no longer holds the request: a new launcher
        // has discarded it, and nobody reads the outcome.
        let _recorded = shmem::exporter_finish(Exporter::Metrics, taken.key, outcome);
        hooks::finished(outcome);
    }

    fn send(&mut self, payload: &[u8], items: u64, deadline: Deadline) -> Outcome {
        hooks::at(hooks::Stage::Send);
        let started = Mono::now();
        let body = hooks::body(payload);
        let mut totals = Totals::default();
        // A headers file that cannot be used fails the request unsent.
        let headers = match self
            .transport
            .settings
            .target
            .as_ref()
            .map(|t| headers(&t.headers))
        {
            Some(Err(why)) => {
                write(self.condition.failed("headers", &why));
                totals.drop_unsent(items);
                None
            }
            Some(Ok(headers)) => Some(headers),
            None => Some(Headers::default()),
        };
        let mut todo: Vec<(Cow<'_, [u8]>, u64)> = match headers {
            Some(_) => vec![(body, items)],
            None => Vec::new(),
        };
        let headers = headers.unwrap_or_default();
        let max_bytes = self.transport.settings.max_request_bytes;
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
                    // Dropped with the request, as for a headers file that
                    // cannot be used (design section 10.1).
                    totals.drop_unsent(todo.iter().map(|(_, n)| *n).sum());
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
                        max_bytes,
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
        let outcome = totals.outcome(items);
        self.account(&totals, outcome, items);
        let failed = matches!(outcome, Outcome::Rejected | Outcome::Failed);
        // A request that the endpoint took was answered with 200 (OTLP/HTTP).
        let status = if failed {
            totals.last_status().unwrap_or(0)
        } else {
            200
        };
        let key = shmem::DurationKey {
            status,
            error: failed.then(|| {
                u8::try_from(export::error_type(totals.last_failure())).unwrap_or_default()
            }),
        };
        let [metrics, _] = &shmem::COUNTERS.get().durations;
        key.observe(metrics, Mono::now().saturating_since(started));
        outcome
    }

    fn account(&mut self, totals: &Totals, outcome: Outcome, items: u64) {
        let counters = shmem::COUNTERS.get();
        shmem::Counters::add_n(
            &counters.undelivered,
            Exporter::Metrics,
            totals.undelivered(),
        );
        let exported = match outcome {
            Outcome::Accepted => items,
            Outcome::PartiallyAccepted { accepted, .. } => accepted.min(items),
            Outcome::Rejected | Outcome::Failed => 0,
        };
        shmem::Counters::add_n(&counters.exported, Exporter::Metrics, exported);
        shmem::Counters::add_n(
            &counters.not_exported,
            Exporter::Metrics,
            items.saturating_sub(exported),
        );
        write(self.condition.ended(totals));
    }
}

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
    transport.warn();
    let mut worker = Worker {
        wait,
        transport,
        condition: Condition::default(),
    };
    loop {
        if shutdown_pending() {
            hooks::stopping();
            // SAFETY: the main loop holds no lock and is between requests.
            unsafe { pg_sys::proc_exit(1) };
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
