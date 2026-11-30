//! Test hooks of the metrics exporter and of [`PgWait`]. `pg_argus.test_exporter` is
//! off by default, so that the other server tests keep the metrics slot for their own.

use std::borrow::Cow;
use std::ffi::{CString, c_int};
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::handoff::Outcome;
use argus_core::http::endpoint::Endpoint;
use argus_core::http::retry::SendOutcome;
use argus_core::http::tls::TlsSettings;
use argus_core::result::SampleValue;
use argus_core::settings::{HeaderSource, Source, Target};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};
use prost::Message as _;

use crate::exporter::{self, Settings};
use crate::selfmetrics::{Endpoints, Inputs, self_points};

static TEST_EXPORTER: GucSetting<bool> = GucSetting::<bool>::new(false);
static URL: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GETENT: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(0);
static SKIP_CLOEXEC: GucSetting<bool> = GucSetting::<bool>::new(false);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    Take = 1,
    Attach = 2,
    Send = 3,
    Wait = 4,
    Cloexec = 5,
    Wake = 6,
}

/// FATAL and a panic stand for the two ways a process ends: FATAL inside
/// `errfinish`, and an ERROR, which a panic becomes in pgrx's guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pause = 1,
    Fatal = 2,
    Panic = 5,
    Enosys = 8,
    Broken = 9,
    /// A descriptor without close-on-exec is opened, as by another library.
    OpenStray = 10,
}

fn fault_code(text: &str) -> Option<u32> {
    if text.is_empty() {
        return Some(0);
    }
    let (stage, kind) = text.split_once(':')?;
    let stage = match stage {
        "take" => Stage::Take,
        "attach" => Stage::Attach,
        "send" => Stage::Send,
        "wait" => Stage::Wait,
        "cloexec" => Stage::Cloexec,
        "wake" => Stage::Wake,
        _ => return None,
    };
    let kind = match kind {
        "pause" => Kind::Pause,
        "fatal" => Kind::Fatal,
        "panic" => Kind::Panic,
        "enosys" => Kind::Enosys,
        "broken" => Kind::Broken,
        "open_stray" => Kind::OpenStray,
        _ => return None,
    };
    Some(code(stage, kind))
}

#[derive(Debug, Default)]
pub(crate) struct Control {
    fault: AtomicU32,
    skip: AtomicU32,
    resume: AtomicBool,
    body_bytes: AtomicU64,
    points: AtomicU64,
    paused_at: AtomicU32,
    spawns: AtomicU64,
    by_close_range: AtomicU64,
    by_listing: AtomicU64,
    cloexec_failed: AtomicU64,
    accepted: AtomicU64,
    stray_fd: AtomicI32,
    reloads: AtomicU64,
    /// Wakes of a wait with a reload pending: the SIGHUP has reached the exporter.
    reload_wakes: AtomicU64,
    /// A starting exporter waits while it is set, before it publishes itself.
    hold_start: AtomicBool,
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Control {}

// SAFETY: no other structure of the server has this name.
static CONTROL: PgAtomic<Control> = unsafe { PgAtomic::new(c"pg_argus test exporter") };

fn control() -> &'static Control {
    CONTROL.get()
}

/// Defines the settings of the hooks, before the prefix is reserved.
pub(crate) fn register_gucs() {
    GucRegistry::define_bool_guc(
        c"pg_argus.test_exporter",
        c"Registers the metrics exporter in a build with the test hooks.",
        c"",
        &TEST_EXPORTER,
        GucContext::Postmaster,
        GucFlags::empty(),
    );
    GucRegistry::define_string_guc(
        c"pg_argus.test_exporter_url",
        c"Endpoint of the metrics exporter in the tests.",
        c"",
        &URL,
        GucContext::Sighup,
        GucFlags::empty(),
    );
    GucRegistry::define_string_guc(
        c"pg_argus.test_exporter_getent",
        c"Program that the metrics exporter runs for a lookup in the tests.",
        c"",
        &GETENT,
        GucContext::Sighup,
        GucFlags::empty(),
    );
    GucRegistry::define_int_guc(
        c"pg_argus.test_exporter_timeout",
        c"Limit of one attempt of the metrics exporter in the tests.",
        c"0 is the default of the exporter.",
        &TIMEOUT_MS,
        0,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_bool_guc(
        c"pg_argus.test_exporter_skip_cloexec",
        c"Control of the tests: the exporter sets no close-on-exec.",
        c"",
        &SKIP_CLOEXEC,
        GucContext::Sighup,
        GucFlags::empty(),
    );
}

pub(crate) fn register() -> bool {
    pg_shmem_init!(CONTROL);
    TEST_EXPORTER.get()
}

fn text(setting: &GucSetting<Option<CString>>) -> Option<String> {
    setting
        .get()
        .and_then(|value| value.into_string().ok())
        .filter(|value| !value.is_empty())
}

/// The settings of the hooks, when set, replace those of the extension.
pub(crate) fn adjust(settings: &mut Settings) {
    if let Some(url) = text(&URL) {
        settings.target = Endpoint::full(&url).ok().map(|endpoint| Target {
            endpoint,
            source: Source::Guc,
            headers: HeaderSource::None,
            tls: TlsSettings::default(),
        });
    }
    settings.getent = text(&GETENT).map(PathBuf::from);
    if let Ok(ms @ 1..) = u64::try_from(TIMEOUT_MS.get()) {
        settings.otlp_timeout = Duration::from_millis(ms);
    }
}

static SIGTERM_AT: AtomicU64 = AtomicU64::new(0);

fn record_sigterm() {
    super::record_time(&SIGTERM_AT);
}

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" fn timed_shutdown_request(signal: c_int) {
    record_sigterm();
    // SAFETY: PostgreSQL's handler, called from this handler with its own
    // arguments.
    unsafe { crate::signals::on_shutdown_request(signal) }
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" fn timed_shutdown_request(
    signal: c_int,
    info: *const pg_sys::pg_signal_info,
) {
    record_sigterm();
    // SAFETY: PostgreSQL's handler, called from this handler with its own
    // arguments.
    unsafe { crate::signals::on_shutdown_request(signal, info) }
}

/// Records the time first, so that a test can tell the time of the postmaster's
/// signal from the exporter's exit. Called first at the start of an exporter,
/// before it publishes itself and fails the request that its predecessor took: a
/// test that sets `hold_start` keeps it there until the test has read who failed
/// that request. Signals are still blocked; the wait ends with the postmaster.
pub(crate) fn sigterm_handler() -> pg_sys::pqsigfunc {
    while control().hold_start.load(SeqCst) {
        crate::wait::latch_wait(Some(Duration::from_millis(10)), pg_sys::PG_WAIT_EXTENSION);
    }
    Some(timed_shutdown_request)
}

pub(crate) fn stopping() {
    if let Some(at) = super::time_of_day(SIGTERM_AT.load(SeqCst)) {
        log!("pg_argus test: exporter SIGTERM at {at}");
    }
}

pub(crate) fn before_spawn() {
    control().spawns.fetch_add(1, SeqCst);
}

fn enosys() -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

pub(crate) fn close_on_exec() -> Option<Result<exporter::Method, String>> {
    let with = exporter::close_on_exec_with;
    let c = control();
    if SKIP_CLOEXEC.get() {
        return Some(Ok(exporter::Method::CloseRange));
    }
    let fault = c.fault.load(SeqCst);
    let result = if fault == code(Stage::Cloexec, Kind::Enosys) {
        with(enosys, Path::new("/proc/self/fd"))
    } else if fault == code(Stage::Cloexec, Kind::Broken) {
        with(enosys, Path::new("/proc/self/no-such-directory"))
    } else {
        with(exporter::close_range, Path::new("/proc/self/fd"))
    };
    let counter = match result {
        Ok(exporter::Method::CloseRange) => &c.by_close_range,
        Ok(exporter::Method::Listing) => &c.by_listing,
        Err(_) => &c.cloexec_failed,
    };
    counter.fetch_add(1, SeqCst);
    Some(result)
}

fn code(stage: Stage, kind: Kind) -> u32 {
    code_of(stage, kind as u32)
}

fn code_of(stage: Stage, kind: u32) -> u32 {
    ((stage as u32) << 8) | kind
}

fn take_fault(stage: Stage) -> Option<u32> {
    let c = control();
    let fault = c.fault.load(SeqCst);
    if fault >> 8 != stage as u32 {
        return None;
    }
    if c.skip.load(SeqCst) > 0 {
        c.skip.fetch_sub(1, SeqCst);
        return None;
    }
    c.fault
        .compare_exchange(fault, 0, SeqCst, SeqCst)
        .ok()
        .map(|fault| fault & 0xff)
}

pub(crate) fn at(stage: Stage) {
    if let Some(kind) = take_fault(stage) {
        raise(stage, kind);
    }
}

static WAIT_CALLS: AtomicU64 = AtomicU64::new(0);
static WAIT_RESETS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn in_wait(socket: c_int) {
    WAIT_CALLS.fetch_add(1, SeqCst);
    if socket >= 0
        && let Some(kind) = take_fault(Stage::Wait)
    {
        raise(Stage::Wait, kind);
    }
}

pub(crate) fn wait_counts() -> (u64, u64) {
    (WAIT_CALLS.load(SeqCst), WAIT_RESETS.load(SeqCst))
}

pub(crate) fn latch_reset() {
    WAIT_RESETS.fetch_add(1, SeqCst);
    // SAFETY: a sig_atomic_t of this process that its SIGHUP handler sets; a
    // plain load.
    if unsafe { (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0 } {
        control().reload_wakes.fetch_add(1, SeqCst);
    }
}

pub(crate) fn reloaded() {
    control().reloads.fetch_add(1, SeqCst);
}

pub(crate) fn on_wake() {
    if take_fault(Stage::Wake) == Some(Kind::OpenStray as u32) {
        // SAFETY: opens a file without O_CLOEXEC, as a library could; the
        // descriptor stays open for the rest of the process.
        let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY) };
        control().stray_fd.store(fd, SeqCst);
    }
}

/// Incompressible bytes of the size the test set: a send that fills the socket buffers.
pub(crate) fn body(payload: &[u8]) -> Cow<'_, [u8]> {
    let points = control().points.load(SeqCst);
    if points > 0 {
        return Cow::Owned(gauge_request(points));
    }
    let size = control().body_bytes.load(SeqCst);
    if size == 0 {
        return Cow::Borrowed(payload);
    }
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let bytes = (0..size)
        .map(|_| {
            state ^= state.wrapping_shl(13);
            state ^= state.wrapping_shr(7);
            state ^= state.wrapping_shl(17);
            state.to_le_bytes().first().copied().unwrap_or(0)
        })
        .collect();
    Cow::Owned(bytes)
}

fn gauge_request(points: u64) -> Vec<u8> {
    let data_points = (0..points)
        .map(|n| NumberDataPoint {
            time_unix_nano: n.saturating_add(1),
            value: Some(number_data_point::Value::AsInt(
                i64::try_from(n).unwrap_or(i64::MAX),
            )),
            ..NumberDataPoint::default()
        })
        .collect();
    let metric = Metric {
        name: "m".to_owned(),
        data: Some(metric::Data::Gauge(Gauge { data_points })),
        ..Metric::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..ScopeMetrics::default()
            }],
            ..ResourceMetrics::default()
        }],
    }
    .encode_to_vec()
}

pub(crate) fn sent(_sent: &SendOutcome) {}

pub(crate) fn finished(outcome: Outcome) {
    if outcome == Outcome::Accepted {
        control().accepted.fetch_add(1, SeqCst);
    }
}

fn raise(stage: Stage, kind: u32) {
    match kind {
        k if k == Kind::Pause as u32 => {
            pause(stage);
            // A fault set during the pause fires here, at the same stage.
            at(stage);
        }
        k if k == Kind::Fatal as u32 => {
            ereport!(
                FATAL,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test exporter: FATAL as asked"
            );
        }
        k if k == Kind::Panic as u32 => rust_panic(),
        _ => {}
    }
}

/// Waits until the test resumes the exporter. A SIGTERM ends it there, with
/// the request still taken.
fn pause(stage: Stage) {
    let c = control();
    c.resume.store(false, SeqCst);
    c.paused_at.store(stage as u32, SeqCst);
    while !c.resume.load(SeqCst) {
        if crate::wait::shutdown_pending() {
            // SAFETY: the only thread, holding no lock.
            unsafe { pg_sys::proc_exit(1) };
        }
        crate::wait::latch_wait(None, pg_sys::PG_WAIT_EXTENSION);
    }
    c.paused_at.store(0, SeqCst);
}

#[expect(clippy::panic, reason = "the test injects a Rust panic")]
fn rust_panic() {
    panic!("pg_argus test exporter: panic as asked");
}

#[pg_extern(sql = false)]
fn pg_argus_test_exporter_fault(fault: &str, skip: i32) -> bool {
    let Some(code) = fault_code(fault) else {
        return false;
    };
    let c = control();
    c.skip.store(u32::try_from(skip).unwrap_or(0), SeqCst);
    c.fault.store(code, SeqCst);
    crate::shmem::wake_exporter(crate::shmem::Exporter::Metrics);
    true
}

#[pg_extern(sql = false)]
fn pg_argus_test_exporter_set(name: &str, value: i64) -> bool {
    let c = control();
    match name {
        "resume" => c.resume.store(value != 0, SeqCst),
        "body_bytes" => c
            .body_bytes
            .store(u64::try_from(value).unwrap_or(0), SeqCst),
        "points" => c.points.store(u64::try_from(value).unwrap_or(0), SeqCst),
        "hold_start" => c.hold_start.store(value != 0, SeqCst),
        _ => return false,
    }
    crate::shmem::wake_exporter(crate::shmem::Exporter::Metrics);
    true
}

#[pg_extern(sql = false)]
fn pg_argus_test_exporter_state() -> String {
    let c = control();
    let values: [(&str, i64); 10] = [
        ("reloads", i(c.reloads.load(SeqCst))),
        ("reload_wakes", i(c.reload_wakes.load(SeqCst))),
        (
            "undelivered",
            i(crate::shmem::Counters::get(
                &crate::shmem::COUNTERS.get().undelivered,
                crate::shmem::Exporter::Metrics,
            )),
        ),
        ("paused_at", c.paused_at.load(SeqCst).into()),
        ("spawns", i(c.spawns.load(SeqCst))),
        ("by_close_range", i(c.by_close_range.load(SeqCst))),
        ("by_listing", i(c.by_listing.load(SeqCst))),
        ("cloexec_failed", i(c.cloexec_failed.load(SeqCst))),
        ("accepted", i(c.accepted.load(SeqCst))),
        ("stray_fd", c.stray_fd.load(SeqCst).into()),
    ];
    let mut text = String::new();
    for (name, value) in values {
        let _ = writeln!(text, "{name}={value}");
    }
    text
}

fn i(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Observes `pairs` failed operations of the metrics exporter, each with its
/// own status, then `successes` successful ones, then gives its duration
/// series, one line each: the series, its count and its attribute values.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_durations(pairs: i32, successes: i32) -> String {
    let [metrics, _] = &crate::shmem::COUNTERS.get().durations;
    for n in 0..u16::try_from(pairs).unwrap_or(0) {
        let key = crate::shmem::DurationKey {
            status: n.saturating_add(100),
            error: Some(1),
        };
        key.observe(metrics, Duration::from_millis(1));
    }
    let success = crate::shmem::DurationKey {
        status: 200,
        error: None,
    };
    for _ in 0..successes {
        success.observe(metrics, Duration::from_millis(1));
    }
    let endpoints = Endpoints::of(&exporter::resolve());
    let mut text = String::new();
    for point in self_points(&Inputs::default(), &endpoints) {
        if let SampleValue::Histogram(h) = &point.value
            && point.id.starts_with("otel.sdk.exporter.operation.duration")
        {
            let _ = writeln!(text, "{} {} {}", point.id, h.count, point.values.join(","));
        }
    }
    text
}
