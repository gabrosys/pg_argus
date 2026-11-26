//! Test hooks of the metrics exporter and of [`PgWait`]: settings that the
//! exporter reads in place of the settings of section 4.6, faults at named
//! points, counters, and a worker that runs the cases of the wait contract.
//!
//! - `pg_argus.test_exporter` (postmaster): registers the exporter. Off by
//!   default, so that the other server tests keep the metrics slot for their
//!   own test exporter.
//! - `pg_argus.test_exporter_url`, `pg_argus.test_exporter_getent`,
//!   `pg_argus.test_exporter_timeout` (ms), `pg_argus.test_exporter_skip_cloexec`.
//! - `pg_argus_test_exporter_fault(fault, skip)`, `pg_argus_test_exporter_set`
//!   and `pg_argus_test_exporter_state()`, created by the tests with
//!   `CREATE FUNCTION ... AS 'pg_argus', '<name>_wrapper'`.

use std::borrow::Cow;
use std::ffi::{CString, c_int};
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::handoff::Outcome;
use argus_core::http::client::Compression;
use argus_core::http::retry::SendOutcome;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};
use prost::Message as _;

use crate::exporter::{self, Settings};

static TEST_EXPORTER: GucSetting<bool> = GucSetting::<bool>::new(false);
static URL: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GETENT: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(0);
static SKIP_CLOEXEC: GucSetting<bool> = GucSetting::<bool>::new(false);

/// Where a fault of the exporter fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// After the take, before the attach.
    Take = 1,
    /// After the attach.
    Attach = 2,
    /// Before the send.
    Send = 3,
    /// Inside a wait on a descriptor (see `in_wait`).
    Wait = 4,
    /// Descriptor hygiene, until the fault is cleared.
    Cloexec = 5,
    /// At the next wake of the main loop.
    Wake = 6,
}

/// What a fault does. A process ends in two ways, which FATAL and a panic
/// stand for: FATAL inside `errfinish`, and an ERROR, which a panic becomes
/// in pgrx's guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pause = 1,
    Fatal = 2,
    Panic = 5,
    /// `close_range` fails with ENOSYS.
    Enosys = 8,
    /// `close_range` fails and the listing cannot be read.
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

/// Shared state of the hooks.
#[derive(Debug, Default)]
pub(crate) struct Control {
    // Written by the test.
    fault: AtomicU32,
    skip: AtomicU32,
    resume: AtomicBool,
    body_bytes: AtomicU64,
    points: AtomicU64,
    // Written by the exporter.
    paused_at: AtomicU32,
    spawns: AtomicU64,
    by_close_range: AtomicU64,
    by_listing: AtomicU64,
    cloexec_failed: AtomicU64,
    accepted: AtomicU64,
    failed: AtomicU64,
    stray_fd: AtomicI32,
    reloads: AtomicU64,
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

/// Requests the shared memory of the hooks, from `_PG_init`. True when the
/// exporter is to be registered.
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

/// The settings of the exporter in a test.
pub(crate) fn settings() -> Option<Settings> {
    Some(Settings {
        url: text(&URL),
        getent: text(&GETENT).map(PathBuf::from),
        otlp_timeout: match u64::try_from(TIMEOUT_MS.get()) {
            Ok(0) | Err(_) => exporter::OTLP_TIMEOUT,
            Ok(ms) => Duration::from_millis(ms),
        },
        compression: Compression::Gzip,
    })
}

// ------------------------------------------------------------ hook points

/// When this process got SIGTERM, on the system clock in nanoseconds, 0
/// before.
static SIGTERM_AT: AtomicU64 = AtomicU64::new(0);

/// Records the time of the first SIGTERM. Async-signal-safe: one
/// `clock_gettime` and one atomic store.
fn record_sigterm() {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the structure, which lives for the call.
    if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &raw mut now) } == 0 {
        let ns = u64::try_from(now.tv_sec)
            .unwrap_or(0)
            .saturating_mul(1_000_000_000)
            .saturating_add(u64::try_from(now.tv_nsec).unwrap_or(0));
        let _ = SIGTERM_AT.compare_exchange(0, ns, SeqCst, SeqCst);
    }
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

/// The SIGTERM handler of the exporter: PostgreSQL's, after it records the
/// time, so that a test can tell the time of the postmaster's signal from
/// the exporter's exit.
pub(crate) fn sigterm_handler() -> pg_sys::pqsigfunc {
    Some(timed_shutdown_request)
}

/// When the main loop ends on SIGTERM: logs the time of the signal, as the
/// local time of day that `%m` writes, `HH:MM:SS.mmm`.
pub(crate) fn stopping() {
    let ns = SIGTERM_AT.load(SeqCst);
    if ns == 0 {
        return;
    }
    let seconds = libc::time_t::try_from(ns / 1_000_000_000).unwrap_or(0);
    let mut tm = std::mem::MaybeUninit::<libc::tm>::uninit();
    // SAFETY: localtime_r writes the structure when it returns it.
    if unsafe { libc::localtime_r(&raw const seconds, tm.as_mut_ptr()) }.is_null() {
        return;
    }
    // SAFETY: filled by localtime_r above.
    let tm = unsafe { tm.assume_init() };
    log!(
        "pg_argus test: exporter SIGTERM at {:02}:{:02}:{:02}.{:03}",
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        (ns % 1_000_000_000) / 1_000_000
    );
}

/// Counts a start of a lookup child.
pub(crate) fn before_spawn() {
    control().spawns.fetch_add(1, SeqCst);
}

fn enosys() -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

/// Descriptor hygiene with the faults of the tests, counted by method.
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

/// The encoding of a fault: the stage in the second byte, the kind in the
/// first.
fn code(stage: Stage, kind: Kind) -> u32 {
    code_of(stage, kind as u32)
}

fn code_of(stage: Stage, kind: u32) -> u32 {
    ((stage as u32) << 8) | kind
}

/// Takes the fault of `stage`, once.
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

/// A fault of the exporter at `stage`.
pub(crate) fn at(stage: Stage) {
    if let Some(kind) = take_fault(stage) {
        raise(stage, kind);
    }
}

/// Calls of `WaitLatchOrSocket` by `PgWait` in this process.
static WAIT_CALLS: AtomicU64 = AtomicU64::new(0);
/// Latch resets by `PgWait` in this process.
static WAIT_RESETS: AtomicU64 = AtomicU64::new(0);

/// Before each call of `WaitLatchOrSocket` in `PgWait`.
pub(crate) fn in_wait(socket: c_int) {
    WAIT_CALLS.fetch_add(1, SeqCst);
    if socket >= 0
        && let Some(kind) = take_fault(Stage::Wait)
    {
        raise(Stage::Wait, kind);
    }
}

/// The calls of `WaitLatchOrSocket` and the latch resets of `PgWait` in
/// this process.
pub(crate) fn wait_counts() -> (u64, u64) {
    (WAIT_CALLS.load(SeqCst), WAIT_RESETS.load(SeqCst))
}

/// After a latch reset in `PgWait`.
pub(crate) fn latch_reset() {
    WAIT_RESETS.fetch_add(1, SeqCst);
}

/// After the exporter applied a reload.
pub(crate) fn reloaded() {
    control().reloads.fetch_add(1, SeqCst);
}

/// At each wake of the main loop.
pub(crate) fn on_wake() {
    if take_fault(Stage::Wake) == Some(Kind::OpenStray as u32) {
        // SAFETY: opens a file without O_CLOEXEC, as a library could; the
        // descriptor stays open for the rest of the process.
        let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY) };
        control().stray_fd.store(fd, SeqCst);
    }
}

/// The body to send: `payload`, or incompressible bytes of the size the
/// test set, for a send that fills the socket buffers.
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

/// An `ExportMetricsServiceRequest` with one gauge of `points` points.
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

/// After each send.
pub(crate) fn sent(_sent: &SendOutcome) {}

/// After each outcome.
pub(crate) fn finished(outcome: Outcome) {
    let c = control();
    match outcome {
        Outcome::Accepted => c.accepted.fetch_add(1, SeqCst),
        Outcome::Failed => c.failed.fetch_add(1, SeqCst),
        _ => 0,
    };
}

fn raise(stage: Stage, kind: u32) {
    match kind {
        k if k == Kind::Pause as u32 => pause(stage),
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

// ------------------------------------------------------------ SQL functions

/// Sets the fault of the exporter: `stage:kind`, or '' for none, after
/// `skip` chances to fire.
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

/// Sets a value of the hooks: `resume` (0 or 1), `body_bytes` or `points`
/// (a gauge request of that many points, 0 for the launcher's payload).
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_set(name: &str, value: i64) -> bool {
    let c = control();
    match name {
        "resume" => c.resume.store(value != 0, SeqCst),
        "body_bytes" => c
            .body_bytes
            .store(u64::try_from(value).unwrap_or(0), SeqCst),
        "points" => c.points.store(u64::try_from(value).unwrap_or(0), SeqCst),
        _ => return false,
    }
    crate::shmem::wake_exporter(crate::shmem::Exporter::Metrics);
    true
}

/// The counters of the hooks, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_state() -> String {
    let c = control();
    let values: [(&str, i64); 10] = [
        ("reloads", i(c.reloads.load(SeqCst))),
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
        ("failed", i(c.failed.load(SeqCst))),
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
