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

use std::alloc::{Layout, alloc};
use std::borrow::Cow;
use std::ffi::{CString, c_int};
use std::fmt::Write as _;
use std::io;
use std::os::fd::AsRawFd as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::handoff::Outcome;
use argus_core::http::client::Compression;
use argus_core::http::retry::{SendOutcome, State};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::exporter::{self, Settings};

static TEST_EXPORTER: GucSetting<bool> = GucSetting::<bool>::new(false);
static URL: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GETENT: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(0);
static SKIP_CLOEXEC: GucSetting<bool> = GucSetting::<bool>::new(false);
static COMPRESSION: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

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

/// What a fault does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pause = 1,
    Fatal = 2,
    /// An ERROR raised by PostgreSQL, in C.
    Error = 3,
    /// An ERROR raised from Rust with `ereport!`.
    RustError = 4,
    Panic = 5,
    /// An allocation of 2^62 bytes, which the system refuses.
    Alloc = 6,
    /// The ERROR of `WaitLatchOrSocket` itself, on a regular file.
    Epoll = 7,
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
        "error" => Kind::Error,
        "rust_error" => Kind::RustError,
        "panic" => Kind::Panic,
        "alloc" => Kind::Alloc,
        "epoll" => Kind::Epoll,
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
    warning_delay_ms: AtomicU64,
    in_warning: AtomicU32,
    max_bytes: AtomicU64,
    // Written by the exporter.
    paused_at: AtomicU32,
    spawns: AtomicU64,
    by_close_range: AtomicU64,
    by_listing: AtomicU64,
    cloexec_failed: AtomicU64,
    sends: AtomicU64,
    accepted: AtomicU64,
    failed: AtomicU64,
    other: AtomicU64,
    stopped: AtomicU64,
    stray_fd: AtomicI32,
    raised: AtomicU32,
    reloads: AtomicU64,
    retries: AtomicU32,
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
    GucRegistry::define_string_guc(
        c"pg_argus.test_exporter_compression",
        c"Compression of the metrics exporter in the tests: gzip or none.",
        c"",
        &COMPRESSION,
        GucContext::Sighup,
        GucFlags::empty(),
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
pub(crate) fn settings() -> Settings {
    Settings {
        url: text(&URL),
        getent: text(&GETENT).map(PathBuf::from),
        otlp_timeout: match u64::try_from(TIMEOUT_MS.get()) {
            Ok(0) | Err(_) => exporter::OTLP_TIMEOUT,
            Ok(ms) => Duration::from_millis(ms),
        },
        compression: if text(&COMPRESSION).as_deref() == Some("none") {
            Compression::None
        } else {
            Compression::Gzip
        },
    }
}

// ------------------------------------------------------------ hook points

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

/// The request size limit that a test set, if any.
pub(crate) fn max_bytes() -> Option<usize> {
    usize::try_from(control().max_bytes.load(SeqCst))
        .ok()
        .filter(|bytes| *bytes > 0)
}

/// A protobuf field of wire type 2 (length-delimited).
fn field(number: u8, value: &[u8]) -> Vec<u8> {
    let mut out = vec![(number << 3) | 2];
    let mut length = value.len();
    loop {
        let low = u8::try_from(length & 0x7f).unwrap_or(0);
        length >>= 7;
        if length == 0 {
            out.push(low);
            break;
        }
        out.push(low | 0x80);
    }
    out.extend_from_slice(value);
    out
}

/// An `ExportMetricsServiceRequest` with one gauge of `points` points,
/// encoded by hand (opentelemetry-proto 0.33.1 field numbers): request 1
/// resource_metrics, 2 scope_metrics, 2 metrics, metric 1 name and 5 gauge,
/// gauge 1 data_points, point 3 time_unix_nano (fixed64) and 6 as_int
/// (sfixed64).
fn gauge_request(points: u64) -> Vec<u8> {
    let mut gauge = Vec::new();
    for n in 0..points {
        let mut point = vec![(3 << 3) | 1];
        point.extend_from_slice(&n.saturating_add(1).to_le_bytes());
        point.push((6 << 3) | 1);
        point.extend_from_slice(&n.to_le_bytes());
        gauge.extend(field(1, &point));
    }
    let metric = [field(1, b"m"), field(5, &gauge)].concat();
    field(1, &field(2, &field(2, &metric)))
}

/// Before the exporter writes a failure warning: holds it for the time a
/// test set, as a log on a disk that does not answer would. A signal does
/// not shorten the hold.
pub(crate) fn before_warning() {
    let c = control();
    let ms = c.warning_delay_ms.load(SeqCst);
    if ms > 0 {
        c.in_warning.store(1, SeqCst);
        std::thread::sleep(Duration::from_millis(ms));
        c.in_warning.store(0, SeqCst);
    }
}

/// After each send. It writes no log line: a write to a log on a slow
/// disk would delay the exit after a SIGTERM, which the exporter itself
/// does not do.
pub(crate) fn sent(sent: &SendOutcome) {
    let c = control();
    c.sends.fetch_add(1, SeqCst);
    if sent.state == State::Stopped {
        c.stopped.fetch_add(1, SeqCst);
    }
    c.retries.store(sent.retries, SeqCst);
}

/// After each outcome.
pub(crate) fn finished(outcome: Outcome) {
    let c = control();
    let counter = match outcome {
        Outcome::Accepted => &c.accepted,
        Outcome::Failed => &c.failed,
        _ => &c.other,
    };
    counter.fetch_add(1, SeqCst);
}

fn raise(stage: Stage, kind: u32) {
    control().raised.store(code_of(stage, kind), SeqCst);
    match kind {
        k if k == Kind::Pause as u32 => pause(stage),
        k if k == Kind::Fatal as u32 => {
            ereport!(
                FATAL,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test exporter: FATAL as asked"
            );
        }
        k if k == Kind::Error as u32 => c_error(),
        k if k == Kind::RustError as u32 => {
            ereport!(
                ERROR,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "pg_argus test exporter: ERROR as asked"
            );
        }
        k if k == Kind::Panic as u32 => rust_panic(),
        k if k == Kind::Alloc as u32 => huge_allocation(),
        k if k == Kind::Epoll as u32 => epoll_error(),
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
        // SAFETY: MyLatch is this process's latch.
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
    c.paused_at.store(0, SeqCst);
}

/// An ERROR inside PostgreSQL: the lookup of a tranche that does not exist.
fn c_error() {
    // SAFETY: the function reads the tranche list and raises an ERROR for a
    // name that is not there, which pgrx's guard turns into a panic.
    unsafe {
        pg_sys::GetNamedLWLockTranche(c"pg_argus test: no such tranche".as_ptr());
    }
}

#[expect(clippy::panic, reason = "the test injects a Rust panic")]
fn rust_panic() {
    panic!("pg_argus test exporter: panic as asked");
}

fn huge_allocation() {
    let Ok(layout) = Layout::from_size_align(std::hint::black_box(1 << 62), 16) else {
        return;
    };
    // SAFETY: a size that is not zero; the allocator ends the process with
    // FATAL instead of returning null.
    std::hint::black_box(unsafe { alloc(layout) });
}

/// `WaitLatchOrSocket` on a regular file, which epoll refuses with an
/// ERROR.
fn epoll_error() {
    let Ok(file) = std::fs::File::open("PG_VERSION") else {
        return;
    };
    // SAFETY: the latch is this process's; the descriptor is open; the
    // ERROR unwinds through pgrx's guard.
    unsafe {
        pg_sys::WaitLatchOrSocket(
            pg_sys::MyLatch,
            (pg_sys::WL_LATCH_SET | pg_sys::WL_SOCKET_READABLE | pg_sys::WL_EXIT_ON_PM_DEATH)
                as c_int,
            file.as_raw_fd(),
            0,
            pg_sys::PG_WAIT_EXTENSION,
        );
    }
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

/// Sets a value of the hooks: `resume` (0 or 1), `body_bytes`, `points` (a
/// gauge request of that many points, 0 for the launcher's payload),
/// `max_bytes` (0 for the exporter's own) or `warning_delay_ms`.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_set(name: &str, value: i64) -> bool {
    let c = control();
    match name {
        "resume" => c.resume.store(value != 0, SeqCst),
        "body_bytes" => c
            .body_bytes
            .store(u64::try_from(value).unwrap_or(0), SeqCst),
        "points" => c.points.store(u64::try_from(value).unwrap_or(0), SeqCst),
        "warning_delay_ms" => c
            .warning_delay_ms
            .store(u64::try_from(value).unwrap_or(0), SeqCst),
        "max_bytes" => c.max_bytes.store(u64::try_from(value).unwrap_or(0), SeqCst),
        _ => return false,
    }
    crate::shmem::wake_exporter(crate::shmem::Exporter::Metrics);
    true
}

/// The counters of the hooks, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_state() -> String {
    let c = control();
    let values: [(&str, i64); 18] = [
        ("reloads", i(c.reloads.load(SeqCst))),
        ("in_warning", c.in_warning.load(SeqCst).into()),
        (
            "undelivered",
            i(crate::shmem::Counters::get(
                &crate::shmem::COUNTERS.get().undelivered,
                crate::shmem::Exporter::Metrics,
            )),
        ),
        ("retries", c.retries.load(SeqCst).into()),
        ("fault", c.fault.load(SeqCst).into()),
        ("paused_at", c.paused_at.load(SeqCst).into()),
        ("spawns", i(c.spawns.load(SeqCst))),
        ("by_close_range", i(c.by_close_range.load(SeqCst))),
        ("by_listing", i(c.by_listing.load(SeqCst))),
        ("cloexec_failed", i(c.cloexec_failed.load(SeqCst))),
        ("sends", i(c.sends.load(SeqCst))),
        ("accepted", i(c.accepted.load(SeqCst))),
        ("failed", i(c.failed.load(SeqCst))),
        ("other", i(c.other.load(SeqCst))),
        ("stopped", i(c.stopped.load(SeqCst))),
        ("stray_fd", c.stray_fd.load(SeqCst).into()),
        ("raised", c.raised.load(SeqCst).into()),
        ("child", exporter::CHILD.load(SeqCst).into()),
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
