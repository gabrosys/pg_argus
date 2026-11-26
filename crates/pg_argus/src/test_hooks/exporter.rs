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
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use argus_core::handoff::Outcome;
use argus_core::http::retry::{SendOutcome, State};
use argus_core::http::wait::{Interest, Interrupt, Wait, Woken};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};

use crate::exporter::{self, Settings};
use crate::wait::PgWait;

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
    Some(((stage as u32) << 8) | kind as u32)
}

/// Shared state of the hooks.
#[derive(Debug, Default)]
pub(crate) struct Control {
    // Written by the test.
    fault: AtomicU32,
    skip: AtomicU32,
    resume: AtomicBool,
    body_bytes: AtomicU64,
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

fn code(stage: Stage, kind: Kind) -> u32 {
    ((stage as u32) << 8) | kind as u32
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
    control().raised.store(((stage as u32) << 8) | kind, SeqCst);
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
    use std::os::fd::AsRawFd as _;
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

/// Sets a value of the hooks: `resume` (0 or 1) or `body_bytes`.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_set(name: &str, value: i64) -> bool {
    let c = control();
    match name {
        "resume" => c.resume.store(value != 0, SeqCst),
        "body_bytes" => c
            .body_bytes
            .store(u64::try_from(value).unwrap_or(0), SeqCst),
        _ => return false,
    }
    crate::shmem::wake_exporter(crate::shmem::Exporter::Metrics);
    true
}

/// The counters of the hooks, as `name=value` lines.
#[pg_extern(sql = false)]
fn pg_argus_test_exporter_state() -> String {
    let c = control();
    let values: [(&str, i64); 16] = [
        ("reloads", i(c.reloads.load(SeqCst))),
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

// ------------------------------------------------------- the wait contract

/// A test worker that runs the cases of the wait contract on [`PgWait`] and
/// logs one line per case, then `pg_argus test wait: done`.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_wait_main(_arg: pg_sys::Datum) {
    exporter::install_handlers();
    // SAFETY: the main function of the worker, after the SIGTERM handler.
    let wait: Arc<dyn Wait> = Arc::new(unsafe { PgWait::new() });
    let mut failed = 0_u32;
    let mut passed = 0_u32;
    for (name, case) in CASES {
        reset_state();
        match case(&wait) {
            Ok(()) => {
                passed = passed.saturating_add(1);
                log!("pg_argus test wait: {name}: ok");
            }
            Err(why) => {
                failed = failed.saturating_add(1);
                log!("pg_argus test wait: {name}: FAILED: {why}");
            }
        }
        reset_state();
    }
    log!("pg_argus test wait: done, {passed} passed, {failed} failed");
}

type Case = fn(&Arc<dyn Wait>) -> Result<(), String>;

const CASES: [(&str, Case); 27] = [
    ("pure_wait_times_out_after_the_timeout", pure_wait),
    ("zero_timeout_polls_once", zero_timeout),
    ("readable_descriptor_is_ready", readable),
    ("writable_descriptor_is_ready_for_write_only", writable),
    ("interest_none_times_out_on_a_ready_descriptor", none_ready),
    ("hangup_counts_as_ready", hangup),
    ("hangup_of_a_pipe_counts_as_ready", pipe_hangup),
    ("spurious_wake_does_not_shorten_the_wait", spurious),
    ("wake_storm_does_not_shorten_or_burn_cpu", storm),
    ("wake_after_the_storm_is_still_waited_out", after_storm),
    ("shutdown_during_a_wait_returns_quickly", shutdown_during),
    (
        "shutdown_returns_within_20_ms_of_the_request",
        shutdown_prompt,
    ),
    (
        "interest_none_ignores_the_descriptor_hangup_included",
        none_hangup,
    ),
    ("timeouts_are_whole_milliseconds_rounded_up", rounded_up),
    (
        "shutdown_return_on_entry_does_not_reset_the_latch",
        entry_keeps_latch,
    ),
    (
        "pending_shutdown_returns_at_once_and_wins_over_a_ready_descriptor",
        pending_wins,
    ),
    (
        "ignore_runs_the_full_time_under_a_pending_shutdown",
        ignore_pending,
    ),
    (
        "ignore_runs_the_full_time_when_shutdown_arrives_during_the_wait",
        ignore_arrives,
    ),
    (
        "ignore_still_returns_ready_under_a_pending_shutdown",
        ignore_ready,
    ),
    ("very_long_timeouts_do_not_overflow", very_long),
    ("arc_of_a_wait_is_a_wait", arc_wait),
    (
        "a_set_latch_hides_no_ready_descriptor_at_a_zero_timeout",
        latch_and_ready,
    ),
    (
        "a_set_latch_and_nothing_ready_times_out_after_two_calls",
        latch_not_ready,
    ),
    (
        "one_microsecond_waits_at_least_one_millisecond",
        one_microsecond,
    ),
    ("a_wait_on_another_thread_is_an_error", other_thread),
    (
        "a_closed_descriptor_and_a_file_are_errors_and_leak_nothing",
        bad_descriptors,
    ),
    (
        "sighup_ends_no_wait_and_leaves_the_reload_pending",
        reload_pending,
    ),
];

fn reset_state() {
    // SAFETY: flags of this process that its handlers set; the latch is its
    // own.
    unsafe {
        (&raw mut pg_sys::ShutdownRequestPending).write_volatile(0);
        (&raw mut pg_sys::ConfigReloadPending).write_volatile(0);
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
}

fn set_shutdown() {
    // SAFETY: as in `reset_state`.
    unsafe { (&raw mut pg_sys::ShutdownRequestPending).write_volatile(1) };
}

fn set_latch() {
    // SAFETY: the latch of this process.
    unsafe { pg_sys::SetLatch(pg_sys::MyLatch) };
}

fn latch_is_set() -> bool {
    // SAFETY: the latch of this process, which MyLatch points to.
    unsafe { (&raw const (*pg_sys::MyLatch).is_set).read_volatile() != 0 }
}

fn counts() -> (u64, u64) {
    (WAIT_CALLS.load(SeqCst), WAIT_RESETS.load(SeqCst))
}

fn cpu() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage fills the structure when it returns 0.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Duration::ZERO;
    }
    // SAFETY: filled above.
    let usage = unsafe { usage.assume_init() };
    let us = |t: libc::timeval| {
        Duration::from_secs(u64::try_from(t.tv_sec).unwrap_or(0))
            .saturating_add(Duration::from_micros(u64::try_from(t.tv_usec).unwrap_or(0)))
    };
    us(usage.ru_utime).saturating_add(us(usage.ru_stime))
}

/// A shell that runs `script` with `$P` set to this process.
fn shell(script: &str, stdout: Stdio) -> Result<Child, String> {
    Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .env("P", std::process::id().to_string())
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("could not start the shell: {e}"))
}

/// Reaps a shell that has ended or is about to.
fn reap(mut child: Child) {
    let _ = child.wait();
}

fn check(ok: bool, what: impl FnOnce() -> String) -> Result<(), String> {
    if ok { Ok(()) } else { Err(what()) }
}

fn waited(
    wait: &Arc<dyn Wait>,
    fd: Option<std::os::fd::BorrowedFd<'_>>,
    interest: Interest,
    timeout: Duration,
    mode: Interrupt,
) -> Result<(Woken, Duration), String> {
    let start = Instant::now();
    let woken = wait
        .wait(fd, interest, timeout, mode)
        .map_err(|e| format!("the wait failed: {e}"))?;
    Ok((woken, start.elapsed()))
}

const SLACK: Duration = Duration::from_secs(1);
const MS: fn(u64) -> Duration = Duration::from_millis;

fn pair() -> Result<(UnixStream, UnixStream), String> {
    UnixStream::pair().map_err(|e| e.to_string())
}

fn put(stream: &UnixStream) -> Result<(), String> {
    use std::io::Write as _;
    (&*stream).write_all(b"x").map_err(|e| e.to_string())
}

fn pure_wait(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (woken, took) = waited(wait, None, Interest::None, MS(50), Interrupt::OnShutdown)?;
    check(
        woken == Woken::TimedOut && took >= MS(50) && took < MS(50).saturating_add(SLACK),
        || format!("{woken:?} after {took:?}"),
    )
}

fn zero_timeout(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    let (first, _) = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?;
    put(&b)?;
    let (second, _) = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?;
    check(first == Woken::TimedOut && second == Woken::Ready, || {
        format!("{first:?}, {second:?}")
    })
}

fn readable(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let mut child = shell("sleep 0.03; echo x", Stdio::piped())?;
    let out = child.stdout.take().ok_or("no output")?;
    let (woken, took) = waited(
        wait,
        Some(out.as_fd()),
        Interest::Read,
        Duration::from_secs(30),
        Interrupt::OnShutdown,
    )?;
    reap(child);
    check(
        woken == Woken::Ready && took < SLACK.saturating_mul(10),
        || format!("{woken:?} after {took:?}"),
    )
}

fn writable(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, _b) = pair()?;
    let w = waited(
        wait,
        Some(a.as_fd()),
        Interest::Write,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    let rw = waited(
        wait,
        Some(a.as_fd()),
        Interest::ReadWrite,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    let r = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    check(
        w == Woken::Ready && rw == Woken::Ready && r == Woken::TimedOut,
        || format!("{w:?} {rw:?} {r:?}"),
    )
}

fn none_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, _b) = pair()?;
    let (woken, took) = waited(
        wait,
        Some(a.as_fd()),
        Interest::None,
        MS(20),
        Interrupt::OnShutdown,
    )?;
    check(woken == Woken::TimedOut && took >= MS(20), || {
        format!("{woken:?} after {took:?}")
    })
}

fn hangup(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    drop(b);
    for interest in [Interest::Read, Interest::Write, Interest::ReadWrite] {
        let (woken, _) = waited(
            wait,
            Some(a.as_fd()),
            interest,
            Duration::from_secs(30),
            Interrupt::OnShutdown,
        )?;
        check(woken == Woken::Ready, || format!("{interest:?}: {woken:?}"))?;
    }
    Ok(())
}

fn pipe_hangup(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (r, w) = io::pipe().map_err(|e| e.to_string())?;
    drop(w);
    let first = waited(
        wait,
        Some(r.as_fd()),
        Interest::Read,
        Duration::from_secs(30),
        Interrupt::OnShutdown,
    )?
    .0;
    let (r, w) = io::pipe().map_err(|e| e.to_string())?;
    drop(r);
    let second = waited(
        wait,
        Some(w.as_fd()),
        Interest::Write,
        Duration::from_secs(30),
        Interrupt::OnShutdown,
    )?
    .0;
    check(first == Woken::Ready && second == Woken::Ready, || {
        format!("{first:?} {second:?}")
    })
}

fn spurious(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell(
        "for i in 1 2 3 4 5 6 7 8 9 10; do sleep 0.005; kill -HUP $P; done",
        Stdio::null(),
    )?;
    let (_, resets) = counts();
    let (woken, took) = waited(wait, None, Interest::None, MS(100), Interrupt::OnShutdown)?;
    let woke = counts().1.saturating_sub(resets);
    reap(child);
    check(
        woken == Woken::TimedOut && took >= MS(100) && woke >= 1 && !wait.shutdown_requested(),
        || format!("{woken:?} after {took:?}, {woke} resets"),
    )
}

fn storm(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell(
        "i=0; while [ $i -lt 400 ]; do kill -HUP $P; i=$((i+1)); done",
        Stdio::null(),
    )?;
    let (calls, resets) = counts();
    let before = cpu();
    let (woken, took) = waited(wait, None, Interest::None, MS(150), Interrupt::OnShutdown)?;
    let used = cpu().saturating_sub(before);
    let (calls, resets) = (
        counts().0.saturating_sub(calls),
        counts().1.saturating_sub(resets),
    );
    reap(child);
    check(
        woken == Woken::TimedOut
            && took >= MS(150)
            && (1..=resets.saturating_add(1)).contains(&calls)
            && used < MS(90),
        || format!("{woken:?} after {took:?}, {calls} calls, {resets} resets, cpu {used:?}"),
    )
}

fn after_storm(wait: &Arc<dyn Wait>) -> Result<(), String> {
    for _ in 0..10_000 {
        set_latch();
    }
    let (_, resets) = counts();
    let (woken, took) = waited(wait, None, Interest::None, MS(100), Interrupt::OnShutdown)?;
    let resets = counts().1.saturating_sub(resets);
    check(
        woken == Woken::TimedOut && took >= MS(100) && resets == 1,
        || format!("{woken:?} after {took:?}, {resets} resets"),
    )
}

fn shutdown_during(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell("sleep 0.05; kill -TERM $P", Stdio::null())?;
    let (woken, took) = waited(
        wait,
        None,
        Interest::None,
        Duration::from_secs(30),
        Interrupt::OnShutdown,
    )?;
    reap(child);
    check(
        woken == Woken::Shutdown && took < Duration::from_secs(10) && wait.shutdown_requested(),
        || format!("{woken:?} after {took:?}"),
    )
}

fn shutdown_prompt(wait: &Arc<dyn Wait>) -> Result<(), String> {
    // The shell sleeps 50 ms after its start; what is above that is its
    // delay, the delivery of the signal and the return of the wait.
    let mut best = Duration::MAX;
    for _ in 0..5 {
        reset_state();
        let start = Instant::now();
        let child = shell("sleep 0.05; kill -TERM $P", Stdio::null())?;
        let woken = waited(
            wait,
            None,
            Interest::None,
            Duration::from_secs(30),
            Interrupt::OnShutdown,
        )?
        .0;
        let took = start.elapsed().saturating_sub(MS(50));
        reap(child);
        check(woken == Woken::Shutdown && took < SLACK, || {
            format!("{woken:?} {took:?}")
        })?;
        best = best.min(took);
    }
    log!(
        "pg_argus test wait: best shutdown return {} us",
        best.as_micros()
    );
    check(best < MS(20), || format!("best {best:?}"))
}

fn none_hangup(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    drop(b);
    let (woken, took) = waited(
        wait,
        Some(a.as_fd()),
        Interest::None,
        MS(20),
        Interrupt::OnShutdown,
    )?;
    check(woken == Woken::TimedOut && took >= MS(20), || {
        format!("{woken:?} after {took:?}")
    })
}

fn rounded_up(wait: &Arc<dyn Wait>) -> Result<(), String> {
    for timeout in [Duration::from_micros(100), Duration::from_micros(900)] {
        let (woken, took) = waited(wait, None, Interest::None, timeout, Interrupt::OnShutdown)?;
        check(woken == Woken::TimedOut && took >= MS(1), || {
            format!("{timeout:?}: {woken:?} {took:?}")
        })?;
    }
    let (calls, _) = counts();
    let (woken, took) = waited(
        wait,
        None,
        Interest::None,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?;
    let calls = counts().0.saturating_sub(calls);
    check(
        woken == Woken::TimedOut && took < SLACK && calls == 1,
        || format!("zero: {woken:?} {took:?}, {calls} calls"),
    )
}

fn entry_keeps_latch(wait: &Arc<dyn Wait>) -> Result<(), String> {
    set_shutdown();
    set_latch();
    let (calls, resets) = counts();
    let woken = waited(
        wait,
        None,
        Interest::None,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    let (calls, resets) = (
        counts().0.saturating_sub(calls),
        counts().1.saturating_sub(resets),
    );
    let set = latch_is_set();
    check(
        woken == Woken::Shutdown && calls == 0 && resets == 0 && set,
        || format!("{woken:?}, {calls} calls, {resets} resets, latch set {set}"),
    )
}

fn pending_wins(wait: &Arc<dyn Wait>) -> Result<(), String> {
    set_shutdown();
    let (a, b) = pair()?;
    put(&b)?;
    for timeout in [Duration::ZERO, Duration::from_secs(30)] {
        let woken = waited(
            wait,
            Some(a.as_fd()),
            Interest::Read,
            timeout,
            Interrupt::OnShutdown,
        )?
        .0;
        check(woken == Woken::Shutdown, || {
            format!("{timeout:?}: {woken:?}")
        })?;
    }
    Ok(())
}

fn ignore_pending(wait: &Arc<dyn Wait>) -> Result<(), String> {
    set_shutdown();
    set_latch();
    let (calls, resets) = counts();
    let before = cpu();
    let (woken, took) = waited(wait, None, Interest::None, MS(100), Interrupt::Ignore)?;
    let used = cpu().saturating_sub(before);
    let (calls, resets) = (
        counts().0.saturating_sub(calls),
        counts().1.saturating_sub(resets),
    );
    check(
        woken == Woken::TimedOut && took >= MS(100) && (resets, calls) == (1, 2) && used < MS(20),
        || format!("{woken:?} after {took:?}, {calls} calls, {resets} resets, cpu {used:?}"),
    )
}

fn ignore_arrives(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell("sleep 0.02; kill -TERM $P", Stdio::null())?;
    let (calls, _) = counts();
    let (woken, took) = waited(wait, None, Interest::None, MS(150), Interrupt::Ignore)?;
    let calls = counts().0.saturating_sub(calls);
    reap(child);
    check(
        woken == Woken::TimedOut && took >= MS(150) && calls <= 2,
        || format!("{woken:?} after {took:?}, {calls} calls"),
    )
}

fn ignore_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    set_shutdown();
    let (a, b) = pair()?;
    put(&b)?;
    let woken = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::from_secs(30),
        Interrupt::Ignore,
    )?
    .0;
    check(woken == Woken::Ready, || format!("{woken:?}"))
}

fn very_long(wait: &Arc<dyn Wait>) -> Result<(), String> {
    for timeout in [
        Duration::MAX,
        Duration::from_secs(u64::MAX),
        Duration::from_secs(1 << 62),
    ] {
        let (a, b) = pair()?;
        put(&b)?;
        let woken = waited(
            wait,
            Some(a.as_fd()),
            Interest::Read,
            timeout,
            Interrupt::OnShutdown,
        )?
        .0;
        check(woken == Woken::Ready, || format!("{timeout:?}: {woken:?}"))?;
    }
    let child = shell("sleep 0.02; kill -TERM $P", Stdio::null())?;
    let woken = waited(
        wait,
        None,
        Interest::None,
        Duration::MAX,
        Interrupt::OnShutdown,
    )?
    .0;
    reap(child);
    check(woken == Woken::Shutdown, || format!("{woken:?}"))
}

fn arc_wait(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let outer: Arc<dyn Wait> = Arc::new(Arc::clone(wait));
    let woken = waited(
        &outer,
        None,
        Interest::None,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    check(
        woken == Woken::TimedOut && !outer.shutdown_requested(),
        || format!("{woken:?}"),
    )
}

fn latch_and_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    put(&b)?;
    set_latch();
    let (calls, resets) = counts();
    let woken = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    let (calls, resets) = (
        counts().0.saturating_sub(calls),
        counts().1.saturating_sub(resets),
    );
    check(woken == Woken::Ready && calls == 2 && resets == 1, || {
        format!("{woken:?}, {calls} calls, {resets} resets")
    })
}

fn latch_not_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, _b) = pair()?;
    set_latch();
    let (calls, _) = counts();
    let woken = waited(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::ZERO,
        Interrupt::OnShutdown,
    )?
    .0;
    let calls = counts().0.saturating_sub(calls);
    check(woken == Woken::TimedOut && calls == 2, || {
        format!("{woken:?}, {calls} calls")
    })
}

fn one_microsecond(wait: &Arc<dyn Wait>) -> Result<(), String> {
    for _ in 0..20 {
        let (woken, took) = waited(
            wait,
            None,
            Interest::None,
            Duration::from_micros(1),
            Interrupt::OnShutdown,
        )?;
        check(woken == Woken::TimedOut && took >= MS(1), || {
            format!("{woken:?} after {took:?}")
        })?;
    }
    Ok(())
}

fn other_thread(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let other = Arc::clone(wait);
    let (calls, _) = counts();
    let result = std::thread::spawn(move || {
        other
            .wait(None, Interest::None, MS(1), Interrupt::OnShutdown)
            .map_err(|e| e.to_string())
    })
    .join()
    .map_err(|_| "the thread panicked".to_owned())?;
    let calls = counts().0.saturating_sub(calls);
    check(
        result.as_ref().is_err_and(|e| e.contains("another thread")) && calls == 0,
        || format!("{result:?}, {calls} calls"),
    )
}

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, Iterator::count)
}

fn bad_descriptors(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let before = descriptors();
    let file = std::fs::File::open("PG_VERSION").map_err(|e| e.to_string())?;
    // SAFETY: 999 is not open in a worker; the wait only looks at it.
    let closed = unsafe { std::os::fd::BorrowedFd::borrow_raw(999) };
    for _ in 0..20 {
        let error = wait
            .wait(Some(closed), Interest::Read, MS(1), Interrupt::OnShutdown)
            .err()
            .and_then(|e| e.raw_os_error());
        check(error == Some(libc::EBADF), || format!("closed: {error:?}"))?;
        let error = wait
            .wait(
                Some(file.as_fd()),
                Interest::Read,
                MS(1),
                Interrupt::OnShutdown,
            )
            .err()
            .and_then(|e| e.raw_os_error());
        check(error == Some(libc::EPERM), || format!("file: {error:?}"))?;
    }
    drop(file);
    let after = descriptors();
    let woken = waited(wait, None, Interest::None, MS(5), Interrupt::OnShutdown)?.0;
    check(after == before && woken == Woken::TimedOut, || {
        format!("{before} descriptors before, {after} after; {woken:?}")
    })
}

fn reload_pending(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell("sleep 0.03; kill -HUP $P", Stdio::null())?;
    let (woken, took) = waited(wait, None, Interest::None, MS(150), Interrupt::OnShutdown)?;
    reap(child);
    // SAFETY: a flag of this process that its SIGHUP handler sets.
    let pending = unsafe { (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0 };
    check(
        woken == Woken::TimedOut && took >= MS(150) && pending,
        || format!("{woken:?} after {took:?}, reload pending {pending}"),
    )
}
