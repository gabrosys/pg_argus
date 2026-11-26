//! A test worker that runs the cases of the wait contract of argus-core
//! (`http::wait::Wait`) on [`PgWait`], in a real background worker, and logs
//! one line per case.

use std::io;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use argus_core::http::wait::{Interest, Interrupt, Wait, Woken};
use pgrx::prelude::*;

use crate::exporter;
use crate::wait::PgWait;

/// A test worker that runs the cases of the wait contract on [`PgWait`] and
/// logs one line per case, then `pg_argus test wait: done`.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_wait_main(_arg: pg_sys::Datum) {
    // SAFETY: first thing in the worker's main function, signals blocked.
    unsafe { exporter::install_handlers() };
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
        "a_closed_descriptor_a_file_and_dev_null_are_errors_and_leak_nothing",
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
    super::exporter::wait_counts()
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
        result
            .as_ref()
            .is_err_and(|e| e.contains("other than the process's own"))
            && calls == 0,
        || format!("{result:?}, {calls} calls"),
    )
}

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, Iterator::count)
}

fn bad_descriptors(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let before = descriptors();
    let file = std::fs::File::open("PG_VERSION").map_err(|e| e.to_string())?;
    // A character device without poll: epoll_ctl refuses it as a file.
    let null = std::fs::File::open("/dev/null").map_err(|e| e.to_string())?;
    // A number that is not open in a worker. No BorrowedFd can name it, so
    // the check of the wait is called with the number itself.
    let closed = crate::wait::unwaitable(999).and_then(|e| e.raw_os_error());
    check(closed == Some(libc::EBADF), || {
        format!("closed: {closed:?}")
    })?;
    for _ in 0..20 {
        for (name, fd) in [("file", file.as_fd()), ("/dev/null", null.as_fd())] {
            let error = wait
                .wait(Some(fd), Interest::Read, MS(1), Interrupt::OnShutdown)
                .err()
                .and_then(|e| e.raw_os_error());
            check(error == Some(libc::EPERM), || format!("{name}: {error:?}"))?;
        }
    }
    drop(file);
    drop(null);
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
