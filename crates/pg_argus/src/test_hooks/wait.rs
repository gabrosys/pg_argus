//! Runs the cases of the wait contract of argus-core on [`PgWait`] in a real
//! background worker.

use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use argus_core::http::wait::{Interest, Interrupt, Wait, Woken};
use pgrx::prelude::*;

use crate::exporter;
use crate::wait::PgWait;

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
    // The positive control of the S2 test, which traces thread starts: the
    // only thread a server process starts.
    if std::thread::spawn(|| ()).join().is_err() {
        failed = failed.saturating_add(1);
    }
    log!("pg_argus test wait: done, {passed} passed, {failed} failed");
}

type Case = fn(&Arc<dyn Wait>) -> Result<(), String>;

const CASES: [(&str, Case); 21] = [
    ("pure_wait_times_out_after_the_timeout", pure_wait),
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

fn reap(mut child: Child) {
    let _ = child.wait();
}

fn check(ok: bool, what: impl FnOnce() -> String) -> Result<(), String> {
    if ok { Ok(()) } else { Err(what()) }
}

fn waited(
    wait: &Arc<dyn Wait>,
    fd: Option<BorrowedFd<'_>>,
    interest: Interest,
    timeout: Duration,
) -> Result<(Woken, Duration), String> {
    in_mode(wait, fd, interest, timeout, Interrupt::OnShutdown)
}

fn in_mode(
    wait: &Arc<dyn Wait>,
    fd: Option<BorrowedFd<'_>>,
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

/// Whether the upper time bounds of the contract are checked: on the dedicated
/// machine only (`ARGUS_TEST_TIMING=1` in the server's environment). The lower
/// bounds and the outcomes are checked everywhere.
fn timing() -> bool {
    std::env::var_os("ARGUS_TEST_TIMING").is_some_and(|value| value == "1")
}
const MS: fn(u64) -> Duration = Duration::from_millis;

fn pair() -> Result<(UnixStream, UnixStream), String> {
    UnixStream::pair().map_err(|e| e.to_string())
}

fn put(stream: &UnixStream) -> Result<(), String> {
    use std::io::Write as _;
    (&*stream).write_all(b"x").map_err(|e| e.to_string())
}

fn pure_wait(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (woken, took) = waited(wait, None, Interest::None, MS(50))?;
    check(
        woken == Woken::TimedOut
            && took >= MS(50)
            && (!timing() || took < MS(50).saturating_add(SLACK)),
        || format!("{woken:?} after {took:?}"),
    )
}

fn readable(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let mut child = shell("sleep 0.03; echo x", Stdio::piped())?;
    let out = child.stdout.take().ok_or("no output")?;
    let (woken, took) = waited(
        wait,
        Some(out.as_fd()),
        Interest::Read,
        Duration::from_secs(30),
    )?;
    reap(child);
    check(
        woken == Woken::Ready && (!timing() || took < SLACK.saturating_mul(10)),
        || format!("{woken:?} after {took:?}"),
    )
}

fn writable(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, _b) = pair()?;
    let w = waited(wait, Some(a.as_fd()), Interest::Write, Duration::ZERO)?.0;
    let rw = waited(wait, Some(a.as_fd()), Interest::ReadWrite, Duration::ZERO)?.0;
    let r = waited(wait, Some(a.as_fd()), Interest::Read, Duration::ZERO)?.0;
    check(
        w == Woken::Ready && rw == Woken::Ready && r == Woken::TimedOut,
        || format!("{w:?} {rw:?} {r:?}"),
    )
}

fn none_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, _b) = pair()?;
    let (woken, took) = waited(wait, Some(a.as_fd()), Interest::None, MS(20))?;
    check(woken == Woken::TimedOut && took >= MS(20), || {
        format!("{woken:?} after {took:?}")
    })
}

fn hangup(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    drop(b);
    for interest in [Interest::Read, Interest::Write, Interest::ReadWrite] {
        let (woken, _) = waited(wait, Some(a.as_fd()), interest, Duration::from_secs(30))?;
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
    )?
    .0;
    let (r, w) = io::pipe().map_err(|e| e.to_string())?;
    drop(r);
    let second = waited(
        wait,
        Some(w.as_fd()),
        Interest::Write,
        Duration::from_secs(30),
    )?
    .0;
    check(first == Woken::Ready && second == Woken::Ready, || {
        format!("{first:?} {second:?}")
    })
}

/// Waits of `timeout`, each of which must time out no earlier, until `seen` holds
/// after one: the shell that signals can start late on a loaded machine. Once it
/// has ended its signals have arrived, so the wait after that decides.
fn waits_until(
    wait: &Arc<dyn Wait>,
    mut child: Child,
    timeout: Duration,
    mut seen: impl FnMut() -> bool,
) -> Result<(), String> {
    let start = Instant::now();
    loop {
        let ended = child.try_wait().map_err(|e| e.to_string())?.is_some();
        let (woken, took) = waited(wait, None, Interest::None, timeout)?;
        check(
            woken == Woken::TimedOut && took >= timeout && !wait.shutdown_requested(),
            || format!("{woken:?} after {took:?}"),
        )?;
        if seen() {
            reap(child);
            return Ok(());
        }
        if ended || start.elapsed() > Duration::from_secs(600) {
            reap(child);
            return Err(format!("not seen after the shell's signals, ended {ended}"));
        }
    }
}

fn spurious(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell(
        "for i in 1 2 3 4 5 6 7 8 9 10; do sleep 0.005; kill -HUP $P; done",
        Stdio::null(),
    )?;
    // Only a wait resets the latch: a reset is a wake that a wait went on after.
    let (_, resets) = counts();
    waits_until(wait, child, MS(100), || counts().1 > resets)
}

fn storm(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell(
        "i=0; while [ $i -lt 400 ]; do kill -HUP $P; i=$((i+1)); done",
        Stdio::null(),
    )?;
    let (calls, resets) = counts();
    let before = cpu();
    let (woken, took) = waited(wait, None, Interest::None, MS(150))?;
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
    let (woken, took) = waited(wait, None, Interest::None, MS(100))?;
    let resets = counts().1.saturating_sub(resets);
    check(
        woken == Woken::TimedOut && took >= MS(100) && resets == 1,
        || format!("{woken:?} after {took:?}, {resets} resets"),
    )
}

fn shutdown_during(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell("sleep 0.05; kill -TERM $P", Stdio::null())?;
    let (woken, took) = waited(wait, None, Interest::None, Duration::from_secs(30))?;
    reap(child);
    check(
        woken == Woken::Shutdown
            && (!timing() || took < Duration::from_secs(10))
            && wait.shutdown_requested(),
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
        let woken = waited(wait, None, Interest::None, Duration::from_secs(30))?.0;
        let took = start.elapsed().saturating_sub(MS(50));
        reap(child);
        check(
            woken == Woken::Shutdown && (!timing() || took < SLACK),
            || format!("{woken:?} {took:?}"),
        )?;
        best = best.min(took);
    }
    log!(
        "pg_argus test wait: best shutdown return {} us",
        best.as_micros()
    );
    check(!timing() || best < MS(20), || format!("best {best:?}"))
}

fn none_hangup(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    drop(b);
    let (woken, took) = waited(wait, Some(a.as_fd()), Interest::None, MS(20))?;
    check(woken == Woken::TimedOut && took >= MS(20), || {
        format!("{woken:?} after {took:?}")
    })
}

fn entry_keeps_latch(wait: &Arc<dyn Wait>) -> Result<(), String> {
    set_shutdown();
    set_latch();
    let (calls, resets) = counts();
    let woken = waited(wait, None, Interest::None, Duration::ZERO)?.0;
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
        let woken = waited(wait, Some(a.as_fd()), Interest::Read, timeout)?.0;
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
    let (woken, took) = in_mode(wait, None, Interest::None, MS(100), Interrupt::Ignore)?;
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
    let (woken, took) = in_mode(wait, None, Interest::None, MS(150), Interrupt::Ignore)?;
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
    let woken = in_mode(
        wait,
        Some(a.as_fd()),
        Interest::Read,
        Duration::from_secs(30),
        Interrupt::Ignore,
    )?
    .0;
    check(woken == Woken::Ready, || format!("{woken:?}"))
}

fn latch_and_ready(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let (a, b) = pair()?;
    put(&b)?;
    set_latch();
    let (calls, resets) = counts();
    let woken = waited(wait, Some(a.as_fd()), Interest::Read, Duration::ZERO)?.0;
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
    let woken = waited(wait, Some(a.as_fd()), Interest::Read, Duration::ZERO)?.0;
    let calls = counts().0.saturating_sub(calls);
    check(woken == Woken::TimedOut && calls == 2, || {
        format!("{woken:?}, {calls} calls")
    })
}

fn one_microsecond(wait: &Arc<dyn Wait>) -> Result<(), String> {
    // 1 ns too: shorter than the time between any two clock reads.
    for timeout in [Duration::from_micros(1), Duration::from_nanos(1)]
        .into_iter()
        .flat_map(|timeout| std::iter::repeat_n(timeout, 20))
    {
        let (woken, took) = waited(wait, None, Interest::None, timeout)?;
        check(woken == Woken::TimedOut && took >= MS(1), || {
            format!("{woken:?} after {took:?}")
        })?;
    }
    Ok(())
}

fn reload_pending(wait: &Arc<dyn Wait>) -> Result<(), String> {
    let child = shell("sleep 0.03; kill -HUP $P", Stdio::null())?;
    // SAFETY: a flag of this process that its SIGHUP handler sets.
    waits_until(wait, child, MS(150), || unsafe {
        (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0
    })
}
