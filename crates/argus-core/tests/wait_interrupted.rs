//! A `poll` that a signal interrupts is retried by `TestWait` for the time
//! left (design sections 2 and 9.1).
//!
//! A signal interrupts a `poll` only when it has a handler, and to install
//! one takes `unsafe` code. The handler that Rust's runtime installs for
//! SIGSEGV serves: for a signal that no fault caused it restores the default
//! action and returns. It is used up then and only the thread that waits may
//! get the signal, so the wait runs in a child process with one thread. The
//! test harness has two, hence the `main` here. That the handler ran shows in
//! the set of the signals that the child catches.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

mod common;

use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use common::{scaled, within};
use rustix::process::{Pid, Signal, kill_process};

const CHILD: &str = "ARGUS_TEST_WAIT_CHILD";
/// Printed by the child just before its wait.
const WAITING: &str = "the child waits";

fn main() {
    if std::env::var_os(CHILD).is_some() {
        child();
    } else {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .env(CHILD, "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            interrupt(&child, &mut out);
        }));
        if interrupted.is_err() {
            let _ = child.kill();
        }
        let status = child.wait().unwrap();
        if let Err(panic) = interrupted {
            std::panic::resume_unwind(panic);
        }
        assert!(status.success(), "{status}");
    }
}

/// How long the child waits: longer than the parent takes to interrupt it.
fn time() -> Duration {
    scaled(Duration::from_secs(1))
}

fn child() {
    let w = TestWait::new().unwrap();
    let start = Instant::now();
    println!("{WAITING}");
    let r = w.wait(None, Interest::None, time(), Interrupt::OnShutdown);
    assert_eq!(r.unwrap(), Woken::TimedOut);
    let took = start.elapsed();
    assert!(took >= time(), "{took:?}");
    assert!(took < time() + within(Duration::from_secs(1)), "{took:?}");
}

/// Interrupts the wait of the child with a signal whose handler runs.
fn interrupt(child: &Child, out: &mut BufReader<ChildStdout>) {
    let mut line = String::new();
    out.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), WAITING);
    // Asleep after that line, with one thread: in the wait.
    until(|| field(child, "State:").starts_with('S'));
    assert_eq!(field(child, "Threads:"), "1");
    assert!(catches_segv(child), "Rust's runtime has no handler");
    kill_process(Pid::from_child(child), Signal::SEGV).unwrap();
    until(|| !catches_segv(child));
}

fn until(done: impl Fn() -> bool) {
    let end = Instant::now() + scaled(Duration::from_secs(10));
    while !done() {
        assert!(Instant::now() < end, "the child is not where it should be");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A field of `/proc/<pid>/status`.
fn field(child: &Child, name: &str) -> String {
    let status = fs::read_to_string(format!("/proc/{}/status", child.id())).unwrap();
    status
        .lines()
        .find_map(|l| l.strip_prefix(name))
        .unwrap_or_else(|| panic!("no {name}"))
        .trim()
        .to_owned()
}

/// Whether the child has a handler of SIGSEGV.
fn catches_segv(child: &Child) -> bool {
    let caught = u64::from_str_radix(&field(child, "SigCgt:"), 16).unwrap();
    caught & (1 << (Signal::SEGV.as_raw() - 1)) != 0
}
