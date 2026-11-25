//! Tests of the wait contract (design sections 2 and 9.1) on `TestWait`.
//!
//! Timing bounds leave at least one second of slack where a loaded machine
//! could break them.
#![cfg(feature = "test-support")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::io::Write;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

mod common;

use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use common::{scaled, within};
use rustix::time::{ClockId, clock_gettime};

const SLACK: Duration = Duration::from_secs(1);

fn tw() -> Arc<TestWait> {
    Arc::new(TestWait::new().unwrap())
}

fn thread_cpu() -> Duration {
    let t = clock_gettime(ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(t.tv_sec).unwrap(),
        u32::try_from(t.tv_nsec).unwrap(),
    )
}

#[test]
fn pure_wait_times_out_after_the_timeout() {
    let w = tw();
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(50),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(50));
    assert!(t.elapsed() < Duration::from_millis(50) + within(SLACK));
}

#[test]
fn zero_timeout_polls_once() {
    let w = tw();
    let (a, mut b) = UnixStream::pair().unwrap();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            Duration::ZERO,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
    b.write_all(b"x").unwrap();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            Duration::ZERO,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::Ready);
}

#[test]
fn readable_descriptor_is_ready() {
    let w = tw();
    let (a, mut b) = UnixStream::pair().unwrap();
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(30));
        b.write_all(b"x").unwrap();
        b
    });
    let t = Instant::now();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            // The timeout is scaled with the bound below, which it must
            // stay above.
            scaled(Duration::from_secs(30)),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::Ready);
    assert!(t.elapsed() < within(SLACK * 10));
    drop(h.join().unwrap());
}

#[test]
fn writable_descriptor_is_ready_for_write_only() {
    let w = tw();
    let (a, _b) = UnixStream::pair().unwrap();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Write,
            Duration::ZERO,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::Ready);
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::ReadWrite,
            Duration::ZERO,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::Ready);
    // Writable but not readable: a read interest does not fire.
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            Duration::ZERO,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
}

#[test]
fn interest_none_times_out_on_a_ready_descriptor() {
    let w = tw();
    let (a, _b) = UnixStream::pair().unwrap();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::None,
            Duration::from_millis(20),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
}

#[test]
fn hangup_counts_as_ready() {
    let w = tw();
    let (a, b) = UnixStream::pair().unwrap();
    drop(b);
    for interest in [Interest::Read, Interest::Write, Interest::ReadWrite] {
        let r = w
            .wait(
                Some(a.as_fd()),
                interest,
                Duration::from_secs(30),
                Interrupt::OnShutdown,
            )
            .unwrap();
        assert_eq!(r, Woken::Ready, "{interest:?}");
    }
}

#[test]
fn hangup_of_a_pipe_counts_as_ready() {
    let w = tw();
    let (r, wr) = std::io::pipe().unwrap();
    drop(wr);
    let got = w
        .wait(
            Some(r.as_fd()),
            Interest::Read,
            Duration::from_secs(30),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(got, Woken::Ready);
    // The write end of a pipe whose reader is gone reports an error.
    let (r, wr) = std::io::pipe().unwrap();
    drop(r);
    let got = w
        .wait(
            Some(wr.as_fd()),
            Interest::Write,
            Duration::from_secs(30),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(got, Woken::Ready);
}

#[test]
fn spurious_wake_does_not_shorten_the_wait() {
    let w = tw();
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(5));
            w2.wake();
        }
    });
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(100),
            Interrupt::OnShutdown,
        )
        .unwrap();
    h.join().unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(100));
    assert!(w.wakes() >= 1);
    assert!(!w.shutdown_requested());
}

#[test]
fn wake_storm_does_not_shorten_or_burn_cpu() {
    let w = tw();
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        for _ in 0..10_000 {
            w2.wake();
        }
    });
    let cpu = thread_cpu();
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(100),
            Interrupt::OnShutdown,
        )
        .unwrap();
    let used = thread_cpu() - cpu;
    h.join().unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(100));
    // Each poll but the last ends by a wake, on a busy core too, where a
    // spinning wait gets little processor time.
    assert!(
        (1..=w.wakes() + 1).contains(&w.polls()),
        "{} polls, {} wakes",
        w.polls(),
        w.wakes()
    );
    // 10 000 wakes are drained in a few batches; a spinning wait would use
    // the whole 100 ms of a free core. The bound is far above any honest cost.
    assert!(used < Duration::from_millis(90), "cpu {used:?}");
}

#[test]
fn wake_after_the_storm_is_still_waited_out() {
    // Wakes before the wait begins are seen and reset, not lost or kept.
    let w = tw();
    for _ in 0..10_000 {
        w.wake();
    }
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(100),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(100));
    assert_eq!(w.wakes(), 1);
}

#[test]
fn shutdown_during_a_wait_returns_quickly() {
    let w = tw();
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        w2.request_shutdown();
    });
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            // Scaled with the bound below, which it must stay above.
            scaled(Duration::from_secs(30)),
            Interrupt::OnShutdown,
        )
        .unwrap();
    h.join().unwrap();
    assert_eq!(r, Woken::Shutdown);
    assert!(t.elapsed() < within(Duration::from_secs(10)));
    assert!(w.shutdown_requested());
}

#[test]
fn shutdown_returns_within_20_ms_of_the_request() {
    // Each run must be under 1 s even on a loaded machine; the best of five
    // must meet the 20 ms of the brief.
    let mut best = Duration::MAX;
    for _ in 0..5 {
        let w = tw();
        let w2 = Arc::clone(&w);
        let (tx, rx) = std::sync::mpsc::channel();
        let h = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let at = Instant::now();
            w2.request_shutdown();
            tx.send(at).unwrap();
        });
        let r = w
            .wait(
                None,
                Interest::None,
                Duration::from_secs(30),
                Interrupt::OnShutdown,
            )
            .unwrap();
        let back = Instant::now();
        h.join().unwrap();
        let took = back.duration_since(rx.recv().unwrap());
        assert_eq!(r, Woken::Shutdown);
        assert!(took < within(SLACK), "{took:?}");
        best = best.min(took);
    }
    assert!(best < within(Duration::from_millis(20)), "best {best:?}");
}

#[test]
fn interest_none_ignores_the_descriptor_hangup_included() {
    // WaitLatchOrSocket adds the socket only with a WL_SOCKET_* bit.
    let w = tw();
    let (a, b) = UnixStream::pair().unwrap();
    drop(b);
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::None,
            Duration::from_millis(20),
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
}

#[test]
fn timeouts_are_whole_milliseconds_rounded_up() {
    let w = tw();
    for timeout in [Duration::from_micros(100), Duration::from_micros(900)] {
        let t = Instant::now();
        let r = w
            .wait(None, Interest::None, timeout, Interrupt::OnShutdown)
            .unwrap();
        assert_eq!(r, Woken::TimedOut);
        assert!(t.elapsed() >= Duration::from_millis(1), "{timeout:?}");
    }
    // Zero stays a single poll.
    let t = Instant::now();
    w.wait(None, Interest::None, Duration::ZERO, Interrupt::OnShutdown)
        .unwrap();
    assert!(t.elapsed() < within(SLACK));
}

#[test]
fn shutdown_wins_over_a_descriptor_that_becomes_ready_with_it() {
    // The handler has set the flag but not yet the latch; the descriptor
    // becomes ready after that, so poll reports only the descriptor.
    let w = tw();
    let (a, mut b) = UnixStream::pair().unwrap();
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        w2.set_shutdown_without_wake();
        b.write_all(b"x").unwrap();
        b
    });
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            Duration::from_secs(30),
            Interrupt::OnShutdown,
        )
        .unwrap();
    drop(h.join().unwrap());
    assert_eq!(r, Woken::Shutdown);
    assert_eq!(w.wakes(), 0);
}

#[test]
fn shutdown_return_on_entry_does_not_reset_the_latch() {
    let w = tw();
    w.request_shutdown();
    let r = w
        .wait(None, Interest::None, Duration::ZERO, Interrupt::OnShutdown)
        .unwrap();
    assert_eq!(r, Woken::Shutdown);
    assert_eq!(w.wakes(), 0);
}

#[test]
fn pending_shutdown_returns_at_once_and_wins_over_a_ready_descriptor() {
    let w = tw();
    w.request_shutdown();
    let (a, mut b) = UnixStream::pair().unwrap();
    b.write_all(b"x").unwrap();
    for timeout in [Duration::ZERO, Duration::from_secs(30)] {
        let r = w
            .wait(
                Some(a.as_fd()),
                Interest::Read,
                timeout,
                Interrupt::OnShutdown,
            )
            .unwrap();
        assert_eq!(r, Woken::Shutdown);
    }
}

#[test]
fn ignore_runs_the_full_time_under_a_pending_shutdown() {
    let w = tw();
    w.request_shutdown();
    let cpu = thread_cpu();
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(100),
            Interrupt::Ignore,
        )
        .unwrap();
    let used = thread_cpu() - cpu;
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(100));
    // No spin on the pending shutdown: a poll that resets the latch, and one
    // for the time.
    assert_eq!((w.wakes(), w.polls()), (1, 2));
    assert!(used < Duration::from_millis(20), "cpu {used:?}");
}

#[test]
fn ignore_runs_the_full_time_when_shutdown_arrives_during_the_wait() {
    let w = tw();
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        w2.request_shutdown();
    });
    let t = Instant::now();
    let r = w
        .wait(
            None,
            Interest::None,
            Duration::from_millis(150),
            Interrupt::Ignore,
        )
        .unwrap();
    h.join().unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(t.elapsed() >= Duration::from_millis(150));
}

#[test]
fn ignore_still_returns_ready_under_a_pending_shutdown() {
    let w = tw();
    w.request_shutdown();
    let (a, mut b) = UnixStream::pair().unwrap();
    b.write_all(b"x").unwrap();
    let r = w
        .wait(
            Some(a.as_fd()),
            Interest::Read,
            Duration::from_secs(30),
            Interrupt::Ignore,
        )
        .unwrap();
    assert_eq!(r, Woken::Ready);
}

#[test]
fn very_long_timeouts_do_not_overflow() {
    let w = tw();
    for timeout in [
        Duration::MAX,
        Duration::from_secs(u64::MAX),
        Duration::from_secs(1 << 62),
    ] {
        let w2 = Arc::clone(&w);
        let (a, mut b) = UnixStream::pair().unwrap();
        b.write_all(b"x").unwrap();
        let r = w2
            .wait(
                Some(a.as_fd()),
                Interest::Read,
                timeout,
                Interrupt::OnShutdown,
            )
            .unwrap();
        assert_eq!(r, Woken::Ready);
    }
    let w2 = Arc::clone(&w);
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        w2.request_shutdown();
    });
    let r = w
        .wait(None, Interest::None, Duration::MAX, Interrupt::OnShutdown)
        .unwrap();
    h.join().unwrap();
    assert_eq!(r, Woken::Shutdown);
}

#[test]
fn arc_of_a_wait_is_a_wait() {
    let w: Arc<dyn Wait> = tw();
    let outer: Arc<dyn Wait> = Arc::new(Arc::clone(&w));
    let r = outer
        .wait(None, Interest::None, Duration::ZERO, Interrupt::OnShutdown)
        .unwrap();
    assert_eq!(r, Woken::TimedOut);
    assert!(!outer.shutdown_requested());
}
