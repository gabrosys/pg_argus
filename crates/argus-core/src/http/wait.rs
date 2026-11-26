//! Waiting on a descriptor and the shutdown signal (design sections 2 and
//! 9.1).
//!
//! The transport, the name lookup and the retry loop wait through [`Wait`],
//! never by blocking. Phase 2 implements it on PostgreSQL's latch
//! (`WaitLatchOrSocket` with `WL_EXIT_ON_PM_DEATH`); this crate links no
//! PostgreSQL, so tests use [`TestWait`].

use std::io;
use std::os::fd::BorrowedFd;
use std::sync::Arc;
use std::time::Duration;

/// What a wait watches the descriptor for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Interest {
    /// Readable.
    Read,
    /// Writable.
    Write,
    /// Readable or writable.
    ReadWrite,
    /// No descriptor event: the wait ends only at the timeout or a
    /// shutdown, and the descriptor, hangup and error included, is ignored.
    /// `WaitLatchOrSocket` adds the socket to its wait set only when a
    /// `WL_SOCKET_*` bit is set (`backend/storage/ipc/latch.c`, PostgreSQL
    /// 16 to 19: `if (wakeEvents & WL_SOCKET_MASK)`), and an event mask of
    /// none is what this variant maps to.
    None,
}

/// Why a wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Woken {
    /// The descriptor is ready for the interest. Hangup and error count as
    /// ready, so the next read or write reports them. Never returned for
    /// [`Interest::None`].
    Ready,
    /// The timeout has passed on the monotonic clock.
    TimedOut,
    /// A shutdown is pending and the mode was [`Interrupt::OnShutdown`].
    Shutdown,
}

/// How a wait treats a pending shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Interrupt {
    /// A pending shutdown ends the wait with [`Woken::Shutdown`].
    OnShutdown,
    /// A pending shutdown is ignored: the wait runs to readiness or the
    /// timeout. Used to reap a child after SIGKILL and for the last send
    /// after SIGTERM (design section 9.1).
    Ignore,
}

/// Waits for a descriptor, a timeout or a shutdown.
///
/// Contract of [`Wait::wait`]:
///
/// - It returns [`Woken::Ready`] when `fd` is ready for `interest`; hangup
///   and error count as ready. With [`Interest::None`] the descriptor is
///   ignored, as `WaitLatchOrSocket` ignores a socket without a `WL_SOCKET_*`
///   bit.
/// - It returns [`Woken::TimedOut`] only when `timeout` has passed on the
///   monotonic clock.
/// - With [`Interrupt::OnShutdown`] it returns [`Woken::Shutdown`] when a
///   shutdown is pending on entry or arrives during the wait. A pending
///   shutdown wins over a ready descriptor on every return, also when both
///   are found by the same wake.
/// - A wake without a shutdown, for example a reload, resets the latch and
///   the wait goes on for the time that is left. A wait therefore consumes
///   wakes meant for others, so phase 2 rechecks its state before each
///   main-loop wait. The postmaster's death does not return; the
///   implementation exits the process.
/// - With [`Interrupt::Ignore`] a pending shutdown never ends the wait early
///   and never makes it spin.
/// - A zero timeout polls once. A timeout too long for the clock is waited
///   as far as the clock goes, without overflow.
/// - `fd` may be `None`: a pure wait for the timeout or a shutdown.
/// - An interrupted system call is retried inside.
///
/// Notes for implementers. PostgreSQL waits in whole milliseconds: the
/// `timeout` of `WaitLatchOrSocket` is a `long` between 0 and `INT_MAX`
/// (`Assert(timeout >= 0 && timeout <= INT_MAX)` in `WaitEventSetWait`,
/// `backend/storage/ipc/latch.c` and `waiteventset.c`). An implementation
/// rounds the time left up to whole milliseconds (never down, which would
/// return early or spin on a sub-millisecond rest), clamps it to `INT_MAX`
/// and loops until the monotonic deadline has passed. The first call waits
/// the whole requested timeout, rounded up: the time spent before it, between
/// reading the clock and calling, is not taken off, or a 1 µs wait would
/// become a 0 ms poll. A caller therefore cannot count on a wait finer than
/// 1 ms.
pub trait Wait: std::fmt::Debug + Send + Sync + 'static {
    /// Waits as described in the trait documentation.
    ///
    /// # Errors
    ///
    /// Returns the error of the underlying wait, for example an invalid
    /// descriptor.
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken>;

    /// Whether a shutdown is pending.
    fn shutdown_requested(&self) -> bool;
}

impl<W: Wait + ?Sized> Wait for Arc<W> {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        (**self).wait(fd, interest, timeout, mode)
    }

    fn shutdown_requested(&self) -> bool {
        (**self).shutdown_requested()
    }
}

#[cfg(feature = "test-support")]
pub use test_wait::TestWait;

#[cfg(feature = "test-support")]
mod test_wait {
    use std::io::{self, Read, Write};
    use std::os::fd::BorrowedFd;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Duration;

    use rustix::event::{PollFd, PollFlags, poll};
    use rustix::io::Errno;
    use rustix::time::Timespec;

    use super::{Interest, Interrupt, Wait, Woken};
    use crate::clock::Mono;

    /// The longest single `poll` in milliseconds: `INT_MAX`, as PostgreSQL
    /// clamps; the wait loops for the rest.
    const MAX_MS: u128 = i32::MAX as u128;

    /// A [`Wait`] on `poll`, with a socket pair as its latch.
    ///
    /// Available with the `test-support` feature. It waits in whole
    /// milliseconds rounded up, as PostgreSQL does, and ignores the
    /// descriptor for [`Interest::None`]. [`TestWait::wake`] and
    /// [`TestWait::request_shutdown`] may be called from another thread,
    /// which is how tests play the signal handler. Threads are allowed in
    /// test support only: no pg_argus process runs one (design S2).
    #[derive(Debug)]
    pub struct TestWait {
        /// Read end of the latch; only `wait` drains it.
        rx: UnixStream,
        /// Write end of the latch.
        tx: UnixStream,
        shutdown: AtomicBool,
        wakes: AtomicU64,
        polls: AtomicU64,
    }

    impl TestWait {
        /// Creates a wait with no wake and no shutdown pending.
        ///
        /// # Errors
        ///
        /// Returns the error of the socket pair.
        pub fn new() -> io::Result<Self> {
            let (rx, tx) = UnixStream::pair()?;
            rx.set_nonblocking(true)?;
            tx.set_nonblocking(true)?;
            Ok(Self {
                rx,
                tx,
                shutdown: AtomicBool::new(false),
                wakes: AtomicU64::new(0),
                polls: AtomicU64::new(0),
            })
        }

        /// Sets the latch. A wait that runs resets it and goes on, unless a
        /// shutdown is pending; one that does not run sees it at its start.
        pub fn wake(&self) {
            // A full buffer means a wake is already pending, so a failed
            // write loses nothing.
            let _ = (&self.tx).write(&[1]);
        }

        /// Marks a shutdown pending and sets the latch.
        pub fn request_shutdown(&self) {
            self.shutdown.store(true, Ordering::SeqCst);
            self.wake();
        }

        /// Marks a shutdown pending without setting the latch: a signal
        /// handler that has set its flag and not yet reached `SetLatch`.
        /// A test uses it to reach the ordering that `request_shutdown`
        /// hides.
        pub fn set_shutdown_without_wake(&self) {
            self.shutdown.store(true, Ordering::SeqCst);
        }

        /// How many resets a wait has made: each time it found the latch
        /// set it emptied it and counted once, however many
        /// [`TestWait::wake`] calls came before. A return of
        /// [`Woken::Shutdown`] on entry resets nothing and counts nothing.
        #[must_use]
        pub fn wakes(&self) -> u64 {
            self.wakes.load(Ordering::SeqCst)
        }

        /// How many times a wait has called `poll`. Without signals a wait
        /// calls it once for each reset and once more for its end.
        #[must_use]
        pub fn polls(&self) -> u64 {
            self.polls.load(Ordering::SeqCst)
        }

        /// Empties the latch and counts it.
        fn reset(&self) {
            let mut buf = [0_u8; 256];
            loop {
                match (&self.rx).read(&mut buf) {
                    Ok(n) if n > 0 => {}
                    // Empty (would block), closed or failed: nothing left.
                    _ => break,
                }
            }
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn flags(interest: Interest) -> PollFlags {
        match interest {
            Interest::Read => PollFlags::IN,
            Interest::Write => PollFlags::OUT,
            Interest::ReadWrite => PollFlags::IN | PollFlags::OUT,
            Interest::None => PollFlags::empty(),
        }
    }

    impl Wait for TestWait {
        fn wait(
            &self,
            fd: Option<BorrowedFd<'_>>,
            interest: Interest,
            timeout: Duration,
            mode: Interrupt,
        ) -> io::Result<Woken> {
            let deadline = Mono::now().saturating_add(timeout);
            loop {
                if mode == Interrupt::OnShutdown && self.shutdown_requested() {
                    return Ok(Woken::Shutdown);
                }
                let left = deadline.saturating_since(Mono::now());
                let ms = left.as_nanos().div_ceil(1_000_000).min(MAX_MS);
                let ms = u64::try_from(ms).unwrap_or(u64::from(i32::MAX.unsigned_abs()));
                let slice = Duration::from_millis(ms);
                let ts = Timespec {
                    tv_sec: i64::try_from(slice.as_secs()).unwrap_or(i64::MAX),
                    tv_nsec: i64::from(slice.subsec_nanos()),
                };
                let mut fds = vec![PollFd::new(&self.rx, PollFlags::IN)];
                // Without a socket bit PostgreSQL does not watch the socket.
                if let (Some(fd), true) = (fd, interest != Interest::None) {
                    fds.push(PollFd::from_borrowed_fd(fd, flags(interest)));
                }
                self.polls.fetch_add(1, Ordering::SeqCst);
                match poll(&mut fds, Some(&ts)) {
                    Ok(_) => {}
                    Err(Errno::INTR) => continue,
                    Err(e) => return Err(e.into()),
                }
                let mut latch = false;
                let mut ready = false;
                for (i, p) in fds.iter().enumerate() {
                    let rev = p.revents();
                    if i == 0 {
                        latch = !rev.is_empty();
                    } else if rev.contains(PollFlags::NVAL) {
                        return Err(io::Error::from(Errno::BADF));
                    } else {
                        ready = !rev.is_empty();
                    }
                }
                // Shutdown wins over a descriptor found by the same poll, also
                // when the handler has set its flag but not yet the latch.
                if mode == Interrupt::OnShutdown && self.shutdown_requested() {
                    if latch {
                        self.reset();
                    }
                    return Ok(Woken::Shutdown);
                }
                if ready {
                    if latch {
                        self.reset();
                    }
                    return Ok(Woken::Ready);
                }
                if latch {
                    self.reset();
                    // The timeout may have passed at the same time.
                }
                if Mono::now() >= deadline {
                    return Ok(Woken::TimedOut);
                }
            }
        }

        fn shutdown_requested(&self) -> bool {
            self.shutdown.load(Ordering::SeqCst)
        }
    }
}
