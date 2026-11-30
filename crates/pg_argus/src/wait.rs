//! Waits on the process latch (design sections 2 and 9.1).
#![expect(unsafe_code, reason = "waits on the latch of PostgreSQL")]

use std::ffi::{c_int, c_long};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::http::wait::{Interest, Interrupt, Wait, Woken};
use pgrx::pg_sys;

/// argus-core's [`Wait`] on the latch. It holds no pointer, so it is `Send`
/// and `Sync`, which argus-core asks for; the process has one thread.
#[derive(Debug)]
pub(crate) struct PgWait {
    _private: (),
}

impl PgWait {
    /// # Safety
    ///
    /// Called by a worker's main function, after it installed a SIGTERM
    /// handler that sets `ShutdownRequestPending` and the latch.
    pub(crate) unsafe fn new() -> PgWait {
        PgWait { _private: () }
    }
}

pub(crate) fn shutdown_pending() -> bool {
    // SAFETY: a sig_atomic_t that the signal handler of this process writes;
    // a volatile read sees its last store.
    unsafe { (&raw const pg_sys::ShutdownRequestPending).read_volatile() != 0 }
}

fn socket_events(interest: Interest) -> u32 {
    match interest {
        Interest::Read => pg_sys::WL_SOCKET_READABLE,
        Interest::Write => pg_sys::WL_SOCKET_WRITEABLE,
        Interest::ReadWrite => pg_sys::WL_SOCKET_READABLE | pg_sys::WL_SOCKET_WRITEABLE,
        Interest::None => 0,
    }
}

/// True when the latch was set. The caller checks for interrupts.
pub(crate) fn latch_wait(timeout: Option<Duration>, event: u32) -> bool {
    let mut events = pg_sys::WL_LATCH_SET | pg_sys::WL_EXIT_ON_PM_DEATH;
    let mut ms: c_long = -1;
    if let Some(timeout) = timeout {
        events |= pg_sys::WL_TIMEOUT;
        ms = whole_ms(timeout);
    }
    // SAFETY: MyLatch is this process's latch, set before any code of this
    // library runs; `ms` is -1 or between 0 and INT_MAX.
    let woken = unsafe {
        let woken = pg_sys::WaitLatch(
            pg_sys::MyLatch,
            c_int::try_from(events).unwrap_or(c_int::MAX),
            ms,
            event,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
        woken
    };
    u32::try_from(woken).unwrap_or(0) & pg_sys::WL_LATCH_SET != 0
}

/// At most `INT_MAX`, which `WaitEventSetWait` asserts (waiteventset.c).
pub(crate) fn whole_ms(left: Duration) -> c_long {
    c_long::from(argus_core::clock::whole_ms(left))
}

fn rounded_up(left: Duration) -> Duration {
    let rest = left.subsec_nanos().checked_rem(1_000_000).unwrap_or(0);
    if rest == 0 {
        left
    } else {
        left.saturating_add(Duration::from_nanos(u64::from(
            1_000_000_u32.saturating_sub(rest),
        )))
    }
}

impl Wait for PgWait {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        let events = socket_events(interest);
        let (socket, events) = match fd {
            Some(fd) if events != 0 => (fd.as_raw_fd(), events),
            _ => (pg_sys::PGINVALID_SOCKET, 0),
        };
        let flags =
            pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH | events;
        let flags = c_int::try_from(flags).unwrap_or(c_int::MAX);
        // `WaitLatchOrSocket` can end before its timeout; the wait goes on so
        // that it never ends before the whole milliseconds of `whole_ms`.
        let deadline = Mono::now().saturating_add(rounded_up(timeout));
        // `WaitLatchOrSocket` reports one event, so a set latch hides a ready
        // descriptor: after a latch event at the deadline, one more call looks.
        let mut looked_again = false;
        let mut first = true;
        loop {
            if mode == Interrupt::OnShutdown && shutdown_pending() {
                return Ok(Woken::Shutdown);
            }
            // The first call waits the whole timeout, so a timeout shorter
            // than the gap between the two clock reads still waits 1 ms.
            let left = if std::mem::take(&mut first) {
                timeout
            } else {
                deadline.saturating_since(Mono::now())
            };
            let ms = whole_ms(left);
            crate::hooks::exporter::in_wait(socket);
            // SAFETY: MyLatch is this process's latch; `ms` is between 0 and
            // INT_MAX; `socket` is open for the call (a BorrowedFd), or no
            // socket event is asked for. An ERROR of the call, for a
            // descriptor that epoll refuses, unwinds through pgrx's guard and
            // ends the worker with exit code 1.
            let woken = unsafe {
                pg_sys::WaitLatchOrSocket(
                    pg_sys::MyLatch,
                    flags,
                    socket,
                    ms,
                    pg_sys::PG_WAIT_EXTENSION,
                )
            };
            let woken = u32::try_from(woken).unwrap_or(0);
            let latch = woken & pg_sys::WL_LATCH_SET != 0;
            if latch {
                // SAFETY: MyLatch is this process's own latch.
                unsafe { pg_sys::ResetLatch(pg_sys::MyLatch) };
                crate::hooks::exporter::latch_reset();
            }
            if mode == Interrupt::OnShutdown && shutdown_pending() {
                return Ok(Woken::Shutdown);
            }
            if woken & events != 0 {
                return Ok(Woken::Ready);
            }
            if Mono::now() >= deadline {
                if !latch || looked_again {
                    return Ok(Woken::TimedOut);
                }
                looked_again = true;
            }
        }
    }

    fn shutdown_requested(&self) -> bool {
        shutdown_pending()
    }
}
