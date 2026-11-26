//! Waits on the process latch (design sections 2 and 9.1).
//!
//! [`PgWait`] is argus-core's [`Wait`] on `WaitLatchOrSocket`: a SIGTERM,
//! whose handler sets `ShutdownRequestPending` and the latch, ends a wait at
//! once, and the postmaster's death ends the process inside the call
//! (`WL_EXIT_ON_PM_DEATH`). An ERROR raised by the call is not caught: it
//! ends the worker with exit code 1.
#![expect(unsafe_code, reason = "waits on the latch of PostgreSQL")]

use std::ffi::{c_int, c_long};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::thread::{self, ThreadId};
use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::http::wait::{Interest, Interrupt, Wait, Woken};
use pgrx::pg_sys;

/// A [`Wait`] on the latch of this process.
///
/// It holds no pointer: `MyLatch` is read at each call. It is `Send` and
/// `Sync` because argus-core's types ask for it, and a wait on any thread but
/// the one that made it returns an error without calling PostgreSQL.
#[derive(Debug)]
pub(crate) struct PgWait {
    thread: ThreadId,
}

impl PgWait {
    /// A wait for the calling thread.
    ///
    /// # Safety
    ///
    /// Called by the main function of a background worker, on the thread
    /// that runs it, so that `MyLatch` is set (`InitProcess` runs before the
    /// main function) and is this process's own, and after the worker has
    /// installed a SIGTERM handler that sets `ShutdownRequestPending` and the
    /// latch.
    pub(crate) unsafe fn new() -> PgWait {
        PgWait {
            thread: thread::current().id(),
        }
    }
}

/// Whether a SIGTERM was received.
pub(crate) fn shutdown_pending() -> bool {
    // SAFETY: a sig_atomic_t that the signal handler of this process writes;
    // a volatile read sees its last store.
    unsafe { (&raw const pg_sys::ShutdownRequestPending).read_volatile() != 0 }
}

/// The socket events of `interest`.
fn socket_events(interest: Interest) -> u32 {
    match interest {
        Interest::Read => pg_sys::WL_SOCKET_READABLE,
        Interest::Write => pg_sys::WL_SOCKET_WRITEABLE,
        Interest::ReadWrite => pg_sys::WL_SOCKET_READABLE | pg_sys::WL_SOCKET_WRITEABLE,
        Interest::None => 0,
    }
}

/// The error that `epoll_ctl` would raise for `fd`, before PostgreSQL raises
/// it as an ERROR (`AddWaitEventToSet`, waiteventset.c, 18 and 19): EBADF for
/// a descriptor that is not open, and EPERM for one that does not support
/// epoll. Regular files, directories and block devices never do; a character
/// device does when its driver can poll (a terminal) and does not otherwise
/// (`/dev/null`), so it is tried on an epoll set of its own.
pub(crate) fn unwaitable(fd: RawFd) -> Option<io::Error> {
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fstat writes the structure when it returns 0 and reads nothing
    // but the descriptor, which needs not be open.
    if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
        return Some(io::Error::last_os_error());
    }
    // SAFETY: fstat returned 0, so it filled the structure.
    let mode = unsafe { stat.assume_init() }.st_mode & libc::S_IFMT;
    match mode {
        libc::S_IFREG | libc::S_IFDIR | libc::S_IFBLK => {
            Some(io::Error::from_raw_os_error(libc::EPERM))
        }
        libc::S_IFCHR => epoll_refuses(fd),
        _ => None,
    }
}

/// Adds `fd` to a new epoll set and closes the set: the error of the add.
fn epoll_refuses(fd: RawFd) -> Option<io::Error> {
    // SAFETY: epoll_create1 takes no pointer and returns a new descriptor or
    // -1.
    let set = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if set < 0 {
        return Some(io::Error::last_os_error());
    }
    let mut event = libc::epoll_event {
        events: u32::try_from(libc::EPOLLIN).unwrap_or(0),
        u64: 0,
    };
    // SAFETY: `set` is the epoll descriptor made above and `event` lives for
    // the call; the add only records `fd` in that set.
    let added = unsafe { libc::epoll_ctl(set, libc::EPOLL_CTL_ADD, fd, &raw mut event) };
    let error = (added != 0).then(io::Error::last_os_error);
    // SAFETY: `set` is open and owned here; closing it drops `fd` from it.
    unsafe { libc::close(set) };
    error
}

/// Milliseconds for one wait of PostgreSQL: [`argus_core::clock::whole_ms`],
/// rounded up and at most `INT_MAX`, which `WaitEventSetWait` asserts
/// (waiteventset.c, 18 and 19).
pub(crate) fn whole_ms(left: Duration) -> c_long {
    c_long::from(argus_core::clock::whole_ms(left))
}

/// `left` rounded up to a whole millisecond.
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
        if thread::current().id() != self.thread {
            return Err(io::Error::other(
                "wait called on a thread other than the process's own",
            ));
        }
        let events = socket_events(interest);
        let (socket, events) = match fd {
            Some(fd) if events != 0 => {
                if let Some(error) = unwaitable(fd.as_raw_fd()) {
                    return Err(error);
                }
                (fd.as_raw_fd(), events)
            }
            _ => (pg_sys::PGINVALID_SOCKET, 0),
        };
        let flags =
            pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH | events;
        let flags = c_int::try_from(flags).unwrap_or(c_int::MAX);
        // The deadline of the rounded timeout: `WaitLatchOrSocket` can end
        // before its timeout, by a latch event or early, and the wait goes on
        // until this deadline, never ending before the whole milliseconds
        // that `whole_ms` gives.
        let deadline = Mono::now().saturating_add(rounded_up(timeout));
        // `WaitLatchOrSocket` reports one event: a set latch hides a ready
        // descriptor. After a latch event at or past the deadline one more
        // call looks at the descriptor, with no time left.
        let mut looked_again = false;
        loop {
            if mode == Interrupt::OnShutdown && shutdown_pending() {
                return Ok(Woken::Shutdown);
            }
            let ms = whole_ms(deadline.saturating_since(Mono::now()));
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::exporter::in_wait(socket);
            // SAFETY: on the thread of the worker (checked above), whose latch
            // MyLatch is; `ms` is between 0 and INT_MAX; `socket` is open for
            // the call (a BorrowedFd that `unwaitable` checked), or no socket
            // event is asked for. An ERROR of the call unwinds through pgrx's
            // guard and ends the worker.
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
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::exporter::latch_reset();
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
