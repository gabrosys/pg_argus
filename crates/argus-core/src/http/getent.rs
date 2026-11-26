//! Host name lookups in a child process (design section 9.1).
//!
//! [`Getent`] runs `getent ahosts <host>` and reads its answer. Every wait
//! for the child goes through [`Wait`] and has an end, so a child that hangs
//! cannot hold up a shutdown (S3): the child is killed with SIGKILL, and one
//! that cannot be reaped within 100 ms is left for a later lookup.
//!
//! The child must not outlive its parent by accident. A postmaster that is
//! PID 1 adopts an orphan and treats an end with anything but 0 or 1 as a
//! crash (S1), which is why [`Options::postmaster_is_init`] refuses every
//! lookup, and why the PID of the child is kept where the exit callback finds
//! it ([`kill_and_reap`]).
//!
//! `std::process::Command` starts the child with `posix_spawn`, which shares
//! no page of the parent's memory with the running program. It forks instead
//! when a user, a group, groups, a root directory or a `pre_exec` hook is
//! set; when `PATH` is set while the program's name has no `/`; when a
//! working directory is set and the C library has no
//! `posix_spawn_file_actions_addchdir_np`; when `setsid` is set outside glibc
//! (glibc has `POSIX_SPAWN_SETSID`); when `create_pidfd` is set and the
//! kernel or library cannot return a pidfd from `posix_spawn`; and on glibc
//! older than 2.24 or of unknown version. A process group never forks. It
//! also forks where `posix_spawn` is not supported (Rust 1.99.1,
//! `library/std/src/sys/process/unix/unix.rs`, `Command::posix_spawn`). None
//! of these is set here, and the program is an absolute path.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::net::IpAddr;
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::process::{ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Mutex, TryLockError};
use std::thread;
use std::time::Duration;

use rustix::io::{Errno, ioctl_fionbio};
use rustix::process::{
    Pid, Resource, Rlimit, Signal, WaitOptions, WaitStatus, getrlimit, kill_process, setrlimit,
    waitpid,
};

use super::lookup::{HostName, Lookup, LookupError, parse_getent};
use super::wait::{Interest, Interrupt, Wait, Woken};
use crate::clock::Mono;

/// Where `getent` is looked for.
const EXECUTABLES: [&str; 2] = ["/usr/bin/getent", "/bin/getent"];
/// The variables of the environment that the child gets.
const RESOLVER_VARS: [&str; 2] = ["RES_OPTIONS", "LOCALDOMAIN"];
/// The most bytes of output that are read.
const MAX_OUTPUT: usize = 64 * 1024;
/// How long one wait for the child's end is.
const REAP_STEP: Duration = Duration::from_millis(10);
/// How long a killed child is waited for.
const REAP_LIMIT: Duration = Duration::from_millis(100);
/// How long the exit callback sleeps between two looks at the child.
const EXIT_STEP: Duration = Duration::from_millis(1);

/// What a [`Getent`] needs from its caller.
#[derive(Clone)]
pub struct Options {
    /// The paths of `getent`; the first that is a file is run. A path that is
    /// not absolute is not used.
    pub executables: Vec<PathBuf>,
    /// Whether the postmaster is PID 1. No lookup starts then.
    pub postmaster_is_init: bool,
    /// The server's environment, of which only `LOCALDOMAIN` and
    /// `RES_OPTIONS` matter: the child gets these and nothing else; without
    /// `RES_OPTIONS` it gets `timeout:1 attempts:2`. [`Options::new`] keeps
    /// only these two, and `Debug` shows names only, since an environment
    /// holds secrets (`PGPASSWORD`, the headers of the exporter).
    pub env: Vec<(OsString, OsString)>,
    /// The PID of the child that is not reaped yet, else 0. It belongs to
    /// this process (not to shared memory) and to one [`Getent`] at a time,
    /// and it is the only record of the child: a new [`Getent`] with the same
    /// slot takes over a child that an earlier one had to leave.
    pub pid: &'static AtomicI32,
    /// Runs before each start of a child. An error fails the lookup with its
    /// text, and no child starts. The exporter sets close-on-exec on every
    /// descriptor above 2 here (design section 9.1); [`Options::new`] does
    /// nothing.
    pub before_spawn: fn() -> Result<(), String>,
}

/// The [`Options::before_spawn`] of [`Options::new`]: nothing to prepare.
fn nothing_to_prepare() -> Result<(), String> {
    Ok(())
}

impl Options {
    /// Options with the usual paths of `getent` and, from the environment of
    /// this process, `RES_OPTIONS` and `LOCALDOMAIN`.
    #[must_use]
    pub fn new(postmaster_is_init: bool, pid: &'static AtomicI32) -> Self {
        Self::with_vars(postmaster_is_init, pid, std::env::vars_os())
    }

    fn with_vars(
        postmaster_is_init: bool,
        pid: &'static AtomicI32,
        vars: impl Iterator<Item = (OsString, OsString)>,
    ) -> Self {
        Self {
            executables: EXECUTABLES.iter().map(PathBuf::from).collect(),
            postmaster_is_init,
            env: vars
                .filter(|(k, _)| RESOLVER_VARS.iter().any(|v| k.as_os_str() == OsStr::new(v)))
                .collect(),
            pid,
            before_spawn: nothing_to_prepare,
        }
    }
}

impl fmt::Debug for Options {
    /// Names the variables of the environment and not their values.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&OsStr> = self.env.iter().map(|(k, _)| k.as_os_str()).collect();
        f.debug_struct("Options")
            .field("executables", &self.executables)
            .field("postmaster_is_init", &self.postmaster_is_init)
            .field("env", &names)
            .field("pid", &self.pid)
            .finish_non_exhaustive()
    }
}

/// What a look at a child found.
#[derive(Debug, Clone, Copy)]
enum Reap {
    /// It has not ended.
    Running,
    /// It ended, and this look reaped it.
    Ended(WaitStatus),
    /// There is no such child (`ECHILD`): something else reaped it.
    Gone,
}

/// Looks at a child without waiting. A test replaces it to play a child that
/// does not end.
type ReapFn = fn(Pid) -> Reap;

fn reap(pid: Pid) -> Reap {
    match waitpid(Some(pid), WaitOptions::NOHANG) {
        Ok(Some((_, status))) => Reap::Ended(status),
        Err(Errno::CHILD) => Reap::Gone,
        // WNOHANG is never interrupted; should a kernel report anything else,
        // the bounded polling tries again.
        Ok(None) | Err(_) => Reap::Running,
    }
}

/// The PID of a slot's value when it can be a child of this process. 0 is an
/// empty slot, `kill` takes it and negative values for process groups, and 1
/// is init.
fn child_pid(raw: i32) -> Option<Pid> {
    if raw > 1 { Pid::from_raw(raw) } else { None }
}

/// Looks at the child and clears its PID from the slot once it is reaped. No
/// callback can run between the two: nothing in between allocates, waits or
/// raises an error.
fn poll(slot: &AtomicI32, pid: Pid, reap: ReapFn) -> Reap {
    let found = reap(pid);
    if !matches!(found, Reap::Running) {
        let raw = pid.as_raw_nonzero().get();
        // A value other than `raw` is not this child's and stays.
        let _ = slot.compare_exchange(raw, 0, Ordering::SeqCst, Ordering::SeqCst);
    }
    found
}

/// Sends SIGKILL to the child unless it has ended. The child is looked at
/// first: while it is not reaped, its PID cannot belong to another process.
fn kill(slot: &AtomicI32, pid: Pid, reap: ReapFn) -> Reap {
    let found = poll(slot, pid, reap);
    if matches!(found, Reap::Running) {
        // The signal can only fail for a process that is not ours to kill;
        // the bounded polling that follows does not depend on it.
        let _ = kill_process(pid, Signal::KILL);
    }
    found
}

/// Kills the child in `pid`, if there is one, and reaps it, taking at most
/// `limit` (100 ms in the exit callback of design section 9.1).
///
/// It is made for `on_proc_exit`: it does not wait on the latch, because the
/// process is already exiting, and sleeps between `WNOHANG` looks at the
/// child with [`std::thread::sleep`]. This is the only place where that is
/// allowed. It allocates nothing and takes no lock, so it also works after a
/// failed allocation and while a lookup is in progress.
///
/// The slot is emptied before the signal, so that a second call cannot signal
/// a PID that is reaped already. It holds the PID again at the end when the
/// child could not be reaped. Values that cannot be a child (0, 1 and
/// negative ones) are never signalled.
pub fn kill_and_reap(pid: &AtomicI32, limit: Duration) {
    kill_and_reap_by(pid, limit, reap);
}

fn kill_and_reap_by(slot: &AtomicI32, limit: Duration, reap: ReapFn) {
    let raw = slot.swap(0, Ordering::SeqCst);
    let Some(pid) = child_pid(raw) else {
        return;
    };
    let deadline = Mono::now().saturating_add(limit);
    let mut found = kill(slot, pid, reap);
    while matches!(found, Reap::Running) {
        let left = deadline.saturating_since(Mono::now());
        thread::sleep(left.min(EXIT_STEP));
        found = poll(slot, pid, reap);
        if left.is_zero() && matches!(found, Reap::Running) {
            let _ = slot.compare_exchange(0, raw, Ordering::SeqCst, Ordering::SeqCst);
            return;
        }
    }
}

/// The child of a running lookup. Dropping it, for example when a wait
/// panics, kills the child and looks at it once, without waiting.
struct Running<'a> {
    pid: Pid,
    slot: &'a AtomicI32,
    reap: ReapFn,
    ended: bool,
}

impl Running<'_> {
    fn poll(&mut self) -> Reap {
        let found = poll(self.slot, self.pid, self.reap);
        self.ended = !matches!(found, Reap::Running);
        found
    }

    /// Kills the child and waits for its end through `wait`, at most 100 ms.
    /// A pending shutdown does not end this wait.
    fn kill(&mut self, wait: &impl Wait) {
        if self.ended {
            return;
        }
        let deadline = Mono::now().saturating_add(REAP_LIMIT);
        self.ended = !matches!(kill(self.slot, self.pid, self.reap), Reap::Running);
        while !self.ended {
            let left = deadline.saturating_since(Mono::now());
            let step = left.min(REAP_STEP);
            // Without a wait there is nothing to wait with: the child is left.
            if left.is_zero()
                || wait
                    .wait(None, Interest::None, step, Interrupt::Ignore)
                    .is_err()
            {
                return;
            }
            self.poll();
        }
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        if !self.ended {
            kill(self.slot, self.pid, self.reap);
            self.poll();
        }
    }
}

/// The soft core limit of this process, lowered to 0 and restored when this
/// is dropped. The child inherits it, so that a SIGQUIT to the process group
/// leaves no core file of `getent`.
struct CoreLimit(Option<Rlimit>);

impl CoreLimit {
    fn lower() -> io::Result<Self> {
        let old = getrlimit(Resource::Core);
        if old.current == Some(0) {
            return Ok(Self(None));
        }
        let lowered = Rlimit {
            current: Some(0),
            maximum: old.maximum,
        };
        setrlimit(Resource::Core, lowered)?;
        Ok(Self(Some(old)))
    }

    fn restore(&mut self) -> io::Result<()> {
        match self.0.take() {
            Some(old) => Ok(setrlimit(Resource::Core, old)?),
            None => Ok(()),
        }
    }
}

impl Drop for CoreLimit {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Looks host names up with `getent ahosts` in a child process.
///
/// A lookup takes its limit, plus at most 100 ms to reap a child that it
/// killed, and a shutdown ends it within those 100 ms. One exception is the
/// start of the child: `posix_spawn` suspends the caller until the program
/// runs, which storage that does not answer can delay (design S3).
///
/// - Exit status 0 with at least one address succeeds. Status 2 is
///   [`LookupError::NotFound`]; glibc's `getent` exits with it also when the
///   name server does not answer before its own limit. Any other end, output above 64 KiB and output
///   without an address are [`LookupError::Failed`].
/// - At the limit the child is killed and the result is
///   [`LookupError::Timeout`], whatever it wrote before.
/// - A child that cannot be reaped keeps its PID in [`Options::pid`]. Each
///   later lookup tries to reap it and fails while that does not succeed.
/// - Without a `getent`, and when the postmaster is PID 1, the result is
///   [`LookupError::Unavailable`].
///
/// SIGCHLD must have its default action, as in a background worker: with
/// SIGCHLD ignored the kernel reaps the child and its status is lost.
///
/// Dropping it kills a child that is left and does not wait for it.
#[derive(Debug)]
pub struct Getent<W: Wait> {
    wait: W,
    executables: Vec<PathBuf>,
    postmaster_is_init: bool,
    /// The whole environment of the child.
    env: Vec<(&'static str, OsString)>,
    slot: &'static AtomicI32,
    before_spawn: fn() -> Result<(), String>,
    /// Held by the lookup that runs.
    running: Mutex<()>,
    reap: ReapFn,
}

impl<W: Wait> Getent<W> {
    /// A lookup that waits with `wait`.
    #[must_use]
    pub fn new(wait: W, options: Options) -> Self {
        Self::with_reap(wait, options, reap)
    }

    fn with_reap(wait: W, options: Options, reap: ReapFn) -> Self {
        Self {
            wait,
            executables: options.executables,
            postmaster_is_init: options.postmaster_is_init,
            env: child_environment(&options.env),
            slot: options.pid,
            before_spawn: options.before_spawn,
            running: Mutex::new(()),
            reap,
        }
    }

    /// Tries to reap the child of an earlier lookup. Gives whether there is
    /// none any more.
    fn reap_previous(&self) -> bool {
        let raw = self.slot.load(Ordering::SeqCst);
        let Some(pid) = child_pid(raw) else {
            // Not a child: nothing would ever reap it.
            self.slot.store(0, Ordering::SeqCst);
            return true;
        };
        // It was killed when it was left; a second SIGKILL changes nothing.
        !matches!(kill(self.slot, pid, self.reap), Reap::Running)
    }

    /// Starts `getent` and records its PID.
    fn spawn(
        &self,
        executable: &Path,
        host: &HostName,
    ) -> Result<(Running<'_>, ChildStdout), LookupError> {
        let mut command = Command::new(executable);
        // No "--" before the host: musl's getent takes it as a host name.
        // A `HostName` never starts with "-".
        command
            .arg("ahosts")
            .arg(host.as_str())
            .env_clear()
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        (self.before_spawn)().map_err(LookupError::Failed)?;
        let mut core = CoreLimit::lower()
            .map_err(|e| failed(format_args!("could not lower the core limit: {e}")))?;
        let mut child = command
            .spawn()
            .map_err(|e| failed(format_args!("could not start the process: {e}")))?;
        // Between the clone in `spawn` and this store the exit callback does
        // not know the child. That is acceptable: the callback runs in this
        // thread, from an ERROR or FATAL, a failed allocation or a wait, and
        // between the two there is none of these. std only frees memory and
        // closes descriptors there, and PostgreSQL's handler of SIGTERM sets
        // a flag and the latch. A SIGKILL or SIGQUIT, which end the process
        // at once, run no callback at any time, so the child can outlive the
        // exporter then.
        let pid = Pid::from_child(&child);
        self.slot
            .store(pid.as_raw_nonzero().get(), Ordering::SeqCst);
        let mut running = Running {
            pid,
            slot: self.slot,
            reap: self.reap,
            ended: false,
        };
        // Dropping `child` neither kills nor waits; `running` does both.
        let stdout = child.stdout.take();
        let ready = core
            .restore()
            .map_err(|e| failed(format_args!("could not restore the core limit: {e}")))
            .and_then(|()| {
                let stdout =
                    stdout.ok_or_else(|| failed(format_args!("the process has no output")))?;
                ioctl_fionbio(&stdout, true)
                    .map_err(|e| failed(format_args!("could not prepare the pipe: {e}")))?;
                Ok(stdout)
            });
        match ready {
            Ok(stdout) => Ok((running, stdout)),
            Err(e) => {
                running.kill(&self.wait);
                Err(e)
            }
        }
    }

    /// Reads the output to its end.
    fn read(&self, stdout: &mut ChildStdout, deadline: Mono) -> Result<Vec<u8>, LookupError> {
        let mut out = Vec::new();
        let mut buffer = [0_u8; 8192];
        loop {
            // Before each read, so that a child that always has something to
            // say hides neither a shutdown nor the limit.
            let left = deadline.saturating_since(Mono::now());
            let woken = self
                .wait
                .wait(
                    Some(stdout.as_fd()),
                    Interest::Read,
                    left,
                    Interrupt::OnShutdown,
                )
                .map_err(wait_failed)?;
            match woken {
                Woken::Shutdown => return Err(LookupError::Shutdown),
                Woken::TimedOut => return Err(LookupError::Timeout),
                Woken::Ready if left.is_zero() => return Err(LookupError::Timeout),
                Woken::Ready => {}
            }
            match stdout.read(&mut buffer) {
                Ok(0) => return Ok(out),
                Ok(n) => {
                    if n > MAX_OUTPUT.saturating_sub(out.len()) {
                        return Err(failed(format_args!("output is above 64 KiB")));
                    }
                    out.extend(buffer.iter().take(n));
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => return Err(failed(format_args!("could not read the output: {e}"))),
            }
        }
    }

    /// Waits for the end of the child, which the end of its output is not.
    fn wait_for_end(
        &self,
        child: &mut Running<'_>,
        deadline: Mono,
    ) -> Result<WaitStatus, LookupError> {
        loop {
            match child.poll() {
                Reap::Ended(status) => return Ok(status),
                Reap::Gone => {
                    return Err(failed(format_args!("the process was reaped elsewhere")));
                }
                Reap::Running => {}
            }
            let left = deadline.saturating_since(Mono::now());
            let woken = self
                .wait
                .wait(
                    None,
                    Interest::None,
                    left.min(REAP_STEP),
                    Interrupt::OnShutdown,
                )
                .map_err(wait_failed)?;
            if woken == Woken::Shutdown {
                return Err(LookupError::Shutdown);
            }
            if left.is_zero() {
                return Err(LookupError::Timeout);
            }
        }
    }

    /// The lookup between the start and the end of its child.
    fn run(
        &self,
        executable: &Path,
        host: &HostName,
        deadline: Mono,
    ) -> Result<Vec<IpAddr>, LookupError> {
        let (mut child, mut stdout) = self.spawn(executable, host)?;
        let answer = self.read(&mut stdout, deadline).and_then(|out| {
            let status = self.wait_for_end(&mut child, deadline)?;
            Ok((out, status))
        });
        match answer {
            Ok((out, status)) => match (status.exit_status(), status.terminating_signal()) {
                (Some(0), _) => parse_getent(&out),
                (Some(2), _) => Err(LookupError::NotFound),
                (Some(code), _) => Err(failed(format_args!("getent exited with status {code}"))),
                (None, Some(signal)) => Err(failed(format_args!(
                    "getent was terminated by signal {signal}"
                ))),
                (None, None) => Err(failed(format_args!("getent ended with an unknown status"))),
            },
            Err(e) => {
                child.kill(&self.wait);
                Err(e)
            }
        }
    }
}

impl<W: Wait> Lookup for Getent<W> {
    fn lookup(&self, host: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        let deadline = Mono::now().saturating_add(limit);
        // One child at a time: a second would overwrite the PID of the first.
        // The lock guards no data, so poison means nothing.
        let _running = match self.running.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return Err(failed(format_args!("another lookup is in progress")));
            }
        };
        let free = self.reap_previous();
        if self.postmaster_is_init {
            return Err(LookupError::Unavailable(
                "the postmaster is PID 1".to_owned(),
            ));
        }
        if self.wait.shutdown_requested() {
            return Err(LookupError::Shutdown);
        }
        if !free {
            return Err(failed(format_args!(
                "the process of an earlier lookup has not ended"
            )));
        }
        if limit.is_zero() {
            return Err(LookupError::Timeout);
        }
        let executable = self
            .executables
            .iter()
            // std forks for a name that it has to search for.
            .filter(|path| path.is_absolute())
            .find(|path| fs::metadata(path).is_ok_and(|m| m.is_file()))
            .ok_or_else(|| LookupError::Unavailable("there is no getent".to_owned()))?;
        self.run(executable, host, deadline)
    }
}

impl<W: Wait> Drop for Getent<W> {
    fn drop(&mut self) {
        if let Some(pid) = child_pid(self.slot.load(Ordering::SeqCst))
            && matches!(kill(self.slot, pid, self.reap), Reap::Running)
        {
            poll(self.slot, pid, self.reap);
        }
    }
}

/// `LOCALDOMAIN` and `RES_OPTIONS` of `env`. glibc waits 5 s for each name
/// server; without `RES_OPTIONS` the child waits for 1 s, so that a dead first
/// server leaves time for the next.
fn child_environment(env: &[(OsString, OsString)]) -> Vec<(&'static str, OsString)> {
    // The first value counts, as in getenv.
    let get = |name: &str| {
        env.iter()
            .find(|(k, _)| k.as_os_str() == OsStr::new(name))
            .map(|(_, v)| v.clone())
    };
    let options = get("RES_OPTIONS").unwrap_or_else(|| OsString::from("timeout:1 attempts:2"));
    let mut out = vec![("RES_OPTIONS", options)];
    if let Some(domain) = get("LOCALDOMAIN") {
        out.push(("LOCALDOMAIN", domain));
    }
    out
}

fn failed(why: std::fmt::Arguments<'_>) -> LookupError {
    LookupError::Failed(why.to_string())
}

fn wait_failed(e: io::Error) -> LookupError {
    failed(format_args!("could not wait: {e}"))
}

/// What a child that does not end needs: a look at it that finds it running.
/// SIGKILL cannot be ignored, so no script plays one.
#[cfg(all(test, feature = "test-support"))]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking"
    )]

    use std::cell::{Cell, RefCell};
    use std::sync::Arc;
    use std::time::Instant;

    use super::*;
    use crate::http::wait::TestWait;

    /// An upper time limit, enforced only when `ARGUS_TEST_TIMING` is 1 and
    /// then multiplied by `ARGUS_TEST_TIME_FACTOR`, as in `tests/common`.
    fn within(limit: Duration) -> Duration {
        if std::env::var_os("ARGUS_TEST_TIMING").is_none_or(|v| v != "1") {
            return limit.saturating_add(Duration::from_secs(24 * 3600));
        }
        let factor = std::env::var("ARGUS_TEST_TIME_FACTOR")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .filter(|f| *f > 0);
        limit.saturating_mul(factor.unwrap_or(1))
    }

    thread_local! {
        /// Whether children look as if they did not end.
        static STUCK: Cell<bool> = const { Cell::new(false) };
        /// How many looks there were.
        static LOOKS: Cell<u32> = const { Cell::new(0) };
        /// The look that requests a shutdown, and of which wait.
        static SHUTDOWN_AT: RefCell<Option<(u32, Arc<TestWait>)>> = const { RefCell::new(None) };
        /// When that look was.
        static SHUTDOWN: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    fn stuck_reap(pid: Pid) -> Reap {
        LOOKS.set(LOOKS.get() + 1);
        if let Some((_, wait)) =
            SHUTDOWN_AT.with_borrow_mut(|s| s.take_if(|(at, _)| *at == LOOKS.get()))
        {
            SHUTDOWN.set(Some(Instant::now()));
            wait.request_shutdown();
        }
        if STUCK.get() {
            Reap::Running
        } else {
            reap(pid)
        }
    }

    fn slot() -> &'static AtomicI32 {
        Box::leak(Box::new(AtomicI32::new(0)))
    }

    fn stuck_options(slot: &'static AtomicI32) -> Options {
        Options {
            executables: vec![PathBuf::from("/usr/bin/yes")],
            postmaster_is_init: false,
            env: Vec::new(),
            pid: slot,
            before_spawn: nothing_to_prepare,
        }
    }

    /// `yes` in place of `getent`: it takes any argument, never ends by itself
    /// and is killed for its output at once.
    fn stuck_getent(slot: &'static AtomicI32) -> (Arc<Asked>, Getent<Arc<Asked>>) {
        let asked = Arc::new(Asked {
            wait: Arc::new(TestWait::new().unwrap()),
            sum: Mutex::new(Duration::ZERO),
        });
        (
            Arc::clone(&asked),
            Getent::with_reap(asked, stuck_options(slot), stuck_reap),
        )
    }

    /// A wait that adds up how long its waits without a descriptor, which are
    /// those for the end of the child, were asked to take.
    #[derive(Debug)]
    struct Asked {
        wait: Arc<TestWait>,
        sum: Mutex<Duration>,
    }

    impl Asked {
        /// The sum since the last call.
        fn take(&self) -> Duration {
            std::mem::take(&mut *self.sum.lock().unwrap())
        }
    }

    impl Wait for Asked {
        fn wait(
            &self,
            fd: Option<std::os::fd::BorrowedFd<'_>>,
            interest: Interest,
            timeout: Duration,
            mode: Interrupt,
        ) -> io::Result<Woken> {
            if fd.is_none() {
                *self.sum.lock().unwrap() += timeout;
            }
            self.wait.wait(fd, interest, timeout, mode)
        }

        fn shutdown_requested(&self) -> bool {
            self.wait.shutdown_requested()
        }
    }

    fn host() -> HostName {
        HostName::parse("collector.example").unwrap()
    }

    /// Lets the children end and checks that none is left in `slot`.
    fn clear(slot: &AtomicI32) {
        STUCK.set(false);
        kill_and_reap_by(slot, Duration::from_secs(5), stuck_reap);
        assert_eq!(slot.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_child_that_does_not_end_is_left_after_100_ms() {
        assert_eq!(REAP_LIMIT, Duration::from_millis(100));
        let slot = slot();
        let (asked, g) = stuck_getent(slot);
        let mut best = Duration::MAX;
        for _ in 0..5 {
            STUCK.set(true);
            let t = Instant::now();
            // `yes` floods, so the kill comes at once.
            assert!(matches!(
                g.lookup(&host(), Duration::from_secs(30)),
                Err(LookupError::Failed(_))
            ));
            let took = t.elapsed();
            assert!(took >= REAP_LIMIT, "{took:?}");
            assert!(took < within(Duration::from_secs(1)), "{took:?}");
            best = best.min(took);
            // Each wait takes at least what it was asked to, so that those in
            // the limit add up to it at most, on a machine of any speed.
            let sum = asked.take();
            assert!(sum > Duration::ZERO && sum <= REAP_LIMIT, "{sum:?}");
            // Its PID stays, and it refuses the next lookup at once: after one
            // look and no wait.
            let raw = slot.load(Ordering::SeqCst);
            assert!(raw > 1);
            let looks = LOOKS.get();
            let t = Instant::now();
            assert_eq!(
                g.lookup(&host(), Duration::from_secs(30)),
                Err(LookupError::Failed(
                    "the process of an earlier lookup has not ended".to_owned()
                ))
            );
            assert!(t.elapsed() < within(Duration::from_millis(50)));
            assert_eq!((LOOKS.get() - looks, asked.take()), (1, Duration::ZERO));
            assert_eq!(slot.load(Ordering::SeqCst), raw);
            clear(slot);
        }
        println!("best of five: {best:?}");
        assert!(best < within(Duration::from_millis(150)), "{best:?}");
    }

    #[test]
    fn the_child_left_is_reaped_by_a_later_lookup() {
        let slot = slot();
        let (_, g) = stuck_getent(slot);
        STUCK.set(true);
        assert!(g.lookup(&host(), Duration::from_secs(30)).is_err());
        let first = slot.load(Ordering::SeqCst);
        STUCK.set(false);
        // Reaped, and a new child is started, killed and reaped.
        assert_eq!(
            g.lookup(&host(), Duration::from_secs(30)),
            Err(LookupError::Failed("output is above 64 KiB".to_owned()))
        );
        assert_eq!(slot.load(Ordering::SeqCst), 0);
        assert!(matches!(reap(Pid::from_raw(first).unwrap()), Reap::Gone));
    }

    #[test]
    fn a_shutdown_while_reaping_does_not_lengthen_it() {
        let slot = slot();
        let mut best = Duration::MAX;
        for _ in 0..5 {
            let wait = Arc::new(TestWait::new().unwrap());
            let asked = Arc::new(Asked {
                wait: Arc::clone(&wait),
                sum: Mutex::new(Duration::ZERO),
            });
            let g = Getent::with_reap(Arc::clone(&asked), stuck_options(slot), stuck_reap);
            STUCK.set(true);
            // The first look is the one of the kill, after the last read.
            let looks = LOOKS.get();
            SHUTDOWN_AT.set(Some((looks + 1, wait)));
            let r = g.lookup(&host(), Duration::from_secs(30));
            let took = SHUTDOWN.take().unwrap().elapsed();
            assert!(matches!(r, Err(LookupError::Failed(_))), "{r:?}");
            assert!(took < within(Duration::from_secs(1)), "{took:?}");
            best = best.min(took);
            // 10 ms between two looks: the pending shutdown makes no spin.
            assert!(LOOKS.get() - looks < 20, "{}", LOOKS.get() - looks);
            let sum = asked.take();
            assert!(sum > Duration::ZERO && sum <= REAP_LIMIT, "{sum:?}");
            clear(slot);
        }
        println!("best of five: {best:?}");
        assert!(best < within(Duration::from_millis(150)), "{best:?}");
    }

    #[test]
    fn drop_leaves_a_child_that_does_not_end() {
        let slot = slot();
        let (asked, g) = stuck_getent(slot);
        STUCK.set(true);
        assert!(g.lookup(&host(), Duration::from_secs(30)).is_err());
        asked.take();
        let looks = LOOKS.get();
        let t = Instant::now();
        drop(g);
        assert!(t.elapsed() < within(Duration::from_millis(50)));
        // Two looks and no wait.
        assert_eq!((LOOKS.get() - looks, asked.take()), (2, Duration::ZERO));
        assert!(slot.load(Ordering::SeqCst) > 1);
        // A new one with the same slot takes the child over.
        let (_, g) = stuck_getent(slot);
        assert!(g.lookup(&host(), Duration::from_secs(30)).is_err());
        clear(slot);
    }

    #[test]
    fn kill_and_reap_keeps_the_pid_of_a_child_that_does_not_end() {
        let slot = slot();
        let (_, g) = stuck_getent(slot);
        STUCK.set(true);
        assert!(g.lookup(&host(), Duration::from_secs(30)).is_err());
        let raw = slot.load(Ordering::SeqCst);
        let mut best = Duration::MAX;
        for _ in 0..5 {
            let looks = LOOKS.get();
            let t = Instant::now();
            kill_and_reap_by(slot, REAP_LIMIT, stuck_reap);
            let took = t.elapsed();
            assert_eq!(slot.load(Ordering::SeqCst), raw);
            assert!(took >= REAP_LIMIT, "{took:?}");
            assert!(took < within(Duration::from_secs(1)), "{took:?}");
            best = best.min(took);
            // Each sleep takes at least what it is asked to: one look for each
            // step of the limit, the first, the one after what was left of it
            // and the one at its end, on a machine of any speed.
            let most = REAP_LIMIT.as_millis() / EXIT_STEP.as_millis() + 3;
            let looks = LOOKS.get() - looks;
            assert!(u128::from(looks) <= most, "{looks}");
        }
        println!("best of five: {best:?}");
        assert!(best < within(Duration::from_millis(120)), "{best:?}");
        clear(slot);
    }

    fn secret_vars() -> Vec<(OsString, OsString)> {
        [
            ("PGPASSWORD", "hunter2"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "authorization=Bearer s3cret"),
            ("RES_OPTIONS", "timeout:3"),
            ("PATH", "/opt/only-here"),
            ("LOCALDOMAIN", "example.test"),
        ]
        .iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)))
        .collect()
    }

    #[test]
    fn options_keep_only_the_resolver_variables() {
        let o = Options::with_vars(false, slot(), secret_vars().into_iter());
        let names: Vec<_> = o.env.iter().map(|(k, _)| k.to_string_lossy()).collect();
        assert_eq!(names, ["RES_OPTIONS", "LOCALDOMAIN"]);
    }

    #[test]
    fn debug_output_has_no_value_of_the_environment() {
        let o = Options {
            env: secret_vars(),
            ..Options::new(false, slot())
        };
        let text = format!("{o:?}");
        for secret in [
            "hunter2",
            "s3cret",
            "timeout:3",
            "/opt/only-here",
            "example.test",
        ] {
            assert!(!text.contains(secret), "{text}");
        }
        assert!(text.contains("PGPASSWORD"), "names are shown: {text}");
        let g = Getent::new(Arc::new(TestWait::new().unwrap()), o);
        let text = format!("{g:?}");
        assert!(
            !text.contains("hunter2") && !text.contains("s3cret"),
            "{text}"
        );
    }

    #[test]
    fn a_child_reaped_elsewhere_counts_as_reaped_and_failed() {
        /// Something else reaps the child just before the look.
        fn late(pid: Pid) -> Reap {
            let _ = waitpid(Some(pid), WaitOptions::empty());
            reap(pid)
        }
        let slot = slot();
        let wait = Arc::new(TestWait::new().unwrap());
        let options = Options {
            executables: vec![PathBuf::from("/usr/bin/true")],
            ..Options::new(false, slot)
        };
        let g = Getent::with_reap(wait, options, late);
        assert_eq!(
            g.lookup(&host(), Duration::from_secs(30)),
            Err(LookupError::Failed(
                "the process was reaped elsewhere".to_owned()
            ))
        );
        assert_eq!(slot.load(Ordering::SeqCst), 0);
    }
}
