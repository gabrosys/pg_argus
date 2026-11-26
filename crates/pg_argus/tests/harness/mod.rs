//! Starts PostgreSQL servers for the integration tests.
//!
//! Cargo builds the library for the features of the test run, because the
//! tests depend on the package, and the harness loads that file: nothing here
//! builds or links PostgreSQL.
//!
//! - `PG_ARGUS_PG_CONFIG` names the `pg_config` of the server; the default is
//!   the newest `~/.pgrx/<major>.<minor>/pgrx-install/bin/pg_config`.
//! - `PG_ARGUS_PACKAGE` names the output of `cargo pgrx package`, for
//!   `Options::package`.
//!
//! Linux only: processes and shared memory are read from `/proc` and
//! `/dev/shm`.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::string_slice,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "each test binary uses some of these helpers, and a test reports a failure by panicking"
)]

use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write as _};
use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime};

/// Major of the server that the library was built for.
pub const MAJOR: u32 = if cfg!(feature = "pg19") { 19 } else { 18 };

pub const SIGHUP: i32 = 1;
pub const SIGKILL: i32 = 9;

/// How a server is started.
#[derive(Clone)]
pub struct Options {
    /// Major of the server, which must be the one of the library.
    pub major: u32,
    /// Lines for postgresql.conf; the last one of a setting wins.
    pub conf: Vec<String>,
    /// Lines for postgresql.conf before the harness's own, which win over
    /// them: a test of a setting of the harness.
    pub defaults: Vec<String>,
    /// Use the package of `PG_ARGUS_PACKAGE` in place of cargo's library.
    pub package: bool,
    /// Variables added to the environment of the server, such as
    /// `LD_PRELOAD`.
    pub env: Vec<(String, String)>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            major: MAJOR,
            conf: Vec::new(),
            defaults: Vec::new(),
            package: false,
            env: Vec::new(),
        }
    }
}

impl Options {
    /// The defaults and `lines`.
    pub fn conf(lines: &[&str]) -> Options {
        Options {
            conf: lines.iter().map(|line| (*line).to_owned()).collect(),
            ..Options::default()
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Running,
    Stopped,
    Killed,
}

/// A running server. `Drop` ends it, deletes its cluster, and deletes its log
/// unless the test fails. Unless `expect_crash` was called, `Drop` also fails
/// the test when `assert_no_crash_restart` would.
pub struct Server {
    bin: PathBuf,
    base: PathBuf,
    port: u16,
    postmaster: i32,
    state: Phase,
    /// Segments that the cluster was seen to have, its control segment too.
    known: Mutex<BTreeSet<u32>>,
    supervisor: Child,
    /// The test makes a crash on purpose: what the checks found when
    /// `expect_crash` was first called, which is all that `Drop` reports.
    crash_expected: Mutex<Option<Option<String>>>,
    /// The checkpointer at the start: a crash restart makes a new one,
    /// whatever the log shows.
    checkpointer: Option<i32>,
}

enum StartError {
    PortInUse,
    Other(String),
}

impl Server {
    /// Creates a cluster and starts its server.
    ///
    /// # Panics
    /// When the server does not start; the message has its log.
    pub fn start(opts: &Options) -> Server {
        Server::create(opts, |bin, data| {
            let mut initdb = command(bin.join("initdb"));
            initdb
                .args(["-A", "trust", "-U", "postgres", "--no-sync", "-D"])
                .arg(data);
            initdb
        })
    }

    /// Creates and starts a streaming standby of this server.
    pub fn standby(&self, opts: &Options) -> Server {
        Server::create(opts, |bin, data| {
            let mut backup = command(bin.join("pg_basebackup"));
            backup
                .args(["-h", "127.0.0.1", "-U", "postgres", "-R", "-c", "fast"])
                .args(["-p", &self.port.to_string(), "--no-sync", "-D"])
                .arg(data);
            backup
        })
    }

    fn create(opts: &Options, cluster: impl Fn(&Path, &Path) -> Command) -> Server {
        for line in opts.defaults.iter().chain(&opts.conf) {
            if let Some(why) = hides_crashes(line) {
                panic!("the line \"{line}\" hides crashes from the log: {why}");
            }
        }
        let bin = bin_dir(opts.major);
        // Another process can take the port between the choice and the start.
        for _ in 0..5 {
            match Server::try_create(&bin, opts, &cluster) {
                Ok(server) => return server,
                Err(StartError::PortInUse) => {}
                Err(StartError::Other(text)) => panic!("{text}"),
            }
        }
        panic!("every port that the kernel chose was taken by another process");
    }

    fn try_create(
        bin: &Path,
        opts: &Options,
        cluster: impl Fn(&Path, &Path) -> Command,
    ) -> Result<Server, StartError> {
        let base = new_directory();
        let port = free_port();
        run(&mut cluster(bin, &base.join("data")));
        configure(&base, port, opts);

        let mut supervisor = spawn_supervisor(bin, &base, opts, Stdio::piped(), Stdio::piped());
        let stdout = supervisor.stdout.take().expect("a piped stdout");
        let mut server = Server {
            bin: bin.to_owned(),
            base,
            port,
            postmaster: 0,
            state: Phase::Stopped,
            known: Mutex::default(),
            supervisor,
            crash_expected: Mutex::new(None),
            checkpointer: None,
        };
        let mut status = String::new();
        BufReader::new(stdout)
            .read_line(&mut status)
            .expect("read the supervisor's report");
        if status.trim() != "0" {
            let log = server.log();
            let start = fs::read_to_string(server.base.join("start")).unwrap_or_default();
            return Err(if log.contains("Address already in use") {
                StartError::PortInUse
            } else {
                StartError::Other(format!("the server did not start\n{start}{log}"))
            });
        }
        let pid = fs::read_to_string(server.data().join("postmaster.pid")).expect("a PID file");
        server.postmaster = pid.lines().next().expect("a line").parse().expect("a PID");
        server.state = Phase::Running;
        server.segments();
        // The checkpointer starts before the server is ready (PM_STARTUP),
        // but its title may come a moment later; without it the crash
        // restart rule would be off.
        let mut checkpointer = None;
        wait_until("the checkpointer at the start", || {
            checkpointer = server.worker_pid("checkpointer");
            checkpointer.is_some()
        });
        server.checkpointer = checkpointer;
        live().insert(server.data());
        Ok(server)
    }

    /// Runs `sql` in one session of psql, as a script that ends at the first
    /// error. Err has what psql wrote to its standard error, and after a
    /// connection that timed out what the processes wait for.
    pub fn psql(&self, sql: &str) -> Result<String, String> {
        self.psql_within(LIMIT, sql)
    }

    /// `psql` whose connection waits at most `limit`, whole seconds of at
    /// least 2 (libpq's `connect_timeout`).
    pub fn psql_within(&self, limit: Duration, sql: &str) -> Result<String, String> {
        let mut psql = command(self.bin.join("psql"))
            .args(["-X", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1"])
            .args(["-p", &self.port.to_string(), "-U", "postgres"])
            .args(["-d", "postgres", "-f", "-"])
            // A connection may wait as long as the waits that make it.
            .env("PGCONNECT_TIMEOUT", limit.as_secs().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start psql");
        // psql can end before it has read everything: its status tells.
        let _ = psql
            .stdin
            .take()
            .expect("a piped stdin")
            .write_all(sql.as_bytes());
        let output = psql.wait_with_output().expect("wait for psql");
        if output.status.success() {
            Ok(text(&output.stdout).trim_end().to_owned())
        } else {
            let error = text(&output.stderr).trim_end().to_owned();
            if error.contains("timeout expired") {
                Err(format!("{error}\n{}", diagnosis()))
            } else {
                Err(error)
            }
        }
    }

    /// Stops the server in mode `fast`, `smart` or `immediate`. The result is
    /// the time of `pg_ctl`, which looks every 100 ms.
    ///
    /// # Panics
    /// When the server does not stop in 120 s.
    pub fn stop(&mut self, mode: &str) -> Duration {
        self.segments();
        let start = Instant::now();
        run(command(self.bin.join("pg_ctl"))
            .args(["-m", mode, "-t", "120", "-w", "stop", "-D"])
            .arg(self.data()));
        let elapsed = start.elapsed();
        self.state = Phase::Stopped;
        // It removes its PID file shortly before it ends.
        wait_until("the postmaster ends", || !self.postmaster_alive());
        elapsed
    }

    /// Sends `signal` to the postmaster, and waits for its end if it is
    /// SIGKILL.
    pub fn kill_postmaster(&mut self, signal: i32) {
        assert!(self.postmaster_alive(), "the postmaster is gone");
        self.segments();
        kill(self.postmaster, signal);
        if signal == SIGKILL {
            self.state = Phase::Killed;
            wait_until("the postmaster ends", || !self.postmaster_alive());
        }
    }

    /// The server log so far.
    pub fn log(&self) -> String {
        fs::read(self.base.join("log"))
            .map(|log| text(&log))
            .unwrap_or_default()
    }

    /// PID of the child of the postmaster with the process title
    /// `postgres: NAME`, for a background worker its `bgw_name`. Not from
    /// `pg_stat_activity`, which has only processes that are attached to the
    /// statistics.
    pub fn worker_pid(&self, name: &str) -> Option<i32> {
        if !self.postmaster_alive() {
            return None;
        }
        let title = format!("postgres: {name}");
        processes().find(|pid| {
            parent(*pid) == Some(self.postmaster)
                && fs::read(format!("/proc/{pid}/cmdline"))
                    .is_ok_and(|line| text(&line).trim_end_matches(['\0', ' ']) == title)
        })
    }

    /// PID of a process of this cluster, found by its working directory,
    /// with the process title `postgres: NAME`. Unlike `worker_pid` it does
    /// not need the postmaster that `start` started: a test may run the
    /// server under another program.
    pub fn titled_pid(&self, name: &str) -> Option<i32> {
        let title = format!("postgres: {name}");
        let data = self.data();
        processes().find(|pid| {
            runs_in(*pid, &data)
                && fs::read(format!("/proc/{pid}/cmdline"))
                    .is_ok_and(|line| text(&line).trim_end_matches(['\0', ' ']) == title)
        })
    }

    /// Fails when the server had a crash restart, or any process of it
    /// crashed, since its start (design 13.2, S1). The server may have been
    /// stopped. An immediate stop hides the exit codes of the processes that
    /// it ends.
    ///
    /// A setting that takes crash lines out of the log is refused at the
    /// start (`hides_crashes`); a crash restart under one set later still
    /// shows, by its new checkpointer.
    pub fn assert_no_crash_restart(&self) {
        if let Some(found) = self.crash_finding() {
            panic!("{found}");
        }
    }

    /// What `assert_no_crash_restart` finds, if anything.
    fn crash_finding(&self) -> Option<String> {
        let log = self.log();
        if let Some(found) = log_finding(&log) {
            return Some(found);
        }
        if self.state == Phase::Running {
            if !self.postmaster_alive() {
                return Some(format!("the postmaster ended by itself\n{log}"));
            }
            // A crash restart under a level that hides its lines still makes
            // a new checkpointer; only a crash restart does.
            let now = self.worker_pid("checkpointer");
            if self.checkpointer.is_some() && now.is_some() && now != self.checkpointer {
                return Some(format!(
                    "a crash restart: the checkpointer was {:?} and is {now:?}\n{log}",
                    self.checkpointer
                ));
            }
        }
        None
    }

    /// The test makes a process crash, or the postmaster end, on purpose,
    /// from now on. Every check of `assert_no_crash_restart` runs here, on
    /// what happened before (settings, log, the postmaster, the
    /// checkpointer), and `Drop` reports what it found; it checks nothing
    /// after. `assert_no_crash_restart` still checks all of it.
    pub fn expect_crash(&self) {
        let mut expected = self
            .crash_expected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if expected.is_none() {
            *expected = Some(self.crash_finding());
        }
    }

    /// Ends the server, once, and checks it; when a crash is expected, it
    /// reports what `expect_crash` found.
    fn finish(&mut self) {
        let snapshot = self
            .crash_expected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let expected = snapshot.is_some();
        // Before the end: the end removes the configuration files, and a
        // postmaster that is gone now ended by itself.
        let before = match snapshot {
            Some(found) => found,
            None => self.crash_finding(),
        };
        drop(self.supervisor.stdin.take());
        let ended = self.supervisor.wait().is_ok_and(|status| status.success());
        live().remove(&self.data());
        let report = fs::read_to_string(self.base.join("supervisor")).unwrap_or_default();
        // The log of the stop too: a crash then is still logged, because only
        // an immediate stop silences it.
        let after = if expected {
            None
        } else {
            log_finding(&self.log())
        };
        let failed = format!("the end of {} failed\n{report}", self.data().display());
        let kept = format!("files of the server: {}", self.base.display());
        if std::thread::panicking() {
            for found in [&before, &after].into_iter().flatten() {
                eprintln!("{found}");
            }
            if !ended {
                eprintln!("{failed}");
            }
            eprintln!("{kept}");
            return;
        }
        if let Some(found) = before.or(after) {
            let failed = if ended { String::new() } else { failed };
            panic!("{found}\n{failed}{kept}");
        }
        // The files of the end stay for a failure: stop, single, log.
        assert!(ended, "{failed}{kept}");
        let _ = fs::remove_dir_all(&self.base);
    }

    /// Number of POSIX shared memory segments in `/dev/shm` that belong to
    /// this cluster, its control segment included; also after its end.
    ///
    /// The control segment names the segments. A name stays after the segment
    /// is freed, so a file that was not removed still counts.
    pub fn segments(&self) -> usize {
        let mut known = self.known.lock().expect("no panic with the lock");
        // The mapping of a running postmaster, read again because a crash
        // restart makes a new one.
        if self.postmaster_alive() {
            let maps = fs::read_to_string(format!("/proc/{}/maps", self.postmaster));
            known.extend(
                maps.unwrap_or_default()
                    .lines()
                    .filter_map(|line| line.split_once("/dev/shm/PostgreSQL."))
                    .filter_map(|(_, rest)| rest.split(' ').next()?.parse::<u32>().ok()),
            );
        }
        let controlled: Vec<u32> = known
            .iter()
            .flat_map(|handle| controlled_segments(*handle).unwrap_or_default())
            .collect();
        known.extend(controlled);
        known
            .iter()
            .filter(|handle| segment_path(**handle).exists())
            .count()
    }

    /// Files of the segments that were seen, the control segment first.
    pub fn known_segments(&self) -> Vec<PathBuf> {
        let mut known: Vec<u32> = self
            .known
            .lock()
            .expect("no panic with the lock")
            .iter()
            .copied()
            .collect();
        known.sort_by_key(|handle| controlled_segments(*handle).is_none());
        known.into_iter().map(segment_path).collect()
    }

    /// Directory of the programs of the server.
    pub fn bin(&self) -> &Path {
        &self.bin
    }

    /// The data directory.
    pub fn data(&self) -> PathBuf {
        self.base.join("data")
    }

    /// PID of the postmaster.
    pub fn postmaster(&self) -> i32 {
        self.postmaster
    }

    /// Whether the postmaster of this cluster runs.
    pub fn postmaster_alive(&self) -> bool {
        runs_in(self.postmaster, &self.data())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Name, in lower case, and value, without quotes, of a configuration line,
/// None for a comment or a blank line.
fn setting(line: &str) -> Option<(String, String)> {
    let line = line.split('#').next()?.trim();
    let (name, value) = line
        .split_once('=')
        .or_else(|| line.split_once(char::is_whitespace))?;
    let value = value.trim().trim_matches('\'').trim().to_lowercase();
    Some((name.trim().to_lowercase(), value))
}

/// Why a configuration line hides crash lines from the log that
/// `assert_no_crash_restart` reads, the postmaster's standard error, None if
/// it does not. The crash lines are at level LOG, which `fatal` and `panic`
/// hide, and `log` hides ERROR (`is_log_level_output` of elog.c, 18 and 19);
/// on 19 the setting is a list by process type, which is refused as a whole.
/// `lc_messages` other than C translates the lines where the server has NLS.
/// `include` directives are refused: nothing follows them. `log_line_prefix`
/// stays, because tests match the process name and PID it puts in front.
pub fn hides_crashes(line: &str) -> Option<String> {
    const LEVELS: [&str; 9] = [
        "debug5", "debug4", "debug3", "debug2", "debug1", "info", "notice", "warning", "error",
    ];
    let (name, value) = setting(line)?;
    let hides = match name.as_str() {
        "logging_collector" => !matches!(value.as_str(), "off" | "false" | "no" | "0"),
        "log_destination" => value != "stderr",
        "log_min_messages" => !LEVELS.contains(&value.as_str()),
        "log_line_prefix" => value != "%m %b [%p]",
        "include" | "include_if_exists" | "include_dir" => true,
        "lc_messages" => !matches!(value.as_str(), "c" | "posix"),
        _ => false,
    };
    hides.then(|| format!("{name} = '{value}'"))
}

/// What the crash rules find in `log`.
fn log_finding(log: &str) -> Option<String> {
    let found = crash_lines(log);
    (!found.is_empty()).then(|| format!("a process crashed:\n{}", found.join("\n")))
}

/// The lines of a server log that show a crash, or an exit code that the
/// postmaster takes for one.
pub fn crash_lines(log: &str) -> Vec<&str> {
    const CRASH: [&str; 4] = [
        "terminating any other active server processes",
        "terminated by signal",
        "all server processes terminated",
        "PANIC:  ",
    ];
    log.lines()
        .filter(|line| {
            CRASH.iter().any(|crash| line.contains(crash))
                || line
                    .split_once("exited with exit code ")
                    .is_some_and(|(_, code)| !matches!(code.trim_end(), "0" | "1"))
        })
        .collect()
}

/// Limit of a wait. Only a failure takes it, so it leaves room for a slow disk.
pub const LIMIT: Duration = Duration::from_secs(120);

/// Data directories of the servers of this test process that run.
fn live() -> std::sync::MutexGuard<'static, BTreeSet<PathBuf>> {
    static LIVE: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());
    LIVE.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the processes of this test wait for: the state and wait channel of
/// every process of a running server and of every child of this process
/// (psql), and the memory events and pressure of this process's cgroup.
pub fn diagnosis() -> String {
    let mut out = String::new();
    let dirs: Vec<PathBuf> = live().iter().cloned().collect();
    let me = std::process::id();
    for pid in processes() {
        let ours = dirs.iter().any(|dir| runs_in(pid, dir));
        let child = parent(pid).is_some_and(|p| u32::try_from(p) == Ok(me));
        if !ours && !child {
            continue;
        }
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        let state = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .unwrap_or("?");
        let wchan = fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
        let title = fs::read(format!("/proc/{pid}/cmdline"))
            .map(|line| text(&line).replace('\0', " "))
            .unwrap_or_default();
        let _ = writeln!(out, "  {pid} {state} {wchan} {}", title.trim());
    }
    let cgroup = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    if let Some(path) = cgroup.lines().find_map(|line| line.strip_prefix("0::")) {
        let dir = Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
        for file in ["memory.events", "memory.pressure", "io.pressure"] {
            let value = fs::read_to_string(dir.join(file)).unwrap_or_default();
            let _ = writeln!(out, "  {file}: {}", value.replace('\n', "; "));
        }
        // The dirty pages that throttle every writer of the scope.
        let stat = fs::read_to_string(dir.join("memory.stat")).unwrap_or_default();
        let dirty: Vec<&str> = stat
            .lines()
            .filter(|line| line.starts_with("file_dirty ") || line.starts_with("file_writeback "))
            .collect();
        let _ = writeln!(out, "  memory.stat: {}", dirty.join("; "));
    }
    out
}

/// Calls `try_once` every 20 ms until it gives a value, at most `LIMIT`.
/// `Err` is the last state or error, for the panic of a timeout, which also
/// names the wait, the time and what the processes of the test wait for.
fn poll<T>(what: &str, try_once: impl FnMut() -> Result<T, String>) -> T {
    poll_within(LIMIT, what, try_once)
}

fn poll_within<T>(
    limit: Duration,
    what: &str,
    mut try_once: impl FnMut() -> Result<T, String>,
) -> T {
    let start = Instant::now();
    loop {
        let last = match try_once() {
            Ok(value) => return value,
            Err(last) => last,
        };
        if start.elapsed() >= limit {
            panic!(
                "not in {limit:?}: {what} (after {:?}); {last}\n{}",
                start.elapsed(),
                diagnosis()
            );
        }
        sleep(Duration::from_millis(20));
    }
}

/// Waits for `condition`, at most `LIMIT`.
pub fn wait_until(what: &str, condition: impl FnMut() -> bool) {
    wait_until_within(LIMIT, what, condition);
}

/// `wait_until` with another limit, for the harness's own tests.
pub fn wait_until_within(limit: Duration, what: &str, mut condition: impl FnMut() -> bool) {
    poll_within(limit, what, || {
        condition().then_some(()).ok_or_else(String::new)
    });
}

/// The state that a SQL function of the test hooks prints, as `name=value`
/// lines.
pub struct State(pub HashMap<String, String>);

impl State {
    /// The pairs of `text`; other lines, such as command tags, are skipped.
    pub fn parse(text: &str) -> State {
        State(
            text.lines()
                .filter_map(|line| line.split_once('='))
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
        )
    }

    /// The value `name` as a number.
    pub fn n(&self, name: &str) -> u64 {
        self.text(name)
            .parse()
            .unwrap_or_else(|error| panic!("{name}: {error} in {self:?}"))
    }

    /// The value `name` as a signed number.
    pub fn i(&self, name: &str) -> i64 {
        self.text(name)
            .parse()
            .unwrap_or_else(|error| panic!("{name}: {error} in {self:?}"))
    }

    /// The value `name` as a PID.
    pub fn pid(&self, name: &str) -> i32 {
        i32::try_from(self.n(name)).unwrap()
    }

    /// The value `name` as text.
    pub fn text(&self, name: &str) -> &str {
        self.0
            .get(name)
            .unwrap_or_else(|| panic!("no {name} in {self:?}"))
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut pairs: Vec<_> = self.0.iter().collect();
        pairs.sort();
        write!(f, "{pairs:?}")
    }
}

/// Waits until `condition` holds for the state that `read` returns, and
/// returns that state. A read that fails is tried again.
pub fn wait_state<T: std::fmt::Debug>(
    what: &str,
    mut read: impl FnMut() -> Result<T, String>,
    condition: impl Fn(&T) -> bool,
) -> T {
    poll(what, || match read() {
        Ok(now) if condition(&now) => Ok(now),
        Ok(now) => Err(format!("last state: {now:?}")),
        Err(failure) => Err(format!("last error: {failure}")),
    })
}

/// `bgw_name` of the extension's launcher, which every build registers.
pub const LAUNCHER: &str = "pg_argus launcher";

/// SQL declarations of the hand-off test functions that several suites use:
/// a worker of the hand-off hooks, a request to the test launcher, and the
/// state of the hooks.
pub const HANDOFF_SQL: &str = "
CREATE FUNCTION start_handoff(text, text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_start_handoff_worker_wrapper';
CREATE FUNCTION request(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_request_wrapper';
CREATE FUNCTION handoff_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_state_wrapper';
";

/// Starts a test launcher named `name` with `start`, and returns once the
/// shared block names it; `block_pid` reads the block's launcher PID, and a
/// read that fails is tried again.
///
/// The extension's launcher publishes its PID, latch and epoch once, when it
/// starts. A test launcher that published before it would lose its place,
/// and every wake would go to the other process. So this waits first for
/// the extension's launcher to be in the block, then for the test launcher.
pub fn start_test_launcher(
    server: &Server,
    name: &str,
    block_pid: impl Fn() -> Result<i32, String>,
    start: impl FnOnce(),
) {
    wait_until("the extension's launcher has published itself", || {
        server
            .titled_pid(LAUNCHER)
            .is_some_and(|pid| block_pid() == Ok(pid))
    });
    start();
    wait_until("the test launcher has published itself", || {
        server
            .titled_pid(name)
            .is_some_and(|pid| block_pid() == Ok(pid))
    });
}

/// Waits for `text` in the log.
pub fn wait_log(server: &Server, text: &str) {
    poll(&format!("\"{text}\" in the log"), || {
        let log = server.log();
        if log.contains(text) {
            Ok(())
        } else {
            Err(format!("the log:\n{log}"))
        }
    });
}

/// Waits until `condition` is true; a condition that fails, a read through
/// psql for example, is tried again.
pub fn wait_for(what: &str, mut condition: impl FnMut() -> Result<bool, String>) {
    poll(what, || match condition() {
        Ok(true) => Ok(()),
        Ok(false) => Err(String::from("false")),
        Err(error) => Err(format!("last error: {error}")),
    });
}

/// The state of the hand-off hooks, from `handoff_state()` of
/// `HANDOFF_SQL`.
pub fn handoff_state(server: &Server) -> Result<State, String> {
    Ok(State::parse(&server.psql("SELECT handoff_state()")?))
}

/// Starts the worker function `name` of the test hooks.
pub fn start_worker(server: &Server, name: &str) {
    let started = server.psql(&format!(
        "CREATE OR REPLACE FUNCTION start_worker(text) RETURNS bool LANGUAGE c STRICT
             AS 'pg_argus', 'pg_argus_test_start_worker_wrapper';
         SELECT start_worker('{name}');"
    ));
    assert_eq!(started.as_deref(), Ok("CREATE FUNCTION\nt"), "start {name}");
}

/// Sends a signal to a process, or to a process group if `pid` is negative,
/// with the shell: the crate needs no dependency for it.
pub fn kill(pid: i32, signal: i32) {
    assert!(pid.abs() > 1, "PID {pid}");
    run(command("/bin/sh").args(["-c", &format!("kill -s {signal} -- {pid}")]));
}

/// Whether `pid` is a process with the working directory `directory`. A
/// zombie has none.
pub fn runs_in(pid: i32, directory: &Path) -> bool {
    fs::read_link(format!("/proc/{pid}/cwd")).is_ok_and(|cwd| cwd == directory)
}

/// Whether a process has the working directory `directory`, also after the
/// directory was deleted.
pub fn any_runs_in(directory: &Path) -> bool {
    let deleted = PathBuf::from(format!("{} (deleted)", directory.display()));
    processes().any(|pid| runs_in(pid, directory) || runs_in(pid, &deleted))
}

pub fn processes() -> impl Iterator<Item = i32> {
    fs::read_dir("/proc")
        .expect("read /proc")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
}

pub fn parent(pid: i32) -> Option<i32> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find_map(|line| line.strip_prefix("PPid:"))?;
    line.trim().parse().ok()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// A command without the settings of libpq and the server in the environment.
fn command(program: impl AsRef<Path>) -> Command {
    let mut command = Command::new(program.as_ref());
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        if text.starts_with("PG") && !text.starts_with("PG_ARGUS") {
            command.env_remove(&name);
        }
    }
    command.env("LC_ALL", "C").stdin(Stdio::null());
    command
}

/// Runs a command that must succeed, and returns its output.
fn run(command: &mut Command) -> String {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{command:?}: {error}"));
    assert!(
        output.status.success(),
        "{command:?}: {}\n{}{}",
        output.status,
        text(&output.stdout),
        text(&output.stderr)
    );
    text(&output.stdout).trim().to_owned()
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a port");
    listener.local_addr().expect("a bound port").port()
}

/// A new directory under the one that cargo gives to the tests, `tmp` of the
/// target directory.
pub fn new_directory() -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .canonicalize()
        .expect("the temporary directory of cargo");
    loop {
        let count = COUNT.fetch_add(1, Ordering::Relaxed);
        let base = tmp.join(format!("server-{}-{count}", std::process::id()));
        match fs::create_dir(&base) {
            Ok(()) => return base,
            // Left by an earlier process with this PID.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("{}: {error}", base.display()),
        }
    }
}

/// Starts the supervisor of the server in `base`, in a process group of its
/// own, so that a signal to the group of the tests does not reach it.
fn spawn_supervisor(bin: &Path, base: &Path, opts: &Options, stdin: Stdio, stdout: Stdio) -> Child {
    command("/bin/sh")
        .args(["-c", include_str!("supervisor.sh"), "supervisor.sh"])
        .arg(bin)
        .arg(base)
        .arg("30")
        .arg(LIMIT.as_secs().to_string())
        .envs(opts.env.iter().map(|(name, value)| (name, value)))
        .stdin(stdin)
        .stdout(stdout)
        .process_group(0)
        .spawn()
        .expect("start the supervisor")
}

/// A new cluster under its supervisor, with the given ends of its standard
/// input and output, for the harness's own tests. Returns the supervisor and
/// the directory of the server.
pub fn supervise(opts: &Options, stdin: Stdio, stdout: Stdio) -> (Child, PathBuf) {
    let bin = bin_dir(opts.major);
    let base = new_directory();
    let mut initdb = command(bin.join("initdb"));
    initdb
        .args(["-A", "trust", "-U", "postgres", "--no-sync", "-D"])
        .arg(base.join("data"));
    run(&mut initdb);
    configure(&base, free_port(), opts);
    (spawn_supervisor(&bin, &base, opts, stdin, stdout), base)
}

/// The directory of the server's programs, for the harness's own tests.
pub fn programs(major: u32) -> PathBuf {
    bin_dir(major)
}

fn configure(base: &Path, port: u16, opts: &Options) {
    let (library, share) = if opts.package {
        let (library, share) = package();
        (library, Some(share))
    } else {
        (library(), None)
    };
    let lib = base.join("lib");
    fs::create_dir(&lib).expect("create a directory");
    fs::copy(&library, lib.join("pg_argus.so")).expect("copy the library");

    // log_min_messages = log would hide ERROR lines. %m is when a process
    // started to write a line: a stall in the write shows as a gap before its
    // next one. The replication timeouts are off: a stream that the storage
    // holds is not cut (stalled storage is no failure of the tests).
    let mut conf = String::new();
    for line in &opts.defaults {
        writeln!(conf, "{line}").expect("write to a string");
    }
    write!(
        conf,
        "shared_preload_libraries = 'pg_argus'
dynamic_library_path = '{}:$libdir'
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = ''
dynamic_shared_memory_type = posix
log_destination = stderr
logging_collector = off
log_min_messages = warning
log_line_prefix = '%m %b [%p] '
restart_after_crash = on
fsync = off
wal_sender_timeout = 0
wal_receiver_timeout = 0
",
        lib.display(),
    )
    .expect("write to a string");
    if let Some(share) = share {
        writeln!(
            conf,
            "extension_control_path = '{}:$system'",
            share.display()
        )
        .expect("write to a string");
    }
    for line in &opts.conf {
        writeln!(conf, "{line}").expect("write to a string");
    }
    // The lines of `opts.conf` were checked by `create`.
    append_unchecked(&base.join("data/postgresql.conf"), &conf);
}

/// Appends to a file. A line that hides crashes is refused, as in
/// `Options::conf`.
pub fn append(path: &Path, text: &str) {
    for line in text.lines() {
        if let Some(why) = hides_crashes(line) {
            panic!("the line \"{line}\" hides crashes from the log: {why}");
        }
    }
    append_unchecked(path, text);
}

/// Appends to a file without the check of `append`.
fn append_unchecked(path: &Path, text: &str) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(text.as_bytes()))
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
}

/// Directory of the programs of the server.
fn bin_dir(major: u32) -> PathBuf {
    let config =
        std::env::var_os("PG_ARGUS_PG_CONFIG").map_or_else(|| pgrx_config(major), PathBuf::from);
    let version = run(command(&config).arg("--version"));
    let found: String = version
        .trim_start_matches("PostgreSQL ")
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    assert_eq!(
        found,
        major.to_string(),
        "{} is {version}: not the major of the library",
        config.display()
    );
    PathBuf::from(run(command(&config).arg("--bindir")))
}

fn pgrx_config(major: u32) -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME or PG_ARGUS_PG_CONFIG");
    let pgrx = Path::new(&home).join(".pgrx");
    let minor = fs::read_dir(&pgrx)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name();
            let (found, minor) = name.to_str()?.split_once('.')?;
            let minor: u32 = minor.parse().ok()?;
            (found == major.to_string()).then_some(minor)
        })
        .max()
        .unwrap_or_else(|| panic!("set PG_ARGUS_PG_CONFIG: no {major} in {}", pgrx.display()));
    pgrx.join(format!("{major}.{minor}/pgrx-install/bin/pg_config"))
}

/// The library that cargo built for this test run: next to the test
/// executable, so of the same target directory and profile.
///
/// Cargo has one such file for all features and rebuilds it when they change.
/// A build that ran after the one of this test can leave the library of other
/// features, and an edit an old one: the checks find both. The server refuses
/// a library for another major.
pub fn library() -> PathBuf {
    let test = std::env::current_exe().expect("the path of the test");
    let library = test.with_file_name("libpg_argus.so");
    let package = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut sources = vec![package.join("Cargo.toml")];
    let mut directories = vec![package.join("src")];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory).expect("read a source directory") {
            let path = entry.expect("an entry of a source directory").path();
            if path.is_dir() {
                directories.push(path);
            } else {
                sources.push(path);
            }
        }
    }
    check_library(&library, &sources, cfg!(feature = "test-hooks"));
    library
}

/// Fails when `library` is older than a source, or has the test hooks and
/// should not, or the reverse.
pub fn check_library(library: &Path, sources: &[PathBuf], hooks: bool) {
    let built = modified(library);
    for source in sources {
        assert!(
            modified(source) <= built,
            "{} is older than {}",
            library.display(),
            source.display()
        );
    }
    assert_eq!(
        exports_hooks(library),
        hooks,
        "{}: built with other features than this test",
        library.display()
    );
}

fn modified(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|data| data.modified())
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// Whether the library exports a function of the test hooks.
pub fn exports_hooks(library: &Path) -> bool {
    let symbols = run(command("nm").args(["-D", "--defined-only"]).arg(library));
    // Otherwise an empty list would pass for "none".
    assert!(symbols.contains("Pg_magic_func"), "{symbols}");
    symbols.contains("pg_argus_test")
}

/// Library and share directory of the package.
pub fn package() -> (PathBuf, PathBuf) {
    let root = std::env::var_os("PG_ARGUS_PACKAGE")
        .expect("PG_ARGUS_PACKAGE: the output directory of cargo pgrx package");
    let find = |name: &str| {
        let found = run(command("find").arg(&root).args(["-name", name]));
        assert!(
            !found.is_empty() && !found.contains('\n'),
            "{}: not one {name}: {found}",
            root.display()
        );
        PathBuf::from(found).canonicalize().expect("a path")
    };
    let control = find("pg_argus.control");
    let share = control.ancestors().nth(2).expect("a share directory");
    (find("pg_argus.so"), share.to_owned())
}

/// The LD_PRELOAD library built from `tests/NAME.c`, once per test process.
pub fn preload(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let library = dir.join(format!("{name}-{}.so", std::process::id()));
    if !library.exists() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/{name}.c"));
        run(Command::new("cc")
            .args(["-shared", "-fPIC", "-O2", "-Wall", "-Werror", "-o"])
            .arg(&library)
            .arg(source));
    }
    library
}

fn segment_path(handle: u32) -> PathBuf {
    PathBuf::from(format!("/dev/shm/PostgreSQL.{handle}"))
}

/// The handles in a control segment, None if the segment is not one. Layout:
/// `dsm_control_header` of dsm.c, the same in 18 and 19, on 64-bit.
fn controlled_segments(control: u32) -> Option<Vec<u32>> {
    const MAGIC: u32 = 0x9a50_3d32;
    const HEADER: usize = 16;
    const ITEM: usize = 40;
    let mut content = Vec::new();
    // A control segment is small; another one can be large.
    fs::File::open(segment_path(control))
        .ok()?
        .take(1 << 20)
        .read_to_end(&mut content)
        .ok()?;
    let word = |at: usize| {
        let bytes = content.get(at..at + 4)?;
        Some(u32::from_ne_bytes(bytes.try_into().ok()?))
    };
    if word(0)? != MAGIC {
        return None;
    }
    (0..word(4)?)
        .map(|item| word(HEADER + usize::try_from(item).ok()? * ITEM))
        .collect()
}
