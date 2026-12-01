//! One server from `PG_ARGUS_PG_CONFIG`, run with `pg_ctl`.

use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process, test_kill_process};

use crate::measure::procfs;

/// How long a start under strace may take before the server is ready.
const READY_BOUND: Duration = Duration::from_secs(60);

/// How a server is stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopMode {
    /// `pg_ctl stop -m fast`.
    Fast,
    /// `pg_ctl stop -m immediate`.
    Immediate,
    /// SIGKILL of the postmaster and of each of its children at once.
    Kill,
}

/// The bootstrap superuser, which the load and the harness connect as.
pub const SUPERUSER: &str = "postgres";

/// Runs `command` and returns its standard output; the error names the
/// command and holds its standard error.
pub fn run(command: &mut Command) -> Result<String, String> {
    let line = format!("{command:?}");
    let output = command.output().map_err(|err| format!("{line}: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "{line}: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|err| format!("{line}: {err}"))
}

/// How long a SIGSTOP may take to stop a process.
const STOP_BOUND: Duration = Duration::from_secs(1);

/// Whether `pid` runs: it exists and is neither a zombie nor dead.
fn alive(pid: u32) -> bool {
    i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .is_some_and(|target| test_kill_process(target).is_ok())
        && procfs::read_state(pid).is_ok_and(procfs::runs)
}

/// SIGKILL of the process `pm` and of every child it has, then waits at
/// most `bound` until all are gone. `pm` is stopped with SIGSTOP before its
/// children are listed, so that it forks none that the list misses; SIGKILL
/// ends a stopped process.
pub fn kill_tree(pm: u32, bound: Duration) -> Result<(), String> {
    let target = i32::try_from(pm)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| format!("PID {pm}"))?;
    kill_process(target, Signal::STOP).map_err(|err| format!("SIGSTOP of {pm}: {err}"))?;
    let started = Instant::now();
    // Under strace the state is `t`.
    while alive(pm) && !matches!(procfs::read_state(pm), Ok('T' | 't')) {
        if started.elapsed() > STOP_BOUND {
            return Err(format!("SIGSTOP of {pm}: not stopped"));
        }
        thread::sleep(Duration::from_millis(1));
    }
    let children = fs::read_to_string(format!("/proc/{pm}/task/{pm}/children"))
        .ok()
        .and_then(|text| procfs::parse_children(&text))
        .unwrap_or_default();
    let all: Vec<u32> = children.into_iter().chain(std::iter::once(pm)).collect();
    for pid in &all {
        if let Some(pid) = i32::try_from(*pid).ok().and_then(Pid::from_raw) {
            // A child that has exited meanwhile is no error.
            let _ = kill_process(pid, Signal::KILL);
        }
    }
    let started = Instant::now();
    while all.iter().any(|pid| alive(*pid)) {
        if started.elapsed() > bound {
            return Err(format!("SIGKILL of {all:?}: still running"));
        }
        thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// A server and its data directory. Dropping it stops the server.
#[derive(Debug)]
pub struct Server {
    bin: PathBuf,
    data: PathBuf,
    log: PathBuf,
    port: u16,
    running: bool,
    /// The directory of the strace files when the server runs under strace.
    trace_dir: Option<PathBuf>,
    /// The strace files, one per start, in order.
    traces: Vec<PathBuf>,
    /// strace, which runs the postmaster.
    tracer: Option<Child>,
}

impl Server {
    /// Creates the data directory `data` with initdb of `bin`; the server
    /// will listen on `port` and log to `log`. initdb refuses a directory
    /// that is not empty.
    pub fn init(bin: &Path, data: &Path, log: &Path, port: u16) -> Result<Self, String> {
        run(Command::new(bin.join("initdb"))
            .args(["-A", "trust", "-U", SUPERUSER, "-D"])
            .arg(data))?;
        Ok(Self {
            bin: bin.to_owned(),
            data: data.to_owned(),
            log: log.to_owned(),
            port,
            running: false,
            trace_dir: None,
            traces: Vec::new(),
            tracer: None,
        })
    }

    /// From the next start, runs the server under
    /// `strace -f -e trace=clone,clone3` with one file per start in `dir`;
    /// `None` starts it with `pg_ctl` again.
    pub fn set_trace(&mut self, dir: Option<PathBuf>) {
        self.trace_dir = dir;
    }

    /// The strace files of the starts under strace so far.
    pub fn traces(&self) -> &[PathBuf] {
        &self.traces
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.data
    }

    /// The server log.
    pub fn log(&self) -> &Path {
        &self.log
    }

    /// The TCP port on 127.0.0.1.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The postmaster's PID, the first line of `postmaster.pid`.
    pub fn pid(&self) -> Result<u32, String> {
        let path = self.data.join("postmaster.pid");
        let text =
            std::fs::read_to_string(&path).map_err(|err| format!("{}: {err}", path.display()))?;
        text.lines()
            .next()
            .and_then(|line| line.trim().parse().ok())
            .ok_or_else(|| format!("{}: no PID in {text:?}", path.display()))
    }

    /// The directory of the server's programs.
    pub fn bin(&self) -> &Path {
        &self.bin
    }

    /// A command of the server's programs, `pgbench` or `psql`, with the
    /// connection options of the bootstrap superuser.
    pub fn client(&self, program: &str) -> Command {
        let mut command = Command::new(self.bin.join(program));
        command
            .args(["-h", "127.0.0.1", "-p"])
            .arg(self.port.to_string())
            .args(["-U", SUPERUSER]);
        command
    }

    /// Starts the server and waits until it accepts connections.
    pub fn start(&mut self) -> Result<(), String> {
        match self.trace_dir.clone() {
            None => {
                run(self.pg_ctl("start").arg("-l").arg(&self.log))?;
            }
            Some(dir) => self.start_traced(&dir)?,
        }
        self.running = true;
        Ok(())
    }

    /// Starts the postmaster as the child of strace, its output appended to
    /// the log as `pg_ctl -l` does, and waits as `pg_ctl -w` does: until
    /// `postmaster.pid` names a child of strace and says `ready`. (pg_ctl
    /// itself would refuse a postmaster that is not the process it started.)
    fn start_traced(&mut self, dir: &Path) -> Result<(), String> {
        let number = self.traces.len().saturating_add(1);
        let file = dir.join(format!("strace-{number}.txt"));
        let open = |path: &Path| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|err| format!("{}: {err}", path.display()))
        };
        let out = open(&self.log)?;
        let err = out
            .try_clone()
            .map_err(|err| format!("{}: {err}", self.log.display()))?;
        let mut command = Command::new("strace");
        command
            .args(["-f", "-e", "trace=clone,clone3", "-o"])
            .arg(&file)
            .arg(self.bin.join("postgres"))
            .arg("-D")
            .arg(&self.data)
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err);
        let mut child = command
            .spawn()
            .map_err(|err| format!("{command:?}: {err}"))?;
        self.traces.push(file);
        let tracer = child.id();
        let started = Instant::now();
        loop {
            if let Some(status) = child.try_wait().map_err(|err| format!("strace: {err}"))? {
                return Err(format!("{command:?}: {status} before the server was ready"));
            }
            let ready = fs::read_to_string(self.data.join("postmaster.pid"))
                .ok()
                .and_then(|text| {
                    let lines: Vec<&str> = text.lines().collect();
                    let pid: u32 = lines.first()?.trim().parse().ok()?;
                    let ppid = procfs::read_stat(pid).ok()?.ppid;
                    Some(ppid == tracer && lines.get(7)?.trim() == "ready")
                })
                .unwrap_or(false);
            if ready {
                self.tracer = Some(child);
                return Ok(());
            }
            if started.elapsed() > READY_BOUND {
                // Best effort: the error returned is the start's.
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "{command:?}: not ready after {} s",
                    READY_BOUND.as_secs()
                ));
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Stops the server with a fast shutdown and waits for it.
    pub fn stop(&mut self) -> Result<(), String> {
        let stopped = self.stop_by(StopMode::Fast);
        self.stopped();
        stopped
    }

    /// Stops the server by `mode` and waits until its processes are gone,
    /// without marking it stopped: [`Self::stopped`] does, so that a fault
    /// can stop the server while the load runs.
    pub fn stop_by(&self, mode: StopMode) -> Result<(), String> {
        match mode {
            StopMode::Fast => run(self.pg_ctl("stop").args(["-m", "fast"])).map(drop),
            StopMode::Immediate => run(self.pg_ctl("stop").args(["-m", "immediate"])).map(drop),
            StopMode::Kill => self.kill_all(),
        }
    }

    /// SIGKILL of the postmaster and of every child it has ([`kill_tree`]).
    fn kill_all(&self) -> Result<(), String> {
        kill_tree(self.pid()?, READY_BOUND)
    }

    /// The server has stopped: reaps strace, which exits with the last of
    /// its tracees.
    pub fn stopped(&mut self) {
        if let Some(mut tracer) = self.tracer.take() {
            // strace exits once every process it traces has.
            let _ = tracer.wait();
        }
        self.running = false;
    }

    fn pg_ctl(&self, action: &str) -> Command {
        let mut command = Command::new(self.bin.join("pg_ctl"));
        command.args([action, "-w", "-D"]).arg(&self.data);
        command
    }

    /// Runs each of `statements` in database `database` as its own
    /// transaction, so that `CREATE DATABASE` can be one; returns the
    /// unaligned output.
    pub fn psql<S: AsRef<OsStr>>(
        &self,
        database: &str,
        statements: &[S],
    ) -> Result<String, String> {
        let mut command = self.client("psql");
        command.args([
            "-X",
            "-q",
            "-A",
            "-t",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            database,
        ]);
        for statement in statements {
            command.arg("-c").arg(statement);
        }
        run(&mut command)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.running {
            // Best effort on the way out: the error, if any, is the one being
            // returned already.
            let _ = self.stop();
        }
        self.stopped();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a test reports a failure by panicking")]

    use std::os::unix::process::CommandExt as _;

    use super::*;

    /// The processes of process group `group` that run.
    fn in_group(group: u32) -> Vec<u32> {
        let mut found = Vec::new();
        for entry in fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(text) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let Some(after) = text.rfind(')') else {
                continue;
            };
            let fields: Vec<&str> = text
                .get(after..)
                .unwrap_or_default()
                .split_whitespace()
                .skip(1)
                .collect();
            // Fields 3 (state) and 5 (process group).
            if procfs::parse_state(&text).is_some_and(procfs::runs)
                && fields.get(2).and_then(|g| g.parse().ok()) == Some(group)
            {
                found.push(pid);
            }
        }
        found
    }

    #[test]
    fn kill_tree_leaves_no_child() {
        // A parent that forks without pause: a child forked while the
        // children are listed must not survive.
        for attempt in 0..100 {
            let mut parent = Command::new("sh")
                .args(["-c", "while :; do sleep 30 & done"])
                .process_group(0)
                .stdin(Stdio::null())
                .spawn()
                .unwrap();
            let pm = parent.id();
            thread::sleep(Duration::from_millis(20));
            let killed = kill_tree(pm, Duration::from_secs(10));
            let _ = parent.wait();
            let left = in_group(pm);
            if !left.is_empty() {
                let _ = Command::new("kill")
                    .args(["-KILL", "--", &format!("-{pm}")])
                    .status();
            }
            assert!(killed.is_ok(), "attempt {attempt}: {killed:?}");
            assert!(left.is_empty(), "attempt {attempt}: left {left:?}");
        }
    }
}
