//! The application load (design section 13.3): two `pgbench` processes per
//! hot database, one with kept sessions and one with `-C`, each writing a log
//! of every transaction.
//!
//! # Split
//!
//! The tier's clients are spread over the hot databases as evenly as
//! possible, the first databases taking one more when the count does not
//! divide. The clients that reconnect for every transaction number
//! `ceil(clients × share)` over all hot databases, the count that
//! `max_connections` is sized for, spread the same way; the other clients of
//! each database keep their sessions. The totals are therefore exact even
//! when a database's share is not whole: tier XS, 20 clients over 2
//! databases, gives 7 kept and 3 reconnecting in the first and 8 and 2 in the
//! second, 15 and 5 in total. Each process gets the rate in proportion to its
//! clients, as a fraction that `-R` takes. A process with no client is not
//! started. A saturation run has no `-R`.
//!
//! # Seeds
//!
//! The processes, in database order and kept sessions first, take the
//! successive draws of `fastrand::Rng::with_seed(run seed)` as their
//! `--random-seed`. A process's seed depends only on the run seed and its
//! place, so it is the same in both arms and in every run of a pair.
//!
//! # Figures
//!
//! The `time` field of the log is `now - txn_scheduled` (`pgbench.c:4753`
//! on 18.7): under `-R` it counts from the scheduled start, so it includes
//! the schedule lag and, under `-C`, the connection. That is the latency a
//! client sees, and the p99 is taken from it. Without `-R` the scheduled
//! start is the actual start. TPS is the transactions that ended without
//! error over the `-T` length. A failed transaction is one logged as
//! `failed`, `serialization`, `deadlock` or `other` (19), plus one for each
//! client that pgbench aborted (`client N aborted ...` on its standard error,
//! exit code 2), such as a `-C` connection that fails.

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::time::Duration;

use crate::env::conf;
use crate::env::server::Server;
use crate::tier::Share;

/// The share of the rate limit that a run must reach (design section 13.5:
/// TPS stays at the rate limit).
pub const RATE_TOLERANCE: f64 = 0.99;

/// Kept sessions per `pgbench` thread. A `-C` process gets one thread per
/// client instead, because pgbench connects synchronously and a connection
/// holds up every client of its thread.
const KEPT_CLIENTS_PER_THREAD: u32 = 8;

/// Whether a process keeps its sessions or reconnects for every transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sessions {
    /// One session per client for the whole run.
    Kept,
    /// `-C`: a new session for every transaction.
    Reconnecting,
}

impl Sessions {
    fn as_str(self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::Reconnecting => "reconnecting",
        }
    }
}

/// One `pgbench` process of the load.
#[derive(Clone, Debug, PartialEq)]
pub struct Process {
    /// The database it runs in.
    pub database: String,
    /// Kept or reconnecting sessions.
    pub sessions: Sessions,
    /// `-c`.
    pub clients: u32,
    /// `-j`.
    pub threads: u32,
    /// `-R`, in transactions per second; none at saturation.
    pub rate_tps: Option<f64>,
    /// `--random-seed`.
    pub seed: u64,
}

impl Process {
    /// The `--log-prefix` in `run_dir`; pgbench appends `.<pid>` and, for
    /// threads after the first, `.<n>`.
    pub fn log_prefix(&self, run_dir: &Path) -> PathBuf {
        run_dir.join(format!("{}-{}", self.database, self.sessions.as_str()))
    }

    /// The arguments after the connection options, for a run of `seconds`.
    pub fn args(&self, run_dir: &Path, seconds: u32) -> Vec<OsString> {
        let mut args: Vec<OsString> = vec![
            "-n".into(),
            "-c".into(),
            self.clients.to_string().into(),
            "-j".into(),
            self.threads.to_string().into(),
            "-T".into(),
            seconds.to_string().into(),
        ];
        if let Some(rate) = self.rate_tps {
            args.push("-R".into());
            args.push(rate.to_string().into());
        }
        if self.sessions == Sessions::Reconnecting {
            args.push("-C".into());
        }
        let mut prefix = OsString::from("--log-prefix=");
        prefix.push(self.log_prefix(run_dir));
        args.extend([
            "-l".into(),
            prefix,
            format!("--random-seed={}", self.seed).into(),
            "--failures-detailed".into(),
            self.database.clone().into(),
        ]);
        args
    }
}

/// The share of part `index` of `count` spread over `parts`, the first ones
/// taking one more; 0 for no part.
fn spread(count: u32, parts: usize, index: usize) -> u32 {
    let parts = u32::try_from(parts).unwrap_or(u32::MAX);
    let index = u32::try_from(index).unwrap_or(u32::MAX);
    match (count.checked_div(parts), count.checked_rem(parts)) {
        (Some(base), Some(rest)) => base.saturating_add(u32::from(index < rest)),
        _ => 0,
    }
}

/// The processes of a load of `clients` over the hot databases `hot`, of
/// which `share` reconnect, at `rate_tps` over all of them or at saturation,
/// seeded from `seed`. See the module documentation for the rules.
pub fn split(
    hot: &[String],
    clients: u32,
    share: Share,
    rate_tps: Option<u32>,
    seed: u64,
) -> Vec<Process> {
    let reconnecting = conf::reconnecting(clients, share);
    let mut rng = fastrand::Rng::with_seed(seed);
    let mut processes = Vec::with_capacity(hot.len().saturating_mul(2));
    for (index, database) in hot.iter().enumerate() {
        let all = spread(clients, hot.len(), index);
        let fresh = spread(reconnecting, hot.len(), index);
        // `fresh <= all`: both are spread the same way and the total of
        // reconnecting clients is at most `clients`.
        for (sessions, count) in [
            (Sessions::Kept, all.saturating_sub(fresh)),
            (Sessions::Reconnecting, fresh),
        ] {
            // Drawn for every place, so that a seed keeps its place.
            let process_seed = rng.u64(..);
            if count == 0 {
                continue;
            }
            let threads = match sessions {
                Sessions::Kept => count.div_ceil(KEPT_CLIENTS_PER_THREAD),
                Sessions::Reconnecting => count,
            };
            processes.push(Process {
                database: database.clone(),
                sessions,
                clients: count,
                threads,
                rate_tps: rate_tps
                    .map(|rate| f64::from(rate) * f64::from(count) / f64::from(clients)),
                seed: process_seed,
            });
        }
    }
    processes
}

/// What the logs of a run hold.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogCounts {
    /// Latency of each transaction that ended without error, in µs.
    pub latencies_us: Vec<u64>,
    /// Transactions logged as failed.
    pub failed: u64,
}

impl LogCounts {
    /// Adds the lines of one log file, `text`.
    pub fn add(&mut self, text: &str) -> Result<(), String> {
        for (number, line) in text.lines().enumerate() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let line_no = number.saturating_add(1);
            // client_id transaction_no time script_no time_epoch time_us
            // [schedule_lag] [retries]
            if !(6..=8).contains(&fields.len()) {
                return Err(format!("line {line_no}: {} fields: {line:?}", fields.len()));
            }
            let time = fields.get(2).copied().unwrap_or_default();
            match time {
                "failed" | "serialization" | "deadlock" | "other" => {
                    self.failed = self.failed.saturating_add(1);
                }
                _ => {
                    let latency = time
                        .parse::<u64>()
                        .map_err(|_| format!("line {line_no}: time {time:?}: {line:?}"))?;
                    self.latencies_us.push(latency);
                }
            }
        }
        Ok(())
    }
}

/// The clients that pgbench aborted, from its standard error `text`: each
/// reports `client N aborted ...` once.
pub fn aborted_clients(text: &str) -> u64 {
    let count = text
        .lines()
        .filter(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            words.windows(3).any(|window| {
                matches!(window, [client, id, aborted]
                    if *client == "client"
                        && !id.is_empty()
                        && id.bytes().all(|byte| byte.is_ascii_digit())
                        && aborted.starts_with("aborted"))
            })
        })
        .count();
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// The figures of one load run.
#[derive(Clone, Debug, PartialEq)]
pub struct LoadResult {
    /// Transactions that ended without error.
    pub transactions: u64,
    /// Failed transactions, aborted clients included.
    pub failed: u64,
    /// Clients that pgbench aborted, counted in `failed` too.
    pub aborted_clients: u64,
    /// The `-T` length.
    pub seconds: u32,
    /// `transactions / seconds`.
    pub tps: f64,
    /// p99 latency by nearest rank, in seconds; none without a transaction.
    pub p99_latency_s: Option<f64>,
}

impl LoadResult {
    /// The transactions that pgbench logged as failed, without the aborted
    /// clients.
    pub fn failed_transactions(&self) -> u64 {
        self.failed.saturating_sub(self.aborted_clients)
    }
}

/// The p99 of `values` by nearest rank: the value at rank `ceil(0.99 n)`.
fn p99(values: &mut [u64]) -> Option<u64> {
    let rank = values.len().saturating_mul(99).div_ceil(100);
    let index = rank.checked_sub(1)?;
    values.sort_unstable();
    values.get(index).copied()
}

/// The figures of `counts` and `aborted` clients over a run of `seconds`.
pub fn summarize(mut counts: LogCounts, aborted: u64, seconds: u32) -> LoadResult {
    let transactions = u64::try_from(counts.latencies_us.len()).unwrap_or(u64::MAX);
    let p99_latency_s = p99(&mut counts.latencies_us).map(|us| us as f64 / 1e6);
    LoadResult {
        transactions,
        failed: counts.failed.saturating_add(aborted),
        aborted_clients: aborted,
        seconds,
        tps: transactions as f64 / f64::from(seconds.max(1)),
        p99_latency_s,
    }
}

/// A load that cannot be run or read.
#[derive(Debug)]
pub enum LoadError {
    /// A file of the run cannot be written or read.
    Io(PathBuf, io::Error),
    /// A pgbench process failed for another reason than aborted clients.
    Pgbench(String),
    /// A log file is not a pgbench per-transaction log.
    Log(PathBuf, String),
    /// The run directory holds this many logs of an earlier load.
    Earlier(PathBuf, usize),
    /// SIGINT or SIGTERM came: the pgbench processes are killed.
    Interrupted,
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(path, err) => write!(f, "{}: {err}", path.display()),
            Self::Pgbench(why) => write!(f, "pgbench: {why}"),
            Self::Log(path, why) => write!(f, "{}: {why}", path.display()),
            Self::Earlier(path, count) => write!(
                f,
                "{}: {count} pgbench log of an earlier load; each load needs a directory of its own",
                path.display()
            ),
            Self::Interrupted => f.write_str("interrupted by a signal"),
        }
    }
}

impl std::error::Error for LoadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(_, err) => Some(err),
            Self::Pgbench(_) | Self::Log(..) | Self::Earlier(..) | Self::Interrupted => None,
        }
    }
}

/// The standard output and error files of `process` in `run_dir`.
fn output_files(process: &Process, run_dir: &Path) -> (PathBuf, PathBuf) {
    let prefix = process.log_prefix(run_dir);
    let mut out = prefix.clone().into_os_string();
    out.push("-stdout.txt");
    let mut err = prefix.into_os_string();
    err.push("-stderr.txt");
    (out.into(), err.into())
}

/// Whether `name` is a log file of `prefix`: `prefix.<pid>[.<n>]`.
fn is_log_of(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix('.'))
        .is_some_and(|rest| {
            !rest.is_empty()
                && rest
                    .split('.')
                    .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
        })
}

fn spawn(
    server: &Server,
    process: &Process,
    run_dir: &Path,
    seconds: u32,
) -> Result<Child, LoadError> {
    let (out, err) = output_files(process, run_dir);
    let stdout = File::create(&out).map_err(|e| LoadError::Io(out, e))?;
    let stderr = File::create(&err).map_err(|e| LoadError::Io(err, e))?;
    let mut command = server.client("pgbench");
    command
        .args(process.args(run_dir, seconds))
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr);
    command
        .spawn()
        .map_err(|e| LoadError::Pgbench(format!("{command:?}: {e}")))
}

/// Exit code 2: the run went on, but some clients were aborted.
fn accepted(status: ExitStatus) -> bool {
    matches!(status.code(), Some(0 | 2))
}

/// Runs `processes` against `server` for `seconds`, all at once, with their
/// logs and output in `run_dir`, which must exist and hold no log of theirs;
/// returns the figures of their logs.
pub fn run(
    server: &Server,
    processes: &[Process],
    run_dir: &Path,
    seconds: u32,
) -> Result<LoadResult, LoadError> {
    no_earlier_logs(run_dir, processes)?;
    if crate::interrupt::requested() {
        return Err(LoadError::Interrupted);
    }
    let mut children = Vec::with_capacity(processes.len());
    for process in processes {
        match spawn(server, process, run_dir, seconds) {
            Ok(child) => children.push(child),
            Err(err) => {
                for mut child in children {
                    // Best effort: the error returned is the spawn's.
                    let _ = child.kill();
                    let _ = child.wait();
                }
                return Err(err);
            }
        }
    }
    let statuses = wait_all(children)?;
    let mut failures = Vec::new();
    let mut aborted = 0_u64;
    for (process, status) in processes.iter().zip(statuses) {
        let (_, err_file) = output_files(process, run_dir);
        let stderr =
            fs::read_to_string(&err_file).map_err(|e| LoadError::Io(err_file.clone(), e))?;
        match status {
            Ok(status) if accepted(status) => {
                aborted = aborted.saturating_add(aborted_clients(&stderr));
            }
            Ok(status) => failures.push(format!(
                "{} {}: {status}: {}",
                process.database,
                process.sessions.as_str(),
                stderr.trim()
            )),
            Err(err) => failures.push(format!(
                "{} {}: wait: {err}",
                process.database,
                process.sessions.as_str()
            )),
        }
    }
    if !failures.is_empty() {
        return Err(LoadError::Pgbench(failures.join("; ")));
    }
    let mut counts = LogCounts::default();
    for path in logs(run_dir, processes)? {
        let text = fs::read_to_string(&path).map_err(|e| LoadError::Io(path.clone(), e))?;
        counts.add(&text).map_err(|why| LoadError::Log(path, why))?;
    }
    Ok(summarize(counts, aborted, seconds))
}

/// Waits for every one of `children`, or kills them all at SIGINT or
/// SIGTERM; their exit statuses, in order.
fn wait_all(mut children: Vec<Child>) -> Result<Vec<io::Result<ExitStatus>>, LoadError> {
    let mut statuses: Vec<Option<io::Result<ExitStatus>>> = children.iter().map(|_| None).collect();
    loop {
        for (child, status) in children.iter_mut().zip(statuses.iter_mut()) {
            if status.is_none() {
                *status = child.try_wait().transpose();
            }
        }
        if statuses.iter().all(Option::is_some) {
            return Ok(statuses.into_iter().flatten().collect());
        }
        if !crate::interrupt::sleep(Duration::from_millis(100)) {
            for child in &mut children {
                // Best effort: a process that ended already has no kill.
                let _ = child.kill();
                let _ = child.wait();
            }
            return Err(LoadError::Interrupted);
        }
    }
}

/// The per-transaction logs of `processes` in `run_dir`.
fn logs(run_dir: &Path, processes: &[Process]) -> Result<Vec<PathBuf>, LoadError> {
    let entries = fs::read_dir(run_dir).map_err(|e| LoadError::Io(run_dir.to_owned(), e))?;
    let prefixes: Vec<String> = processes
        .iter()
        .map(|process| format!("{}-{}", process.database, process.sessions.as_str()))
        .collect();
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| LoadError::Io(run_dir.to_owned(), e))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if prefixes.iter().any(|prefix| is_log_of(name, prefix)) {
            found.push(entry.path());
        }
    }
    Ok(found)
}

/// Refuses `run_dir` when it holds logs of `processes` already: pgbench
/// names its logs by its PID, so the figures would count the earlier ones
/// too.
pub fn no_earlier_logs(run_dir: &Path, processes: &[Process]) -> Result<(), LoadError> {
    let earlier = logs(run_dir, processes)?;
    if earlier.is_empty() {
        Ok(())
    } else {
        Err(LoadError::Earlier(run_dir.to_owned(), earlier.len()))
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::float_cmp,
        reason = "a test reports a failure by panicking; the figures are exact"
    )]

    use super::*;

    const QUARTER: Share = Share {
        numerator: 1,
        denominator: 4,
    };

    fn hot(count: u32) -> Vec<String> {
        (1..=count).map(|n| format!("stress_{n}")).collect()
    }

    fn args(process: &Process) -> Vec<String> {
        process
            .args(Path::new("/run"), 60)
            .into_iter()
            .map(|arg| arg.into_string().unwrap())
            .collect()
    }

    #[test]
    fn earlier_logs_refused() {
        let dir = std::env::temp_dir().join(format!("xtask-load-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let processes = super::split(&hot(1), 4, QUARTER, Some(10), 1);
        assert!(no_earlier_logs(&dir, &processes).is_ok());
        let mut log = processes[0].log_prefix(&dir).into_os_string();
        log.push(".123");
        fs::write(&log, "").unwrap();
        // Another file of the run is no log.
        fs::write(dir.join("stress_1-kept-stdout.txt"), "").unwrap();
        let refused = no_earlier_logs(&dir, &processes);
        fs::remove_dir_all(&dir).unwrap();
        let err = refused.unwrap_err().to_string();
        assert!(err.contains("1 pgbench log of an earlier load"), "{err}");
    }

    #[test]
    fn split() {
        let seed = 42;
        let processes = super::split(&hot(2), 20, QUARTER, Some(100), seed);
        let shape: Vec<(&str, Sessions, u32, u32, Option<f64>)> = processes
            .iter()
            .map(|p| {
                (
                    p.database.as_str(),
                    p.sessions,
                    p.clients,
                    p.threads,
                    p.rate_tps,
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("stress_1", Sessions::Kept, 7, 1, Some(35.0)),
                ("stress_1", Sessions::Reconnecting, 3, 3, Some(15.0)),
                ("stress_2", Sessions::Kept, 8, 1, Some(40.0)),
                ("stress_2", Sessions::Reconnecting, 2, 2, Some(10.0)),
            ]
        );
        let kept: u32 = processes
            .iter()
            .filter(|p| p.sessions == Sessions::Kept)
            .map(|p| p.clients)
            .sum();
        assert_eq!((kept, 20 - kept), (15, 5));
        let rate: f64 = processes.iter().filter_map(|p| p.rate_tps).sum();
        assert_eq!(rate, 100.0);

        // Tier S: 200 clients over 10 databases, an exact three quarters.
        for (index, pair) in super::split(&hot(10), 200, QUARTER, Some(1_000), seed)
            .chunks(2)
            .enumerate()
        {
            let name = format!("stress_{}", index + 1);
            assert_eq!(pair.len(), 2);
            assert_eq!(
                (
                    pair[0].database.as_str(),
                    pair[0].sessions,
                    pair[0].clients,
                    pair[0].rate_tps
                ),
                (name.as_str(), Sessions::Kept, 15, Some(75.0))
            );
            assert_eq!(
                (
                    pair[1].database.as_str(),
                    pair[1].sessions,
                    pair[1].clients,
                    pair[1].rate_tps
                ),
                (name.as_str(), Sessions::Reconnecting, 5, Some(25.0))
            );
        }

        let mut rng = fastrand::Rng::with_seed(seed);
        let seeds: Vec<u64> = (0..4).map(|_| rng.u64(..)).collect();
        let first = &processes[0];
        let reconnecting = &processes[1];
        assert_eq!(
            args(first),
            [
                "-n",
                "-c",
                "7",
                "-j",
                "1",
                "-T",
                "60",
                "-R",
                "35",
                "-l",
                "--log-prefix=/run/stress_1-kept",
                &format!("--random-seed={}", seeds[0]),
                "--failures-detailed",
                "stress_1",
            ]
        );
        assert_eq!(
            args(reconnecting),
            [
                "-n",
                "-c",
                "3",
                "-j",
                "3",
                "-T",
                "60",
                "-R",
                "15",
                "-C",
                "-l",
                "--log-prefix=/run/stress_1-reconnecting",
                &format!("--random-seed={}", seeds[1]),
                "--failures-detailed",
                "stress_1",
            ]
        );
        let all_seeds: Vec<u64> = processes.iter().map(|p| p.seed).collect();
        assert_eq!(all_seeds, seeds);

        // The same seed in both arms: the split depends on nothing else.
        assert_eq!(
            super::split(&hot(2), 20, QUARTER, Some(100), seed),
            processes
        );

        // Saturation: no -R, the same clients and seeds.
        let saturation = super::split(&hot(2), 20, QUARTER, None, seed);
        for (saturated, limited) in saturation.iter().zip(&processes) {
            assert_eq!(saturated.rate_tps, None);
            assert!(!args(saturated).iter().any(|arg| arg == "-R"));
            assert_eq!(
                (saturated.clients, saturated.seed),
                (limited.clients, limited.seed)
            );
        }
        assert_eq!(saturation.len(), processes.len());
    }

    /// Lines as `doLog` of `pgbench.c` writes them under `-R`, with
    /// `--failures-detailed`: a successful transaction logs its latency, a
    /// failed one the kind of failure; `schedule_lag` follows.
    const LOG: &str = "\
0 0 4210 0 1764400000 120000 310
1 0 5120 0 1764400000 130500 0
0 1 3990 0 1764400000 340010 12
2 0 serialization 0 1764400000 512000 0
1 1 61000 0 1764400001 4000 55000
2 1 4400 0 1764400001 210000 7
0 2 deadlock 0 1764400001 400000 0
1 2 4800 0 1764400001 600000 0
";

    /// A second thread's file, without `-R`, with `--max-tries` 3.
    const LOG_THREAD: &str = "\
3 0 2500 0 1764400000 100000 0
3 1 failed 0 1764400000 200000 2
4 0 7000 0 1764400001 300000 1
4 1 other 0 1764400001 900000 0
";

    const STDERR: &str = "\
pgbench: error: connection to server at \"127.0.0.1\", port 5432 failed: FATAL:  sorry, too many clients already
pgbench: error: client 3 aborted while establishing connection
pgbench: error: client 7 aborted in command 4 (SQL) of script 0; ERROR:  something
pgbench: error: client 9 aborted: end of script reached with pipeline open
pgbench: error: Run was aborted; the above results are incomplete.
";

    #[test]
    fn log_parse() {
        let mut counts = LogCounts::default();
        counts.add(LOG).unwrap();
        counts.add(LOG_THREAD).unwrap();
        assert_eq!(
            counts.latencies_us,
            [4210, 5120, 3990, 61000, 4400, 4800, 2500, 7000]
        );
        assert_eq!(counts.failed, 4);
        assert_eq!(aborted_clients(STDERR), 3);

        let result = summarize(counts, aborted_clients(STDERR), 2);
        assert_eq!(
            result,
            LoadResult {
                transactions: 8,
                failed: 7,
                aborted_clients: 3,
                seconds: 2,
                tps: 4.0,
                // Rank ceil(0.99 × 8) = 8: the largest.
                p99_latency_s: Some(0.061),
            }
        );

        // Nearest rank on 1 000 latencies of 1..=1 000 µs: rank 990.
        let mut many = LogCounts::default();
        let text: String = (1..=1_000)
            .map(|us| format!("0 {us} {us} 0 1764400000 0 0\n"))
            .collect();
        many.add(&text).unwrap();
        let result = summarize(many, 0, 10);
        assert_eq!((result.transactions, result.tps), (1_000, 100.0));
        assert_eq!(result.p99_latency_s, Some(990e-6));

        assert!(LogCounts::default().add("0 0 skipped 0 1 2 3").is_err());
        assert!(LogCounts::default().add("0 0 12").is_err());
        assert_eq!(summarize(LogCounts::default(), 0, 60).p99_latency_s, None);

        // The files of each thread are read, not the process's output.
        assert!(is_log_of("stress_1-kept.123", "stress_1-kept"));
        assert!(is_log_of("stress_1-kept.123.1", "stress_1-kept"));
        assert!(!is_log_of("stress_1-kept-stderr.txt", "stress_1-kept"));
        assert!(!is_log_of("stress_1-kept.", "stress_1-kept"));
        assert!(!is_log_of("stress_10-kept.123", "stress_1-kept"));
    }
}
