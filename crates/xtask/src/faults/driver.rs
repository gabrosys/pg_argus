//! The run of the faults (see the documentation of [`super`]): the server
//! under strace, the reference window, each fault and its recovery, and the
//! checks that every fault shares.

use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use argus_core::clock::Mono;
use otlp_receiver::Stats;

use super::history::unix_ns;
use super::{Condition, INJECT, Name, RECOVER, s1, s2};
use crate::compare;
use crate::delivery::Count;
use crate::env::server::Server;
use crate::env::{Environment, conf};
use crate::load::LoadResult;
use crate::measure::memory::Peaks;
use crate::measure::procfs::{self, Kind, Selector};
use crate::measure::{self, MeasureError, Measured, Probes};
use crate::report::{Arm, Fault, Outcome};
use crate::stress::{self, StressError};
use crate::tier::{Tier, TierName};

/// S5: the launcher's private memory stays under 96 MiB.
pub const LAUNCHER_MEMORY_BYTES: u64 = 96 << 20;

/// The collector memory limit of section 13.4.
pub const COLLECTOR_MEMORY_BYTES: u64 = 64 << 20;

/// How often the S7 sampler reads `pg_stat_activity`: a collector of tier
/// XS lives 15 to 80 ms (section 13.3).
const ACTIVITY_PERIOD: Duration = Duration::from_millis(50);

/// How long the requests of one export take to arrive after its first.
const EXPORT_SETTLE: Duration = Duration::from_secs(2);

/// What the faults of a run share.
pub struct Context<'a> {
    /// The environment, running with pg_argus under strace.
    pub env: &'a mut Environment,
    /// The tier.
    pub tier: &'a Tier,
    /// Its name.
    pub tier_name: TierName,
    /// The run seed.
    pub seed: u64,
    /// The directory of the faults' files.
    pub dir: PathBuf,
    /// Transactions of the reference window.
    pub reference: u64,
    /// The PostgreSQL major.
    pub major: u32,
}

fn measure_err(err: impl std::fmt::Display) -> StressError {
    StressError::Measure(MeasureError(err.to_string()))
}

fn server_err(err: String) -> StressError {
    StressError::Env(crate::env::EnvError::Server(err))
}

impl Context<'_> {
    /// The query file of the faults.
    pub fn fault_file(&self) -> Result<PathBuf, StressError> {
        self.env
            .settings()
            .control_file
            .clone()
            .ok_or_else(|| measure_err("the query file of the faults is not listed"))
    }

    /// Replaces the query file of the faults with `text`, by a rename, and
    /// reloads the configuration, so that the launcher reads it at once
    /// (section 6.5).
    pub fn write_fault_file(&self, text: &str) -> Result<(), StressError> {
        replace(&self.fault_file()?, text)?;
        self.psql("postgres", &["SELECT pg_catalog.pg_reload_conf()"])
            .map(drop)
    }

    /// `psql` of the bootstrap superuser in `database`.
    pub fn psql(&self, database: &str, statements: &[&str]) -> Result<String, StressError> {
        self.env
            .server()
            .psql(database, statements)
            .map_err(server_err)
    }

    /// The export interval.
    pub fn interval(&self) -> Duration {
        self.env.export_interval()
    }

    /// The interval of every query, `pg_argus.default_interval`.
    pub fn query_interval(&self) -> Duration {
        self.env.query_interval()
    }

    /// Removes every query of the query file of the faults, as at the end of
    /// a fault, and declares their series, `queries`, gone from the exports
    /// after the round that removes them; returns the time after which they
    /// must be gone, in nanoseconds since the Unix epoch.
    pub fn remove_queries(&self, queries: &[&str]) -> Result<u64, StressError> {
        let removed = unix_ns(SystemTime::now());
        self.write_fault_file("")?;
        Ok(expect_queries_gone(self.env, queries, removed))
    }

    /// The files of `name` under the faults' directory.
    pub fn fault_dir(&self, name: Name) -> PathBuf {
        self.dir.join(name.as_str())
    }
}

/// Declares the series of `queries`, removed from the query file of the
/// faults at `removed_ns`, gone from the exports after the round that
/// removes them: the reload's, with the second check of the file one second
/// later (section 6.5). Returns the time after which they must be gone.
pub fn expect_queries_gone(env: &Environment, queries: &[&str], removed_ns: u64) -> u64 {
    let after = super::gone_after(removed_ns, Duration::ZERO);
    let prefix = env.settings().metric_prefix.clone();
    let queries: Vec<String> = queries.iter().map(|q| (*q).to_owned()).collect();
    env.receiver().expect_gone_after(after, move |series| {
        queries
            .iter()
            .any(|query| super::of_query(series, &prefix, query))
    });
    after
}

/// Waits until an accepted export newer than `after_ns` (nanoseconds since
/// the Unix epoch) has arrived whole, at most three export intervals past
/// that time; whether it came.
pub fn wait_for_export_after(env: &Environment, after_ns: u64) -> bool {
    let interval = env.export_interval();
    let bound = Instant::now()
        .checked_add(interval.saturating_mul(3))
        .and_then(|bound| {
            let ahead = after_ns.saturating_sub(unix_ns(SystemTime::now()));
            bound.checked_add(Duration::from_nanos(ahead))
        })
        .unwrap_or_else(Instant::now);
    while Instant::now() < bound {
        if env
            .latest_export_ns()
            .is_some_and(|latest| latest > after_ns)
        {
            // The other requests of that export.
            return crate::interrupt::sleep(EXPORT_SETTLE);
        }
        if !crate::interrupt::sleep(Duration::from_millis(200)) {
            return false;
        }
    }
    false
}

/// Writes `text` to `path` through a new file renamed over it, mode 0644,
/// as section 6.5 asks of editors and scripts.
pub fn replace(path: &Path, text: &str) -> Result<(), StressError> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".new");
    let temporary = PathBuf::from(temporary);
    fs::write(&temporary, text)
        .and_then(|()| fs::set_permissions(&temporary, fs::Permissions::from_mode(0o644)))
        .and_then(|()| fs::rename(&temporary, path))
        .map_err(|err| measure_err(format!("{}: {err}", path.display())))
}

/// Where the logs and counts stood at a moment.
#[derive(Clone, Debug)]
pub struct Marks {
    /// The size of the server log.
    pub log: u64,
    /// The size of each strace file.
    pub traces: Vec<(PathBuf, u64)>,
    /// The receiver's counts.
    pub stats: Stats,
    /// The ledger's points of an export older than the one being received.
    pub late: u64,
    /// The moment.
    pub at: Instant,
    /// The same on `CLOCK_MONOTONIC`.
    pub mono: Mono,
    /// The same on the wall clock, in nanoseconds since the Unix epoch.
    pub wall_ns: u64,
}

/// The marks of `env` now.
pub fn mark(env: &Environment) -> Marks {
    let size = |path: &Path| fs::metadata(path).map_or(0, |m| m.len());
    Marks {
        log: size(env.server().log()),
        traces: env
            .server()
            .traces()
            .iter()
            .map(|path| (path.clone(), size(path)))
            .collect(),
        stats: env.receiver().stats(),
        late: env.late_points(),
        at: Instant::now(),
        mono: Mono::now(),
        wall_ns: unix_ns(SystemTime::now()),
    }
}

/// The part of `path` from `offset` on, as text.
fn tail(path: &Path, offset: u64) -> Result<String, StressError> {
    let bytes = fs::read(path).map_err(|err| measure_err(format!("{}: {err}", path.display())))?;
    let start = usize::try_from(offset)
        .unwrap_or(usize::MAX)
        .min(bytes.len());
    Ok(String::from_utf8_lossy(bytes.get(start..).unwrap_or_default()).into_owned())
}

/// The server log since `marks`.
pub fn log_since(env: &Environment, marks: &Marks) -> Result<String, StressError> {
    tail(env.server().log(), marks.log)
}

/// What the S7 sampler saw.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Activity {
    /// Samples read.
    pub samples: u64,
    /// Collector rows with a session role, over every sample.
    pub collectors: u64,
    /// Those whose role is not the configured one.
    pub others: u64,
    /// Their roles.
    pub roles: Vec<String>,
    /// Sessions of the sampler that ended, when the server stopped.
    pub reconnects: u64,
}

/// One sample: the collector rows with a session role, those with another
/// role than pg_argus's, and their roles.
fn activity_sample() -> String {
    format!(
        "SELECT count(*), count(*) FILTER (WHERE usename <> '{role}'), \
         coalesce(string_agg(DISTINCT usename::text, ',') FILTER (WHERE usename <> '{role}'), '') \
         FROM pg_catalog.pg_stat_activity \
         WHERE backend_type = 'pg_argus collector' AND usename IS NOT NULL;\n",
        role = conf::ROLE
    )
}

/// Adds a sample line `count|others|roles` to `activity`; whether it was
/// one.
pub fn add_activity(activity: &mut Activity, line: &str) -> bool {
    let mut fields = line.trim_end().splitn(3, '|');
    let (Some(Ok(count)), Some(Ok(others))) = (
        fields.next().map(str::parse::<u64>),
        fields.next().map(str::parse::<u64>),
    ) else {
        return false;
    };
    activity.samples = activity.samples.saturating_add(1);
    activity.collectors = activity.collectors.saturating_add(count);
    activity.others = activity.others.saturating_add(others);
    for role in fields.next().unwrap_or_default().split(',') {
        if !role.is_empty() && !activity.roles.iter().any(|r| r == role) {
            activity.roles.push(role.to_owned());
        }
    }
    true
}

/// Samples `pg_stat_activity` of `server` every [`ACTIVITY_PERIOD`] in one
/// session until `stop`; opens a new session when the server ended one.
pub fn sample_activity(server: &Server, stop: &AtomicBool) -> Activity {
    let mut activity = Activity::default();
    let sample = activity_sample();
    while !stop.load(Ordering::SeqCst) {
        let child = server
            .client("psql")
            .args(["-X", "-q", "-A", "-t", "-d", "postgres"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn();
        let Ok(mut child) = child else {
            thread::sleep(Duration::from_millis(500));
            continue;
        };
        if let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            while !stop.load(Ordering::SeqCst) {
                line.clear();
                let read = stdin
                    .write_all(sample.as_bytes())
                    .and_then(|()| stdin.flush())
                    .and_then(|()| reader.read_line(&mut line));
                if !matches!(read, Ok(n) if n > 0) || !add_activity(&mut activity, &line) {
                    break;
                }
                thread::sleep(ACTIVITY_PERIOD);
            }
        }
        // Best effort: a session that the server ended is gone already.
        let _ = child.kill();
        let _ = child.wait();
        if !stop.load(Ordering::SeqCst) {
            activity.reconnects = activity.reconnects.saturating_add(1);
            thread::sleep(Duration::from_millis(500));
        }
    }
    activity
}

/// A session of the bootstrap superuser in `database` that runs `sql`
/// with `application_name` `app`, until [`release`].
pub fn hold(server: &Server, database: &str, app: &str, sql: &str) -> Result<Child, StressError> {
    let mut command = server.client("psql");
    command
        .env("PGAPPNAME", app)
        .args(["-X", "-q", "-d", database, "-c", sql])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
        .spawn()
        .map_err(|err| measure_err(format!("{command:?}: {err}")))
}

/// Ends the sessions with `application_name` `app` and the `holders`.
pub fn release(server: &Server, app: &str, holders: Vec<Child>) {
    // Best effort: a holder that ended already has no session.
    let _ = server.psql(
        "postgres",
        &[format!(
            "SELECT count(pg_catalog.pg_terminate_backend(pid)) FROM pg_catalog.pg_stat_activity WHERE application_name = '{app}'"
        )],
    );
    for mut holder in holders {
        let _ = holder.kill();
        let _ = holder.wait();
    }
}

/// The pg_argus children of the postmaster `pm`, by their process title,
/// in the order of [`candidates`].
pub fn argus_children(pm: u32) -> Vec<(u32, Kind)> {
    candidates(
        fs::read_to_string(format!("/proc/{pm}/task/{pm}/children"))
            .ok()
            .and_then(|text| procfs::parse_children(&text))
            .unwrap_or_default()
            .into_iter()
            .filter_map(|pid| {
                let kind = Kind::of(&procfs::read_title(pid).ok()?);
                kind.is_argus().then_some((pid, kind))
            })
            .collect(),
    )
}

/// `children` sorted by kind, then PID: the children file lists them in no
/// fixed order, and a draw from the seed must find the same children in
/// the same places.
pub fn candidates(mut children: Vec<(u32, Kind)>) -> Vec<(u32, Kind)> {
    children.sort_by_key(|(pid, kind)| (*kind, *pid));
    children
}

/// The DSM segments of PostgreSQL in `/dev/shm`: the lowest count of five
/// reads 100 ms apart, so that the segments of a collector run in progress
/// do not count.
pub fn shm_segments() -> usize {
    let count = || {
        fs::read_dir("/dev/shm").map_or(0, |dir| {
            dir.flatten()
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with("PostgreSQL.")
                })
                .count()
        })
    };
    let mut lowest = count();
    for _ in 0..4 {
        thread::sleep(Duration::from_millis(100));
        lowest = lowest.min(count());
    }
    lowest
}

/// A fault window and its recovery.
pub struct Observed<R> {
    /// What the injector returned.
    pub injected: R,
    /// The load of the fault window.
    pub window: Result<LoadResult, String>,
    /// The load of the recovery.
    pub recovery: Result<LoadResult, String>,
    /// The CPU poller, memory and longest query over both.
    pub measured: Measured,
    /// The S7 sampler over both.
    pub activity: Activity,
    /// When the fault started.
    pub start: Marks,
    /// When the fault ended.
    pub end: Marks,
}

/// Whether the window of `name` samples the longest pg_argus query: not
/// when the fault restarts every backend, which ends the sampler's session
/// and with it the measurement.
pub fn samples_longest(name: Name) -> bool {
    !name.stops_server()
}

/// `duration` in whole seconds, for `pgbench -T`.
fn seconds(duration: Duration) -> u32 {
    u32::try_from(duration.as_secs()).unwrap_or(u32::MAX)
}

/// Runs `inject` from the start of a fault window of [`INJECT`], given its
/// end, alongside the application load, then [`RECOVER`] of recovery under
/// the load, with the CPU poller, memory sampler, longest-query and S7
/// samplers over both.
pub fn observe<R: Send>(
    ctx: &Context<'_>,
    name: Name,
    inject: impl FnOnce(&Environment, Instant) -> R + Send,
) -> Result<Observed<R>, StressError> {
    observe_in(ctx, name, &ctx.fault_dir(name), inject)
}

/// [`observe`], with the files of the window and the recovery in `dir`:
/// each window of a fault with several needs a directory of its own.
pub fn observe_in<R: Send>(
    ctx: &Context<'_>,
    name: Name,
    dir: &Path,
    inject: impl FnOnce(&Environment, Instant) -> R + Send,
) -> Result<Observed<R>, StressError> {
    let env: &Environment = ctx.env;
    let server = env.server();
    let probes = Probes {
        cpu: Some(
            measure::cpu_options(server, Selector::PgArgus, false).map_err(StressError::Measure)?,
        ),
        memory: Some(Selector::PgArgus),
        longest: samples_longest(name),
        xids: false,
    };
    let rate = Some(ctx.tier.rate_tps);
    let stop = AtomicBool::new(false);
    let ((injected, window, recovery, activity, start, end), measured) =
        measure::during(server, dir, &probes, || {
            thread::scope(|scope| {
                let stop = &stop;
                let sampler = scope.spawn(|| sample_activity(server, stop));
                let start = mark(env);
                let deadline = start.at.checked_add(INJECT).unwrap_or(start.at);
                let injector = scope.spawn(move || inject(env, deadline));
                let window = stress::load_phase(
                    env,
                    ctx.tier,
                    ctx.seed,
                    &dir.join("window"),
                    seconds(INJECT),
                    rate,
                )
                .map_err(|err| err.to_string());
                let injected = injector
                    .join()
                    .map_err(|_| MeasureError(format!("{name}: the injector panicked")))?;
                let end = mark(env);
                let recovery = stress::load_phase(
                    env,
                    ctx.tier,
                    ctx.seed,
                    &dir.join("recovery"),
                    seconds(RECOVER),
                    rate,
                )
                .map_err(|err| err.to_string());
                stop.store(true, Ordering::SeqCst);
                let activity = sampler
                    .join()
                    .map_err(|_| MeasureError("the S7 sampler panicked".to_owned()))?;
                Ok((injected, window, recovery, activity, start, end))
            })
        })
        .map_err(StressError::Measure)?;
    Ok(Observed {
        injected,
        window,
        recovery,
        measured,
        activity,
        start,
        end,
    })
}

/// The recovery alone, after a fault that stopped the server: [`RECOVER`]
/// of load with the probes of [`observe`].
pub fn recover(
    ctx: &Context<'_>,
    name: Name,
) -> Result<(Result<LoadResult, String>, Measured, Activity), StressError> {
    let env: &Environment = ctx.env;
    let server = env.server();
    let dir = ctx.fault_dir(name).join("recovery");
    let probes = Probes {
        cpu: Some(
            measure::cpu_options(server, Selector::PgArgus, false).map_err(StressError::Measure)?,
        ),
        memory: Some(Selector::PgArgus),
        longest: true,
        xids: false,
    };
    let stop = AtomicBool::new(false);
    let ((recovery, activity), measured) = measure::during(server, &dir, &probes, || {
        thread::scope(|scope| {
            let stop = &stop;
            let sampler = scope.spawn(|| sample_activity(server, stop));
            let recovery = stress::load_phase(
                env,
                ctx.tier,
                ctx.seed,
                &dir.join("load"),
                seconds(RECOVER),
                Some(ctx.tier.rate_tps),
            )
            .map_err(|err| err.to_string());
            stop.store(true, Ordering::SeqCst);
            let activity = sampler
                .join()
                .map_err(|_| MeasureError("the S7 sampler panicked".to_owned()))?;
            Ok((recovery, activity))
        })
    })
    .map_err(StressError::Measure)?;
    Ok((recovery, measured, activity))
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1_u32 << 20))
}

/// The S5 condition from the memory `peaks`.
pub fn s5(peaks: Option<&Peaks>) -> Condition {
    let what = "S5: launcher private memory under 96 MiB";
    match peaks.and_then(|p| p.of(Kind::Launcher)) {
        Some(bytes) => Condition::new(
            what,
            format!("peak {}", mib(bytes)),
            bytes < LAUNCHER_MEMORY_BYTES,
        ),
        None => Condition::new(what, "no sample of the launcher", false),
    }
}

/// The collector memory condition from the memory `peaks`.
pub fn collector_memory(peaks: Option<&Peaks>) -> Condition {
    let what = "collector private memory under 64 MiB";
    match peaks.and_then(|p| p.of(Kind::Collector)) {
        Some(bytes) => Condition::new(
            what,
            format!("peak {}", mib(bytes)),
            bytes < COLLECTOR_MEMORY_BYTES,
        ),
        None => Condition::new(what, "no sample of a collector", false),
    }
}

/// The S7 condition from `activity`.
pub fn s7(activity: &Activity) -> Condition {
    Condition::new(
        format!(
            "S7: pg_argus collector sessions in pg_stat_activity run as {}, at least one seen",
            conf::ROLE
        ),
        format!(
            "{} collector rows in {} samples, {} with another role {:?}",
            activity.collectors, activity.samples, activity.others, activity.roles
        ),
        activity.collectors > 0 && activity.others == 0,
    )
}

/// The S1 condition from the server log `log`.
pub fn s1_condition(log: &str, expected: &s1::Expected) -> Condition {
    let found = s1::scan(log, expected);
    let mut measured = format!("{} lines breaking S1", found.len());
    if !expected.killed.is_empty() {
        measured.push_str(&format!(
            ", the harness's SIGKILL of {:?} and {} crash restart excluded",
            expected.killed, expected.crash_restarts
        ));
    }
    for line in found.iter().take(5) {
        measured.push_str("; ");
        measured.push_str(line);
    }
    Condition::new(
        "S1: no crash restart, signal or exit code other than 0 or 1 of a pg_argus process in the postmaster log",
        measured,
        found.is_empty(),
    )
}

/// The S2 condition from the traces written since `marks`.
pub fn s2_condition(env: &Environment, marks: &Marks) -> Result<Condition, StressError> {
    let mut trace = s2::Trace::default();
    for path in env.server().traces() {
        let from = marks
            .traces
            .iter()
            .find(|(p, _)| p == path)
            .map_or(0, |(_, size)| *size);
        trace.add(&tail(path, from)?);
    }
    let mut measured = format!(
        "{} clone calls, {} with CLONE_THREAD",
        trace.clones,
        trace.threads.len()
    );
    for line in trace.threads.iter().take(3) {
        measured.push_str("; ");
        measured.push_str(line);
    }
    Ok(Condition::new(
        "S2: under strace -f -e trace=clone,clone3, no clone call with CLONE_THREAD (and at least one clone call traced)",
        measured,
        trace.clones > 0 && trace.threads.is_empty(),
    ))
}

/// The exports that the delivery of `name` checks: those whose time is in
/// the range, and the range in words.
pub type Checked = Option<((u64, u64), String)>;

/// The exports that the delivery checks, for a fault window that starts at
/// `start_ns` on the wall clock, and with `first_accepted` the time of the
/// first accepted export after the window: see [`super`]; `cuts` when the
/// fault cuts delivery by design. None when a fault that cuts delivery is
/// followed by no accepted export.
pub fn checked(cuts: bool, start_ns: u64, first_accepted: impl FnOnce() -> Option<u64>) -> Checked {
    if !cuts {
        return Some((
            (start_ns, u64::MAX),
            "the exports of the fault window and its recovery".to_owned(),
        ));
    }
    let first = first_accepted()?;
    Some((
        (first.saturating_add(1), u64::MAX),
        format!(
            "the exports after the first accepted export that follows the fault window ({first})"
        ),
    ))
}

/// The delivery condition: the per-export rule of the comparison over the
/// exports of `checked`, and the receiver's counts from `before` to
/// `after`, with `late` the late points over the same time.
pub fn delivery(
    counts: &[Count],
    checked: &Checked,
    before: &Stats,
    after: &Stats,
    late: u64,
) -> Condition {
    let what = "delivery: each export's series equal its argus_self_series, no dropped point, no counter decrease, schema error, vanished series or late point";
    let Some((range, words)) = checked else {
        return Condition::new(
            what,
            "no accepted export after the fault window".to_owned(),
            false,
        );
    };
    let delta = Stats {
        decreases: after.decreases.saturating_sub(before.decreases),
        vanished: after.vanished.saturating_sub(before.vanished),
        schema_errors: after.schema_errors.saturating_sub(before.schema_errors),
        ..Stats::default()
    };
    let delivered = compare::delivery(counts, &[*range], &delta, late);
    let mut measured = format!(
        "over {words}: {} exports, {} failed, {} short while entries were stopped; {} points of series that should be gone, {late} late points",
        delivered.checked,
        delivered.failed.len(),
        delivered.excused.len(),
        delta.vanished
    );
    for line in delivered.failed.iter().chain(&delivered.excused).take(5) {
        measured.push_str("; ");
        measured.push_str(line);
    }
    Condition::new(what, measured, delivered.verdict.result == Outcome::Pass)
}

/// A load's result, or why it did not run.
pub type LoadOutcome = Result<LoadResult, String>;

/// A fault window: where it started, and when it ended.
#[derive(Clone, Copy, Debug)]
pub struct Window<'a> {
    /// The marks at its start.
    pub start: &'a Marks,
    /// Its end.
    pub end: Instant,
}

/// The loads that the TPS rule of a fault reads.
#[derive(Clone, Copy, Debug)]
pub enum Loads<'a> {
    /// A fault that keeps the server: the loads of the fault window and of
    /// the recovery.
    Fault(&'a LoadOutcome, &'a LoadOutcome),
    /// A fault that stops the server or restarts every backend: the load of
    /// the recovery, which runs after the server is back.
    Recovery(&'a LoadOutcome),
}

/// The TPS rule of section 13.5 for `loads`: [`super::tps_rule`] for a
/// fault that keeps the server; for one that stops it, no transaction of the
/// recovery fails.
pub fn load_rule(reference: u64, loads: Loads<'_>) -> Condition {
    match loads {
        Loads::Fault(window, recovery) => super::tps_rule(reference, window, recovery),
        Loads::Recovery(recovery) => {
            let what = "no application transaction fails in the recovery, after the server is back (the fault itself stops the server or restarts every backend)";
            match recovery {
                Ok(load) => Condition::new(
                    what,
                    format!(
                        "{} transactions, {} failed in the recovery",
                        load.transactions, load.failed
                    ),
                    load.failed == 0,
                ),
                Err(err) => Condition::new(what, format!("load: {err}"), false),
            }
        }
    }
}

/// The checks that every fault shares (see [`super`]), over the time from
/// the start of `window` to now.
pub fn common(
    ctx: &Context<'_>,
    name: Name,
    window: Window<'_>,
    memory: Option<&Peaks>,
    activity: &Activity,
    loads: Loads<'_>,
    expected: &s1::Expected,
) -> Result<Vec<Condition>, StressError> {
    let observed = Shared {
        window,
        memory,
        activity,
        loads,
    };
    common_cutting(ctx, name, &observed, expected, name.cuts_delivery())
}

/// What [`common`] checks of a fault window.
#[derive(Clone, Copy, Debug)]
pub struct Shared<'a> {
    /// The window.
    pub window: Window<'a>,
    /// The memory peaks over it and its recovery.
    pub memory: Option<&'a Peaks>,
    /// The S7 sampler over the same time.
    pub activity: &'a Activity,
    /// The loads of the TPS rule.
    pub loads: Loads<'a>,
}

/// [`common`], with delivery checked as for a fault that cuts it when
/// `cuts`: a case of a fault can keep delivery where the others cut it.
pub fn common_cutting(
    ctx: &Context<'_>,
    name: Name,
    observed: &Shared<'_>,
    expected: &s1::Expected,
    cuts: bool,
) -> Result<Vec<Condition>, StressError> {
    let Shared {
        window,
        memory,
        activity,
        loads,
    } = *observed;
    let env: &Environment = ctx.env;
    let start = window.start;
    let log = log_since(env, start)?;
    // A receiver that always answers 200 causes no late retry; a fault that
    // cuts delivery does.
    let late = if cuts {
        0
    } else {
        env.late_points().saturating_sub(start.late)
    };
    let mut conditions = vec![
        s1_condition(&log, expected),
        s2_condition(env, start)?,
        s5(memory),
        s7(activity),
        delivery(
            &env.delivery_counts(),
            &checked(cuts, start.wall_ns, || {
                env.with_history(|h| h.accepted_export_after(window.end))
            }),
            &start.stats,
            &env.receiver().stats(),
            late,
        ),
        load_rule(ctx.reference, loads),
    ];
    if name.stops_server() != matches!(loads, Loads::Recovery(_)) {
        conditions.push(Condition::new(
            "the TPS rule fits the fault",
            format!("{name}: stops the server {}", name.stops_server()),
            false,
        ));
    }
    Ok(conditions)
}

/// The conditions of the observed fault `observed` that every fault
/// shares.
pub fn common_of<R>(
    ctx: &Context<'_>,
    name: Name,
    observed: &Observed<R>,
    expected: &s1::Expected,
) -> Result<Vec<Condition>, StressError> {
    common_of_cutting(ctx, name, observed, expected, name.cuts_delivery())
}

/// [`common_of`], with delivery checked as for a fault that cuts it when
/// `cuts`.
pub fn common_of_cutting<R>(
    ctx: &Context<'_>,
    name: Name,
    observed: &Observed<R>,
    expected: &s1::Expected,
    cuts: bool,
) -> Result<Vec<Condition>, StressError> {
    let loads = if name.stops_server() {
        Loads::Recovery(&observed.recovery)
    } else {
        Loads::Fault(&observed.window, &observed.recovery)
    };
    let shared = Shared {
        window: Window {
            start: &observed.start,
            end: observed.end.at,
        },
        memory: observed.measured.memory.as_ref(),
        activity: &observed.activity,
        loads,
    };
    common_cutting(ctx, name, &shared, expected, cuts)
}

/// The report's entry for `name` with `conditions`.
pub fn fault(name: Name, conditions: &[Condition]) -> Fault {
    let pass = !conditions.is_empty() && conditions.iter().all(|c| c.pass);
    Fault {
        name: name.as_str().to_owned(),
        pass_conditions: conditions.iter().map(ToString::to_string).collect(),
        result: if pass { Outcome::Pass } else { Outcome::Fail },
    }
}

/// The PostgreSQL major of the running server.
fn major(env: &Environment) -> Result<u32, StressError> {
    let out = env
        .server()
        .psql("postgres", &["SHOW server_version_num"])
        .map_err(server_err)?;
    out.trim()
        .parse::<u32>()
        .map(|number| number / 10_000)
        .map_err(|_| measure_err(format!("server_version_num: {out:?}")))
}

/// Starts the server with pg_argus under strace and the empty query file
/// of the faults, after a stop if it runs.
fn start_traced(env: &mut Environment, dir: &Path) -> Result<(), StressError> {
    if env.arm().is_some() {
        env.stop().map_err(StressError::Env)?;
    }
    env.set_trace(Some(dir.to_owned()));
    env.set_controls(Some(
        "# The queries of the faults, written by each fault.\n",
    ))
    .map_err(StressError::Env)?;
    env.start(Arm::With).map_err(StressError::Env)
}

/// Runs `faults` in `env`, which runs in any arm or none: starts it with
/// pg_argus under strace, warms up, records the reference window, then
/// injects each fault. Returns each fault's entry; stops nothing.
pub fn run(
    env: &mut Environment,
    tier: &Tier,
    tier_name: TierName,
    seed: u64,
    dir: &Path,
    faults: &[Name],
) -> Result<Vec<Fault>, StressError> {
    if faults.is_empty() {
        return Ok(Vec::new());
    }
    fs::create_dir_all(dir).map_err(|err| measure_err(format!("{}: {err}", dir.display())))?;
    start_traced(env, dir)?;
    env.enable_history();
    let rate = Some(tier.rate_tps);
    println!(
        "faults: warm-up {} s with pg_argus under strace",
        tier.warm_up_s
    );
    stress::load_phase(env, tier, seed, &dir.join("warm-up"), tier.warm_up_s, rate)?;
    let reference = stress::load_phase(
        env,
        tier,
        seed,
        &dir.join("reference"),
        seconds(INJECT),
        rate,
    )?;
    println!(
        "faults: reference window {} s, same seed: {} transactions, {} failed",
        INJECT.as_secs(),
        reference.transactions,
        reference.failed
    );
    let major = major(env)?;
    let mut ctx = Context {
        env,
        tier,
        tier_name,
        seed,
        dir: dir.to_owned(),
        reference: reference.transactions,
        major,
    };
    let mut results = Vec::new();
    for name in faults {
        if crate::interrupt::requested() {
            return Err(StressError::Interrupted);
        }
        println!("== fault {name}");
        let conditions = match one(&mut ctx, *name) {
            Ok(conditions) => conditions,
            Err(err) => vec![Condition::new(
                "the fault ran",
                format!("error: {err}"),
                false,
            )],
        };
        for condition in &conditions {
            println!("fault {name}: {condition}");
        }
        results.push(fault(*name, &conditions));
        // A fault that left the server stopped: the next one needs it.
        if ctx.env.arm().is_none() {
            start_traced(ctx.env, dir)?;
        }
    }
    Ok(results)
}

/// Injects `name` and returns its conditions.
fn one(ctx: &mut Context<'_>, name: Name) -> Result<Vec<Condition>, StressError> {
    match name {
        Name::Endpoint => super::endpoint::run(ctx),
        Name::Delay => super::delay::run(ctx),
        Name::Dns => super::dns::run(ctx),
        Name::Sigterm => super::sigterm::run(ctx),
        Name::Sigkill => super::sigkill::run(ctx),
        Name::Stop => super::stop::run(ctx),
        Name::NoSlots => super::no_slots::run(ctx),
        Name::Churn => super::churn::run(ctx),
        Name::Lock => super::lock::run(ctx),
        Name::HostileQueries => super::hostile::run(ctx),
        Name::QueryFileSwap => super::swap::run(ctx),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measure::memory::Peak;

    #[test]
    fn s5_s7_from_samples() {
        let peaks = |bytes| Peaks {
            processes: vec![Peak {
                pid: 1,
                kind: Kind::Launcher,
                bytes,
                samples: 3,
            }],
        };
        assert!(s5(Some(&peaks((96 << 20) - 1))).pass);
        assert!(!s5(Some(&peaks(96 << 20))).pass);
        assert!(!s5(None).pass);

        let mut activity = Activity::default();
        assert!(add_activity(&mut activity, "0|0|\n"));
        assert!(!s7(&activity).pass, "no collector seen");
        assert!(add_activity(&mut activity, "2|0|\n"));
        assert!(s7(&activity).pass);
        assert!(add_activity(&mut activity, "1|1|postgres\n"));
        assert!(!add_activity(&mut activity, "ERROR: x\n"));
        assert_eq!(activity.samples, 3);
        assert_eq!(activity.roles, ["postgres"]);
        assert!(!s7(&activity).pass);
    }

    #[test]
    fn recovery_rule_after_a_stop() {
        let load = |failed| -> LoadOutcome {
            Ok(LoadResult {
                transactions: 12_000,
                failed,
                aborted_clients: 0,
                seconds: 120,
                tps: 100.0,
                p99_latency_s: None,
            })
        };
        // A fault that stops the server: its recovery, after the server is
        // back, has no failed transaction.
        assert!(load_rule(6000, Loads::Recovery(&load(0))).pass);
        let failed = load_rule(6000, Loads::Recovery(&load(1)));
        assert!(!failed.pass, "{failed:?}");
        assert!(!load_rule(6000, Loads::Recovery(&Err("pgbench".to_owned()))).pass);
        // Any other fault: the whole TPS rule.
        assert!(load_rule(6000, Loads::Fault(&load(0), &load(0))).pass);
        assert!(!load_rule(6000, Loads::Fault(&load(0), &load(1))).pass);
    }

    #[test]
    fn candidates_in_a_fixed_order() {
        let listed = vec![
            (40, Kind::Collector),
            (12, Kind::Exporter),
            (30, Kind::Launcher),
            (21, Kind::Collector),
        ];
        assert_eq!(
            candidates(listed),
            [
                (30, Kind::Launcher),
                (21, Kind::Collector),
                (40, Kind::Collector),
                (12, Kind::Exporter),
            ]
        );
    }

    #[test]
    fn no_session_sampler_across_a_crash_restart() {
        assert!(!samples_longest(Name::Sigkill));
        assert!(!samples_longest(Name::Stop));
        assert!(samples_longest(Name::Churn));
        assert!(samples_longest(Name::Lock));
    }

    #[test]
    fn delivery_over_the_fault() {
        let count = |time_ns, received, expected| Count {
            time_ns,
            received,
            expected: Some(expected),
            ..Count::default()
        };
        let counts = [count(10, 3, 3.0), count(20, 2, 3.0), count(30, 3, 3.0)];
        let before = Stats {
            decreases: 1,
            ..Stats::default()
        };
        // Lock: the window and the recovery, from the fault's start.
        let window = checked(Name::Lock.cuts_delivery(), 15, || None);
        let condition = delivery(&counts, &window, &before, &before, 0);
        assert!(!condition.pass, "{condition:?}");
        assert!(
            condition.measured.starts_with(
                "over the exports of the fault window and its recovery: 2 exports, 1 failed"
            ),
            "{condition:?}"
        );
        assert!(
            delivery(
                &counts,
                &checked(Name::Lock.cuts_delivery(), 25, || None),
                &before,
                &before,
                0
            )
            .pass
        );
        // Endpoint: after the first accepted export that follows the window,
        // export 20; export 20 itself is not checked.
        let after = checked(Name::Endpoint.cuts_delivery(), 0, || Some(20));
        assert_eq!(
            after.as_ref().map(|(range, _)| *range),
            Some((21, u64::MAX))
        );
        let condition = delivery(&counts, &after, &before, &before, 0);
        assert!(condition.pass, "{condition:?}");
        assert!(
            condition
                .measured
                .contains("first accepted export that follows the fault window (20)")
        );
        // No accepted export after the window.
        assert!(
            !delivery(
                &counts,
                &checked(Name::Sigterm.cuts_delivery(), 0, || None),
                &before,
                &before,
                0
            )
            .pass
        );
        // A counter decrease during the fault.
        let decreased = Stats {
            decreases: 2,
            ..Stats::default()
        };
        assert!(!delivery(&counts, &after, &before, &decreased, 0).pass);
        // A late point, for a fault that keeps delivery.
        assert!(!delivery(&counts, &window, &before, &before, 1).pass);
        // No export in the range.
        assert!(
            !delivery(
                &counts,
                &checked(Name::Lock.cuts_delivery(), 31, || None),
                &before,
                &before,
                0
            )
            .pass
        );
        for name in Name::ALL {
            assert_eq!(
                name.cuts_delivery(),
                matches!(
                    name,
                    Name::Endpoint
                        | Name::Delay
                        | Name::Dns
                        | Name::Sigterm
                        | Name::Sigkill
                        | Name::Stop
                ),
                "{name}"
            );
        }
    }
}
