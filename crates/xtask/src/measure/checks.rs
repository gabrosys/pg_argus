//! The checks of the measurements against a server, `cargo xtask stress
//! --tier xs --data-dir DIR --check NAME,...`. Each prints what it measured
//! and whether it passed; the run fails when one fails.
//!
//! Every check runs the server with pg_argus, after the tier's warm-up from
//! its start. The positive controls add a second query file, which no
//! comparison run has.

use std::fmt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use argus_core::clock::Mono;
use argus_core::plan::next_tick;

use super::cpu::{self, Polled};
use super::procfs::{self, Kind, Selector};
use super::{MeasureError, Measured, Probes, during, memory, ticks};
use crate::env::Environment;
use crate::load::LoadResult;
use crate::report::Arm;
use crate::stress;
use crate::tier::Tier;

/// A check of a measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Check {
    /// Peak private memory of the launcher and the collectors; a control
    /// backend that holds 64 MiB.
    #[value(name = "memory_peak")]
    MemoryPeak,
    /// The CPU poller's period, and a control backend that burns 1 s of CPU.
    #[value(name = "cpu_schedstat")]
    CpuSchedstat,
    /// The children file finds every collector that a full `/proc` scan does.
    #[value(name = "children_discovery")]
    ChildrenDiscovery,
    /// The error of the CPU figures in an idle window.
    #[value(name = "cpu_calibration")]
    CpuCalibration,
    /// Every collector maps to a database and has a start delay.
    #[value(name = "start_delay")]
    StartDelay,
    /// Transaction IDs: 0 idle and under load, at least one per run of a
    /// control query that assigns one.
    #[value(name = "xid_count")]
    XidCount,
    /// The longest query, with a control that sleeps 2 s.
    #[value(name = "longest_query")]
    LongestQuery,
    /// Figures from the self-metrics at the receiver.
    #[value(name = "self_metrics")]
    SelfMetrics,
    /// A long window of the load, printing each series with a gap and what
    /// the self-metrics and the server log say about runs and exports.
    #[value(name = "delivery")]
    Delivery,
}

impl Check {
    fn name(self) -> &'static str {
        match self {
            Self::MemoryPeak => "memory_peak",
            Self::CpuSchedstat => "cpu_schedstat",
            Self::ChildrenDiscovery => "children_discovery",
            Self::CpuCalibration => "cpu_calibration",
            Self::StartDelay => "start_delay",
            Self::XidCount => "xid_count",
            Self::LongestQuery => "longest_query",
            Self::SelfMetrics => "self_metrics",
            Self::Delivery => "delivery",
        }
    }
}

impl fmt::Display for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The query files of the positive controls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Controls {
    None,
    /// `txid_current()` in each run.
    Xid,
    /// A query of 2 s.
    Sleep,
}

/// The query of the XID control.
const XID_CONTROL: &str = "xid_control";

impl Controls {
    fn text(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Xid => Some(
                "xid_control:\n  query: \"SELECT pg_catalog.txid_current()::float8 AS x\"\n  metrics:\n    - x:\n        usage: \"GAUGE\"\n        description: \"Assigns a transaction ID in each run\"\n",
            ),
            Self::Sleep => Some(
                "sleep_control:\n  query: \"SELECT 1::float8 AS v FROM pg_catalog.pg_sleep(2)\"\n  metrics:\n    - v:\n        usage: \"GAUGE\"\n        description: \"Runs for 2 s\"\n",
            ),
        }
    }
}

/// The database of the controls: `pg_argus.default_database`.
const CONTROL_DATABASE: &str = "postgres";

/// The bytes that the memory control holds: 64 MiB.
const MEMORY_CONTROL_BYTES: u64 = 64 << 20;

/// The length of the delivery check's window: 20 export intervals of tier
/// XS.
const DELIVERY_WINDOW_S: u32 = 600;

/// The least age of the sleep control: 2 s less one sample period.
const SLEEP_CONTROL_FLOOR_S: f64 = 2.0 - super::longest::PERIOD_S;

struct Context<'a> {
    env: &'a mut Environment,
    tier: &'a Tier,
    seed: u64,
    dir: PathBuf,
    controls: Option<Controls>,
    runs: u32,
    calibration_s: Option<f64>,
}

fn env_err(err: impl fmt::Display) -> MeasureError {
    MeasureError(err.to_string())
}

impl Context<'_> {
    /// Runs the server with pg_argus and `controls`, restarted if needed,
    /// and waits for the tier's warm-up since its start.
    fn ready(&mut self, controls: Controls) -> Result<(), MeasureError> {
        if self.env.arm() != Some(Arm::With) || self.controls != Some(controls) {
            if self.env.arm().is_some() {
                self.env.stop().map_err(env_err)?;
            }
            self.env.set_controls(controls.text()).map_err(env_err)?;
            self.env.start(Arm::With).map_err(env_err)?;
            self.controls = Some(controls);
        }
        let started = self.env.started().unwrap_or_else(Instant::now);
        let warm_up = Duration::from_secs(u64::from(self.tier.warm_up_s));
        let left = warm_up.saturating_sub(started.elapsed());
        if !left.is_zero() {
            println!("warm-up: {} s", left.as_secs());
            thread::sleep(left);
        }
        Ok(())
    }

    fn run_dir(&mut self, name: &str) -> PathBuf {
        self.runs = self.runs.saturating_add(1);
        self.dir.join(format!("{name}-{}", self.runs))
    }

    fn window(&self) -> u32 {
        self.tier.pair_length_s
    }

    fn cpu_options(
        &self,
        selector: Selector,
        full_scan: bool,
    ) -> Result<cpu::Options, MeasureError> {
        super::cpu_options(self.env.server(), selector, full_scan)
    }

    /// The tier's load for one window, with `probes`.
    fn load(
        &mut self,
        name: &str,
        probes: &Probes,
    ) -> Result<(LoadResult, Measured), MeasureError> {
        let dir = self.run_dir(name);
        let seconds = self.window();
        let (env, tier, seed) = (&*self.env, self.tier, self.seed);
        during(env.server(), &dir, probes, || {
            stress::load_phase(
                env,
                tier,
                seed,
                &dir.join("load"),
                seconds,
                Some(tier.rate_tps),
            )
            .map_err(env_err)
        })
    }

    /// `seconds` without application load, with `probes`.
    fn idle(
        &mut self,
        name: &str,
        seconds: u32,
        probes: &Probes,
    ) -> Result<Measured, MeasureError> {
        let dir = self.run_dir(name);
        let (_, measured) = during(self.env.server(), &dir, probes, || {
            thread::sleep(Duration::from_secs(u64::from(seconds)));
            Ok(())
        })?;
        Ok(measured)
    }

    /// The calibration error in an idle window, measured once per run.
    fn calibration(&mut self) -> Result<(f64, bool), MeasureError> {
        if let Some(error) = self.calibration_s {
            println!("cpu_calibration: error {:.4} s (measured before)", error);
            return Ok((error, true));
        }
        self.ready(Controls::None)?;
        let seconds = self.window();
        let dir = self.run_dir("cpu-calibration");
        let calibration = super::calibrate(self.env.server(), seconds, &dir)?;
        let error = calibration.error_s;
        let reaped = calibration.reaped;
        print_poller(&calibration.polled);
        println!(
            "cpu_calibration: idle {seconds} s, {reaped} pg_argus processes reaped: schedstat {:.4} s, postmaster cutime+cstime {} ticks = {:.4} s, error {error:.4} s",
            calibration.polled_s, calibration.ticks, calibration.reference_s
        );
        self.calibration_s = Some(error);
        Ok((error, reaped > 0))
    }
}

fn polled(measured: &Measured) -> Result<&Polled, MeasureError> {
    measured
        .cpu
        .as_ref()
        .ok_or_else(|| MeasureError("no CPU poll".to_owned()))
}

fn print_poller(polled: &Polled) {
    let window = polled.window().as_secs_f64();
    println!(
        "poller: {} polls in {window:.1} s, mean period {:.3} ms, own CPU {}",
        polled.polls,
        polled.period().as_secs_f64() * 1e3,
        polled.poller_ns.map_or_else(
            || "unknown".to_owned(),
            |ns| format!(
                "{:.3} s ({:.2} % of a core)",
                ns as f64 / 1e9,
                ns as f64 / 1e7 / window.max(1e-9)
            )
        )
    );
}

fn mib(bytes: Option<u64>) -> String {
    bytes.map_or_else(
        || "none".to_owned(),
        |b| format!("{:.1} MiB", b as f64 / f64::from(1 << 20)),
    )
}

fn verdict(check: Check, pass: bool) -> bool {
    println!("{check}: {}", if pass { "PASS" } else { "FAIL" });
    pass
}

/// Runs `checks` in `env`, started without pg_argus as `Environment::build`
/// leaves it, for `tier` with `seed`, the files in `data_dir`; stops the
/// server.
pub fn run(
    env: &mut Environment,
    tier: &Tier,
    seed: u64,
    data_dir: &Path,
    checks: &[Check],
) -> Result<(), MeasureError> {
    let mut context = Context {
        env,
        tier,
        seed,
        dir: data_dir.join("stress").join("checks"),
        controls: None,
        runs: 0,
        calibration_s: None,
    };
    let mut failed = Vec::new();
    for check in checks {
        println!("== {check}");
        let pass = match check {
            Check::MemoryPeak => memory_peak(&mut context),
            Check::CpuSchedstat => cpu_schedstat(&mut context),
            Check::ChildrenDiscovery => children_discovery(&mut context),
            Check::CpuCalibration => context.calibration().map(|(_, any)| any),
            Check::StartDelay => start_delay(&mut context),
            Check::XidCount => xid_count(&mut context),
            Check::LongestQuery => longest_query(&mut context),
            Check::SelfMetrics => self_metrics(&mut context),
            Check::Delivery => delivery(&mut context),
        };
        match pass {
            Ok(pass) => {
                if !verdict(*check, pass) {
                    failed.push(check.name());
                }
            }
            Err(err) => {
                println!("{check}: ERROR {err}");
                failed.push(check.name());
            }
        }
    }
    let stopped = context.env.stop().map_err(env_err);
    if !failed.is_empty() {
        return Err(MeasureError(format!("failed: {}", failed.join(", "))));
    }
    stopped
}

/// A `psql` session of the bootstrap superuser in `postgres` running
/// `statements`; its output.
fn psql(env: &Environment, statements: &[&str]) -> Result<String, MeasureError> {
    env.server()
        .psql(CONTROL_DATABASE, statements)
        .map_err(MeasureError)
}

fn memory_peak(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    // The default queries only: a collector lives some tens of
    // milliseconds, which the samples every 10 ms catch.
    c.ready(Controls::None)?;
    let (_, measured) = c.load(
        "memory",
        &Probes {
            memory: Some(Selector::PgArgus),
            ..Probes::default()
        },
    )?;
    let peaks = measured.memory.unwrap_or_default();
    println!(
        "memory: XS load {} s without control queries, sampled every {} s, collectors every {} ms: launcher peak {} ({} samples), collector peak {} ({} samples of {} collectors), exporters peak {}",
        c.window(),
        memory::PERIOD.as_secs(),
        memory::COLLECTOR_PERIOD.as_millis(),
        mib(peaks.of(Kind::Launcher)),
        peaks.samples(Kind::Launcher),
        mib(peaks.of(Kind::Collector)),
        peaks.samples(Kind::Collector),
        peaks
            .processes
            .iter()
            .filter(|p| p.kind == Kind::Collector)
            .count(),
        mib(peaks.of(Kind::Exporter)),
    );
    // The control: a backend that holds a 64 MiB value while it sleeps 3 s.
    // `random()` keeps the planner from folding the value into a constant.
    let dir = c.run_dir("memory-control");
    let (out, control) = during(
        c.env.server(),
        &dir,
        &Probes {
            memory: Some(Selector::All),
            ..Probes::default()
        },
        || {
            psql(
                c.env,
                &[
                    "SELECT pg_catalog.pg_backend_pid()",
                    "SELECT pg_catalog.length(pg_catalog.repeat('x', 67108864 + (pg_catalog.random() * 0)::int)), pg_catalog.pg_sleep(3)",
                ],
            )
        },
    )?;
    let pid: u32 = out
        .lines()
        .next()
        .and_then(|line| line.trim().parse().ok())
        .ok_or_else(|| MeasureError(format!("memory control: {out:?}")))?;
    let control_peak = control.memory.unwrap_or_default().of_pid(pid);
    println!(
        "memory control: backend {pid} holding 64 MiB: peak {} (floor {})",
        mib(control_peak),
        mib(Some(MEMORY_CONTROL_BYTES))
    );
    Ok(peaks.of(Kind::Launcher).is_some()
        && peaks.of(Kind::Collector).is_some()
        && control_peak.is_some_and(|peak| peak >= MEMORY_CONTROL_BYTES))
}

fn cpu_schedstat(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    let (error, _) = c.calibration()?;
    c.ready(Controls::None)?;
    let options = c.cpu_options(Selector::All, false)?;
    let dir = c.run_dir("cpu-control");
    // The control: a backend that loops for 1 s, then reads its own
    // schedstat, then ends.
    let (out, measured) = during(
        c.env.server(),
        &dir,
        &Probes {
            cpu: Some(options),
            ..Probes::default()
        },
        || {
            thread::sleep(Duration::from_millis(50));
            let out = psql(
                c.env,
                &[
                    "SELECT pg_catalog.pg_backend_pid()",
                    "DO $$DECLARE t timestamptz := pg_catalog.clock_timestamp(); BEGIN WHILE pg_catalog.clock_timestamp() < t + interval '1 s' LOOP END LOOP; END$$",
                    "SELECT pg_catalog.pg_read_file('/proc/self/schedstat')",
                ],
            )?;
            // The poller sees the exit.
            thread::sleep(Duration::from_millis(100));
            Ok(out)
        },
    )?;
    let mut lines = out.lines();
    let pid: Option<u32> = lines.next().and_then(|line| line.trim().parse().ok());
    let true_ns = lines.find_map(procfs::parse_schedstat);
    let (Some(pid), Some(true_ns)) = (pid, true_ns) else {
        return Err(MeasureError(format!("cpu control: {out:?}")));
    };
    let polled = polled(&measured)?;
    print_poller(polled);
    let record = polled
        .record(pid)
        .ok_or_else(|| MeasureError(format!("cpu control: backend {pid} not polled")))?;
    let measured_s = record.lifetime_ns(polled.half_period_ns()) as f64 / 1e9;
    let true_s = true_ns as f64 / 1e9;
    let difference = (measured_s - true_s).abs();
    println!(
        "cpu control: backend {pid}, {} samples, exited {}: poller {measured_s:.4} s, own final schedstat {true_s:.4} s, difference {difference:.4} s (calibration error {error:.4} s); against 1 s: {:.4} s",
        record.samples,
        record.exited.is_some(),
        (measured_s - 1.0).abs()
    );
    let period_ms = polled.period().as_secs_f64() * 1e3;
    Ok((1.0..=2.0).contains(&period_ms) && record.exited.is_some() && difference <= error)
}

fn children_discovery(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::None)?;
    let options = c.cpu_options(Selector::PgArgus, true)?;
    let (_, measured) = c.load(
        "children",
        &Probes {
            cpu: Some(options),
            ..Probes::default()
        },
    )?;
    let polled = polled(&measured)?;
    print_poller(polled);
    let children = polled.collectors();
    let scanned = polled.scanned_collectors.clone().unwrap_or_default();
    let missed: Vec<_> = scanned.difference(&children).collect();
    println!(
        "children_discovery: XS load {} s: children file {} collectors, full /proc scan {} collectors, scan-only {missed:?}",
        c.window(),
        children.len(),
        scanned.len()
    );
    Ok(!scanned.is_empty() && missed.is_empty() && children.len() == scanned.len())
}

fn start_delay(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::None)?;
    let options = c.cpu_options(Selector::PgArgus, false)?;
    let (_, measured) = c.load(
        "start-delay",
        &Probes {
            cpu: Some(options),
            ..Probes::default()
        },
    )?;
    let polled = polled(&measured)?;
    print_poller(polled);
    let names = ticks::databases(&psql(
        c.env,
        &["SELECT oid, datname FROM pg_catalog.pg_database"],
    )?)
    .ok_or_else(|| MeasureError("pg_database: unreadable".to_owned()))?;
    let offset = procfs::boot_minus_mono_ns()
        .ok_or_else(|| MeasureError("CLOCK_BOOTTIME: unavailable".to_owned()))?;
    let per_second = procfs::ticks_per_second();
    let interval = Duration::from_secs(u64::from(c.tier.interval_s));
    let collectors: Vec<&cpu::Record> = polled
        .records
        .iter()
        .filter(|r| r.kind == Kind::Collector)
        .collect();
    let result = ticks::collector_delays(polled, &names, interval, offset, per_second);
    for (pid, start_ticks) in &result.unmapped {
        println!("collector {pid} ({start_ticks}): no database");
    }
    let found = result.found;
    let delays = result.delays_s;
    let outside = found.saturating_sub(delays.len());
    let mut sorted = delays.clone();
    let p99 = super::p99(&mut sorted);
    let mut lifetimes: Vec<f64> = collectors
        .iter()
        .filter_map(|r| {
            r.exited
                .map(|at| at.saturating_since(r.first_seen).as_secs_f64())
        })
        .collect();
    let lifetime_p99 = super::p99(&mut lifetimes);
    println!(
        "collectors seen to exit: {}, time from first sight to exit: min {} p99 {} max {}",
        lifetimes.len(),
        fmt_s(lifetimes.first().copied()),
        fmt_s(lifetime_p99),
        fmt_s(lifetimes.last().copied()),
    );
    println!(
        "start_delay: XS load {} s: {} collectors seen, {found} found a database by /proc/<pid>/fd, {} with a delay, {outside} first runs or without a start; boottime - monotonic {offset} ns, {per_second} ticks/s; delay min {} p99 {} max {}",
        c.window(),
        collectors.len(),
        delays.len(),
        fmt_s(sorted.first().copied()),
        fmt_s(p99),
        fmt_s(sorted.last().copied()),
    );
    Ok(!collectors.is_empty() && found == collectors.len() && delays.len() == collectors.len())
}

fn fmt_s(value: Option<f64>) -> String {
    value.map_or_else(|| "none".to_owned(), |s| format!("{:.3} s", s))
}

fn xid_count(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::None)?;
    let probes = Probes {
        xids: true,
        ..Probes::default()
    };
    let window = c.window();
    let idle = c.idle("xid-idle", window, &probes)?.xids(None);
    println!("xid_count: idle {window} s with pg_argus: {idle:?} transaction IDs");
    let (load, measured) = c.load("xid-load", &probes)?;
    let loaded = measured.xids(Some(&load));
    println!(
        "xid_count: XS load {window} s: xmax {:?}, {} transactions and {} failed: {loaded:?} transaction IDs of pg_argus",
        measured.xmax, load.transactions, load.failed
    );

    // The control, in a window of two intervals that starts halfway between
    // two ticks of its database, so that each run is well inside it.
    c.ready(Controls::Xid)?;
    let interval = Duration::from_secs(u64::from(c.tier.interval_s));
    let half = interval.checked_div(2).unwrap_or_default();
    let now = Mono::now();
    let begin = next_tick(CONTROL_DATABASE, interval, now).saturating_add(half);
    let mut wait = begin.saturating_since(now);
    if wait > interval {
        wait = wait.saturating_sub(interval);
    }
    thread::sleep(wait);
    let seconds = c.tier.interval_s.saturating_mul(2);
    c.env.reset_self_metrics();
    let started = Mono::now();
    let control = c.idle("xid-control", seconds, &probes)?.xids(None);
    let ended = Mono::now();
    let mut runs = 0_u32;
    let mut tick = next_tick(CONTROL_DATABASE, interval, started);
    while tick <= ended {
        runs = runs.saturating_add(1);
        tick = next_tick(CONTROL_DATABASE, interval, tick);
    }
    // The self-metrics of the last run arrive with the next export.
    thread::sleep(c.env.export_interval());
    let (_, ok_runs) = c.env.self_metrics(XID_CONTROL);
    println!(
        "xid_count: control txid_current() in {CONTROL_DATABASE}, {seconds} s: {runs} ticks in the window, {ok_runs} ok runs reported since, {control:?} transaction IDs"
    );
    Ok(idle == Some(0)
        && loaded == Some(0)
        && runs >= 1
        && control.is_some_and(|ids| ids >= i128::from(runs)))
}

fn longest_query(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::Sleep)?;
    let window = c.window();
    let measured = c.idle(
        "longest",
        window,
        &Probes {
            longest: true,
            ..Probes::default()
        },
    )?;
    let sampled = measured.longest.unwrap_or_default();
    let longest = sampled.longest;
    println!(
        "longest_query: {window} s with the pg_sleep(2) control, {} samples of pg_stat_activity at a fixed rate of {} s, {} overruns: longest {} (floor {SLEEP_CONTROL_FLOOR_S:.1} s)",
        sampled.samples,
        super::longest::PERIOD_S,
        sampled.overruns,
        fmt_s(longest)
    );
    Ok(longest.is_some_and(|age| age >= SLEEP_CONTROL_FLOOR_S))
}

fn self_metrics(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::None)?;
    c.env.reset_self_metrics();
    let (load, _) = c.load("self-metrics", &Probes::default())?;
    let (figures, _) = c.env.self_metrics("");
    println!(
        "self_metrics: XS load {} s ({:.1} TPS): {} exports, {} points of argus_self_query_last_duration_seconds, p99 {}, skips {}, snapshot send {}",
        c.window(),
        load.tps,
        figures.exports,
        figures.durations,
        fmt_s(figures.run_p99_s),
        figures.skips,
        fmt_s(figures.snapshot_send_s),
    );
    Ok(figures.exports >= 1 && figures.run_p99_s.is_some() && figures.snapshot_send_s.is_some())
}

fn delivery(c: &mut Context<'_>) -> Result<bool, MeasureError> {
    c.ready(Controls::None)?;
    let log = c.env.server().log().to_owned();
    let log_from = std::fs::metadata(&log).map_or(0, |m| m.len());
    let before = c.env.receiver().stats();
    let gapped_before = c.env.receiver().gapped();
    c.env.reset_self_metrics();
    let dir = c.run_dir("delivery");
    let (env, tier, seed) = (&*c.env, c.tier, c.seed);
    let (load, _) = during(env.server(), &dir, &Probes::default(), || {
        stress::load_phase(
            env,
            tier,
            seed,
            &dir.join("load"),
            DELIVERY_WINDOW_S,
            Some(tier.rate_tps),
        )
        .map_err(env_err)
    })?;
    let arrived = env.wait_for_next_export();
    let after = env.receiver().stats();
    println!(
        "delivery: XS load {DELIVERY_WINDOW_S} s ({:.1} TPS), next export {}: {} exports, {} series, {} gaps, {} counter decreases, {} schema errors, {} vanished",
        load.tps,
        if arrived { "arrived" } else { "did not arrive" },
        after.exports.saturating_sub(before.exports),
        after.series,
        after.gaps.saturating_sub(before.gaps),
        after.decreases.saturating_sub(before.decreases),
        after.schema_errors.saturating_sub(before.schema_errors),
        after.vanished.saturating_sub(before.vanished),
    );
    for (series, gaps) in env.receiver().gapped() {
        let earlier = gapped_before
            .iter()
            .find(|(s, _)| *s == series)
            .map_or(0, |(_, n)| *n);
        if gaps > earlier {
            println!(
                "gap: {} in {} {:?} {:?}",
                gaps.saturating_sub(earlier),
                series.name,
                series.resource,
                series.attributes
            );
        }
    }
    let state = env.self_metrics_state();
    for name in [
        "argus_self_exports_total",
        "argus_self_export_dropped_points_total",
        super::selfmetrics::SKIPS,
        super::selfmetrics::RUNS,
    ] {
        for (attributes, rise) in state.rises(name) {
            if rise > 0.0 {
                println!("self-metric: {name} {attributes:?} +{rise}");
            }
        }
    }
    let text =
        std::fs::read(&log).map_err(|err| MeasureError(format!("{}: {err}", log.display())))?;
    let start = usize::try_from(log_from)
        .unwrap_or(usize::MAX)
        .min(text.len());
    let tail = String::from_utf8_lossy(text.get(start..).unwrap_or_default());
    let notable: Vec<&str> = tail
        .lines()
        .filter(|line| {
            ["WARNING", "ERROR", "FATAL", "PANIC", "terminated by signal"]
                .iter()
                .any(|word| line.contains(word))
        })
        .collect();
    println!(
        "server log: {} lines in the window, {} with WARNING, ERROR, FATAL, PANIC or a signal",
        tail.lines().count(),
        notable.len()
    );
    for line in notable.iter().take(30) {
        println!("log: {line}");
    }
    Ok(arrived
        && after.gaps == before.gaps
        && after.decreases == before.decreases
        && after.schema_errors == before.schema_errors
        && after.vanished == before.vanished)
}
