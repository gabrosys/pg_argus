//! The `stress` command: one run of a tier (design section 13.3).

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Instant, SystemTime};

use time::OffsetDateTime;

use crate::compare::{self, Noises, Step, Window};
use crate::env::{EnvError, Environment};
use crate::faults::history::unix_ns;
use crate::faults::{self, driver};
use crate::load::{self, LoadError, LoadResult};
use crate::measure::procfs;
use crate::measure::procfs::Selector;
use crate::measure::{self, MeasureError, Probes, checks::Check, cpu, ticks};
use crate::report::{
    Arm, Fault, Figures, Load, Machine, Outcome, PG_ARGUS_VERSION, Pair, Report, ReportError,
    Verdict,
};
use crate::tier::{self, Tier, TierError, TierName};

/// The faults of section 13.5 that a run injects.
pub use crate::faults::Selection as FaultSelection;

/// What a run is asked to do.
#[derive(Clone, Debug)]
pub struct Options {
    /// The tier to run.
    pub tier: TierName,
    /// Where the server's data directory goes, on a local disk.
    pub data_dir: PathBuf,
    /// The seed; a random one when absent.
    pub seed: Option<u64>,
    /// The faults to inject.
    pub faults: FaultSelection,
    /// Build the environment, check that pg_argus exports, and stop.
    pub setup_only: bool,
    /// Build the environment, run one load of the tier's pair length in this
    /// arm, check its figures, and stop.
    pub load_only: Option<Arm>,
    /// Build the environment, run these checks of the measurements, and stop.
    pub checks: Vec<Check>,
    /// Run only the pairs at saturation, on a machine that cannot sustain
    /// the tier's rate (design section 13.3).
    pub saturation_only: bool,
    /// Run the faults without the comparison, and write no report: a short
    /// run of the faults alone.
    pub fault_only: bool,
}

/// A run that cannot go on.
#[derive(Debug)]
pub enum StressError {
    /// The workspace root is not two levels above the crate.
    Root,
    /// The tier file cannot be used.
    Tier(TierError),
    /// The environment cannot be built or used.
    Env(EnvError),
    /// The load cannot be run or read.
    Load(LoadError),
    /// A measurement cannot be taken, or a check failed.
    Measure(MeasureError),
    /// The part of the run named is not built yet.
    NotBuilt(&'static str),
    /// The report cannot be written.
    Report(ReportError),
    /// Verdicts or faults failed; the report is written.
    Failed(Vec<String>),
    /// The options do not fit the tier.
    Options(String),
    /// SIGINT or SIGTERM came.
    Interrupted,
}

impl fmt::Display for StressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => f.write_str("the workspace root is not found"),
            Self::Tier(err) => write!(f, "tier: {err}"),
            Self::Env(err) => write!(f, "environment: {err}"),
            Self::Load(err) => write!(f, "load: {err}"),
            Self::Measure(err) => write!(f, "measurements: {err}"),
            Self::NotBuilt(what) => write!(f, "{what} is not built yet"),
            Self::Report(err) => write!(f, "report: {err}"),
            Self::Failed(what) => write!(f, "failed: {}", what.join(", ")),
            Self::Options(why) => f.write_str(why),
            Self::Interrupted => f.write_str("interrupted by a signal"),
        }
    }
}

impl std::error::Error for StressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tier(err) => Some(err),
            Self::Env(err) => Some(err),
            Self::Load(err) => Some(err),
            Self::Measure(err) => Some(err),
            Self::Report(err) => Some(err),
            Self::Root
            | Self::NotBuilt(_)
            | Self::Failed(_)
            | Self::Options(_)
            | Self::Interrupted => None,
        }
    }
}

/// Stops the run when SIGINT or SIGTERM came.
fn check_interrupt() -> Result<(), StressError> {
    if crate::interrupt::requested() {
        Err(StressError::Interrupted)
    } else {
        Ok(())
    }
}

/// Runs `options.tier` and writes its report. SIGINT and SIGTERM end it by
/// its error path, which stops the load and the server.
pub fn run(options: &Options) -> Result<(), StressError> {
    crate::interrupt::install()
        .map_err(|err| StressError::Options(format!("SIGINT and SIGTERM: {err}")))?;
    let resolv = std::path::Path::new(faults::dns::RESOLV_CONF);
    let backup = faults::dns::backup_path();
    if faults::dns::restore_left(resolv, &backup).map_err(StressError::Options)? {
        println!(
            "{}: put back from {}, which an earlier run left",
            resolv.display(),
            backup.display()
        );
    }
    let seed = options.seed.unwrap_or_else(|| fastrand::u64(..));
    println!("seed {seed}");
    let root = crate::workspace_root().ok_or(StressError::Root)?;
    let tier = Tier::load(&tier::path(&root, options.tier)).map_err(StressError::Tier)?;
    println!(
        "tier {}: {} databases x {} tables, {} pairs of {} s after {} s of warm-up",
        options.tier, tier.databases, tier.tables, tier.pairs, tier.pair_length_s, tier.warm_up_s
    );
    if options.saturation_only && !tier.saturation {
        return Err(StressError::Options(format!(
            "--saturation-only: tier {} has no run at saturation",
            options.tier
        )));
    }
    let full = !options.setup_only && options.load_only.is_none() && options.checks.is_empty();
    // Checked before the environment is built, so that a fault that cannot
    // run stops the run at once.
    let faults = if full {
        fault_plan(&options.faults, seed)?
    } else {
        Vec::new()
    };
    if options.fault_only && faults.is_empty() {
        return Err(StressError::Options(
            "--fault-only: no fault to inject".to_owned(),
        ));
    }
    let env = Environment::build(&root, &tier, &options.data_dir).map_err(StressError::Env)?;
    if options.setup_only {
        return setup_only(env, &tier, &options.data_dir).map_err(StressError::Env);
    }
    if let Some(arm) = options.load_only {
        return load_only(env, &tier, arm, seed, &options.data_dir);
    }
    if !options.checks.is_empty() {
        let mut env = env;
        return measure::checks::run(&mut env, &tier, seed, &options.data_dir, &options.checks)
            .map_err(StressError::Measure);
    }
    if options.fault_only {
        return fault_only(env, &tier, options, seed, &faults);
    }
    full_run(env, &root, &tier, options, seed, &faults)
}

/// The faults of `selection` to inject, drawn from `seed` for `pr`; prints
/// the draw and the faults that this machine cannot inject.
fn fault_plan(selection: &FaultSelection, seed: u64) -> Result<Vec<faults::Name>, StressError> {
    let plan =
        faults::plan(selection, seed, faults::in_container()).map_err(StressError::Options)?;
    if *selection == FaultSelection::Pr {
        println!("{}", faults::draw_line(seed, &plan.run));
    }
    for (_, why) in &plan.skipped {
        println!("fault {why}");
    }
    Ok(plan.run)
}

/// Injects each of `faults` into `env` and returns their results.
fn inject(
    env: &mut Environment,
    tier: &Tier,
    options: &Options,
    seed: u64,
    faults: &[faults::Name],
) -> Result<Vec<Fault>, StressError> {
    let dir = options.data_dir.join("stress").join("faults");
    driver::run(env, tier, options.tier, seed, &dir, faults)
}

/// The faults alone, without the comparison: prints each fault's result,
/// writes no report, stops the server.
fn fault_only(
    mut env: Environment,
    tier: &Tier,
    options: &Options,
    seed: u64,
    faults: &[faults::Name],
) -> Result<(), StressError> {
    let results = inject(&mut env, tier, options, seed, faults);
    env.stop().map_err(StressError::Env)?;
    let mut failed = Vec::new();
    for fault in &results? {
        println!("fault {}: {}", fault.name, outcome_name(fault.result));
        if fault.result != Outcome::Pass {
            failed.push(format!("fault {}", fault.name));
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(StressError::Failed(failed))
    }
}

/// A comparison of `tier` in `env`, started without pg_argus as
/// `Environment::build` leaves it, repeated while noisy, then the faults
/// and the report; stops the server.
fn full_run(
    mut env: Environment,
    root: &Path,
    tier: &Tier,
    options: &Options,
    seed: u64,
    faults: &[faults::Name],
) -> Result<(), StressError> {
    let at = OffsetDateTime::now_utc();
    let runs = options.data_dir.join("stress");
    let steps = compare::order(tier, options.saturation_only);
    let ((windows, cpu_error_s, ranges), noises, noisy) =
        compare::repeat(options.tier, |attempt| {
            let run = comparison(
                &mut env,
                tier,
                &steps,
                seed,
                &runs.join(format!("run-{attempt}")),
            )?;
            let noises = aa_noises(&run.0)?;
            for (load, noise) in [
                (Load::Rate, &noises.rate),
                (Load::Saturation, &noises.saturation),
            ] {
                if let Some(noise) = noise {
                    println!(
                        "attempt {attempt}: noise {} {:.3} % TPS, {:.3} % p99 latency, {}",
                        load_name(load),
                        noise.tps_percent,
                        noise.p99_latency_percent,
                        if compare::is_noisy(options.tier, noise) {
                            "noisy"
                        } else {
                            "not noisy"
                        }
                    );
                }
            }
            Ok::<_, StressError>((run, noises))
        })?;
    println!("cpu calibration error: {cpu_error_s:.4} s");
    // Over the measured windows with pg_argus of the last attempt; the
    // receiver's own checks over the whole run.
    let delivery = compare::delivery(
        &env.delivery_counts(),
        &ranges,
        &env.receiver().stats(),
        env.late_points(),
    );
    let series_seen = env.series_seen();
    println!(
        "series: {series_seen} distinct series received that argus_self_series counts; the tier expects {}",
        tier.series
    );
    let postgresql_version = env
        .server()
        .psql("postgres", &["SHOW server_version"])
        .map(|out| out.trim().to_owned())
        .map_err(|err| StressError::Env(EnvError::Server(err)))?;
    let fault_results = inject(&mut env, tier, options, seed, faults)?;
    env.stop().map_err(StressError::Env)?;

    let mut pairs = pairs(&windows);
    for pair in &mut pairs {
        pair.with.cpu_error_s = Some(cpu_error_s);
    }
    let verdicts = compare::verdicts(&compare::Inputs {
        tier: options.tier,
        pairs: &pairs,
        noises: &noises,
        delivery: &delivery,
        query_timeout_s: compare::DEFAULT_QUERY_TIMEOUT_S,
    });
    let (noise, saturation_noise) = match (noises.rate, noises.saturation) {
        (Some(rate), saturation) => (rate, saturation),
        (None, Some(saturation)) => (saturation, None),
        (None, None) => {
            return Err(StressError::Measure(MeasureError(
                "the comparison has no A/A run".to_owned(),
            )));
        }
    };
    let report = Report {
        machine: machine(),
        postgresql_version,
        pg_argus_version: PG_ARGUS_VERSION.to_owned(),
        commit: commit(root),
        tier: options.tier,
        seed,
        pairs,
        noise,
        saturation_noise,
        verdicts,
        faults: fault_results,
        noisy,
        series_seen,
    };
    let path = report.write(root, at).map_err(StressError::Report)?;
    println!(
        "delivery: {} exports checked over the measured windows with pg_argus, {} failed, {} short while entries were stopped, {} late points",
        delivery.checked,
        delivery.failed.len(),
        delivery.excused.len(),
        delivery.late
    );
    for line in delivery.failed.iter().chain(&delivery.excused) {
        println!("delivery: {line}");
    }
    let mut failed = Vec::new();
    for verdict in &report.verdicts {
        let name = target_name(verdict);
        println!(
            "verdict {name}: {} (measured {}, limit {})",
            outcome_name(verdict.result),
            verdict
                .measured
                .map_or_else(|| "none".to_owned(), |v| v.to_string()),
            verdict
                .limit
                .map_or_else(|| "none".to_owned(), |v| v.to_string()),
        );
        if compare::blocks(verdict, options.saturation_only) {
            failed.push(name);
        }
    }
    for fault in &report.faults {
        println!("fault {}: {}", fault.name, outcome_name(fault.result));
        if fault.result != Outcome::Pass {
            failed.push(format!("fault {}", fault.name));
        }
    }
    println!("noisy: {}", report.noisy);
    println!("report: {}", path.display());
    if failed.is_empty() {
        Ok(())
    } else {
        Err(StressError::Failed(failed))
    }
}

fn target_name(verdict: &Verdict) -> String {
    serde_json::to_value(verdict.target)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{:?}", verdict.target))
}

fn outcome_name(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Pass => "pass",
        Outcome::Fail => "FAIL",
        Outcome::NotMeasured => "not measured",
    }
}

/// The windows of one attempt of the comparison: their figures, the CPU
/// error and the wall-clock spans of the measured windows with pg_argus.
type Attempt = (Vec<(Step, Figures)>, f64, Vec<(u64, u64)>);

/// The windows of one attempt of the comparison of `tier`, `steps` in
/// order, with their files under `dir`, the error of the CPU figures from
/// the calibration window, and the spans of the measured windows with
/// pg_argus, in nanoseconds since the Unix epoch.
fn comparison(
    env: &mut Environment,
    tier: &Tier,
    steps: &[Step],
    seed: u64,
    dir: &Path,
) -> Result<Attempt, StressError> {
    let mut windows = Vec::new();
    let mut cpu_error_s = None;
    let mut ranges = Vec::new();
    let now = || unix_ns(SystemTime::now());
    for (index, step) in steps.iter().copied().enumerate() {
        check_interrupt()?;
        let label = match (step.window, step.load) {
            (Window::AaFirst, Load::Rate) => "aa-1".to_owned(),
            (Window::AaSecond, Load::Rate) => "aa-2".to_owned(),
            (Window::AaFirst, Load::Saturation) => "aa-1-saturation".to_owned(),
            (Window::AaSecond, Load::Saturation) => "aa-2-saturation".to_owned(),
            (Window::Calibration, _) => "calibration".to_owned(),
            (Window::Pair(pair), _) => format!("pair-{pair}-{}", arm_name(step.arm)),
        };
        if step.start {
            if env.arm().is_some() {
                env.stop().map_err(StressError::Env)?;
            }
            env.start(step.arm).map_err(StressError::Env)?;
            println!("start {} pg_argus", arm_name(step.arm));
        }
        if let Some(warm_up) = step.warm_up_s.filter(|s| *s > 0) {
            println!("warm-up {warm_up} s {}", load_name(step.load));
            load_phase(
                env,
                tier,
                seed,
                &dir.join(format!("{index}-warm-up")),
                warm_up,
                rate(tier, step.load),
            )?;
        }
        let run_dir = dir.join(format!("{index}-{label}"));
        let from = now();
        if step.window == Window::Calibration {
            let calibration = measure::calibrate(env.server(), step.seconds, &run_dir)
                .map_err(StressError::Measure)?;
            ranges.push((from, now()));
            println!(
                "calibration: idle {} s, {} pg_argus processes reaped: schedstat {:.4} s, postmaster cutime+cstime {} ticks = {:.4} s, error {:.4} s",
                step.seconds,
                calibration.reaped,
                calibration.polled_s,
                calibration.ticks,
                calibration.reference_s,
                calibration.error_s
            );
            cpu_error_s = Some(calibration.error_s);
            continue;
        }
        let (figures, to) = window(env, tier, seed, &run_dir, step)?;
        if step.arm == Arm::With {
            ranges.push((from, to));
        }
        println!(
            "{label} {}: {} s, {} TPS, p99 latency {}, {} failed; pg_argus CPU {}, launcher {} B, collector {} B, run p99 {}, start delay p99 {}, skipped ticks {}, snapshot send {}, longest query {}, XIDs {}",
            load_name(step.load),
            step.seconds,
            show(figures.tps),
            show(figures.p99_latency_s),
            show(figures.failed_transactions),
            show(figures.cpu_all_share),
            show(figures.launcher_memory_bytes),
            show(figures.collector_memory_bytes),
            show(figures.collector_run_p99_s),
            show(figures.start_delay_p99_s),
            show(figures.skipped_ticks),
            show(figures.snapshot_send_s),
            show(figures.longest_query_s),
            show(figures.xids),
        );
        windows.push((step, figures));
    }
    let cpu_error_s = cpu_error_s.ok_or_else(|| {
        StressError::Measure(MeasureError(
            "the comparison has no calibration window".to_owned(),
        ))
    })?;
    Ok((windows, cpu_error_s, ranges))
}

/// The `-R` of `load` for `tier`: its rate, or none at saturation.
fn rate(tier: &Tier, load: Load) -> Option<u32> {
    match load {
        Load::Rate => Some(tier.rate_tps),
        Load::Saturation => None,
    }
}

fn load_name(load: Load) -> &'static str {
    match load {
        Load::Rate => "at the rate limit",
        Load::Saturation => "at saturation",
    }
}

fn show<T: fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "none".to_owned(), |v| v.to_string())
}

fn arm_name(arm: Arm) -> &'static str {
    match arm {
        Arm::Without => "without",
        Arm::With => "with",
    }
}

/// One measured window of `step` in `env`, which runs its arm: the load of
/// `tier` and every measurement, the same in both arms, so that both carry
/// the cost of the probes. The self-metrics and start delays are taken in
/// the arm with pg_argus only. Also returns the end of the load, in
/// nanoseconds since the Unix epoch.
fn window(
    env: &Environment,
    tier: &Tier,
    seed: u64,
    dir: &Path,
    step: Step,
) -> Result<(Figures, u64), StressError> {
    let server = env.server();
    let probes = Probes {
        cpu: Some(
            measure::cpu_options(server, Selector::PgArgus, false).map_err(StressError::Measure)?,
        ),
        memory: Some(Selector::PgArgus),
        longest: true,
        xids: true,
    };
    let with = step.arm == Arm::With;
    if with {
        env.reset_self_metrics();
    }
    let (load, measured) = measure::during(server, dir, &probes, || {
        load_phase(
            env,
            tier,
            seed,
            &dir.join("load"),
            step.seconds,
            rate(tier, step.load),
        )
        .map_err(|err| MeasureError(err.to_string()))
    })
    .map_err(StressError::Measure)?;
    let end = unix_ns(SystemTime::now());
    let mut figures = Figures {
        tps: Some(load.tps),
        p99_latency_s: load.p99_latency_s,
        failed_transactions: Some(load.failed),
        ..Figures::default()
    };
    measured.apply(&mut figures, Some(&load));
    if with {
        // The runs of the window's last interval come with the next export;
        // without it the self-metrics miss them, and their figures are not
        // measured.
        if env.wait_for_next_export() {
            let (own, _) = env.self_metrics("");
            figures.collector_run_p99_s = own.run_p99_s;
            figures.skipped_ticks = (own.exports > 0).then_some(own.skips);
            figures.snapshot_send_s = own.snapshot_send_s;
        } else {
            println!(
                "no export within 2 export intervals after the window: its self-metric figures are not measured"
            );
        }
        figures.start_delay_p99_s = start_delay_p99(env, tier, measured.cpu.as_ref())?;
    }
    Ok((figures, end))
}

/// The p99 delay of the collector starts that `polled` saw; none without a
/// poll or a delay, or when a collector seen has no database
/// ([`ticks::Delays::p99`]). Prints the collectors seen and those whose
/// database was found.
fn start_delay_p99(
    env: &Environment,
    tier: &Tier,
    polled: Option<&cpu::Polled>,
) -> Result<Option<f64>, StressError> {
    let Some(polled) = polled else {
        return Ok(None);
    };
    let measure_err = |err: String| StressError::Measure(MeasureError(err));
    let out = env
        .server()
        .psql(
            "postgres",
            &["SELECT oid, datname FROM pg_catalog.pg_database"],
        )
        .map_err(measure_err)?;
    let names =
        ticks::databases(&out).ok_or_else(|| measure_err(format!("pg_database: {out:?}")))?;
    let offset = procfs::boot_minus_mono_ns()
        .ok_or_else(|| measure_err("CLOCK_BOOTTIME: unavailable".to_owned()))?;
    let interval = std::time::Duration::from_secs(u64::from(tier.interval_s));
    let delays =
        ticks::collector_delays(polled, &names, interval, offset, procfs::ticks_per_second());
    // For each collector without a database, its delay after the tick of
    // each database: the one it served is among the small ones.
    let per_second = procfs::ticks_per_second();
    let unmapped: Vec<String> = delays
        .unmapped
        .iter()
        .map(|(pid, start_ticks)| {
            let seen = polled
                .records
                .iter()
                .find(|r| r.pid == *pid)
                .map(|r| r.first_seen);
            let start = procfs::start_on_mono(*start_ticks, per_second, offset);
            let fits: Vec<String> = names
                .iter()
                .filter_map(|(_, name)| {
                    let tick = ticks::tick_of(name, &[interval], seen?, &[])?;
                    Some(format!("{name} {:+.3} s", ticks::delay_s(start?, tick)))
                })
                .collect();
            format!("{pid}: {}", fits.join(", "))
        })
        .collect();
    println!(
        "start delay: {} collectors seen, {} with a database from /proc/<pid>/fd, {} with a delay; without a database {unmapped:?}",
        delays.seen,
        delays.found,
        delays.delays_s.len()
    );
    Ok(delays.p99())
}

/// The noise of each load of the A/A windows of `windows`.
fn aa_noises(windows: &[(Step, Figures)]) -> Result<Noises, StressError> {
    let of = |wanted: Window, load: Load| {
        windows
            .iter()
            .find(|(step, _)| step.window == wanted && step.load == load)
            .map(|(_, figures)| figures)
    };
    let mut noises = Noises::default();
    for load in [Load::Rate, Load::Saturation] {
        let (Some(first), second) = (of(Window::AaFirst, load), of(Window::AaSecond, load)) else {
            continue;
        };
        let noise = second
            .and_then(|second| compare::noise(first, second))
            .ok_or_else(|| {
                StressError::Measure(MeasureError(format!(
                    "the A/A windows {} have no TPS or p99 latency",
                    load_name(load)
                )))
            })?;
        match load {
            Load::Rate => noises.rate = Some(noise),
            Load::Saturation => noises.saturation = Some(noise),
        }
    }
    Ok(noises)
}

/// The pairs of `windows`, in run order.
fn pairs(windows: &[(Step, Figures)]) -> Vec<Pair> {
    let mut pairs: Vec<Pair> = Vec::new();
    let mut open: Option<(u32, Arm, &Figures)> = None;
    for (step, figures) in windows {
        let Window::Pair(index) = step.window else {
            continue;
        };
        match open.take() {
            Some((first_index, first, first_figures)) if first_index == index => {
                let (without, with) = match first {
                    Arm::Without => (first_figures, figures),
                    Arm::With => (figures, first_figures),
                };
                pairs.push(Pair {
                    first,
                    load: step.load,
                    without: without.clone(),
                    with: with.clone(),
                });
            }
            _ => open = Some((index, step.arm, figures)),
        }
    }
    pairs
}

/// The machine of the run, from `/proc` and the cgroup; `unknown` or 0 for
/// what cannot be read.
fn machine() -> Machine {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    let cpu_model = read("/proc/cpuinfo")
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim() == "model name").then(|| value.trim().to_owned())
        })
        .unwrap_or_else(|| "unknown".to_owned());
    let cpus = std::thread::available_parallelism()
        .map_or(0, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));
    let total = read("/proc/meminfo").lines().find_map(|line| {
        let kib: u64 = line
            .strip_prefix("MemTotal:")?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()?;
        kib.checked_mul(1024)
    });
    // The cgroup limit, when the run has one: "max" does not parse.
    let limit = read("/sys/fs/cgroup/memory.max").trim().parse::<u64>().ok();
    let memory_bytes = match (total, limit) {
        (Some(total), Some(limit)) => total.min(limit),
        (total, limit) => total.or(limit).unwrap_or(0),
    };
    let kernel = read("/proc/sys/kernel/osrelease").trim().to_owned();
    Machine {
        cpu_model,
        cpus,
        memory_bytes,
        kernel: if kernel.is_empty() {
            "unknown".to_owned()
        } else {
            kernel
        },
    }
}

/// `git rev-parse HEAD` of the workspace `root`, or `unknown`.
fn commit(root: &Path) -> String {
    let mut command = Command::new("git");
    // The checkout can belong to another user, in a container.
    command
        .arg("-c")
        .arg(format!("safe.directory={}", root.display()))
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "HEAD"]);
    crate::env::server::run(&mut command)
        .map(|out| out.trim().to_owned())
        .ok()
        .filter(|hash| !hash.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Runs the load of `tier` at `rate_tps`, or at saturation when none, for
/// `seconds` in the arm that `env` runs, seeded from `seed`, with its logs
/// in `run_dir`, which is created.
pub fn load_phase(
    env: &Environment,
    tier: &Tier,
    seed: u64,
    run_dir: &Path,
    seconds: u32,
    rate_tps: Option<u32>,
) -> Result<LoadResult, StressError> {
    let hot_count = usize::try_from(tier.hot_databases).unwrap_or(usize::MAX);
    let hot = env.databases().get(..hot_count).ok_or_else(|| {
        StressError::Env(EnvError::Check(format!(
            "{} hot databases of {}",
            tier.hot_databases,
            env.databases().len()
        )))
    })?;
    let processes = load::split(hot, tier.clients, tier.reconnecting_share, rate_tps, seed);
    std::fs::create_dir_all(run_dir)
        .map_err(|err| StressError::Load(LoadError::Io(run_dir.to_owned(), err)))?;
    for process in &processes {
        let args: Vec<String> = process
            .args(run_dir, seconds)
            .iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        println!("pgbench {}", args.join(" "));
    }
    load::run(env.server(), &processes, run_dir, seconds).map_err(StressError::Load)
}

/// Runs one load of `tier.pair_length_s` in `arm`, without warm-up, prints
/// its figures and checks that its TPS reaches [`load::RATE_TOLERANCE`] of
/// the rate with no failed transaction; stops the server.
fn load_only(
    mut env: Environment,
    tier: &Tier,
    arm: Arm,
    seed: u64,
    data_dir: &Path,
) -> Result<(), StressError> {
    if env.arm() != Some(arm) {
        if env.arm().is_some() {
            env.stop().map_err(StressError::Env)?;
        }
        env.start(arm).map_err(StressError::Env)?;
    }
    let arm_name = arm_name(arm);
    let run_dir = data_dir.join("stress").join(format!("load-{arm_name}"));
    let result = load_phase(
        &env,
        tier,
        seed,
        &run_dir,
        tier.pair_length_s,
        Some(tier.rate_tps),
    )?;
    env.stop().map_err(StressError::Env)?;
    let floor = load::RATE_TOLERANCE * f64::from(tier.rate_tps);
    println!(
        "load {arm_name} pg_argus, {} s at -R {}: {} transactions, {:.2} TPS (floor {floor:.2}), {} failed ({} aborted clients), p99 latency {}",
        result.seconds,
        tier.rate_tps,
        result.transactions,
        result.tps,
        result.failed,
        result.aborted_clients,
        result
            .p99_latency_s
            .map_or_else(|| "none".to_owned(), |s| format!("{:.3} ms", s * 1e3))
    );
    if result.failed > 0 || result.tps < floor {
        return Err(StressError::Env(EnvError::Check(format!(
            "load {arm_name} pg_argus: {:.2} TPS against a floor of {floor:.2}, {} failed",
            result.tps, result.failed
        ))));
    }
    Ok(())
}

/// Checks the environment that `build` left running without pg_argus, then
/// that the receiver gets an export within 2 export intervals of the start
/// with pg_argus, prints what it found and stops the server.
fn setup_only(mut env: Environment, tier: &Tier, data_dir: &Path) -> Result<(), EnvError> {
    let server = env.server();
    println!("package: {}", env.package().library_dir.display());
    println!("queries: {}", env.settings().metrics_file.display());
    println!(
        "server: port {}, data directory {}, log {}",
        server.port(),
        data_dir.display(),
        server.log().display()
    );
    for (database, all, pgbench) in env.tables()? {
        println!("{database}: {all} tables, {pgbench} of them pgbench_*");
        if all != u64::from(tier.tables) || pgbench != u64::from(crate::env::PGBENCH_TABLES) {
            return Err(EnvError::Check(format!(
                "{database}: {all} tables, {pgbench} pgbench_*: expected {} with {}",
                tier.tables,
                crate::env::PGBENCH_TABLES
            )));
        }
    }
    let settings = [
        "shared_preload_libraries",
        "autovacuum",
        "max_connections",
        "pg_argus.export_interval",
    ];
    let show = |env: &Environment| -> Result<String, EnvError> {
        let statements = settings.map(|name| format!("SHOW {name}"));
        let values = env
            .server()
            .psql("postgres", &statements)
            .map_err(EnvError::Server)?;
        let shown: Vec<String> = settings
            .iter()
            .zip(values.lines())
            .map(|(name, value)| format!("{name} = '{value}'"))
            .collect();
        Ok(shown.join(", "))
    };
    // The pg_argus settings are placeholders when the library is not loaded.
    println!("without pg_argus: {}", show(&env)?);
    env.stop()?;

    let window = env.export_interval().saturating_mul(2);
    let started = Instant::now();
    env.start(Arm::With)?;
    println!("with pg_argus: {}", show(&env)?);
    let exports = env.wait_for_exports(started, window);
    let stats = exports.stats;
    println!(
        "receiver in {} s (2 export intervals): {} exports, {} requests, {} points, {} distinct series, {} schema errors; first export after {}",
        exports.window.as_secs(),
        stats.exports,
        stats.requests,
        stats.points,
        stats.series,
        stats.schema_errors,
        exports.first_after.map_or_else(
            || "none".to_owned(),
            |at| format!("{:.1} s", at.as_secs_f64())
        )
    );
    env.stop()?;
    if stats.exports == 0 {
        return Err(EnvError::Check(format!(
            "no export within {} s of the start with pg_argus",
            window.as_secs()
        )));
    }
    Ok(())
}
