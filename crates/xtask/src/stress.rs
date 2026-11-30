//! The `stress` command: one run of a tier (design section 13.3).

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Instant;

use crate::env::{EnvError, Environment};
use crate::load::{self, LoadError, LoadResult};
use crate::measure::{self, MeasureError, checks::Check};
use crate::report::Arm;
use crate::tier::{self, Tier, TierError, TierName};

/// The faults of section 13.5 that a run injects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultSelection {
    /// No fault.
    None,
    /// The faults marked for pull requests, drawn from the seed.
    Pr,
    /// Every fault that the machine can inject.
    All,
    /// The faults named.
    Named(Vec<String>),
}

impl FromStr for FaultSelection {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "none" => Ok(Self::None),
            "pr" => Ok(Self::Pr),
            "all" => Ok(Self::All),
            _ => {
                let names: Vec<String> = text.split(',').map(str::to_owned).collect();
                if names.iter().any(String::is_empty) {
                    return Err(
                        "expected none, pr, all or NAME,...: a fault name is empty".to_owned()
                    );
                }
                Ok(Self::Named(names))
            }
        }
    }
}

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
            Self::Root | Self::NotBuilt(_) => None,
        }
    }
}

/// Runs `options.tier` and writes its report.
pub fn run(options: &Options) -> Result<(), StressError> {
    let seed = options.seed.unwrap_or_else(|| fastrand::u64(..));
    println!("seed {seed}");
    let root = crate::workspace_root().ok_or(StressError::Root)?;
    let tier = Tier::load(&tier::path(&root, options.tier)).map_err(StressError::Tier)?;
    println!(
        "tier {}: {} databases x {} tables, {} pairs of {} s after {} s of warm-up",
        options.tier, tier.databases, tier.tables, tier.pairs, tier.pair_length_s, tier.warm_up_s
    );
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
    // The steps of a run, in order:
    // 1. environment: the package, the server in `options.data_dir`, the
    //    databases and tables of `tier`, the query file, the receiver;
    // 2. load: the `pgbench` processes of each hot database, seeded by `seed`;
    // 3. measurements of each run;
    // 4. comparison: warm-up, the server without pg_argus against itself
    //    (the noise), then `tier.pairs` pairs in alternating order, and a
    //    verdict per target;
    // 5. faults: `options.faults`, drawn from `seed`;
    // 6. the report, `report::Report::write`.
    drop(env);
    Err(StressError::NotBuilt("the measurements"))
}

/// Runs the load of `tier` at its rate for `seconds` in the arm that `env`
/// runs, seeded from `seed`, with its logs in `run_dir`, which is created.
pub fn load_phase(
    env: &Environment,
    tier: &Tier,
    seed: u64,
    run_dir: &Path,
    seconds: u32,
) -> Result<LoadResult, StressError> {
    let hot_count = usize::try_from(tier.hot_databases).unwrap_or(usize::MAX);
    let hot = env.databases().get(..hot_count).ok_or_else(|| {
        StressError::Env(EnvError::Check(format!(
            "{} hot databases of {}",
            tier.hot_databases,
            env.databases().len()
        )))
    })?;
    let processes = load::split(
        hot,
        tier.clients,
        tier.reconnecting_share,
        Some(tier.rate_tps),
        seed,
    );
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
    let arm_name = match arm {
        Arm::Without => "without",
        Arm::With => "with",
    };
    let run_dir = data_dir.join("stress").join(format!("load-{arm_name}"));
    let result = load_phase(&env, tier, seed, &run_dir, tier.pair_length_s)?;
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
