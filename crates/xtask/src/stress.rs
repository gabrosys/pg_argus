//! The `stress` command: one run of a tier (design section 13.3).

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Instant;

use crate::env::{EnvError, Environment};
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
    /// The part of the run named is not built yet.
    NotBuilt(&'static str),
}

impl fmt::Display for StressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => f.write_str("the workspace root is not found"),
            Self::Tier(err) => write!(f, "tier: {err}"),
            Self::Env(err) => write!(f, "environment: {err}"),
            Self::NotBuilt(what) => write!(f, "{what} is not built yet"),
        }
    }
}

impl std::error::Error for StressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tier(err) => Some(err),
            Self::Env(err) => Some(err),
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
    Err(StressError::NotBuilt("the load driver"))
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
