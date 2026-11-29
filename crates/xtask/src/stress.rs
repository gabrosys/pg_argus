//! The `stress` command: one run of a tier (design section 13.3).

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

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
}

/// A run that cannot go on.
#[derive(Debug)]
pub enum StressError {
    /// The workspace root is not two levels above the crate.
    Root,
    /// The tier file cannot be used.
    Tier(TierError),
    /// The part of the run named is not built yet.
    NotBuilt(&'static str),
}

impl fmt::Display for StressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => f.write_str("the workspace root is not found"),
            Self::Tier(err) => write!(f, "tier: {err}"),
            Self::NotBuilt(what) => write!(f, "{what} is not built yet"),
        }
    }
}

impl std::error::Error for StressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tier(err) => Some(err),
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
    Err(StressError::NotBuilt("the environment builder"))
}
