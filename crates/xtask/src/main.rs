//! `cargo xtask`: development tasks of pg_argus.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use xtask::report::Arm;
use xtask::stress::{self, FaultSelection, Options};
use xtask::tier::TierName;

/// Development tasks of pg_argus.
#[derive(Parser)]
#[command(name = "cargo xtask", bin_name = "cargo xtask")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs a tier of the stress harness and writes its report to
    /// target/stress/<tier>-<UTC time>.json.
    Stress {
        /// The tier, from tools/stress/tiers/<tier>.toml.
        #[arg(long, value_enum)]
        tier: TierName,
        /// Directory for the server's data, on a local disk.
        #[arg(long)]
        data_dir: PathBuf,
        /// Seed of pgbench and of the faults drawn; random and printed when absent.
        #[arg(long)]
        seed: Option<u64>,
        /// Faults to inject: none, pr (those marked for pull requests), all, or NAME,...
        #[arg(long, default_value = "none")]
        faults: FaultSelection,
        /// Build the environment, check that pg_argus exports, report and stop the server.
        #[arg(long)]
        setup_only: bool,
        /// Build the environment, run one load of the tier's pair length in
        /// this arm, without warm-up, and check its TPS and failures.
        #[arg(long, value_enum, value_name = "ARM", conflicts_with = "setup_only")]
        load_only: Option<Arm>,
    },
}

fn main() -> ExitCode {
    let Command::Stress {
        tier,
        data_dir,
        seed,
        faults,
        setup_only,
        load_only,
    } = Cli::parse().command;
    let options = Options {
        tier,
        data_dir,
        seed,
        faults,
        setup_only,
        load_only,
    };
    match stress::run(&options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("xtask stress: {err}");
            ExitCode::FAILURE
        }
    }
}
