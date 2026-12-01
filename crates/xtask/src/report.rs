//! The JSON report of a run, `target/stress/<tier>-<UTC time>.json`
//! (design section 13.3).
//!
//! Durations are in seconds, memory in bytes, CPU as a share of one core.
//! A figure that a run did not take is `null`.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use serde::Serialize;
use time::{OffsetDateTime, UtcOffset};

use crate::tier::TierName;

/// The release version of pg_argus, which every crate of the workspace shares.
/// The SQL version in `pg_argus.control` is separate (design section 11.3).
pub const PG_ARGUS_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The report of one run.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Report {
    /// Where the run ran.
    pub machine: Machine,
    /// `server_version` of the server.
    pub postgresql_version: String,
    /// The release version of pg_argus.
    pub pg_argus_version: String,
    /// The commit of pg_argus that was built.
    pub commit: String,
    /// The tier that ran.
    pub tier: TierName,
    /// The seed of the run: `pgbench` and the faults drawn.
    pub seed: u64,
    /// The figures of every pair, in run order.
    pub pairs: Vec<Pair>,
    /// The difference of the server without pg_argus against itself at the
    /// tier's first load: the rate limit, or saturation for a run at
    /// saturation only.
    pub noise: Noise,
    /// The same at saturation, for a tier that runs pairs at both loads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub saturation_noise: Option<Noise>,
    /// One per target of section 13.4 that the tier checks.
    pub verdicts: Vec<Verdict>,
    /// Every fault injected.
    pub faults: Vec<Fault>,
    /// Whether the noise stayed above its limit after the repeats.
    pub noisy: bool,
    /// The distinct series received over the comparison that
    /// `argus_self_series` counts, beside the tier's expected count.
    pub series_seen: u64,
}

/// The machine of a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Machine {
    /// `model name` of `/proc/cpuinfo`.
    pub cpu_model: String,
    /// CPUs available to the run.
    pub cpus: u32,
    /// Memory available to the run.
    pub memory_bytes: u64,
    /// Kernel release.
    pub kernel: String,
}

/// An arm of a pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Arm {
    /// `shared_preload_libraries` does not name pg_argus.
    Without,
    /// pg_argus is loaded.
    With,
}

/// The application load of a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Load {
    /// At the tier's rate limit.
    Rate,
    /// Without a rate limit.
    Saturation,
}

/// One pair of runs.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Pair {
    /// The arm that ran first.
    pub first: Arm,
    /// The load of both runs.
    pub load: Load,
    /// The figures without pg_argus.
    pub without: Figures,
    /// The figures with pg_argus.
    pub with: Figures,
}

/// The figures of one run, after section 13.4.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Figures {
    /// Application transactions per second.
    pub tps: Option<f64>,
    /// p99 application transaction latency.
    pub p99_latency_s: Option<f64>,
    /// Application transactions that failed.
    pub failed_transactions: Option<u64>,
    /// CPU of all pg_argus processes.
    pub cpu_all_share: Option<f64>,
    /// CPU of the collectors.
    pub cpu_collectors_share: Option<f64>,
    /// Error of the CPU figures: CPU time of the children reaped in an idle
    /// window against the change of the postmaster's `cutime + cstime`.
    pub cpu_error_s: Option<f64>,
    /// CPU of the harness's CPU poller.
    pub poller_cpu_share: Option<f64>,
    /// Peak private memory of the launcher.
    pub launcher_memory_bytes: Option<u64>,
    /// Peak private memory of a collector.
    pub collector_memory_bytes: Option<u64>,
    /// p99 of `argus_self_query_last_duration_seconds`.
    pub collector_run_p99_s: Option<f64>,
    /// p99 delay of a collector start after its tick.
    pub start_delay_p99_s: Option<f64>,
    /// Total of `argus_self_query_skips_total`.
    pub skipped_ticks: Option<u64>,
    /// Longest time from the first to the last request of an export.
    pub snapshot_send_s: Option<f64>,
    /// p99 event delivery lag on top of the query's interval.
    pub event_lag_p99_s: Option<f64>,
    /// p99 server log delivery lag.
    pub server_log_lag_p99_s: Option<f64>,
    /// Longest age of `query_start` of an active pg_argus query.
    pub longest_query_s: Option<f64>,
    /// Transaction IDs used by pg_argus.
    pub xids: Option<u64>,
}

/// The noise of a run, in percent.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Noise {
    /// TPS difference.
    pub tps_percent: f64,
    /// p99 latency difference.
    pub p99_latency_percent: f64,
}

/// A row of section 13.4, or the delivery of section 13.5.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    /// TPS lost at saturation, percent.
    TpsLostAtSaturation,
    /// Increase of p99 transaction latency at the rate limit, percent.
    P99LatencyIncrease,
    /// CPU of all pg_argus processes.
    CpuAll,
    /// CPU of the collectors alone.
    CpuCollectors,
    /// Launcher private memory.
    LauncherMemory,
    /// Collector private memory.
    CollectorMemory,
    /// p99 collector run.
    CollectorRunP99,
    /// p99 delay of a collector start after its tick.
    StartDelayP99,
    /// Metric ticks skipped.
    SkippedTicks,
    /// Time to send one whole snapshot.
    SnapshotSend,
    /// p99 event delivery lag on top of the query's interval.
    EventLagP99,
    /// p99 server log delivery lag.
    ServerLogLagP99,
    /// Longest query of pg_argus.
    LongestQuery,
    /// Transaction IDs used by pg_argus.
    Xids,
    /// Delivery of the metrics (section 13.5), per export: the series
    /// received equal `argus_self_series`, or fall short of it only by what
    /// stopped entries carried, and `argus_self_export_dropped_points_total`
    /// does not rise; no counter that decreases without a new start time,
    /// no schema error, no series that should have disappeared, no late
    /// point.
    Delivery,
}

impl Target {
    /// Every row of section 13.4, in its order.
    pub const ALL: [Self; 14] = [
        Self::TpsLostAtSaturation,
        Self::P99LatencyIncrease,
        Self::CpuAll,
        Self::CpuCollectors,
        Self::LauncherMemory,
        Self::CollectorMemory,
        Self::CollectorRunP99,
        Self::StartDelayP99,
        Self::SkippedTicks,
        Self::SnapshotSend,
        Self::EventLagP99,
        Self::ServerLogLagP99,
        Self::LongestQuery,
        Self::Xids,
    ];
}

/// Pass or fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The target or condition is met.
    Pass,
    /// It is not.
    Fail,
    /// The run did not take the figure: never a pass.
    NotMeasured,
}

/// The verdict on one target.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Verdict {
    /// The row of section 13.4.
    pub target: Target,
    /// The target's figure for the tier, in the unit of the figure.
    pub limit: Option<f64>,
    /// The figure measured.
    pub measured: Option<f64>,
    /// Whether the target is met.
    pub result: Outcome,
}

/// A fault of section 13.5 and its result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Fault {
    /// The fault's name, as `--faults` takes it.
    pub name: String,
    /// The pass conditions checked.
    pub pass_conditions: Vec<String>,
    /// Whether every condition held.
    pub result: Outcome,
}

/// A report that cannot be written.
#[derive(Debug)]
pub enum ReportError {
    /// The file or its directory cannot be written.
    Write(PathBuf, io::Error),
    /// The report does not encode as JSON.
    Encode(serde_json::Error),
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Write(path, err) => write!(f, "{}: {err}", path.display()),
            Self::Encode(err) => write!(f, "report: {err}"),
        }
    }
}

impl std::error::Error for ReportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Write(_, err) => Some(err),
            Self::Encode(err) => Some(err),
        }
    }
}

/// The report's file name for `tier` at time `at`: `<tier>-YYYYMMDDTHHMMSSZ.json`, in UTC.
pub fn file_name(tier: TierName, at: OffsetDateTime) -> String {
    let at = at.to_offset(UtcOffset::UTC);
    format!(
        "{tier}-{:04}{:02}{:02}T{:02}{:02}{:02}Z.json",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second()
    )
}

impl Report {
    /// Writes the report under the workspace `root` as
    /// `target/stress/<tier>-<UTC time>.json`, for time `at`, and returns its path.
    pub fn write(&self, root: &Path, at: OffsetDateTime) -> Result<PathBuf, ReportError> {
        let dir = root.join("target/stress");
        std::fs::create_dir_all(&dir).map_err(|err| ReportError::Write(dir.clone(), err))?;
        let path = dir.join(file_name(self.tier, at));
        let mut json = serde_json::to_vec_pretty(self).map_err(ReportError::Encode)?;
        json.push(b'\n');
        std::fs::write(&path, json).map_err(|err| ReportError::Write(path.clone(), err))?;
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;
    use regex_lite::Regex;
    use serde_json::Value;
    use time::{Date, Month, Time, UtcOffset};

    #[test]
    fn pg_argus_version_is_the_release_version() {
        let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.toml");
        let text = std::fs::read_to_string(manifest).unwrap();
        let workspace: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(
            workspace["workspace"]["package"]["version"].as_str(),
            Some(PG_ARGUS_VERSION)
        );
    }

    fn report() -> Report {
        let figures = Figures {
            tps: Some(100.0),
            p99_latency_s: Some(0.004),
            failed_transactions: Some(0),
            ..Figures::default()
        };
        Report {
            machine: Machine {
                cpu_model: "Intel(R) Core(TM) i5-8259U".to_owned(),
                cpus: 4,
                memory_bytes: 6 << 30,
                kernel: "6.8.0".to_owned(),
            },
            postgresql_version: "18.1".to_owned(),
            pg_argus_version: "0.1.0".to_owned(),
            commit: "ef368aa".to_owned(),
            tier: TierName::Xs,
            seed: 42,
            pairs: vec![Pair {
                first: Arm::Without,
                load: Load::Rate,
                without: figures.clone(),
                with: Figures {
                    skipped_ticks: Some(0),
                    xids: Some(0),
                    ..figures
                },
            }],
            noise: Noise {
                tps_percent: 0.5,
                p99_latency_percent: 1.5,
            },
            saturation_noise: None,
            verdicts: vec![Verdict {
                target: Target::SkippedTicks,
                limit: Some(0.0),
                measured: Some(0.0),
                result: Outcome::Pass,
            }],
            faults: vec![Fault {
                name: "sigkill".to_owned(),
                pass_conditions: vec!["pg_argus exports again after the restart".to_owned()],
                result: Outcome::Pass,
            }],
            noisy: false,
            series_seen: 480,
        }
    }

    fn keys(value: &Value) -> Vec<&str> {
        let mut keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        keys
    }

    #[test]
    fn report_fields() {
        let json = serde_json::to_value(report()).unwrap();
        assert_eq!(
            keys(&json),
            [
                "commit",
                "faults",
                "machine",
                "noise",
                "noisy",
                "pairs",
                "pg_argus_version",
                "postgresql_version",
                "seed",
                "series_seen",
                "tier",
                "verdicts",
            ]
        );
        assert_eq!(
            keys(&json["machine"]),
            ["cpu_model", "cpus", "kernel", "memory_bytes"]
        );
        assert_eq!(json["tier"], "xs");
        assert_eq!(json["seed"], 42);
        assert_eq!(json["noisy"], false);
        assert_eq!(keys(&json["noise"]), ["p99_latency_percent", "tps_percent"]);
        // A tier with pairs at both loads has the noise at saturation too.
        let both = serde_json::to_value(Report {
            saturation_noise: Some(Noise {
                tps_percent: 4.0,
                p99_latency_percent: 9.0,
            }),
            ..report()
        })
        .unwrap();
        assert_eq!(both["saturation_noise"]["tps_percent"], 4.0);

        let pair = &json["pairs"][0];
        assert_eq!(keys(pair), ["first", "load", "with", "without"]);
        assert_eq!(pair["first"], "without");
        assert_eq!(pair["load"], "rate");
        let figures = [
            "collector_memory_bytes",
            "collector_run_p99_s",
            "cpu_all_share",
            "cpu_collectors_share",
            "cpu_error_s",
            "event_lag_p99_s",
            "failed_transactions",
            "launcher_memory_bytes",
            "longest_query_s",
            "p99_latency_s",
            "poller_cpu_share",
            "server_log_lag_p99_s",
            "skipped_ticks",
            "snapshot_send_s",
            "start_delay_p99_s",
            "tps",
            "xids",
        ];
        assert_eq!(keys(&pair["without"]), figures);
        assert_eq!(keys(&pair["with"]), figures);
        assert_eq!(pair["with"]["tps"], 100.0);
        assert_eq!(pair["with"]["xids"], 0);
        assert_eq!(pair["without"]["xids"], Value::Null);

        let verdict = &json["verdicts"][0];
        assert_eq!(keys(verdict), ["limit", "measured", "result", "target"]);
        assert_eq!(verdict["target"], "skipped_ticks");
        assert_eq!(verdict["result"], "pass");
        // One target per row of section 13.4.
        assert_eq!(Target::ALL.len(), 14);

        let fault = &json["faults"][0];
        assert_eq!(keys(fault), ["name", "pass_conditions", "result"]);
        assert_eq!(fault["name"], "sigkill");
        assert_eq!(
            fault["pass_conditions"][0],
            "pg_argus exports again after the restart"
        );

        let name = Regex::new(r"^[a-z]+-\d{8}T\d{6}Z\.json$").unwrap();
        let at = Date::from_calendar_date(2026, Month::November, 29)
            .unwrap()
            .with_time(Time::from_hms(23, 4, 5).unwrap())
            .assume_offset(UtcOffset::from_hms(1, 0, 0).unwrap());
        assert_eq!(file_name(TierName::Xs, at), "xs-20261129T220405Z.json");
        for tier in TierName::ALL {
            assert!(name.is_match(&file_name(tier, at)), "{tier}");
        }
        let dir = std::env::temp_dir().join(format!("xtask-report-{}", std::process::id()));
        let written = report().write(&dir, at).unwrap();
        assert_eq!(written, dir.join("target/stress/xs-20261129T220405Z.json"));
        let read: Value = serde_json::from_slice(&std::fs::read(&written).unwrap()).unwrap();
        assert_eq!(read, json);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
