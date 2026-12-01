//! Tier files, `tools/stress/tiers/<tier>.toml` (design section 13.3).
//!
//! The tiers differ only in these files. Durations are in seconds.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// The name of a tier, as `--tier` takes it and the file names carry it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum TierName {
    /// A development machine and the XS suite.
    Xs,
    /// Default queries over 10 databases.
    S,
    /// 100 databases, 400 000 series.
    M,
    /// 500 databases, 500 000 series.
    L,
    /// 1 000 databases, then shorter intervals until runs are skipped.
    Xl,
}

impl TierName {
    /// Every tier, smallest first.
    pub const ALL: [Self; 5] = [Self::Xs, Self::S, Self::M, Self::L, Self::Xl];

    /// The name in file names and the report.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Xs => "xs",
            Self::S => "s",
            Self::M => "m",
            Self::L => "l",
            Self::Xl => "xl",
        }
    }
}

impl fmt::Display for TierName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The file of tier `name` under the workspace `root`.
pub fn path(root: &Path, name: TierName) -> PathBuf {
    root.join("tools/stress/tiers").join(format!("{name}.toml"))
}

/// One tier file.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    /// Databases created besides the server's own.
    pub databases: u32,
    /// Tables in each database.
    pub tables: u32,
    /// The metric queries of pg_argus.
    pub queries: QuerySet,
    /// Interval of every query.
    pub interval_s: u32,
    /// Series that the queries are expected to produce.
    pub series: u64,
    /// `pgbench` rate limit over all hot databases, in transactions per second.
    pub rate_tps: u32,
    /// Whether the tier also runs at saturation, without a rate limit.
    pub saturation: bool,
    /// `pgbench` clients over all hot databases.
    pub clients: u32,
    /// Databases that get the application load.
    pub hot_databases: u32,
    /// Share of the clients that reconnect for every transaction.
    pub reconnecting_share: Share,
    /// Pairs of runs without and with pg_argus.
    pub pairs: u32,
    /// Length of each run of a pair.
    pub pair_length_s: u32,
    /// Load before the first measured run.
    pub warm_up_s: u32,
    /// pg_argus settings raised for the tier.
    #[serde(default)]
    pub limits: Limits,
    /// Runs and loads that the tier adds.
    pub switches: Switches,
    /// Rates of the event and server log loads, used when they are on.
    #[serde(default)]
    pub extra_load: ExtraLoad,
}

/// The metric queries of a tier.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum QuerySet {
    /// `config/manager/default-monitoring.yaml` of the checkout of the default queries.
    CnpgDefault,
    /// Queries that the harness writes.
    Generated {
        /// Queries that run in every database.
        per_database: u32,
        /// Queries that run in one database and read the whole cluster.
        cluster_wide: u32,
    },
}

/// A fraction, `numerator / denominator`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Share {
    /// Above the line.
    pub numerator: u32,
    /// Below the line, not 0.
    pub denominator: u32,
}

/// pg_argus settings; an absent one keeps its default.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// `pg_argus.max_series_total`.
    pub max_series_total: Option<u64>,
    /// `pg_argus.max_databases`.
    pub max_databases: Option<u64>,
    /// `pg_argus.max_collectors`.
    pub max_collectors: Option<u64>,
    /// `pg_argus.max_rows_per_query`.
    pub max_rows_per_query: Option<u64>,
    /// `pg_argus.max_series_per_query`.
    pub max_series_per_query: Option<u64>,
    /// `pg_argus.max_snapshot_bytes`, in bytes.
    pub max_snapshot_bytes: Option<u64>,
}

/// Runs and loads that a tier adds to its comparison.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Switches {
    /// A separate run with hostile tables and queries.
    pub hostile: bool,
    /// A separate run against the OpenTelemetry Collector.
    pub collector: bool,
    /// Database and table churn.
    pub churn: bool,
    /// Shorter intervals until runs are skipped.
    pub interval_search: bool,
    /// The event load.
    pub events: bool,
    /// The server log load.
    pub server_logs: bool,
}

/// Rates of the event and server log loads.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtraLoad {
    /// Event rows per second.
    pub event_rows_per_s: Option<u32>,
    /// Server log records per second.
    pub server_log_records_per_s: Option<u32>,
}

/// A tier file that cannot be used.
#[derive(Debug)]
pub enum TierError {
    /// The file cannot be read.
    Read(PathBuf, io::Error),
    /// The file is not a tier: bad TOML, a missing or unknown key.
    Parse(PathBuf, toml::de::Error),
    /// The values do not make a tier.
    Invalid(PathBuf, &'static str),
}

impl fmt::Display for TierError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(path, err) => write!(f, "{}: {err}", path.display()),
            Self::Parse(path, err) => write!(f, "{}: {err}", path.display()),
            Self::Invalid(path, why) => write!(f, "{}: {why}", path.display()),
        }
    }
}

impl std::error::Error for TierError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read(_, err) => Some(err),
            Self::Parse(_, err) => Some(err),
            Self::Invalid(..) => None,
        }
    }
}

impl Tier {
    /// Reads and checks the tier file at `path`.
    pub fn load(path: &Path) -> Result<Self, TierError> {
        let text =
            std::fs::read_to_string(path).map_err(|err| TierError::Read(path.to_owned(), err))?;
        Self::parse(&text, path)
    }

    /// Parses and checks `text`, the content of the tier file at `path`.
    pub fn parse(text: &str, path: &Path) -> Result<Self, TierError> {
        let tier: Self =
            toml::from_str(text).map_err(|err| TierError::Parse(path.to_owned(), err))?;
        tier.check()
            .map_err(|why| TierError::Invalid(path.to_owned(), why))?;
        Ok(tier)
    }

    fn check(&self) -> Result<(), &'static str> {
        let counts = [
            self.databases,
            self.tables,
            self.interval_s,
            self.rate_tps,
            self.clients,
            self.hot_databases,
            self.pairs,
            self.pair_length_s,
        ];
        if counts.contains(&0) {
            return Err(
                "databases, tables, interval_s, rate_tps, clients, hot_databases, pairs and pair_length_s must be above 0",
            );
        }
        if self.hot_databases > self.databases {
            return Err("hot_databases exceeds databases");
        }
        let share = self.reconnecting_share;
        if share.denominator == 0 || share.numerator > share.denominator {
            return Err("reconnecting_share must be a fraction from 0 to 1");
        }
        if let QuerySet::Generated {
            per_database: 0,
            cluster_wide: 0,
        } = self.queries
        {
            return Err("generated queries need at least one query");
        }
        if self.switches.events || self.switches.server_logs {
            return Err("the event and server log loads are not built in phase 2");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::panic,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;

    fn root() -> PathBuf {
        crate::workspace_root().unwrap()
    }

    fn load(name: TierName) -> Tier {
        Tier::load(&path(&root(), name)).unwrap()
    }

    const QUARTER: Share = Share {
        numerator: 1,
        denominator: 4,
    };

    const GENERATED: QuerySet = QuerySet::Generated {
        per_database: 10,
        cluster_wide: 40,
    };

    fn switches(hostile: bool, collector: bool, churn: bool, interval_search: bool) -> Switches {
        Switches {
            hostile,
            collector,
            churn,
            interval_search,
            events: false,
            server_logs: false,
        }
    }

    fn extra(event_rows_per_s: u32, server_log_records_per_s: u32) -> ExtraLoad {
        ExtraLoad {
            event_rows_per_s: Some(event_rows_per_s),
            server_log_records_per_s: Some(server_log_records_per_s),
        }
    }

    #[test]
    fn tiers_parse() {
        let xs = Tier {
            databases: 2,
            tables: 10,
            queries: QuerySet::CnpgDefault,
            interval_s: 30,
            series: 500,
            rate_tps: 100,
            saturation: false,
            clients: 20,
            hot_databases: 2,
            reconnecting_share: QUARTER,
            pairs: 2,
            pair_length_s: 60,
            warm_up_s: 30,
            limits: Limits::default(),
            switches: switches(false, false, false, false),
            extra_load: extra(10, 10),
        };
        let s = Tier {
            databases: 10,
            tables: 50,
            series: 5_000,
            rate_tps: 1_000,
            saturation: true,
            clients: 200,
            hot_databases: 10,
            pairs: 5,
            pair_length_s: 300,
            warm_up_s: 60,
            extra_load: extra(100, 100),
            ..xs.clone()
        };
        let m = Tier {
            databases: 100,
            tables: 200,
            queries: GENERATED,
            interval_s: 15,
            series: 400_000,
            hot_databases: 20,
            switches: switches(true, true, false, false),
            extra_load: extra(1_000, 2_000),
            ..s.clone()
        };
        let l = Tier {
            databases: 500,
            tables: 50,
            interval_s: 30,
            series: 500_000,
            switches: switches(false, false, false, false),
            extra_load: extra(1_000, 10_000),
            ..m.clone()
        };
        let xl = Tier {
            databases: 1_000,
            tables: 20,
            series: 400_000,
            saturation: false,
            switches: switches(false, false, true, true),
            extra_load: ExtraLoad::default(),
            ..l.clone()
        };
        for (name, expected) in [
            (TierName::Xs, xs),
            (TierName::S, s),
            (TierName::M, m),
            (TierName::L, l),
            (TierName::Xl, xl),
        ] {
            assert_eq!(load(name), expected, "tier {name}");
        }
    }

    #[test]
    fn phase2_switches() {
        for name in TierName::ALL {
            let tier = load(name);
            assert!(!tier.switches.events, "tier {name}: event load on");
            assert!(
                !tier.switches.server_logs,
                "tier {name}: server log load on"
            );
        }
    }

    #[test]
    fn unknown_key_rejected() {
        let file = path(&root(), TierName::Xs);
        let text = std::fs::read_to_string(&file).unwrap();
        let top = format!("bogus_key = 1\n{text}");
        let nested = text.replace("[limits]", "[limits]\nmax_bogus = 1");
        assert_ne!(nested, text);
        for (text, key) in [(top, "bogus_key"), (nested, "max_bogus")] {
            match Tier::parse(&text, &file) {
                Ok(_) => panic!("{key} accepted"),
                Err(err) => {
                    let message = err.to_string();
                    assert!(message.contains(key), "{message}");
                }
            }
        }
    }
}
