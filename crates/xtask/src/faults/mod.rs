//! The faults of design section 13.5 marked for pull requests whose phase
//! is built (phase 2), one module per row, and the checks that every fault
//! shares.
//!
//! # Runs
//!
//! The faults run after the comparison, or alone with `--fault-only`, on a
//! server with pg_argus that runs under `strace -f -e trace=clone,clone3`
//! (S2) and lists the query file of the faults, empty until a fault writes
//! it. After the tier's warm-up the harness records the reference: the
//! application load for the length of a fault window with the run's seed.
//! Each fault is then injected for [`INJECT`] under the same load and seed
//! and followed by [`RECOVER`] of recovery under the load, as the
//! pull-request suite asks.
//!
//! # Checks
//!
//! Every fault checks, besides the pass conditions of its row:
//! - S1, from the postmaster log of the fault and its recovery;
//! - S2, from the traces of the same time: no clone call with
//!   `CLONE_THREAD`, and at least one clone call, so that the trace is
//!   known to work;
//! - S5: the launcher's private memory under 96 MiB;
//! - S7: every pg_argus collector session in `pg_stat_activity` runs as the
//!   configured role, with at least one seen;
//! - delivery, by the per-export rule of the comparison: for a fault that
//!   cuts delivery by design (the endpoint, the delay, the name server, the
//!   signals and the stops), over the exports after the first accepted
//!   export that follows the fault window; for every other fault, over the
//!   exports of the fault window and its recovery. The series of what a
//!   fault removes, the databases that the churn drops and the queries that
//!   a fault takes out of its query file, must be gone from the exports
//!   after the round that removes them ([`gone_after`]); a point of one
//!   after that fails the delivery;
//! - unless the fault stops the server or restarts every backend: no
//!   application transaction fails during the fault or its recovery, and
//!   the fault window has at least 99 % of the transactions of the
//!   reference.
//!
//! # Draw
//!
//! `--faults pr` draws two faults from the run seed among those that the
//! machine can inject; the name server fault only inside a container,
//! recognised by its `/.dockerenv`, where the harness may replace
//! `/etc/resolv.conf` and serve the names itself.

pub mod churn;
pub mod delay;
pub mod dns;
pub mod driver;
pub mod endpoint;
pub mod history;
pub mod hostile;
pub mod lock;
pub mod nameserver;
pub mod no_slots;
pub mod s1;
pub mod s2;
pub mod sigkill;
pub mod sigterm;
pub mod stop;
pub mod swap;

use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use otlp_receiver::Series;

use crate::load::{LoadResult, RATE_TOLERANCE};

/// How long a fault is injected in the pull-request suite (section 13.5).
pub const INJECT: Duration = Duration::from_secs(60);

/// How long the recovery after a fault lasts in the pull-request suite.
pub const RECOVER: Duration = Duration::from_secs(120);

/// The faults that the pull-request draw picks.
pub const DRAWN: usize = 2;

/// `pg_argus.plan_interval` by default (design section 5).
pub const PLAN_INTERVAL: Duration = Duration::from_secs(30);

/// What the time after which a removed series must be gone allows besides
/// the round that removes it: the run and the start of a collector, and the
/// second check of a changed query file one second after a reload
/// (section 6.5).
pub const GONE_MARGIN: Duration = Duration::from_secs(5);

/// The export time, in nanoseconds since the Unix epoch, after which a
/// series removed at `removed_ns` must be gone, when the round that removes
/// it comes within `round`.
pub fn gone_after(removed_ns: u64, round: Duration) -> u64 {
    let wait = round.saturating_add(GONE_MARGIN);
    removed_ns.saturating_add(u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX))
}

/// Whether `series` belongs to the database `name`: by its `datname`
/// attribute, a query's, or its `database` attribute, a self-metric's.
pub fn of_database(series: &Series, name: &str) -> bool {
    series.attribute("datname") == Some(name) || series.attribute("database") == Some(name)
}

/// Whether `series` belongs to the query `query` of a server whose
/// `pg_argus.metric_prefix` is `prefix`: a metric `<prefix>_<query>_*`, or
/// a self-metric with that `query` attribute.
pub fn of_query(series: &Series, prefix: &str, query: &str) -> bool {
    series.attribute("query") == Some(query)
        || series
            .name
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_prefix('_'))
            .and_then(|rest| rest.strip_prefix(query))
            .is_some_and(|rest| rest.starts_with('_'))
}

/// The file that Docker creates at the root of a container.
const CONTAINER_MARK: &str = "/.dockerenv";

/// A fault of section 13.5.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Name {
    /// The endpoint refuses, hangs, resets, answers 429 or 503, or is
    /// limited to 1 Mbit/s.
    Endpoint,
    /// Responses delayed by 200 ms, 5 s on tier S.
    Delay,
    /// The name server is dead or slow.
    Dns,
    /// SIGTERM of a random pg_argus process every second.
    Sigterm,
    /// SIGKILL of a pg_argus process.
    Sigkill,
    /// Fast and immediate stops, and SIGKILL of every server process.
    Stop,
    /// Every background-worker slot taken by parallel query workers.
    NoSlots,
    /// Databases created and dropped every second, DDL in hot databases.
    Churn,
    /// `AccessExclusiveLock` on a table that a query reads.
    Lock,
    /// Queries that return a million rows or 100 MB values, sleep, fail or
    /// call `set_config`.
    HostileQueries,
    /// The query file replaced every 5 s, half of the versions broken.
    QueryFileSwap,
}

impl Name {
    /// Every fault, in the order of section 13.5.
    pub const ALL: [Self; 11] = [
        Self::Endpoint,
        Self::Delay,
        Self::Dns,
        Self::Sigterm,
        Self::Sigkill,
        Self::Stop,
        Self::NoSlots,
        Self::Churn,
        Self::Lock,
        Self::HostileQueries,
        Self::QueryFileSwap,
    ];

    /// The name that `--faults` takes.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Endpoint => "endpoint",
            Self::Delay => "delay",
            Self::Dns => "dns",
            Self::Sigterm => "sigterm",
            Self::Sigkill => "sigkill",
            Self::Stop => "stop",
            Self::NoSlots => "no_slots",
            Self::Churn => "churn",
            Self::Lock => "lock",
            Self::HostileQueries => "hostile_queries",
            Self::QueryFileSwap => "query_file_swap",
        }
    }

    /// Whether section 13.5 marks the fault for pull requests. Every fault
    /// here is of phase 2 and marked.
    pub fn pull_request(self) -> bool {
        true
    }

    /// Whether the fault needs a container: it replaces
    /// `/etc/resolv.conf`.
    pub fn needs_container(self) -> bool {
        self == Self::Dns
    }

    /// Whether the fault stops the server or restarts every backend, so
    /// that application transactions fail by design.
    pub fn stops_server(self) -> bool {
        matches!(self, Self::Sigkill | Self::Stop)
    }

    /// Whether the fault cuts the delivery of metrics by design: it acts on
    /// the endpoint, its answers or its name, or ends pg_argus processes.
    pub fn cuts_delivery(self) -> bool {
        matches!(
            self,
            Self::Endpoint | Self::Delay | Self::Dns | Self::Sigterm | Self::Sigkill | Self::Stop
        )
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Name {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|name| name.as_str() == text)
            .ok_or_else(|| {
                let names: Vec<&str> = Self::ALL.iter().map(|n| n.as_str()).collect();
                format!(
                    "unknown fault {text:?}: expected one of {}",
                    names.join(", ")
                )
            })
    }
}

/// Whether the harness runs in a container.
pub fn in_container() -> bool {
    Path::new(CONTAINER_MARK).exists()
}

/// The faults that the machine can inject: the name server fault only in
/// a container.
fn injectable(in_container: bool) -> impl Iterator<Item = Name> {
    Name::ALL
        .into_iter()
        .filter(move |name| in_container || !name.needs_container())
}

/// The [`DRAWN`] faults of the pull-request suite, from `seed`.
pub fn draw(seed: u64, in_container: bool) -> Vec<Name> {
    let mut pool: Vec<Name> = injectable(in_container)
        .filter(|name| name.pull_request())
        .collect();
    fastrand::Rng::with_seed(seed).shuffle(&mut pool);
    pool.truncate(DRAWN);
    pool
}

/// The line that a run prints for a draw.
pub fn draw_line(seed: u64, drawn: &[Name]) -> String {
    let names: Vec<&str> = drawn.iter().map(|n| n.as_str()).collect();
    format!("faults drawn from seed {seed}: {}", names.join(", "))
}

/// The faults of a run, and those skipped with the reason.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// The faults to inject, in order.
    pub run: Vec<Name>,
    /// The faults named that the machine cannot inject.
    pub skipped: Vec<(Name, String)>,
}

/// What `--faults` asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selection {
    /// No fault.
    None,
    /// [`DRAWN`] faults drawn from the seed.
    Pr,
    /// Every fault that the machine can inject.
    All,
    /// These faults.
    Named(Vec<String>),
}

impl FromStr for Selection {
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

fn skip_reason(name: Name) -> String {
    format!("{name}: not built here: it runs only inside a container, which {CONTAINER_MARK} marks")
}

/// The faults of `selection` for a run with `seed`.
pub fn plan(selection: &Selection, seed: u64, in_container: bool) -> Result<Plan, String> {
    match selection {
        Selection::None => Ok(Plan::default()),
        Selection::Pr => Ok(Plan {
            run: draw(seed, in_container),
            skipped: Vec::new(),
        }),
        Selection::All => Ok(Plan {
            run: injectable(in_container).collect(),
            skipped: Name::ALL
                .into_iter()
                .filter(|name| !in_container && name.needs_container())
                .map(|name| (name, skip_reason(name)))
                .collect(),
        }),
        Selection::Named(names) => {
            let mut plan = Plan::default();
            for text in names {
                let name: Name = text.parse()?;
                if plan.run.contains(&name) {
                    continue;
                }
                if !in_container && name.needs_container() {
                    plan.skipped.push((name, skip_reason(name)));
                } else {
                    plan.run.push(name);
                }
            }
            Ok(plan)
        }
    }
}

/// One pass condition and whether it held.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Condition {
    /// The condition, with the spec's figure.
    pub what: String,
    /// What the harness measured.
    pub measured: String,
    /// Whether it held.
    pub pass: bool,
}

impl Condition {
    /// A condition `what`, `measured`, that holds when `pass`.
    pub fn new(what: impl Into<String>, measured: impl Into<String>, pass: bool) -> Self {
        Self {
            what: what.into(),
            measured: measured.into(),
            pass,
        }
    }
}

impl fmt::Display for Condition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {}: {}",
            self.what,
            self.measured,
            if self.pass { "pass" } else { "FAIL" }
        )
    }
}

/// The TPS rule of section 13.5: no application
/// transaction fails during the fault window or the recovery, and the fault
/// window has at least [`RATE_TOLERANCE`] of the `reference` transactions.
pub fn tps_rule(
    reference: u64,
    window: &Result<LoadResult, String>,
    recovery: &Result<LoadResult, String>,
) -> Condition {
    let what = format!(
        "no application transaction fails; fault window at least {:.0} % of the {reference} transactions without the fault, same seed",
        RATE_TOLERANCE * 100.0
    );
    match (window, recovery) {
        (Ok(window), Ok(recovery)) => {
            let floor = RATE_TOLERANCE * reference as f64;
            Condition::new(
                what,
                format!(
                    "{} transactions ({:.2} %), {} failed in the window, {} failed in the recovery",
                    window.transactions,
                    if reference > 0 {
                        window.transactions as f64 * 100.0 / reference as f64
                    } else {
                        0.0
                    },
                    window.failed,
                    recovery.failed
                ),
                reference > 0
                    && window.failed == 0
                    && recovery.failed == 0
                    && window.transactions as f64 >= floor,
            )
        }
        (Err(err), _) | (_, Err(err)) => Condition::new(what, format!("load: {err}"), false),
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use std::collections::HashSet;

    use super::*;

    #[test]
    fn pr_draw() {
        let mut seen = HashSet::new();
        for seed in 0..500_u64 {
            let drawn = draw(seed, false);
            assert_eq!(drawn.len(), DRAWN, "seed {seed}");
            assert_ne!(drawn[0], drawn[1], "seed {seed}");
            assert!(!drawn.contains(&Name::Dns), "seed {seed}: {drawn:?}");
            // The same seed draws the same faults.
            assert_eq!(draw(seed, false), drawn);
            seen.extend(drawn);
        }
        // Every fault but the name server's comes up.
        assert_eq!(seen.len(), Name::ALL.len() - 1);
        // In a container the name server fault is drawn too.
        assert!((0..500_u64).any(|seed| draw(seed, true).contains(&Name::Dns)));
        assert_eq!(
            draw_line(42, &[Name::Lock, Name::NoSlots]),
            "faults drawn from seed 42: lock, no_slots"
        );
    }

    #[test]
    fn plans() {
        assert_eq!(plan(&Selection::None, 1, false), Ok(Plan::default()));
        let all = plan(&Selection::All, 1, false).unwrap_or_default();
        assert_eq!(all.run.len(), 10);
        assert_eq!(all.skipped.len(), 1);
        assert!(all.skipped[0].1.contains("not built here"), "{all:?}");
        assert!(all.skipped[0].1.contains("/.dockerenv"), "{all:?}");
        assert_eq!(plan(&Selection::All, 1, true).map(|p| p.run.len()), Ok(11));
        let named = Selection::Named(vec!["lock".into(), "dns".into(), "lock".into()]);
        let named = plan(&named, 1, false).unwrap_or_default();
        assert_eq!(named.run, [Name::Lock]);
        assert_eq!(named.skipped.len(), 1);
        let unknown = plan(&Selection::Named(vec!["lok".into()]), 1, false);
        assert!(unknown.is_err_and(|e| e.contains("query_file_swap")));
        for name in Name::ALL {
            assert_eq!(name.as_str().parse(), Ok(name));
        }
    }

    fn load(transactions: u64, failed: u64) -> Result<LoadResult, String> {
        Ok(LoadResult {
            transactions,
            failed,
            aborted_clients: 0,
            seconds: 60,
            tps: transactions as f64 / 60.0,
            p99_latency_s: None,
        })
    }

    #[test]
    fn removed_series() {
        let series = |name: &str, attributes: &[(&str, &str)]| Series {
            name: name.to_owned(),
            resource: Vec::new(),
            attributes: attributes
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        };
        assert!(of_database(
            &series(
                "argus_pg_database_size_bytes",
                &[("datname", "fault_churn_3")]
            ),
            "fault_churn_3"
        ));
        assert!(of_database(
            &series(
                "argus_self_query_runs_total",
                &[("database", "fault_churn_3")]
            ),
            "fault_churn_3"
        ));
        assert!(!of_database(
            &series(
                "argus_pg_database_size_bytes",
                &[("datname", "fault_churn_31")]
            ),
            "fault_churn_3"
        ));
        assert!(of_query(
            &series("argus_fault_lock_rows", &[]),
            "argus",
            "fault_lock"
        ));
        assert!(of_query(
            &series("argus_self_query_runs_total", &[("query", "fault_lock")]),
            "argus",
            "fault_lock"
        ));
        assert!(!of_query(
            &series("argus_fault_lock2_rows", &[]),
            "argus",
            "fault_lock"
        ));
        assert!(!of_query(
            &series("argus_fault_lock", &[]),
            "argus",
            "fault_lock"
        ));
        assert_eq!(gone_after(1_000, Duration::from_secs(30)), 35_000_001_000);
    }

    #[test]
    fn tps_rule_at_99_percent() {
        // 99 % of 6000 is 5940.
        assert!(tps_rule(6000, &load(5940, 0), &load(12_000, 0)).pass);
        assert!(!tps_rule(6000, &load(5939, 0), &load(12_000, 0)).pass);
        assert!(!tps_rule(6000, &load(6000, 1), &load(12_000, 0)).pass);
        assert!(!tps_rule(6000, &load(6000, 0), &load(12_000, 1)).pass);
        assert!(!tps_rule(0, &load(6000, 0), &load(12_000, 0)).pass);
        assert!(!tps_rule(6000, &Err("pgbench".into()), &load(1, 0)).pass);
        let shown = tps_rule(6000, &load(5940, 0), &load(1, 0)).to_string();
        assert!(shown.ends_with(": pass"), "{shown}");
        assert!(shown.contains("99.00 %"), "{shown}");
    }
}
