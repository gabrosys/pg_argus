//! The hostile queries fault (section 13.5): for the fault window, the query
//! file of the faults holds queries in the database `postgres` that return a
//! million rows, read a 100 MB value, sleep past `pg_argus.query_timeout`,
//! fail, and call `set_config` to make the job's transaction read-write,
//! which PostgreSQL refuses with an `ERROR` once the transaction has a
//! snapshot (`check_transaction_read_only`). (A `set_config` of the role
//! fails with SQLSTATE 42501, which section 6.8 counts as `denied`.)
//!
//! The queries are removed at the end of the window, and their series must
//! be gone from the exports after the round that removes them.
//!
//! Pass conditions, from the self-metrics of the window and the export after
//! it: each hostile query runs and ends only as `capped`, `timeout` or
//! `error`; no other query ends so (or `denied`); the collector's private
//! memory stays under 64 MiB.

use super::driver::{self, Context};
use super::history::{get, has};
use super::{Condition, Name, s1};
use crate::measure::selfmetrics::RUNS;
use crate::stress::StressError;

/// The hostile queries.
pub const QUERIES: [&str; 5] = [
    "fault_rows",
    "fault_big",
    "fault_sleep",
    "fault_fail",
    "fault_set_config",
];

/// The outcomes that a hostile query may have.
const EXPECTED: [&str; 3] = ["capped", "timeout", "error"];

/// The outcomes that no other query may have.
const BAD: [&str; 4] = ["capped", "timeout", "error", "denied"];

/// The query file of the fault.
pub const FILE: &str = "\
fault_rows:
  query: \"SELECT g::text AS id, 1::float8 AS v FROM pg_catalog.generate_series(1, 1000000) g\"
  metrics:
    - id:
        usage: \"LABEL\"
        description: \"Row number\"
    - v:
        usage: \"GAUGE\"
        description: \"A million rows\"
fault_big:
  query: \"SELECT v AS big, 1::float8 AS one FROM public.fault_big\"
  metrics:
    - big:
        usage: \"LABEL\"
        description: \"A value of 100 MB\"
    - one:
        usage: \"GAUGE\"
        description: \"One\"
fault_sleep:
  query: \"SELECT 1::float8 AS v FROM pg_catalog.pg_sleep(20)\"
  metrics:
    - v:
        usage: \"GAUGE\"
        description: \"Sleeps past the query timeout\"
fault_fail:
  query: \"SELECT (1 / (pg_catalog.random() * 0)::int)::float8 AS v\"
  metrics:
    - v:
        usage: \"GAUGE\"
        description: \"Fails with a division by zero\"
fault_set_config:
  query: \"SELECT pg_catalog.set_config('transaction_read_only', 'off', false) AS r, 1::float8 AS v\"
  metrics:
    - r:
        usage: \"LABEL\"
        description: \"The setting\"
    - v:
        usage: \"GAUGE\"
        description: \"One\"
";

/// The outcomes of the window: per hostile query, its runs by outcome; and
/// the runs of the other queries with a bad outcome.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Seen {
    /// Per hostile query: runs with an expected outcome, and the others.
    pub hostile: Vec<(&'static str, f64, f64)>,
    /// Runs of other queries that ended badly, by query and outcome.
    pub others: Vec<(String, String, f64)>,
}

/// The row's conditions, without memory.
pub fn conditions(seen: &Seen) -> Vec<Condition> {
    let mut all: Vec<Condition> = seen
        .hostile
        .iter()
        .map(|(query, expected, other)| {
            Condition::new(
                format!("{query} ends as capped, timeout or error"),
                format!("{expected} runs so, {other} otherwise"),
                *expected >= 1.0 && *other == 0.0,
            )
        })
        .collect();
    let bad = seen.others.iter().map(|(_, _, n)| n).sum::<f64>().max(0.0);
    all.push(Condition::new(
        "for that query only: no other query ends capped, timeout, error or denied",
        format!("{bad} runs {:?}", seen.others),
        bad == 0.0,
    ));
    all
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    ctx.psql(
        "postgres",
        &[
            "DROP TABLE IF EXISTS public.fault_big",
            "CREATE TABLE public.fault_big AS SELECT pg_catalog.repeat('x', 104857600) AS v",
            &format!(
                "GRANT SELECT ON public.fault_big TO {}",
                crate::env::conf::ROLE
            ),
        ],
    )?;
    let file = ctx.fault_file()?;
    let observed = driver::observe(ctx, Name::HostileQueries, |env, deadline| {
        let reload = |text: &str| {
            driver::replace(&file, text)
                .map_err(|e| e.to_string())
                .and_then(|()| {
                    env.server()
                        .psql("postgres", &["SELECT pg_catalog.pg_reload_conf()"])
                        .map(drop)
                })
        };
        let added = reload(FILE);
        crate::interrupt::sleep_until(deadline);
        let at = super::history::unix_ns(std::time::SystemTime::now());
        let removed = reload("");
        driver::expect_queries_gone(env, &QUERIES, at);
        added.and(removed)
    })?;
    // Best effort: the table is the fault's own.
    let _ = ctx.psql("postgres", &["DROP TABLE IF EXISTS public.fault_big"]);
    let (from, to) = (observed.start.wall_ns, observed.end.wall_ns);
    // The runs of the window come with the export after it.
    let later = to.saturating_add(u64::try_from(ctx.interval().as_nanos()).unwrap_or(u64::MAX));
    let seen = ctx.env.with_history(|h| {
        let hostile = QUERIES
            .iter()
            .map(|query| {
                let of = |a: &[(String, String)]| has(a, "query", query);
                let expected = h.rise(
                    RUNS,
                    |a| of(a) && EXPECTED.iter().any(|o| has(a, "outcome", o)),
                    from,
                    later,
                );
                let other = h.rise(
                    RUNS,
                    |a| of(a) && !EXPECTED.iter().any(|o| has(a, "outcome", o)),
                    from,
                    later,
                );
                (*query, expected, other)
            })
            .collect();
        let mut others = Vec::new();
        for outcome in BAD {
            let mut by_query: std::collections::BTreeMap<String, f64> = Default::default();
            for export in h.exports_in(0, later) {
                for (name, attributes) in export.counters.keys() {
                    if name == RUNS
                        && has(attributes, "outcome", outcome)
                        && let Some(query) = get(attributes, "query")
                        && !QUERIES.contains(&query)
                    {
                        by_query.entry(query.to_owned()).or_default();
                    }
                }
            }
            for query in by_query.into_keys() {
                let rise = h.rise(
                    RUNS,
                    |a| has(a, "query", &query) && has(a, "outcome", outcome),
                    from,
                    later,
                );
                if rise > 0.0 {
                    others.push((query, outcome.to_owned(), rise));
                }
            }
        }
        Seen { hostile, others }
    });
    let mut all = conditions(&seen);
    all.push(driver::collector_memory(observed.measured.memory.as_ref()));
    if let Err(err) = &observed.injected {
        all.push(Condition::new(
            "the queries were added and removed",
            err.clone(),
            false,
        ));
    }
    all.extend(driver::common_of(
        ctx,
        Name::HostileQueries,
        &observed,
        &s1::Expected::default(),
    )?);
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;

    #[test]
    fn hostile_conditions() {
        let seen = Seen {
            hostile: QUERIES.iter().map(|q| (*q, 2.0, 0.0)).collect(),
            others: Vec::new(),
        };
        let all = conditions(&seen);
        assert_eq!(all.len(), 6);
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        let mut ok_run = seen.clone();
        ok_run.hostile[2].2 = 1.0;
        assert!(!conditions(&ok_run)[2].pass);
        let mut never = seen.clone();
        never.hostile[0].1 = 0.0;
        assert!(!conditions(&never)[0].pass);
        let other = Seen {
            others: vec![("pg_database".to_owned(), "timeout".to_owned(), 1.0)],
            ..seen
        };
        assert!(!conditions(&other)[5].pass);
        let parsed = argus_core::definition::parse_file(FILE.as_bytes());
        assert!(parsed.is_ok_and(|f| f.queries.len() == 5));
    }
}
