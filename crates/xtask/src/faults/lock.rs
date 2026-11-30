//! The lock fault (section 13.5): a session holds `AccessExclusiveLock` on
//! a table that a query reads, for the fault window. The query is the
//! fault's own, `fault_lock` in the database `postgres`, added to the query
//! file of the faults once the lock is held, so that every run of it in the
//! window meets the lock.
//!
//! The query is removed at the end of the window, and its series must be
//! gone from the exports after the round that removes it.
//!
//! Pass conditions, from the self-metrics of the exports in the window:
//! the query ends as `timeout`, never otherwise, after `lock_timeout`: its
//! last duration is at least `pg_argus.lock_timeout` (1 s) and below
//! `pg_argus.query_timeout` (10 s), the statement timer; the other queries
//! of the run, those of `postgres`, end `ok`.

use std::thread;
use std::time::{Duration, Instant, SystemTime};

use super::driver::{self, Context, hold, release};
use super::history::{get, has, unix_ns};
use super::{Condition, Name, s1};
use crate::measure::selfmetrics::{LAST_DURATION, RUNS};
use crate::stress::StressError;

/// The query name.
pub const QUERY: &str = "fault_lock";

/// `pg_argus.lock_timeout` by default, in seconds.
pub const LOCK_TIMEOUT_S: f64 = 1.0;

/// `pg_argus.query_timeout` by default, in seconds.
pub const QUERY_TIMEOUT_S: f64 = 10.0;

const APP: &str = "fault_lock";

/// The query file with the query.
pub const FILE: &str = "\
fault_lock:
  query: \"SELECT count(*)::float8 AS rows FROM public.fault_lock_target\"
  metrics:
    - rows:
        usage: \"GAUGE\"
        description: \"Rows of the table that the fault locks\"
";

const LOCKED: &str = "SELECT count(*) FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_class c ON c.oid = l.relation \
    WHERE c.relname = 'fault_lock_target' AND l.mode = 'AccessExclusiveLock' AND l.granted";

/// What the self-metrics of the window give.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Seen {
    /// Runs of the query ending `timeout`.
    pub timeouts: f64,
    /// Runs of the query ending otherwise.
    pub others_of_query: f64,
    /// Its last durations.
    pub durations: Vec<f64>,
    /// Runs of the other queries of `postgres` that did not end `ok`.
    pub not_ok: f64,
}

/// The row's conditions.
pub fn conditions(seen: &Seen) -> Vec<Condition> {
    let in_range = |d: &f64| (LOCK_TIMEOUT_S..QUERY_TIMEOUT_S).contains(d);
    vec![
        Condition::new(
            "the query reading the locked table ends as timeout",
            format!(
                "{} timeout runs, {} otherwise",
                seen.timeouts, seen.others_of_query
            ),
            seen.timeouts >= 1.0 && seen.others_of_query == 0.0,
        ),
        Condition::new(
            "it ends after lock_timeout (1 s), before query_timeout (10 s)",
            format!("last durations {:?} s", seen.durations),
            !seen.durations.is_empty() && seen.durations.iter().all(in_range),
        ),
        Condition::new(
            "the other queries of the run end ok",
            format!("{} runs of other queries of postgres not ok", seen.not_ok),
            seen.not_ok == 0.0,
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    ctx.psql(
        "postgres",
        &[
            "DROP TABLE IF EXISTS public.fault_lock_target",
            "CREATE TABLE public.fault_lock_target AS SELECT 1 AS id",
            &format!(
                "GRANT SELECT ON public.fault_lock_target TO {}",
                crate::env::conf::ROLE
            ),
        ],
    )?;
    let file = ctx.fault_file()?;
    let observed = driver::observe(ctx, Name::Lock, |env, deadline| {
        let server = env.server();
        let holder = hold(
            server,
            "postgres",
            APP,
            "BEGIN; LOCK TABLE public.fault_lock_target IN ACCESS EXCLUSIVE MODE; SELECT pg_catalog.pg_sleep(3600)",
        );
        let held = Instant::now();
        while held.elapsed() < Duration::from_secs(10)
            && server.psql("postgres", &[LOCKED]).map(|n| n.trim() == "1") != Ok(true)
        {
            thread::sleep(Duration::from_millis(50));
        }
        let locked = unix_ns(SystemTime::now());
        let added = driver::replace(&file, FILE)
            .map_err(|e| e.to_string())
            .and_then(|()| {
                server
                    .psql("postgres", &["SELECT pg_catalog.pg_reload_conf()"])
                    .map(drop)
            });
        crate::interrupt::sleep_until(deadline);
        let released = unix_ns(SystemTime::now());
        release(server, APP, holder.into_iter().collect());
        // Removed at the end of the window, so that the recovery shows its
        // series gone.
        let removed = unix_ns(SystemTime::now());
        let removal = driver::replace(&file, "")
            .map_err(|e| e.to_string())
            .and_then(|()| {
                server
                    .psql("postgres", &["SELECT pg_catalog.pg_reload_conf()"])
                    .map(drop)
            });
        driver::expect_queries_gone(env, &[QUERY], removed);
        (locked, released, added.and(removal))
    })?;
    let (locked, released, added) = observed.injected.clone();
    let seen = ctx.env.with_history(|h| {
        let ours = |a: &[(String, String)]| has(a, "query", QUERY);
        Seen {
            timeouts: h.rise(
                RUNS,
                |a| ours(a) && has(a, "outcome", "timeout"),
                locked,
                released,
            ),
            others_of_query: h.rise(
                RUNS,
                |a| ours(a) && !has(a, "outcome", "timeout"),
                locked,
                released,
            ),
            durations: h
                .gauges(LAST_DURATION, ours, locked, released)
                .into_iter()
                .map(|(_, _, v)| v)
                .collect(),
            not_ok: h.rise(
                RUNS,
                |a| !ours(a) && get(a, "database") == Some("postgres") && !has(a, "outcome", "ok"),
                locked,
                released,
            ),
        }
    });
    let mut all = conditions(&seen);
    if let Err(err) = added {
        all.push(Condition::new(
            "the query was added and removed",
            err,
            false,
        ));
    }
    all.extend(driver::common_of(
        ctx,
        Name::Lock,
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
    fn lock_conditions() {
        let seen = Seen {
            timeouts: 3.0,
            others_of_query: 0.0,
            durations: vec![1.002, 1.01],
            not_ok: 0.0,
        };
        assert!(conditions(&seen).iter().all(|c| c.pass));
        let ok_run = Seen {
            others_of_query: 1.0,
            ..seen.clone()
        };
        assert!(!conditions(&ok_run)[0].pass);
        let statement = Seen {
            durations: vec![10.0],
            ..seen.clone()
        };
        assert!(!conditions(&statement)[1].pass);
        let early = Seen {
            durations: vec![0.5],
            ..seen.clone()
        };
        assert!(!conditions(&early)[1].pass);
        let other = Seen {
            not_ok: 1.0,
            ..seen.clone()
        };
        assert!(!conditions(&other)[2].pass);
        assert!(!conditions(&Seen::default())[0].pass);
    }
}
