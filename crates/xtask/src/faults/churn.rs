//! The churn fault (section 13.5, S4): every second a database is created
//! and the one created a second before is dropped, and each hot database
//! gets a table, an index and a partitioned table with one partition. A drop
//! that fails is tried again the next second; at the end every database
//! and table of the fault is dropped.
//!
//! Pass conditions: no drop fails because of pg_argus (SQLSTATE 55006, the
//! database "is being accessed by other users": only collectors connect to
//! these databases) on PostgreSQL 19, and on 16 to 18 only while one query
//! outlasts the run budget (`pg_argus.collector_run_budget`, 4 s by
//! default): a sample of `pg_stat_activity` taken while that drop ran saw
//! an active pg_argus query older than the run budget; every drop succeeds
//! in the end; the DDL succeeds; every run ends within the deadlines of
//! section 3.3: no collector lives longer than 10 s to connect plus the run
//! budget, twice `pg_argus.query_timeout` (10 s) and 10 s, 44 s.
//!
//! The series of each database dropped must be gone from the exports after
//! the planning round that deletes its entries and the next run of the
//! queries that list it ([`super::gone_after`]); the delivery check counts
//! a point of one after that.

use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use argus_core::clock::Mono;

use super::driver::{self, Context};
use super::history::unix_ns;
use super::{Condition, Name, PLAN_INTERVAL, s1};
use crate::env::Environment;
use crate::measure::cpu::Record;
use crate::measure::longest::Sampled;
use crate::measure::procfs::Kind;
use crate::stress::StressError;

/// `pg_argus.collector_run_budget` by default.
pub const RUN_BUDGET_S: f64 = 4.0;

/// The longest life of a collector under the deadlines of section 3.3 with
/// the default settings: 10 + 4 + 2 × 10 + 10 s.
pub const DEADLINE: Duration = Duration::from_secs(44);

/// The words of the error of a drop that another session holds up.
const IN_USE: &str = "is being accessed by other users";

/// A drop that failed.
#[derive(Clone, Debug, PartialEq)]
pub struct Failed {
    /// When it was sent.
    pub from: Mono,
    /// When it failed.
    pub to: Mono,
    /// The error.
    pub error: String,
}

/// What the injector did.
#[derive(Clone, Debug, Default)]
pub struct Injected {
    /// Databases created.
    pub created: u64,
    /// Drops that succeeded.
    pub dropped: u64,
    /// Drops that failed.
    pub failed: Vec<Failed>,
    /// Databases of the fault left after the cleanup.
    pub left: Vec<String>,
    /// DDL statements in the hot databases that failed, with the error.
    pub ddl_failed: Vec<String>,
}

fn database(n: u64) -> String {
    format!("fault_churn_{n}")
}

/// The DDL of second `n` in a hot database.
fn ddl(n: u64) -> [String; 4] {
    [
        format!("CREATE TABLE public.fault_churn_t_{n} (id integer)"),
        format!("CREATE INDEX ON public.fault_churn_t_{n} (id)"),
        format!("CREATE TABLE public.fault_churn_p_{n} (id integer) PARTITION BY RANGE (id)"),
        format!(
            "CREATE TABLE public.fault_churn_p_{n}_1 PARTITION OF public.fault_churn_p_{n} FOR VALUES FROM (0) TO (100)"
        ),
    ]
}

/// Drops the tables of the fault in a hot database.
const CLEANUP: &str = "DO $$DECLARE r record; BEGIN \
    FOR r IN SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    WHERE n.nspname = 'public' AND c.relname LIKE 'fault\\_churn\\_%' AND c.relkind IN ('r', 'p') AND NOT c.relispartition LOOP \
    EXECUTE pg_catalog.format('DROP TABLE IF EXISTS public.%I CASCADE', r.relname); END LOOP; END$$";

/// The row's conditions, with `sampled` the `pg_stat_activity` samples of
/// the fault window.
pub fn conditions(
    injected: &Injected,
    major: u32,
    sampled: Option<&Sampled>,
    records: &[Record],
) -> Vec<Condition> {
    let ours: Vec<&Failed> = injected
        .failed
        .iter()
        .filter(|f| f.error.contains(IN_USE))
        .collect();
    let others = injected.failed.len().saturating_sub(ours.len());
    // Each drop held up while a pg_argus query older than the run budget
    // was active, by a sample taken while the drop ran.
    let outlasted = |f: &Failed| sampled.is_some_and(|s| s.older_than(RUN_BUDGET_S, f.from, f.to));
    let unexcused = ours.iter().filter(|f| !outlasted(f)).count();
    let allowed = major < 19 && unexcused == 0;
    let longest_s = sampled.and_then(|s| s.longest);
    let longest_life = records
        .iter()
        .filter(|r| r.kind == Kind::Collector)
        .filter_map(|r| r.exited.map(|at| at.saturating_since(r.first_seen)))
        .max();
    vec![
        Condition::new(
            "S4: no DROP DATABASE fails because of pg_argus on 19; on 16 to 18 only while a query outlasts the run budget (4 s)",
            format!(
                "{} created, {} dropped, {} drops held up by a session ({unexcused} without a pg_argus query older than 4 s while they ran), {others} failed otherwise; longest pg_argus query {}; PostgreSQL {major}",
                injected.created,
                injected.dropped,
                ours.len(),
                longest_s.map_or_else(|| "not measured".to_owned(), |s| format!("{s:.3} s"))
            ),
            injected.created > 0 && others == 0 && (ours.is_empty() || allowed),
        ),
        Condition::new(
            "every database of the fault is dropped in the end",
            format!("left {:?}", injected.left),
            injected.left.is_empty(),
        ),
        Condition::new(
            "table, index and partition creation in the hot databases succeeds",
            format!(
                "{} failed {:?}",
                injected.ddl_failed.len(),
                injected.ddl_failed.first()
            ),
            injected.ddl_failed.is_empty(),
        ),
        Condition::new(
            "every run ends within the deadlines of section 3.3 (44 s)",
            longest_life.map_or_else(
                || "no collector seen to exit".to_owned(),
                |d| format!("longest collector life {:.3} s", d.as_secs_f64()),
            ),
            longest_life.is_some_and(|d| d <= DEADLINE),
        ),
    ]
}

/// Runs `step` every second until `deadline`, or until the run is
/// interrupted.
fn every_second(deadline: Instant, mut step: impl FnMut()) {
    let mut next = Instant::now();
    while Instant::now() < deadline && !crate::interrupt::requested() {
        step();
        next = next.checked_add(Duration::from_secs(1)).unwrap_or(deadline);
        crate::interrupt::sleep_until(next.min(deadline));
    }
}

/// The churn of `env`'s server until `deadline`, in three loops of one
/// second each, so that a slow statement of one does not hold up the
/// others: the creation of a database, the drop of those created before,
/// the DDL in the `hot` databases. Then the cleanup. The series of each
/// database dropped must be gone after `round`, the longer of the planning
/// round and the query interval.
fn churn(env: &Environment, hot: &[String], deadline: Instant, round: Duration) -> Injected {
    let server = env.server();
    let created: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let lock = |m: &Mutex<Vec<String>>| m.lock().map(|g| g.clone()).unwrap_or_default();
    let mut injected = Injected::default();
    let drop_all = |names: &[String], injected: &mut Injected| -> Vec<String> {
        let mut left = Vec::new();
        for name in names {
            let from = Mono::now();
            match server.psql("postgres", &[format!("DROP DATABASE {name}")]) {
                Ok(_) => {
                    injected.dropped = injected.dropped.saturating_add(1);
                    let after = super::gone_after(unix_ns(SystemTime::now()), round);
                    let gone = name.clone();
                    env.receiver()
                        .expect_gone_after(after, move |series| super::of_database(series, &gone));
                }
                Err(error) => {
                    injected.failed.push(Failed {
                        from,
                        to: Mono::now(),
                        error,
                    });
                    left.push(name.clone());
                }
            }
        }
        left
    };
    let (creates, mut drops, ddl_failed) = thread::scope(|scope| {
        let creator = scope.spawn(|| {
            let (mut n, mut count, mut failed) = (0_u64, 0_u64, Vec::new());
            every_second(deadline, || {
                n = n.saturating_add(1);
                let name = database(n);
                match server.psql("postgres", &[format!("CREATE DATABASE {name}")]) {
                    Ok(_) => {
                        count = count.saturating_add(1);
                        if let Ok(mut created) = created.lock() {
                            created.push(name);
                        }
                    }
                    Err(err) => failed.push(err),
                }
            });
            (count, failed)
        });
        let dropper = scope.spawn(|| {
            let mut drops = Injected::default();
            let mut held: Vec<String> = Vec::new();
            let mut taken = 0_usize;
            every_second(deadline, || {
                let all = lock(&created);
                // Each database a second after its creation, and those held
                // up before.
                let fresh = all.get(taken..).unwrap_or_default().to_vec();
                taken = all.len();
                held.extend(fresh);
                held = drop_all(&held, &mut drops);
            });
            (drops, held, taken)
        });
        let ddl = scope.spawn(|| {
            let (mut n, mut failed) = (0_u64, Vec::new());
            every_second(deadline, || {
                n = n.saturating_add(1);
                for database in hot {
                    if let Err(err) = server.psql(database, &ddl(n)) {
                        failed.push(err);
                    }
                }
            });
            failed
        });
        let creates = creator.join().unwrap_or_default();
        let drops = dropper.join().unwrap_or_default();
        let ddl_failed = ddl.join().unwrap_or_default();
        (creates, drops, ddl_failed)
    });
    injected.created = creates.0;
    injected.ddl_failed = creates.1;
    injected.ddl_failed.extend(ddl_failed);
    injected.dropped = drops.0.dropped;
    injected.failed = drops.0.failed;
    // The databases that the dropper had not taken yet, and any held up: a
    // few attempts, a second apart.
    let all = lock(&created);
    drops
        .1
        .extend(all.get(drops.2..).unwrap_or_default().iter().cloned());
    let mut pending = drops.1;
    for _ in 0..10 {
        pending = drop_all(&pending, &mut injected);
        if pending.is_empty() {
            break;
        }
        thread::sleep(Duration::from_secs(1));
    }
    injected.left = pending;
    for database in hot {
        if let Err(err) = server.psql(database, &[CLEANUP]) {
            injected.ddl_failed.push(err);
        }
    }
    injected
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let hot_count = usize::try_from(ctx.tier.hot_databases).unwrap_or(usize::MAX);
    let hot: Vec<String> = ctx
        .env
        .databases()
        .iter()
        .take(hot_count)
        .cloned()
        .collect();
    let round = PLAN_INTERVAL.max(ctx.query_interval());
    let observed = driver::observe(ctx, Name::Churn, |env, deadline| {
        churn(env, &hot, deadline, round)
    })?;
    let records = observed
        .measured
        .cpu
        .as_ref()
        .map(|p| p.records.as_slice())
        .unwrap_or_default();
    let mut all = conditions(
        &observed.injected,
        ctx.major,
        observed.measured.longest.as_ref(),
        records,
    );
    all.extend(driver::common_of(
        ctx,
        Name::Churn,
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

    fn collector(life_ms: u64) -> Record {
        Record {
            pid: 1,
            start_ticks: 0,
            kind: Kind::Collector,
            first_seen: Mono::from_nanos(0),
            at_first_poll: false,
            first_ns: 0,
            last_ns: 0,
            samples: 1,
            exited: Some(Mono::from_nanos(life_ms.saturating_mul(1_000_000))),
            database_oid: None,
        }
    }

    fn s(n: u64) -> Mono {
        Mono::from_nanos(n.saturating_mul(1_000_000_000))
    }

    /// Samples whose oldest active pg_argus query is `age` at `at`.
    fn sampled(samples: &[(u64, f64)]) -> Sampled {
        Sampled {
            longest: samples.iter().map(|(_, age)| *age).reduce(f64::max),
            samples: 600,
            active: samples.iter().map(|(at, age)| (s(*at), *age)).collect(),
            ..Sampled::default()
        }
    }

    #[test]
    fn churn_conditions() {
        let clean = Injected {
            created: 60,
            dropped: 60,
            ..Injected::default()
        };
        let records = [collector(80)];
        let quick = sampled(&[(10, 0.05)]);
        let all = conditions(&clean, 19, Some(&quick), &records);
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // A drop sent at 10 s that failed at 15 s.
        let held = Injected {
            failed: vec![Failed {
                from: s(10),
                to: s(15),
                error: format!("ERROR:  database \"fault_churn_3\" {IN_USE}"),
            }],
            ..clean.clone()
        };
        // On 19 never; on 18 only while a query outlasts the run budget.
        let during = sampled(&[(12, 4.5)]);
        assert!(!conditions(&held, 19, Some(&sampled(&[(12, 5.0)])), &records)[0].pass);
        assert!(!conditions(&held, 18, Some(&quick), &records)[0].pass);
        assert!(conditions(&held, 18, Some(&during), &records)[0].pass);
        // A query older than the run budget at another time of the window
        // does not excuse this drop.
        let elsewhere = sampled(&[(12, 0.2), (30, 6.0)]);
        let all = conditions(&held, 18, Some(&elsewhere), &records);
        assert!(!all[0].pass, "{all:?}");
        let other = Injected {
            failed: vec![Failed {
                error: "ERROR:  permission denied".to_owned(),
                ..held.failed[0].clone()
            }],
            ..clean.clone()
        };
        assert!(!conditions(&other, 18, Some(&during), &records)[0].pass);
        let left = Injected {
            left: vec![database(60)],
            ..clean.clone()
        };
        assert!(!conditions(&left, 19, None, &records)[1].pass);
        assert!(!conditions(&clean, 19, None, &[collector(44_001)])[3].pass);
        assert!(conditions(&clean, 19, None, &[collector(44_000)])[3].pass);
        assert_eq!(
            ddl(7)[3],
            "CREATE TABLE public.fault_churn_p_7_1 PARTITION OF public.fault_churn_p_7 FOR VALUES FROM (0) TO (100)"
        );
    }
}
