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
//! default), as the longest pg_argus query shows; every drop succeeds in
//! the end; the DDL succeeds; every run ends within the deadlines of section
//! 3.3: no collector lives longer than 10 s to connect plus the run budget,
//! twice `pg_argus.query_timeout` (10 s) and 10 s, 44 s.

use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use super::driver::{self, Context};
use super::{Condition, Name, s1};
use crate::env::server::Server;
use crate::measure::cpu::Record;
use crate::measure::procfs::Kind;
use crate::stress::StressError;

/// `pg_argus.collector_run_budget` by default.
pub const RUN_BUDGET_S: f64 = 4.0;

/// The longest life of a collector under the deadlines of section 3.3 with
/// the default settings: 10 + 4 + 2 × 10 + 10 s.
pub const DEADLINE: Duration = Duration::from_secs(44);

/// The words of the error of a drop that another session holds up.
const IN_USE: &str = "is being accessed by other users";

/// What the injector did.
#[derive(Clone, Debug, Default)]
pub struct Injected {
    /// Databases created.
    pub created: u64,
    /// Drops that succeeded.
    pub dropped: u64,
    /// Drops that failed, with the error.
    pub failed: Vec<String>,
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

/// The row's conditions.
pub fn conditions(
    injected: &Injected,
    major: u32,
    longest_s: Option<f64>,
    records: &[Record],
) -> Vec<Condition> {
    let ours: Vec<&String> = injected
        .failed
        .iter()
        .filter(|e| e.contains(IN_USE))
        .collect();
    let others = injected.failed.len().saturating_sub(ours.len());
    let outlasted = longest_s.is_some_and(|s| s > RUN_BUDGET_S);
    let allowed = major < 19 && outlasted;
    let longest_life = records
        .iter()
        .filter(|r| r.kind == Kind::Collector)
        .filter_map(|r| r.exited.map(|at| at.saturating_since(r.first_seen)))
        .max();
    vec![
        Condition::new(
            "S4: no DROP DATABASE fails because of pg_argus on 19; on 16 to 18 only while a query outlasts the run budget (4 s)",
            format!(
                "{} created, {} dropped, {} drops held up by a session, {others} failed otherwise; longest pg_argus query {}; PostgreSQL {major}",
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

/// Runs `step` every second until `deadline`.
fn every_second(deadline: Instant, mut step: impl FnMut()) {
    let mut next = Instant::now();
    while Instant::now() < deadline {
        step();
        next = next.checked_add(Duration::from_secs(1)).unwrap_or(deadline);
        thread::sleep(next.min(deadline).saturating_duration_since(Instant::now()));
    }
}

/// The churn until `deadline`, in three loops of one second each, so that a
/// slow statement of one does not hold up the others: the creation of a
/// database, the drop of those created before, the DDL in the `hot`
/// databases. Then the cleanup.
fn churn(server: &Server, hot: &[String], deadline: Instant) -> Injected {
    let created: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let lock = |m: &Mutex<Vec<String>>| m.lock().map(|g| g.clone()).unwrap_or_default();
    let mut injected = Injected::default();
    let drop_all = |names: &[String], injected: &mut Injected| -> Vec<String> {
        let mut left = Vec::new();
        for name in names {
            match server.psql("postgres", &[format!("DROP DATABASE {name}")]) {
                Ok(_) => injected.dropped = injected.dropped.saturating_add(1),
                Err(err) => {
                    injected.failed.push(err);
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
    let observed = driver::observe(ctx, Name::Churn, |env, deadline| {
        churn(env.server(), &hot, deadline)
    })?;
    let records = observed
        .measured
        .cpu
        .as_ref()
        .map(|p| p.records.as_slice())
        .unwrap_or_default();
    let longest = observed.measured.longest.and_then(|l| l.longest);
    let mut all = conditions(&observed.injected, ctx.major, longest, records);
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

    use argus_core::clock::Mono;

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

    #[test]
    fn churn_conditions() {
        let clean = Injected {
            created: 60,
            dropped: 60,
            ..Injected::default()
        };
        let records = [collector(80)];
        let all = conditions(&clean, 19, Some(0.05), &records);
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        let held = Injected {
            failed: vec![format!("ERROR:  database \"fault_churn_3\" {IN_USE}")],
            ..clean.clone()
        };
        // On 19 never; on 18 only while a query outlasts the run budget.
        assert!(!conditions(&held, 19, Some(5.0), &records)[0].pass);
        assert!(!conditions(&held, 18, Some(0.05), &records)[0].pass);
        assert!(conditions(&held, 18, Some(4.5), &records)[0].pass);
        let other = Injected {
            failed: vec!["ERROR:  permission denied".to_owned()],
            ..clean.clone()
        };
        assert!(!conditions(&other, 18, Some(4.5), &records)[0].pass);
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
