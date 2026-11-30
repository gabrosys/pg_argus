//! The worker-slot fault (section 13.5): every background-worker slot is
//! taken, here by parallel query workers, during the fault window.
//!
//! Sessions of the harness run a parallel scan of a table of the database
//! `postgres` that sleeps for each row; every 100 ms the harness counts the
//! slots in use (`max_worker_processes` less the parallel workers, the
//! collectors, the launcher and the metrics exporter, which has no row in
//! `pg_stat_activity`) and starts another such session while one is free.
//! At the end of the window the sessions are ended, which frees the slots.
//!
//! Pass conditions: runs are skipped and counted, as
//! `argus_self_query_skips_total` with reason `no_slot` or
//! `argus_self_collector_starts_total` with outcome `no_slot`; normal
//! within one interval after the slots are free: in that interval, a
//! collector starts in every database where one started during the
//! reference.

use std::collections::BTreeSet;
use std::process::Child;
use std::thread;
use std::time::{Duration, Instant};

use super::driver::{self, Context, hold, release};
use super::history::has;
use super::{Condition, Name, s1};
use crate::measure::cpu::Record;
use crate::measure::procfs::Kind;
use crate::measure::selfmetrics::SKIPS;
use crate::stress::StressError;

/// The `application_name` of the sessions that hold the slots.
const APP: &str = "fault_no_slots";

/// The slots of workers without a row in `pg_stat_activity`: the metrics
/// exporter's.
const UNLISTED_SLOTS: u32 = 1;

/// At most this many holder sessions, one at most every second, so that
/// the holders that got no worker do not pile up in `max_connections`.
const MAX_HOLDERS: usize = 4;

/// The table that the holders scan, and its rows: at 10 ms a row over
/// seven processes, about 70 s, longer than the window.
const SETUP: [&str; 3] = [
    "DROP TABLE IF EXISTS public.fault_slots",
    "CREATE TABLE public.fault_slots AS SELECT g FROM pg_catalog.generate_series(1, 50000) g",
    "ALTER TABLE public.fault_slots SET (parallel_workers = 8)",
];

/// One holder's query: as many workers as are free, each sleeping 10 ms
/// per row.
const HOLD: &str = "SET max_parallel_workers_per_gather = 8; SET parallel_setup_cost = 0; \
    SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; \
    SELECT count(*) FROM public.fault_slots WHERE pg_catalog.pg_sleep(0.01) IS NOT NULL";

/// The free slots: `max_worker_processes` less those in use: the
/// background workers that have a row, among them the logical replication
/// launcher, which PostgreSQL starts by default.
const USED: &str = "SELECT current_setting('max_worker_processes')::int || ' ' || \
    count(*) FILTER (WHERE backend_type IN ('parallel worker', 'logical replication launcher', \
    'logical replication worker', 'pg_argus collector', 'pg_argus launcher')) \
    FROM pg_catalog.pg_stat_activity";

/// What the injector saw.
#[derive(Debug, Default)]
pub struct Injected {
    /// Holder sessions started.
    pub holders: usize,
    /// Polls that found every slot taken, and all polls.
    pub full: (u64, u64),
    /// When the slots were freed.
    pub freed: Option<Instant>,
}

fn free_slots(server: &crate::env::server::Server) -> Option<u32> {
    let out = server.psql("postgres", &[USED]).ok()?;
    let mut numbers = out.split_whitespace().map(str::parse::<u32>);
    let (Some(Ok(max)), Some(Ok(used))) = (numbers.next(), numbers.next()) else {
        return None;
    };
    Some(max.saturating_sub(used).saturating_sub(UNLISTED_SLOTS))
}

/// The databases where a collector started in `from..=to`, by the CPU
/// poller's records.
pub fn databases(
    records: &[Record],
    from: argus_core::clock::Mono,
    to: argus_core::clock::Mono,
) -> BTreeSet<u32> {
    records
        .iter()
        .filter(|r| r.kind == Kind::Collector && from <= r.first_seen && r.first_seen <= to)
        .filter_map(|r| r.database_oid)
        .collect()
}

/// The row's conditions: the rise of the skips with reason `no_slot` and of
/// the starts with outcome `no_slot`, the databases of a normal interval
/// and those after the slots were freed.
pub fn conditions(
    skipped: f64,
    no_slot_starts: f64,
    normal: &BTreeSet<u32>,
    after: &BTreeSet<u32>,
    injected: &Injected,
) -> Vec<Condition> {
    let missing: Vec<&u32> = normal.difference(after).collect();
    vec![
        Condition::new(
            "every worker slot taken during the fault",
            format!(
                "{} holder sessions, slots full at {} of {} polls",
                injected.holders, injected.full.0, injected.full.1
            ),
            injected.full.0 > 0,
        ),
        Condition::new(
            "runs are skipped and counted (reason no_slot)",
            format!(
                "argus_self_query_skips_total{{reason=no_slot}} +{skipped}, argus_self_collector_starts_total{{outcome=no_slot}} +{no_slot_starts}"
            ),
            skipped > 0.0 || no_slot_starts > 0.0,
        ),
        Condition::new(
            "normal within one interval after the slots are free: a collector in every database of a normal interval",
            format!("normal {normal:?}, after {after:?}, missing {missing:?}"),
            !normal.is_empty() && missing.is_empty(),
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    ctx.psql("postgres", &SETUP)?;
    let observed = driver::observe(ctx, Name::NoSlots, |env, deadline| {
        let server = env.server();
        let mut holders: Vec<Child> = Vec::new();
        let mut injected = Injected::default();
        let mut last: Option<Instant> = None;
        while Instant::now() < deadline && !crate::interrupt::requested() {
            injected.full.1 = injected.full.1.saturating_add(1);
            match free_slots(server) {
                Some(0) => injected.full.0 = injected.full.0.saturating_add(1),
                Some(_)
                    if holders.len() < MAX_HOLDERS
                        && last.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) =>
                {
                    if let Ok(child) = hold(server, "postgres", APP, HOLD) {
                        holders.push(child);
                        injected.holders = injected.holders.saturating_add(1);
                        last = Some(Instant::now());
                    }
                }
                Some(_) | None => {}
            }
            thread::sleep(Duration::from_millis(100));
        }
        release(server, APP, holders);
        injected.freed = Some(Instant::now());
        injected
    })?;
    // Best effort: the table is the fault's own.
    let _ = ctx.psql("postgres", &["DROP TABLE IF EXISTS public.fault_slots"]);
    let interval = ctx.interval();
    let records = observed
        .measured
        .cpu
        .as_ref()
        .map(|p| p.records.as_slice())
        .unwrap_or_default();
    // A normal interval: the last one of the recovery. After the slots are
    // free: the interval that follows.
    let end = argus_core::clock::Mono::now();
    let freed = observed.end.mono;
    let interval_ns = u64::try_from(interval.as_nanos()).unwrap_or(u64::MAX);
    let last_interval =
        argus_core::clock::Mono::from_nanos(end.as_nanos().saturating_sub(interval_ns));
    let normal = databases(records, last_interval, end);
    let after = databases(records, freed, freed.saturating_add(interval));
    let (from, to) = (observed.start.wall_ns, observed.end.wall_ns);
    let later = to.saturating_add(u64::try_from(interval.as_nanos()).unwrap_or(u64::MAX));
    let (skipped, starts) = ctx.env.with_history(|h| {
        (
            h.rise(SKIPS, |a| has(a, "reason", "no_slot"), from, later),
            h.rise(
                "argus_self_collector_starts_total",
                |a| has(a, "outcome", "no_slot"),
                from,
                later,
            ),
        )
    });
    let mut all = conditions(skipped, starts, &normal, &after, &observed.injected);
    all.extend(driver::common_of(
        ctx,
        Name::NoSlots,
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
    fn no_slots_conditions() {
        let set = |oids: &[u32]| oids.iter().copied().collect::<BTreeSet<u32>>();
        let injected = Injected {
            holders: 1,
            full: (500, 600),
            freed: None,
        };
        let all = conditions(
            2.0,
            0.0,
            &set(&[5, 16384]),
            &set(&[5, 16384, 16385]),
            &injected,
        );
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        assert!(!conditions(0.0, 0.0, &set(&[5]), &set(&[5]), &injected)[1].pass);
        assert!(conditions(0.0, 1.0, &set(&[5]), &set(&[5]), &injected)[1].pass);
        assert!(!conditions(1.0, 0.0, &set(&[5, 6]), &set(&[5]), &injected)[2].pass);
        assert!(!conditions(1.0, 0.0, &set(&[]), &set(&[]), &injected)[2].pass);
        let never = Injected::default();
        assert!(!conditions(1.0, 0.0, &set(&[5]), &set(&[5]), &never)[0].pass);
    }
}
