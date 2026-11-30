//! The delay of a collector start after its tick (design sections 13.3 and
//! 6.7).
//!
//! The ticks are argus-core's own: [`next_tick`] of the database name and
//! interval, on `CLOCK_MONOTONIC`. A collector serves the earliest tick due
//! when the launcher looked, together with the jobs due within
//! [`SHARE`] after it. So its tick is found from the time it was first seen,
//! which is after its start and so after its tick: the latest tick of each
//! interval at that time, then the earliest of those within [`SHARE`] of the
//! latest. Its start time is read from `/proc/<pid>/stat` in clock ticks, so
//! the delay can be a little negative.
//!
//! The first run of a new or changed query is outside the schedule. Its
//! jobs' first scheduled tick is the first one after the change, so a
//! collector whose tick is not after the latest change before it is that
//! run, and has no tick.

use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::plan::{SHARE, next_tick};

use super::cpu::Polled;
use super::procfs::{self, Kind};

/// The latest tick of `database` for `interval` at or before `at`.
pub fn latest_tick(database: &str, interval: Duration, at: Mono) -> Option<Mono> {
    let interval_ns = u64::try_from(interval.as_nanos()).ok()?;
    let before = Mono::from_nanos(at.as_nanos().saturating_sub(interval_ns));
    // The first tick after `at - interval` is the only one in
    // `(at - interval, at]`, unless that range starts before the origin.
    let tick = next_tick(database, interval, before);
    (tick <= at).then_some(tick)
}

/// The tick of a collector of `database`, whose jobs have `intervals`, first
/// seen at `seen`; none for the first run after one of `changes`, the times
/// the queries changed (the launcher's start for the first plan).
pub fn tick_of(
    database: &str,
    intervals: &[Duration],
    seen: Mono,
    changes: &[Mono],
) -> Option<Mono> {
    let ticks: Vec<Mono> = intervals
        .iter()
        .filter_map(|interval| latest_tick(database, *interval, seen))
        .collect();
    let latest = ticks.iter().max()?;
    let floor = Mono::from_nanos(
        latest
            .as_nanos()
            .saturating_sub(u64::try_from(SHARE.as_nanos()).unwrap_or(u64::MAX)),
    );
    let tick = ticks.iter().filter(|tick| **tick >= floor).min()?;
    let change = changes.iter().filter(|change| **change <= seen).max();
    match change {
        Some(change) if tick <= change => None,
        _ => Some(*tick),
    }
}

/// `start - tick`, in seconds, negative when the start reads earlier.
pub fn delay_s(start: Mono, tick: Mono) -> f64 {
    let start = start.as_nanos() as f64;
    let tick = tick.as_nanos() as f64;
    (start - tick) / 1e9
}

/// The start delays of the collectors of one poll.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Delays {
    /// Collectors seen.
    pub seen: usize,
    /// Collectors whose database the links of `/proc/<pid>/fd` named.
    pub found: usize,
    /// The delay of each collector with a tick and a start time, in seconds.
    pub delays_s: Vec<f64>,
    /// PID and start time, in clock ticks, of each collector without a
    /// database.
    pub unmapped: Vec<(u32, u64)>,
}

/// The start delays of the collectors that `polled` saw, with `names` the
/// `(oid, datname)` pairs of `pg_database`, `interval` the interval of every
/// job, `offset` `CLOCK_BOOTTIME - CLOCK_MONOTONIC` and `per_second` the
/// clock ticks per second. A launcher start counts as a change of the
/// queries, so the first runs after it have no tick.
pub fn collector_delays(
    polled: &Polled,
    names: &[(u32, String)],
    interval: Duration,
    offset: i64,
    per_second: u64,
) -> Delays {
    let changes: Vec<Mono> = polled
        .records
        .iter()
        .filter(|r| r.kind == Kind::Launcher)
        .filter_map(|r| procfs::start_on_mono(r.start_ticks, per_second, offset))
        .collect();
    let mut delays = Delays::default();
    for record in polled.records.iter().filter(|r| r.kind == Kind::Collector) {
        delays.seen = delays.seen.saturating_add(1);
        let name = record
            .database_oid
            .and_then(|oid| names.iter().find(|(o, _)| *o == oid).map(|(_, n)| n));
        let Some(name) = name else {
            delays.unmapped.push((record.pid, record.start_ticks));
            continue;
        };
        delays.found = delays.found.saturating_add(1);
        let start = procfs::start_on_mono(record.start_ticks, per_second, offset);
        if let (Some(start), Some(tick)) = (
            start,
            tick_of(name, &[interval], record.first_seen, &changes),
        ) {
            delays.delays_s.push(delay_s(start, tick));
        }
    }
    delays
}

impl Delays {
    /// The p99 of the delays; none without one, or when a collector seen
    /// has no database, whose delay is unknown and could be the highest.
    pub fn p99(&self) -> Option<f64> {
        if self.found < self.seen {
            return None;
        }
        super::p99(&mut self.delays_s.clone())
    }
}

/// The `oid|datname` lines of `pg_database` as pairs.
pub fn databases(text: &str) -> Option<Vec<(u32, String)>> {
    text.lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (oid, name) = line.split_once('|')?;
            Some((oid.parse().ok()?, name.to_owned()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; its times are small"
    )]

    use super::*;
    use argus_core::plan::phase;

    const S: u64 = 1_000_000_000;

    fn at(ns: u64) -> Mono {
        Mono::from_nanos(ns)
    }

    /// The ticks of `database` for `interval` from 0 to `end`, from
    /// argus-core.
    fn ticks(database: &str, interval: Duration, end: u64) -> Vec<u64> {
        let mut out = Vec::new();
        let mut tick = next_tick(database, interval, at(0));
        while tick.as_nanos() <= end {
            out.push(tick.as_nanos());
            tick = next_tick(database, interval, tick);
        }
        out
    }

    #[test]
    fn tick_of() {
        let db = "stress_1";
        let thirty = Duration::from_secs(30);
        let p = u64::try_from(phase(db, thirty).as_nanos()).unwrap();
        // One interval: the tick at or before the time seen, which is a tick
        // of argus-core's.
        let tick = p + 5 * 30 * S;
        let seen = tick + 3_000_000;
        assert_eq!(super::tick_of(db, &[thirty], at(seen), &[]), Some(at(tick)));
        assert_eq!(next_tick(db, thirty, at(tick - 1)), at(tick));
        assert_eq!(super::tick_of(db, &[thirty], at(tick), &[]), Some(at(tick)));
        assert_eq!(
            super::tick_of(db, &[thirty], at(tick - 1), &[]),
            Some(at(tick - 30 * S))
        );
        // Before the first tick: none.
        assert_eq!(super::tick_of(db, &[thirty], at(p - 1), &[]), None);

        // Two intervals: a tick of 31 s due within 1 s after one of 30 s
        // shares its run, whose tick is the earlier one; 1 s apart still
        // shares, more does not.
        let other = Duration::from_secs(31);
        let a = ticks(db, thirty, 4_000 * S);
        let b = ticks(db, other, 4_000 * S);
        let pair = |lo: u64, hi: u64| {
            a.iter()
                .find_map(|ta| {
                    b.iter()
                        .find(|tb| **tb > *ta && **tb - *ta > lo && **tb - *ta <= hi)
                        .map(|tb| (*ta, *tb))
                })
                .unwrap()
        };
        let (ta, tb) = pair(0, S);
        assert_eq!(
            super::tick_of(db, &[thirty, other], at(tb + 1_000_000), &[]),
            Some(at(ta))
        );
        let (ta, tb) = pair(S, 2 * S);
        assert!(tb - ta > S);
        assert_eq!(
            super::tick_of(db, &[thirty, other], at(tb + 1_000_000), &[]),
            Some(at(tb))
        );

        // A change at `change` (the first plan): the run after it, before the
        // first tick after it, is the first run of the new queries.
        let change = tick + 10 * S;
        let next = tick + 30 * S;
        assert_eq!(
            super::tick_of(db, &[thirty], at(change + S), &[at(change)]),
            None
        );
        assert_eq!(
            super::tick_of(db, &[thirty], at(next + 5_000_000), &[at(change)]),
            Some(at(next))
        );
        // A change after the time seen does not count.
        assert_eq!(
            super::tick_of(db, &[thirty], at(seen), &[at(change)]),
            Some(at(tick))
        );
    }

    #[test]
    fn p99_needs_every_collector() {
        let mut delays = Delays {
            seen: 3,
            found: 3,
            delays_s: vec![0.01, 0.02, 0.5],
            unmapped: Vec::new(),
        };
        assert_eq!(delays.p99(), Some(0.5));
        // A collector without a database: its delay is unknown.
        delays.found = 2;
        delays.unmapped.push((7, 100));
        assert_eq!(delays.p99(), None);
        assert_eq!(Delays::default().p99(), None);
    }

    #[test]
    fn delays() {
        assert!((delay_s(at(31 * S), at(30 * S)) - 1.0).abs() < 1e-9);
        assert!((delay_s(at(30 * S - 8_000_000), at(30 * S)) + 0.008).abs() < 1e-9);
        assert_eq!(
            databases("5|postgres\n16384|stress_1\n"),
            Some(vec![
                (5, "postgres".to_owned()),
                (16_384, "stress_1".to_owned())
            ])
        );
        assert_eq!(databases("x|y"), None);
    }
}
