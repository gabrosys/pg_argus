//! The SIGTERM fault (section 13.5): every second, SIGTERM of a pg_argus
//! process drawn from the run seed among those running.
//!
//! Pass conditions: every process is back within 11 s, the restart time of
//! the launcher and the exporter (10 s, section 3.1) plus 1 s: for each
//! launcher or exporter killed, it exited and another process of its kind
//! started within that time. A collector serves one run and is not
//! restarted: its jobs end as `error` and the next run of its database
//! comes at its tick. No segment leaks: the DSM segments in `/dev/shm`
//! after the recovery are no more than before the fault.

use std::thread;
use std::time::{Duration, Instant};

use argus_core::clock::Mono;
use rustix::process::{Pid, Signal, kill_process};

use super::driver::{self, Context};
use super::{Condition, Name, s1};
use crate::measure::cpu::Record;
use crate::measure::procfs::Kind;
use crate::stress::StressError;

/// The restart time of the launcher and the exporter, plus 1 s.
pub const BACK_WITHIN: Duration = Duration::from_secs(11);

/// One SIGTERM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kill {
    /// When it was sent.
    pub at: Mono,
    /// To whom.
    pub pid: u32,
    /// Its kind.
    pub kind: Kind,
}

/// Sends `signal` to a pg_argus child of the postmaster `pm` drawn by
/// `rng`; the one signalled, if any ran.
pub fn signal_one(pm: u32, rng: &mut fastrand::Rng, signal: Signal) -> Option<Kill> {
    let children = driver::argus_children(pm);
    let (pid, kind) = rng.choice(children)?;
    let target = Pid::from_raw(i32::try_from(pid).ok()?)?;
    let at = Mono::now();
    kill_process(target, signal).ok()?;
    Some(Kill { at, pid, kind })
}

/// The row's conditions from the `kills`, the CPU poller's `records` and
/// the DSM segments before and after.
pub fn conditions(kills: &[Kill], records: &[Record], shm: (usize, usize)) -> Vec<Condition> {
    let mut checked = 0_usize;
    let mut late = Vec::new();
    for kill in kills
        .iter()
        .filter(|k| matches!(k.kind, Kind::Launcher | Kind::Exporter))
    {
        checked = checked.saturating_add(1);
        let bound = kill.at.saturating_add(BACK_WITHIN);
        let exited = records
            .iter()
            .any(|r| r.pid == kill.pid && r.exited.is_some_and(|at| at <= bound));
        let back = records.iter().any(|r| {
            r.kind == kill.kind
                && r.pid != kill.pid
                && kill.at < r.first_seen
                && r.first_seen <= bound
        });
        if !(exited && back) {
            late.push((kill.pid, kill.kind, exited, back));
        }
    }
    let collectors = kills.iter().filter(|k| k.kind == Kind::Collector).count();
    vec![
        Condition::new(
            format!(
                "every process is back within {} s: each launcher and exporter killed exited and another of its kind started",
                BACK_WITHIN.as_secs()
            ),
            format!(
                "{} SIGTERMs: {checked} of a launcher or exporter, {collectors} of a collector; not back {late:?}",
                kills.len()
            ),
            checked > 0 && late.is_empty(),
        ),
        Condition::new(
            "no DSM segment in /dev/shm leaks",
            format!("{} before the fault, {} after the recovery", shm.0, shm.1),
            shm.1 <= shm.0,
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let seed = ctx.seed;
    let shm_before = driver::shm_segments();
    let observed = driver::observe(ctx, Name::Sigterm, move |env, deadline| {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut kills = Vec::new();
        let Ok(pm) = env.server().pid() else {
            return kills;
        };
        let mut next = Instant::now();
        while next < deadline {
            kills.extend(signal_one(pm, &mut rng, Signal::TERM));
            next = next.checked_add(Duration::from_secs(1)).unwrap_or(deadline);
            thread::sleep(next.min(deadline).saturating_duration_since(Instant::now()));
        }
        kills
    })?;
    let shm_after = driver::shm_segments();
    let records = observed
        .measured
        .cpu
        .as_ref()
        .map(|polled| polled.records.as_slice())
        .unwrap_or_default();
    let mut all = conditions(&observed.injected, records, (shm_before, shm_after));
    all.extend(driver::common_of(
        ctx,
        Name::Sigterm,
        &observed,
        &s1::Expected::default(),
    )?);
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; its figures are small"
    )]

    use super::*;

    const S: u64 = 1_000_000_000;

    fn record(pid: u32, kind: Kind, seen_s: u64, exited_s: Option<u64>) -> Record {
        Record {
            pid,
            start_ticks: 0,
            kind,
            first_seen: Mono::from_nanos(seen_s.saturating_mul(S)),
            at_first_poll: false,
            first_ns: 0,
            last_ns: 0,
            samples: 1,
            exited: exited_s.map(|s| Mono::from_nanos(s.saturating_mul(S))),
            database_oid: None,
        }
    }

    fn kill(at_s: u64, pid: u32, kind: Kind) -> Kill {
        Kill {
            at: Mono::from_nanos(at_s.saturating_mul(S)),
            pid,
            kind,
        }
    }

    #[test]
    fn sigterm_conditions() {
        let records = [
            record(10, Kind::Launcher, 0, Some(5)),
            record(11, Kind::Launcher, 15, None),
            record(20, Kind::Exporter, 0, Some(6)),
            record(21, Kind::Exporter, 16, None),
            record(30, Kind::Collector, 3, Some(4)),
        ];
        let kills = [
            kill(5, 10, Kind::Launcher),
            kill(6, 20, Kind::Exporter),
            kill(4, 30, Kind::Collector),
        ];
        let all = conditions(&kills, &records, (3, 3));
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // The exporter back 11 s after its kill is in time; 1 ns later is
        // not.
        let mut slow = records.clone();
        slow[3].first_seen = Mono::from_nanos(17 * S);
        assert!(conditions(&kills, &slow, (3, 3))[0].pass);
        slow[3].first_seen = Mono::from_nanos(17 * S + 1);
        assert!(!conditions(&kills, &slow, (3, 3))[0].pass);
        // A launcher that never exited.
        let mut stuck = records.clone();
        stuck[0].exited = None;
        assert!(!conditions(&kills, &stuck, (3, 3))[0].pass);
        // No launcher or exporter killed: nothing shown back.
        assert!(!conditions(&kills[2..], &records, (3, 3))[0].pass);
        // A segment left.
        assert!(!conditions(&kills, &records, (3, 4))[1].pass);
    }
}
