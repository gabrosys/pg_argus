//! The SIGTERM fault (section 13.5): every second, SIGTERM of a pg_argus
//! process drawn from the run seed among those running, sorted by kind and
//! PID so that the same children give the same draw. A collector lives
//! tens of milliseconds, so the draws seldom find one: when fewer than
//! [`COLLECTORS`] collectors have been signalled by half the window, the
//! fault waits for the next collector that has its database open, reading
//! the postmaster's children every [`COLLECTOR_POLL`], and signals it, until
//! that many have been or the window ends. It waits at most [`COLLECTOR_WAIT`]
//! of each one-second slot, then draws as in the others, so that every
//! second has its SIGTERM. A signal goes through a pidfd of the process
//! whose title was read, so that a PID reused meanwhile gets none.
//!
//! Pass conditions: every process is back within 11 s, the restart time of
//! the launcher and the exporter (10 s, section 3.1) plus 1 s: for each
//! launcher or exporter killed, it exited and another process of its kind
//! started within that time. A collector serves one run and is not
//! restarted: its jobs end as `error` and the next run of its database
//! comes at its tick. So at least one collector is signalled, and each one
//! signalled is back as the others are: it exited within 11 s, and another
//! collector of its database, seen by the CPU poller, started within one
//! query interval plus 11 s after the signal, which covers a launcher
//! signalled meanwhile. No segment leaks: the DSM segments in
//! `/dev/shm` after the recovery are no more than before the fault.

use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use argus_core::clock::Mono;
use rustix::process::{Pid, Signal};

use super::driver::{self, Context};
use super::{Condition, Name, s1};
use crate::measure::MeasureError;
use crate::measure::cpu::Record;
use crate::measure::procfs::{self, Kind};
use crate::stress::StressError;

/// The collectors that the fault signals at least, when the window allows.
pub const COLLECTORS: usize = 2;

/// How often the wait for a collector reads the postmaster's children.
pub const COLLECTOR_POLL: Duration = Duration::from_millis(2);

/// The part of a one-second slot that the wait for a collector may take.
pub const COLLECTOR_WAIT: Duration = Duration::from_millis(900);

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

/// Sends `signal` to `pid`, of `kind`, through a pidfd: the process is
/// still the one of that kind once the pidfd holds it, so a PID that a new
/// process took meanwhile gets no signal.
#[cfg(target_os = "linux")]
fn send(pid: u32, kind: Kind, signal: Signal) -> Option<Kill> {
    use rustix::process::{PidfdFlags, pidfd_open, pidfd_send_signal};
    let target = Pid::from_raw(i32::try_from(pid).ok()?)?;
    let pidfd = pidfd_open(target, PidfdFlags::empty()).ok()?;
    if Kind::of(&procfs::read_title(pid).ok()?) != kind {
        return None;
    }
    let at = Mono::now();
    pidfd_send_signal(&pidfd, signal).ok()?;
    Some(Kill { at, pid, kind })
}

/// Sends `signal` to `pid`, of `kind`: pidfds exist on Linux only, where
/// the harness runs.
#[cfg(not(target_os = "linux"))]
fn send(pid: u32, kind: Kind, signal: Signal) -> Option<Kill> {
    let target = Pid::from_raw(i32::try_from(pid).ok()?)?;
    let at = Mono::now();
    rustix::process::kill_process(target, signal).ok()?;
    Some(Kill { at, pid, kind })
}

/// Sends `signal` to a pg_argus child of the postmaster `pm` drawn by
/// `rng`; the one signalled, if any ran.
pub fn signal_one(pm: u32, rng: &mut fastrand::Rng, signal: Signal) -> Option<Kill> {
    let (pid, kind) = rng.choice(driver::argus_children(pm))?;
    send(pid, kind, signal)
}

/// The end of the wait for a collector in the slot that starts at `slot`,
/// a window that ends at `deadline`.
pub fn collector_wait_end(slot: Instant, deadline: Instant) -> Instant {
    slot.checked_add(COLLECTOR_WAIT)
        .unwrap_or(deadline)
        .min(deadline)
}

/// What the next SIGTERM goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// A pg_argus process drawn from the seed.
    Any,
    /// The next collector that has its database open.
    Collector,
}

/// The target of the next SIGTERM, after `collectors` collectors were
/// signalled, `elapsed` into a window of `window`.
pub fn target(collectors: usize, elapsed: Duration, window: Duration) -> Target {
    if collectors < COLLECTORS && elapsed >= window.checked_div(2).unwrap_or_default() {
        Target::Collector
    } else {
        Target::Any
    }
}

/// One SIGTERM and the database that a collector had open.
pub type Signalled = (Kill, Option<u32>);

/// SIGTERM of a pg_argus child of `pm` drawn by `rng`, with the database
/// under `base` that it has open when it is a collector.
fn signal_any(pm: u32, rng: &mut fastrand::Rng, base: &Path) -> Option<Signalled> {
    let (pid, kind) = rng.choice(driver::argus_children(pm))?;
    let database = (kind == Kind::Collector)
        .then(|| procfs::open_database(pid, base))
        .flatten();
    Some((send(pid, kind, Signal::TERM)?, database))
}

/// SIGTERM of the next collector of `pm`, not in `done`, that has a
/// database under `base` open, before `until`.
fn signal_collector(pm: u32, base: &Path, until: Instant, done: &[Signalled]) -> Option<Signalled> {
    while Instant::now() < until {
        let next = driver::argus_children(pm)
            .into_iter()
            .filter(|(pid, kind)| {
                *kind == Kind::Collector && !done.iter().any(|(k, _)| k.pid == *pid)
            })
            .find_map(|(pid, _)| Some((pid, procfs::open_database(pid, base)?)));
        if let Some((pid, database)) = next {
            return send(pid, Kind::Collector, Signal::TERM).map(|kill| (kill, Some(database)));
        }
        thread::sleep(COLLECTOR_POLL);
    }
    None
}

/// What the collector check reads besides the signals.
#[derive(Clone, Copy, Debug)]
pub struct Schedule<'a> {
    /// The CPU poller's records.
    pub records: &'a [Record],
    /// The interval of every query.
    pub interval: Duration,
}

/// The collector conditions from the signals `signalled` and `schedule`:
/// each collector signalled exited within [`BACK_WITHIN`] of the signal,
/// and another collector of its database started within one query
/// interval plus [`BACK_WITHIN`] after it, which covers a launcher
/// signalled meanwhile.
pub fn collector_conditions(signalled: &[Signalled], schedule: &Schedule<'_>) -> Vec<Condition> {
    let records = schedule.records;
    let collectors: Vec<&Signalled> = signalled
        .iter()
        .filter(|(k, _)| k.kind == Kind::Collector)
        .collect();
    let next_within = schedule.interval.saturating_add(BACK_WITHIN);
    let mut failed = Vec::new();
    for (kill, database) in &collectors {
        let record = records.iter().find(|r| r.pid == kill.pid);
        let exited_by = kill.at.saturating_add(BACK_WITHIN);
        let exited = record.is_some_and(|r| r.exited.is_some_and(|at| at <= exited_by));
        let oid = database.or_else(|| record.and_then(|r| r.database_oid));
        let bound = kill.at.saturating_add(next_within);
        let next = oid.and_then(|oid| {
            records
                .iter()
                .filter(|r| {
                    r.kind == Kind::Collector
                        && r.pid != kill.pid
                        && r.database_oid == Some(oid)
                        && kill.at < r.first_seen
                        && r.first_seen <= bound
                })
                .min_by_key(|r| r.first_seen)
        });
        if !exited || next.is_none() {
            failed.push(format!(
                "{} of database {}: exited in time {exited}, next collector {}",
                kill.pid,
                oid.map_or_else(|| "unknown".to_owned(), |o| o.to_string()),
                next.map_or_else(|| "none in time".to_owned(), |r| r.pid.to_string())
            ));
        }
    }
    vec![
        Condition::new(
            "at least one collector signalled",
            format!("{} collectors signalled", collectors.len()),
            !collectors.is_empty(),
        ),
        Condition::new(
            format!(
                "each collector signalled exited within {} s, and another of its database started within {} s after the signal",
                BACK_WITHIN.as_secs(),
                next_within.as_secs()
            ),
            format!("{} checked; failed {failed:?}", collectors.len()),
            failed.is_empty(),
        ),
    ]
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
    let measure_err = |err: String| StressError::Measure(MeasureError(err));
    let data = ctx.env.server().data_dir();
    let base = std::fs::canonicalize(data)
        .map_err(|err| measure_err(format!("{}: {err}", data.display())))?
        .join("base");
    let shm_before = driver::shm_segments();
    let observed = driver::observe(ctx, Name::Sigterm, |env, deadline| {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut signalled: Vec<Signalled> = Vec::new();
        let Ok(pm) = env.server().pid() else {
            return signalled;
        };
        let begin = Instant::now();
        let window = deadline.saturating_duration_since(begin);
        let mut next = begin;
        while next < deadline && !crate::interrupt::requested() {
            let collectors = signalled
                .iter()
                .filter(|(k, _)| k.kind == Kind::Collector)
                .count();
            let sent = match target(collectors, begin.elapsed(), window) {
                Target::Any => signal_any(pm, &mut rng, &base),
                Target::Collector => {
                    let until = collector_wait_end(next, deadline);
                    signal_collector(pm, &base, until, &signalled)
                        .or_else(|| signal_any(pm, &mut rng, &base))
                }
            };
            signalled.extend(sent);
            next = next
                .checked_add(Duration::from_secs(1))
                .unwrap_or(deadline)
                .max(Instant::now());
            crate::interrupt::sleep_until(next.min(deadline));
        }
        signalled
    })?;
    let shm_after = driver::shm_segments();
    let records = observed
        .measured
        .cpu
        .as_ref()
        .map(|polled| polled.records.as_slice())
        .unwrap_or_default();
    let kills: Vec<Kill> = observed.injected.iter().map(|(k, _)| *k).collect();
    let mut all = conditions(&kills, records, (shm_before, shm_after));
    all.extend(collector_conditions(
        &observed.injected,
        &Schedule {
            records,
            interval: ctx.query_interval(),
        },
    ));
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
        clippy::panic,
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

    #[cfg(target_os = "linux")]
    #[test]
    fn signal_only_to_the_kind_read() {
        use std::os::unix::process::ExitStatusExt as _;
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap_or_else(|err| panic!("sleep: {err}"));
        let pid = child.id();
        // Its title is no pg_argus process: a PID taken by another process
        // than the one drawn gets no signal.
        thread::sleep(Duration::from_millis(50));
        assert_eq!(send(pid, Kind::Collector, Signal::TERM), None);
        assert_eq!(child.try_wait().ok().flatten(), None);
        let sent = send(pid, Kind::Other, Signal::TERM);
        assert_eq!(sent.map(|k| (k.pid, k.kind)), Some((pid, Kind::Other)));
        let status = child.wait().ok();
        assert_eq!(status.and_then(|s| s.signal()), Some(15));
    }

    #[test]
    fn collector_wait_within_its_slot() {
        let slot = Instant::now();
        let later = |ms| slot.checked_add(Duration::from_millis(ms)).unwrap_or(slot);
        // The wait ends before the next slot, so that it has its SIGTERM.
        let end = collector_wait_end(slot, later(30_000));
        assert!(end > slot && end < later(1_000), "{:?}", end - slot);
        // And never after the window.
        assert_eq!(collector_wait_end(slot, later(400)), later(400));
    }

    #[test]
    fn sigterm_target() {
        let window = Duration::from_secs(60);
        let ms = Duration::from_millis;
        assert_eq!(target(0, ms(29_999), window), Target::Any);
        assert_eq!(target(0, ms(30_000), window), Target::Collector);
        assert_eq!(target(1, ms(45_000), window), Target::Collector);
        assert_eq!(target(2, ms(45_000), window), Target::Any);
        assert_eq!(target(3, ms(0), window), Target::Any);
        // The random picks still come from the seed.
        let mut a = fastrand::Rng::with_seed(7);
        let mut b = fastrand::Rng::with_seed(7);
        assert_eq!(a.choice(0..10_u32), b.choice(0..10_u32));
    }

    fn at(ns: u64) -> Mono {
        Mono::from_nanos(ns)
    }

    #[test]
    fn sigterm_collector_back() {
        let ms = 1_000_000_u64;
        let oid = 16_384;
        fn schedule(records: &[Record]) -> Schedule<'_> {
            Schedule {
                records,
                interval: Duration::from_secs(30),
            }
        }
        let collector = |pid, seen: u64, exited: Option<u64>, database| Record {
            first_seen: at(seen),
            exited: exited.map(at),
            database_oid: database,
            ..record(pid, Kind::Collector, 0, None)
        };
        let k = 100 * S;
        let signalled = [(
            Kill {
                at: at(k),
                pid: 30,
                kind: Kind::Collector,
            },
            Some(oid),
        )];
        // The launcher killed meanwhile, so the next run comes 36 s after the
        // signal, within one interval plus 11 s.
        let back = [
            collector(30, k - 10 * ms, Some(k + 20 * ms), Some(oid)),
            collector(31, k + 36 * S, Some(k + 36 * S + 50 * ms), Some(oid)),
        ];
        let all = collector_conditions(&signalled, &schedule(&back));
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // 41 s is the bound; 1 ns later is not back.
        let mut edge = back.clone();
        edge[1].first_seen = at(k + 41 * S);
        assert!(collector_conditions(&signalled, &schedule(&edge))[1].pass);
        edge[1].first_seen = at(k + 41 * S + 1);
        let late = collector_conditions(&signalled, &schedule(&edge));
        assert!(!late[1].pass, "{late:?}");
        // A collector of another database does not count.
        let mut other = back.clone();
        other[1].database_oid = Some(5);
        assert!(!collector_conditions(&signalled, &schedule(&other))[1].pass);
        // Exited 11 s after the signal at the latest.
        let mut slow = back.clone();
        slow[0].exited = Some(at(k + 11 * S));
        assert!(collector_conditions(&signalled, &schedule(&slow))[1].pass);
        slow[0].exited = Some(at(k + 11 * S + 1));
        assert!(!collector_conditions(&signalled, &schedule(&slow))[1].pass);
        slow[0].exited = None;
        assert!(!collector_conditions(&signalled, &schedule(&slow))[1].pass);
        // The database from the poller when the signal did not read it; an
        // unknown database cannot be checked and fails.
        let mut unread = signalled;
        unread[0].1 = None;
        assert!(collector_conditions(&unread, &schedule(&back))[1].pass);
        let mut unknown = back.clone();
        unknown[0].database_oid = None;
        let unknown = collector_conditions(&unread, &schedule(&unknown));
        assert!(!unknown[1].pass, "{unknown:?}");
        // No collector signalled.
        let none = collector_conditions(&[], &schedule(&back));
        assert!(!none[0].pass, "{none:?}");
    }
}
