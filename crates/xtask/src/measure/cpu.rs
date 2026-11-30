//! CPU time of the pg_argus processes (design section 13.3).
//!
//! One thread polls every [`PERIOD`], 1.5 ms,: it reads the children of the
//! postmaster from `/proc/<pm>/task/<pm>/children`, classifies each new
//! child by its process title, and reads `sum_exec_runtime`, the first field
//! of `/proc/<pid>/schedstat`, of each child it follows, from a file kept
//! open. A process that leaves the list has exited; it adds half a polling
//! period for the time it ran after its last sample. The same poll records,
//! for each collector, the time it was first seen, its start time from
//! `/proc/<pid>/stat` and the database whose `base/<oid>/` it has a file
//! open in, for the start delays ([`super::ticks`]).
//!
//! The error of the figures comes from an idle window: the CPU of the
//! processes that exited in it, against the change of the postmaster's
//! `cutime + cstime`, which counts every child it waited for.

use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use argus_core::clock::Mono;

use super::memory;
use super::procfs::{self, Kind, Selector};

/// The polling period: within the 1 to 2 ms of section 13.3, with room for
/// a poll that overruns.
pub const PERIOD: Duration = Duration::from_micros(1500);

/// One process that the poller followed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// Its PID.
    pub pid: u32,
    /// `starttime` of `/proc/<pid>/stat`, in clock ticks since boot.
    pub start_ticks: u64,
    /// Its kind.
    pub kind: Kind,
    /// The poll that first saw it with its own title.
    pub first_seen: Mono,
    /// Whether it ran already at the first poll.
    pub at_first_poll: bool,
    /// `sum_exec_runtime` at its first sample, in ns.
    pub first_ns: u64,
    /// `sum_exec_runtime` at its last sample, in ns.
    pub last_ns: u64,
    /// Samples read.
    pub samples: u64,
    /// The first poll that did not list it.
    pub exited: Option<Mono>,
    /// The database directory it had a file open in (collectors only).
    pub database_oid: Option<u32>,
}

impl Record {
    /// Its CPU time within the window, in ns: from its first sample when it
    /// ran at the first poll, else from its start; plus `half_period_ns`
    /// when it exited.
    pub fn window_ns(&self, half_period_ns: u64) -> u64 {
        if self.samples == 0 {
            return 0;
        }
        let base = if self.at_first_poll { self.first_ns } else { 0 };
        let tail = if self.exited.is_some() {
            half_period_ns
        } else {
            0
        };
        self.last_ns.saturating_sub(base).saturating_add(tail)
    }

    /// Its CPU time from its start to its exit, in ns, with the half period.
    pub fn lifetime_ns(&self, half_period_ns: u64) -> u64 {
        if self.samples == 0 {
            return 0;
        }
        self.last_ns.saturating_add(half_period_ns)
    }
}

/// What a poll found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Polled {
    /// Every process followed, in order of first sight.
    pub records: Vec<Record>,
    /// Polls done.
    pub polls: u64,
    /// The first poll.
    pub started: Mono,
    /// The last poll.
    pub ended: Mono,
    /// CPU time of the poller's thread, in ns.
    pub poller_ns: Option<u64>,
    /// The collectors that a full `/proc` scan found, by (PID, start time),
    /// when asked for.
    pub scanned_collectors: Option<BTreeSet<(u32, u64)>>,
}

impl Polled {
    /// The mean polling period.
    pub fn period(&self) -> Duration {
        let polls = u32::try_from(self.polls.saturating_sub(1).max(1)).unwrap_or(u32::MAX);
        self.ended
            .saturating_since(self.started)
            .checked_div(polls)
            .unwrap_or_default()
    }

    /// Half the mean polling period, in ns.
    pub fn half_period_ns(&self) -> u64 {
        u64::try_from(self.period().as_nanos() / 2).unwrap_or(u64::MAX)
    }

    /// The window, first to last poll.
    pub fn window(&self) -> Duration {
        self.ended.saturating_since(self.started)
    }

    /// CPU time of the processes of `kinds` within the window, in ns.
    pub fn window_ns(&self, kinds: &[Kind]) -> u64 {
        let half = self.half_period_ns();
        self.records
            .iter()
            .filter(|record| kinds.contains(&record.kind))
            .map(|record| record.window_ns(half))
            .fold(0, u64::saturating_add)
    }

    /// CPU time of the processes of `kinds` as a share of one core.
    pub fn share(&self, kinds: &[Kind]) -> Option<f64> {
        let window = self.window().as_secs_f64();
        (window > 0.0).then(|| self.window_ns(kinds) as f64 / 1e9 / window)
    }

    /// CPU time, start to exit, of the processes that exited after `from`
    /// and no later than `to`, in ns.
    pub fn reaped_ns(&self, from: Mono, to: Mono) -> u64 {
        let half = self.half_period_ns();
        self.records
            .iter()
            .filter(|record| record.exited.is_some_and(|at| from < at && at <= to))
            .map(|record| record.lifetime_ns(half))
            .fold(0, u64::saturating_add)
    }

    /// The collectors that the children file found, by (PID, start time).
    pub fn collectors(&self) -> BTreeSet<(u32, u64)> {
        self.records
            .iter()
            .filter(|record| record.kind == Kind::Collector)
            .map(|record| (record.pid, record.start_ticks))
            .collect()
    }

    /// The record of `pid`, the last one when the PID was used again.
    pub fn record(&self, pid: u32) -> Option<&Record> {
        self.records.iter().rev().find(|record| record.pid == pid)
    }
}

/// The calibration error: the CPU time of the children reaped in a window,
/// `reaped_ns`, against the change of the postmaster's `cutime + cstime`,
/// `ticks` clock ticks of `ticks_per_second`; both in seconds and their
/// absolute difference.
pub fn calibration_error_s(
    reaped_ns: u64,
    ticks: u64,
    ticks_per_second: u64,
) -> Option<(f64, f64, f64)> {
    if ticks_per_second == 0 {
        return None;
    }
    let polled = reaped_ns as f64 / 1e9;
    let reference = ticks as f64 / ticks_per_second as f64;
    Some((polled, reference, (polled - reference).abs()))
}

/// What the poller follows.
#[derive(Clone, Debug)]
pub struct Options {
    /// The postmaster.
    pub pm: u32,
    /// Which children.
    pub selector: Selector,
    /// The `base` directory of the data directory, canonical, to find the
    /// database of each collector.
    pub base: Option<PathBuf>,
    /// Also scan all of `/proc` at every poll for the collectors.
    pub full_scan: bool,
    /// Where to publish the followed children that have not exited, for
    /// the memory sampler.
    pub live: Option<memory::Live>,
}

enum State {
    /// Still has the postmaster's title.
    Pending,
    /// Not followed.
    Ignored,
    /// Followed: its record and its open `schedstat`.
    Followed(usize, Option<File>),
}

struct Slot {
    seen: u64,
    state: State,
}

/// Polls every [`PERIOD`] until `stop` is set, then once more.
pub fn poll(options: &Options, stop: &AtomicBool) -> Result<Polled, String> {
    let pm = options.pm;
    let pm_title = procfs::read_title(pm).map_err(|err| format!("postmaster {pm}: {err}"))?;
    let children = procfs::open_children(pm).map_err(|err| format!("postmaster {pm}: {err}"))?;
    let mut buf = Vec::new();
    let mut small = Vec::new();
    let mut slots: HashMap<u32, Slot> = HashMap::new();
    let mut records: Vec<Record> = Vec::new();
    let mut scanned = options.full_scan.then(BTreeSet::new);
    let mut polls = 0_u64;
    let started = Mono::now();
    let mut ended = started;
    let mut next = Instant::now();
    let mut changed = false;
    loop {
        let last = stop.load(Ordering::SeqCst);
        let now = Mono::now();
        let text = match procfs::read_from_start(&children, &mut buf) {
            Ok(text) => text,
            Err(err) if polls == 0 => return Err(format!("postmaster {pm}: children: {err}")),
            // The postmaster is gone.
            Err(_) => break,
        };
        polls = polls.saturating_add(1);
        ended = now;
        for pid in procfs::parse_children(text).unwrap_or_default() {
            let slot = slots.entry(pid).or_insert(Slot {
                seen: polls,
                state: State::Pending,
            });
            slot.seen = polls;
            if let State::Pending = slot.state {
                let Ok(title) = procfs::read_title(pid) else {
                    continue;
                };
                if title == pm_title {
                    continue;
                }
                let kind = Kind::of(&title);
                if !options.selector.follows(kind) {
                    slot.state = State::Ignored;
                    continue;
                }
                let Ok(stat) = procfs::read_stat(pid) else {
                    continue;
                };
                records.push(Record {
                    pid,
                    start_ticks: stat.starttime,
                    kind,
                    first_seen: now,
                    at_first_poll: polls == 1,
                    first_ns: 0,
                    last_ns: 0,
                    samples: 0,
                    exited: None,
                    database_oid: None,
                });
                let file = File::open(format!("/proc/{pid}/schedstat")).ok();
                slot.state = State::Followed(records.len().saturating_sub(1), file);
                changed = true;
            }
            let State::Followed(index, Some(file)) = &slot.state else {
                continue;
            };
            let Some(record) = records.get_mut(*index) else {
                continue;
            };
            if let Some(ns) = procfs::read_from_start(file, &mut small)
                .ok()
                .and_then(procfs::parse_schedstat)
            {
                if record.samples == 0 {
                    record.first_ns = ns;
                }
                record.last_ns = ns;
                record.samples = record.samples.saturating_add(1);
            }
            if record.kind == Kind::Collector
                && record.database_oid.is_none()
                && let Some(base) = &options.base
            {
                record.database_oid = procfs::open_database(pid, base);
            }
        }
        slots.retain(|_, slot| {
            if slot.seen == polls {
                return true;
            }
            if let State::Followed(index, _) = slot.state
                && let Some(record) = records.get_mut(index)
            {
                record.exited.get_or_insert(now);
                changed = true;
            }
            false
        });
        if changed && let Some(live) = &options.live {
            let followed = records
                .iter()
                .filter(|record| record.exited.is_none())
                .map(|record| memory::Process {
                    pid: record.pid,
                    start_ticks: record.start_ticks,
                    kind: record.kind,
                })
                .collect();
            *live.lock().unwrap_or_else(PoisonError::into_inner) = followed;
            changed = false;
        }
        if let Some(scanned) = &mut scanned {
            scan(pm, &pm_title, scanned);
        }
        if last {
            break;
        }
        next = next.checked_add(PERIOD).unwrap_or(next);
        let left = next.saturating_duration_since(Instant::now());
        if left.is_zero() {
            next = Instant::now();
        } else {
            thread::sleep(left);
        }
    }
    let poller_ns = fs::read_to_string("/proc/thread-self/schedstat")
        .ok()
        .and_then(|text| procfs::parse_schedstat(&text));
    Ok(Polled {
        records,
        polls,
        started,
        ended,
        poller_ns,
        scanned_collectors: scanned,
    })
}

/// Adds the collectors among the children of `pm` that a scan of every
/// process in `/proc` finds.
fn scan(pm: u32, pm_title: &str, found: &mut BTreeSet<(u32, u64)>) {
    let Ok(entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = procfs::read_stat(pid) else {
            continue;
        };
        if stat.ppid != pm {
            continue;
        }
        let Ok(title) = procfs::read_title(pid) else {
            continue;
        };
        if title != pm_title && Kind::of(&title) == Kind::Collector {
            found.insert((pid, stat.starttime));
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::float_cmp,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; the figures are exact and small"
    )]

    use super::*;

    fn record(
        kind: Kind,
        at_first_poll: bool,
        first: u64,
        last: u64,
        exited: Option<u64>,
    ) -> Record {
        Record {
            pid: 1,
            start_ticks: 0,
            kind,
            first_seen: Mono::from_nanos(0),
            at_first_poll,
            first_ns: first,
            last_ns: last,
            samples: 2,
            exited: exited.map(Mono::from_nanos),
            database_oid: None,
        }
    }

    #[test]
    fn schedstat_window() {
        // Alive before the window: from its first sample.
        assert_eq!(
            record(Kind::Launcher, true, 1_000, 5_000, None).window_ns(500),
            4_000
        );
        // Started in the window and exited: all of it, plus half a period.
        assert_eq!(
            record(Kind::Collector, false, 1_000, 5_000, Some(9)).window_ns(500),
            5_500
        );
        // Alive before the window and exited in it.
        assert_eq!(
            record(Kind::Collector, true, 1_000, 5_000, Some(9)).window_ns(500),
            4_500
        );
        // Start to exit, whenever it started.
        assert_eq!(
            record(Kind::Collector, true, 1_000, 5_000, Some(9)).lifetime_ns(500),
            5_500
        );
        let mut unsampled = record(Kind::Collector, false, 0, 0, Some(9));
        unsampled.samples = 0;
        assert_eq!(unsampled.window_ns(500), 0);
        assert_eq!(unsampled.lifetime_ns(500), 0);
    }

    #[test]
    fn polled_sums() {
        // 1 001 polls over 2 s: a period of 2 ms, half of it 1 ms.
        let polled = Polled {
            records: vec![
                record(Kind::Launcher, true, 1_000_000, 3_000_000, None),
                record(Kind::Collector, false, 0, 10_000_000, Some(500_000_000)),
                record(Kind::Collector, false, 0, 20_000_000, Some(2_500_000_000)),
                record(Kind::Other, false, 0, 7_000_000, Some(600_000_000)),
            ],
            polls: 1_001,
            started: Mono::from_nanos(1_000_000_000),
            ended: Mono::from_nanos(3_000_000_000),
            poller_ns: None,
            scanned_collectors: None,
        };
        assert_eq!(polled.period(), Duration::from_millis(2));
        assert_eq!(polled.half_period_ns(), 1_000_000);
        assert_eq!(
            polled.window_ns(&[Kind::Collector]),
            11_000_000 + 21_000_000
        );
        assert_eq!(
            polled.window_ns(&[Kind::Launcher, Kind::Collector]),
            2_000_000 + 32_000_000
        );
        assert_eq!(polled.share(&[Kind::Launcher]), Some(0.001));
        // Exited in (0.4 s, 1 s]: the first collector and the other child.
        assert_eq!(
            polled.reaped_ns(
                Mono::from_nanos(400_000_000),
                Mono::from_nanos(1_000_000_000)
            ),
            11_000_000 + 8_000_000
        );
    }

    #[test]
    fn calibration() {
        // 1.23 s polled against 120 ticks of 100 a second.
        let (polled, reference, error) = calibration_error_s(1_230_000_000, 120, 100).unwrap();
        assert_eq!(polled, 1.23);
        assert_eq!(reference, 1.2);
        assert!((error - 0.03).abs() < 1e-12, "{error}");
        assert_eq!(calibration_error_s(1, 1, 0), None);
    }
}
