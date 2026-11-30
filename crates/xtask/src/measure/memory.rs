//! Private memory of the pg_argus processes (design sections 13.3 and S5):
//! the peak of each process, sampled every 10 ms for each collector while it
//! runs and every second for the launcher, the exporters and any other
//! child. The processes are those that the CPU poller ([`super::cpu`])
//! finds among the children of the postmaster and publishes in a [`Live`]
//! list, so there is no second scan of the children.
//!
//! Private memory is S5's: the private pages (`Private_Clean` and
//! `Private_Dirty`) of the anonymous private mappings, those with no path or a
//! `[...]` name, as the integration test of S5 counts them. The main shared
//! memory, the DSM segments under `/dev/shm` and SysV segments are shared
//! mappings and are left out. `/proc/<pid>/smaps_rollup` adds up every
//! mapping, with the shared memory pages that only this process touched, so
//! the mappings are read from `/proc/<pid>/smaps`.

use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use super::procfs::{Kind, Selector};

/// How often the launcher, the exporters and any other child are sampled.
pub const PERIOD: Duration = Duration::from_secs(1);

/// How often each collector is sampled while it runs: a tier XS collector
/// lives 15 to 80 ms (design section 13.3).
pub const COLLECTOR_PERIOD: Duration = Duration::from_millis(10);

/// The sampling period of a process of `kind`.
pub fn period(kind: Kind) -> Duration {
    match kind {
        Kind::Collector => COLLECTOR_PERIOD,
        _ => PERIOD,
    }
}

/// A child of the postmaster that the CPU poller follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Process {
    /// Its PID.
    pub pid: u32,
    /// Its start time, in clock ticks: with the PID, its identity.
    pub start_ticks: u64,
    /// Its kind.
    pub kind: Kind,
}

/// When each process is next due for a sample, by the period of its kind,
/// from the time it is first seen.
#[derive(Clone, Debug, Default)]
pub struct Schedule {
    next: HashMap<(u32, u64), Duration>,
}

impl Schedule {
    /// The processes of `live` due at `now`, a time since the sampler
    /// started; forgets the processes no longer live.
    pub fn due(&mut self, live: &[Process], now: Duration) -> Vec<Process> {
        self.next
            .retain(|key, _| live.iter().any(|p| (p.pid, p.start_ticks) == *key));
        let mut due = Vec::new();
        for process in live {
            let next = self
                .next
                .entry((process.pid, process.start_ticks))
                .or_insert(now);
            if *next > now {
                continue;
            }
            due.push(*process);
            let period = period(process.kind);
            let after = next.saturating_add(period);
            *next = if after > now {
                after
            } else {
                now.saturating_add(period)
            };
        }
        due
    }
}

/// The children that the CPU poller follows and that have not exited,
/// published after each poll that changed them.
pub type Live = Arc<Mutex<Vec<Process>>>;

/// S5's private memory of one `/proc/<pid>/smaps`, in bytes.
pub fn private_anonymous_bytes(smaps: &str) -> Option<u64> {
    let mut kib = 0_u64;
    let mut counted = false;
    for line in smaps.lines() {
        let mut fields = line.split_whitespace();
        let Some(first) = fields.next() else { continue };
        if first.contains('-') && !first.ends_with(':') {
            // A mapping: address, perms, offset, device, inode, path.
            let perms = fields.next().unwrap_or_default();
            let path = fields.nth(3).unwrap_or_default();
            counted = perms.ends_with('p') && (path.is_empty() || path.starts_with('['));
        } else if counted && (first == "Private_Clean:" || first == "Private_Dirty:") {
            kib = kib.checked_add(fields.next()?.parse().ok()?)?;
        }
    }
    kib.checked_mul(1024)
}

/// The peak of one process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Peak {
    /// Its PID.
    pub pid: u32,
    /// Its kind.
    pub kind: Kind,
    /// The largest sample, in bytes.
    pub bytes: u64,
    /// Samples taken.
    pub samples: u32,
}

/// The peaks of every process sampled.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Peaks {
    /// One per process, by (PID, start time).
    pub processes: Vec<Peak>,
}

impl Peaks {
    /// The largest peak of the processes of `kind`, none without a sample.
    pub fn of(&self, kind: Kind) -> Option<u64> {
        self.processes
            .iter()
            .filter(|peak| peak.kind == kind && peak.samples > 0)
            .map(|peak| peak.bytes)
            .max()
    }

    /// Samples of the processes of `kind`.
    pub fn samples(&self, kind: Kind) -> u64 {
        self.processes
            .iter()
            .filter(|peak| peak.kind == kind)
            .map(|peak| u64::from(peak.samples))
            .sum()
    }

    /// The peak of `pid`.
    pub fn of_pid(&self, pid: u32) -> Option<u64> {
        self.processes
            .iter()
            .filter(|peak| peak.pid == pid && peak.samples > 0)
            .map(|peak| peak.bytes)
            .max()
    }
}

/// Samples the processes of `live` that `selector` follows, each by the
/// period of its kind, until `stop` is set.
pub fn sample(live: &Live, selector: Selector, stop: &AtomicBool) -> Result<Peaks, String> {
    let started = Instant::now();
    let mut schedule = Schedule::default();
    let mut peaks: HashMap<(u32, u64), Peak> = HashMap::new();
    let mut next = started;
    loop {
        let processes: Vec<Process> = live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|process| selector.follows(process.kind))
            .copied()
            .collect();
        for process in schedule.due(&processes, started.elapsed()) {
            let pid = process.pid;
            // A process that exited since the poll has no file left.
            let Some(bytes) = fs::read_to_string(format!("/proc/{pid}/smaps"))
                .ok()
                .and_then(|text| private_anonymous_bytes(&text))
            else {
                continue;
            };
            let peak = peaks.entry((pid, process.start_ticks)).or_insert(Peak {
                pid,
                kind: process.kind,
                bytes: 0,
                samples: 0,
            });
            peak.bytes = peak.bytes.max(bytes);
            peak.samples = peak.samples.saturating_add(1);
        }
        next = next.checked_add(COLLECTOR_PERIOD).unwrap_or(next);
        if wait_until(next, stop) {
            break;
        }
    }
    let mut processes: Vec<Peak> = peaks.into_values().collect();
    processes.sort_by_key(|peak| (peak.kind, peak.pid));
    Ok(Peaks { processes })
}

/// Sleeps until `deadline` in steps of at most 50 ms; true when `stop` was
/// set meanwhile.
pub(crate) fn wait_until(deadline: Instant, stop: &AtomicBool) -> bool {
    loop {
        if stop.load(Ordering::SeqCst) {
            return true;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        thread::sleep(left.min(Duration::from_millis(50)));
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; its sizes are small"
    )]

    use super::*;

    /// Mappings of a postmaster child: what S5 counts and what it does not.
    const SMAPS: &str = "\
55d0c0000000-55d0c0100000 r-xp 00000000 08:01 1234 /usr/lib/postgresql/bin/postgres
Rss:                 800 kB
Private_Clean:       100 kB
Private_Dirty:         0 kB
VmFlags: rd ex mr mw me
55d0c1000000-55d0c2000000 rw-p 00000000 00:00 0 [heap]
Rss:                3000 kB
Shared_Dirty:        500 kB
Private_Clean:         4 kB
Private_Dirty:      2000 kB
VmFlags: rd wr mr mw me ac
7f0000000000-7f0004000000 rw-p 00000000 00:00 0
Private_Clean:         0 kB
Private_Dirty:     65540 kB
7f1000000000-7f1008000000 rw-s 00000000 00:01 5 /dev/zero (deleted)
Private_Dirty:     30000 kB
7f2000000000-7f2000100000 rw-s 00000000 00:19 77 /dev/shm/PostgreSQL.1804289383
Private_Dirty:       900 kB
7ffd00000000-7ffd00021000 rw-p 00000000 00:00 0 [stack]
Private_Dirty:        40 kB
";

    #[test]
    fn smaps_parse() {
        // Heap 4 + 2000, the anonymous mapping 65540, the stack 40.
        assert_eq!(
            private_anonymous_bytes(SMAPS),
            Some((4 + 2000 + 65_540 + 40) * 1024)
        );
        assert_eq!(private_anonymous_bytes(""), Some(0));
    }

    #[test]
    fn schedule_by_kind() {
        let ms = Duration::from_millis;
        let process = |pid, kind| Process {
            pid,
            start_ticks: 100,
            kind,
        };
        let launcher = process(1, Kind::Launcher);
        let exporter = process(2, Kind::Exporter);
        let first = process(10, Kind::Collector);
        let second = process(11, Kind::Collector);
        let mut schedule = Schedule::default();
        // Each process is due when first seen.
        assert_eq!(
            schedule.due(&[launcher, exporter, first], ms(0)),
            [launcher, exporter, first]
        );
        assert_eq!(schedule.due(&[launcher, exporter, first], ms(5)), []);
        // A collector every 10 ms, a new one at once.
        assert_eq!(schedule.due(&[launcher, exporter, first], ms(10)), [first]);
        assert_eq!(
            schedule.due(&[launcher, exporter, first, second], ms(20)),
            [first, second]
        );
        // The first collector exits and is forgotten; the same PID started
        // again is a new process, due at once.
        assert_eq!(
            schedule.due(&[launcher, exporter, second], ms(30)),
            [second]
        );
        let again = Process {
            start_ticks: 200,
            ..first
        };
        assert_eq!(
            schedule.due(&[launcher, exporter, second, again], ms(35)),
            [again]
        );
        // A sample that comes late does not bunch the next ones.
        assert_eq!(
            schedule.due(&[launcher, exporter, second, again], ms(75)),
            [second, again]
        );
        assert_eq!(
            schedule.due(&[launcher, exporter, second, again], ms(80)),
            []
        );
        // The launcher and the exporters every second.
        assert_eq!(
            schedule.due(&[launcher, exporter, second, again], ms(1000)),
            [launcher, exporter, second, again]
        );
        assert_eq!(period(Kind::Collector), ms(10));
        assert_eq!(period(Kind::Launcher), ms(1000));
        assert_eq!(period(Kind::Exporter), ms(1000));
    }

    #[test]
    fn peaks_by_kind() {
        let peaks = Peaks {
            processes: vec![
                Peak {
                    pid: 10,
                    kind: Kind::Launcher,
                    bytes: 5,
                    samples: 3,
                },
                Peak {
                    pid: 11,
                    kind: Kind::Collector,
                    bytes: 7,
                    samples: 1,
                },
                Peak {
                    pid: 12,
                    kind: Kind::Collector,
                    bytes: 9,
                    samples: 2,
                },
            ],
        };
        assert_eq!(peaks.of(Kind::Launcher), Some(5));
        assert_eq!(peaks.of(Kind::Collector), Some(9));
        assert_eq!(peaks.of(Kind::Exporter), None);
        assert_eq!(peaks.samples(Kind::Collector), 3);
        assert_eq!(peaks.of_pid(11), Some(7));
    }
}
