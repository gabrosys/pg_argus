//! The measurements of a run (design section 13.3), taken alongside a load
//! phase or an idle window, and the figures they give for the report.
//!
//! - [`memory`]: private memory of the launcher and the collectors, every
//!   second;
//! - [`cpu`]: CPU time of the pg_argus processes, polled every 1.5 ms, and the
//!   collectors' start times and databases;
//! - [`ticks`]: the delay of each collector start after its tick;
//! - [`xids`]: transaction IDs used by pg_argus;
//! - [`longest`]: the longest active query of pg_argus, every 100 ms;
//! - [`selfmetrics`]: figures from the self-metrics that the receiver gets.
//!
//! [`checks`] runs the checks of each measurement against a server.

pub mod checks;
pub mod cpu;
pub mod longest;
pub mod memory;
pub mod procfs;
pub mod selfmetrics;
pub mod ticks;
pub mod xids;

use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crate::env::server::Server;
use crate::load::LoadResult;
use crate::report::Figures;
use procfs::{Kind, Selector};

/// A measurement that cannot be taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureError(pub String);

impl fmt::Display for MeasureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MeasureError {}

impl From<String> for MeasureError {
    fn from(why: String) -> Self {
        Self(why)
    }
}

/// The p99 of `values` by nearest rank: the value at rank `ceil(0.99 n)`.
pub fn p99(values: &mut [f64]) -> Option<f64> {
    let rank = values.len().saturating_mul(99).div_ceil(100);
    let index = rank.checked_sub(1)?;
    values.sort_unstable_by(f64::total_cmp);
    values.get(index).copied()
}

/// What to measure during a window.
#[derive(Clone, Debug, Default)]
pub struct Probes {
    /// The CPU poller.
    pub cpu: Option<cpu::Options>,
    /// The memory sampler, of these children.
    pub memory: Option<Selector>,
    /// The `pg_stat_activity` sampler.
    pub longest: bool,
    /// The two reads of `pg_snapshot_xmax`.
    pub xids: bool,
}

/// What a window measured.
#[derive(Clone, Debug, Default)]
pub struct Measured {
    /// The CPU poller's records.
    pub cpu: Option<cpu::Polled>,
    /// The memory peaks.
    pub memory: Option<memory::Peaks>,
    /// The `pg_stat_activity` sampler's longest query, samples and overruns.
    pub longest: Option<longest::Sampled>,
    /// `pg_snapshot_xmax` before and after.
    pub xmax: Option<(u64, u64)>,
}

impl Measured {
    /// The transaction IDs that pg_argus used, given the load of the window.
    pub fn xids(&self, load: Option<&LoadResult>) -> Option<i128> {
        let (before, after) = self.xmax?;
        let (transactions, failed) = load.map_or((0, 0), |l| (l.transactions, l.failed));
        Some(xids::used(before, after, transactions, failed))
    }

    /// Writes the figures measured into `figures`, with `load` the load of
    /// the window.
    pub fn apply(&self, figures: &mut Figures, load: Option<&LoadResult>) {
        if let Some(polled) = &self.cpu {
            figures.cpu_all_share =
                polled.share(&[Kind::Launcher, Kind::Collector, Kind::Exporter]);
            figures.cpu_collectors_share = polled.share(&[Kind::Collector]);
            let window = polled.window().as_secs_f64();
            figures.poller_cpu_share = polled
                .poller_ns
                .filter(|_| window > 0.0)
                .map(|ns| ns as f64 / 1e9 / window);
        }
        if let Some(peaks) = &self.memory {
            figures.launcher_memory_bytes = peaks.of(Kind::Launcher);
            figures.collector_memory_bytes = peaks.of(Kind::Collector);
        }
        if let Some(sampled) = self.longest {
            figures.longest_query_s = sampled.longest;
        }
        // A negative count means that the load assigned fewer IDs than it
        // counts: no figure.
        if self.xmax.is_some() {
            figures.xids = self.xids(load).and_then(|used| u64::try_from(used).ok());
        }
    }
}

/// Runs `work` with the `probes` of `server` running, its files in
/// `run_dir`, and returns what it returned and what they measured.
pub fn during<T>(
    server: &Server,
    run_dir: &Path,
    probes: &Probes,
    work: impl FnOnce() -> Result<T, MeasureError>,
) -> Result<(T, Measured), MeasureError> {
    let pm = server.pid()?;
    std::fs::create_dir_all(run_dir)
        .map_err(|err| MeasureError(format!("{}: {err}", run_dir.display())))?;
    let stop = AtomicBool::new(false);
    let stop = &stop;
    thread::scope(|scope| {
        let poller = probes
            .cpu
            .as_ref()
            .map(|options| scope.spawn(move || cpu::poll(options, stop)));
        let sampler = probes
            .memory
            .map(|selector| scope.spawn(move || memory::sample(pm, selector, stop)));
        let finish = |measured: &mut Measured| -> Result<(), MeasureError> {
            stop.store(true, Ordering::SeqCst);
            if let Some(poller) = poller {
                measured.cpu = Some(join(poller)?);
            }
            if let Some(sampler) = sampler {
                measured.memory = Some(join(sampler)?);
            }
            Ok(())
        };
        let mut measured = Measured::default();
        let result = (|| {
            let psa = probes
                .longest
                .then(|| longest::Sampler::start(server))
                .transpose()?;
            let before = probes.xids.then(|| xids::read_xmax(server)).transpose()?;
            let out = work();
            let after = probes.xids.then(|| xids::read_xmax(server)).transpose();
            if let Some(psa) = psa {
                measured.longest = Some(psa.stop()?);
            }
            let out = out?;
            measured.xmax = before.zip(after?);
            Ok::<T, MeasureError>(out)
        })();
        let finished = finish(&mut measured);
        let out = result?;
        finished?;
        Ok((out, measured))
    })
}

fn join<T>(handle: thread::ScopedJoinHandle<'_, Result<T, String>>) -> Result<T, MeasureError> {
    handle
        .join()
        .map_err(|_| MeasureError("a measurement thread panicked".to_owned()))?
        .map_err(MeasureError)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::float_cmp, reason = "the figures are exact")]

    use super::*;

    #[test]
    fn figures_applied() {
        use argus_core::clock::Mono;
        let record = |kind, last_ns| cpu::Record {
            pid: 1,
            start_ticks: 0,
            kind,
            first_seen: Mono::from_nanos(0),
            at_first_poll: true,
            first_ns: 0,
            last_ns,
            samples: 2,
            exited: None,
            database_oid: None,
        };
        let measured = Measured {
            cpu: Some(cpu::Polled {
                records: vec![
                    record(Kind::Launcher, 100_000_000),
                    record(Kind::Collector, 300_000_000),
                    record(Kind::Other, 900_000_000),
                ],
                polls: 3,
                started: Mono::from_nanos(0),
                ended: Mono::from_nanos(10_000_000_000),
                poller_ns: Some(500_000_000),
                scanned_collectors: None,
            }),
            memory: Some(memory::Peaks {
                processes: vec![memory::Peak {
                    pid: 1,
                    kind: Kind::Launcher,
                    bytes: 4096,
                    samples: 1,
                }],
            }),
            longest: Some(longest::Sampled {
                longest: Some(1.5),
                samples: 10,
                overruns: 0,
            }),
            xmax: Some((100, 160)),
        };
        let load = LoadResult {
            transactions: 50,
            failed: 7,
            aborted_clients: 0,
            seconds: 10,
            tps: 5.0,
            p99_latency_s: None,
        };
        let mut figures = Figures::default();
        measured.apply(&mut figures, Some(&load));
        let near = |got: Option<f64>, want: f64| {
            assert!(
                got.is_some_and(|got| (got - want).abs() < 1e-12),
                "{got:?} for {want}"
            );
        };
        // 0.1 + 0.3 s of pg_argus, 0.3 s of collectors and 0.5 s of the
        // poller in 10 s.
        near(figures.cpu_all_share, 0.04);
        near(figures.cpu_collectors_share, 0.03);
        near(figures.poller_cpu_share, 0.05);
        assert_eq!(figures.launcher_memory_bytes, Some(4096));
        assert_eq!(figures.collector_memory_bytes, None);
        assert_eq!(figures.longest_query_s, Some(1.5));
        assert_eq!(figures.xids, Some(3));
        // More transactions counted than IDs assigned: no figure.
        let mut short = figures.clone();
        let fewer = LoadResult {
            transactions: 70,
            ..load
        };
        measured.apply(&mut short, Some(&fewer));
        assert_eq!(short.xids, None);
    }

    #[test]
    fn p99_rank() {
        let mut values: Vec<f64> = (1..=200).map(f64::from).collect();
        assert_eq!(p99(&mut values), Some(198.0));
        assert_eq!(p99(&mut [0.5]), Some(0.5));
        assert_eq!(p99(&mut []), None);
    }
}
