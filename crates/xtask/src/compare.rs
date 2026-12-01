//! The paired comparison of a run (design sections 13.3 and 13.4): the order
//! of its windows, the noise, and a verdict per target.
//!
//! # Order
//!
//! Each load of the tier is a group: the rate limit, then saturation for a
//! tier with saturation pairs; saturation alone for a run at saturation
//! only, on a machine that cannot sustain the rate. A group starts with the
//! server without pg_argus against itself: two windows of the pair length,
//! the A/A run, whose difference is the noise of that load. Then come the
//! group's pairs in alternating order: without then with, with then
//! without, and so on. The calibration, an idle window of the pair length
//! that gives the error of the CPU figures (section 13.3), runs once, right
//! after the first start with pg_argus, before the first window with it.
//!
//! The server starts again where the arm changes. Each start is followed by
//! the tier's warm-up: its load for `warm_up_s`, not measured; a change of
//! load without a restart, and the end of the calibration, get one too. The
//! calibration itself is idle and needs none. Windows of the same arm and
//! load that follow each other run on the same start, without another
//! warm-up. So every measured window with load comes after a warm-up of its
//! own server and load, and a tier XS run starts the server three times:
//! without pg_argus for the A/A and the first window of pair 0, with it for
//! the calibration and the pg_argus windows of pairs 0 and 1, and without it
//! again.
//!
//! # Noise
//!
//! The noise of a load is the relative difference of the second A/A window
//! of that load against the first, in TPS and in p99 latency, in percent. A
//! run is noisy when the TPS noise of one of its loads is above 1 %, or its
//! p99 noise above the p99 target of its tier in section 13.4. Tiers XS and XL have no figure target, so for them only
//! the TPS noise counts. A noisy run is repeated at most three times; the
//! last attempt is the one reported, with `noisy` when it is still noisy.
//!
//! # Verdicts
//!
//! A difference between the arms is the mean over the pairs of the relative
//! difference of each pair, in percent: TPS lost over the pairs at
//! saturation, against the TPS noise at saturation, the p99 increase over
//! the pairs at the rate limit, against the p99 noise at the rate limit;
//! without such pairs or that noise the figure is not measured. A
//! difference within the noise counts as no difference: it is taken as 0. Every other figure is the
//! worst over the windows with pg_argus: the highest one, or the total for
//! skipped ticks and transaction IDs. A figure that one of those windows did
//! not take gives the verdict `not_measured`, never a pass: it fails the run
//! ([`blocks`]), except for the event and server log lags, whose loads run
//! only from the phases that build them (3 and 4).
//!
//! # Delivery
//!
//! Metrics are checked per export (section 13.5), with R the series
//! received that `argus_self_series` counts ([`crate::delivery::counted`])
//! and E that gauge: an export fails when R is above E, when it has no E,
//! or when `argus_self_export_dropped_points_total` rises to the next
//! export. R equal to E passes. R below E passes only while at least one
//! entry is stopped ([`crate::delivery::Ledger`]) and E minus R is at most
//! the series that the stopped entries carried in the last export where
//! they were exported; those entries are named. Otherwise it fails and
//! names the series of the export before that it lacks. Each measured
//! window must have at least one export. The receiver's counter decreases
//! without a new start time, schema errors, series that should have
//! disappeared and points of an export older than the one being received
//! (late retries, which a receiver that always answers 200 never causes)
//! fail it too.

use otlp_receiver::Stats;

use crate::delivery::{Count, dropped_rise};
use crate::report::{Arm, Figures, Load, Noise, Outcome, Pair, Target, Verdict};
use crate::tier::{Tier, TierName};

/// The TPS noise above which a run is noisy, in percent.
pub const TPS_NOISE_PERCENT: f64 = 1.0;

/// The repeats of a noisy run, after its first attempt.
pub const MAX_REPEATS: u32 = 3;

/// `pg_argus.query_timeout` when the configuration does not set it, in
/// seconds (design section 5).
pub const DEFAULT_QUERY_TIMEOUT_S: f64 = 10.0;

/// What a window of the comparison is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Window {
    /// The first window of the A/A run.
    AaFirst,
    /// The second window of the A/A run.
    AaSecond,
    /// The idle window with pg_argus that gives the error of the CPU
    /// figures.
    Calibration,
    /// A window of pair `index`, from 0.
    Pair(u32),
}

/// One measured window of the comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Step {
    /// What the window is for.
    pub window: Window,
    /// The arm that runs.
    pub arm: Arm,
    /// The load of the window and its warm-up: at the rate limit or at
    /// saturation. The calibration window itself is idle.
    pub load: Load,
    /// Whether the server starts in `arm` before the window.
    pub start: bool,
    /// The warm-up before the window, after a start or a change of load.
    pub warm_up_s: Option<u32>,
    /// The length of the window.
    pub seconds: u32,
}

/// The windows of a comparison of `tier`, in run order; at saturation only
/// when `saturation_only`.
pub fn order(tier: &Tier, saturation_only: bool) -> Vec<Step> {
    let loads: &[Load] = if saturation_only {
        &[Load::Saturation]
    } else if tier.saturation {
        &[Load::Rate, Load::Saturation]
    } else {
        &[Load::Rate]
    };
    let mut windows = Vec::new();
    let mut index = 0_u32;
    let mut calibrated = false;
    for load in loads.iter().copied() {
        windows.push((Window::AaFirst, Arm::Without, load));
        windows.push((Window::AaSecond, Arm::Without, load));
        for nth in 0..tier.pairs {
            let arms = if nth % 2 == 0 {
                [Arm::Without, Arm::With]
            } else {
                [Arm::With, Arm::Without]
            };
            for arm in arms {
                if arm == Arm::With && !calibrated {
                    windows.push((Window::Calibration, Arm::With, load));
                    calibrated = true;
                }
                windows.push((Window::Pair(index), arm, load));
            }
            index = index.saturating_add(1);
        }
    }
    let mut steps: Vec<Step> = Vec::new();
    for (window, arm, load) in windows {
        let previous = steps.last();
        let start = previous.is_none_or(|last| last.arm != arm);
        let warm = window != Window::Calibration
            && (start
                || previous
                    .is_some_and(|last| last.load != load || last.window == Window::Calibration));
        steps.push(Step {
            window,
            arm,
            load,
            start,
            warm_up_s: warm.then_some(tier.warm_up_s),
            seconds: tier.pair_length_s,
        });
    }
    steps
}

/// The difference of `value` against `reference`, in percent of
/// `reference`; none when `reference` is not above 0.
pub fn relative_percent(reference: f64, value: f64) -> Option<f64> {
    (reference > 0.0).then(|| (value - reference).abs() * 100.0 / reference)
}

/// The noise of the A/A windows `first` and `second`; none when one of
/// them has no TPS or p99 latency.
pub fn noise(first: &Figures, second: &Figures) -> Option<Noise> {
    Some(Noise {
        tps_percent: relative_percent(first.tps?, second.tps?)?,
        p99_latency_percent: relative_percent(first.p99_latency_s?, second.p99_latency_s?)?,
    })
}

/// The noise of each load of a run: of its A/A at the rate limit and of
/// its A/A at saturation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Noises {
    /// At the rate limit.
    pub rate: Option<Noise>,
    /// At saturation.
    pub saturation: Option<Noise>,
}

impl Noises {
    /// The noise at `load`.
    pub fn at(&self, load: Load) -> Option<&Noise> {
        match load {
            Load::Rate => self.rate.as_ref(),
            Load::Saturation => self.saturation.as_ref(),
        }
    }
}

/// The figure targets of a tier, in section 13.4.
#[derive(Clone, Copy, Debug)]
struct Limits {
    tps_lost_percent: f64,
    p99_increase_percent: f64,
    cpu_all_share: f64,
    cpu_collectors_share: f64,
    launcher_memory_mib: f64,
    collector_memory_mib: f64,
    collector_run_p99_s: f64,
    start_delay_p99_s: f64,
    snapshot_send_s: f64,
    event_lag_p99_s: f64,
    server_log_lag_p99_s: f64,
}

/// The figure targets of `tier`; none for XS and XL.
fn limits(tier: TierName) -> Option<Limits> {
    match tier {
        TierName::S => Some(Limits {
            tps_lost_percent: 2.0,
            p99_increase_percent: 2.0,
            cpu_all_share: 0.02,
            cpu_collectors_share: 0.01,
            launcher_memory_mib: 96.0,
            collector_memory_mib: 64.0,
            collector_run_p99_s: 0.1,
            start_delay_p99_s: 1.0,
            snapshot_send_s: 1.0,
            event_lag_p99_s: 5.0,
            server_log_lag_p99_s: 3.0,
        }),
        TierName::M => Some(Limits {
            tps_lost_percent: 3.0,
            p99_increase_percent: 5.0,
            cpu_all_share: 0.25,
            cpu_collectors_share: 0.15,
            launcher_memory_mib: 384.0,
            collector_memory_mib: 64.0,
            collector_run_p99_s: 0.1,
            start_delay_p99_s: 3.0,
            snapshot_send_s: 10.0,
            event_lag_p99_s: 10.0,
            server_log_lag_p99_s: 5.0,
        }),
        TierName::L => Some(Limits {
            tps_lost_percent: 5.0,
            p99_increase_percent: 10.0,
            cpu_all_share: 0.60,
            cpu_collectors_share: 0.40,
            launcher_memory_mib: 448.0,
            collector_memory_mib: 64.0,
            collector_run_p99_s: 0.2,
            start_delay_p99_s: 10.0,
            snapshot_send_s: 15.0,
            event_lag_p99_s: 15.0,
            server_log_lag_p99_s: 10.0,
        }),
        TierName::Xs | TierName::Xl => None,
    }
}

/// The p99 target of `tier`, in percent; none for a tier without figure
/// targets.
pub fn p99_target_percent(tier: TierName) -> Option<f64> {
    limits(tier).map(|limits| limits.p99_increase_percent)
}

/// Whether `noise` makes a run of `tier` noisy. Tiers XS and XL have no p99
/// target (section 13.3: the pass conditions of XS are not figures; 13.4:
/// XL has no target), so only their TPS noise counts.
pub fn is_noisy(tier: TierName, noise: &Noise) -> bool {
    noise.tps_percent > TPS_NOISE_PERCENT
        || p99_target_percent(tier).is_some_and(|target| noise.p99_latency_percent > target)
}

/// Whether `noises` make a run of `tier` noisy: the noise of one of its
/// loads does.
pub fn are_noisy(tier: TierName, noises: &Noises) -> bool {
    [&noises.rate, &noises.saturation]
        .into_iter()
        .flatten()
        .any(|noise| is_noisy(tier, noise))
}

/// Runs `attempt` (given its number, from 0) until its noises are not noisy
/// for `tier`, at most [`MAX_REPEATS`] times after the first; returns the
/// last attempt, its noises and whether it is noisy.
pub fn repeat<T, E>(
    tier: TierName,
    mut attempt: impl FnMut(u32) -> Result<(T, Noises), E>,
) -> Result<(T, Noises, bool), E> {
    let mut number = 0;
    loop {
        let (out, noises) = attempt(number)?;
        let noisy = are_noisy(tier, &noises);
        if !noisy || number >= MAX_REPEATS {
            return Ok((out, noises, noisy));
        }
        number = number.saturating_add(1);
    }
}

/// `difference` in percent, or 0 when it is within `noise` percent.
pub fn beyond_noise(difference: f64, noise: f64) -> f64 {
    if difference.abs() <= noise {
        0.0
    } else {
        difference
    }
}

/// What a run gives the verdicts.
#[derive(Clone, Copy, Debug)]
pub struct Inputs<'a> {
    /// The tier.
    pub tier: TierName,
    /// The pairs, in run order.
    pub pairs: &'a [Pair],
    /// The noise of each load.
    pub noises: &'a Noises,
    /// The delivery over the measured windows with pg_argus.
    pub delivery: &'a Delivery,
    /// `pg_argus.query_timeout`, in seconds.
    pub query_timeout_s: f64,
}

impl Inputs<'_> {
    /// The mean over the pairs at `load` of `difference(without, with)`,
    /// beyond `noise` of the noise at `load`; none without such a pair or
    /// that noise, or when a pair lacks the figure.
    fn difference(
        &self,
        load: Load,
        figure: fn(&Figures) -> Option<f64>,
        difference: fn(f64, f64) -> Option<f64>,
        noise: fn(&Noise) -> f64,
    ) -> Option<f64> {
        let noise = noise(self.noises.at(load)?);
        let each: Option<Vec<f64>> = self
            .pairs
            .iter()
            .filter(|pair| pair.load == load)
            .map(|pair| difference(figure(&pair.without)?, figure(&pair.with)?))
            .collect();
        let each = each.filter(|each| !each.is_empty())?;
        let mean = each.iter().sum::<f64>() / each.len() as f64;
        Some(beyond_noise(mean, noise))
    }

    /// The highest `figure` of the windows with pg_argus; none without a
    /// pair or when a window lacks it.
    fn worst(&self, figure: fn(&Figures) -> Option<f64>) -> Option<f64> {
        let each: Option<Vec<f64>> = self.pairs.iter().map(|pair| figure(&pair.with)).collect();
        each?.into_iter().reduce(f64::max)
    }

    /// The total of `figure` over the windows with pg_argus; none without a
    /// pair or when a window lacks it.
    fn total(&self, figure: fn(&Figures) -> Option<u64>) -> Option<f64> {
        let each: Option<Vec<u64>> = self.pairs.iter().map(|pair| figure(&pair.with)).collect();
        let each = each.filter(|each| !each.is_empty())?;
        Some(each.into_iter().fold(0_u64, u64::saturating_add) as f64)
    }
}

/// TPS lost with pg_argus, in percent of the TPS without.
fn tps_lost(without: f64, with: f64) -> Option<f64> {
    (without > 0.0).then(|| (without - with) / without * 100.0)
}

/// p99 latency added by pg_argus, in percent of the p99 without.
fn p99_increase(without: f64, with: f64) -> Option<f64> {
    (without > 0.0).then(|| (with - without) / without * 100.0)
}

fn mib(count: f64) -> f64 {
    count * f64::from(1_u32 << 20)
}

fn bytes(value: Option<u64>) -> Option<f64> {
    value.map(|b| b as f64)
}

/// The verdict on `target`: pass when `measured` is at most `limit`.
fn verdict(target: Target, limit: f64, measured: Option<f64>) -> Verdict {
    let result = match measured {
        Some(value) if value <= limit => Outcome::Pass,
        Some(_) => Outcome::Fail,
        None => Outcome::NotMeasured,
    };
    Verdict {
        target,
        limit: Some(limit),
        measured,
        result,
    }
}

/// Whether `verdict` fails a run: a fail, or a figure not measured for a
/// target that the run must meet. The event and server log lags are not
/// measured before the phases that build their loads (3 and 4), and fail
/// nothing then. A run at saturation only (`saturation_only`) has no
/// window at the rate limit, so the p99 latency increase, taken only
/// there, fails nothing either.
pub fn blocks(verdict: &Verdict, saturation_only: bool) -> bool {
    match verdict.result {
        Outcome::Pass => false,
        Outcome::Fail => true,
        Outcome::NotMeasured => match verdict.target {
            Target::EventLagP99 | Target::ServerLogLagP99 => false,
            Target::P99LatencyIncrease => !saturation_only,
            _ => true,
        },
    }
}

/// The delivery of a set of exports: its verdict, the exports checked and
/// what failed.
#[derive(Clone, Debug, PartialEq)]
pub struct Delivery {
    /// The verdict: the number of failed exports and of windows without an
    /// export, plus the receiver's problems, which must be 0, with at least
    /// one export checked.
    pub verdict: Verdict,
    /// The exports checked.
    pub checked: usize,
    /// Points of an export older than the one being received.
    pub late: u64,
    /// Each failed export and each kind of problem of the receiver.
    pub failed: Vec<String>,
    /// Each export short of series that passed because entries were
    /// stopped, with those entries.
    pub excused: Vec<String>,
}

/// The delivery of the exports of `counts` whose time is in one of
/// `ranges` (`from..to`, in nanoseconds since the Unix epoch), and the
/// receiver's `stats` and the ledger's `late` points over the same time:
/// see the module documentation. The export after each in `counts` gives
/// the rise of its dropped points.
pub fn delivery(counts: &[Count], ranges: &[(u64, u64)], stats: &Stats, late: u64) -> Delivery {
    let mut checked = 0_usize;
    let mut failed = Vec::new();
    let mut excused = Vec::new();
    let in_range = |count: &Count, (from, to): (u64, u64)| (from..to).contains(&count.time_ns);
    for range in ranges {
        if !counts.iter().any(|count| in_range(count, *range)) {
            failed.push(format!("no export in the window {}..{}", range.0, range.1));
        }
    }
    for (index, count) in counts.iter().enumerate() {
        if !ranges.iter().any(|range| in_range(count, *range)) {
            continue;
        }
        checked = checked.saturating_add(1);
        let next = index.checked_add(1).and_then(|i| counts.get(i));
        let rise = next.map_or(0.0, |next| dropped_rise(count.dropped, next.dropped));
        let received = count.received as f64;
        let short = count.expected.is_some_and(|e| received < e);
        let shortfall = count.expected.map_or(0.0, |e| e - received);
        let pass = match count.expected {
            None => false,
            Some(e) if received > e => false,
            _ if rise > 0.0 => false,
            _ if short => !count.stopped.is_empty() && shortfall <= count.stopped_series as f64,
            Some(_) => true,
        };
        let shown = format!(
            "export {}: {} series received, argus_self_series {}",
            count.time_ns,
            count.received,
            count
                .expected
                .map_or_else(|| "none".to_owned(), |e| e.to_string()),
        );
        if !pass {
            failed.push(format!(
                "{shown}, dropped points +{rise}, stopped entries {:?} with {} series, missing {:?}",
                count.stopped, count.stopped_series, count.missing
            ));
        } else if short {
            excused.push(format!(
                "{shown}, stopped entries {:?} with {} series",
                count.stopped, count.stopped_series
            ));
        }
    }
    let exports = u64::try_from(failed.len()).unwrap_or(u64::MAX);
    for (problems, what) in [
        (
            stats.decreases,
            "counter decreases without a new start time",
        ),
        (stats.schema_errors, "schema errors"),
        (stats.vanished, "points of series that should be gone"),
        (
            late,
            "points of an export older than the one being received",
        ),
    ] {
        if problems > 0 {
            failed.push(format!("{problems} {what}"));
        }
    }
    let problems = [
        exports,
        stats.decreases,
        stats.schema_errors,
        stats.vanished,
        late,
    ]
    .into_iter()
    .fold(0_u64, u64::saturating_add);
    let result = if problems == 0 && checked > 0 {
        Outcome::Pass
    } else {
        Outcome::Fail
    };
    Delivery {
        verdict: Verdict {
            target: Target::Delivery,
            limit: Some(0.0),
            measured: Some(problems as f64),
            result,
        },
        checked,
        late,
        failed,
        excused,
    }
}

/// One verdict per target that `inputs.tier` checks: every row of section
/// 13.4 and delivery for tiers S to L; for tier XS only those that are not
/// figures (skipped ticks, longest query, transaction IDs, delivery); none
/// for tier XL, which has no target. The faults carry their own result.
pub fn verdicts(inputs: &Inputs<'_>) -> Vec<Verdict> {
    let skipped = verdict(Target::SkippedTicks, 0.0, inputs.total(|f| f.skipped_ticks));
    let longest = verdict(
        Target::LongestQuery,
        inputs.query_timeout_s + 1.0,
        inputs.worst(|f| f.longest_query_s),
    );
    let xids = verdict(Target::Xids, 0.0, inputs.total(|f| f.xids));
    let delivered = inputs.delivery.verdict.clone();
    let Some(limits) = limits(inputs.tier) else {
        return match inputs.tier {
            TierName::Xs => vec![skipped, longest, xids, delivered],
            _ => Vec::new(),
        };
    };
    let tps_lost = inputs.difference(Load::Saturation, |f| f.tps, tps_lost, |n| n.tps_percent);
    let p99 = inputs.difference(
        Load::Rate,
        |f| f.p99_latency_s,
        p99_increase,
        |n| n.p99_latency_percent,
    );
    vec![
        verdict(
            Target::TpsLostAtSaturation,
            limits.tps_lost_percent,
            tps_lost,
        ),
        verdict(Target::P99LatencyIncrease, limits.p99_increase_percent, p99),
        verdict(
            Target::CpuAll,
            limits.cpu_all_share,
            inputs.worst(|f| f.cpu_all_share),
        ),
        verdict(
            Target::CpuCollectors,
            limits.cpu_collectors_share,
            inputs.worst(|f| f.cpu_collectors_share),
        ),
        verdict(
            Target::LauncherMemory,
            mib(limits.launcher_memory_mib),
            inputs.worst(|f| bytes(f.launcher_memory_bytes)),
        ),
        verdict(
            Target::CollectorMemory,
            mib(limits.collector_memory_mib),
            inputs.worst(|f| bytes(f.collector_memory_bytes)),
        ),
        verdict(
            Target::CollectorRunP99,
            limits.collector_run_p99_s,
            inputs.worst(|f| f.collector_run_p99_s),
        ),
        verdict(
            Target::StartDelayP99,
            limits.start_delay_p99_s,
            inputs.worst(|f| f.start_delay_p99_s),
        ),
        skipped,
        verdict(
            Target::SnapshotSend,
            limits.snapshot_send_s,
            inputs.worst(|f| f.snapshot_send_s),
        ),
        verdict(
            Target::EventLagP99,
            limits.event_lag_p99_s,
            inputs.worst(|f| f.event_lag_p99_s),
        ),
        verdict(
            Target::ServerLogLagP99,
            limits.server_log_lag_p99_s,
            inputs.worst(|f| f.server_log_lag_p99_s),
        ),
        longest,
        xids,
        delivered,
    ]
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        clippy::float_cmp,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; the figures are exact"
    )]

    use super::*;
    use crate::tier;

    fn load(name: TierName) -> Tier {
        Tier::load(&tier::path(&crate::workspace_root().unwrap(), name)).unwrap()
    }

    fn step(
        window: Window,
        arm: Arm,
        load: Load,
        start: bool,
        warm_up_s: Option<u32>,
        seconds: u32,
    ) -> Step {
        Step {
            window,
            arm,
            load,
            start,
            warm_up_s,
            seconds,
        }
    }

    /// The steps follow the rules of the module documentation: a start where
    /// the arm changes, a warm-up after each start, where the load changes
    /// and after the calibration, none before the calibration, every window
    /// of the pair length, one calibration, right after the first start with
    /// pg_argus.
    fn check_rules(steps: &[Step], tier: &Tier) {
        for (at, current) in steps.iter().enumerate() {
            let previous = at.checked_sub(1).map(|p| steps[p]);
            let starts = previous.is_none_or(|p| p.arm != current.arm);
            let warms = current.window != Window::Calibration
                && (starts
                    || previous.is_some_and(|p| {
                        p.load != current.load || p.window == Window::Calibration
                    }));
            assert_eq!(current.start, starts, "window {at}");
            assert_eq!(
                current.warm_up_s,
                warms.then_some(tier.warm_up_s),
                "window {at}"
            );
            assert_eq!(current.seconds, tier.pair_length_s, "window {at}");
        }
        let calibrations: Vec<usize> = steps
            .iter()
            .enumerate()
            .filter(|(_, s)| s.window == Window::Calibration)
            .map(|(at, _)| at)
            .collect();
        let first_with = steps.iter().position(|s| s.arm == Arm::With);
        assert_eq!(calibrations.len(), 1);
        assert_eq!(Some(calibrations[0]), first_with);
        assert!(steps[calibrations[0]].start);
    }

    /// The loads of the A/A windows, in run order.
    fn aa_loads(steps: &[Step]) -> Vec<(Window, Load)> {
        steps
            .iter()
            .filter(|s| matches!(s.window, Window::AaFirst | Window::AaSecond))
            .map(|s| (s.window, s.load))
            .collect()
    }

    #[test]
    fn order() {
        use Arm::{With, Without};
        use Load::{Rate, Saturation};
        use Window::{AaFirst, AaSecond, Calibration, Pair};
        let xs = load(TierName::Xs);
        let steps = super::order(&xs, false);
        // The calibration follows the first start with pg_argus, the one of
        // pair 0: three starts in all.
        assert_eq!(
            steps,
            [
                step(AaFirst, Without, Rate, true, Some(30), 60),
                step(AaSecond, Without, Rate, false, None, 60),
                step(Pair(0), Without, Rate, false, None, 60),
                step(Calibration, With, Rate, true, None, 60),
                step(Pair(0), With, Rate, false, Some(30), 60),
                step(Pair(1), With, Rate, false, None, 60),
                step(Pair(1), Without, Rate, true, Some(30), 60),
            ]
        );
        assert_eq!(steps.iter().filter(|s| s.start).count(), 3);
        check_rules(&steps, &xs);

        // Tier S: A/A at the rate limit and 5 pairs at it, then A/A at
        // saturation and 5 pairs at saturation.
        let s = load(TierName::S);
        let steps = super::order(&s, false);
        assert_eq!(steps.len(), 2 + 1 + 2 * 5 + 2 + 2 * 5);
        assert_eq!(steps[0], step(AaFirst, Without, Rate, true, Some(60), 300));
        assert_eq!(steps[1], step(AaSecond, Without, Rate, false, None, 300));
        assert_eq!(
            aa_loads(&steps),
            [
                (AaFirst, Rate),
                (AaSecond, Rate),
                (AaFirst, Saturation),
                (AaSecond, Saturation)
            ]
        );
        let saturation_aa = steps
            .iter()
            .position(|s| s.window == AaFirst && s.load == Saturation)
            .unwrap();
        // Every window at the rate limit comes before it, every one at
        // saturation after it.
        assert!(steps[..saturation_aa].iter().all(|s| s.load == Rate));
        assert!(steps[saturation_aa..].iter().all(|s| s.load == Saturation));
        let pairs: Vec<(Window, Arm, Load)> = steps
            .iter()
            .filter(|s| matches!(s.window, Pair(_)))
            .map(|s| (s.window, s.arm, s.load))
            .collect();
        for index in 0..10_u32 {
            let (first, second) = if index % 5 % 2 == 0 {
                (Without, With)
            } else {
                (With, Without)
            };
            let load = if index < 5 { Rate } else { Saturation };
            let at = 2 * usize::try_from(index).unwrap();
            assert_eq!(pairs[at], (Pair(index), first, load), "pair {index}");
            assert_eq!(pairs[at + 1], (Pair(index), second, load), "pair {index}");
        }
        check_rules(&steps, &s);

        // Saturation only: only the A/A at saturation, and 5 pairs.
        let steps = super::order(&s, true);
        assert_eq!(steps.len(), 2 + 1 + 2 * 5);
        assert!(steps.iter().all(|step| step.load == Saturation));
        assert_eq!(
            aa_loads(&steps),
            [(AaFirst, Saturation), (AaSecond, Saturation)]
        );
        assert_eq!(steps.last().map(|step| step.window), Some(Pair(4)));
        check_rules(&steps, &s);
    }

    fn figures(tps: f64, p99_latency_s: f64) -> Figures {
        Figures {
            tps: Some(tps),
            p99_latency_s: Some(p99_latency_s),
            ..Figures::default()
        }
    }

    fn noise_of(tps_percent: f64, p99_latency_percent: f64) -> Noise {
        Noise {
            tps_percent,
            p99_latency_percent,
        }
    }

    fn rate_only(noise: Noise) -> Noises {
        Noises {
            rate: Some(noise),
            saturation: None,
        }
    }

    /// The same noise at both loads.
    fn both(noise: &Noise) -> Noises {
        Noises {
            rate: Some(noise.clone()),
            saturation: Some(noise.clone()),
        }
    }

    #[test]
    fn noisy() {
        // TPS 100 then 101: 1.00 %, not noisy; 101.01: 1.01 %, noisy.
        let base = figures(100.0, 0.010);
        let at_limit = noise(&base, &figures(101.0, 0.010)).unwrap();
        let above = noise(&base, &figures(101.01, 0.010)).unwrap();
        let below = noise(&base, &figures(98.99, 0.010)).unwrap();
        assert!((at_limit.tps_percent - 1.0).abs() < 1e-9);
        assert!((above.tps_percent - 1.01).abs() < 1e-9);
        assert!((below.tps_percent - 1.01).abs() < 1e-9);
        assert_eq!(at_limit.p99_latency_percent, 0.0);
        for tier in TierName::ALL {
            assert!(!is_noisy(tier, &at_limit), "{tier}: 1.00 %");
            assert!(is_noisy(tier, &above), "{tier}: 1.01 %");
            assert!(is_noisy(tier, &below), "{tier}: -1.01 %");
        }
        // p99 noise against the tier's p99 target: 2 % for S, 5 % for M,
        // 10 % for L; none for XS and XL, where only the TPS noise counts.
        assert_eq!(p99_target_percent(TierName::S), Some(2.0));
        assert_eq!(p99_target_percent(TierName::M), Some(5.0));
        assert_eq!(p99_target_percent(TierName::L), Some(10.0));
        assert_eq!(p99_target_percent(TierName::Xs), None);
        assert_eq!(p99_target_percent(TierName::Xl), None);
        // Latencies of 50 and 51 give exactly 2 %.
        let slow = figures(100.0, 50.0);
        let p99_at_2 = noise(&slow, &figures(100.0, 51.0)).unwrap();
        let p99_above_2 = noise(&slow, &figures(100.0, 51.01)).unwrap();
        assert_eq!(p99_at_2.p99_latency_percent, 2.0);
        assert!(!is_noisy(TierName::S, &p99_at_2));
        assert!(is_noisy(TierName::S, &p99_above_2));
        assert!(!is_noisy(TierName::M, &p99_above_2));
        let p99_18 = noise_of(0.5, 18.0);
        assert!(is_noisy(TierName::S, &p99_18));
        assert!(is_noisy(TierName::L, &p99_18));
        assert!(!is_noisy(TierName::Xs, &p99_18));
        assert!(!is_noisy(TierName::Xl, &p99_18));
        // An A/A window without figures gives no noise.
        assert_eq!(noise(&base, &Figures::default()), None);
        assert_eq!(noise(&figures(0.0, 0.010), &base), None);

        // Always noisy: 1 attempt and 3 repeats, then noisy.
        let mut attempts = Vec::new();
        let (last, reported, still) = repeat(TierName::S, |n| {
            attempts.push(n);
            Ok::<_, ()>((n, rate_only(noise_of(2.0, 0.0))))
        })
        .unwrap();
        assert_eq!(attempts, [0, 1, 2, 3]);
        assert_eq!(last, 3);
        assert_eq!(reported, rate_only(noise_of(2.0, 0.0)));
        assert!(still);
        // Quiet at the second attempt: no more repeats, not noisy.
        let mut attempts = Vec::new();
        let (last, reported, still) = repeat(TierName::S, |n| {
            attempts.push(n);
            let tps = if n == 0 { 5.0 } else { 1.0 };
            Ok::<_, ()>((n, rate_only(noise_of(tps, 1.0))))
        })
        .unwrap();
        assert_eq!(attempts, [0, 1]);
        assert_eq!(
            (last, reported, still),
            (1, rate_only(noise_of(1.0, 1.0)), false)
        );
        // Quiet at once: one attempt.
        let mut count = 0;
        let (_, _, still) = repeat(TierName::Xs, |_| {
            count += 1;
            Ok::<_, ()>(((), rate_only(noise_of(0.2, 18.0))))
        })
        .unwrap();
        assert_eq!((count, still), (1, false));
        // Noisy at saturation only: noisy.
        let loud_saturation = Noises {
            rate: Some(noise_of(0.0, 0.0)),
            saturation: Some(noise_of(1.5, 0.0)),
        };
        assert!(are_noisy(TierName::S, &loud_saturation));
        assert!(!are_noisy(TierName::S, &rate_only(noise_of(0.0, 0.0))));
        // An attempt that fails ends the run.
        let failed = repeat(TierName::S, |n| {
            if n == 1 {
                Err("failed")
            } else {
                Ok(((), rate_only(noise_of(3.0, 0.0))))
            }
        });
        assert_eq!(failed, Err("failed"));
    }

    fn pair(first: Arm, without: Figures, with: Figures) -> Pair {
        Pair {
            first,
            load: Load::Rate,
            without,
            with,
        }
    }

    fn saturated(first: Arm, without: Figures, with: Figures) -> Pair {
        Pair {
            load: Load::Saturation,
            ..pair(first, without, with)
        }
    }

    /// Figures of a window with pg_argus that meet every target of tier S.
    fn good() -> Figures {
        Figures {
            tps: Some(1000.0),
            p99_latency_s: Some(0.010),
            failed_transactions: Some(0),
            cpu_all_share: Some(0.015),
            cpu_collectors_share: Some(0.008),
            launcher_memory_bytes: Some(10 << 20),
            collector_memory_bytes: Some(8 << 20),
            collector_run_p99_s: Some(0.05),
            start_delay_p99_s: Some(0.2),
            skipped_ticks: Some(0),
            snapshot_send_s: Some(0.1),
            longest_query_s: Some(0.3),
            xids: Some(0),
            ..Figures::default()
        }
    }

    /// A delivery without a problem.
    static DELIVERED: Delivery = Delivery {
        verdict: Verdict {
            target: Target::Delivery,
            limit: Some(0.0),
            measured: Some(0.0),
            result: Outcome::Pass,
        },
        checked: 4,
        late: 0,
        failed: Vec::new(),
        excused: Vec::new(),
    };

    fn inputs<'a>(tier: TierName, pairs: &'a [Pair], noises: &'a Noises) -> Inputs<'a> {
        Inputs {
            tier,
            pairs,
            noises,
            delivery: &DELIVERED,
            query_timeout_s: DEFAULT_QUERY_TIMEOUT_S,
        }
    }

    fn find(verdicts: &[Verdict], target: Target) -> &Verdict {
        verdicts.iter().find(|v| v.target == target).unwrap()
    }

    #[test]
    fn within_noise() {
        assert_eq!(beyond_noise(1.5, 2.0), 0.0);
        assert_eq!(beyond_noise(2.0, 2.0), 0.0);
        assert_eq!(beyond_noise(-2.0, 2.0), 0.0);
        assert_eq!(beyond_noise(2.5, 2.0), 2.5);
        assert_eq!(beyond_noise(-2.5, 2.0), -2.5);
        assert_eq!(relative_percent(200.0, 203.0), Some(1.5));
        assert_eq!(relative_percent(200.0, 197.0), Some(1.5));
        assert_eq!(relative_percent(0.0, 1.0), None);

        // p99 latency 4 % higher with pg_argus in each pair: a fail of the
        // 2 % target of tier S against a noise of 1 %, no difference (a
        // pass, measured 0) against a noise of 5 %.
        let without = figures(1000.0, 0.010);
        let with = Figures {
            p99_latency_s: Some(0.0104),
            ..good()
        };
        let pairs = [
            pair(Arm::Without, without.clone(), with.clone()),
            pair(Arm::With, without, with),
        ];
        let quiet = noise_of(0.1, 1.0);
        let loud = noise_of(0.1, 5.0);
        let verdict = |noise: &Noise| {
            find(
                &super::verdicts(&inputs(TierName::S, &pairs, &both(noise))),
                Target::P99LatencyIncrease,
            )
            .clone()
        };
        let failed = verdict(&quiet);
        assert_eq!(failed.result, Outcome::Fail);
        assert!((failed.measured.unwrap() - 4.0).abs() < 1e-9);
        assert_eq!(failed.limit, Some(2.0));
        let passed = verdict(&loud);
        assert_eq!(passed.result, Outcome::Pass);
        assert_eq!(passed.measured, Some(0.0));

        // TPS 3 % lower at saturation: a fail beyond a noise of 1 %, no
        // difference within a noise of 3 %. The pairs at the rate limit do
        // not count for it, nor the pairs at saturation for the p99.
        let slower = Figures {
            tps: Some(970.0),
            p99_latency_s: Some(0.020),
            ..good()
        };
        let pairs = [
            pair(Arm::Without, figures(1000.0, 0.010), good()),
            saturated(Arm::Without, figures(1000.0, 0.010), slower.clone()),
            pair(
                Arm::With,
                figures(1000.0, 0.010),
                Figures {
                    tps: Some(900.0),
                    ..good()
                },
            ),
        ];
        let at = |noise: &Noise, target: Target| {
            find(
                &super::verdicts(&inputs(TierName::S, &pairs, &both(noise))),
                target,
            )
            .clone()
        };
        let failed = at(&noise_of(1.0, 0.0), Target::TpsLostAtSaturation);
        assert_eq!(failed.result, Outcome::Fail);
        assert!((failed.measured.unwrap() - 3.0).abs() < 1e-9);
        let passed = at(&noise_of(3.0, 0.0), Target::TpsLostAtSaturation);
        assert_eq!((passed.result, passed.measured), (Outcome::Pass, Some(0.0)));
        let p99 = at(&noise_of(1.0, 0.0), Target::P99LatencyIncrease);
        assert_eq!((p99.result, p99.measured), (Outcome::Pass, Some(0.0)));

        // Saturation only: no p99 at the rate limit.
        let pairs = [saturated(Arm::Without, figures(1000.0, 0.010), slower)];
        let verdicts = super::verdicts(&inputs(TierName::S, &pairs, &both(&noise_of(1.0, 0.0))));
        let p99 = find(&verdicts, Target::P99LatencyIncrease);
        assert_eq!((p99.result, p99.measured), (Outcome::NotMeasured, None));
        let lost = find(&verdicts, Target::TpsLostAtSaturation);
        assert_eq!(lost.result, Outcome::Fail);
    }

    #[test]
    fn verdicts() {
        let pairs = [
            pair(Arm::Without, figures(1000.0, 0.010), good()),
            pair(Arm::With, figures(1000.0, 0.010), good()),
        ];
        let noise = noise_of(0.1, 0.5);

        // Tier S: one verdict per row of section 13.4, in its order, then
        // delivery.
        let s = super::verdicts(&inputs(TierName::S, &pairs, &both(&noise)));
        let targets: Vec<Target> = s.iter().map(|v| v.target).collect();
        let mut expected = Target::ALL.to_vec();
        expected.push(Target::Delivery);
        assert_eq!(targets, expected);
        let mib = |n: f64| n * f64::from(1 << 20);
        for (target, limit, result) in [
            // Without pairs at saturation, its figure is not measured.
            (Target::TpsLostAtSaturation, 2.0, Outcome::NotMeasured),
            (Target::P99LatencyIncrease, 2.0, Outcome::Pass),
            (Target::CpuAll, 0.02, Outcome::Pass),
            (Target::CpuCollectors, 0.01, Outcome::Pass),
            (Target::LauncherMemory, mib(96.0), Outcome::Pass),
            (Target::CollectorMemory, mib(64.0), Outcome::Pass),
            (Target::CollectorRunP99, 0.1, Outcome::Pass),
            (Target::StartDelayP99, 1.0, Outcome::Pass),
            (Target::SkippedTicks, 0.0, Outcome::Pass),
            (Target::SnapshotSend, 1.0, Outcome::Pass),
            // Phase 2 has no event or server log load.
            (Target::EventLagP99, 5.0, Outcome::NotMeasured),
            (Target::ServerLogLagP99, 3.0, Outcome::NotMeasured),
            (Target::LongestQuery, 11.0, Outcome::Pass),
            (Target::Xids, 0.0, Outcome::Pass),
            (Target::Delivery, 0.0, Outcome::Pass),
        ] {
            let verdict = find(&s, target);
            assert_eq!(verdict.limit, Some(limit), "{target:?}");
            assert_eq!(verdict.result, result, "{target:?}");
        }
        assert_eq!(find(&s, Target::TpsLostAtSaturation).measured, None);
        assert_eq!(find(&s, Target::EventLagP99).measured, None);

        // Tier XS: only the targets that are not figures.
        let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &both(&noise)));
        let targets: Vec<Target> = xs.iter().map(|v| v.target).collect();
        assert_eq!(
            targets,
            [
                Target::SkippedTicks,
                Target::LongestQuery,
                Target::Xids,
                Target::Delivery
            ]
        );
        assert!(xs.iter().all(|v| v.result == Outcome::Pass), "{xs:?}");
        assert_eq!(find(&xs, Target::LongestQuery).limit, Some(11.0));
        assert_eq!(find(&xs, Target::LongestQuery).measured, Some(0.3));

        // Tier XL has no target.
        assert!(super::verdicts(&inputs(TierName::Xl, &pairs, &both(&noise))).is_empty());

        // The worst window counts: a skipped tick, an XID, a longest query
        // above query_timeout + 1 s, each in one window only.
        let bad = |change: fn(&mut Figures)| {
            let mut with = good();
            change(&mut with);
            [
                pair(Arm::Without, figures(1000.0, 0.010), good()),
                pair(Arm::With, figures(1000.0, 0.010), with),
            ]
        };
        for (change, target, measured) in [
            (
                (|f: &mut Figures| f.skipped_ticks = Some(1)) as fn(&mut Figures),
                Target::SkippedTicks,
                1.0,
            ),
            (|f| f.xids = Some(2), Target::Xids, 2.0),
            (
                |f| f.longest_query_s = Some(11.5),
                Target::LongestQuery,
                11.5,
            ),
        ] {
            let pairs = bad(change);
            let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &both(&noise)));
            let verdict = find(&xs, target);
            assert_eq!(verdict.result, Outcome::Fail, "{target:?}");
            assert_eq!(verdict.measured, Some(measured), "{target:?}");
        }
        // Exactly query_timeout + 1 s passes.
        let pairs = bad(|f| f.longest_query_s = Some(11.0));
        let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &both(&noise)));
        assert_eq!(find(&xs, Target::LongestQuery).result, Outcome::Pass);

        // A figure that a window with pg_argus did not take is not measured,
        // never a pass: here no collector memory sample, no XID count.
        let pairs = bad(|f| {
            f.collector_memory_bytes = None;
            f.xids = None;
        });
        let s = super::verdicts(&inputs(TierName::S, &pairs, &both(&noise)));
        for target in [Target::CollectorMemory, Target::Xids] {
            let verdict = find(&s, target);
            assert_eq!(verdict.result, Outcome::NotMeasured, "{target:?}");
            assert_eq!(verdict.measured, None, "{target:?}");
        }

        // The delivery verdict is the one given.
        let failed = Delivery {
            verdict: Verdict {
                result: Outcome::Fail,
                measured: Some(1.0),
                ..DELIVERED.verdict.clone()
            },
            ..DELIVERED.clone()
        };
        let noises = both(&noise);
        let given = Inputs {
            delivery: &failed,
            ..inputs(TierName::Xs, &pairs, &noises)
        };
        let xs = super::verdicts(&given);
        assert_eq!(find(&xs, Target::Delivery).result, Outcome::Fail);

        // Saturation pairs against the saturation noise, rate pairs against
        // the rate noise: p99 4 % higher at the rate limit, TPS 3 % lower at
        // saturation.
        let slower = Figures {
            tps: Some(970.0),
            ..good()
        };
        let higher = Figures {
            p99_latency_s: Some(0.0104),
            ..good()
        };
        let pairs = [
            pair(Arm::Without, figures(1000.0, 0.010), higher),
            saturated(Arm::Without, figures(1000.0, 0.010), slower),
        ];
        let judged = |noises: &Noises| {
            let all = super::verdicts(&inputs(TierName::S, &pairs, noises));
            (
                find(&all, Target::P99LatencyIncrease).clone(),
                find(&all, Target::TpsLostAtSaturation).clone(),
            )
        };
        // Loud p99 at the rate limit, quiet TPS at saturation: the p99 is
        // within its noise, the TPS loss is not.
        let (p99, lost) = judged(&Noises {
            rate: Some(noise_of(5.0, 5.0)),
            saturation: Some(noise_of(1.0, 0.0)),
        });
        assert_eq!((p99.result, p99.measured), (Outcome::Pass, Some(0.0)));
        assert_eq!(lost.result, Outcome::Fail);
        assert!((lost.measured.unwrap() - 3.0).abs() < 1e-9);
        // The other way round: the noise of the other load does not count.
        let (p99, lost) = judged(&Noises {
            rate: Some(noise_of(5.0, 1.0)),
            saturation: Some(noise_of(5.0, 5.0)),
        });
        assert_eq!(p99.result, Outcome::Fail);
        assert!((p99.measured.unwrap() - 4.0).abs() < 1e-9);
        assert_eq!((lost.result, lost.measured), (Outcome::Pass, Some(0.0)));
        // Without the noise of a load, its figure is not measured.
        let (p99, lost) = judged(&Noises {
            rate: None,
            saturation: Some(noise_of(5.0, 5.0)),
        });
        assert_eq!((p99.result, p99.measured), (Outcome::NotMeasured, None));
        assert_eq!(lost.result, Outcome::Pass);
    }

    #[test]
    fn not_measured_blocks() {
        let of = |target, result| Verdict {
            target,
            limit: Some(0.0),
            measured: None,
            result,
        };
        for saturation_only in [false, true] {
            assert!(!blocks(
                &of(Target::SkippedTicks, Outcome::Pass),
                saturation_only
            ));
            // A fail always blocks, in both modes.
            for target in Target::ALL.into_iter().chain([Target::Delivery]) {
                assert!(
                    blocks(&of(target, Outcome::Fail), saturation_only),
                    "{target:?} {saturation_only}"
                );
            }
        }
        // A target that the run must meet, not measured: never a pass.
        for target in Target::ALL
            .into_iter()
            .chain([Target::Delivery])
            .filter(|t| !matches!(t, Target::EventLagP99 | Target::ServerLogLagP99))
        {
            assert!(
                blocks(&of(target, Outcome::NotMeasured), false),
                "{target:?}"
            );
        }
        // At saturation only, the p99 at the rate limit is never measured
        // and does not block; every other target still does.
        for target in Target::ALL
            .into_iter()
            .chain([Target::Delivery])
            .filter(|t| {
                !matches!(
                    t,
                    Target::P99LatencyIncrease | Target::EventLagP99 | Target::ServerLogLagP99
                )
            })
        {
            assert!(
                blocks(&of(target, Outcome::NotMeasured), true),
                "{target:?}"
            );
        }
        assert!(!blocks(
            &of(Target::P99LatencyIncrease, Outcome::NotMeasured),
            true
        ));
        // The lags of the event and server log loads, built in phases 3
        // and 4, stay not measured without failing.
        for saturation_only in [false, true] {
            assert!(!blocks(
                &of(Target::EventLagP99, Outcome::NotMeasured),
                saturation_only
            ));
            assert!(!blocks(
                &of(Target::ServerLogLagP99, Outcome::NotMeasured),
                saturation_only
            ));
        }
    }

    fn count(time_ns: u64, received: u64, expected: f64, dropped: f64) -> Count {
        Count {
            time_ns,
            received,
            expected: Some(expected),
            dropped: Some((1, dropped)),
            missing: Vec::new(),
            stopped: Vec::new(),
            stopped_series: 0,
        }
    }

    fn three_exports() -> [Count; 3] {
        [
            count(10, 3, 3.0, 0.0),
            count(20, 2, 2.0, 0.0),
            count(30, 2, 2.0, 0.0),
        ]
    }

    #[test]
    fn delivery_short_by_more_than_the_stopped_entries() {
        let mut counts = three_exports();
        // 2 short of argus_self_series with a stopped entry that carried 1
        // series: a fail; 1 short: a pass.
        counts[1] = Count {
            stopped: vec![("q".to_owned(), "d1".to_owned())],
            stopped_series: 1,
            ..count(20, 1, 3.0, 0.0)
        };
        let all = [(0, u64::MAX)];
        let failed = delivery(&counts, &all, &Stats::default(), 0);
        assert_eq!(failed.verdict.result, Outcome::Fail, "{failed:?}");
        assert!(failed.failed[0].contains("with 1 series"), "{failed:?}");
        counts[1].received = 2;
        let passed = delivery(&counts, &all, &Stats::default(), 0);
        assert_eq!(passed.verdict.result, Outcome::Pass, "{passed:?}");
    }

    #[test]
    fn delivery_needs_an_export_in_each_window() {
        // Two measured windows, the second without an export.
        let delivered = delivery(
            &three_exports(),
            &[(0, 15), (100, 200)],
            &Stats::default(),
            0,
        );
        assert_eq!(delivered.verdict.result, Outcome::Fail, "{delivered:?}");
        assert_eq!(delivered.checked, 1);
        assert_eq!(delivered.failed, ["no export in the window 100..200"]);
    }

    #[test]
    fn delivery_fails_on_late_points() {
        // A late retry: the comparison's receiver always answers 200.
        let late = delivery(&three_exports(), &[(0, u64::MAX)], &Stats::default(), 2);
        assert_eq!(
            (late.verdict.result, late.verdict.measured, late.late),
            (Outcome::Fail, Some(2.0), 2)
        );
    }

    #[test]
    fn delivery_per_export() {
        let all = [(0, u64::MAX)];
        let clean = Stats::default();
        // Export 20 equals its argus_self_series, 2, without a drop, though
        // a series of export 10 is missing from it (the ledger names a
        // missing series only for a short export): a pass.
        let counts = [
            count(10, 3, 3.0, 0.0),
            count(20, 2, 2.0, 0.0),
            count(30, 2, 2.0, 0.0),
        ];
        let passed = delivery(&counts, &all, &clean, 0);
        assert_eq!(passed.verdict.result, Outcome::Pass, "{passed:?}");
        assert_eq!(passed.verdict.measured, Some(0.0));
        assert_eq!(passed.checked, 3);
        assert!(passed.failed.is_empty());

        // One series fewer than argus_self_series: a fail naming the series
        // missing.
        let mut short = counts.clone();
        short[1] = Count {
            missing: vec![r#"argus_q_v [("datname", "b")]"#.to_owned()],
            ..count(20, 2, 3.0, 0.0)
        };
        let failed = delivery(&short, &all, &clean, 0);
        assert_eq!(failed.verdict.result, Outcome::Fail);
        assert_eq!(failed.verdict.measured, Some(1.0));
        assert_eq!(failed.failed.len(), 1);
        assert!(failed.failed[0].starts_with("export 20: 2 series received, argus_self_series 3"));
        assert!(
            failed.failed[0].contains(r#"argus_q_v [(\"datname\", \"b\")]"#),
            "{failed:?}"
        );

        // A rise of the dropped points to the next export fails the export.
        let mut dropped = counts.clone();
        dropped[2] = count(30, 2, 2.0, 4.0);
        let failed = delivery(&dropped, &all, &clean, 0);
        assert_eq!(failed.verdict.result, Outcome::Fail);
        assert!(failed.failed[0].starts_with("export 20:"), "{failed:?}");
        assert!(failed.failed[0].contains("dropped points +4"), "{failed:?}");
        // The counter of another start (a launcher started since) is no rise.
        dropped[2].dropped = Some((2, 4.0));
        assert_eq!(
            delivery(&dropped, &all, &clean, 0).verdict.result,
            Outcome::Pass
        );

        // More series than argus_self_series, or no argus_self_series: a fail.
        let mut more = counts.clone();
        more[0] = count(10, 4, 3.0, 0.0);
        assert_eq!(
            delivery(&more, &all, &clean, 0).verdict.result,
            Outcome::Fail
        );
        more[0].expected = None;
        assert_eq!(
            delivery(&more, &all, &clean, 0).verdict.result,
            Outcome::Fail
        );

        // Only the exports in the ranges count: export 10 is outside.
        let only = delivery(&more, &[(15, 35)], &clean, 0);
        assert_eq!((only.verdict.result, only.checked), (Outcome::Pass, 2));
        // No export in the ranges: a fail.
        let none = delivery(&counts, &[(40, 50)], &clean, 0);
        assert_eq!((none.verdict.result, none.checked), (Outcome::Fail, 0));

        // The receiver's checks: each of a counter decrease, a schema error
        // and a vanished series fails it.
        for change in [
            (|d: &mut Stats| d.decreases = 1) as fn(&mut Stats),
            |d| d.schema_errors = 1,
            |d| d.vanished = 1,
        ] {
            let mut stats = clean;
            change(&mut stats);
            let verdict = delivery(&counts, &all, &stats, 0).verdict;
            assert_eq!(verdict.result, Outcome::Fail, "{stats:?}");
            assert_eq!(verdict.measured, Some(1.0), "{stats:?}");
        }
        // One series short while an entry is stopped: a pass that names the
        // entry; the same shortfall without a stopped entry fails.
        let stopped = vec![("q".to_owned(), "d1".to_owned())];
        let mut excused = counts.clone();
        excused[1] = Count {
            stopped: stopped.clone(),
            stopped_series: 1,
            ..count(20, 2, 3.0, 0.0)
        };
        let passed = delivery(&excused, &all, &clean, 0);
        assert_eq!(passed.verdict.result, Outcome::Pass, "{passed:?}");
        assert_eq!(
            passed.excused,
            [
                r#"export 20: 2 series received, argus_self_series 3, stopped entries [("q", "d1")] with 1 series"#
            ]
        );
        // A stopped entry excuses neither more series nor dropped points.
        excused[1] = Count {
            stopped: stopped.clone(),
            stopped_series: 1,
            ..count(20, 4, 3.0, 0.0)
        };
        assert_eq!(
            delivery(&excused, &all, &clean, 0).verdict.result,
            Outcome::Fail
        );
        excused[1] = Count {
            stopped,
            stopped_series: 1,
            ..count(20, 2, 3.0, 0.0)
        };
        excused[2] = count(30, 2, 2.0, 1.0);
        assert_eq!(
            delivery(&excused, &all, &clean, 0).verdict.result,
            Outcome::Fail
        );

        // From the self-metrics received: entry (q, d1) skipped for no slot
        // in export 20 is stopped there and in export 30; its ok run in
        // export 40 ends that, so the shortfall of export 50 fails and names
        // the series it lacks. Export 60: an ok run and a timeout rise
        // together, stopped; export 70: a skip in_progress, no change.
        use crate::delivery::{Ledger, SNAPSHOT_SERIES};
        use crate::faults::history::tests::{Points, request};
        use crate::measure::selfmetrics::{RUNS, SKIPS};
        let a = &[("datname", "a")][..];
        let b = &[("datname", "b")][..];
        let ok = &[("query", "q"), ("database", "d1"), ("outcome", "ok")][..];
        let timeout = &[("query", "q"), ("database", "d1"), ("outcome", "timeout")][..];
        let no_slot = &[("query", "q"), ("database", "d1"), ("reason", "no_slot")][..];
        let in_progress = &[
            ("query", "q"),
            ("database", "d1"),
            ("reason", "in_progress"),
        ][..];
        let mut ledger = Ledger::new("argus");
        let export = |ledger: &mut Ledger, time, both: bool, sums: Points<'_>| {
            let mut gauges = vec![("argus_q_v", a, 1.0), (SNAPSHOT_SERIES, &[][..], 2.0)];
            if both {
                gauges.push(("argus_q_v", b, 1.0));
            }
            ledger.record(&request(time, sums, &gauges));
        };
        export(&mut ledger, 10, true, &[(RUNS, ok, 1.0)]);
        export(
            &mut ledger,
            20,
            false,
            &[(RUNS, ok, 1.0), (SKIPS, no_slot, 1.0)],
        );
        export(
            &mut ledger,
            30,
            false,
            &[(RUNS, ok, 1.0), (SKIPS, no_slot, 1.0)],
        );
        export(
            &mut ledger,
            40,
            true,
            &[(RUNS, ok, 2.0), (SKIPS, no_slot, 1.0)],
        );
        export(
            &mut ledger,
            50,
            false,
            &[(RUNS, ok, 2.0), (SKIPS, no_slot, 1.0)],
        );
        export(
            &mut ledger,
            60,
            false,
            &[(RUNS, ok, 3.0), (RUNS, timeout, 1.0)],
        );
        export(&mut ledger, 70, false, &[(SKIPS, in_progress, 1.0)]);
        export(&mut ledger, 80, true, &[(RUNS, ok, 4.0)]);
        let ledgered = ledger.counts();
        let entry = vec![("q".to_owned(), "d1".to_owned())];
        let stopped: Vec<bool> = ledgered.iter().map(|c| c.stopped == entry).collect();
        assert_eq!(
            stopped,
            [false, true, true, false, false, true, true, false]
        );
        let judged = delivery(&ledgered, &all, &clean, 0);
        assert_eq!(judged.verdict.result, Outcome::Fail);
        assert_eq!(judged.failed.len(), 1, "{judged:?}");
        assert!(judged.failed[0].starts_with("export 50: 1 series received, argus_self_series 2"));
        assert!(
            judged.failed[0].contains(r#"argus_q_v [(\"datname\", \"b\")]"#),
            "{judged:?}"
        );
        assert_eq!(judged.excused.len(), 4, "{judged:?}");

        // Gaps of series are no failure by themselves.
        let gapped = Stats { gaps: 5, ..clean };
        assert_eq!(
            delivery(&counts, &all, &gapped, 0).verdict.result,
            Outcome::Pass
        );
    }
}
