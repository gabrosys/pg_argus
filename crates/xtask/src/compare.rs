//! The paired comparison of a run (design sections 13.3 and 13.4): the order
//! of its windows, the noise, and a verdict per target.
//!
//! # Order
//!
//! The server without pg_argus runs first against itself: two windows of the
//! pair length, the A/A run, whose difference is the noise. Then comes the
//! calibration: an idle window of the pair length with pg_argus, which gives
//! the error of the CPU figures (section 13.3). Then come the tier's pairs
//! in alternating order: without then with, with then without, and so on.
//! A tier that also runs at saturation runs its pairs at the rate limit
//! first, then as many pairs without a rate limit, alternating again from
//! without then with. A run at saturation only, for a machine that cannot
//! sustain the rate, has only the pairs at saturation, and its A/A and
//! calibration warm-ups run at saturation too.
//!
//! The server starts again where the arm changes, and each start is followed
//! by the tier's warm-up: its load for `warm_up_s`, not measured. A change of
//! load without a restart gets a warm-up too. Windows of the same arm and
//! load that follow each other run on the same start, without another
//! warm-up. So every measured window comes after a warm-up of its own server
//! and load, and a tier XS run starts the server five times: A/A, then
//! calibration, then each arm of the pairs where it changes.
//!
//! # Noise
//!
//! The noise is the relative difference of the second A/A window against
//! the first, in TPS and in p99 latency, in percent. A run is noisy when its
//! TPS noise is above 1 %, or its p99 noise above the p99 target of its tier
//! in section 13.4. Tiers XS and XL have no figure target, so for them only
//! the TPS noise counts. A noisy run is repeated at most three times; the
//! last attempt is the one reported, with `noisy` when it is still noisy.
//!
//! # Verdicts
//!
//! A difference between the arms is the mean over the pairs of the relative
//! difference of each pair, in percent: TPS lost over the pairs at
//! saturation, the p99 increase over the pairs at the rate limit; without
//! such pairs the figure is not measured. A difference within the noise
//! counts as no difference: it is taken as 0. Every other figure is the
//! worst over the windows with pg_argus: the highest one, or the total for
//! skipped ticks and transaction IDs. A figure that one of those windows did
//! not take gives the verdict `not_measured`, never a pass.

use otlp_receiver::Stats;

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
    let first = loads.first().copied().unwrap_or(Load::Rate);
    let mut windows = vec![
        (Window::AaFirst, Arm::Without, first),
        (Window::AaSecond, Arm::Without, first),
        (Window::Calibration, Arm::With, first),
    ];
    let mut index = 0_u32;
    for load in loads {
        for nth in 0..tier.pairs {
            let arms = if nth % 2 == 0 {
                [Arm::Without, Arm::With]
            } else {
                [Arm::With, Arm::Without]
            };
            windows.extend(arms.map(|arm| (Window::Pair(index), arm, *load)));
            index = index.saturating_add(1);
        }
    }
    let mut steps: Vec<Step> = Vec::new();
    for (window, arm, load) in windows {
        let previous = steps.last();
        let start = previous.is_none_or(|last| last.arm != arm);
        let warm = start || previous.is_some_and(|last| last.load != load);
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

/// Runs `attempt` (given its number, from 0) until its noise is not noisy
/// for `tier`, at most [`MAX_REPEATS`] times after the first; returns the
/// last attempt, its noise and whether it is noisy.
pub fn repeat<T, E>(
    tier: TierName,
    mut attempt: impl FnMut(u32) -> Result<(T, Noise), E>,
) -> Result<(T, Noise, bool), E> {
    let mut number = 0;
    loop {
        let (out, noise) = attempt(number)?;
        let noisy = is_noisy(tier, &noise);
        if !noisy || number >= MAX_REPEATS {
            return Ok((out, noise, noisy));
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
    /// The noise of the A/A run.
    pub noise: &'a Noise,
    /// The receiver's counts over the windows with pg_argus.
    pub delivery: Stats,
    /// `pg_argus.query_timeout`, in seconds.
    pub query_timeout_s: f64,
}

impl Inputs<'_> {
    /// The mean over the pairs at `load` of `difference(without, with)`,
    /// beyond `noise`; none without such a pair or when one lacks the
    /// figure.
    fn difference(
        &self,
        load: Load,
        figure: fn(&Figures) -> Option<f64>,
        difference: fn(f64, f64) -> Option<f64>,
        noise: f64,
    ) -> Option<f64> {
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

/// Delivery: no gap, counter decrease, schema error or vanished series, in
/// at least one export.
pub fn delivery(stats: &Stats) -> Verdict {
    let problems = [
        stats.gaps,
        stats.decreases,
        stats.schema_errors,
        stats.vanished,
    ]
    .into_iter()
    .fold(0_u64, u64::saturating_add);
    let result = if problems == 0 && stats.exports > 0 {
        Outcome::Pass
    } else {
        Outcome::Fail
    };
    Verdict {
        target: Target::Delivery,
        limit: Some(0.0),
        measured: Some(problems as f64),
        result,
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
    let delivered = delivery(&inputs.delivery);
    let Some(limits) = limits(inputs.tier) else {
        return match inputs.tier {
            TierName::Xs => vec![skipped, longest, xids, delivered],
            _ => Vec::new(),
        };
    };
    let noise = inputs.noise;
    let tps_lost = inputs.difference(Load::Saturation, |f| f.tps, tps_lost, noise.tps_percent);
    let p99 = inputs.difference(
        Load::Rate,
        |f| f.p99_latency_s,
        p99_increase,
        noise.p99_latency_percent,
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
    /// the arm changes, a warm-up after each start and where the load
    /// changes, every window of the pair length, pairs alternating within
    /// each load.
    fn check_rules(steps: &[Step], tier: &Tier) {
        for (at, current) in steps.iter().enumerate() {
            let previous = at.checked_sub(1).map(|p| steps[p]);
            let starts = previous.is_none_or(|p| p.arm != current.arm);
            let warms = starts || previous.is_some_and(|p| p.load != current.load);
            assert_eq!(current.start, starts, "window {at}");
            assert_eq!(
                current.warm_up_s,
                warms.then_some(tier.warm_up_s),
                "window {at}"
            );
            assert_eq!(current.seconds, tier.pair_length_s, "window {at}");
        }
    }

    #[test]
    fn order() {
        use Arm::{With, Without};
        use Load::{Rate, Saturation};
        use Window::{AaFirst, AaSecond, Calibration, Pair};
        let xs = load(TierName::Xs);
        let steps = super::order(&xs, false);
        assert_eq!(
            steps,
            [
                step(AaFirst, Without, Rate, true, Some(30), 60),
                step(AaSecond, Without, Rate, false, None, 60),
                step(Calibration, With, Rate, true, Some(30), 60),
                step(Pair(0), Without, Rate, true, Some(30), 60),
                step(Pair(0), With, Rate, true, Some(30), 60),
                step(Pair(1), With, Rate, false, None, 60),
                step(Pair(1), Without, Rate, true, Some(30), 60),
            ]
        );
        check_rules(&steps, &xs);

        // Tier S: A/A, calibration, 5 pairs at the rate limit, then 5 at
        // saturation.
        let s = load(TierName::S);
        let steps = super::order(&s, false);
        assert_eq!(steps.len(), 2 + 1 + 2 * 5 + 2 * 5);
        assert_eq!(steps[0], step(AaFirst, Without, Rate, true, Some(60), 300));
        assert_eq!(steps[1], step(AaSecond, Without, Rate, false, None, 300));
        assert_eq!(steps[2].window, Calibration);
        assert_eq!(steps[2].arm, With);
        for index in 0..10_u32 {
            let (first, second) = if index % 5 % 2 == 0 {
                (Without, With)
            } else {
                (With, Without)
            };
            let load = if index < 5 { Rate } else { Saturation };
            let at = 3 + 2 * usize::try_from(index).unwrap();
            for (offset, arm) in [(0, first), (1, second)] {
                let current = steps[at + offset];
                assert_eq!(
                    (current.window, current.arm, current.load),
                    (Pair(index), arm, load),
                    "window {}",
                    at + offset
                );
            }
        }
        check_rules(&steps, &s);

        // Saturation only: A/A and calibration at saturation too, and 5 pairs.
        let steps = super::order(&s, true);
        assert_eq!(steps.len(), 2 + 1 + 2 * 5);
        assert!(steps.iter().all(|step| step.load == Saturation));
        assert_eq!(steps[2].window, Calibration);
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
            Ok::<_, ()>((n, noise_of(2.0, 0.0)))
        })
        .unwrap();
        assert_eq!(attempts, [0, 1, 2, 3]);
        assert_eq!(last, 3);
        assert_eq!(reported, noise_of(2.0, 0.0));
        assert!(still);
        // Quiet at the second attempt: no more repeats, not noisy.
        let mut attempts = Vec::new();
        let (last, reported, still) = repeat(TierName::S, |n| {
            attempts.push(n);
            let tps = if n == 0 { 5.0 } else { 1.0 };
            Ok::<_, ()>((n, noise_of(tps, 1.0)))
        })
        .unwrap();
        assert_eq!(attempts, [0, 1]);
        assert_eq!((last, reported, still), (1, noise_of(1.0, 1.0), false));
        // Quiet at once: one attempt.
        let mut count = 0;
        let (_, _, still) = repeat(TierName::Xs, |_| {
            count += 1;
            Ok::<_, ()>(((), noise_of(0.2, 18.0)))
        })
        .unwrap();
        assert_eq!((count, still), (1, false));
        // An attempt that fails ends the run.
        let failed = repeat(TierName::S, |n| {
            if n == 1 {
                Err("failed")
            } else {
                Ok(((), noise_of(3.0, 0.0)))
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

    /// Four exports of 250 series, without a problem.
    fn delivered() -> Stats {
        Stats {
            requests: 10,
            points: 1000,
            exports: 4,
            series: 250,
            ..Stats::default()
        }
    }

    fn inputs<'a>(tier: TierName, pairs: &'a [Pair], noise: &'a Noise) -> Inputs<'a> {
        Inputs {
            tier,
            pairs,
            noise,
            delivery: delivered(),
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
                &super::verdicts(&inputs(TierName::S, &pairs, noise)),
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
                &super::verdicts(&inputs(TierName::S, &pairs, noise)),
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
        let verdicts = super::verdicts(&inputs(TierName::S, &pairs, &noise_of(1.0, 0.0)));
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
        let s = super::verdicts(&inputs(TierName::S, &pairs, &noise));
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
        let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &noise));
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
        assert!(super::verdicts(&inputs(TierName::Xl, &pairs, &noise)).is_empty());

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
            let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &noise));
            let verdict = find(&xs, target);
            assert_eq!(verdict.result, Outcome::Fail, "{target:?}");
            assert_eq!(verdict.measured, Some(measured), "{target:?}");
        }
        // Exactly query_timeout + 1 s passes.
        let pairs = bad(|f| f.longest_query_s = Some(11.0));
        let xs = super::verdicts(&inputs(TierName::Xs, &pairs, &noise));
        assert_eq!(find(&xs, Target::LongestQuery).result, Outcome::Pass);

        // A figure that a window with pg_argus did not take is not measured,
        // never a pass: here no collector memory sample, no XID count.
        let pairs = bad(|f| {
            f.collector_memory_bytes = None;
            f.xids = None;
        });
        let s = super::verdicts(&inputs(TierName::S, &pairs, &noise));
        for target in [Target::CollectorMemory, Target::Xids] {
            let verdict = find(&s, target);
            assert_eq!(verdict.result, Outcome::NotMeasured, "{target:?}");
            assert_eq!(verdict.measured, None, "{target:?}");
        }

        // Delivery: each of a gap, a counter decrease, a schema error and a
        // vanished series fails it.
        for change in [
            (|d: &mut Stats| d.gaps = 1) as fn(&mut Stats),
            |d| d.decreases = 1,
            |d| d.schema_errors = 1,
            |d| d.vanished = 1,
        ] {
            let mut delivery = delivered();
            change(&mut delivery);
            let inputs = Inputs {
                delivery,
                ..inputs(TierName::Xs, &pairs, &noise)
            };
            let verdict = find(&super::verdicts(&inputs), Target::Delivery).clone();
            assert_eq!(verdict.result, Outcome::Fail, "{delivery:?}");
            assert_eq!(verdict.measured, Some(1.0), "{delivery:?}");
        }
        // No export at all is no delivery.
        let inputs = Inputs {
            delivery: Stats::default(),
            ..inputs(TierName::Xs, &pairs, &noise)
        };
        let xs = super::verdicts(&inputs);
        assert_eq!(find(&xs, Target::Delivery).result, Outcome::Fail);
    }
}
