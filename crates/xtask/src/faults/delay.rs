//! The delay fault (section 13.5): every response delayed by 200 ms, by 5 s
//! on tier S.
//!
//! Pass conditions, over the exports of the fault window, where an export
//! is complete when it carries as many series besides the self-metrics as
//! its `argus_self_series` (decision 8 of the plan):
//! - each export ends by its deadline, the export time plus 0.9 × the export
//!   interval (section 9.3): its last request arrived and was answered,
//!   after the delay, before it;
//! - unsent points are counted: for an export short of series, the rise of
//!   `argus_self_export_dropped_points_total` to the next export is at least
//!   the series missing, one point each;
//! - two consecutive exports cover the snapshot: together they carry at
//!   least `argus_self_series` of the first;
//! - collectors and planning keep their schedule: no skipped run.

use std::time::Duration;

use otlp_receiver::Reply;

use super::driver::{self, Context};
use super::history::Export;
use super::{Condition, Name, s1};
use crate::measure::selfmetrics::SKIPS;
use crate::stress::StressError;
use crate::tier::TierName;

/// The dropped points counter.
const DROPPED: &str = "argus_self_export_dropped_points_total";

/// The delay of tier `tier`.
pub fn delay(tier: TierName) -> Duration {
    match tier {
        TierName::S => Duration::from_secs(5),
        _ => Duration::from_millis(200),
    }
}

/// What the conditions read.
#[derive(Clone, Debug)]
pub struct Inputs<'a> {
    /// Every export of the history, by time.
    pub exports: Vec<&'a Export>,
    /// The fault window, in nanoseconds since the Unix epoch.
    pub from_ns: u64,
    /// See `from_ns`.
    pub to_ns: u64,
    /// The delay.
    pub delay: Duration,
    /// The export interval.
    pub interval: Duration,
    /// The rise of [`SKIPS`] over the window.
    pub skips: f64,
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The dropped points counter of `export`, 0 before its first drop.
fn dropped(export: &Export) -> f64 {
    export
        .counters
        .iter()
        .find(|((name, _), _)| name == DROPPED)
        .map_or(0.0, |(_, value)| *value)
}

/// The series that `export` misses, by its `argus_self_series`.
fn missing(export: &Export) -> Option<f64> {
    export
        .snapshot_series
        .map(|expected| (expected - export.snapshot.len() as f64).max(0.0))
}

/// The row's conditions.
pub fn conditions(inputs: &Inputs<'_>) -> Vec<Condition> {
    let deadline = nanos(inputs.interval.mul_f64(0.9));
    let delay = nanos(inputs.delay);
    let inside: Vec<(usize, &Export)> = inputs
        .exports
        .iter()
        .copied()
        .enumerate()
        .filter(|(_, e)| (inputs.from_ns..inputs.to_ns).contains(&e.time_ns))
        .collect();
    let late: Vec<u64> = inside
        .iter()
        .filter(|(_, e)| e.last_ns.saturating_add(delay) > e.time_ns.saturating_add(deadline))
        .map(|(_, e)| e.time_ns)
        .collect();
    let shown: Vec<String> = inside
        .iter()
        .map(|(_, e)| {
            format!(
                "{}/{}",
                e.snapshot.len(),
                e.snapshot_series
                    .map_or_else(|| "?".to_owned(), |s| s.to_string())
            )
        })
        .collect();
    let mut unknown = 0_usize;
    let mut uncounted = Vec::new();
    let mut uncovered = Vec::new();
    for (index, export) in &inside {
        let next = index
            .checked_add(1)
            .and_then(|i| inputs.exports.get(i))
            .copied();
        let Some(short) = missing(export) else {
            unknown = unknown.saturating_add(1);
            continue;
        };
        if short > 0.0 {
            let counted = next.map(|n| dropped(n) - dropped(export));
            if counted.is_none_or(|counted| counted < short) {
                uncounted.push((export.time_ns, short, counted));
            }
        }
        if let (Some(next), Some(expected)) = (next, export.snapshot_series) {
            let together = export.snapshot.union(&next.snapshot).count() as f64;
            if together < expected {
                uncovered.push((export.time_ns, together, expected));
            }
        }
    }
    vec![
        Condition::new(
            "exports end by the export time plus 0.9 x the export interval",
            format!(
                "{} exports in the window, {} late {late:?}",
                inside.len(),
                late.len()
            ),
            !inside.is_empty() && late.is_empty(),
        ),
        Condition::new(
            "unsent points are counted: argus_self_export_dropped_points_total rises by the series an export misses",
            format!(
                "received/argus_self_series {shown:?}; {unknown} without argus_self_series; not counted {uncounted:?}"
            ),
            !inside.is_empty() && unknown == 0 && uncounted.is_empty(),
        ),
        Condition::new(
            "two consecutive exports cover the snapshot",
            format!("pairs short of argus_self_series {uncovered:?}"),
            !inside.is_empty() && unknown == 0 && uncovered.is_empty(),
        ),
        Condition::new(
            "collectors and planning keep their schedule: 0 skipped ticks",
            format!("argus_self_query_skips_total +{}", inputs.skips),
            inputs.skips == 0.0,
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let delay = delay(ctx.tier_name);
    let observed = driver::observe(ctx, Name::Delay, move |env, deadline| {
        env.set_reply(Reply::Delay(delay, 200));
        std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
        env.set_reply(Reply::Status(200));
    })?;
    let (from, to) = (observed.start.wall_ns, observed.end.wall_ns);
    let interval = ctx.interval();
    let mut all = ctx.env.with_history(|history| {
        // The counters of the runs of the window come with the export after
        // it.
        let after = to.saturating_add(nanos(interval));
        conditions(&Inputs {
            exports: history.exports().collect(),
            from_ns: from,
            to_ns: to,
            delay,
            interval,
            skips: history.rise(SKIPS, |_| true, from, after),
        })
    });
    all.extend(driver::common_of(
        ctx,
        Name::Delay,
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

    fn export(time_s: u64, last_after_ms: u64, series: &[u64], dropped: f64) -> Export {
        let mut export = Export {
            time_ns: time_s * S,
            first_ns: time_s * S,
            last_ns: time_s * S + last_after_ms * 1_000_000,
            requests: 1,
            series: series.iter().copied().collect(),
            snapshot: series.iter().copied().collect(),
            snapshot_series: Some(3.0),
            ..Export::default()
        };
        export
            .counters
            .insert((DROPPED.to_owned(), Vec::new()), dropped);
        export
    }

    fn inputs(exports: &[Export]) -> Inputs<'_> {
        Inputs {
            exports: exports.iter().collect(),
            from_ns: 30 * S,
            to_ns: 90 * S,
            delay: Duration::from_millis(200),
            interval: Duration::from_secs(30),
            skips: 0.0,
        }
    }

    #[test]
    fn delay_conditions() {
        let full = [1, 2, 3];
        let exports = [
            export(0, 10, &full, 0.0),
            export(30, 10, &full, 0.0),
            export(60, 10, &full, 0.0),
            export(90, 10, &full, 0.0),
        ];
        let all = conditions(&inputs(&exports));
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // Last request at 26.9 s plus 200 ms: past the 27 s deadline.
        let mut late = exports.clone();
        late[2] = export(60, 26_900, &full, 0.0);
        assert!(!conditions(&inputs(&late))[0].pass);
        late[2] = export(60, 26_800, &full, 0.0);
        assert!(conditions(&inputs(&late))[0].pass);
        // Series 3 cut from export 60 and sent in export 90: covered, and
        // counted when the next export's counter rose by 1.
        let mut cut = exports.clone();
        cut[2] = export(60, 10, &[1, 2], 0.0);
        let shown = conditions(&inputs(&cut));
        assert!(!shown[1].pass, "{shown:?}");
        assert!(shown[2].pass, "{shown:?}");
        cut[3] = export(90, 10, &full, 1.0);
        assert!(conditions(&inputs(&cut))[1].pass);
        // Missing from two consecutive exports.
        cut[3] = export(90, 10, &[1, 2], 1.0);
        assert!(!conditions(&inputs(&cut))[2].pass);
        // No argus_self_series: not measured.
        let mut unknown = exports.clone();
        unknown[1].snapshot_series = None;
        assert!(!conditions(&inputs(&unknown))[1].pass);
        // A skipped tick.
        let mut skipped = inputs(&exports);
        skipped.skips = 1.0;
        assert!(!conditions(&skipped)[3].pass);
        assert_eq!(delay(TierName::S), Duration::from_secs(5));
        assert_eq!(delay(TierName::Xs), Duration::from_millis(200));
    }
}
