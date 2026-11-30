//! The query file fault (section 13.5): during the fault window the query
//! file of the faults is replaced every 5 s, by a rename, with versions 1 to
//! 12; the odd ones are broken, cut in the middle of their second query, and
//! the last, 12, is valid and stays. No reload is sent: the launcher finds
//! the changes at its planning rounds (section 6.5).
//!
//! Each version holds two queries of the database `postgres`, `fault_swap_a`
//! and `fault_swap_b`, that return the version's number, so that the
//! receiver sees which version ran. Pass conditions:
//! - the last version takes effect within the time of section 6.5 after the
//!   last replacement: its numbers are exported within a planning round
//!   (`pg_argus.plan_interval`, 30 s), the second check 1 s later, the run
//!   of the query and an export interval, so 61 s plus the run;
//! - while the fault lasts, only complete and valid versions are active: no
//!   number of a broken version is exported;
//! - no run uses a mix of two versions: in each export, both queries carry
//!   the same number.
//!
//! After the recovery the queries are removed, and their series must be gone
//! from the exports after the round that removes them.

use std::time::{Duration, Instant, SystemTime};

use super::driver::{self, Context};
use super::history::{has, unix_ns};
use super::{Condition, Name, s1};
use crate::measure::selfmetrics::LAST_DURATION;
use crate::stress::StressError;

/// The versions written.
pub const VERSIONS: u32 = 12;

/// The time between two replacements.
pub const EVERY: Duration = Duration::from_secs(5);

/// `pg_argus.plan_interval` by default, plus the second check of a changed
/// file one second later (section 6.5).
pub const PLAN_AND_CHECK: Duration = Duration::from_secs(31);

const A: &str = "argus_fault_swap_a_version";
const B: &str = "argus_fault_swap_b_version";

/// Whether version `n` is broken.
pub fn broken(n: u32) -> bool {
    n % 2 == 1
}

/// The text of version `n`.
pub fn text(n: u32) -> String {
    let query = |name: &str| {
        format!(
            "{name}:\n  query: \"SELECT {n}::float8 AS version\"\n  metrics:\n    - version:\n        usage: \"GAUGE\"\n        description: \"Version of the query file\"\n"
        )
    };
    let whole = format!("{}{}", query("fault_swap_a"), query("fault_swap_b"));
    if !broken(n) {
        return whole;
    }
    // Cut inside the second query's string: the quote is left open.
    let cut = whole
        .rfind("SELECT")
        .and_then(|at| at.checked_add(8))
        .unwrap_or(whole.len());
    whole.get(..cut).unwrap_or_default().to_owned()
}

/// What the receiver saw: per export time, the numbers of the two queries.
pub type Seen = Vec<(u64, Option<f64>, Option<f64>)>;

/// The row's conditions from `seen` (exports from the start of the fault
/// on), the time of the last replacement, the export interval and the last
/// duration of the query in the first export of the last version.
pub fn conditions(seen: &Seen, last_ns: u64, interval: Duration, run_s: f64) -> Vec<Condition> {
    let valid = |v: f64| (1..=VERSIONS).any(|n| !broken(n) && f64::from(n) == v);
    let shown: Vec<f64> = seen
        .iter()
        .flat_map(|(_, a, b)| [*a, *b])
        .flatten()
        .collect();
    let invalid: Vec<f64> = shown.iter().copied().filter(|v| !valid(*v)).collect();
    let mixed: Vec<&(u64, Option<f64>, Option<f64>)> = seen
        .iter()
        .filter(|(_, a, b)| matches!((a, b), (Some(a), Some(b)) if a != b))
        .collect();
    let last = f64::from(VERSIONS);
    let first_last = seen
        .iter()
        .find(|(_, a, b)| *a == Some(last) && *b == Some(last))
        .map(|(time, _, _)| *time);
    let bound = PLAN_AND_CHECK
        .saturating_add(interval)
        .saturating_add(Duration::try_from_secs_f64(run_s.max(0.0)).unwrap_or_default());
    let took = first_last.map(|t| Duration::from_nanos(t.saturating_sub(last_ns)));
    vec![
        Condition::new(
            format!(
                "the last version takes effect within the time of section 6.5 ({:.1} s: plan interval, 1 s, export interval, the run)",
                bound.as_secs_f64()
            ),
            took.map_or_else(
                || "the last version never exported".to_owned(),
                |d| {
                    format!(
                        "exported {:.1} s after the last replacement",
                        d.as_secs_f64()
                    )
                },
            ),
            took.is_some_and(|d| d <= bound),
        ),
        Condition::new(
            "only complete and valid versions are active",
            format!(
                "{} numbers exported, broken or unknown {invalid:?}",
                shown.len()
            ),
            !shown.is_empty() && invalid.is_empty(),
        ),
        Condition::new(
            "no run uses a mix of two versions",
            format!("{} exports, mixed {mixed:?}", seen.len()),
            mixed.is_empty(),
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let file = ctx.fault_file()?;
    let observed = driver::observe(ctx, Name::QueryFileSwap, |_env, deadline| {
        let start = Instant::now();
        let mut last = 0_u64;
        let mut failed = Vec::new();
        for n in 1..=VERSIONS {
            let at = EVERY
                .checked_mul(n.saturating_sub(1))
                .and_then(|d| start.checked_add(d))
                .unwrap_or(start);
            crate::interrupt::sleep_until(at);
            match driver::replace(&file, &text(n)) {
                Ok(()) => last = unix_ns(SystemTime::now()),
                Err(err) => failed.push(err.to_string()),
            }
        }
        crate::interrupt::sleep_until(deadline);
        (last, failed)
    })?;
    let (last, failed) = observed.injected.clone();
    let interval = ctx.interval();
    let from = observed.start.wall_ns;
    let (seen, run_s) = ctx.env.with_history(|h| {
        let mut seen: Seen = Vec::new();
        for export in h.exports_in(from, u64::MAX) {
            let value = |name: &str| {
                export
                    .gauges
                    .iter()
                    .find(|((metric, _), _)| metric == name)
                    .map(|(_, v)| *v)
            };
            let (a, b) = (value(A), value(B));
            if a.is_some() || b.is_some() {
                seen.push((export.time_ns, a, b));
            }
        }
        let run_s = seen
            .iter()
            .find(|(_, a, _)| *a == Some(f64::from(VERSIONS)))
            .and_then(|(time, _, _)| {
                h.gauges(
                    LAST_DURATION,
                    |a| has(a, "query", "fault_swap_a"),
                    *time,
                    time.saturating_add(1),
                )
                .first()
                .map(|(_, _, v)| *v)
            })
            .unwrap_or(0.0);
        (seen, run_s)
    });
    // The queries' series must be gone after the round that removes them:
    // an export after that shows it.
    let after = ctx.remove_queries(&["fault_swap_a", "fault_swap_b"])?;
    let exported = driver::wait_for_export_after(ctx.env, after);
    let mut all = conditions(&seen, last, interval, run_s);
    all.push(Condition::new(
        "an export after the removal of the queries, for their series to be gone",
        format!("after {after}: {exported}"),
        exported,
    ));
    if !failed.is_empty() {
        all.push(Condition::new(
            "every version was written",
            format!("{failed:?}"),
            false,
        ));
    }
    all.extend(driver::common_of(
        ctx,
        Name::QueryFileSwap,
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

    #[test]
    fn swap_versions_parse_or_not() {
        for n in 1..=VERSIONS {
            let parsed = argus_core::definition::parse_file(text(n).as_bytes());
            assert_eq!(parsed.is_ok(), !broken(n), "version {n}: {}", text(n));
        }
        assert!(!broken(VERSIONS));
    }

    #[test]
    fn swap_conditions() {
        let interval = Duration::from_secs(30);
        let last = 100 * S;
        let seen: Seen = vec![
            (60 * S, Some(2.0), Some(2.0)),
            (90 * S, Some(6.0), Some(6.0)),
            (120 * S, Some(10.0), Some(10.0)),
            (150 * S, Some(12.0), Some(12.0)),
        ];
        let all = conditions(&seen, last, interval, 0.05);
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // 61.05 s is the bound with a run of 0.05 s.
        let mut slow = seen.clone();
        slow[3].0 = last + 61 * S + 50_000_000;
        assert!(conditions(&slow, last, interval, 0.05)[0].pass);
        slow[3].0 += 1;
        assert!(!conditions(&slow, last, interval, 0.05)[0].pass);
        let mut broken_shown = seen.clone();
        broken_shown[1] = (90 * S, Some(7.0), Some(6.0));
        let shown = conditions(&broken_shown, last, interval, 0.0);
        assert!(!shown[1].pass);
        assert!(!shown[2].pass);
        assert!(!conditions(&seen[..3].to_vec(), last, interval, 0.0)[0].pass);
    }
}
