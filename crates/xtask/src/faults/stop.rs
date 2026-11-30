//! The stop fault (section 13.5): `pg_ctl stop -m fast`, then `-m
//! immediate`, then SIGKILL of every process of the server at once, each
//! under the application load and followed by a start.
//!
//! Each stop comes a sixth of the fault window after the start before it,
//! while the load of that start runs, so that the three stops and starts
//! fill about the window. The stops end the load's sessions, so the TPS
//! rule applies to the recovery only, which runs after the last start: no
//! transaction of it fails. Pass conditions:
//! - S3 for the fast stop, as section 13.2 measures it for one stop: the
//!   last pg_argus exit comes at most `pg_argus.shutdown_flush_timeout` (1 s
//!   by default) plus 1 s after the shutdown request, from the `%m` times of
//!   the log;
//! - the server starts after each stop;
//! - after the last start, pg_argus exports again within the recovery.
//!
//! Cursors and log positions are phase 3 and 4 (events, server logs).

use std::thread;
use std::time::{Duration, Instant};

use super::driver::{self, Context};
use super::{Condition, INJECT, Name, RECOVER, s1};
use crate::env::server::StopMode;
use crate::report::Arm;
use crate::stress::{self, StressError};

/// `pg_argus.shutdown_flush_timeout` by default, plus 1 s (S3).
pub const FAST_BOUND_MS: i64 = 2_000;

/// Milliseconds since the Unix epoch of a `%m` time at the start of a log
/// line: `YYYY-MM-DD HH:MM:SS.mmm`, in the server's time zone, UTC in the
/// harness (only differences are used).
pub fn line_ms(line: &str) -> Option<i64> {
    let stamp = line.get(..23)?;
    let number = |range: std::ops::Range<usize>| stamp.get(range)?.parse::<i64>().ok();
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second, ms) = (
        number(11..13)?,
        number(14..16)?,
        number(17..19)?,
        number(20..23)?,
    );
    let month = time::Month::try_from(u8::try_from(month).ok()?).ok()?;
    let date =
        time::Date::from_calendar_date(i32::try_from(year).ok()?, month, u8::try_from(day).ok()?)
            .ok()?;
    let days = i64::from(date.to_julian_day());
    days.checked_mul(86_400)?
        .checked_add(hour.checked_mul(3_600)?)?
        .checked_add(minute.checked_mul(60)?)?
        .checked_add(second)?
        .checked_mul(1_000)?
        .checked_add(ms)
}

/// The time from the fast shutdown request in `log` to the last exit of a
/// pg_argus process after it, in milliseconds.
pub fn fast_stop_ms(log: &str) -> Option<i64> {
    let mut request = None;
    let mut last = None;
    for line in log.lines() {
        if line.contains("received fast shutdown request") {
            request = line_ms(line);
            last = None;
        } else if request.is_some()
            && line.contains("background worker \"pg_argus ")
            && line.contains(" exited")
        {
            last = line_ms(line).or(last);
        }
        if request.is_some() && line.contains("database system is shut down") {
            break;
        }
    }
    last?.checked_sub(request?)
}

/// The row's conditions.
pub fn conditions(
    fast_ms: Option<i64>,
    starts: &[(StopMode, Result<(), String>)],
    exported: Option<Duration>,
) -> Vec<Condition> {
    let failed: Vec<String> = starts
        .iter()
        .filter_map(|(mode, start)| start.as_ref().err().map(|e| format!("{mode:?}: {e}")))
        .collect();
    vec![
        Condition::new(
            "S3, fast stop: last pg_argus exit at most shutdown_flush_timeout + 1 s (2 s) after the shutdown request",
            fast_ms.map_or_else(
                || "no pg_argus exit after the request".to_owned(),
                |ms| format!("{ms} ms"),
            ),
            fast_ms.is_some_and(|ms| (0..=FAST_BOUND_MS).contains(&ms)),
        ),
        Condition::new(
            "the server starts after each stop (fast, immediate, SIGKILL of every process)",
            format!("{} stops, failed starts {failed:?}", starts.len()),
            starts.len() == 3 && failed.is_empty(),
        ),
        Condition::new(
            format!(
                "pg_argus exports again after the last start, within the recovery ({} s)",
                RECOVER.as_secs()
            ),
            exported.map_or_else(
                || "no accepted export".to_owned(),
                |d| {
                    format!(
                        "first accepted export {:.1} s after the start",
                        d.as_secs_f64()
                    )
                },
            ),
            exported.is_some_and(|d| d <= RECOVER),
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let start = driver::mark(ctx.env);
    let gap = INJECT.checked_div(6).unwrap_or(INJECT);
    let dir = ctx.fault_dir(Name::Stop);
    let mut starts = Vec::new();
    let mut fast_log = String::new();
    let mut started_at = Instant::now();
    for (index, mode) in [StopMode::Fast, StopMode::Immediate, StopMode::Kill]
        .into_iter()
        .enumerate()
    {
        let before = driver::mark(ctx.env);
        let env: &crate::env::Environment = ctx.env;
        let (tier, seed) = (ctx.tier, ctx.seed);
        let stopped = thread::scope(|scope| {
            let load = scope.spawn(|| {
                stress::load_phase(
                    env,
                    tier,
                    seed,
                    &dir.join(format!("load-{index}")),
                    u32::try_from(gap.saturating_mul(2).as_secs()).unwrap_or(u32::MAX),
                    Some(tier.rate_tps),
                )
            });
            crate::interrupt::sleep(gap);
            let stopped = env.server().stop_by(mode);
            // The load ends with the server: its result is not used.
            let _ = load.join();
            stopped
        });
        println!("stop: {mode:?}: {stopped:?}");
        ctx.env.stopped_by_fault();
        if mode == StopMode::Fast {
            fast_log = driver::log_since(ctx.env, &before)?;
        }
        started_at = Instant::now();
        let started = stopped.and_then(|()| ctx.env.start(Arm::With).map_err(|e| e.to_string()));
        println!("stop: start after {mode:?}: {started:?}");
        let ok = started.is_ok();
        starts.push((mode, started));
        if !ok {
            break;
        }
    }
    if ctx.env.arm().is_none() {
        let all = conditions(fast_stop_ms(&fast_log), &starts, None);
        return Ok(all);
    }
    let (recovery, measured, activity) = driver::recover(ctx, Name::Stop)?;
    let exported = ctx.env.with_history(|h| h.accepted_after(started_at));
    let mut all = conditions(fast_stop_ms(&fast_log), &starts, exported);
    all.extend(driver::common(
        ctx,
        Name::Stop,
        driver::Window {
            start: &start,
            end: started_at,
        },
        measured.memory.as_ref(),
        &activity,
        driver::Loads::Recovery(&recovery),
        &s1::Expected::default(),
    )?);
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;

    #[test]
    fn stop_conditions() {
        let log = "\
2026-11-30 23:59:59.500 UTC postmaster [1] LOG:  received fast shutdown request
2026-11-30 23:59:59.600 UTC postmaster [1] LOG:  background worker \"pg_argus collector\" (PID 3) exited with exit code 1
2026-12-01 00:00:00.900 UTC postmaster [1] LOG:  background worker \"pg_argus launcher\" (PID 2) exited with exit code 1
2026-12-01 00:00:01.000 UTC postmaster [1] LOG:  database system is shut down
";
        assert_eq!(fast_stop_ms(log), Some(1_400));
        assert_eq!(
            line_ms("2026-11-30 00:00:00.001 UTC x").map(|ms| ms % 1_000),
            Some(1)
        );
        assert_eq!(
            fast_stop_ms("2026-11-30 00:00:00.001 UTC x LOG:  received fast shutdown request\n"),
            None
        );
        let ok = |mode| (mode, Ok(()));
        let starts = [
            ok(StopMode::Fast),
            ok(StopMode::Immediate),
            ok(StopMode::Kill),
        ];
        let all = conditions(Some(1_400), &starts, Some(Duration::from_secs(40)));
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        assert!(conditions(Some(2_000), &starts, Some(Duration::from_secs(1)))[0].pass);
        assert!(!conditions(Some(2_001), &starts, Some(Duration::from_secs(1)))[0].pass);
        let failed = [
            ok(StopMode::Fast),
            (StopMode::Immediate, Err("x".to_owned())),
        ];
        assert!(!conditions(Some(1), &failed, Some(Duration::from_secs(1)))[1].pass);
        assert!(!conditions(Some(1), &starts, None)[2].pass);
    }
}
