//! The endpoint fault (section 13.5): the receiver refuses connections,
//! hangs, resets, answers 429 or 503, or is limited to 1 Mbit/s.
//!
//! The six cases share the fault window, in that order and again from the
//! first while it lasts. A case lasts until it has answered one request, so
//! that pg_argus sees each; a case that no request reached by the end of the
//! window counts as not injected, and the fault fails. Requests come only
//! while an export is due: the exporter retries a failed export with a
//! backoff from 1 s, doubling, until its deadline (section 9.3), about five
//! attempts per export, so the window starts [`LEAD`] before an export tick,
//! from the time of the last export seen, and the six cases fit in two
//! exports. A refusal closes the listener for [`REFUSE`], so that the
//! retries in that time meet ECONNREFUSED. The limit ends with an answer
//! that lifts it.
//!
//! Pass conditions: memory stays under its limit (S5, shared), and metrics
//! resume within two export intervals: an accepted answer within that time
//! after the fault.

use std::thread;
use std::time::{Duration, Instant, SystemTime};

use otlp_receiver::Reply;

use super::driver::{self, Context};
use super::history::unix_ns;
use super::{Condition, Name, s1};
use crate::stress::StressError;

/// 1 Mbit/s in bytes per second.
const ONE_MBIT: u64 = 125_000;

/// How long a refusal closes the listener: the first retries, 0.5 to 1 s
/// and 1 to 2 s later, meet it.
pub const REFUSE: Duration = Duration::from_secs(3);

/// How long before an export tick the window starts.
pub const LEAD: Duration = Duration::from_secs(1);

/// The cases, in order.
pub fn cases() -> [(&'static str, Reply); 6] {
    [
        ("refuse", Reply::Refuse(REFUSE)),
        ("hang", Reply::Hang),
        ("reset", Reply::Reset),
        ("429", Reply::Status(429)),
        ("503", Reply::Status(503)),
        ("1 Mbit/s", Reply::RateLimit(ONE_MBIT)),
    ]
}

/// Each case and the requests it answered.
pub type Answered = Vec<(&'static str, usize)>;

/// Cycles through the cases until `deadline`, then lifts the limit.
fn inject(env: &crate::env::Environment, deadline: Instant) -> Answered {
    let cases = cases();
    let mut answered: Answered = cases.iter().map(|(label, _)| (*label, 0)).collect();
    let mut index = 0_usize;
    while Instant::now() < deadline {
        let slot = index.checked_rem(cases.len()).unwrap_or(0);
        let Some(((label, reply), (_, count))) = cases.get(slot).zip(answered.get_mut(slot)) else {
            break;
        };
        env.set_reply(*reply);
        let since = Instant::now();
        let mut seen = 0;
        while Instant::now() < deadline {
            thread::sleep(Duration::from_millis(100));
            seen = env.with_history(|h| h.answered_since(since, *reply));
            if seen > 0 {
                break;
            }
        }
        *count = count.saturating_add(seen);
        println!(
            "endpoint: {label} for {:.1} s, {seen} requests",
            since.elapsed().as_secs_f64()
        );
        index = index.saturating_add(1);
    }
    // 200, and the limit is lifted for every later connection.
    env.set_reply(Reply::RateLimit(0));
    answered
}

/// The row's conditions from what was `answered` and the time from the end
/// of the fault to the first accepted answer, `resumed`.
pub fn conditions(
    answered: &Answered,
    resumed: Option<Duration>,
    interval: Duration,
) -> Vec<Condition> {
    let mut conditions: Vec<Condition> = answered
        .iter()
        .map(|(label, count)| {
            Condition::new(
                format!("case {label} injected: at least one request answered so"),
                format!("{count} requests"),
                *count > 0,
            )
        })
        .collect();
    let bound = interval.saturating_mul(2);
    conditions.push(Condition::new(
        format!(
            "metrics resume within two export intervals ({} s) after the fault",
            bound.as_secs()
        ),
        resumed.map_or_else(
            || "no accepted answer".to_owned(),
            |d| format!("first accepted answer after {:.1} s", d.as_secs_f64()),
        ),
        resumed.is_some_and(|d| d <= bound),
    ));
    conditions
}

/// The wait from `now_ns` to [`LEAD`] before the export tick after the
/// export of `last_ns`, both on the wall clock, with exports every
/// `interval`; none without an export.
pub fn wait_for_tick(last_ns: Option<u64>, now_ns: u64, interval: Duration) -> Duration {
    let (Some(last), Ok(interval_ns), Ok(lead_ns)) = (
        last_ns,
        u64::try_from(interval.as_nanos()),
        u64::try_from(LEAD.as_nanos()),
    ) else {
        return Duration::ZERO;
    };
    if interval_ns == 0 {
        return Duration::ZERO;
    }
    // The next tick after now, less the lead, later than now.
    let since = now_ns.saturating_sub(last);
    let ticks = since
        .checked_div(interval_ns)
        .unwrap_or(0)
        .saturating_add(1);
    let next = last.saturating_add(ticks.saturating_mul(interval_ns));
    let mut start = next.saturating_sub(lead_ns);
    if start <= now_ns {
        start = start.saturating_add(interval_ns);
    }
    Duration::from_nanos(start.saturating_sub(now_ns))
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let last = ctx
        .env
        .with_history(|h| h.exports().last().map(|e| e.time_ns));
    let wait = wait_for_tick(last, unix_ns(SystemTime::now()), ctx.interval());
    println!(
        "endpoint: {:.1} s to the next export tick less {} s",
        wait.as_secs_f64(),
        LEAD.as_secs()
    );
    crate::interrupt::sleep(wait);
    let observed = driver::observe(ctx, Name::Endpoint, inject)?;
    ctx.env.set_reply(Reply::Status(200));
    let resumed = ctx.env.with_history(|h| h.accepted_after(observed.end.at));
    let mut all = conditions(&observed.injected, resumed, ctx.interval());
    all.extend(driver::common_of(
        ctx,
        Name::Endpoint,
        &observed,
        &s1::Expected::default(),
    )?);
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        reason = "the figures of a test are small"
    )]

    use super::*;

    #[test]
    fn endpoint_conditions() {
        let interval = Duration::from_secs(30);
        let all: Answered = cases().iter().map(|(label, _)| (*label, 2)).collect();
        let pass = conditions(&all, Some(Duration::from_secs(60)), interval);
        assert_eq!(pass.len(), 7);
        assert!(pass.iter().all(|c| c.pass), "{pass:?}");
        // Later than two intervals, or never.
        assert!(!conditions(&all, Some(Duration::from_millis(60_001)), interval)[6].pass);
        assert!(!conditions(&all, None, interval)[6].pass);
        // A case that no request saw.
        let mut missed = all.clone();
        missed[1].1 = 0;
        let failed = conditions(&missed, Some(Duration::from_secs(1)), interval);
        assert!(!failed[1].pass);
        assert!(failed[1].what.contains("hang"));
        assert_eq!(cases()[0].1, Reply::Refuse(Duration::from_secs(3)));
        // Last export at 100 s, now 115 s: the tick at 130 s, less 1 s.
        let s = 1_000_000_000_u64;
        assert_eq!(
            wait_for_tick(Some(100 * s), 115 * s, interval),
            Duration::from_secs(14)
        );
        // Now 129.5 s: past 129 s, so the tick after, 159 s.
        assert_eq!(
            wait_for_tick(Some(100 * s), 129 * s + s / 2, interval),
            Duration::from_millis(29_500)
        );
        // Several intervals since the last export.
        assert_eq!(
            wait_for_tick(Some(100 * s), 175 * s, interval),
            Duration::from_secs(14)
        );
        assert_eq!(wait_for_tick(None, 175 * s, interval), Duration::ZERO);
        assert_eq!(cases()[5].1, Reply::RateLimit(125_000));
    }
}
