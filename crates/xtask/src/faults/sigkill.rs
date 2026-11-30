//! The SIGKILL fault (section 13.5): SIGKILL of one pg_argus process, drawn
//! from the run seed among those running, at the start of the fault window.
//!
//! The postmaster treats the kill as a crash and restarts every backend, the
//! application's included, so the TPS rule applies to the recovery only,
//! which runs after the server is back: no transaction of it fails. S1
//! excludes the kill and the one crash restart it causes. Pass conditions:
//! PostgreSQL restarts all backends (its log has the crash restart and the
//! server is ready again), and pg_argus exports again after it, within the
//! fault window and the recovery.

use std::thread;
use std::time::{Duration, Instant};

use rustix::process::Signal;

use super::driver::{self, Context};
use super::sigterm::{Kill, signal_one};
use super::{Condition, INJECT, Name, RECOVER, s1};
use crate::stress::StressError;

/// What the injector did.
#[derive(Clone, Copy, Debug)]
pub struct Injected {
    /// The kill, if a pg_argus process ran.
    pub kill: Option<Kill>,
    /// When the server accepted connections again.
    pub ready: Option<Instant>,
}

/// The row's conditions from the server log since the fault, `log`, and the
/// time from the server's restart to pg_argus's first accepted export,
/// `exported`.
pub fn conditions(log: &str, kill: Option<Kill>, exported: Option<Duration>) -> Vec<Condition> {
    let position = |text: &str| log.find(text);
    let crash = position("terminating any other active server processes");
    let reinitialized = position("all server processes terminated; reinitializing");
    let ready = log
        .match_indices("database system is ready to accept connections")
        .map(|(at, _)| at)
        .find(|at| reinitialized.is_some_and(|r| *at > r));
    let bound = INJECT.saturating_add(RECOVER);
    vec![
        Condition::new(
            "PostgreSQL restarts all backends after the SIGKILL",
            format!(
                "killed {}; crash restart logged {}, reinitialized {}, ready again {}",
                kill.map_or_else(
                    || "nothing".to_owned(),
                    |k| format!("{} ({:?})", k.pid, k.kind)
                ),
                crash.is_some(),
                reinitialized.is_some(),
                ready.is_some()
            ),
            kill.is_some() && crash.is_some() && reinitialized.is_some() && ready.is_some(),
        ),
        Condition::new(
            format!(
                "pg_argus exports again after the restart, within the fault and recovery ({} s)",
                bound.as_secs()
            ),
            exported.map_or_else(
                || "no accepted export".to_owned(),
                |d| {
                    format!(
                        "first accepted export {:.1} s after the restart",
                        d.as_secs_f64()
                    )
                },
            ),
            exported.is_some_and(|d| d <= bound),
        ),
    ]
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let seed = ctx.seed;
    let observed = driver::observe(ctx, Name::Sigkill, move |env, deadline| {
        let mut rng = fastrand::Rng::with_seed(seed);
        let kill = env
            .server()
            .pid()
            .ok()
            .and_then(|pm| signal_one(pm, &mut rng, Signal::KILL));
        if kill.is_some() {
            env.backends_restarted();
        }
        let mut ready = None;
        while kill.is_some()
            && ready.is_none()
            && Instant::now() < deadline
            && !crate::interrupt::requested()
        {
            thread::sleep(Duration::from_millis(200));
            // The first session that succeeds after the restart.
            if env.server().psql("postgres", &["SELECT 1"]).is_ok() {
                ready = Some(Instant::now());
            }
        }
        crate::interrupt::sleep_until(deadline);
        Injected { kill, ready }
    })?;
    let Injected { kill, ready } = observed.injected;
    let exported = ready.and_then(|at| ctx.env.with_history(|h| h.accepted_after(at)));
    let log = driver::log_since(ctx.env, &observed.start)?;
    let mut all = conditions(&log, kill, exported);
    let expected = s1::Expected {
        killed: kill.map(|k| k.pid).into_iter().collect(),
        crash_restarts: usize::from(kill.is_some()),
    };
    all.extend(driver::common_of(ctx, Name::Sigkill, &observed, &expected)?);
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use argus_core::clock::Mono;

    use super::*;
    use crate::measure::procfs::Kind;

    #[test]
    fn sigkill_conditions() {
        let kill = Some(Kill {
            at: Mono::from_nanos(1),
            pid: 42,
            kind: Kind::Launcher,
        });
        let log = "\
x LOG:  background worker \"pg_argus launcher\" (PID 42) was terminated by signal 9: Killed
x LOG:  terminating any other active server processes
x LOG:  all server processes terminated; reinitializing
x LOG:  database system was interrupted; last known up at y
x LOG:  database system is ready to accept connections
";
        let all = conditions(log, kill, Some(Duration::from_secs(20)));
        assert!(all.iter().all(|c| c.pass), "{all:?}");
        // Ready before the crash only: not restarted.
        let early = "x LOG:  database system is ready to accept connections\n\
                     x LOG:  terminating any other active server processes\n\
                     x LOG:  all server processes terminated; reinitializing\n";
        assert!(!conditions(early, kill, Some(Duration::from_secs(1)))[0].pass);
        assert!(!conditions(log, None, Some(Duration::from_secs(1)))[0].pass);
        assert!(!conditions(log, kill, None)[1].pass);
        assert!(!conditions(log, kill, Some(Duration::from_secs(181)))[1].pass);
    }
}
