//! The deadlines of a collector (design section 3.3), on `CLOCK_MONOTONIC`:
//! PostgreSQL's timers compare wall-clock times, and a clock set back postpones them.

use std::time::Duration;

use crate::clock::Mono;

/// Time a collector has, from its start, to mark itself connected.
pub const CONNECT_DEADLINE: Duration = Duration::from_secs(10);

/// Margin of the run deadline over the run budget and two query timeouts.
pub const RUN_MARGIN: Duration = Duration::from_secs(10);

/// The deadline that applies to a collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// Started, not yet marked connected.
    Connect,
    /// Marked connected.
    Run,
}

/// The two deadlines of a collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Deadlines {
    /// From the start of the collector to its connection.
    pub connect: Duration,
    /// From the connection to the end of the collector.
    pub run: Duration,
}

impl Deadlines {
    /// The deadlines of the design: [`CONNECT_DEADLINE`], and
    /// `run_budget` + 2 × `query_timeout` + [`RUN_MARGIN`], saturating.
    #[must_use]
    pub fn new(run_budget: Duration, query_timeout: Duration) -> Self {
        let run = run_budget
            .saturating_add(query_timeout.saturating_mul(2))
            .saturating_add(RUN_MARGIN);
        Self {
            connect: CONNECT_DEADLINE,
            run,
        }
    }

    /// The deadline that applies, and its point; none for a collector that has
    /// not started.
    #[must_use]
    pub fn next(&self, started: Option<Mono>, connected: Option<Mono>) -> Option<(Phase, Mono)> {
        match (started, connected) {
            (_, Some(at)) => Some((Phase::Run, at.saturating_add(self.run))),
            (Some(at), None) => Some((Phase::Connect, at.saturating_add(self.connect))),
            (None, None) => None,
        }
    }

    /// The deadline that has passed at `now`, if any. The point itself
    /// counts as passed.
    #[must_use]
    pub fn passed(
        &self,
        started: Option<Mono>,
        connected: Option<Mono>,
        now: Mono,
    ) -> Option<Phase> {
        self.next(started, connected)
            .and_then(|(phase, at)| (now >= at).then_some(phase))
    }
}
