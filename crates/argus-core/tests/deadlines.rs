//! Tests of the collector deadlines (design section 3.3).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::collector::{CONNECT_DEADLINE, Deadlines, Phase, RUN_MARGIN};

const SECOND: u64 = 1_000_000_000;

fn at(seconds: u64) -> Mono {
    Mono::from_nanos(seconds * SECOND)
}

#[test]
fn the_defaults_are_those_of_the_design() {
    assert_eq!(CONNECT_DEADLINE, Duration::from_secs(10));
    assert_eq!(RUN_MARGIN, Duration::from_secs(10));
    // collector_run_budget 4 s, query_timeout 10 s: 4 + 2 x 10 + 10.
    let deadlines = Deadlines::new(Duration::from_secs(4), Duration::from_secs(10));
    assert_eq!(
        deadlines,
        Deadlines {
            connect: Duration::from_secs(10),
            run: Duration::from_secs(34),
        }
    );
}

#[test]
fn the_run_deadline_saturates() {
    let deadlines = Deadlines::new(Duration::MAX, Duration::MAX);
    assert_eq!(deadlines.run, Duration::MAX);
    let near_end = Mono::from_nanos(u64::MAX - 5);
    assert_eq!(
        deadlines.next(Some(near_end), Some(near_end)),
        Some((Phase::Run, Mono::from_nanos(u64::MAX)))
    );
}

#[test]
fn no_deadline_before_the_start() {
    let deadlines = Deadlines::new(Duration::from_secs(4), Duration::from_secs(10));
    assert_eq!(deadlines.next(None, None), None);
    assert_eq!(deadlines.passed(None, None, at(1_000_000)), None);
}

#[test]
fn the_connect_deadline_counts_from_the_start() {
    let deadlines = Deadlines {
        connect: Duration::from_secs(10),
        run: Duration::from_secs(34),
    };
    assert_eq!(
        deadlines.next(Some(at(100)), None),
        Some((Phase::Connect, at(110)))
    );
    assert_eq!(deadlines.passed(Some(at(100)), None, at(109)), None);
    // At the deadline exactly, it has passed.
    assert_eq!(
        deadlines.passed(Some(at(100)), None, at(110)),
        Some(Phase::Connect)
    );
    assert_eq!(
        deadlines.passed(Some(at(100)), None, at(500)),
        Some(Phase::Connect)
    );
}

#[test]
fn the_run_deadline_counts_from_the_connection() {
    let deadlines = Deadlines {
        connect: Duration::from_secs(10),
        run: Duration::from_secs(34),
    };
    // Connected 9 s after the start: the connect deadline no longer applies.
    assert_eq!(
        deadlines.next(Some(at(100)), Some(at(109))),
        Some((Phase::Run, at(143)))
    );
    assert_eq!(
        deadlines.passed(Some(at(100)), Some(at(109)), at(120)),
        None
    );
    assert_eq!(
        deadlines.passed(Some(at(100)), Some(at(109)), at(142)),
        None
    );
    assert_eq!(
        deadlines.passed(Some(at(100)), Some(at(109)), at(143)),
        Some(Phase::Run)
    );
    // A connection seen before the start: the run deadline still applies.
    assert_eq!(
        deadlines.passed(None, Some(at(109)), at(143)),
        Some(Phase::Run)
    );
}

#[test]
fn a_clock_reading_before_the_point_is_not_a_pass() {
    let deadlines = Deadlines {
        connect: Duration::ZERO,
        run: Duration::from_secs(1),
    };
    // Zero time: passed at the start itself.
    assert_eq!(
        deadlines.passed(Some(at(100)), None, at(100)),
        Some(Phase::Connect)
    );
    // A reading before the connection (another process's clock read later
    // than ours) is not past the run deadline.
    assert_eq!(
        deadlines.passed(Some(at(100)), Some(at(200)), at(150)),
        None
    );
}
