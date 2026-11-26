//! Tests of the monotonic clock (design sections 3.4 and 9.1).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::sync::Arc;
use std::time::Duration;

use argus_core::clock::{Clock, Deadline, Mono, SystemClock, whole_ms};

#[test]
fn deadline_none_is_zero_and_back() {
    assert_eq!(Deadline::None.to_raw(), 0);
    assert_eq!(Deadline::from_raw(0), Deadline::None);
    assert_eq!(Deadline::default(), Deadline::None);
}

#[test]
fn deadline_round_trips_a_real_value() {
    for n in [1, 2, 1_000_000_000, u64::MAX] {
        let d = Deadline::At(Mono::from_nanos(n));
        assert_eq!(d.to_raw(), n);
        assert_eq!(Deadline::from_raw(d.to_raw()), d);
    }
}

#[test]
fn deadline_at_zero_is_stored_as_one() {
    let d = Deadline::At(Mono::from_nanos(0));
    assert_eq!(d.to_raw(), 1);
    assert_eq!(Deadline::from_raw(1), Deadline::At(Mono::from_nanos(1)));
}

#[test]
fn deadline_remaining_and_passed() {
    let at = Deadline::At(Mono::from_nanos(1_000));
    assert_eq!(
        at.remaining(Mono::from_nanos(400)),
        Some(Duration::from_nanos(600))
    );
    assert_eq!(at.remaining(Mono::from_nanos(1_000)), Some(Duration::ZERO));
    assert_eq!(at.remaining(Mono::from_nanos(5_000)), Some(Duration::ZERO));
    assert!(!at.has_passed(Mono::from_nanos(999)));
    assert!(at.has_passed(Mono::from_nanos(1_000)));
    assert_eq!(Deadline::None.remaining(Mono::from_nanos(5)), None);
    assert!(!Deadline::None.has_passed(Mono::from_nanos(u64::MAX)));
}

#[test]
fn mono_arithmetic_is_checked() {
    let m = Mono::from_nanos(u64::MAX - 5);
    assert_eq!(
        m.checked_add(Duration::from_nanos(5)),
        Some(Mono::from_nanos(u64::MAX))
    );
    assert_eq!(m.checked_add(Duration::from_nanos(6)), None);
    assert_eq!(m.checked_add(Duration::MAX), None);
    assert_eq!(m.saturating_add(Duration::MAX), Mono::from_nanos(u64::MAX));
    let a = Mono::from_nanos(10);
    let b = Mono::from_nanos(25);
    assert_eq!(b.saturating_since(a), Duration::from_nanos(15));
    assert_eq!(a.saturating_since(b), Duration::ZERO);
}

#[test]
fn mono_checked_add_rejects_two_to_the_64_nanoseconds() {
    // 2^64 ns = 18_446_744_073 s and 709_551_616 ns.
    let d = Duration::new(18_446_744_073, 709_551_616);
    assert_eq!(Mono::from_nanos(0).checked_add(d), None);
    let just_under = Duration::new(18_446_744_073, 709_551_615);
    assert_eq!(
        Mono::from_nanos(0).checked_add(just_under),
        Some(Mono::from_nanos(u64::MAX))
    );
}

#[test]
fn mono_now_does_not_go_back_and_moves() {
    let a = Mono::now();
    assert!(a.as_nanos() > 0);
    std::thread::sleep(Duration::from_millis(5));
    let b = Mono::now();
    assert!(b > a);
    assert!(b.saturating_since(a) >= Duration::from_millis(5));
}

#[test]
fn system_clock_reads_the_monotonic_clock() {
    let before = Mono::now();
    let t = SystemClock.now();
    assert!(t >= before);
    assert!(Mono::now() >= t);
}

#[test]
fn arc_of_a_clock_is_a_clock() {
    let c: Arc<dyn Clock> = Arc::new(SystemClock);
    let wrapped: Arc<dyn Clock> = Arc::new(c);
    assert!(wrapped.now().as_nanos() > 0);
}

#[cfg(feature = "test-support")]
mod test_clock {
    use super::*;
    use argus_core::clock::TestClock;

    #[test]
    fn set_and_advance() {
        let c = TestClock::new(Mono::from_nanos(100));
        assert_eq!(c.now(), Mono::from_nanos(100));
        c.advance(Duration::from_nanos(50));
        assert_eq!(c.now(), Mono::from_nanos(150));
        c.set(Mono::from_nanos(7));
        assert_eq!(c.now(), Mono::from_nanos(7));
        c.advance(Duration::MAX);
        assert_eq!(c.now(), Mono::from_nanos(u64::MAX));
    }

    #[test]
    fn shared_through_arc() {
        let c = Arc::new(TestClock::default());
        let d: Arc<dyn Clock> = c.clone();
        c.set(Mono::from_nanos(9));
        assert_eq!(d.now(), Mono::from_nanos(9));
    }
}

#[test]
fn whole_ms_rounds_up_and_caps_at_int_max() {
    assert_eq!(whole_ms(Duration::ZERO), 0);
    assert_eq!(whole_ms(Duration::from_nanos(1)), 1);
    assert_eq!(whole_ms(Duration::from_micros(999)), 1);
    assert_eq!(whole_ms(Duration::from_millis(1)), 1);
    assert_eq!(whole_ms(Duration::from_nanos(1_000_001)), 2);
    let max = u64::try_from(i32::MAX).unwrap();
    assert_eq!(whole_ms(Duration::from_millis(max)), i32::MAX);
    assert_eq!(whole_ms(Duration::from_millis(max + 1)), i32::MAX);
    assert_eq!(whole_ms(Duration::from_secs(30 * 24 * 3600)), i32::MAX);
    assert_eq!(whole_ms(Duration::MAX), i32::MAX);
}
