//! The monotonic clock (design sections 3.4 and 9.1).
//!
//! Every duration, schedule, deadline and age in pg_argus uses
//! `CLOCK_MONOTONIC`, which is the same in the postmaster and all its
//! children, so a change of the system clock moves none of them. The
//! [`Clock`] trait lets the code that reads time run against [`TestClock`]
//! in tests, and phase 2 may provide its own implementation.

use std::sync::Arc;
#[cfg(feature = "test-support")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rustix::time::{ClockId, clock_gettime};

/// A point on `CLOCK_MONOTONIC`, in nanoseconds since the clock's origin.
///
/// The origin is unspecified (on Linux, the boot), so a value means
/// something only next to another from the same clock. All arithmetic is
/// checked or saturating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Mono(u64);

impl Mono {
    /// Reads `CLOCK_MONOTONIC`.
    ///
    /// The call cannot fail on a supported system. Should the kernel ever
    /// return a negative reading, the result is `Mono(0)`, and a reading
    /// beyond 584 years saturates at `u64::MAX`; it never panics.
    #[must_use]
    pub fn now() -> Self {
        let ts = clock_gettime(ClockId::Monotonic);
        let (Ok(secs), Ok(nanos)) = (u64::try_from(ts.tv_sec), u64::try_from(ts.tv_nsec)) else {
            return Self(0);
        };
        Self(secs.saturating_mul(1_000_000_000).saturating_add(nanos))
    }

    /// Builds a point from nanoseconds.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// The point in nanoseconds.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// The point `d` later, or `None` when it does not fit in 64 bits of
    /// nanoseconds (about 584 years from the origin).
    #[must_use]
    pub fn checked_add(self, d: Duration) -> Option<Self> {
        let nanos = u64::try_from(d.as_nanos()).ok()?;
        self.0.checked_add(nanos).map(Self)
    }

    /// The point `d` later, saturating at the largest point.
    #[must_use]
    pub fn saturating_add(self, d: Duration) -> Self {
        self.checked_add(d).unwrap_or(Self(u64::MAX))
    }

    /// The time from `earlier` to `self`, or zero when `earlier` is later.
    #[must_use]
    pub fn saturating_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// `left` in whole milliseconds for a wait that takes a C `int` timeout:
/// rounded up, so that the wait never ends before `left` and never spins on
/// a rest below 1 ms, and at most `i32::MAX`.
#[must_use]
pub fn whole_ms(left: Duration) -> i32 {
    let ms = left.as_nanos().div_ceil(1_000_000);
    i32::try_from(ms).unwrap_or(i32::MAX)
}

/// An optional point in time at which work must end.
///
/// Shared memory stores it as a `u64` where 0 means no deadline (design
/// section 3.4); see [`Deadline::to_raw`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Deadline {
    /// No deadline.
    #[default]
    None,
    /// The deadline is this point.
    At(Mono),
}

impl Deadline {
    /// The stored form: 0 for [`Deadline::None`], else the nanoseconds.
    ///
    /// A real deadline of 0 ns would read back as none, so it is stored as
    /// 1 ns. The change is far below any timer's resolution.
    #[must_use]
    pub const fn to_raw(self) -> u64 {
        match self {
            Self::None => 0,
            Self::At(m) if m.0 == 0 => 1,
            Self::At(m) => m.0,
        }
    }

    /// The deadline of a stored value: 0 is [`Deadline::None`].
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        if raw == 0 {
            Self::None
        } else {
            Self::At(Mono(raw))
        }
    }

    /// The time left at `now`: zero once the deadline has passed, `None`
    /// for a request without a deadline.
    #[must_use]
    pub fn remaining(self, now: Mono) -> Option<Duration> {
        match self {
            Self::None => None,
            Self::At(m) => Some(m.saturating_since(now)),
        }
    }

    /// Whether the deadline is reached at `now`; never for no deadline.
    #[must_use]
    pub fn has_passed(self, now: Mono) -> bool {
        matches!(self, Self::At(m) if now >= m)
    }
}

/// A source of monotonic time.
pub trait Clock: std::fmt::Debug + Send + Sync + 'static {
    /// The current monotonic time.
    fn now(&self) -> Mono;
}

impl<C: Clock + ?Sized> Clock for Arc<C> {
    fn now(&self) -> Mono {
        (**self).now()
    }
}

/// The real clock: [`Mono::now`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Mono {
        Mono::now()
    }
}

/// A clock that moves only when a test says so.
///
/// Available with the `test-support` feature. It is shared by reference
/// (`Arc<TestClock>` is a [`Clock`] too).
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct TestClock(AtomicU64);

#[cfg(feature = "test-support")]
impl TestClock {
    /// A clock at `start`.
    #[must_use]
    pub fn new(start: Mono) -> Self {
        Self(AtomicU64::new(start.0))
    }

    /// Sets the time.
    pub fn set(&self, to: Mono) {
        self.0.store(to.0, Ordering::SeqCst);
    }

    /// Moves the time forward by `d`, saturating.
    pub fn advance(&self, d: Duration) {
        let nanos = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        // The closure always returns Some, so the update cannot fail.
        let _ = self.0.try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
            Some(v.saturating_add(nanos))
        });
    }
}

#[cfg(feature = "test-support")]
impl Clock for TestClock {
    fn now(&self) -> Mono {
        Mono(self.0.load(Ordering::SeqCst))
    }
}
