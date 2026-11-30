//! SIGINT and SIGTERM during a run: they set a flag that the waits check, so
//! that the run ends by its error path, which stops the load and the server
//! and puts back what a fault replaced, such as `/etc/resolv.conf`.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use signal_hook::consts::signal::{SIGINT, SIGTERM};

/// Set by SIGINT or SIGTERM.
static REQUESTED: AtomicBool = AtomicBool::new(false);

/// How often a wait looks at the flag.
const POLL: Duration = Duration::from_millis(100);

/// Makes SIGINT and SIGTERM set the flag instead of ending the process.
pub fn install() -> io::Result<()> {
    for signal in [SIGINT, SIGTERM] {
        signal_hook::flag::register(signal, &REQUESTED)?;
    }
    Ok(())
}

/// Whether SIGINT or SIGTERM came.
pub fn requested() -> bool {
    REQUESTED.load(Ordering::SeqCst)
}

/// Sleeps until `deadline`, or until `flag` is set; whether the deadline
/// came.
fn sleep_until_flag(flag: &AtomicBool, deadline: Instant) -> bool {
    loop {
        if flag.load(Ordering::SeqCst) {
            return false;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return true;
        }
        thread::sleep(left.min(POLL));
    }
}

/// Sleeps until `deadline`, or until SIGINT or SIGTERM; whether the
/// deadline came.
pub fn sleep_until(deadline: Instant) -> bool {
    sleep_until_flag(&REQUESTED, deadline)
}

/// Sleeps for `duration`, or until SIGINT or SIGTERM; whether it ran out.
pub fn sleep(duration: Duration) -> bool {
    let now = Instant::now();
    sleep_until(now.checked_add(duration).unwrap_or(now))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signal_ends_the_wait() {
        let flag = AtomicBool::new(false);
        let started = Instant::now();
        let deadline = started.checked_add(Duration::from_millis(30));
        assert!(deadline.is_some_and(|d| sleep_until_flag(&flag, d)));
        assert!(started.elapsed() >= Duration::from_millis(30));
        // Set: the wait ends within a poll, long before its deadline.
        flag.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let deadline = started.checked_add(Duration::from_secs(5));
        assert!(!deadline.is_some_and(|d| sleep_until_flag(&flag, d)));
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
