//! The longest query of pg_argus (design sections 13.3 and 13.4): the age of
//! `query_start` of the rows of `pg_stat_activity` with `state = 'active'`
//! and `application_name = 'pg_argus'`, sampled every 100 ms.
//!
//! One `psql` session takes the samples on a fixed-rate schedule: sample `k`
//! is sent at `start + k × 100 ms`, and its row is read before the next one
//! is sent (psql flushes its output before it reads the next line, in
//! `MainLoop`). A sample that ends after the next deadline has overrun: the
//! schedule moves on to the first deadline after its end, and the overrun is
//! counted.

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use argus_core::clock::Mono;

use crate::env::server::Server;

/// The sampling period.
pub const PERIOD: Duration = Duration::from_millis(100);

/// [`PERIOD`] in seconds.
pub const PERIOD_S: f64 = 0.1;

/// One sample: the active pg_argus rows and the age of the oldest
/// `query_start`, in seconds.
pub const SAMPLE: &str = "SELECT count(*), coalesce(max(extract(epoch FROM \
    pg_catalog.clock_timestamp() - query_start)), 0)::float8 \
    FROM pg_catalog.pg_stat_activity \
    WHERE state = 'active' AND application_name = 'pg_argus'";

/// A fixed-rate schedule of deadlines `start + k × period`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schedule {
    period: Duration,
    /// The deadline of the sample in progress.
    k: u32,
    /// Samples that ended after the next deadline.
    pub overruns: u64,
}

impl Schedule {
    /// A schedule whose first deadline, `k = 0`, is its start.
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            k: 0,
            overruns: 0,
        }
    }

    /// The offset from the start of the deadline of the sample in progress.
    pub fn deadline(&self) -> Duration {
        self.period.saturating_mul(self.k)
    }

    /// The sample in progress ended `ended` after the start: moves to the
    /// next deadline, or, when that has passed, to the first one after
    /// `ended` and counts an overrun. Returns the new deadline's offset.
    pub fn next(&mut self, ended: Duration) -> Duration {
        let following = self.k.saturating_add(1);
        if ended >= self.period.saturating_mul(following) {
            self.overruns = self.overruns.saturating_add(1);
            let passed = ended
                .as_nanos()
                .checked_div(self.period.as_nanos())
                .unwrap_or(0);
            self.k = u32::try_from(passed).unwrap_or(u32::MAX).saturating_add(1);
        } else {
            self.k = following;
        }
        self.deadline()
    }
}

/// A `count|age` line of a sample.
fn row(line: &str) -> Option<(u64, f64)> {
    let (count, age) = line.split_once('|')?;
    Some((count.trim().parse().ok()?, age.trim().parse().ok()?))
}

/// The longest age in the `count|age` lines of `output`, none when no
/// sample saw an active row; and the samples read.
pub fn longest(output: &str) -> (Option<f64>, u64) {
    let mut samples = 0_u64;
    let mut longest: Option<f64> = None;
    for (count, age) in output.lines().filter_map(row) {
        samples = samples.saturating_add(1);
        if count > 0 {
            longest = Some(longest.map_or(age, |l| l.max(age)));
        }
    }
    (longest, samples)
}

/// What a sampler measured.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Sampled {
    /// The longest age, in seconds; none without an active row.
    pub longest: Option<f64>,
    /// Samples read.
    pub samples: u64,
    /// Samples that ended after the next deadline.
    pub overruns: u64,
    /// Each sample that saw an active pg_argus query: when its row was
    /// read, and the age of the oldest `query_start` then, in seconds.
    pub active: Vec<(Mono, f64)>,
}

impl Sampled {
    /// Whether a sample from `from` to `to` saw an active pg_argus query
    /// older than `age_s`.
    pub fn older_than(&self, age_s: f64, from: Mono, to: Mono) -> bool {
        self.active
            .iter()
            .any(|(at, age)| from <= *at && *at <= to && *age > age_s)
    }
}

/// A running sampler. Dropping it stops the sampling and ends its `psql`.
#[derive(Debug)]
pub struct Sampler {
    child: Child,
    stop: Arc<AtomicBool>,
    /// The sampling thread, until [`Sampler::stop`] or the drop joins it.
    thread: Option<JoinHandle<Result<Sampled, String>>>,
}

/// Sends a sample at each deadline and reads its row, until `stop`.
fn sample(
    mut stdin: ChildStdin,
    stdout: ChildStdout,
    stop: &AtomicBool,
) -> Result<Sampled, String> {
    let mut reader = BufReader::new(stdout);
    let mut rows = String::new();
    let mut active = Vec::new();
    let mut line = String::new();
    let mut schedule = Schedule::new(PERIOD);
    let query = format!("{SAMPLE};\n");
    let start = Instant::now();
    while !stop.load(Ordering::SeqCst) {
        let deadline = start.checked_add(schedule.deadline()).unwrap_or(start);
        thread::sleep(deadline.saturating_duration_since(Instant::now()));
        stdin
            .write_all(query.as_bytes())
            .and_then(|()| stdin.flush())
            .map_err(|err| format!("psql: {err}"))?;
        line.clear();
        if reader
            .read_line(&mut line)
            .map_err(|err| format!("psql: {err}"))?
            == 0
        {
            return Err("psql: ended".to_owned());
        }
        if let Some((count, age)) = row(&line)
            && count > 0
        {
            active.push((Mono::now(), age));
        }
        rows.push_str(&line);
        schedule.next(start.elapsed());
    }
    let (longest, samples) = longest(&rows);
    Ok(Sampled {
        longest,
        samples,
        overruns: schedule.overruns,
        active,
    })
}

impl Sampler {
    /// Starts sampling `server`.
    pub fn start(server: &Server) -> Result<Self, String> {
        let mut command = server.client("psql");
        command
            .args(["-X", "-q", "-A", "-t", "-d", "postgres"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command
            .spawn()
            .map_err(|err| format!("{command:?}: {err}"))?;
        let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            let _ = child.kill();
            let _ = child.wait();
            return Err("psql: no standard input or output".to_owned());
        };
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let thread = thread::Builder::new()
            .name("pg_stat_activity".to_owned())
            .spawn(move || sample(stdin, stdout, &stopping));
        match thread {
            Ok(thread) => Ok(Self {
                child,
                stop,
                thread: Some(thread),
            }),
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                Err(format!("sampler thread: {err}"))
            }
        }
    }

    /// Stops the sampler and returns what it measured.
    pub fn stop(mut self) -> Result<Sampled, String> {
        self.stop.store(true, Ordering::SeqCst);
        let thread = self
            .thread
            .take()
            .ok_or_else(|| "the pg_stat_activity sampler is stopped".to_owned())?;
        let sampled = thread
            .join()
            .map_err(|_| "the pg_stat_activity sampler panicked".to_owned());
        // The thread dropped psql's input: psql ends on its own.
        let waited = self.child.wait();
        if sampled.is_err() || waited.is_err() {
            let _ = self.child.kill();
        }
        waited.map_err(|err| format!("psql: {err}"))?;
        sampled?
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        // Stopped already, or never started its thread.
        let Some(thread) = self.thread.take() else {
            return;
        };
        self.stop.store(true, Ordering::SeqCst);
        // Best effort on the way out: psql's end ends the thread's read.
        let _ = self.child.kill();
        let _ = thread.join();
        let _ = self.child.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longest_parse() {
        let output = "0|0\n1|0.012\n\n2|1.95\n1|0.4\nnot a row\n";
        assert_eq!(longest(output), (Some(1.95), 4));
        assert_eq!(longest("0|0\n0|0\n"), (None, 2));
    }

    #[test]
    fn older_than_in_a_span() {
        let s = |n: u64| Mono::from_nanos(n.saturating_mul(1_000_000_000));
        let sampled = Sampled {
            active: vec![(s(10), 0.5), (s(12), 4.5), (s(20), 6.0)],
            ..Sampled::default()
        };
        assert!(sampled.older_than(4.0, s(11), s(15)));
        assert!(sampled.older_than(4.0, s(12), s(12)));
        assert!(!sampled.older_than(4.0, s(13), s(19)));
        assert!(!sampled.older_than(4.5, s(11), s(15)));
    }

    #[test]
    fn fixed_rate_schedule() {
        let ms = Duration::from_millis;
        let mut schedule = Schedule::new(ms(100));
        assert_eq!(schedule.deadline(), ms(0));
        // Samples that end before the next deadline: start + k × 100 ms,
        // whatever their length.
        assert_eq!(schedule.next(ms(3)), ms(100));
        assert_eq!(schedule.next(ms(199)), ms(200));
        assert_eq!(schedule.overruns, 0);
        // A sample of deadline 200 ms that ends at 300 ms has overrun: the
        // next deadline is the first after its end, 400 ms.
        assert_eq!(schedule.next(ms(300)), ms(400));
        assert_eq!(schedule.overruns, 1);
        // One that ends at 750 ms skips 500, 600 and 700 ms.
        assert_eq!(schedule.next(ms(750)), ms(800));
        assert_eq!(schedule.overruns, 2);
        // Back on time: no drift from the overruns.
        assert_eq!(schedule.next(ms(810)), ms(900));
        assert_eq!(schedule.next(ms(901)), ms(1000));
        assert_eq!(schedule.overruns, 2);
    }
}
