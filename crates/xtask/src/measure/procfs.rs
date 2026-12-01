//! What the measurements read from `/proc`, and the clocks that place a
//! process start on `CLOCK_MONOTONIC`.
//!
//! A postmaster child shows the postmaster's command line until it sets its
//! own process title (`init_ps_display`), so a child whose title is still the
//! postmaster's is not classified yet and is looked at again.

use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::{Component, Path};

use argus_core::clock::Mono;

/// Fields of `/proc/<pid>/stat` (proc(5)), in clock ticks where they are times.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stat {
    /// Field 4.
    pub ppid: u32,
    /// Field 16: user time of the children waited for.
    pub cutime: u64,
    /// Field 17: system time of the children waited for.
    pub cstime: u64,
    /// Field 22: start time, in clock ticks since boot.
    pub starttime: u64,
}

/// Parses `/proc/<pid>/stat`. The command name, field 2, is in parentheses
/// and may hold spaces and parentheses, so the fields are counted from the
/// last `)`.
pub fn parse_stat(text: &str) -> Option<Stat> {
    let after = text.rfind(')')?.checked_add(1)?;
    let fields: Vec<&str> = text.get(after..)?.split_whitespace().collect();
    // `fields[0]` is field 3.
    let field = |number: usize| -> Option<u64> { fields.get(number.checked_sub(3)?)?.parse().ok() };
    Some(Stat {
        ppid: u32::try_from(field(4)?).ok()?,
        cutime: field(16)?,
        cstime: field(17)?,
        starttime: field(22)?,
    })
}

/// The first field of `/proc/<pid>/schedstat`: `sum_exec_runtime`, the time
/// spent on a CPU, in nanoseconds.
pub fn parse_schedstat(text: &str) -> Option<u64> {
    text.split_whitespace().next()?.parse().ok()
}

/// The PIDs of `/proc/<pid>/task/<tid>/children`.
pub fn parse_children(text: &str) -> Option<Vec<u32>> {
    text.split_whitespace()
        .map(|pid| pid.parse().ok())
        .collect()
}

/// A process title from `/proc/<pid>/cmdline`: NULs as spaces, trimmed.
pub fn title(cmdline: &[u8]) -> String {
    String::from_utf8_lossy(cmdline)
        .replace('\0', " ")
        .trim()
        .to_owned()
}

/// What a postmaster child is, by its process title.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    /// `pg_argus launcher`.
    Launcher,
    /// `pg_argus collector`.
    Collector,
    /// Another pg_argus process: the exporters.
    Exporter,
    /// Not a pg_argus process.
    Other,
}

impl Kind {
    /// The kind of a process whose title is `title`.
    pub fn of(title: &str) -> Self {
        if title.contains("pg_argus launcher") {
            Self::Launcher
        } else if title.contains("pg_argus collector") {
            Self::Collector
        } else if title.contains("pg_argus") {
            Self::Exporter
        } else {
            Self::Other
        }
    }

    /// Whether this is a pg_argus process.
    pub fn is_argus(self) -> bool {
        self != Self::Other
    }
}

/// Which postmaster children a measurement follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selector {
    /// The pg_argus processes.
    PgArgus,
    /// Every child: the positive controls are client backends.
    All,
}

impl Selector {
    /// Whether a process of `kind` is followed.
    pub fn follows(self, kind: Kind) -> bool {
        match self {
            Self::PgArgus => kind.is_argus(),
            Self::All => true,
        }
    }
}

/// The OID of the database directory `base/<oid>/` under `base` that `link`,
/// the target of a link in `/proc/<pid>/fd`, names.
pub fn database_oid(link: &Path, base: &Path) -> Option<u32> {
    match link.strip_prefix(base).ok()?.components().next()? {
        Component::Normal(name) => name.to_str()?.parse().ok(),
        _ => None,
    }
}

/// Start time `starttime` (clock ticks since boot, `ticks_per_second` of
/// them a second) on `CLOCK_MONOTONIC`, for `boot_minus_mono_ns`, the
/// difference of `CLOCK_BOOTTIME` and `CLOCK_MONOTONIC` (the time the
/// machine was suspended).
pub fn start_on_mono(
    starttime: u64,
    ticks_per_second: u64,
    boot_minus_mono_ns: i64,
) -> Option<Mono> {
    let boot_ns = u128::from(starttime)
        .checked_mul(1_000_000_000)?
        .checked_div(u128::from(ticks_per_second))?;
    let mono_ns = i128::try_from(boot_ns)
        .ok()?
        .checked_sub(i128::from(boot_minus_mono_ns))?;
    u64::try_from(mono_ns).ok().map(Mono::from_nanos)
}

/// `CLOCK_BOOTTIME` minus `CLOCK_MONOTONIC`, in nanoseconds: the boottime
/// read between two monotonic reads, against their midpoint.
#[cfg(target_os = "linux")]
pub fn boot_minus_mono_ns() -> Option<i64> {
    use rustix::time::{ClockId, clock_gettime};
    let ns = |id| {
        let ts = clock_gettime(id);
        i128::from(ts.tv_sec)
            .checked_mul(1_000_000_000)?
            .checked_add(i128::from(ts.tv_nsec))
    };
    let before = ns(ClockId::Monotonic)?;
    let boot = ns(ClockId::Boottime)?;
    let after = ns(ClockId::Monotonic)?;
    let mid = before.checked_add(after)?.checked_div(2)?;
    i64::try_from(boot.checked_sub(mid)?).ok()
}

/// `CLOCK_BOOTTIME` exists on Linux only, where the harness runs.
#[cfg(not(target_os = "linux"))]
pub fn boot_minus_mono_ns() -> Option<i64> {
    None
}

/// `sysconf(_SC_CLK_TCK)`: the clock ticks of `/proc/<pid>/stat` per second.
pub fn ticks_per_second() -> u64 {
    rustix::param::clock_ticks_per_second()
}

/// Reads the whole of `file` from its start with `pread`, into `buf`, so
/// that a `/proc` file kept open gives its current content each time.
pub fn read_from_start<'a>(file: &File, buf: &'a mut Vec<u8>) -> io::Result<&'a str> {
    buf.clear();
    let mut chunk = [0_u8; 4096];
    loop {
        let offset = u64::try_from(buf.len()).unwrap_or(u64::MAX);
        let read = file.read_at(&mut chunk, offset)?;
        match chunk.get(..read) {
            Some(bytes) if !bytes.is_empty() => buf.extend_from_slice(bytes),
            _ => break,
        }
    }
    std::str::from_utf8(buf).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

/// The children file of `pid`'s main thread.
pub fn open_children(pid: u32) -> io::Result<File> {
    File::open(format!("/proc/{pid}/task/{pid}/children"))
}

/// The process title of `pid`.
pub fn read_title(pid: u32) -> io::Result<String> {
    fs::read(format!("/proc/{pid}/cmdline")).map(|bytes| title(&bytes))
}

/// The state of `pid`, field 3 of `/proc/<pid>/stat`: `R`, `S`, `T` (stopped),
/// `t` (stopped by its tracer), `Z` (zombie) and the others of proc(5).
pub fn read_state(pid: u32) -> io::Result<char> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    parse_state(&text).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("/proc/{pid}/stat: {text:?}"),
        )
    })
}

/// Whether a task in `state` runs: it is neither a zombie (`Z`) nor dead
/// (`X`, while its parent reaps it).
pub fn runs(state: char) -> bool {
    !matches!(state, 'Z' | 'X')
}

/// Field 3 of `/proc/<pid>/stat`, after the command name in parentheses.
pub fn parse_state(text: &str) -> Option<char> {
    let after = text.rfind(')')?.checked_add(1)?;
    text.get(after..)?.split_whitespace().next()?.chars().next()
}

/// `/proc/<pid>/stat` of `pid`.
pub fn read_stat(pid: u32) -> io::Result<Stat> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    parse_stat(&text).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("/proc/{pid}/stat: {text:?}"),
        )
    })
}

/// The database whose `base/<oid>/` (under `base`) `pid` has a file open in,
/// from the links of `/proc/<pid>/fd`.
pub fn open_database(pid: u32, base: &Path) -> Option<u32> {
    fs::read_dir(format!("/proc/{pid}/fd"))
        .ok()?
        .flatten()
        .filter_map(|fd| fs::read_link(fd.path()).ok())
        .find_map(|link| database_oid(&link, base))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a test reports a failure by panicking")]

    use super::*;

    #[test]
    fn stat_parse() {
        // A command name with a space and a parenthesis, as a title can be.
        let text = "4242 (postgres: a) b) S 17 4242 4242 0 -1 4194624 300 0 0 0 \
                    5 7 123 45 20 0 1 0 98765 300000000 2000 18446744073709551615 \
                    1 1 0 0 0 0 0 0 0 0 0 0 17 2 0 0 0 0 0\n";
        assert_eq!(
            parse_stat(text),
            Some(Stat {
                ppid: 17,
                cutime: 123,
                cstime: 45,
                starttime: 98765,
            })
        );
        assert_eq!(parse_stat("1 (x) S"), None);
        assert_eq!(parse_state(text), Some('S'));
        assert_eq!(parse_state("7 (sh) t 1"), Some('t'));
        assert_eq!(parse_state("7 (sh)"), None);
    }

    #[test]
    fn a_zombie_or_a_dead_task_does_not_run() {
        // `X` shows while the parent reaps a zombie (proc(5)).
        for state in ['R', 'S', 'D', 'T', 't', 'I'] {
            assert!(runs(state), "{state}");
        }
        for state in ['Z', 'X'] {
            assert!(!runs(state), "{state}");
        }
    }

    #[test]
    fn schedstat_parse() {
        assert_eq!(parse_schedstat("1234567 89 3\n"), Some(1_234_567));
        assert_eq!(parse_schedstat(""), None);
        assert_eq!(parse_children("12 13 2048 \n"), Some(vec![12, 13, 2048]));
        assert_eq!(parse_children(""), Some(vec![]));
        assert_eq!(parse_children("12 x"), None);
    }

    #[test]
    fn kinds() {
        let title = title(b"postgres: pg_argus collector \0\0");
        assert_eq!(title, "postgres: pg_argus collector");
        assert_eq!(Kind::of(&title), Kind::Collector);
        assert_eq!(Kind::of("postgres: pg_argus launcher"), Kind::Launcher);
        assert_eq!(
            Kind::of("postgres: pg_argus metrics exporter"),
            Kind::Exporter
        );
        assert_eq!(
            Kind::of("postgres: postgres stress_1 127.0.0.1(4000) idle"),
            Kind::Other
        );
        assert!(Selector::PgArgus.follows(Kind::Exporter));
        assert!(!Selector::PgArgus.follows(Kind::Other));
        assert!(Selector::All.follows(Kind::Other));
    }

    #[test]
    fn fd_database() {
        let base = Path::new("/data/pg/base");
        assert_eq!(
            database_oid(Path::new("/data/pg/base/16384/1259"), base),
            Some(16_384)
        );
        assert_eq!(
            database_oid(Path::new("/data/pg/base/16384"), base),
            Some(16_384)
        );
        assert_eq!(database_oid(Path::new("/data/pg/global/1262"), base), None);
        assert_eq!(
            database_oid(Path::new("/data/pg/base/pgsql_tmp/x"), base),
            None
        );
        assert_eq!(database_oid(Path::new("socket:[123]"), base), None);
    }

    #[test]
    fn start_offset() {
        // 100 ticks a second: tick 12345 is 123.45 s after boot; with 2 s
        // suspended, 121.45 s on the monotonic clock.
        assert_eq!(
            start_on_mono(12_345, 100, 2_000_000_000),
            Some(Mono::from_nanos(121_450_000_000))
        );
        assert_eq!(
            start_on_mono(12_345, 100, 0),
            Some(Mono::from_nanos(123_450_000_000))
        );
        // Before the origin of the monotonic clock: none.
        assert_eq!(start_on_mono(1, 100, 2_000_000_000), None);
        assert_eq!(start_on_mono(1, 0, 0), None);
    }
}
