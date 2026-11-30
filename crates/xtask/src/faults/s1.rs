//! S1 from the postmaster log (design section 13.2): no "terminating any
//! other active server processes" line, no "terminated by signal" line, and
//! no exit code other than 0 or 1 for a pg_argus process. A line that the
//! fault itself causes is expected: the SIGKILL that the harness sends a
//! pg_argus process, and the one crash restart that follows it. The
//! postmaster logs an exit with code 0 at `DEBUG1` only (`CleanupBackend` of
//! `postmaster.c`), so the lines are those of exits with another code.

/// What a fault causes on purpose.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Expected {
    /// PIDs that the harness sent SIGKILL.
    pub killed: Vec<u32>,
    /// Crash restarts that those kills cause: one each.
    pub crash_restarts: usize,
}

/// The postmaster's name of a pg_argus background worker in its log lines.
const ARGUS_WORKER: &str = "background worker \"pg_argus ";

/// The PID of a `... (PID n) ...` line.
fn pid(line: &str) -> Option<u32> {
    let (_, rest) = line.split_once("(PID ")?;
    let (digits, _) = rest.split_once(')')?;
    digits.parse().ok()
}

/// The exit code of a `... exited with exit code n` line.
fn exit_code(line: &str) -> Option<i64> {
    let (_, rest) = line.split_once("exited with exit code ")?;
    rest.split_whitespace().next()?.parse().ok()
}

/// The lines of `log` that break S1, beyond what `expected` allows.
pub fn scan(log: &str, expected: &Expected) -> Vec<String> {
    let mut restarts = 0_usize;
    let mut found = Vec::new();
    for line in log.lines() {
        let bad = if line.contains("terminating any other active server processes") {
            restarts = restarts.saturating_add(1);
            restarts > expected.crash_restarts
        } else if line.contains(" was terminated by signal ") {
            !pid(line).is_some_and(|pid| expected.killed.contains(&pid))
        } else if line.contains(" was terminated by exception ")
            || line.contains(" exited with unrecognized status ")
        {
            true
        } else if line.contains(ARGUS_WORKER) {
            exit_code(line).is_some_and(|code| code != 0 && code != 1)
        } else {
            false
        };
        if bad {
            found.push(line.to_owned());
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLEAN: &str = "\
2026-11-30 01:40:48.123 UTC postmaster [100] LOG:  database system is ready to accept connections
2026-11-30 01:40:49.000 UTC postmaster [100] LOG:  background worker \"pg_argus launcher\" (PID 201) exited with exit code 1
2026-11-30 01:40:49.100 UTC postmaster [100] LOG:  background worker \"pg_argus collector\" (PID 202) exited with exit code 1
2026-11-30 01:40:49.200 UTC postmaster [100] LOG:  client backend (PID 203) exited with exit code 2
";

    #[test]
    fn s1_log_scan() {
        assert!(scan(CLEAN, &Expected::default()).is_empty());
        let crash = "\
2026-11-30 01:41:00.000 UTC postmaster [100] LOG:  background worker \"pg_argus collector\" (PID 301) was terminated by signal 9: Killed
2026-11-30 01:41:00.001 UTC postmaster [100] LOG:  terminating any other active server processes
2026-11-30 01:41:00.500 UTC postmaster [100] LOG:  all server processes terminated; reinitializing
";
        // Not caused by the harness: both lines break S1.
        assert_eq!(scan(crash, &Expected::default()).len(), 2);
        // The harness's own kill and its restart are expected.
        let own = Expected {
            killed: vec![301],
            crash_restarts: 1,
        };
        assert!(scan(crash, &own).is_empty());
        // A second restart, or a signal to another PID, is not.
        let twice = format!("{crash}{crash}");
        assert_eq!(scan(&twice, &own).len(), 1);
        let other = Expected {
            killed: vec![302],
            crash_restarts: 1,
        };
        assert_eq!(scan(crash, &other).len(), 1);
        // A pg_argus exit code other than 0 or 1; another process's is not
        // S1's.
        let code = "x LOG:  background worker \"pg_argus metrics exporter\" (PID 5) exited with exit code 2\n\
                    x LOG:  background worker \"parallel worker\" (PID 6) exited with exit code 2\n\
                    x LOG:  server process (PID 7) was terminated by exception 0xC0000005\n\
                    x LOG:  background worker \"pg_argus launcher\" (PID 8) exited with unrecognized status 77\n";
        assert_eq!(
            scan(code, &Expected::default()),
            [
                "x LOG:  background worker \"pg_argus metrics exporter\" (PID 5) exited with exit code 2",
                "x LOG:  server process (PID 7) was terminated by exception 0xC0000005",
                "x LOG:  background worker \"pg_argus launcher\" (PID 8) exited with unrecognized status 77",
            ]
        );
    }
}
