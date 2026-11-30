//! The name server fault (section 13.5): the name server dead, answering
//! only after 10 s, and the first of two dead. It runs only inside a
//! container ([`super::plan`] skips it elsewhere), where the harness
//! replaces `/etc/resolv.conf` with its own, which names only the name
//! servers that it runs on [`FIRST`] and [`SECOND`] ([`super::nameserver`]),
//! and puts the original back when the fault ends, however it ends. A copy
//! of the original stays in [`backup_path`] while the fault runs, so that a
//! run that could not put it back (a SIGKILL) leaves it for the next run,
//! which puts it back first ([`restore_left`]).
//!
//! Each case has its own fault window and recovery. Before it, both servers
//! answer, `/etc/resolv.conf` names the servers of the case, and the
//! endpoint's host name of the case resolves through `getent ahosts`, with
//! the `RES_OPTIONS` that pg_argus gives its lookups (section 9.1). At the
//! start of the window the servers take the case's behaviour and
//! `pg_argus.otlp_endpoint` names the receiver by that host name, set with
//! `ALTER SYSTEM` and a reload. Each case has a host name of its own, so
//! pg_argus has no address of it from an earlier case. At the end of the
//! window both servers answer again; after the recovery the endpoint is the
//! receiver's address again.
//!
//! Pass conditions, for each case: the first server read a query during the
//! window, so the fault reached pg_argus; as for a hung endpoint, memory
//! stays under its limit (S5, shared) and metrics resume within two export
//! intervals after the window; no `getent` process that started before the
//! end of the window is left after the recovery. With one server alive,
//! exports continue during the window: no export tick without an accepted
//! export, and delivery holds over the window and the recovery.

use std::fs;
use std::io::{self, Write as _};
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use argus_core::clock::Mono;

use super::driver::{self, Context};
use super::nameserver::{Mode, NameServer};
use super::{Condition, Name, s1};
use crate::env::server::Server;
use crate::measure::MeasureError;
use crate::measure::procfs;
use crate::stress::StressError;

/// The first name server.
pub const FIRST: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 53);

/// The second name server.
pub const SECOND: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 54);

/// The DNS port.
const PORT: u16 = 53;

/// How late the slow name server answers.
pub const LATE: Duration = Duration::from_secs(10);

/// The resolver configuration that the fault replaces.
pub const RESOLV_CONF: &str = "/etc/resolv.conf";

/// The first line of the resolver configuration of the fault.
const MARK: &str = "# The name server fault of the stress harness.";

/// Where the fault keeps the original resolver configuration while it
/// runs.
pub fn backup_path() -> PathBuf {
    std::env::temp_dir().join("pg_argus-stress-resolv.conf")
}

/// The `RES_OPTIONS` that pg_argus gives a lookup when the server's
/// environment has none (section 9.1).
pub const RES_OPTIONS: &str = "timeout:1 attempts:2";

/// `getent`, where pg_argus looks for it (section 9.1).
const GETENT: [&str; 2] = ["/usr/bin/getent", "/bin/getent"];

/// Exports continue when no two accepted exports are further apart than
/// this many export intervals, in halves: one and a half, so that a missed
/// tick shows.
const GAP_HALVES: u32 = 3;

fn measure_err(err: impl std::fmt::Display) -> StressError {
    StressError::Measure(MeasureError(err.to_string()))
}

/// One case of the fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Case {
    /// Its name in the conditions.
    pub label: &'static str,
    /// The endpoint's host name during the case.
    pub host: &'static str,
    /// How the first server behaves during the window.
    pub first: Mode,
    /// How the second behaves, when `/etc/resolv.conf` names it.
    pub second: Option<Mode>,
}

impl Case {
    /// Whether a server stays alive during the window, so that exports
    /// continue and delivery is not cut.
    pub fn one_alive(self) -> bool {
        self.second == Some(Mode::Answer)
    }

    /// The `/etc/resolv.conf` of the case.
    pub fn resolv_conf(self) -> String {
        let mut text = format!("{MARK}\nnameserver {FIRST}\n");
        if self.second.is_some() {
            text.push_str(&format!("nameserver {SECOND}\n"));
        }
        text
    }
}

/// The cases, in order.
pub fn cases() -> [Case; 3] {
    [
        Case {
            label: "dead",
            host: "dead.receiver.stress.test",
            first: Mode::Silent,
            second: None,
        },
        Case {
            label: "answering after 10 s",
            host: "late.receiver.stress.test",
            first: Mode::Delay(LATE),
            second: None,
        },
        Case {
            label: "first of two dead",
            host: "second.receiver.stress.test",
            first: Mode::Silent,
            second: Some(Mode::Answer),
        },
    ]
}

/// The directory of `case` under the fault's `dir`: the first label of its
/// host name.
pub fn case_dir(dir: &Path, case: Case) -> PathBuf {
    dir.join(case.host.split('.').next().unwrap_or(case.label))
}

/// `/etc/resolv.conf` replaced by the fault, put back when dropped.
#[derive(Debug)]
pub struct ResolvConf {
    path: PathBuf,
    original: Vec<u8>,
    backup: PathBuf,
}

/// Writes `bytes` over `path` in place, as root through `sudo -n` when the
/// harness's user cannot: Docker mounts `/etc/resolv.conf`, so it cannot be
/// replaced by a rename.
fn overwrite(path: &Path, bytes: &[u8]) -> Result<(), String> {
    match fs::write(path, bytes) {
        Ok(()) => return Ok(()),
        Err(err) if err.kind() != io::ErrorKind::PermissionDenied => {
            return Err(format!("{}: {err}", path.display()));
        }
        Err(_) => {}
    }
    let mut command = Command::new("sudo");
    command
        .args(["-n", "tee"])
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|err| format!("{command:?}: {err}"))?;
    let written = child
        .stdin
        .take()
        .ok_or_else(|| "no standard input".to_owned())
        .and_then(|mut stdin| stdin.write_all(bytes).map_err(|err| err.to_string()));
    let output = child
        .wait_with_output()
        .map_err(|err| format!("{command:?}: {err}"))?;
    written.map_err(|err| format!("{command:?}: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "{command:?}: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

impl ResolvConf {
    /// Takes `path` over, with a copy of it in `backup`.
    pub fn take(path: &Path, backup: &Path) -> Result<Self, String> {
        let original = fs::read(path).map_err(|err| format!("{}: {err}", path.display()))?;
        if original.starts_with(MARK.as_bytes()) {
            return Err(format!(
                "{}: already the fault's, from an earlier run",
                path.display()
            ));
        }
        fs::write(backup, &original).map_err(|err| format!("{}: {err}", backup.display()))?;
        Ok(Self {
            path: path.to_owned(),
            original,
            backup: backup.to_owned(),
        })
    }

    /// Replaces its content with `text`.
    pub fn write(&self, text: &str) -> Result<(), String> {
        overwrite(&self.path, text.as_bytes())
    }
}

impl Drop for ResolvConf {
    fn drop(&mut self) {
        match overwrite(&self.path, &self.original) {
            // Best effort: a copy left behind is removed by the next run.
            Ok(()) => drop(fs::remove_file(&self.backup)),
            Err(err) => eprintln!(
                "dns: {} not restored: {err}; the original is in {}",
                self.path.display(),
                self.backup.display()
            ),
        }
    }
}

/// Puts `path` back from `backup` when an earlier run left it replaced by
/// the fault's configuration, and removes `backup`; whether it put it back.
/// A replaced file without a copy is an error: the fault would take the
/// replacement for the original.
pub fn restore_left(path: &Path, backup: &Path) -> Result<bool, String> {
    let shown = |p: &Path, err: io::Error| format!("{}: {err}", p.display());
    let ours = match fs::read(path) {
        Ok(current) => current.starts_with(MARK.as_bytes()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(err) => return Err(shown(path, err)),
    };
    let original = match fs::read(backup) {
        Ok(original) => original,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return if ours {
                Err(format!(
                    "{}: replaced by the name server fault of an earlier run, and {} has no copy of the original",
                    path.display(),
                    backup.display()
                ))
            } else {
                Ok(false)
            };
        }
        Err(err) => return Err(shown(backup, err)),
    };
    if ours {
        overwrite(path, &original)?;
    }
    fs::remove_file(backup).map_err(|err| shown(backup, err))?;
    Ok(ours)
}

/// `getent ahosts host` with pg_argus's `RES_OPTIONS`: its output.
fn lookup(host: &str) -> Result<String, String> {
    let getent = GETENT
        .into_iter()
        .find(|path| Path::new(path).exists())
        .ok_or_else(|| format!("no getent at {GETENT:?}"))?;
    let mut command = Command::new(getent);
    command
        .args(["ahosts", host])
        .env("RES_OPTIONS", RES_OPTIONS)
        .stdin(Stdio::null());
    let output = command
        .output()
        .map_err(|err| format!("{command:?}: {err}"))?;
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    if output.status.success() {
        Ok(text)
    } else {
        Err(format!("{command:?}: {}: {text:?}", output.status))
    }
}

/// Whether the output of `getent ahosts` has 127.0.0.1.
pub fn resolves(output: &str) -> bool {
    output
        .lines()
        .any(|line| line.split_whitespace().next() == Some("127.0.0.1"))
}

/// The receiver's URL `base`, `http://<address>:<port>`, with `host` for
/// the address.
pub fn endpoint_url(base: &str, host: &str) -> Option<String> {
    let (_, port) = base.strip_prefix("http://")?.rsplit_once(':')?;
    port.parse::<u16>().ok()?;
    Some(format!("http://{host}:{port}"))
}

/// Sets `pg_argus.otlp_endpoint` to `url` with `ALTER SYSTEM`, or resets
/// it to the configuration file's with none, and reloads.
fn set_endpoint(server: &Server, url: Option<&str>) -> Result<(), String> {
    let alter = match url {
        Some(url) => format!(
            "ALTER SYSTEM SET pg_argus.otlp_endpoint = '{}'",
            url.replace('\'', "''")
        ),
        None => "ALTER SYSTEM RESET pg_argus.otlp_endpoint".to_owned(),
    };
    server
        .psql(
            "postgres",
            &[alter.as_str(), "SELECT pg_catalog.pg_reload_conf()"],
        )
        .map(drop)
}

/// Puts the endpoint of the configuration file back when dropped.
struct EndpointReset<'a>(&'a Server);

impl Drop for EndpointReset<'_> {
    fn drop(&mut self) {
        if let Err(err) = set_endpoint(self.0, None) {
            eprintln!("dns: pg_argus.otlp_endpoint not reset: {err}");
        }
    }
}

/// The `getent` processes: PID and start on `CLOCK_MONOTONIC`, when known.
fn getents() -> Vec<(u32, Option<Mono>)> {
    let offset = procfs::boot_minus_mono_ns();
    let per_second = procfs::ticks_per_second();
    let Ok(dir) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    dir.flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| {
            fs::read_to_string(format!("/proc/{pid}/comm"))
                .is_ok_and(|comm| comm.trim_end() == "getent")
        })
        .map(|pid| {
            let start = procfs::read_stat(pid)
                .ok()
                .and_then(|stat| procfs::start_on_mono(stat.starttime, per_second, offset?));
            (pid, start)
        })
        .collect()
}

/// The `getent` processes of `found` that started before `end`, or whose
/// start is unknown.
pub fn left_before(found: &[(u32, Option<Mono>)], end: Mono) -> Vec<u32> {
    found
        .iter()
        .filter(|(_, start)| start.is_none_or(|start| start <= end))
        .map(|(pid, _)| *pid)
        .collect()
}

/// Whether exports continued over the window from `start_ns` to `end_ns`
/// on the wall clock, given the `times` of the accepted exports and the
/// export `interval`: an accepted export before the window, one in it and
/// one after it, and no two consecutive ones further apart than
/// [`GAP_HALVES`] half intervals.
pub fn continued(times: &[u64], start_ns: u64, end_ns: u64, interval: Duration) -> Condition {
    let mut times: Vec<u64> = times.to_vec();
    times.sort_unstable();
    times.dedup();
    let bound = interval
        .saturating_mul(GAP_HALVES)
        .checked_div(2)
        .unwrap_or_default();
    let before = times.iter().rev().find(|t| **t < start_ns).copied();
    let after = times.iter().find(|t| **t > end_ns).copied();
    let inside: Vec<u64> = times
        .iter()
        .copied()
        .filter(|t| (start_ns..=end_ns).contains(t))
        .collect();
    let span: Vec<u64> = before
        .into_iter()
        .chain(inside.iter().copied())
        .chain(after)
        .collect();
    let longest = span
        .windows(2)
        .filter_map(|pair| Some(pair.get(1)?.saturating_sub(*pair.first()?)))
        .max()
        .map(Duration::from_nanos);
    Condition::new(
        format!(
            "with one name server alive exports continue: an accepted export in the window, none more than {:.0} s after the previous one",
            bound.as_secs_f64()
        ),
        format!(
            "{} accepted exports in the window, one before it {}, one after it {}, longest gap {}",
            inside.len(),
            before.is_some(),
            after.is_some(),
            longest.map_or_else(
                || "none".to_owned(),
                |d| format!("{:.1} s", d.as_secs_f64())
            )
        ),
        before.is_some()
            && after.is_some()
            && !inside.is_empty()
            && longest.is_some_and(|gap| gap <= bound),
    )
}

/// The resume condition: an accepted answer within two export intervals of
/// the end of the window, `resumed` after it.
pub fn resumed(resumed: Option<Duration>, interval: Duration) -> Condition {
    let bound = interval.saturating_mul(2);
    Condition::new(
        format!(
            "metrics resume within two export intervals ({} s) after the fault",
            bound.as_secs()
        ),
        resumed.map_or_else(
            || "no accepted answer".to_owned(),
            |d| format!("first accepted answer after {:.1} s", d.as_secs_f64()),
        ),
        resumed.is_some_and(|d| d <= bound),
    )
}

/// What the injector of a case did.
#[derive(Clone, Debug)]
struct Injected {
    /// Queries that the first server read during the window.
    queries: u64,
    /// Whether the endpoint was set.
    switched: Result<(), String>,
}

/// The servers of the fault.
struct Servers {
    first: NameServer,
    second: NameServer,
}

impl Servers {
    fn answer(&self) {
        self.first.set_mode(Mode::Answer);
        self.second.set_mode(Mode::Answer);
    }
}

/// Runs `case`, with the endpoint `base` of the configuration file.
fn one_case(
    ctx: &Context<'_>,
    case: Case,
    resolv: &ResolvConf,
    servers: &Servers,
    base: &str,
) -> Result<Vec<Condition>, StressError> {
    servers.answer();
    resolv.write(&case.resolv_conf()).map_err(measure_err)?;
    let found = lookup(case.host).map_err(measure_err)?;
    if !resolves(&found) {
        return Err(measure_err(format!(
            "getent ahosts {}: no 127.0.0.1 in {found:?}",
            case.host
        )));
    }
    println!(
        "dns: case {}: {} resolves through getent ahosts",
        case.label, case.host
    );
    let url = endpoint_url(base, case.host)
        .ok_or_else(|| measure_err(format!("the endpoint {base:?} is not http://ip:port")))?;
    let server = ctx.env.server();
    let _reset = EndpointReset(server);
    let dir = case_dir(&ctx.fault_dir(Name::Dns), case);
    let observed = driver::observe_in(ctx, Name::Dns, &dir, |env, deadline| {
        let before = servers.first.queries();
        servers.first.set_mode(case.first);
        if let Some(mode) = case.second {
            servers.second.set_mode(mode);
        }
        let switched = set_endpoint(env.server(), Some(&url));
        crate::interrupt::sleep_until(deadline);
        let queries = servers.first.queries().saturating_sub(before);
        servers.answer();
        Injected { queries, switched }
    })?;
    let left = left_before(&getents(), observed.end.mono);
    let interval = ctx.interval();
    let mut all = vec![Condition::new(
        format!(
            "injected: the first name server ({FIRST}) read a query of pg_argus during the window"
        ),
        format!(
            "endpoint {url}: {}; {} queries",
            observed
                .injected
                .switched
                .as_ref()
                .map_or_else(|err| format!("not set: {err}"), |()| "set".to_owned()),
            observed.injected.queries
        ),
        observed.injected.switched.is_ok() && observed.injected.queries > 0,
    )];
    all.push(resumed(
        ctx.env.with_history(|h| h.accepted_after(observed.end.at)),
        interval,
    ));
    if case.one_alive() {
        let times: Vec<u64> = ctx.env.with_history(|h| {
            h.answers()
                .iter()
                .filter(|a| a.accepted())
                .filter_map(|a| a.time_ns)
                .collect()
        });
        all.push(continued(
            &times,
            observed.start.wall_ns,
            observed.end.wall_ns,
            interval,
        ));
    }
    all.push(Condition::new(
        "no getent process that started before the end of the fault is left after the recovery",
        format!("{} left {left:?}", left.len()),
        left.is_empty(),
    ));
    all.extend(driver::common_of_cutting(
        ctx,
        Name::Dns,
        &observed,
        &s1::Expected::default(),
        !case.one_alive(),
    )?);
    for condition in &mut all {
        condition.what = format!("case {}: {}", case.label, condition.what);
    }
    Ok(all)
}

/// Runs the fault.
pub fn run(ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    let ctx: &Context<'_> = ctx;
    let dir = ctx.fault_dir(Name::Dns);
    fs::create_dir_all(&dir).map_err(|err| measure_err(format!("{}: {err}", dir.display())))?;
    let resolv = ResolvConf::take(Path::new(RESOLV_CONF), &backup_path()).map_err(measure_err)?;
    let start = |ip: Ipv4Addr| {
        NameServer::start(IpAddr::V4(ip), PORT, Mode::Answer)
            .map_err(|err| measure_err(format!("a name server on {ip}:{PORT}: {err}")))
    };
    let servers = Servers {
        first: start(FIRST)?,
        second: start(SECOND)?,
    };
    let base = ctx.env.settings().otlp_endpoint.clone();
    let mut all = Vec::new();
    for case in cases() {
        println!("dns: case {}", case.label);
        all.extend(one_case(ctx, case, &resolv, &servers, &base)?);
    }
    Ok(all)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "a test reports a failure by panicking; its figures are small"
    )]

    use super::*;

    const S: u64 = 1_000_000_000;

    #[test]
    fn dns_cases() {
        let [dead, late, second] = cases();
        assert_eq!(
            dead.resolv_conf()
                .lines()
                .filter(|l| l.starts_with("nameserver"))
                .count(),
            1
        );
        assert!(
            second
                .resolv_conf()
                .ends_with("nameserver 127.0.0.53\nnameserver 127.0.0.54\n")
        );
        assert!(!dead.one_alive() && !late.one_alive() && second.one_alive());
        assert_eq!(late.first, Mode::Delay(Duration::from_secs(10)));
        // Every host name is served, and each case has its own.
        for case in cases() {
            assert!(super::super::nameserver::serves(case.host), "{case:?}");
        }
        assert_ne!(dead.host, late.host);
        assert_ne!(late.host, second.host);
        // Each case has its own directory, so that its loads count only
        // their own logs.
        let fault = Path::new("/faults/dns");
        let dirs: Vec<PathBuf> = cases().iter().map(|c| case_dir(fault, *c)).collect();
        assert_eq!(dirs[0], fault.join("dead"));
        assert!(
            dirs[0] != dirs[1] && dirs[1] != dirs[2] && dirs[0] != dirs[2],
            "{dirs:?}"
        );
        assert_eq!(
            endpoint_url("http://127.0.0.1:41234", dead.host).as_deref(),
            Some("http://dead.receiver.stress.test:41234")
        );
        assert_eq!(endpoint_url("https://127.0.0.1:41234", dead.host), None);
        assert!(resolves(
            "127.0.0.1       STREAM dead.receiver.stress.test\n127.0.0.1       DGRAM\n"
        ));
        assert!(!resolves("127.0.0.10      STREAM x\n"));
        // A getent from before the end is left; one started after is not;
        // one whose start is unknown counts.
        let end = Mono::from_nanos(100 * S);
        let found = [
            (1, Some(Mono::from_nanos(99 * S))),
            (2, Some(Mono::from_nanos(101 * S))),
            (3, None),
        ];
        assert_eq!(left_before(&found, end), [1, 3]);
    }

    #[test]
    fn restores_what_a_run_left() {
        let dir = std::env::temp_dir().join(format!("xtask-resolv-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (path, backup) = (dir.join("resolv.conf"), dir.join("resolv.conf.orig"));
        let original = "nameserver 10.0.0.2\n";
        // A run that ended without putting the file back.
        fs::write(&path, cases()[0].resolv_conf()).unwrap();
        fs::write(&backup, original).unwrap();
        assert_eq!(restore_left(&path, &backup), Ok(true));
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        assert!(!backup.exists());
        // Nothing left: no change.
        assert_eq!(restore_left(&path, &backup), Ok(false));
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        // A stale copy beside the original is removed.
        fs::write(&backup, "nameserver 10.0.0.9\n").unwrap();
        assert_eq!(restore_left(&path, &backup), Ok(false));
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        assert!(!backup.exists());
        // Replaced without a copy: an error, and the fault refuses it.
        fs::write(&path, cases()[2].resolv_conf()).unwrap();
        assert!(restore_left(&path, &backup).is_err());
        assert!(ResolvConf::take(&path, &backup).is_err());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn exports_continue() {
        let interval = Duration::from_secs(30);
        // Window 100 s to 160 s; exports every 30 s from 90 s.
        let every = [90 * S, 120 * S, 150 * S, 180 * S];
        assert!(continued(&every, 100 * S, 160 * S, interval).pass);
        // The export of 150 s missed: 60 s between two.
        let missed = [90 * S, 120 * S, 180 * S];
        let condition = continued(&missed, 100 * S, 160 * S, interval);
        assert!(!condition.pass, "{condition:?}");
        assert!(
            condition.measured.contains("longest gap 60.0 s"),
            "{condition:?}"
        );
        // 45 s is the bound.
        assert!(continued(&[90 * S, 135 * S, 180 * S], 100 * S, 160 * S, interval).pass);
        assert!(!continued(&[90 * S, 135 * S + 1, 180 * S], 100 * S, 160 * S, interval).pass);
        // None in the window, none after it.
        assert!(!continued(&[90 * S, 180 * S], 100 * S, 160 * S, interval).pass);
        assert!(!continued(&[90 * S, 120 * S, 150 * S], 100 * S, 160 * S, interval).pass);
        // Resume within two intervals.
        assert!(resumed(Some(Duration::from_secs(60)), interval).pass);
        assert!(!resumed(Some(Duration::from_millis(60_001)), interval).pass);
        assert!(!resumed(None, interval).pass);
    }
}
