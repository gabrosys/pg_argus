//! Tests of the server harness, with controls that make each check fail.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use harness::{
    MAJOR, Options, SIGHUP, SIGKILL, Server, State, any_runs_in, check_library, crash_lines,
    hidden_change, kill, library, wait_log, wait_until,
};

const SIGTERM: i32 = 15;
const SIGSTOP: i32 = 19;

/// What the code panicked with.
fn panic_of(code: impl FnOnce()) -> Option<String> {
    let payload = catch_unwind(AssertUnwindSafe(code)).err()?;
    let text = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied());
    Some(text.expect("a panic with a text").to_owned())
}

#[test]
fn each_crash_rule_finds_its_line() {
    for line in [
        "postmaster [1] LOG:  terminating any other active server processes",
        "postmaster [1] LOG:  client backend (PID 2) was terminated by signal 11: Segmentation fault",
        "postmaster [1] LOG:  background worker \"pg_argus launcher\" (PID 2) exited with exit code 2",
        "postmaster [1] LOG:  background worker \"pg_argus launcher\" (PID 2) exited with exit code 10",
        "postmaster [1] LOG:  all server processes terminated; reinitializing",
        "pg_argus launcher [2] PANIC:  pg_argus: out of memory",
    ] {
        assert_eq!(crash_lines(&format!("first\n{line}\nlast\n")), [line]);
    }
}

#[test]
fn a_normal_exit_is_no_crash() {
    for line in [
        "postmaster [1] LOG:  background worker \"pg_argus launcher\" (PID 2) exited with exit code 1",
        "postmaster [1] DEBUG:  background worker \"pg_argus launcher\" (PID 2) exited with exit code 0",
        "postmaster [1] LOG:  received fast shutdown request",
        "pg_argus launcher [2] FATAL:  terminating background worker \"pg_argus launcher\" due to administrator command",
    ] {
        assert!(crash_lines(line).is_empty(), "{line}");
    }
}

#[test]
fn a_clean_server_has_no_crash() {
    let mut server = Server::start(&Options::default());
    assert_eq!(server.psql("SELECT 1").as_deref(), Ok("1"));
    server.assert_no_crash_restart();
    let elapsed = server.stop("fast");
    assert!(elapsed > Duration::ZERO && elapsed < Duration::from_secs(60));
    assert!(!server.postmaster_alive());
    assert!(server.log().contains("received fast shutdown request"));
    server.assert_no_crash_restart();
}

#[test]
fn each_mode_stops_the_server() {
    for mode in ["smart", "immediate"] {
        let mut server = Server::start(&Options::default());
        server.stop(mode);
        assert!(!server.postmaster_alive());
        let request = format!("received {mode} shutdown request");
        assert!(server.log().contains(&request));
        server.assert_no_crash_restart();
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn an_aborted_worker_is_a_crash() {
    let mut server = Server::start(&Options::default());
    server.expect_crash();
    harness::start_worker(&server, "pg_argus_test_abort_main");
    wait_log(&server, "terminating any other active server processes");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    assert!(
        found.contains(r#"background worker "pg_argus_test_abort_main" (PID "#),
        "{found}"
    );
    assert!(found.contains("was terminated by signal 6"), "{found}");
    assert!(found.contains("terminating any other active"), "{found}");

    // The server goes on, with restart_after_crash, and the log still tells.
    wait_log(&server, "all server processes terminated; reinitializing");
    wait_until("the server is back", || server.psql("SELECT 1").is_ok());
    assert!(server.segments() >= 1);
    server.stop("fast");
    assert_eq!(server.segments(), 0);
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    assert!(found.contains("was terminated by signal 6"), "{found}");
}

#[cfg(feature = "test-hooks")]
#[test]
fn an_exit_code_above_1_is_a_crash() {
    let server = Server::start(&Options::default());
    server.expect_crash();
    harness::start_worker(&server, "pg_argus_test_exit_main");
    wait_log(&server, "terminating any other active server processes");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    let worker = r#"background worker "pg_argus_test_exit_main" (PID "#;
    assert!(found.contains(worker), "{found}");
    assert!(found.contains("exited with exit code 3"), "{found}");
}

#[test]
fn a_postmaster_that_ends_by_itself_is_a_failure() {
    let server = Server::start(&Options::default());
    server.assert_no_crash_restart();
    server.expect_crash();
    // Not through the harness, which would expect the end.
    kill(server.postmaster(), SIGTERM);
    wait_until("the postmaster ends", || !server.postmaster_alive());
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a failure");
    assert!(
        found.starts_with("the postmaster ended by itself"),
        "{found}"
    );
}

#[test]
fn the_log_has_errors() {
    let server = Server::start(&Options::default());
    let error = server.psql("SELECT 1/0").expect_err("an error");
    assert_eq!(error, "psql:<stdin>:1: ERROR:  division by zero");
    wait_log(&server, "ERROR:  division by zero");
    for (setting, value) in [
        ("log_min_messages", "warning"),
        ("restart_after_crash", "on"),
        ("fsync", "off"),
        ("listen_addresses", "127.0.0.1"),
        ("unix_socket_directories", ""),
        ("dynamic_shared_memory_type", "posix"),
    ] {
        let shown = server.psql(&format!("SHOW {setting}"));
        assert_eq!(shown.as_deref(), Ok(value), "{setting}");
    }
}

#[test]
fn fsync_is_on_for_a_test_of_crash_safety() {
    let server = Server::start(&Options {
        fsync: true,
        ..Options::default()
    });
    assert_eq!(server.psql("SHOW fsync").as_deref(), Ok("on"));
}

#[test]
fn psql_stops_at_the_first_error() {
    let server = Server::start(&Options::default());
    let two = server.psql("SELECT 1; SELECT 'a b';");
    assert_eq!(two.as_deref(), Ok("1\na b"));
    assert!(server.psql("SELECT 1/0; CREATE TABLE t ();").is_err());
    let absent = server.psql("SELECT to_regclass('t') IS NULL");
    assert_eq!(absent.as_deref(), Ok("t"));
}

#[test]
fn servers_run_side_by_side() {
    let start = || Server::start(&Options::default());
    let (one, two) = thread::scope(|scope| {
        let other = scope.spawn(start);
        (start(), other.join().unwrap())
    });
    for (server, name) in [(&one, "one"), (&two, "two")] {
        server
            .psql(&format!("CREATE TABLE t AS SELECT '{name}' AS name"))
            .unwrap();
    }
    assert_eq!(one.psql("SELECT name FROM t").as_deref(), Ok("one"));
    assert_eq!(two.psql("SELECT name FROM t").as_deref(), Ok("two"));
    assert_ne!(one.data(), two.data());
    drop(one);
    assert_eq!(two.psql("SELECT name FROM t").as_deref(), Ok("two"));
}

#[test]
fn a_standby_follows_and_is_promoted() {
    let recovery = "SELECT pg_is_in_recovery()";
    let primary = Server::start(&Options::default());
    let standby = primary.standby(&Options::default());
    assert_eq!(standby.psql(recovery).as_deref(), Ok("t"));
    let preload = standby.psql("SHOW shared_preload_libraries");
    assert_eq!(preload.as_deref(), Ok("pg_argus"));
    primary.psql("CREATE TABLE t AS SELECT 7 AS i").unwrap();
    wait_until("the standby has the row", || {
        standby.psql("SELECT i FROM t").as_deref() == Ok("7")
    });
    assert!(standby.psql("INSERT INTO t VALUES (8)").is_err());

    assert_eq!(standby.psql("SELECT pg_promote()").as_deref(), Ok("t"));
    assert_eq!(standby.psql(recovery).as_deref(), Ok("f"));
    standby.psql("INSERT INTO t VALUES (8)").unwrap();
    let rows = primary.psql("SELECT count(*) FROM t");
    assert_eq!(rows.as_deref(), Ok("1"));
    primary.assert_no_crash_restart();
    standby.assert_no_crash_restart();
}

#[test]
fn a_port_in_use_is_named() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let options = Options {
        port: Some(port),
        ..Options::default()
    };
    let error = panic_of(|| drop(Server::start(&options))).expect("no start");
    let expected = format!("port {port} on 127.0.0.1 is in use, the server did not start");
    assert!(error.starts_with(&expected), "{error}");
}

/// The ports of this test lie in the range that the kernel also gives out
/// (`ip_local_port_range`, 32768 to 60999 by default): a connection of another
/// test can take one between the probe and the start, so the pair is retried.
#[test]
fn a_chosen_port_is_used() {
    let mut ports = (56700..56900).filter(|port| TcpListener::bind(("127.0.0.1", *port)).is_ok());
    for _ in 0..5 {
        let port = ports.next().expect("a free port");
        let options = Options {
            port: Some(port),
            ..Options::default()
        };
        let mut started = None;
        let error = panic_of(|| started = Some(Server::start(&options)));
        if let Some(server) = started {
            assert_eq!(server.psql("SHOW port").unwrap(), port.to_string());
            return;
        }
        let error = error.expect("a start or a panic");
        let taken = format!("port {port} on 127.0.0.1 is in use");
        assert!(error.starts_with(&taken), "{error}");
    }
    panic!("five ports were taken between the probe and the start");
}

#[test]
fn a_server_that_does_not_start_shows_its_log() {
    let options = Options::conf(&["no_such_setting = 1"]);
    let error = panic_of(|| drop(Server::start(&options))).expect("no start");
    assert!(error.starts_with("the server did not start"), "{error}");
    let reason = "unrecognized configuration parameter \"no_such_setting\"";
    assert!(error.contains(reason), "{error}");
}

#[test]
fn a_process_is_found_by_its_title() {
    let mut server = Server::start(&Options::default());
    let name = "logical replication launcher";
    let query = format!("SELECT pid FROM pg_stat_activity WHERE backend_type = '{name}'");
    // It starts after the server is ready.
    let mut pid = String::new();
    wait_until("the launcher is in pg_stat_activity", || {
        pid = server.psql(&query).unwrap();
        !pid.is_empty()
    });
    assert_eq!(server.worker_pid(name), Some(pid.parse().unwrap()));
    assert_eq!(server.worker_pid("logical replication"), None);
    server.stop("fast");
    assert_eq!(server.worker_pid(name), None);
}

#[test]
fn append_refuses_a_line_that_hides_crashes() {
    let server = Server::start(&Options::default());
    let conf = server.data().join("postgresql.conf");
    let found = panic_of(|| harness::append(&conf, "work_mem = 5MB\nlogging_collector = on\n"));
    assert!(found.expect("a refusal").contains("hides crashes"));
    assert!(!fs::read_to_string(conf).unwrap().contains("work_mem = 5MB"));
}

#[test]
fn a_signal_reaches_the_postmaster() {
    let mut server = Server::start(&Options::default());
    harness::append(&server.data().join("postgresql.conf"), "work_mem = 5MB\n");
    server.kill_postmaster(SIGHUP);
    wait_until("the reload", || {
        server.psql("SHOW work_mem").as_deref() == Ok("5MB")
    });
}

/// Runs a query that has a segment, and looks at the counts meanwhile.
fn with_segment(server: &Server, other: &Server) {
    let (before, beside) = (server.segments(), other.segments());
    thread::scope(|scope| {
        let query = scope.spawn(|| {
            server.psql("SET debug_parallel_query = on; SELECT pg_sleep(3)::text IS NULL")
        });
        wait_until("a segment", || server.segments() > before);
        assert_eq!(other.segments(), beside);
        assert_eq!(query.join().unwrap().as_deref(), Ok("SET\nf"));
    });
    wait_until("the segment is gone", || server.segments() == before);
}

#[test]
fn segments_are_those_of_the_cluster() {
    let mut server = Server::start(&Options::default());
    let other = Server::start(&Options::default());
    assert!(server.segments() >= 1, "no control segment");
    with_segment(&server, &other);
    with_segment(&other, &server);
    server.stop("fast");
    assert_eq!(server.segments(), 0);
    assert!(other.segments() >= 1);
}

/// Removes what a test leaves on purpose, also when it fails: files in
/// /dev/shm and a System V segment.
#[derive(Default)]
struct Leftovers {
    files: Vec<PathBuf>,
    shmid: Option<String>,
}

impl Leftovers {
    /// Removes what is there, and says what could not be removed.
    fn remove(&self) -> Result<(), String> {
        let mut failed = Vec::new();
        for file in self.files.iter().filter(|file| file.exists()) {
            if let Err(error) = fs::remove_file(file) {
                failed.push(format!("{}: {error}", file.display()));
            }
        }
        if let Some(shmid) = self.shmid.as_deref().filter(|id| sysv_segment_exists(id)) {
            let status = Command::new("ipcrm").args(["-m", shmid]).status();
            if !status.as_ref().is_ok_and(|status| status.success()) {
                failed.push(format!("ipcrm -m {shmid}: {status:?}"));
            }
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(failed.join("; "))
        }
    }
}

impl Drop for Leftovers {
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

#[test]
fn a_segment_that_stays_is_counted() {
    let server = Server::start(&Options::default());
    let before = server.segments();
    let mut left = PathBuf::new();
    thread::scope(|scope| {
        let query = scope.spawn(|| {
            server.psql("SET debug_parallel_query = on; SELECT pg_sleep(3)::text IS NULL")
        });
        let named = server.known_segments();
        wait_until("a segment", || server.segments() > before);
        left = server
            .known_segments()
            .into_iter()
            .find(|path| !named.contains(path) && path.exists())
            .expect("a new segment");
        assert_eq!(query.join().unwrap().as_deref(), Ok("SET\nf"));
    });
    wait_until("the segment is gone", || server.segments() == before);
    // What a process that does not remove its segment leaves.
    let leftovers = Leftovers {
        files: vec![left.clone()],
        shmid: None,
    };
    fs::write(&left, "left").unwrap();
    assert_eq!(server.segments(), before + 1);
    drop(leftovers);
    assert_eq!(server.segments(), before);
}

/// Whether the System V segment that ties a data directory to its server
/// exists.
fn sysv_segment_exists(shmid: &str) -> bool {
    fs::read_to_string("/proc/sysvipc/shm")
        .unwrap()
        .lines()
        .any(|line| line.split_whitespace().nth(1) == Some(shmid))
}

#[test]
fn a_killed_postmaster_leaves_nothing() {
    let mut server = Server::start(&Options::default());
    let data = server.data();
    let pid_file = fs::read_to_string(data.join("postmaster.pid")).unwrap();
    let keys = pid_file.lines().nth(6).unwrap();
    let shmid = keys.split_whitespace().nth(1).unwrap().to_owned();
    assert!(sysv_segment_exists(&shmid));
    server.kill_postmaster(SIGKILL);
    assert!(!server.postmaster_alive());
    server.assert_no_crash_restart();
    // PostgreSQL leaves its segments to the next start.
    let control = server.known_segments().swap_remove(0);
    assert!(control.exists() && server.segments() >= 1);
    assert!(sysv_segment_exists(&shmid));
    drop(server);
    assert!(!control.exists());
    assert!(!sysv_segment_exists(&shmid));
    assert!(!any_runs_in(&data));
}

/// The seconds of the failed fast stop in a report of the supervisor, and the
/// report after them.
fn fast_stop<'a>(report: &'a str, data: &Path) -> (u64, &'a str) {
    let head = format!("the fast stop of {} failed after ", data.display());
    let rest = report.strip_prefix(&head).expect(report);
    let (seconds, rest) = rest.split_once(" s, ").expect(report);
    (seconds.parse().expect(report), rest)
}

#[test]
fn drop_stops_a_server_that_refuses_the_fast_stop() {
    let server = Server::start(&Options {
        stop_limit: Duration::from_secs(2),
        ..Options::default()
    });
    let data = server.data();
    // The fast stop waits for its checkpoint.
    let checkpointer = server.worker_pid("checkpointer").expect("a checkpointer");
    kill(checkpointer, SIGSTOP);
    let start = Instant::now();
    let report = server.close();
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_secs(2), "{elapsed:?}");
    // The immediate stop ended it, nothing after it did, and the fast stop
    // kept its limit of 2 s: with the default of 30 s it would take 30 s.
    let (fast, rest) = fast_stop(&report, &data);
    assert!(fast < 30, "{report}");
    assert_eq!(rest, "immediate stop\n");
    assert!(!any_runs_in(&data));
    assert!(!data.exists());
}

#[test]
fn drop_ends_a_server_that_refuses_every_stop() {
    let server = Server::start(&Options {
        stop_limit: Duration::from_secs(1),
        ..Options::default()
    });
    let data = server.data();
    kill(server.postmaster(), SIGSTOP);
    let report = server.close();
    let (fast, rest) = fast_stop(&report, &data);
    assert!(fast < 30, "{report}");
    let path = format!(
        "immediate stop\nthe immediate stop of {0} failed, SIGKILL\nthe postmaster of {0} left its shared memory, single-user clean-up\n",
        data.display()
    );
    assert_eq!(rest, path);
    assert!(!any_runs_in(&data));
    assert!(!data.exists());
}

const CHILD: &str = "PG_ARGUS_TEST_CHILD";
const STARTED: &str = "the server of the child: ";

/// The test runs itself as a child process, which ends in four ways.
#[test]
fn a_server_ends_with_the_test_process() {
    if let Ok(end) = std::env::var(CHILD) {
        let server = Server::start(&Options::default());
        println!("\n{STARTED}{}", server.data().display());
        assert!(end != "panic", "the panic of the child");
        thread::sleep(Duration::from_secs(60));
        return;
    }
    for (end, signal) in [
        ("panic", 0),
        ("SIGTERM", SIGTERM),
        ("SIGKILL", SIGKILL),
        ("SIGTERM to the process group", SIGTERM),
    ] {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_server_ends_with_the_test_process",
                "--nocapture",
            ])
            .env(CHILD, end)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let data = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .find_map(|line| Some(PathBuf::from(line.unwrap().strip_prefix(STARTED)?)))
            .expect("a server");
        if signal != 0 {
            assert!(any_runs_in(&data), "{end}");
            let pid = i32::try_from(child.id()).unwrap();
            kill(if end.ends_with("group") { -pid } else { pid }, signal);
        }
        assert!(!child.wait().unwrap().success(), "{end}");
        wait_until(end, || !any_runs_in(&data) && !data.exists());
        let _ = fs::remove_dir_all(data.parent().unwrap());
    }
}

#[test]
fn the_server_loads_the_library_of_this_build() {
    let server = Server::start(&Options::default());
    let version = server.psql("SHOW server_version_num").unwrap();
    assert_eq!(version.parse::<u32>().unwrap() / 10_000, MAJOR);

    let loaded = server.data().with_file_name("lib").join("pg_argus.so");
    let maps = fs::read_to_string(format!("/proc/{}/maps", server.postmaster())).unwrap();
    assert!(maps.contains(loaded.to_str().unwrap()), "{maps}");
    assert!(fs::read(&loaded).unwrap() == fs::read(library()).unwrap());

    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let file = Path::new(profile).join("deps/libpg_argus.so");
    assert!(library().ends_with(file), "{}", library().display());
    // The setting exists only in a library with the hooks.
    let hooks = server.psql("SHOW pg_argus.test_alloc_in_hook");
    assert_eq!(hooks.is_ok(), cfg!(feature = "test-hooks"), "{hooks:?}");
}

#[test]
fn a_wrong_library_is_refused() {
    let library = library();
    let hooks = cfg!(feature = "test-hooks");
    let found = panic_of(|| check_library(&library, &[], !hooks)).expect("a refusal");
    assert!(found.contains("built with other features"), "{found}");

    let source =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("newer-{}.rs", std::process::id()));
    fs::write(&source, "").unwrap();
    let sources = [source.clone()];
    let found = panic_of(|| check_library(&library, &sources, hooks)).expect("a refusal");
    assert!(found.contains(" is older than "), "{found}");
    fs::remove_file(source).unwrap();

    let other = if MAJOR == 18 { 19 } else { 18 };
    let options = Options {
        major: other,
        ..Options::default()
    };
    // PG_ARGUS_PG_CONFIG names a server of this major. Without it, the server
    // of the other major refuses the library.
    let found = panic_of(|| drop(Server::start(&options))).expect("a refusal");
    let refused = [
        "not the major of the library",
        "incompatible library",
        "set PG_ARGUS_PG_CONFIG",
    ];
    assert!(refused.iter().any(|text| found.contains(text)), "{found}");
}

/// Each setting that would take the crash lines out of the log file.
const QUIET: [&str; 12] = [
    "logging_collector = on",
    "log_destination = jsonlog",
    "log_min_messages = fatal",
    "log_line_prefix = ''",
    "log_min_messages = log",
    "log_min_messages = 'warning, postmaster:fatal'",
    "include 'quiet.conf'",
    "include_if_exists = 'quiet.conf'",
    "include_dir 'conf.d'",
    "lc_messages = 'de_DE.UTF-8'",
    "LC_MESSAGES = de_DE",
    "log_destination = 'stderr,syslog'",
];

#[test]
fn hides_crashes_reads_the_line() {
    for line in QUIET {
        assert!(harness::hides_crashes(line).is_some(), "{line}");
    }
    for line in [
        "log_min_messages = error",
        "log_min_messages = 'debug1' # comment",
        "LOG_DESTINATION='stderr'",
        "logging_collector = off",
        "#logging_collector = on",
        "log_line_prefix = '%b [%p] '",
        "lc_messages = 'C'",
        "lc_messages = posix",
        "work_mem = 5MB",
        "",
    ] {
        assert_eq!(harness::hides_crashes(line), None, "{line}");
    }
}

#[test]
fn a_setting_that_hides_crashes_is_refused() {
    for line in QUIET {
        let error = panic_of(|| drop(Server::start(&Options::conf(&[line])))).expect(line);
        assert!(error.contains("hides crashes"), "{line}: {error}");
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_after_a_reload_to_a_quiet_log_is_found() {
    let server = Server::start(&Options::default());
    // The setting that hides the crash is part of what the test does.
    server.expect_crash();
    // Past `append`, which refuses the line.
    let auto = "ALTER SYSTEM SET log_min_messages = fatal; SELECT pg_reload_conf()";
    server.psql(auto).unwrap();
    wait_until("the reload", || {
        server.psql("SHOW log_min_messages").as_deref() == Ok("fatal")
    });
    let checkpointer = server.worker_pid("checkpointer");
    harness::start_worker(&server, "pg_argus_test_abort_main");
    // The crash restart starts a new checkpointer.
    wait_until("a crash restart", || {
        let now = server.worker_pid("checkpointer");
        now.is_some() && now != checkpointer
    });
    assert!(crash_lines(&server.log()).is_empty(), "the log has no line");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a refusal");
    assert!(found.contains("hides crashes"), "{found}");
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_log(&server, "terminating any other active server processes");
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.starts_with("a process crashed"), "{found}");
    assert!(found.contains("was terminated by signal 6"), "{found}");
    // Kept for a failing test, which this one is not.
    fs::remove_dir_all(base).unwrap();
}

/// The crash happens during the fast stop of the drop, after every check
/// that runs before it.
#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_during_the_stop_fails_the_drop() {
    let name = "pg_argus_test_abort_at_exit_main";
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, name);
        wait_until("the worker runs", || server.worker_pid(name).is_some());
        server.assert_no_crash_restart();
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.starts_with("a process crashed"), "{found}");
    let worker = format!(r#"background worker "{name}" (PID "#);
    assert!(found.contains(&worker), "{found}");
    assert!(found.contains("was terminated by signal 6"), "{found}");
    fs::remove_dir_all(base).unwrap();
}

/// A setting that hid the crash, set back before the end, still shows: the
/// postmaster logs the change back.
#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_hidden_by_a_setting_that_was_reset_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let mut server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        let auto = "ALTER SYSTEM SET log_min_messages = fatal; SELECT pg_reload_conf()";
        server.psql(auto).unwrap();
        wait_until("the reload", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("fatal")
        });
        let checkpointer = server.worker_pid("checkpointer");
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_until("a crash restart", || {
            let now = server.worker_pid("checkpointer");
            now.is_some() && now != checkpointer
        });
        // The new checkpointer comes before the end of crash recovery.
        wait_until("the server is back", || server.psql("SELECT 1").is_ok());
        server.psql("ALTER SYSTEM RESET log_min_messages").unwrap();
        server.kill_postmaster(SIGHUP);
        wait_until("the reload back", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("warning")
        });
        assert!(crash_lines(&server.log()).is_empty(), "the log has no line");
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.contains("log_min_messages"), "{found}");
    fs::remove_dir_all(base).unwrap();
}

/// The clean-up of a killed postmaster fails when the single-user start does,
/// also when it removes its PID file on the way out.
#[test]
fn a_failed_clean_up_fails_the_drop() {
    let mut server = Server::start(&Options::default());
    let data = server.data();
    let base = data.parent().unwrap().to_owned();
    let pid_file = fs::read_to_string(data.join("postmaster.pid")).unwrap();
    let shmid = pid_file
        .lines()
        .nth(6)
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_owned();
    server.kill_postmaster(SIGKILL);
    let segments = server.known_segments();
    // What the clean-up does not remove, also if an assertion fails.
    let leftovers = Leftovers {
        files: segments,
        shmid: Some(shmid),
    };
    // Single-user mode takes the lock file, and then fails with FATAL before
    // it removes the segments: "too many server processes configured"
    // (InitializeMaxBackends). FATAL removes the lock file on the way out.
    harness::append(&data.join("postgresql.conf"), "max_connections = 262143\n");
    let found = panic_of(|| drop(server)).expect("a failure of the drop");
    let failed = format!("the end of {} failed", data.display());
    assert!(found.starts_with(&failed), "{found}");
    assert!(found.contains("the single-user clean-up of "), "{found}");
    assert!(
        found.contains("too many server processes configured"),
        "{found}"
    );
    assert!(
        base.join("single").exists(),
        "the files of the end are kept"
    );
    let shmid = leftovers.shmid.clone().unwrap();
    assert_eq!(
        leftovers.remove(),
        Ok(()),
        "what the clean-up left is removed"
    );
    for file in &leftovers.files {
        assert!(!file.exists(), "{}", file.display());
    }
    assert!(!sysv_segment_exists(&shmid), "the segment is removed");
    drop(leftovers);
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn a_postmaster_that_ends_by_itself_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        kill(server.postmaster(), SIGTERM);
        wait_until("the postmaster ends", || !server.postmaster_alive());
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(
        found.starts_with("the postmaster ended by itself"),
        "{found}"
    );
    fs::remove_dir_all(base).unwrap();
}

// ---------------------------------------------------- final review checks

/// The collector's file is the log that the checks read: a crash there
/// fails the drop.
#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_under_the_collector_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options {
            collector: true,
            ..Options::default()
        });
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_log(&server, "terminating any other active server processes");
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.starts_with("a process crashed"), "{found}");
    assert!(found.contains("was terminated by signal 6"), "{found}");
    fs::remove_dir_all(base).unwrap();
}

/// The settings that move or cut the collector's file are refused, with
/// and without the collector.
#[test]
fn the_collector_file_cannot_be_moved() {
    for line in [
        "log_directory = '/elsewhere'",
        "log_filename = 'x.log'",
        "log_truncate_on_rotation = on",
        "log_rotation_age = 1",
        "log_rotation_size = 1",
    ] {
        assert!(harness::hides_crashes(line).is_some(), "{line}");
        let found = panic_of(|| {
            let _ = Server::start(&Options {
                collector: true,
                conf: vec![line.to_owned()],
                ..Options::default()
            });
        })
        .expect("a refusal");
        assert!(found.contains("hides crashes"), "{line}: {found}");
    }
    // The collector's own lines are accepted.
    let server = Server::start(&Options {
        collector: true,
        ..Options::default()
    });
    server.assert_no_crash_restart();
}

/// A batch of changes without a SIGHUP line before it ran under a level
/// that hid its SIGHUP line.
#[test]
fn a_reload_without_its_sighup_line_is_found() {
    let sighup = "postmaster [1] LOG:  received SIGHUP, reloading configuration files";
    let change = |name: &str, value: &str| {
        format!("postmaster [1] LOG:  parameter \"{name}\" changed to \"{value}\"")
    };
    let visible = format!(
        "{sighup}\n{}\n{}\nother [2] LOG:  x\n{sighup}\n{}\n",
        change("work_mem", "8MB"),
        change("log_min_messages", "error"),
        change("work_mem", "16MB")
    );
    assert_eq!(hidden_change(&visible), None);
    let hidden = format!(
        "{sighup}\n{}\n{}\n",
        change("work_mem", "8MB"),
        change("work_mem", "16MB")
    );
    assert_eq!(hidden_change(&hidden), None, "one batch");
    let restart =
        "postmaster [1] LOG:  parameter \"port\" cannot be changed without restarting the server";
    let one = format!(
        "{sighup}\n{}\n{restart}\n{}\n",
        change("work_mem", "8MB"),
        change("work_mem", "16MB")
    );
    assert_eq!(hidden_change(&one), None, "one batch with another line");
    let exit = "postmaster [1] LOG:  background worker \"x\" (PID 3) exited with exit code 1";
    let hidden = format!(
        "{sighup}\n{}\n{exit}\n{}\n",
        change("work_mem", "8MB"),
        change("work_mem", "16MB")
    );
    let found = hidden_change(&hidden).expect("a batch without its SIGHUP line");
    assert!(found.contains("16MB"), "{found}");
}

/// warning, then fatal, a crash, then error: the log shows one SIGHUP line
/// and one change, as a single reload would. The new checkpointer of the
/// crash restart shows it.
#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_under_a_hiding_level_set_to_another_value_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let mut server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        let set = "ALTER SYSTEM SET log_min_messages = fatal; SELECT pg_reload_conf()";
        server.psql(set).unwrap();
        wait_until("the reload", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("fatal")
        });
        let checkpointer = server.worker_pid("checkpointer");
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_until("a crash restart", || {
            let now = server.worker_pid("checkpointer");
            now.is_some() && now != checkpointer
        });
        wait_until("the server is back", || server.psql("SELECT 1").is_ok());
        server
            .psql("ALTER SYSTEM SET log_min_messages = error")
            .unwrap();
        server.kill_postmaster(SIGHUP);
        wait_until("the reload to error", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("error")
        });
        let log = server.log();
        assert!(crash_lines(&log).is_empty(), "the log has no line");
        assert_eq!(hidden_change(&log), None, "nor a hidden reload");
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(
        found.contains("a crash restart: the checkpointer"),
        "{found}"
    );
    fs::remove_dir_all(base).unwrap();
}

/// `expect_crash` covers what comes after it, not a crash before it.
#[cfg(feature = "test-hooks")]
#[test]
fn expect_crash_covers_only_what_follows() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_log(&server, "terminating any other active server processes");
        server.expect_crash();
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.contains("was terminated by signal 6"), "{found}");
    fs::remove_dir_all(base).unwrap();
    // A crash before it under a level that hides its lines: the checkpointer
    // rule runs at the call too.
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        let set = "ALTER SYSTEM SET log_min_messages = fatal; SELECT pg_reload_conf()";
        server.psql(set).unwrap();
        wait_until("the reload", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("fatal")
        });
        let checkpointer = server.worker_pid("checkpointer");
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_until("a crash restart", || {
            let now = server.worker_pid("checkpointer");
            now.is_some() && now != checkpointer
        });
        wait_until("the server is back", || server.psql("SELECT 1").is_ok());
        server
            .psql("ALTER SYSTEM SET log_min_messages = error")
            .unwrap();
        server.psql("SELECT pg_reload_conf()").unwrap();
        wait_until("the reload to error", || {
            server.psql("SHOW log_min_messages").as_deref() == Ok("error")
        });
        server.expect_crash();
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(
        found.contains("a crash restart: the checkpointer"),
        "{found}"
    );
    fs::remove_dir_all(base).unwrap();
    // After it: the drop passes.
    let server = Server::start(&Options::default());
    server.expect_crash();
    harness::start_worker(&server, "pg_argus_test_abort_main");
    wait_log(&server, "terminating any other active server processes");
    drop(server);
}

/// A reload that logs an invalid value with its HINT between its changes is
/// one batch, not a hidden reload.
#[test]
fn a_reload_with_an_invalid_value_is_one_batch() {
    let server = Server::start(&Options::default());
    let conf = server.data().join("postgresql.conf");
    harness::append(
        &conf,
        "work_mem = '8MB'\nlog_error_verbosity = bogus\nmaintenance_work_mem = '80MB'\n",
    );
    server.psql("SELECT pg_reload_conf()").unwrap();
    wait_until("the reload", || {
        server.psql("SHOW maintenance_work_mem").as_deref() == Ok("80MB")
    });
    wait_log(&server, "HINT:  Available values");
    let log = server.log();
    assert_eq!(hidden_change(&log), None, "{log}");
    server.assert_no_crash_restart();
    // The bad line goes, or the drop's check of the files would still see it.
    fs::write(
        &conf,
        fs::read_to_string(&conf)
            .unwrap()
            .replace("log_error_verbosity = bogus\n", ""),
    )
    .unwrap();
}

/// `titled_pid` finds the process of its own cluster only.
#[test]
fn titled_pid_is_per_cluster() {
    let one = Server::start(&Options::default());
    let two = Server::start(&Options::default());
    let name = "logical replication launcher";
    let (mut a, mut b) = (None, None);
    wait_until("both launchers", || {
        a = one.titled_pid(name);
        b = two.titled_pid(name);
        a.is_some() && b.is_some()
    });
    assert_eq!(a, one.worker_pid(name));
    assert_eq!(b, two.worker_pid(name));
    assert_ne!(a, b);
    assert_eq!(one.titled_pid("logical replication"), None);
}

#[test]
fn state_parses_pairs() {
    let state = State::parse("SET\nstarts=2\nname=a=b\nneg=-3\n\nCOMMIT");
    assert_eq!(state.n("starts"), 2);
    assert_eq!(state.pid("starts"), 2);
    assert_eq!(state.text("name"), "a=b");
    assert_eq!(state.i("neg"), -3);
    assert_eq!(state.0.len(), 3, "{state:?}");
    assert!(panic_of(|| assert_eq!(state.n("missing"), 0)).is_some());
    assert_eq!(
        format!("{state:?}"),
        r#"[("name", "a=b"), ("neg", "-3"), ("starts", "2")]"#
    );
}

/// A read that fails is tried again; the state that meets the condition is
/// returned.
#[test]
fn wait_state_tries_again() {
    let mut reads = 0;
    let found = harness::wait_state(
        "the third read",
        || {
            reads += 1;
            match reads {
                1 => Err(String::from("no connection")),
                2 => Ok(State::parse("n=1")),
                _ => Ok(State::parse("n=2")),
            }
        },
        |s| s.n("n") == 2,
    );
    assert_eq!(found.n("n"), 2);
    assert_eq!(reads, 3);
}

/// A wait that times out names itself, its time, and what the processes of
/// the test wait for.
#[test]
fn a_timeout_names_the_wait_and_the_processes() {
    let server = Server::start(&Options::default());
    let found = panic_of(|| {
        harness::wait_until_within(Duration::from_millis(200), "nothing", || false);
    })
    .expect("a timeout");
    assert!(
        found.starts_with("not in 200ms: nothing (after "),
        "{found}"
    );
    let postmaster = format!("  {} ", server.postmaster());
    assert!(found.contains(&postmaster), "{found}");
    assert!(found.contains("memory.events"), "{found}");
}

/// The test launcher is in the block after the extension's launcher.
#[cfg(feature = "test-hooks")]
#[test]
fn start_test_launcher_waits_for_both_launchers() {
    let server = Server::start(&Options::default());
    server.psql(harness::HANDOFF_SQL).unwrap();
    let block = || Ok(harness::handoff_state(&server)?.pid("launcher_pid"));
    let name = "pg_argus test launcher";
    harness::start_test_launcher(&server, name, block, || {
        let start = format!("SELECT start_handoff('pg_argus_test_launcher_main', '{name}', 0)");
        assert_eq!(server.psql(&start).as_deref(), Ok("t"));
    });
    let test = server.titled_pid(name).expect("the test launcher");
    assert_eq!(block(), Ok(test));
    assert_ne!(server.titled_pid(harness::LAUNCHER), Some(test));
}

/// A condition that fails is tried again, and a true one ends the wait.
#[test]
fn wait_for_tries_again() {
    let mut tries = 0;
    harness::wait_for("the third try", || {
        tries += 1;
        match tries {
            1 => Err(String::from("no connection")),
            2 => Ok(false),
            _ => Ok(true),
        }
    });
    assert_eq!(tries, 3);
}
