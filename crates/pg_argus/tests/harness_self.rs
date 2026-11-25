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
    MAJOR, Options, SIGHUP, SIGKILL, Server, any_runs_in, check_library, crash_lines, kill,
    library, wait_log, wait_until,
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
    harness::start_worker(&server, "pg_argus_test_abort_main");
    wait_log(&server, "terminating any other active server processes");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    assert!(
        found.contains(r#"background worker "pg_argus_test_abort_main" (PID "#),
        "{found}"
    );
    assert!(found.contains("was terminated by signal 6"), "{found}");
    assert!(found.contains("terminating any other active"), "{found}");
    server.expect_crash();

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
    harness::start_worker(&server, "pg_argus_test_exit_main");
    wait_log(&server, "terminating any other active server processes");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    let worker = r#"background worker "pg_argus_test_exit_main" (PID "#;
    assert!(found.contains(worker), "{found}");
    assert!(found.contains("exited with exit code 3"), "{found}");
    server.expect_crash();
}

#[test]
fn a_postmaster_that_ends_by_itself_is_a_failure() {
    let server = Server::start(&Options::default());
    server.assert_no_crash_restart();
    // Not through the harness, which would expect the end.
    kill(server.postmaster(), SIGTERM);
    wait_until("the postmaster ends", || !server.postmaster_alive());
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a failure");
    assert!(
        found.starts_with("the postmaster ended by itself"),
        "{found}"
    );
    server.expect_crash();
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
    fs::write(&left, "left").unwrap();
    assert_eq!(server.segments(), before + 1);
    fs::remove_file(&left).unwrap();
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
    // The immediate stop ended it, not the SIGKILL that follows.
    let path = format!(
        "the fast stop of {} failed, immediate stop\n",
        data.display()
    );
    assert_eq!(report, path);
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
    let path = format!(
        "the fast stop of {0} failed, immediate stop\nthe immediate stop of {0} failed, SIGKILL\nthe postmaster of {0} left its shared memory, single-user clean-up\n",
        data.display()
    );
    assert_eq!(report, path);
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
const QUIET: [&str; 6] = [
    "logging_collector = on",
    "log_destination = jsonlog",
    "log_min_messages = fatal",
    "log_line_prefix = ''",
    "log_min_messages = log",
    "log_min_messages = 'warning, postmaster:fatal'",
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
    let mut server = Server::start(&Options::default());
    harness::append(
        &server.data().join("postgresql.conf"),
        "log_min_messages = fatal\n",
    );
    server.kill_postmaster(SIGHUP);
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
    server.expect_crash();
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_fails_the_drop() {
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        harness::start_worker(&server, "pg_argus_test_abort_main");
        wait_log(&server, "terminating any other active server processes");
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.starts_with("a process crashed"), "{found}");
    assert!(found.contains("was terminated by signal 6"), "{found}");
}

#[test]
fn a_postmaster_that_ends_by_itself_fails_the_drop() {
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        kill(server.postmaster(), SIGTERM);
        wait_until("the postmaster ends", || !server.postmaster_alive());
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(
        found.starts_with("the postmaster ended by itself"),
        "{found}"
    );
}
