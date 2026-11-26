//! Tests of the server harness, with controls that make each check fail.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use std::fs;
use std::io::{BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use harness::{
    MAJOR, Options, SIGKILL, Server, State, any_runs_in, check_library, crash_lines, kill, library,
    wait_until,
};

const SIGTERM: i32 = 15;
const SIGCONT: i32 = 18;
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

#[cfg(feature = "test-hooks")]
#[test]
fn an_aborted_worker_is_a_crash() {
    let mut server = Server::start(&Options::default());
    server.expect_crash();
    harness::start_worker(&server, "pg_argus_test_abort_main");
    harness::wait_log(&server, "terminating any other active server processes");
    let found = panic_of(|| server.assert_no_crash_restart()).expect("a crash");
    assert!(
        found.contains(r#"background worker "pg_argus_test_abort_main" (PID "#),
        "{found}"
    );
    assert!(found.contains("was terminated by signal 6"), "{found}");
    assert!(found.contains("terminating any other active"), "{found}");

    // The server goes on, with restart_after_crash, and the log still tells.
    harness::wait_log(&server, "all server processes terminated; reinitializing");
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
    harness::wait_log(&server, "terminating any other active server processes");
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

const CHILD: &str = "PG_ARGUS_TEST_CHILD";
const STARTED: &str = "the server of the child: ";

/// The test runs itself as a child process, which panics or is killed.
#[test]
fn a_server_ends_with_the_test_process() {
    if let Ok(end) = std::env::var(CHILD) {
        let server = Server::start(&Options::default());
        println!("\n{STARTED}{}", server.data().display());
        assert!(end != "panic", "the panic of the child");
        thread::sleep(Duration::from_secs(60));
        return;
    }
    for (end, signal) in [("panic", 0), ("SIGKILL", SIGKILL)] {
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
            kill(pid, signal);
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

#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_fails_the_drop() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, "pg_argus_test_abort_main");
        harness::wait_log(&server, "terminating any other active server processes");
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

/// `expect_crash` covers what comes after it, not a crash before it.
#[cfg(feature = "test-hooks")]
#[test]
fn expect_crash_covers_only_what_follows() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        harness::start_worker(&server, "pg_argus_test_abort_main");
        harness::wait_log(&server, "terminating any other active server processes");
        server.expect_crash();
        drop(server);
    })
    .expect("a failure of the drop");
    assert!(found.contains("was terminated by signal 6"), "{found}");
    fs::remove_dir_all(base).unwrap();
    // After it: the drop passes.
    let server = Server::start(&Options::default());
    server.expect_crash();
    harness::start_worker(&server, "pg_argus_test_abort_main");
    harness::wait_log(&server, "terminating any other active server processes");
    drop(server);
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

/// The state parses its pairs; a read or a condition that fails is tried
/// again until it holds.
#[test]
fn the_waits_try_again_and_the_state_parses() {
    let state = State::parse("SET\nstarts=2\nname=a=b\nneg=-3\n\nCOMMIT");
    assert_eq!(
        (state.n("starts"), state.text("name"), state.i("neg")),
        (2, "a=b", -3)
    );
    assert_eq!(state.0.len(), 3, "{state:?}");
    assert!(panic_of(|| assert_eq!(state.n("missing"), 0)).is_some());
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
    assert_eq!((found.n("n"), reads), (2, 3));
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

/// A test process that ends while its server starts leaves the supervisor
/// pipes without a reader: the supervisor must still stop the server and
/// remove it, not die by SIGPIPE on its report. Both ends are dead from the
/// start, so no timing decides it.
#[test]
fn a_test_that_ends_during_the_start_still_stops_its_server() {
    let (out_reader, out_writer) = std::io::pipe().unwrap();
    drop(out_reader);
    let (in_reader, in_writer) = std::io::pipe().unwrap();
    drop(in_writer);
    let (mut supervisor, base) =
        harness::supervise(&Options::default(), in_reader.into(), out_writer.into());
    let data = base.join("data");
    let mut status = None;
    wait_until("the supervisor ends", || {
        status = supervisor.try_wait().unwrap();
        status.is_some()
    });
    let status = status.unwrap();
    let left = any_runs_in(&data);
    if left || data.exists() {
        // Leave nothing running behind the failure.
        let _ = Command::new(harness::programs(MAJOR).join("pg_ctl"))
            .args(["-m", "immediate", "-w", "stop", "-D"])
            .arg(&data)
            .status();
    }
    assert!(status.success(), "{status:?}");
    assert!(base.join("stop").exists(), "the stop ran");
    assert!(!data.exists(), "the data directory is removed");
    assert!(!left, "a process of the server is left");
    fs::remove_dir_all(base).unwrap();
}

/// A base backup whose WAL stream is held, as storage that stalls holds it,
/// is cut by a walsender with a replication timeout, and is not cut under the
/// harness's setting of 0. The child of pg_basebackup that streams the WAL
/// is stopped with SIGSTOP; the cut is an event of the log.
#[test]
fn a_held_base_backup_stream_is_not_cut() {
    let server = Server::start(&Options::default());
    for timeout in [Some("1s"), None] {
        let dir = harness::new_directory().join("backup");
        let mut backup = Command::new(server.bin().join("pg_basebackup"));
        backup
            .args([
                "-h",
                "127.0.0.1",
                "-U",
                "postgres",
                "-X",
                "stream",
                "--no-sync",
            ])
            .args(["-p", &port_of(&server), "-D"])
            .arg(&dir)
            .env("LC_ALL", "C")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(timeout) = timeout {
            backup.env("PGOPTIONS", format!("-c wal_sender_timeout={timeout}"));
        }
        let backup = backup.spawn().unwrap();
        let parent = i32::try_from(backup.id()).unwrap();
        let mut child = None;
        wait_until("the WAL child of pg_basebackup streams", || {
            child = harness::processes().find(|pid| harness::parent(*pid) == Some(parent));
            child.is_some()
                && server
                    .psql("SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")
                    .as_deref()
                    == Ok("1")
        });
        let child = child.unwrap();
        kill(child, SIGSTOP);
        if timeout.is_some() {
            harness::wait_log(
                &server,
                "terminating walsender process due to replication timeout",
            );
        } else {
            // Longer than the 1 s of the control, and the walsender saw no
            // reply in that time.
            wait_until("no reply for 3 s", || {
                server
                    .psql(
                        "SELECT count(*) FROM pg_stat_replication
                          WHERE reply_time < now() - interval '3 s'",
                    )
                    .as_deref()
                    == Ok("1")
            });
        }
        kill(child, SIGCONT);
        let output = backup.wait_with_output().unwrap();
        let errors = String::from_utf8_lossy(&output.stderr).into_owned();
        if timeout.is_some() {
            assert!(!output.status.success(), "the control is cut: {errors}");
            assert!(
                errors.contains("could not receive data from WAL stream"),
                "{errors}"
            );
        } else {
            assert!(output.status.success(), "{errors}");
        }
        let _ = fs::remove_dir_all(dir.parent().unwrap());
    }
    let cut = server
        .log()
        .matches("terminating walsender process due to replication timeout")
        .count();
    assert_eq!(cut, 1, "only the control is cut");
}

/// The port of a running server, from its configuration.
fn port_of(server: &Server) -> String {
    server.psql("SHOW port").unwrap()
}
