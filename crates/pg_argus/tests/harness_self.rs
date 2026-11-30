//! Tests of the server harness, with controls that make each check fail.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

mod harness;
#[path = "harness/parity.rs"]
mod parity;
#[path = "harness/points.rs"]
mod points;
#[path = "harness/prom.rs"]
mod prom;
#[path = "harness/receiver.rs"]
mod receiver;

use std::fs;
use std::io::{self, BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use harness::{
    MAJOR, Options, Release, SIGKILL, Server, State, any_runs_in, check_library, crash_lines, kill,
    library, wait_until,
};

const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;
const SIGCONT: i32 = 18;
const SIGSTOP: i32 = 19;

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

/// The launcher's hook ends its file with `end`: a text read in part is not used.
#[test]
fn a_launcher_state_without_its_end_line_is_not_used() {
    let full = "job q postgres\nround 1 ended=2\nend\n";
    assert_eq!(harness::complete(full), "job q postgres\nround 1 ended=2\n");
    for part in [
        "",
        "job q postgres\n",
        "job q postgres\nround 1 ended=2\nen",
        "job q postgres\nround 1 ended=2\nend",
        "outcome q postgres weekend\n",
    ] {
        assert_eq!(harness::complete(part), "", "{part:?}");
    }
}

#[test]
fn a_clean_server_has_no_crash() {
    let mut server = Server::start(&Options::default());
    assert_eq!(server.psql("SELECT 1").as_deref(), Ok("1"));
    server.assert_no_crash_restart();
    let elapsed = server.stop("fast");
    assert!(elapsed > Duration::ZERO && elapsed < harness::LIMIT);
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

/// A parallel query, so with a segment, that runs until `release` exists.
fn held_query(server: &Server, release: &Path) -> Result<String, String> {
    server.psql(&format!(
        "CREATE OR REPLACE FUNCTION held(path text) RETURNS bool LANGUAGE plpgsql PARALLEL SAFE
             AS $$DECLARE n int := 0; BEGIN
                 WHILE pg_stat_file(path, true) IS NULL LOOP
                     PERFORM pg_sleep(0.01);
                     n := n + 1;
                     IF n > {} THEN RAISE EXCEPTION 'never released'; END IF;
                 END LOOP;
                 RETURN true;
             END$$;
         SET debug_parallel_query = on;
         SELECT held('{}')::text IS NULL",
        harness::LIMIT.as_millis() / 10,
        release.display()
    ))
}

const HELD: &str = "CREATE FUNCTION\nSET\nf";

fn with_segment(server: &Server, other: &Server) {
    let before = server.segments();
    let named = server.known_segments();
    let release = Release::new();
    let path = release.path().to_owned();
    thread::scope(|scope| {
        let query = scope.spawn(|| held_query(server, &path));
        wait_until("a segment", || server.segments() > before);
        let new: Vec<PathBuf> = server
            .known_segments()
            .into_iter()
            .filter(|path| !named.contains(path))
            .collect();
        assert!(!new.is_empty());
        other.segments();
        let theirs = other.known_segments();
        assert!(new.iter().all(|path| !theirs.contains(path)), "{new:?}");
        drop(release);
        assert_eq!(query.join().unwrap().as_deref(), Ok(HELD));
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

/// Also when the test fails: files in /dev/shm and a System V segment.
#[derive(Default)]
struct Leftovers {
    files: Vec<PathBuf>,
    shmid: Option<String>,
}

impl Leftovers {
    fn remove(&self) -> Result<(), String> {
        let mut failed = Vec::new();
        for file in &self.files {
            if let Err(error) = remove_file(file) {
                failed.push(error);
            }
        }
        if let Some(shmid) = self.shmid.as_deref().filter(|id| sysv_segment_exists(id))
            && let Err(error) = remove_segment(shmid)
        {
            failed.push(error);
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(failed.join("; "))
        }
    }
}

/// Gone already is removed: another cluster's start can remove what this one left.
fn remove_file(file: &Path) -> Result<(), String> {
    match fs::remove_file(file) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            Err(format!("{}: {error}", file.display()))
        }
        _ => Ok(()),
    }
}

/// The segment can go between the check of the caller and `ipcrm`, for the same reason.
fn remove_segment(shmid: &str) -> Result<(), String> {
    let status = Command::new("ipcrm").args(["-m", shmid]).status();
    if status.as_ref().is_ok_and(|status| status.success()) || !sysv_segment_exists(shmid) {
        Ok(())
    } else {
        Err(format!("ipcrm -m {shmid}: {status:?}"))
    }
}

impl Drop for Leftovers {
    fn drop(&mut self) {
        if let Err(error) = self.remove() {
            if thread::panicking() {
                eprintln!("left behind: {error}");
            } else {
                panic!("left behind: {error}");
            }
        }
    }
}

#[test]
fn a_segment_that_stays_is_counted() {
    let server = Server::start(&Options::default());
    let before = server.segments();
    let mut left = PathBuf::new();
    let mut kept = PathBuf::new();
    let release = Release::new();
    let path = release.path().to_owned();
    thread::scope(|scope| {
        let query = scope.spawn(|| held_query(&server, &path));
        let named = server.known_segments();
        wait_until("a segment", || server.segments() > before);
        left = server
            .known_segments()
            .into_iter()
            .find(|path| !named.contains(path) && path.exists())
            .expect("a new segment");
        // A second name keeps the file once the server removes the first.
        kept = PathBuf::from(format!("{}.kept", left.display()));
        fs::hard_link(&left, &kept).unwrap();
        drop(release);
        assert_eq!(query.join().unwrap().as_deref(), Ok(HELD));
    });
    // What a process that does not remove its segment leaves: the same file under
    // its name.
    let leftovers = Leftovers {
        files: vec![left.clone(), kept.clone()],
        shmid: None,
    };
    wait_until("the segment is gone", || server.segments() == before);
    fs::rename(&kept, &left).unwrap();
    assert_eq!(server.segments(), before + 1);
    drop(leftovers);
    assert_eq!(server.segments(), before);
}

/// Another cluster can take a freed name for a segment of its own, which is not
/// counted here.
#[test]
fn a_name_taken_again_by_another_file_is_not_counted() {
    let server = Server::start(&Options::default());
    let before = server.segments();
    let mut left = PathBuf::new();
    let release = Release::new();
    let path = release.path().to_owned();
    thread::scope(|scope| {
        let query = scope.spawn(|| held_query(&server, &path));
        let named = server.known_segments();
        wait_until("a segment", || server.segments() > before);
        left = server
            .known_segments()
            .into_iter()
            .find(|path| !named.contains(path) && path.exists())
            .expect("a new segment");
        drop(release);
        assert_eq!(query.join().unwrap().as_deref(), Ok(HELD));
    });
    let leftovers = Leftovers {
        files: vec![left.clone()],
        shmid: None,
    };
    wait_until("the segment is gone", || server.segments() == before);
    fs::write(&left, "another cluster's").unwrap();
    assert_eq!(server.segments(), before);
    drop(leftovers);
}

fn sysv_segment_exists(shmid: &str) -> bool {
    fs::read_to_string("/proc/sysvipc/shm")
        .unwrap()
        .lines()
        .any(|line| line.split_whitespace().nth(1) == Some(shmid))
}

/// Another cluster's start can remove it first: PostgreSQL removes an unattached
/// segment whose header names its data directory, and a new directory can reuse the
/// inode of a removed one.
#[test]
fn a_segment_gone_before_its_removal_is_removed() {
    let output = Command::new("ipcmk").args(["-M", "1"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let shmid = stdout
        .trim()
        .strip_prefix("Shared memory id: ")
        .unwrap_or_else(|| panic!("{stdout}"))
        .to_owned();
    let status = Command::new("ipcrm").args(["-m", &shmid]).status().unwrap();
    assert!(status.success());
    assert!(!sysv_segment_exists(&shmid));
    assert_eq!(remove_segment(&shmid), Ok(()));
}

#[test]
fn a_file_gone_before_its_removal_is_removed() {
    let dir = harness::new_directory();
    let file = dir.join("gone");
    assert!(!file.exists());
    assert_eq!(remove_file(&file), Ok(()));
    fs::remove_dir_all(dir).unwrap();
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

/// Also when single-user mode removes its PID file on the way out.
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
    let leftovers = Leftovers {
        files: segments,
        shmid: Some(shmid),
    };
    // Single-user mode takes the lock file, then fails with FATAL before it removes the
    // segments (InitializeMaxBackends); FATAL removes the lock file.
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
fn leftovers_that_stay_fail_the_drop() {
    let dir = harness::new_directory();
    let file = dir.join("left");
    fs::write(&file, "left").unwrap();
    let mut permissions = fs::metadata(&dir).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o500);
    fs::set_permissions(&dir, permissions.clone()).unwrap();
    let leftovers = Leftovers {
        files: vec![file.clone()],
        shmid: None,
    };
    let found = panic_of(|| drop(leftovers));
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o700);
    fs::set_permissions(&dir, permissions).unwrap();
    let found = found.expect("a failure of the drop");
    assert!(
        found.starts_with(&format!("left behind: {}: ", file.display())),
        "{found}"
    );
    fs::remove_dir_all(dir).unwrap();
}

const CHILD: &str = "PG_ARGUS_TEST_CHILD";
const STARTED: &str = "the server of the child: ";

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

/// A test that panics after a crash prints what `Drop` found, which then fails nothing.
#[cfg(feature = "test-hooks")]
#[test]
fn a_panicking_test_prints_the_findings() {
    if std::env::var(CHILD).is_ok() {
        let server = Server::start(&Options::default());
        harness::start_worker(&server, "pg_argus_test_abort_main");
        harness::wait_log(&server, "terminating any other active server processes");
        let base = server.data().parent().unwrap().to_owned();
        println!("\n{STARTED}{}", base.display());
        panic!("the panic of the child");
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_panicking_test_prints_the_findings",
            "--nocapture",
        ])
        .env(CHILD, "crash")
        .stdin(Stdio::null())
        .process_group(0)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let base = stdout
        .lines()
        .find_map(|line| line.strip_prefix(STARTED))
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("no server: {stdout}{stderr}"));
    let _ = fs::remove_dir_all(&base);
    assert!(stderr.contains("the panic of the child"), "{stderr}");
    assert!(stderr.contains("a process crashed:\n"), "{stderr}");
    assert!(stderr.contains("was terminated by signal 6"), "{stderr}");
    assert!(
        stderr.contains(&format!("files of the server: {}", base.display())),
        "{stderr}"
    );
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
    // PG_ARGUS_PG_CONFIG names a server of this major; without it the other major
    // refuses the library.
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

/// After every check that runs before the stop.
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

/// The crash restart made a new checkpointer, whatever the log shows.
#[cfg(feature = "test-hooks")]
#[test]
fn a_crash_restart_under_a_quiet_log_is_found() {
    let mut base = PathBuf::new();
    let found = panic_of(|| {
        let server = Server::start(&Options::default());
        base = server.data().parent().unwrap().to_owned();
        // Past `append`, which refuses the line.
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
        assert!(crash_lines(&server.log()).is_empty(), "the log has no line");
        server.assert_no_crash_restart();
    })
    .expect("a crash restart is found");
    assert!(
        found.starts_with("a crash restart: the checkpointer was Some("),
        "{found}"
    );
    fs::remove_dir_all(base).unwrap();
}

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
    let rest = found
        .lines()
        .find_map(|line| line.strip_prefix(&postmaster))
        .unwrap_or_else(|| panic!("no line of the postmaster: {found}"));
    assert!(
        rest.chars()
            .next()
            .is_some_and(|state| state.is_ascii_alphabetic())
            && rest.chars().nth(1) == Some(' ')
            && rest.contains("bin/postgres"),
        "{rest}"
    );
    for file in ["memory.events: ", "memory.pressure: ", "io.pressure: "] {
        assert!(found.contains(&format!("\n  {file}")), "{file}: {found}");
    }
    let stat = found
        .lines()
        .find_map(|line| line.strip_prefix("  memory.stat: "))
        .unwrap_or_else(|| panic!("no memory.stat: {found}"));
    let names: Vec<&str> = stat
        .split("; ")
        .filter_map(|pair| pair.split_whitespace().next())
        .collect();
    assert_eq!(names, ["file_dirty", "file_writeback"], "{stat}");
}

/// The postmaster is stopped, so the kernel accepts the connection and nothing
/// answers it.
#[test]
fn a_psql_timeout_names_the_processes() {
    let server = Server::start(&Options::default());
    kill(server.postmaster(), SIGSTOP);
    let error = server.psql_within(Duration::from_secs(2), "SELECT 1");
    kill(server.postmaster(), SIGCONT);
    let error = error.expect_err("a timeout");
    assert!(error.contains("timeout expired"), "{error}");
    let postmaster = format!("\n  {} T ", server.postmaster());
    assert!(error.contains(&postmaster), "{error}");
    assert!(error.contains("\n  memory.stat: file_dirty "), "{error}");
}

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

/// The supervisor must not die by SIGPIPE on its report. Both ends are dead from the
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

/// Before the harness's lines: the test fails if those lines are missing or do not
/// turn the timeouts off.
fn short_timeouts() -> Options {
    Options {
        defaults: vec![
            "wal_sender_timeout = 1s".to_owned(),
            "wal_receiver_timeout = 1s".to_owned(),
        ],
        ..Options::default()
    }
}

const HOLD: Duration = Duration::from_secs(3);

/// As storage that stalls holds a client. pg_receivewal, stopped with SIGSTOP,
/// streams until told to stop and replies every second.
#[test]
fn a_held_wal_stream_is_not_cut() {
    let server = Server::start(&short_timeouts());
    assert_eq!(server.psql("SHOW wal_sender_timeout").as_deref(), Ok("0"));
    let cut = "terminating walsender process due to replication timeout";
    for timeout in [None, Some("1s")] {
        let dir = harness::new_directory();
        let mut receive = Command::new(server.bin().join("pg_receivewal"));
        receive
            .args(["-h", "127.0.0.1", "-U", "postgres", "-p", &port_of(&server)])
            .args(["--no-loop", "--no-sync", "-s", "1", "-D"])
            .arg(&dir)
            .env("LC_ALL", "C")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(timeout) = timeout {
            receive.env("PGOPTIONS", format!("-c wal_sender_timeout={timeout}"));
        }
        let receive = receive.spawn().unwrap();
        let client = i32::try_from(receive.id()).unwrap();
        let sender = streaming_sender(&server);
        kill(client, SIGSTOP);
        if timeout.is_some() {
            harness::wait_log(&server, cut);
        } else {
            thread::sleep(HOLD);
        }
        let held = server.log().matches(cut).count();
        let continued = server.psql("SELECT now()").unwrap();
        kill(client, SIGCONT);
        if timeout.is_some() {
            let output = receive.wait_with_output().unwrap();
            let errors = String::from_utf8_lossy(&output.stderr).into_owned();
            assert!(!output.status.success(), "the control is cut: {errors}");
            assert!(
                errors.contains("could not receive data from WAL stream"),
                "{errors}"
            );
        } else {
            assert_eq!(held, 0, "not cut during the hold");
            let lsn = server
                .psql("SELECT pg_switch_wal(); SELECT pg_current_wal_flush_lsn()")
                .unwrap();
            let lsn = lsn.lines().last().unwrap().to_owned();
            wait_until("the stream goes on", || {
                server
                    .psql(&format!(
                        "SELECT count(*) FROM pg_stat_replication
                          WHERE pid = {sender} AND reply_time > '{continued}'
                            AND write_lsn >= '{lsn}'"
                    ))
                    .as_deref()
                    == Ok("1")
            });
            kill(client, SIGINT);
            let output = receive.wait_with_output().unwrap();
            let errors = String::from_utf8_lossy(&output.stderr).into_owned();
            assert!(output.status.success(), "{errors}");
        }
        fs::remove_dir_all(dir).unwrap();
    }
    assert_eq!(
        server.log().matches(cut).count(),
        1,
        "only the control is cut"
    );
}

/// As storage that stalls holds the walsender, stopped here with SIGSTOP.
#[test]
fn a_held_standby_stream_is_not_cut() {
    let primary = Server::start(&short_timeouts());
    let cut = "terminating walreceiver due to timeout";
    for (timeout, table) in [(None, "zero"), (Some("wal_receiver_timeout = 1s"), "short")] {
        let mut opts = short_timeouts();
        opts.conf.extend(timeout.map(str::to_owned));
        let standby = primary.standby(&opts);
        let expected = if timeout.is_some() { "1s" } else { "0" };
        let shown = standby.psql("SHOW wal_receiver_timeout");
        assert_eq!(shown.as_deref(), Ok(expected));
        let mut receiver = String::new();
        wait_until("the walreceiver streams", || {
            receiver = standby
                .psql("SELECT pid FROM pg_stat_wal_receiver WHERE status = 'streaming'")
                .unwrap_or_default();
            !receiver.is_empty()
        });
        let sender = streaming_sender(&primary);
        kill(sender, SIGSTOP);
        if timeout.is_some() {
            harness::wait_log(&standby, cut);
        } else {
            thread::sleep(HOLD);
        }
        let held = standby.log().matches(cut).count();
        kill(sender, SIGCONT);
        if timeout.is_none() {
            assert_eq!(held, 0, "not cut during the hold");
        }
        primary.psql(&format!("CREATE TABLE {table} ()")).unwrap();
        wait_until("the standby has the table", || {
            standby
                .psql(&format!("SELECT to_regclass('{table}') IS NOT NULL"))
                .as_deref()
                == Ok("t")
        });
        let now = standby
            .psql("SELECT pid FROM pg_stat_wal_receiver")
            .unwrap();
        if timeout.is_some() {
            assert_ne!(now, receiver, "the control is cut");
        } else {
            assert_eq!(now, receiver, "the same walreceiver streams");
        }
        // The control's next walreceiver keeps the short timeout, which a loaded
        // machine can meet again.
        let cuts = standby.log().matches(cut).count();
        if timeout.is_some() {
            assert!(cuts >= 1, "the control is cut");
        } else {
            assert_eq!(cuts, 0, "not cut");
        }
    }
}

/// Once the walsenders of earlier clients are gone.
fn streaming_sender(server: &Server) -> i32 {
    let mut sender = String::new();
    wait_until("one client streams", || {
        sender = server
            .psql("SELECT pid FROM pg_stat_replication WHERE state = 'streaming'")
            .unwrap_or_default();
        !sender.is_empty() && !sender.contains('\n')
    });
    sender.parse().unwrap()
}

fn port_of(server: &Server) -> String {
    server.psql("SHOW port").unwrap()
}

#[test]
fn a_request_without_content_length_is_recorded() {
    use std::io::{Read as _, Write as _};
    let receiver = receiver::Receiver::start(|_, _| receiver::Reply::Status(200));
    let url = receiver.url();
    let address = url
        .trim_start_matches("http://")
        .trim_end_matches("/v1/metrics");
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(harness::LIMIT)).unwrap();
    stream
        .write_all(b"POST /v1/logs HTTP/1.1\r\nUser-Agent: pg_argus/0\r\n\r\n")
        .unwrap();
    let mut answer = [0_u8; 12];
    let read = stream.read(&mut answer).unwrap_or(0);
    assert_eq!(
        String::from_utf8_lossy(&answer[..read]),
        "HTTP/1.1 200",
        "the answer to a request without Content-Length"
    );
    assert_eq!(
        receiver.others(),
        [(String::from("/v1/logs"), String::from("pg_argus/0"))]
    );
}

fn point(name: &str, kind: points::Kind, request: u64, time: u64) -> points::Point {
    points::Point {
        name: name.to_owned(),
        kind,
        attributes: vec![(String::from("a"), String::from("1"))],
        start: 1,
        time,
        value: 1.0,
        arrived: time,
        request,
    }
}

#[test]
fn from_points_refuses_a_series_sent_twice_or_under_two_kinds() {
    use points::Kind::{Counter, Gauge};
    let control = [point("m", Gauge, 1, 10), point("m", Gauge, 2, 20)];
    let series = parity::from_points(&control, 0, u64::MAX).unwrap();
    assert_eq!(series.len(), 1, "{series:?}");
    let twice = [point("m", Gauge, 1, 10), point("m", Gauge, 1, 10)];
    let error = parity::from_points(&twice, 0, u64::MAX).unwrap_err();
    assert!(error.contains("twice"), "{error}");
    let kinds = [point("m", Gauge, 1, 10), point("m", Counter, 2, 20)];
    let error = parity::from_points(&kinds, 0, u64::MAX).unwrap_err();
    assert!(
        error.contains("Gauge") && error.contains("Counter"),
        "{error}"
    );
}

#[test]
fn plugin_series_are_excluded_from_parity() {
    let plugin = parity::key(
        "barman_cloud_cloudnative_pg_io_first_recoverability_point",
        &[],
    );
    assert!(parity::excluded(&plugin));
    assert!(!parity::excluded(&parity::key(
        "cnpg_pg_database_size_bytes",
        &[(String::from("datname"), String::from("app"))]
    )));
}

#[test]
fn a_sample_with_a_timestamp_parses() {
    let scrape = prom::parse("# TYPE m gauge\nm{a=\"b\"} 1.5 1700000000000\nn 2\n").unwrap();
    let values: Vec<(&str, f64)> = scrape
        .samples
        .iter()
        .map(|s| (s.name.as_str(), s.value))
        .collect();
    assert_eq!(values, [("m", 1.5), ("n", 2.0)]);
    assert!(prom::parse("m 1 x\n").is_err());
}
