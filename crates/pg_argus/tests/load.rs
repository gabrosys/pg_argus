//! Loading the library, its settings, and an allocation that fails. The package
//! tests need `cargo pgrx package` output in `PG_ARGUS_PACKAGE`; CI runs them.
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
use std::sync::atomic::{AtomicU32, Ordering};

use harness::{Options, SIGHUP, Server, append, exports_hooks, library, package, wait_until};

/// Appends `text` and signals the postmaster, without waiting for the reload.
fn signal_reload(server: &mut Server, text: &str) {
    append(&server.data().join("postgresql.conf"), &format!("{text}\n"));
    server.kill_postmaster(SIGHUP);
}

/// Returns once the postmaster has read `line`: a marker setting written with it
/// shows in a new session after that reload only, so a later write cannot reach
/// the same reload.
fn set_and_reload(server: &mut Server, line: &str) {
    static MARKS: AtomicU32 = AtomicU32::new(0);
    let mark = MARKS.fetch_add(1, Ordering::Relaxed).to_string();
    signal_reload(server, &format!("{line}\nload_test.reload_mark = {mark}"));
    wait_setting(server, "load_test.reload_mark", &mark);
}

fn wait_setting(server: &Server, name: &str, value: &str) {
    wait_until(&format!("{name} is {value}"), || {
        server.psql(&format!("SHOW {name}")).as_deref() == Ok(value)
    });
}

fn load_without_preload(package: bool) {
    let server = Server::start(&Options {
        package,
        ..Options::conf(&["shared_preload_libraries = ''"])
    });
    let refused = "55000 pg_argus must be loaded via \"shared_preload_libraries\"";
    let statements = if package {
        vec![
            "LOAD 'pg_argus';",
            "LOAD 'pg_argus';",
            "CREATE EXTENSION pg_argus;",
        ]
    } else {
        vec!["LOAD 'pg_argus';", "LOAD 'pg_argus';"]
    };
    let mut script =
        String::from("\\set ON_ERROR_STOP off\nSELECT pg_backend_pid() AS pid \\gset\n");
    for statement in &statements {
        script.push_str(statement);
        script.push_str("\n\\echo :LAST_ERROR_SQLSTATE :LAST_ERROR_MESSAGE\n");
        script.push_str("\\echo :ERROR\n");
    }
    script.push_str("SELECT pg_backend_pid() = :pid;\n");
    script.push_str("SELECT count(*) FROM pg_extension WHERE extname = 'pg_argus';\n");
    let expected = format!(
        "{}t\n0",
        format!("{refused}\ntrue\n").repeat(statements.len())
    );
    assert_eq!(server.psql(&script), Ok(expected));
    assert!(server.postmaster_alive());
    server.assert_no_crash_restart();
}

#[test]
fn load_without_preload_fails() {
    load_without_preload(false);
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn the_package_without_preload_fails() {
    load_without_preload(true);
}

fn load_with_preload(package: bool) {
    let mut server = Server::start(&Options {
        package,
        ..Options::default()
    });
    wait_setting(&server, "pg_argus.enabled", "on");
    let loaded = server.psql("LOAD 'pg_argus'");
    assert_eq!(loaded.as_deref(), Ok("LOAD"));
    if package {
        let created = server.psql("CREATE EXTENSION pg_argus");
        assert_eq!(created.as_deref(), Ok("CREATE EXTENSION"));
        let extensions =
            server.psql("SELECT count(*) FROM pg_extension WHERE extname = 'pg_argus'");
        assert_eq!(extensions.as_deref(), Ok("1"));
    }
    for (statement, error) in [
        (
            "SET pg_argus.enabled = off;",
            "ERROR:  55P02: parameter \"pg_argus.enabled\" cannot be changed now",
        ),
        (
            "SET pg_argus.missing = 1;",
            "ERROR:  42602: invalid configuration parameter name \"pg_argus.missing\"",
        ),
    ] {
        let found = server
            .psql(&format!("\\set VERBOSITY verbose\n{statement}"))
            .expect_err(statement);
        assert!(found.lines().any(|line| line.ends_with(error)), "{found}");
    }
    set_and_reload(&mut server, "pg_argus.enabled = off");
    wait_setting(&server, "pg_argus.enabled", "off");
    server.assert_no_crash_restart();
}

#[test]
fn load_with_preload_works() {
    load_with_preload(false);
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn the_package_with_preload_works() {
    load_with_preload(true);
}

fn has_hook_settings(library: &std::path::Path) -> bool {
    let name = b"pg_argus.test_";
    fs::read(library)
        .unwrap()
        .windows(name.len())
        .any(|window| window == name)
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn the_package_has_no_test_hooks() {
    let (package, _) = package();
    assert!(!exports_hooks(&package));
    assert!(!has_hook_settings(&package));
}

/// Also the control of the test above: both checks find the hooks of a library that
/// has them.
#[test]
fn the_library_has_hooks_with_the_feature_only() {
    let hooks = cfg!(feature = "test-hooks");
    assert_eq!(exports_hooks(&library()), hooks);
    assert_eq!(has_hook_settings(&library()), hooks);
}

#[cfg(feature = "test-hooks")]
mod hooks {
    use super::*;
    use harness::{start_worker, wait_log};

    fn failed_allocation(worker: &str, size: u64) {
        let server = Server::start(&Options::default());
        start_worker(&server, worker);
        wait_log(&server, &format!("background worker \"{worker}\" (PID "));
        let log = server.log();
        assert!(log.contains("FATAL:  pg_argus: out of memory"), "{log}");
        let detail = format!("DETAIL:  Failed on request of size {size}.");
        assert!(log.contains(&detail), "{log}");
        let exit = log
            .lines()
            .find(|line| line.contains("background worker \""));
        assert!(exit.unwrap().ends_with("exited with exit code 1"), "{log}");
        server.assert_no_crash_restart();
        assert_eq!(server.psql("SELECT 1").as_deref(), Ok("1"));
    }

    /// No setting of overcommit gives 2^62 bytes, more than the address space.
    #[test]
    fn an_allocation_that_the_system_refuses_is_fatal() {
        failed_allocation("pg_argus_test_huge_alloc_main", 1 << 62);
    }

    #[test]
    fn a_reload_makes_no_allocation() {
        let mut server = Server::start(&Options::default());
        set_and_reload(&mut server, "pg_argus.test_fail_postmaster_alloc = on");
        wait_setting(&server, "pg_argus.test_fail_postmaster_alloc", "on");
        set_and_reload(&mut server, "pg_argus.enabled = off");
        wait_setting(&server, "pg_argus.enabled", "off");
        set_and_reload(&mut server, "pg_argus.enabled = on");
        wait_setting(&server, "pg_argus.enabled", "on");
        set_and_reload(&mut server, "pg_argus.enabled = 42x");
        wait_log(
            &server,
            "parameter \"pg_argus.enabled\" requires a Boolean value",
        );
        assert!(server.postmaster_alive());
        server.assert_no_crash_restart();

        // Control: the allocations do fail, and an assign hook that makes one
        // ends the postmaster.
        set_and_reload(&mut server, "pg_argus.enabled = on");
        server.expect_crash();
        signal_reload(&mut server, "pg_argus.test_alloc_in_hook = on");
        wait_until("the postmaster ends", || !server.postmaster_alive());
        let fatal = format!(
            "postmaster [{}] FATAL:  pg_argus: out of memory",
            server.postmaster()
        );
        assert!(server.log().contains(&fatal), "{}", server.log());
    }
}
