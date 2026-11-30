//! The jobs of a collector (design section 6.8) and its deadlines (3.3), run by the
//! test launcher and collector of the hooks; cases that depend on recovery run on a standby too.
#![cfg(feature = "test-hooks")]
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
#![allow(
    unsafe_code,
    reason = "clock_gettime, to compare with the monotonic times of the hooks"
)]

mod harness;

use std::fs;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use harness::{Options, Server, kill, runs_in, wait_log, wait_until};

const SIGTERM: i32 = 15;

/// CLOCK_MONOTONIC, the clock of the hooks.
fn monotonic_ns() -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid timespec for the call to write.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) };
    assert_eq!(rc, 0);
    u64::try_from(now.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap()
}

#[derive(Clone)]
struct Job {
    name: &'static str,
    query: String,
    query_ms: u32,
    lock_ms: u32,
    settings: bool,
    flags: &'static str,
    predicate: Option<&'static str>,
}

fn job(name: &'static str, query: &str) -> Job {
    Job {
        name,
        query: query.to_owned(),
        query_ms: 10_000,
        lock_ms: 1_000,
        settings: false,
        flags: "",
        predicate: None,
    }
}

impl Job {
    fn timeouts(self, query_ms: u32, lock_ms: u32) -> Job {
        Job {
            query_ms,
            lock_ms,
            ..self
        }
    }

    fn settings(self) -> Job {
        Job {
            settings: true,
            ..self
        }
    }

    fn flags(self, flags: &'static str) -> Job {
        Job { flags, ..self }
    }

    fn predicate(self, predicate: &'static str) -> Job {
        Job {
            predicate: Some(predicate),
            ..self
        }
    }
}

struct Request<'a> {
    db: &'a str,
    role: &'a str,
    jobs: Vec<Job>,
    connect_ms: u32,
    run_ms: u32,
    hold_ms: u32,
    txn_timeout_ms: u32,
}

impl Request<'_> {
    fn jobs(jobs: Vec<Job>) -> Request<'static> {
        Request {
            db: "postgres",
            role: "argus",
            jobs,
            connect_ms: 60_000,
            run_ms: 120_000,
            hold_ms: 0,
            txn_timeout_ms: 0,
        }
    }
}

fn script(jobs: &[Job]) -> String {
    jobs.iter()
        .map(|job| {
            assert!(!job.query.contains(['\t', '\n']), "{}", job.query);
            format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                job.name,
                job.query_ms,
                job.lock_ms,
                u8::from(job.settings),
                job.flags,
                job.predicate.unwrap_or(""),
                job.query
            )
        })
        .collect()
}

fn collect(server: &Server, request: &Request<'_>) -> u32 {
    let run = server.psql(&format!(
        "SELECT collect('{}', '{}', $jobs${}$jobs$, {}, {}, {}, {})",
        request.db,
        request.role,
        script(&request.jobs),
        request.connect_ms,
        request.run_ms,
        request.hold_ms,
        request.txn_timeout_ms
    ));
    run.unwrap().parse().unwrap()
}

struct Run {
    lines: Vec<String>,
    exit: Option<String>,
}

fn prefix(run: u32) -> String {
    format!("pg_argus test: run {run} ")
}

fn finished(server: &Server, run: u32) -> Run {
    wait_log(server, &format!("{}launcher done", prefix(run)));
    let log = server.log();
    let lines: Vec<String> = log
        .lines()
        .filter(|line| line.contains(&prefix(run)))
        .map(str::to_owned)
        .collect();
    let pid = lines
        .iter()
        .find_map(|line| line.split_once("collector pid "))
        .map(|(_, pid)| pid.trim().to_owned());
    // The launcher learns of the exit before the postmaster logs it. The postmaster
    // writes the line in the same pass as the reap (`process_pm_child_exit`), and
    // takes a SIGHUP sent after the reap in a later pass: once its reload line is
    // there, so is the exit line, if the exit has one.
    let exit = pid.and_then(|pid| {
        let pattern = format!("background worker \"pg_argus collector\" (PID {pid}) exited");
        wait_until("the collector is reaped", || {
            !Path::new(&format!("/proc/{pid}")).exists()
        });
        let reload = "received SIGHUP, reloading configuration files";
        let before = server.log().matches(reload).count();
        server.psql("SELECT pg_reload_conf()").unwrap();
        wait_until("the postmaster's reload", || {
            server.log().matches(reload).count() > before
        });
        server
            .log()
            .lines()
            .find(|line| line.contains(&pattern))
            .map(str::to_owned)
    });
    Run { lines, exit }
}

impl Run {
    fn collector_pid(&self) -> String {
        self.lines
            .iter()
            .find_map(|line| line.split_once("collector pid "))
            .map(|(_, pid)| pid.trim().to_owned())
            .expect("the collector's PID")
    }

    fn has(&self, text: &str) -> bool {
        self.lines.iter().any(|line| line.contains(text))
    }

    fn job(&self, name: &str) -> Outcome {
        let marker = format!("job {name}: ");
        let line = self
            .lines
            .iter()
            .filter_map(|line| line.split_once(&marker))
            .map(|(_, rest)| rest)
            .find(|rest| rest.contains(" values="))
            .map(str::to_owned)
            .unwrap_or_else(|| panic!("no outcome of job {name}:\n{}", self.lines.join("\n")));
        Outcome::parse(&line)
    }

    fn ran(&self, name: &str) -> bool {
        self.has(&format!("job {name}: "))
    }

    /// Code 0 is logged below the level of the test servers, so no line is 0.
    fn exit_code(&self) -> u32 {
        self.exit.as_ref().map_or(0, |line| {
            line.rsplit_once("exit code ")
                .map(|(_, code)| code.trim().parse().unwrap())
                .unwrap()
        })
    }

    fn assert_ran(&self, name: &str, kind: &str) -> Outcome {
        let outcome = self.job(name);
        assert_eq!(outcome.kind, kind, "job {name}:\n{}", self.lines.join("\n"));
        outcome
    }
}

#[derive(Debug)]
struct Outcome {
    kind: String,
    rows: u64,
    ms: u64,
    peak: u64,
    checks: u64,
    values: String,
}

impl Outcome {
    fn parse(line: &str) -> Outcome {
        let (head, values) = line.split_once(" values=").expect("values");
        let mut words = head.split(' ');
        let mut kind = vec![];
        let field = |name: &str, words: &mut dyn Iterator<Item = &str>| -> u64 {
            let word = words.next().expect(name);
            word.strip_prefix(&format!("{name}="))
                .unwrap_or_else(|| panic!("{name} in {line}"))
                .parse()
                .unwrap()
        };
        let mut rest = vec![];
        for word in words.by_ref() {
            if word.starts_with("rows=") {
                rest.push(word);
                break;
            }
            kind.push(word);
        }
        let mut words = rest.into_iter().chain(words);
        Outcome {
            kind: kind.join(" "),
            rows: field("rows", &mut words),
            ms: field("ms", &mut words),
            peak: field("peak", &mut words),
            checks: field("checks", &mut words),
            values: values.to_owned(),
        }
    }
}

const SETUP: &str = r"
SET transaction_timeout = 0;
-- The sessions of the tests, not the collector, which runs as argus.
ALTER ROLE postgres SET transaction_timeout = 0;
CREATE ROLE argus NOLOGIN;
CREATE ROLE other NOLOGIN;
GRANT other TO argus;
CREATE TABLE public.t (a int);
GRANT SELECT, INSERT ON public.t TO argus;
CREATE SEQUENCE public.s;
GRANT USAGE ON SEQUENCE public.s TO argus;
CREATE FUNCTION public.become() RETURNS text LANGUAGE plpgsql
    AS $$BEGIN SET ROLE other; RETURN current_user; END$$;
CREATE DATABASE hang;
CREATE FUNCTION collect(text, text, text, int, int, int, int) RETURNS int
    LANGUAGE c STRICT AS 'pg_argus', 'pg_argus_test_collect_wrapper';
CREATE FUNCTION wire_run(text, text, text, bigint, bigint, bigint, int, int, text, bool) RETURNS int
    LANGUAGE c STRICT AS 'pg_argus', 'pg_argus_test_wire_wrapper';
CREATE FUNCTION collector_times() RETURNS text
    LANGUAGE c STRICT AS 'pg_argus', 'pg_argus_test_collector_times_wrapper';
";

/// No autovacuum, whose transactions would count in the WAL check.
const CONF: [&str; 1] = ["autovacuum = off"];

/// The job runner has no branch on recovery: the tests of a standby start (S8), of a
/// replayed lock and of the connect deadline run on a standby too.
fn primary(options: &Options) -> Server {
    let primary = Server::start(options);
    primary.psql(SETUP).unwrap();
    primary
}

fn servers(options: &Options) -> (Server, Server) {
    let primary = primary(options);
    let standby = primary.standby(options);
    wait_until("the standby has the role", || {
        standby
            .psql("SELECT count(*) FROM pg_roles WHERE rolname = 'argus'")
            .as_deref()
            == Ok("1")
    });
    (primary, standby)
}

fn options(lines: &[&str]) -> Options {
    let all: Vec<&str> = CONF.iter().chain(lines).copied().collect();
    Options::conf(&all)
}

fn in_recovery(server: &Server) -> bool {
    server.psql("SELECT pg_is_in_recovery()").as_deref() == Ok("t")
}

fn lsn(server: &Server) -> String {
    server.psql("SELECT pg_current_wal_insert_lsn()").unwrap()
}

fn transaction_records(server: &Server, from: &str, to: &str) -> String {
    let output = Command::new(server.bin().join("pg_waldump"))
        .arg("-p")
        .arg(server.data().join("pg_wal"))
        .args(["-s", from, "-e", to, "-r", "Transaction"])
        .env("LC_ALL", "C")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn read_only_jobs() -> Vec<Job> {
    let own_advisory_locks =
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()";
    vec![
        job("show", "SHOW server_version_num"),
        job(
            "plain",
            "SELECT count(*) > 0, pg_current_xact_id_if_assigned() IS NULL FROM pg_class",
        ),
        job(
            "sleep",
            "SELECT pg_sleep(0.2), pg_current_xact_id_if_assigned() IS NULL",
        ),
        job(
            "settings",
            "SELECT count(*) > 0, pg_current_xact_id_if_assigned() IS NULL FROM pg_settings",
        )
        .settings(),
        job("insert", "INSERT INTO public.t VALUES (1)"),
        job("after_insert", "SELECT 'next'"),
        job(
            "cte_insert",
            "WITH w AS (INSERT INTO public.t VALUES (1) RETURNING a) SELECT a FROM w",
        ),
        job("nextval", "SELECT nextval('public.s')"),
        job("after_nextval", "SELECT 'next'"),
        job("set", "SET work_mem = '77MB'"),
        job("after_set", "SELECT current_setting('work_mem')"),
        job("set_config", "SELECT set_config('work_mem', '99MB', false)"),
        job("after_set_config", "SELECT current_setting('work_mem')"),
        job("lock", "SELECT pg_advisory_lock(42)"),
        job("after_lock", own_advisory_locks),
        job("lock_abort", "SELECT pg_advisory_lock(43), 1 / 0"),
        job("after_lock_abort", own_advisory_locks),
        job("set_role", "SELECT set_config('role', 'other', false)"),
        job("set_role_in_function", "SELECT public.become()"),
        job(
            "session_authorization",
            "SELECT set_config('session_authorization', 'other', false)",
        ),
        job("after_set_role", "SELECT current_user, session_user"),
        job(
            "read_write",
            "SELECT set_config('transaction_read_only', 'off', false)",
        ),
        job("search_path", "SELECT current_setting('search_path')"),
        job(
            "job_settings",
            "SELECT current_setting('jit'), current_setting('max_parallel_workers_per_gather'), \
             current_setting('lock_timeout'), current_setting('transaction_timeout')",
        )
        .timeouts(3_000, 700),
        job(
            "settings_view",
            "SELECT current_setting('lock_timeout'), current_setting('transaction_timeout')",
        )
        .settings(),
        job("last", "SELECT 'last'"),
    ]
}

/// Design 6.8.
#[test]
fn jobs_read_and_refuse_on_a_primary_and_a_standby() {
    let (primary, standby) = servers(&options(&[]));
    // Without the restricted context, the role can take the other role.
    assert_eq!(
        primary
            .psql("SET ROLE argus; SET ROLE other; SELECT current_user")
            .as_deref(),
        Ok("SET\nSET\nother")
    );
    for server in [&primary, &standby] {
        let standby = in_recovery(server);
        let from = lsn(&primary);
        let run = finished(server, collect(server, &Request::jobs(read_only_jobs())));
        primary.psql("CHECKPOINT").unwrap();
        let to = lsn(&primary);
        let context = run.lines.join("\n");

        let version = server.psql("SHOW server_version_num").unwrap();
        assert_eq!(run.assert_ran("show", "ok").values, version, "{context}");
        assert_eq!(run.assert_ran("plain", "ok").values, "t|t");
        assert_eq!(run.assert_ran("sleep", "ok").values, "|t");
        assert_eq!(run.assert_ran("settings", "ok").values, "t|t");
        // A plain write cannot be opened as a cursor; the others fail in the
        // read-only transaction.
        run.assert_ran("insert", "error 42P11");
        run.assert_ran("cte_insert", "error 25006");
        run.assert_ran("nextval", "error 25006");
        run.assert_ran("set", "error 42P11");
        assert_eq!(run.assert_ran("after_set", "ok").values, "4MB");
        assert_eq!(run.assert_ran("set_config", "ok").values, "99MB");
        assert_eq!(run.assert_ran("after_set_config", "ok").values, "4MB");
        run.assert_ran("lock", "ok");
        assert_eq!(run.assert_ran("after_lock", "ok").values, "0");
        run.assert_ran("lock_abort", "error 22012");
        assert_eq!(run.assert_ran("after_lock_abort", "ok").values, "0");
        run.assert_ran("set_role", "denied");
        run.assert_ran("set_role_in_function", "denied");
        run.assert_ran("session_authorization", "denied");
        assert_eq!(run.assert_ran("after_set_role", "ok").values, "argus|argus");
        run.assert_ran("read_write", "error 25001");
        assert_eq!(
            run.assert_ran("search_path", "ok").values,
            "pg_catalog, public, pg_temp"
        );
        // Design 6.8 step 2, with the transaction timeout at twice the query
        // timeout.
        assert_eq!(
            run.assert_ran("job_settings", "ok").values,
            "off|0|700ms|6s"
        );
        // A query of the settings views sees the server's values.
        assert_eq!(run.assert_ran("settings_view", "ok").values, "0|0");
        for name in ["after_insert", "after_nextval", "last"] {
            run.assert_ran(name, "ok");
        }
        assert!(run.has("done"), "{context}");
        assert_eq!(run.exit_code(), 0, "{context}");
        if !standby {
            assert_eq!(transaction_records(&primary, &from, &to), "", "{context}");
        }
        server.assert_no_crash_restart();
    }

    // Control of the WAL check: a query that assigns an ID writes a commit
    // record. On the standby it fails.
    let from = lsn(&primary);
    let control = vec![job("xid", "SELECT txid_current()")];
    let run = finished(&primary, collect(&primary, &Request::jobs(control.clone())));
    run.assert_ran("xid", "ok");
    primary.psql("CHECKPOINT").unwrap();
    let records = transaction_records(&primary, &from, &lsn(&primary));
    assert_eq!(records.matches("COMMIT").count(), 1, "{records}");
    let run = finished(&standby, collect(&standby, &Request::jobs(control)));
    run.assert_ran("xid", "error 25006");
}

fn hold_table_lock<'s>(
    scope: &'s std::thread::Scope<'s, '_>,
    primary: &'s Server,
    seen_on: &Server,
    seconds: u32,
) {
    scope.spawn(move || {
        primary
            .psql(&format!(
                "SET transaction_timeout = 0; BEGIN; LOCK TABLE public.t IN ACCESS EXCLUSIVE MODE;
                 SELECT pg_sleep({seconds}); COMMIT;"
            ))
            .unwrap();
    });
    let held = |server: &Server| {
        server
            .psql(
                "SELECT count(*) FROM pg_locks WHERE relation = 'public.t'::regclass
                   AND mode = 'AccessExclusiveLock' AND granted",
            )
            .as_deref()
            == Ok("1")
    };
    wait_until("the lock is held", || held(primary));
    // The lock's WAL record reaches a standby once it is flushed, which a
    // switch does.
    primary.psql("SELECT pg_switch_wal()").unwrap();
    wait_until("the lock is seen", || held(seen_on));
}

/// Design 6.8.
#[test]
fn timeouts_end_a_job_and_the_next_one_runs() {
    let (primary, standby) = servers(&options(&["transaction_timeout = '1s'"]));
    for server in [&primary, &standby] {
        let run = std::thread::scope(|scope| {
            hold_table_lock(scope, &primary, server, 8);
            let jobs = vec![
                job("statement", "SELECT pg_sleep(30)").timeouts(500, 1_000),
                job("after_statement", "SELECT 'next'"),
                job("lock", "SELECT count(*) FROM public.t").timeouts(10_000, 300),
                job("after_lock", "SELECT 'next'"),
                // Longer than the server's transaction timeout: the job's
                // own one, 2 x 5 s, applies.
                job("long", "SELECT pg_sleep(2)").timeouts(5_000, 1_000),
                job("after_long", "SELECT 'next'"),
                // Control: a query of the settings views keeps the server's
                // transaction timeout, which ends the collector.
                job(
                    "settings_long",
                    "SELECT pg_sleep(2) FROM pg_settings LIMIT 1",
                )
                .settings(),
                job("never", "SELECT 'never'"),
            ];
            finished(server, collect(server, &Request::jobs(jobs)))
        });
        let context = run.lines.join("\n");
        let statement = run.assert_ran("statement", "timeout 57014");
        assert!(statement.ms >= 450, "{context}");
        let lock = run.assert_ran("lock", "timeout 55P03");
        assert!(lock.ms >= 250, "{context}");
        if harness::timing() {
            assert!((450..5_000).contains(&statement.ms), "{context}");
            assert!((250..5_000).contains(&lock.ms), "{context}");
        }
        run.assert_ran("long", "ok");
        for name in ["after_statement", "after_lock", "after_long"] {
            run.assert_ran(name, "ok");
        }
        assert!(!run.ran("settings_long") && !run.ran("never"), "{context}");
        assert_eq!(run.exit_code(), 1, "{context}");
        assert!(
            server
                .log()
                .contains("FATAL:  terminating connection due to transaction timeout"),
            "{context}"
        );
        server.assert_no_crash_restart();
    }
}

/// Design 6.8 steps 4 and 5, and 6.9.
#[test]
fn rows_are_converted_in_bounded_memory() {
    let server = &primary(&options(&[]));
    let wide: Vec<String> = (0..20).map(|_| "repeat('x', 10000)".to_owned()).collect();
    let jobs = vec![
        job(
            "types",
            "SELECT 1::int, 'a b'::text, NULL::text, 1.5::numeric, true, '{1,2}'::int[], \
             '2024-01-02'::date",
        ),
        job(
            "million",
            "SELECT g, repeat('x', 100) FROM generate_series(1, 1000000) g",
        )
        .timeouts(120_000, 1_000)
        .flags("keep=1"),
        job("cap", "SELECT g FROM generate_series(1, 5000) g").flags("cap=1500"),
        job("wide", &format!("SELECT {}", wide.join(", "))).flags("keep=0"),
        job("one", "SELECT 'x'").flags("keep=0"),
        job("predicate_true", "SELECT 'ran'").predicate("SELECT true"),
        job("predicate_null", "SELECT 1 / 0").predicate("SELECT NULL::bool"),
        job("predicate_error", "SELECT 'not run'").predicate("SELECT 1 / 0"),
        // Design 6.1: the value is read as CNPG reads it.
        job("predicate_no_row", "SELECT 1 / 0").predicate("SELECT true WHERE false"),
        job("predicate_int_one", "SELECT 'ran'").predicate("SELECT 1"),
        job("predicate_text_true", "SELECT 'ran'").predicate("SELECT 'True'::text"),
        job("predicate_type", "SELECT 'not run'").predicate("SELECT 1.0::float8"),
        // CNPG's driver hands every type it has no own rule for to
        // driver.Bool as text, oid as an integer, and bytea as bytes.
        job("predicate_bytea", "SELECT 'ran'").predicate("SELECT 'true'::bytea"),
        job("last", "SELECT 'last'"),
    ];
    let run = finished(server, collect(server, &Request::jobs(jobs)));
    let context = run.lines.join("\n");
    assert_eq!(
        run.assert_ran("types", "ok").values,
        "1|a b|NULL|1.5|t|{1,2}|2024-01-02"
    );
    let million = run.assert_ran("million", "ok");
    assert_eq!(million.rows, 1_000_000);
    assert_eq!(million.values, format!("1|{}", "x".repeat(100)));
    assert!(million.peak > 0 && million.peak < 8 << 20, "{context}");
    assert!(million.checks >= 1_000_000, "{context}");
    let cap = run.assert_ran("cap", "capped");
    assert_eq!(cap.rows, 1_500);
    // One row of 200 000 bytes has the checks of a small row, and one
    // more per 64 KiB.
    let one = run.assert_ran("one", "ok");
    let wide = run.assert_ran("wide", "ok");
    assert_eq!((one.rows, wide.rows), (1, 1));
    assert_eq!(wide.checks, one.checks + 200_000 / 65_536, "{context}");
    assert_eq!(run.assert_ran("predicate_true", "ok").values, "ran");
    assert_eq!(run.assert_ran("predicate_null", "ok").rows, 0);
    run.assert_ran("predicate_error", "error 22012");
    assert_eq!(run.assert_ran("predicate_no_row", "ok").rows, 0);
    assert_eq!(run.assert_ran("predicate_int_one", "ok").values, "ran");
    assert_eq!(run.assert_ran("predicate_text_true", "ok").values, "ran");
    run.assert_ran("predicate_type", "error 42804");
    assert_eq!(run.assert_ran("predicate_bytea", "ok").values, "ran");
    run.assert_ran("last", "ok");
    assert_eq!(run.exit_code(), 0, "{context}");
    server.assert_no_crash_restart();
}

/// Design S3: a text value converted to UTF-8 has an interrupt check per
/// 64 KiB piece of its conversion, on top of those of its raw size.
#[test]
fn conversion_checks_interrupts() {
    let server = &primary(&options(&[]));
    server
        .psql("CREATE DATABASE latin ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;")
        .unwrap();
    // The same raw size: chr(233) is one byte in LATIN1, and only it converts.
    let jobs = vec![
        job("ascii", "SELECT repeat('x', 1048576)").flags("keep=0"),
        job("latin", "SELECT repeat(chr(233), 1048576)").flags("keep=0"),
    ];
    let request = Request {
        db: "latin",
        ..Request::jobs(jobs)
    };
    let run = finished(server, collect(server, &request));
    let context = run.lines.join("\n");
    let ascii = run.assert_ran("ascii", "ok");
    let latin = run.assert_ran("latin", "ok");
    assert_eq!((ascii.rows, latin.rows), (1, 1), "{context}");
    assert!(
        latin.checks >= ascii.checks + 1_048_576 / 65_536,
        "{} checks converted, {} not: {context}",
        latin.checks,
        ascii.checks
    );
    assert_eq!(run.exit_code(), 0, "{context}");
    server.assert_no_crash_restart();
}

/// Design 3.3 and S3: the bound runs from the signal to the interrupt check that sees
/// it; the exit writes the FATAL line, which a stalled disk holds (3.1).
#[test]
fn sigterm_in_the_row_loop_ends_the_collector() {
    let server = &primary(&options(&[]));
    let jobs = vec![
        // 20 ms of work per row, 20 s for the batch.
        job("spin", "SELECT g FROM generate_series(1, 1000) g")
            .timeouts(600_000, 1_000)
            .flags("spin=20000,mark"),
        job("never", "SELECT 'never'"),
    ];
    let run = collect(server, &Request::jobs(jobs));
    wait_log(server, &format!("{}job spin: first row", prefix(run)));
    let pid = server
        .worker_pid("pg_argus collector")
        .expect("the collector");
    let sent = monotonic_ns();
    kill(pid, SIGTERM);
    wait_until("the collector ends", || !runs_in(pid, &server.data()));
    let run = finished(server, run);
    let context = run.lines.join("\n");
    let times = harness::State::parse(&server.psql("SELECT collector_times()").unwrap());
    let seen = times.n("die_seen_at");
    assert!(seen != 0, "no check saw the signal: {times:?}\n{context}");
    assert!(times.n("die_seen_row") >= 1, "{times:?}");
    let took = Duration::from_nanos(seen.saturating_sub(sent));
    if harness::timing() {
        assert!(took < Duration::from_millis(500), "{took:?}\n{context}");
    }
    assert_eq!(times.n("rows_after_die"), 0, "{times:?}");
    assert!(!run.ran("never"), "{context}");
    assert_eq!(run.exit_code(), 1, "{context}");
    server.assert_no_crash_restart();
}

fn deadline(run: &Run) -> (String, u64) {
    let line = run
        .lines
        .iter()
        .find_map(|line| line.split_once(" deadline "))
        .map(|(_, rest)| rest.to_owned())
        .unwrap_or_else(|| panic!("no deadline:\n{}", run.lines.join("\n")));
    // "connect passed 1503 ms after the start"
    let words: Vec<&str> = line.split(' ').collect();
    (words[0].to_owned(), words[2].parse().unwrap())
}

fn assert_ended_at(run: &Run, phase: &str, limit_ms: u64) {
    let context = run.lines.join("\n");
    let (found, ms) = deadline(run);
    assert_eq!(found, phase, "{context}");
    assert!(ms >= limit_ms, "{ms} ms\n{context}");
    if harness::timing() {
        assert!(
            (limit_ms..limit_ms + 1_000).contains(&ms),
            "{ms} ms\n{context}"
        );
    }
    assert!(run.has("collector stopped"), "{context}");
    assert_eq!(run.exit_code(), 1, "{context}");
    // S3: from the collector's receipt of SIGTERM to its exit; the postmaster's share
    // and what each process waited in are in the launcher's lines.
    let exit_ms: i64 = run
        .lines
        .iter()
        .find_map(|line| line.split_once(" ms after it"))
        .and_then(|(head, _)| head.rsplit(' ').next()?.parse().ok())
        .unwrap_or_else(|| panic!("no receipt time:\n{context}"));
    assert!(exit_ms >= 0, "{exit_ms} ms\n{context}");
    if harness::timing() {
        assert!((0..1_000).contains(&exit_ms), "{exit_ms} ms\n{context}");
    }
}

fn sleeping_job() -> Vec<Job> {
    vec![job("sleep", "SELECT pg_sleep(60)").timeouts(600_000, 1_000)]
}

/// Design 3.3.
#[test]
fn the_deadlines_end_the_collector() {
    let (primary, standby) = servers(&options(&[]));

    // A standby replays no lock on a database object (lock.c logs relation locks only),
    // so it waits before the connection there.
    let run = std::thread::scope(|scope| {
        scope.spawn(|| {
            primary
                .psql("BEGIN; ALTER DATABASE hang RENAME TO hang2; SELECT pg_sleep(6); ROLLBACK;")
                .unwrap();
        });
        wait_until("the database is locked", || {
            primary
                .psql(
                    "SELECT count(*) FROM pg_locks l JOIN pg_database d ON l.objid = d.oid
                      WHERE l.locktype = 'object' AND d.datname = 'hang'
                        AND l.mode = 'AccessExclusiveLock'",
                )
                .as_deref()
                == Ok("1")
        });
        let request = Request {
            db: "hang",
            connect_ms: 1_500,
            ..Request::jobs(vec![job("never", "SELECT 'never'")])
        };
        finished(&primary, collect(&primary, &request))
    });
    assert_ended_at(&run, "connect", 1_500);
    assert!(!run.ran("never"));
    // Control: without the lock the same request connects, so the end above came from
    // the lock. A first connection on a loaded machine can pass 1.5 s: up to three tries.
    let request = Request {
        db: "hang",
        connect_ms: 1_500,
        ..Request::jobs(vec![job("after", "SELECT current_database()")])
    };
    let mut connected = None;
    for attempt in 1..=3 {
        let run = finished(&primary, collect(&primary, &request));
        let ran = run.ran("after");
        eprintln!(
            "connect control, try {attempt}: ran {ran}, load {}",
            fs::read_to_string("/proc/loadavg")
                .unwrap_or_default()
                .trim()
        );
        if ran {
            connected = Some(run);
            break;
        }
        assert_ended_at(&run, "connect", 1_500);
    }
    let run = connected.expect("the control connects within 1.5 s in one of three tries");
    assert_eq!(run.assert_ran("after", "ok").values, "hang");

    for server in [&primary, &standby] {
        let held = Request {
            connect_ms: 1_500,
            hold_ms: 60_000,
            ..Request::jobs(vec![job("never", "SELECT 'never'")])
        };
        let run = finished(server, collect(server, &held));
        assert_ended_at(&run, "connect", 1_500);
        assert!(!run.ran("never"));

        let sleeping = Request {
            run_ms: 1_500,
            ..Request::jobs(sleeping_job())
        };
        let run = finished(server, collect(server, &sleeping));
        assert_ended_at(&run, "run", 1_500);
        assert!(!run.ran("sleep"));
        server.assert_no_crash_restart();
    }
}

struct Remove(Vec<PathBuf>);

impl Drop for Remove {
    fn drop(&mut self) {
        for file in &self.0 {
            let _ = fs::remove_file(file);
        }
    }
}

fn clock_file() -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "clock-{}-{}",
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::write(&path, 0_i64.to_ne_bytes()).unwrap();
    path
}

/// In place: a truncated file would make the mapping fault.
fn shift_clock(file: &Path, seconds: i64) {
    let file = fs::OpenOptions::new().write(true).open(file).unwrap();
    file.write_all_at(&seconds.to_ne_bytes(), 0).unwrap();
}

/// Design 3.4 (CLOCK_MONOTONIC) and 3.3.
#[test]
fn a_wall_clock_set_back_moves_no_deadline() {
    let shim = harness::preload("clockshim");
    let primary_clock = clock_file();
    let standby_clock = clock_file();
    // Declared first, so dropped last: after the servers that map the files.
    let _files = Remove(vec![
        shim.clone(),
        primary_clock.clone(),
        standby_clock.clone(),
    ]);
    let with_clock = |file: &Path| Options {
        env: vec![
            ("LD_PRELOAD".to_owned(), shim.display().to_string()),
            (
                "PG_ARGUS_TEST_CLOCK_FILE".to_owned(),
                file.display().to_string(),
            ),
        ],
        ..options(&[])
    };
    let primary = Server::start(&with_clock(&primary_clock));
    primary.psql(SETUP).unwrap();
    let standby = primary.standby(&with_clock(&standby_clock));
    wait_until("the standby has the role", || {
        standby
            .psql("SELECT count(*) FROM pg_roles WHERE rolname = 'argus'")
            .as_deref()
            == Ok("1")
    });

    for (server, clock) in [(&primary, &primary_clock), (&standby, &standby_clock)] {
        let timed = |run_ms| Request {
            run_ms,
            ..Request::jobs(vec![
                job("sleep", "SELECT pg_sleep(60)").timeouts(5_000, 1_000),
            ])
        };
        // Control: with the shim but no shift, the statement timer fires.
        let run = finished(server, collect(server, &timed(12_000)));
        let sleep_job = run.assert_ran("sleep", "timeout 57014");
        assert!(sleep_job.ms >= 4_900, "{sleep_job:?}");
        if harness::timing() {
            assert!((4_900..7_000).contains(&sleep_job.ms), "{sleep_job:?}");
        }

        // The shift must come before the timer would fire, 5 s after the start of the job;
        // the test sees the connection late on a loaded machine, so it shifts at once.
        let run = collect(server, &timed(8_000));
        let asked = Instant::now();
        wait_log(server, &format!("{}connected", prefix(run)));
        shift_clock(clock, -3_600);
        if harness::timing() {
            assert!(
                asked.elapsed() < Duration::from_secs(4),
                "the shift came {:?} after the start of the run",
                asked.elapsed()
            );
        }
        let run = finished(server, run);
        assert!(!run.ran("sleep"), "{}", run.lines.join("\n"));
        assert_ended_at(&run, "run", 8_000);
        shift_clock(clock, 0);

        // During the held connection: a deadline taken from the wall clock would then be an
        // hour away.
        let held = Request {
            connect_ms: 3_000,
            hold_ms: 60_000,
            ..Request::jobs(vec![job("never", "SELECT 'never'")])
        };
        let run = collect(server, &held);
        let asked = Instant::now();
        wait_log(server, &format!("{}collector pid", prefix(run)));
        shift_clock(clock, -3_600);
        if harness::timing() {
            assert!(
                asked.elapsed() < Duration::from_secs(3),
                "the shift came {:?} after the start",
                asked.elapsed()
            );
        }
        let run = finished(server, run);
        assert_ended_at(&run, "connect", 3_000);
        shift_clock(clock, 0);
        server.assert_no_crash_restart();
    }
}

/// Design S7.
#[test]
fn a_superuser_session_role_runs_nothing() {
    let server = &primary(&options(&[]));
    let request = Request {
        role: "postgres",
        ..Request::jobs(vec![job("never", "SELECT 'never'")])
    };
    let run = finished(server, collect(server, &request));
    let context = run.lines.join("\n");
    assert!(run.has("superuser session role, no job runs"), "{context}");
    assert!(!run.ran("never"), "{context}");
    assert_eq!(run.exit_code(), 0, "{context}");
    server.assert_no_crash_restart();
}

/// Design 6.8.
#[test]
fn an_error_at_commit_ends_the_collector() {
    let server = &primary(&options(&[]));
    let jobs = vec![
        job("first", "SELECT 'first'"),
        job("commit", "SELECT 'fails at commit'").flags("fail6"),
        job("never", "SELECT 'never'"),
    ];
    let run = finished(server, collect(server, &Request::jobs(jobs)));
    let context = run.lines.join("\n");
    run.assert_ran("first", "ok");
    assert!(run.has("job commit: exit"), "{context}");
    assert!(!run.ran("never"), "{context}");
    assert_eq!(run.exit_code(), 1, "{context}");
    server.assert_no_crash_restart();
}

/// Design 3.3: SIGTERM acts at the next interrupt check, also one inside an abort.
#[test]
fn sigterm_during_the_abort_of_a_job_ends_the_collector() {
    let server = &primary(&options(&[]));
    let jobs = vec![
        job("first", "SELECT 'first'"),
        job("fails", "SELECT 1 / 0").flags("term_abort"),
        job("never", "SELECT 'never'"),
    ];
    let run = finished(server, collect(server, &Request::jobs(jobs)));
    let context = run.lines.join("\n");
    run.assert_ran("first", "ok");
    assert!(!run.ran("never"), "{context}");
    assert_eq!(run.exit_code(), 1, "{context}");
    let log = server.log();
    assert!(
        log.contains("pg_argus test: SIGTERM sent during the abort"),
        "{log}"
    );
    assert!(
        log.contains(
            "FATAL:  terminating background worker \"pg_argus collector\" due to administrator command"
        ),
        "{log}"
    );
    server.assert_no_crash_restart();
}

/// 6.8 steps 1 and 2. Set for the session after the connection: a server value of
/// 1 ms would end the collector inside its own connection, which 3.3 allows.
#[test]
fn a_transaction_timeout_of_one_millisecond_ends_no_job() {
    let server = &primary(&options(&[]));
    let jobs = vec![
        job("plain", "SELECT 1"),
        job("slow_start", "SELECT 2").flags("slow_start"),
        job("sleep", "SELECT pg_sleep(0.1)"),
        job("last", "SELECT 'last'"),
    ];
    let request = Request {
        txn_timeout_ms: 1,
        ..Request::jobs(jobs)
    };
    let run = finished(server, collect(server, &request));
    let context = run.lines.join("\n");
    for name in ["plain", "slow_start", "sleep", "last"] {
        run.assert_ran(name, "ok");
    }
    assert!(
        run.has("job slow_start: the transaction timer fired"),
        "{context}"
    );
    assert_eq!(run.exit_code(), 0, "{context}");
    let pid = run.collector_pid();
    let log = server.log();
    assert!(
        !log.contains(&format!(
            "[{pid}] FATAL:  terminating connection due to transaction timeout"
        )),
        "{log}"
    );
    server.assert_no_crash_restart();
}

/// Design 3.3. A standby replays no lock on a database object, so a primary only.
#[test]
fn a_server_transaction_timeout_ends_a_connection_waiting_for_its_database() {
    let server = &primary(&options(&["transaction_timeout = '1s'"]));
    let release = server.data().parent().unwrap().join("release");
    let run = std::thread::scope(|scope| {
        let holder = scope.spawn(|| {
            // Bounded, so that a missing FATAL fails the test at its wait.
            server.psql(&format!(
                "BEGIN; ALTER DATABASE hang RENAME TO hang2;
                 DO $do$ DECLARE stop timestamptz := clock_timestamp() + interval '{} s';
                 BEGIN
                   WHILE pg_stat_file('{}', true) IS NULL LOOP
                     IF clock_timestamp() > stop THEN
                       RAISE EXCEPTION 'the release file was never written';
                     END IF;
                     PERFORM pg_sleep(0.01);
                   END LOOP;
                 END $do$;
                 ROLLBACK;",
                2 * harness::LIMIT.as_secs(),
                release.display()
            ))
        });
        wait_until("the database is locked", || {
            server
                .psql(
                    "SELECT count(*) FROM pg_locks l JOIN pg_database d ON l.objid = d.oid
                      WHERE l.locktype = 'object' AND d.datname = 'hang'
                        AND l.mode = 'AccessExclusiveLock'",
                )
                .as_deref()
                == Ok("1")
        });
        let request = Request {
            db: "hang",
            connect_ms: 60_000,
            ..Request::jobs(vec![job("never", "SELECT 'never'")])
        };
        let number = collect(server, &request);
        let started = format!("{}collector pid ", prefix(number));
        wait_log(server, &started);
        let log = server.log();
        let pid = log
            .lines()
            .find_map(|line| line.split_once(&started))
            .map(|(_, pid)| pid.trim().to_owned())
            .unwrap();
        wait_log(
            server,
            &format!("[{pid}] FATAL:  terminating connection due to transaction timeout"),
        );
        fs::write(&release, "").unwrap();
        holder.join().unwrap().unwrap();
        finished(server, number)
    });
    let context = run.lines.join("\n");
    assert!(!run.has("connected"), "{context}");
    assert!(!run.ran("never"), "{context}");
    assert_eq!(run.exit_code(), 1, "{context}");
    server.assert_no_crash_restart();
}

/// A run of the real collector over its segment and queue (design 3.3).
struct Wire<'a> {
    db: &'a str,
    role: &'a str,
    yaml: String,
    max_rows: i64,
    max_bytes: i64,
    max_label: i64,
    query_ms: i32,
    run_budget_ms: i32,
    application_name: &'a str,
    exit_before_attach: bool,
}

fn wire<'a>(db: &'a str, yaml: &str) -> Wire<'a> {
    Wire {
        db,
        role: "argus",
        yaml: yaml.to_owned(),
        max_rows: 10_000,
        max_bytes: 16 << 20,
        max_label: 1024,
        query_ms: 10_000,
        run_budget_ms: 60_000,
        application_name: "pg_argus",
        exit_before_attach: false,
    }
}

fn wire_start(server: &Server, wire: &Wire<'_>) -> u32 {
    let run = server.psql(&format!(
        "SELECT wire_run('{}', '{}', $yaml${}$yaml$, {}, {}, {}, {}, {}, '{}', {})",
        wire.db,
        wire.role,
        wire.yaml,
        wire.max_rows,
        wire.max_bytes,
        wire.max_label,
        wire.query_ms,
        wire.run_budget_ms,
        wire.application_name,
        wire.exit_before_attach
    ));
    run.unwrap().parse().unwrap()
}

struct WireRun {
    lines: Vec<String>,
}

#[derive(Debug)]
struct WireJob {
    outcome: String,
    series: u64,
    labels: String,
    /// label, label_too_long, conversion, duplicate.
    dropped: String,
    replaced: u64,
}

fn wire_finished(server: &Server, run: u32) -> WireRun {
    let prefix = format!("pg_argus test: wire {run} ");
    wait_log(server, &format!("{prefix}launcher done"));
    let lines = server
        .log()
        .lines()
        .filter(|line| line.contains(&prefix))
        .map(str::to_owned)
        .collect();
    WireRun { lines }
}

impl WireRun {
    fn context(&self) -> String {
        self.lines.join("\n")
    }

    /// The text after `marker` in the first line that has it.
    fn after(&self, marker: &str) -> &str {
        self.lines
            .iter()
            .find_map(|line| line.split_once(marker).map(|(_, rest)| rest))
            .unwrap_or_else(|| panic!("no \"{marker}\":\n{}", self.context()))
    }

    fn field<'a>(text: &'a str, name: &str) -> &'a str {
        text.split(' ')
            .find_map(|word| word.strip_prefix(&format!("{name}=")))
            .unwrap_or_else(|| panic!("{name} in {text}"))
    }

    fn job(&self, name: &str) -> WireJob {
        let rest = self.after(&format!(" job {name}: "));
        let (outcome, _) = rest.split_once(" series=").unwrap();
        WireJob {
            outcome: outcome.to_owned(),
            series: Self::field(rest, "series").parse().unwrap(),
            labels: Self::field(rest, "labels").to_owned(),
            dropped: Self::field(rest, "dropped").to_owned(),
            replaced: Self::field(rest, "replaced").parse().unwrap(),
        }
    }

    fn received(&self, name: &str) -> u64 {
        Self::field(self.after(" received "), name).parse().unwrap()
    }
}

/// A label column and a gauge for each query key.
fn gauges(queries: &[(&str, &str)]) -> String {
    queries
        .iter()
        .map(|(key, sql)| {
            format!(
                "{key}:\n  query: \"{sql}\"\n  metrics:\n    - l: {{usage: LABEL}}\n    - v: {{usage: GAUGE}}\n"
            )
        })
        .collect()
}

/// Design 3.3.
#[test]
fn a_run_streams_results_over_the_queue() {
    let server = &primary(&options(&[]));
    let yaml = gauges(&[
        ("a_first", "SELECT 'x' AS l, 1 AS v FROM pg_sleep(1)"),
        ("b_second", "SELECT 'y' AS l, 2.5::float8 AS v"),
    ]);
    let run = wire_finished(server, wire_start(server, &wire("postgres", &yaml)));
    let context = run.context();
    assert_eq!(
        (run.received("results"), run.received("ends")),
        (2, 2),
        "{context}"
    );
    let first = run.job("a_first");
    let second = run.job("b_second");
    assert_eq!(
        (first.outcome.as_str(), first.series),
        ("ok", 1),
        "{context}"
    );
    assert_eq!(
        (second.outcome.as_str(), second.series),
        ("ok", 1),
        "{context}"
    );
    assert_eq!(
        (first.labels.as_str(), second.labels.as_str()),
        ("78", "79")
    );
    // The launcher polled while the first job slept, and no poll waited.
    assert!(run.received("pending_polls") >= 1, "{context}");
    if harness::timing() {
        assert!(run.received("longest_poll_ms") < 100, "{context}");
    }
    wait_until("the collector has exited", || {
        server
            .psql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_argus collector'")
            .as_deref()
            == Ok("0")
    });
    assert!(
        !server.log().contains("\"pg_argus collector\" (PID"),
        "an exit code other than 0:\n{}",
        server.log()
    );
    server.assert_no_crash_restart();
}

/// Design 3.3.
#[test]
fn a_collector_that_dies_before_attaching_is_seen_at_once() {
    let server = &primary(&options(&[]));
    let yaml = gauges(&[
        ("a", "SELECT 'x' AS l, 1 AS v"),
        ("b", "SELECT 'y' AS l, 2 AS v"),
    ]);
    let request = Wire {
        exit_before_attach: true,
        ..wire("postgres", &yaml)
    };
    let run = wire_finished(server, wire_start(server, &request));
    let context = run.context();
    let detached: u64 = run
        .after(" detached ")
        .split(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    if harness::timing() {
        assert!(detached < 1_000, "{context}");
    }
    assert_eq!(
        (run.received("results"), run.received("ends")),
        (0, 0),
        "{context}"
    );
    assert_eq!(run.job("a").outcome, "error", "{context}");
    assert_eq!(run.job("b").outcome, "error", "{context}");
    server.assert_no_crash_restart();
}

/// Design 3.3 step 5: the first job outlasts the budget, so no further job starts.
#[test]
fn jobs_past_the_run_budget_are_skipped() {
    let server = &primary(&options(&[]));
    let yaml = gauges(&[
        ("a_first", "SELECT 'x' AS l, 1 AS v FROM pg_sleep(2)"),
        ("b_second", "SELECT 'y' AS l, 2 AS v"),
        ("c_third", "SELECT 'z' AS l, 3 AS v"),
    ]);
    let request = Wire {
        run_budget_ms: 2_000,
        ..wire("postgres", &yaml)
    };
    let run = wire_finished(server, wire_start(server, &request));
    let context = run.context();
    assert_eq!(
        (run.received("results"), run.received("ends")),
        (3, 3),
        "{context}"
    );
    let first = run.job("a_first");
    assert_eq!(
        (first.outcome.as_str(), first.series),
        ("ok", 1),
        "{context}"
    );
    for name in ["b_second", "c_third"] {
        let job = run.job(name);
        assert_eq!(
            (job.outcome.as_str(), job.series),
            ("skipped run_budget", 0),
            "{name}: {context}"
        );
    }
    server.assert_no_crash_restart();
}

/// Design 3.3 step 4 and S7: the real collector of a superuser session role runs no job.
#[test]
fn the_collector_of_a_superuser_role_skips_every_job() {
    let server = &primary(&options(&[]));
    let yaml = gauges(&[
        ("a", "SELECT 'x' AS l, 1 AS v"),
        ("b", "SELECT 'y' AS l, 2 AS v"),
    ]);
    let request = Wire {
        role: "postgres",
        ..wire("postgres", &yaml)
    };
    let run = wire_finished(server, wire_start(server, &request));
    let context = run.context();
    assert_eq!(
        (run.received("results"), run.received("ends")),
        (2, 2),
        "{context}"
    );
    for name in ["a", "b"] {
        let job = run.job(name);
        assert_eq!(
            (job.outcome.as_str(), job.series),
            ("skipped superuser", 0),
            "{name}: {context}"
        );
    }
    server.assert_no_crash_restart();
}

/// Design 3.3 step 3: `pg_stat_activity` shows the collector with its name.
#[test]
fn the_collector_session_has_the_application_name() {
    let server = &primary(&options(&[]));
    let yaml = gauges(&[(
        "a",
        "SELECT application_name AS l, 1 AS v FROM pg_stat_activity \
         WHERE pid = pg_backend_pid() AND backend_type = 'pg_argus collector'",
    )]);
    let request = Wire {
        application_name: "argus test name",
        ..wire("postgres", &yaml)
    };
    let run = wire_finished(server, wire_start(server, &request));
    let context = run.context();
    let job = run.job("a");
    assert_eq!((job.outcome.as_str(), job.series), ("ok", 1), "{context}");
    let hex: String = "argus test name"
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(job.labels, hex, "{context}");
    server.assert_no_crash_restart();
}

/// Design 6.1: CNPG reads the predicate's rows to the end.
#[test]
fn a_predicate_failing_after_its_first_batch_is_an_error() {
    let server = &primary(&options(&[]));
    let yaml = "p:\n  query: \"SELECT 'x' AS l, 1 AS v\"\n  predicate_query: \"SELECT g = 1 OR 1/(g-1500) > 0 FROM generate_series(1,2000) g\"\n  metrics:\n    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n";
    let run = wire_finished(server, wire_start(server, &wire("postgres", yaml)));
    let job = run.job("p");
    assert_eq!(job.outcome, "error 22012", "{}", run.context());
    assert_eq!(job.series, 0);
    server.assert_no_crash_restart();
}

/// Design 6.8 and 4.3.
#[test]
fn row_and_byte_caps_give_capped() {
    let server = &primary(&options(&[]));
    let yaml = "rows:\n  query: \"SELECT g AS v FROM generate_series(1, 6) g\"\n  metrics:\n    - v: {usage: GAUGE}\n\
                bytes:\n  query: \"SELECT 1 AS v, repeat('x', 2000) AS big\"\n  metrics:\n    - v: {usage: GAUGE}\n    - big: {usage: DISCARD}\n\
                fits:\n  query: \"SELECT g AS v FROM generate_series(1, 5) g\"\n  metrics:\n    - v: {usage: GAUGE}\n";
    let request = Wire {
        max_rows: 5,
        max_bytes: 1024,
        ..wire("postgres", yaml)
    };
    let run = wire_finished(server, wire_start(server, &request));
    let context = run.context();
    let rows = run.job("rows");
    let bytes = run.job("bytes");
    assert_eq!(
        (rows.outcome.as_str(), rows.series),
        ("capped", 0),
        "{context}"
    );
    assert_eq!(
        (bytes.outcome.as_str(), bytes.series),
        ("capped", 0),
        "{context}"
    );
    let fits = run.job("fits");
    assert_eq!((fits.outcome.as_str(), fits.series), ("ok", 1), "{context}");
    server.assert_no_crash_restart();
}

/// Design 6.8 step 5 and 4.3.
#[test]
fn a_long_label_is_rejected_before_detoast() {
    let server = &primary(&options(&[]));
    server
        .psql(
            "CREATE TABLE public.labels (l text, v int, pad text);
             ALTER TABLE public.labels ALTER l SET STORAGE EXTERNAL;
             ALTER TABLE public.labels ALTER pad SET STORAGE PLAIN;
             ALTER TABLE public.labels SET (toast_tuple_target = 128);
             -- The padding takes the row past the threshold at which the
             -- toaster starts.
             INSERT INTO public.labels VALUES
                 (repeat('x', 2000), 1, repeat('p', 100)), ('short', 2, '');
             GRANT SELECT ON public.labels TO argus;",
        )
        .unwrap();
    // Out of line: only its toast pointer is in the row.
    let toast = server
        .psql("SELECT reltoastrelid::regclass FROM pg_class WHERE relname = 'labels'")
        .unwrap();
    let chunks: u32 = server
        .psql(&format!("SELECT count(*) FROM {toast}"))
        .unwrap()
        .parse()
        .unwrap();
    assert!(chunks > 0, "{toast}");
    let yaml = gauges(&[("long", "SELECT l, v FROM public.labels ORDER BY v")]);
    let run = wire_finished(server, wire_start(server, &wire("postgres", &yaml)));
    let context = run.context();
    let job = run.job("long");
    assert_eq!(job.outcome, "ok", "{context}");
    assert_eq!(job.series, 1, "{context}");
    assert_eq!(job.labels, "73686f7274", "{context}");
    assert_eq!(job.dropped, "0,1,0,0", "{context}");
    assert!(
        server
            .log()
            .contains("pg_argus test: label rejected before detoast"),
        "{context}"
    );
    server.assert_no_crash_restart();
}

/// Design 6.3.
#[test]
fn text_is_converted_to_utf8() {
    let server = &primary(&options(&[]));
    server
        .psql(
            "CREATE DATABASE latin ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;
             CREATE DATABASE ascii ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;",
        )
        .unwrap();
    let latin = gauges(&[("latin", "SELECT chr(233) AS l, 1 AS v")]);
    let run = wire_finished(server, wire_start(server, &wire("latin", &latin)));
    let job = run.job("latin");
    assert_eq!(job.outcome, "ok", "{}", run.context());
    assert_eq!(
        (job.labels.as_str(), job.replaced),
        ("c3a9", 0),
        "{}",
        run.context()
    );
    let ascii = gauges(&[(
        "ascii",
        "SELECT convert_from(decode('ff', 'hex'), 'SQL_ASCII') AS l, 1 AS v",
    )]);
    let run = wire_finished(server, wire_start(server, &wire("ascii", &ascii)));
    let job = run.job("ascii");
    assert_eq!(job.outcome, "ok", "{}", run.context());
    assert_eq!(
        (job.labels.as_str(), job.replaced),
        ("efbfbd", 1),
        "{}",
        run.context()
    );
    server.assert_no_crash_restart();
}

/// Design 6.3: `MULE_INTERNAL` has no conversion to UTF-8, and the EUC_JP
/// user-defined area no mapping to Unicode. 19 has no `MULE_INTERNAL`.
#[test]
fn an_unconvertible_label_drops_the_row() {
    let server = &primary(&options(&[]));
    let version: u32 = server
        .psql("SHOW server_version_num")
        .unwrap()
        .parse()
        .unwrap();
    // 0x81 0xe9 is the LATIN1 e acute in MULE_INTERNAL.
    let mut cases = vec![("eucjp", "EUC_JP", "f5a1")];
    if version < 190_000 {
        cases.push(("mule", "MULE_INTERNAL", "81e9"));
    }
    for (db, encoding, hex) in cases {
        server
            .psql(&format!(
                "CREATE DATABASE {db} ENCODING '{encoding}' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;"
            ))
            .unwrap();
        let sql = format!(
            "SELECT convert_from(decode('{hex}', 'hex'), '{encoding}') AS l, 1 AS v UNION ALL SELECT 'a', 2"
        );
        let yaml = gauges(&[(db, sql.as_str())]);
        let run = wire_finished(server, wire_start(server, &wire(db, &yaml)));
        let context = run.context();
        let job = run.job(db);
        assert_eq!(job.outcome, "ok", "{context}");
        assert_eq!(
            (job.series, job.labels.as_str(), job.dropped.as_str()),
            (1, "61", "1,0,0,0"),
            "{context}"
        );
    }
    server.assert_no_crash_restart();
}

/// Design S4.
#[test]
fn drop_database_ends_a_collector_on_19() {
    let server = &primary(&options(&[]));
    server.psql("CREATE DATABASE doomed").unwrap();
    let yaml = "sleep:\n  query: \"SELECT 1 AS v FROM pg_sleep(30)\"\n  metrics:\n    - v: {usage: GAUGE}\n";
    let request = Wire {
        query_ms: 60_000,
        ..wire("doomed", yaml)
    };
    let run = wire_start(server, &request);
    wait_log(server, &format!("pg_argus test: wire {run} connected"));
    let start = Instant::now();
    let dropped = server.psql("\\set VERBOSITY verbose\nDROP DATABASE doomed");
    let took = start.elapsed();
    if cfg!(feature = "pg19") {
        assert!(dropped.is_ok(), "{dropped:?}");
        if harness::timing() {
            assert!(took < Duration::from_secs(5), "{took:?}");
        }
        let finished = wire_finished(server, run);
        assert_eq!(
            finished.job("sleep").outcome,
            "error",
            "{}",
            finished.context()
        );
    } else {
        let error = dropped.unwrap_err();
        assert!(error.contains("55006"), "{error}");
        let finished = wire_finished(server, run);
        assert_eq!(
            finished.job("sleep").outcome,
            "ok",
            "{}",
            finished.context()
        );
        server.psql("DROP DATABASE doomed").unwrap();
    }
    server.assert_no_crash_restart();
}

/// A barrier pending when a job's cancel is checked: `ProcessInterrupts` raises the
/// cancel first and clears `InterruptPending`, so no later check of the run sees
/// the barrier. The collector absorbs it after the job's abort, before the next job
/// (3.1); the hook makes the two meet at one check, and the next job's hook logs
/// whether a barrier is still pending when it starts. That job waits for an advisory
/// lock that the dropping session releases only after its DROP, so the DROP must end
/// while the collector still runs.
#[test]
fn a_barrier_pending_at_the_cancel_of_a_job_is_absorbed() {
    let server = &primary(&options(&[]));
    server.psql("CREATE DATABASE victim").unwrap();
    let go = server.data().parent().unwrap().join("go");
    let jobs = vec![
        job("collide", "SELECT 1").flags("collide"),
        job("after", "SELECT pg_advisory_lock_shared(42)")
            .timeouts(300_000, 300_000)
            .flags("barrier"),
    ];
    let request = Request::jobs(jobs);
    let dropper = std::thread::scope(|scope| {
        let dropper = scope.spawn(|| {
            server.psql(&format!(
                "SELECT pg_advisory_lock(42);
                 SELECT collect('{}', '{}', $jobs${}$jobs$, {}, {}, {}, {});
                 DO $do$ DECLARE n int := 0; BEGIN
                   WHILE pg_stat_file('{}', true) IS NULL LOOP
                     PERFORM pg_sleep(0.01);
                     n := n + 1;
                     IF n > {} THEN RAISE EXCEPTION 'no go'; END IF;
                   END LOOP;
                 END $do$;
                 SET statement_timeout = '{}s';
                 DROP DATABASE victim;
                 SELECT pg_advisory_unlock(42);",
                request.db,
                request.role,
                script(&request.jobs),
                request.connect_ms,
                request.run_ms,
                request.hold_ms,
                request.txn_timeout_ms,
                go.display(),
                harness::LIMIT.as_millis() / 10,
                harness::LIMIT.as_secs()
            ))
        });
        wait_log(server, "job collide: interrupts held");
        fs::write(&go, "").unwrap();
        dropper.join().unwrap()
    });
    // Without the absorption the DROP waits for the collector, and the collector
    // for the DROP's session, until a deadline ends one of them: the hook's lines
    // decide, whichever ends first.
    let log = server.log();
    assert!(log.contains("job collide: barrier pending true"), "{log}");
    assert!(log.contains("job after: barrier pending false"), "{log}");
    let output = dropper.unwrap_or_else(|error| panic!("{error}"));
    let run: u32 = output.lines().nth(1).unwrap().parse().unwrap();
    let run = finished(server, run);
    let context = run.lines.join("\n");
    assert!(output.contains("DROP DATABASE"), "{output}");
    assert!(run.job("collide").kind.ends_with("57014"), "{context}");
    run.assert_ran("after", "ok");
    server.assert_no_crash_restart();
}
