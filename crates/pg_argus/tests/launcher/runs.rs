//! Collector runs of the launcher (design sections 3.2, 3.3, 6.8, 6.9).

use super::plan::{
    EVENT, cluster, gauge, outcome, query_dir, reload, series, wait_observed, write,
};
use super::*;
use harness::wait_until_within;

const SIGTERM: i32 = 15;

/// The PID of a collector that waits in `pg_sleep`.
fn sleeping_collector(server: &Server) -> i32 {
    let query = "SELECT pid FROM pg_stat_activity
                 WHERE backend_type = 'pg_argus collector' AND wait_event = 'PgSleep'";
    let mut pid = 0;
    wait_until_within(Duration::from_secs(20), "a collector in pg_sleep", || {
        pid = sql(server, query)
            .lines()
            .next()
            .and_then(|l| l.parse().ok())
            .unwrap_or(0);
        pid != 0
    });
    pid
}

fn alive(pid: i32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

#[test]
fn the_launcher_ends_its_collectors_when_it_ends() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &gauge("sleep", "SELECT 1 AS v FROM pg_sleep(60)", ""),
    );
    let cluster = cluster(false, &dir, &["pg_argus.query_timeout = '60s'"]);
    let server = &cluster.primary;
    for case in ["SIGTERM", "FATAL", "ERROR"] {
        let launcher = running(server).pid("pid");
        let collector = sleeping_collector(server);
        let ended = Instant::now();
        match case {
            "SIGTERM" => kill(launcher, SIGTERM),
            "FATAL" => set(server, "die", 1),
            _ => set(server, "die", 2),
        }
        while alive(collector) && ended.elapsed() < EVENT {
            sleep(Duration::from_millis(10));
        }
        let took = ended.elapsed();
        assert!(
            took < Duration::from_secs(1),
            "{case}: the collector took {took:?}"
        );
        let line = format!("(PID {collector}) exited with exit code 1");
        wait_log(server, &line);
        // The launcher restarts 10 s after it ends.
        wait_until_within(Duration::from_secs(20), "a new launcher", || {
            try_state(server)
                .is_ok_and(|s| s.pid("pid") != launcher && s.pid("pid") == s.pid("block_pid"))
        });
    }
    server.assert_no_crash_restart();
}

/// Catches the cancel of the statement timer and sleeps again; only SIGTERM
/// ends it. The transaction timer is turned off first.
const STUBBORN: &str = "CREATE FUNCTION stubborn() RETURNS int LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('transaction_timeout', '0', true);
  LOOP
    BEGIN
      PERFORM pg_sleep(60);
      RETURN 1;
    EXCEPTION WHEN query_canceled THEN NULL;
    END;
  END LOOP;
END $$;";

#[test]
fn deadlines_use_the_values_the_run_started_with() {
    let dir = query_dir();
    let cluster = cluster(
        false,
        &dir,
        &[
            "pg_argus.query_timeout = '1s'",
            "pg_argus.collector_run_budget = '1s'",
            "pg_argus.query_intervals = 'stubborn=60s'",
        ],
    );
    let server = &cluster.primary;
    sql(server, STUBBORN);
    // After the function: a first run without it waits 60 s for the next.
    write(
        &dir.join("a.yaml"),
        &gauge("stubborn", "SELECT stubborn() AS v", ""),
    );
    let collector = sleeping_collector(server);
    reload(
        server,
        "ALTER SYSTEM SET pg_argus.query_timeout = '60s';
         ALTER SYSTEM SET pg_argus.collector_run_budget = '60s';",
    );
    let age = format!(
        "SELECT extract(epoch FROM clock_timestamp() - backend_start) FROM pg_stat_activity WHERE pid = {collector}"
    );
    let mut lifetime = 0.0_f64;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(30) {
        match sql(server, &age).parse::<f64>() {
            Ok(seconds) => lifetime = seconds,
            Err(_) => break,
        }
        sleep(Duration::from_millis(100));
    }
    assert!(
        (12.0..=14.2).contains(&lifetime),
        "1 + 2 x 1 + 10 s after the connection: {lifetime} s"
    );
    let text = wait_observed(server, "the deadline counted", |t| {
        t.contains("deadline_run=1")
    });
    assert!(text.contains("deadline_connect=0 deadline_run=1"), "{text}");
}

/// One query whose behaviour the table `t6` picks.
const CASES: &str = "CREATE TABLE t6 (mode text, val int);
INSERT INTO t6 VALUES ('ok', 5);
GRANT SELECT ON t6 TO PUBLIC;
CREATE FUNCTION t6_case() RETURNS TABLE (c int, v int) LANGUAGE plpgsql AS $$
DECLARE m text; x int;
BEGIN
  SELECT mode, val INTO m, x FROM t6;
  IF m = 'error' THEN RAISE EXCEPTION 'asked' USING ERRCODE = '22012'; END IF;
  IF m = 'denied' THEN RAISE EXCEPTION 'asked' USING ERRCODE = '42501'; END IF;
  IF m = 'timeout' THEN PERFORM pg_sleep(5); END IF;
  IF m = 'slow' THEN PERFORM pg_sleep(1.6); END IF;
  IF m = 'capped' THEN RETURN QUERY SELECT 5, g FROM generate_series(1, 100) g; RETURN; END IF;
  RETURN QUERY SELECT 5, x;
END $$;";

fn mode(server: &Server, mode: &str, val: i32) {
    sql(
        server,
        &format!("UPDATE t6 SET mode = '{mode}', val = {val}"),
    );
}

#[test]
fn outcomes_reach_the_snapshot() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        "t6:\n  query: \"SELECT c, v FROM t6_case()\"\n  metrics:\n    - c: {usage: COUNTER}\n    - v: {usage: GAUGE}\n",
    );
    let cluster = cluster(
        false,
        &dir,
        &[
            "pg_argus.query_timeout = '2s'",
            "pg_argus.max_rows_per_query = 10",
        ],
    );
    let server = &cluster.primary;
    sql(server, CASES);
    let start_of = |text: &str| -> String {
        let lines = series(text, "t6", "postgres");
        let counter = lines
            .iter()
            .find(|l| l.contains("_c {"))
            .unwrap_or_else(|| panic!("{text}"));
        counter.rsplit_once("start=").unwrap().1.to_owned()
    };
    // ok replaces.
    let text = wait_observed(server, "ok", |t| {
        series(t, "t6", "postgres")
            .iter()
            .any(|l| l.contains("_v {} 5 "))
    });
    let start = start_of(&text);
    mode(server, "ok", 7);
    wait_observed(server, "ok replaced", |t| {
        series(t, "t6", "postgres")
            .iter()
            .any(|l| l.contains("_v {} 7 "))
    });
    for case in ["error", "timeout", "capped", "denied"] {
        mode(server, case, 7);
        let text = wait_observed(server, case, |t| outcome(t, "t6", "postgres") == Some(case));
        let text = if series(&text, "t6", "postgres").is_empty() {
            text
        } else {
            // A result of the run before may have come in between.
            wait_observed(server, "the entry stopped", |t| {
                series(t, "t6", "postgres").is_empty()
            })
        };
        assert_eq!(outcome(&text, "t6", "postgres"), Some(case), "{text}");
        mode(server, "ok", 7);
        let text = wait_observed(server, "ok again", |t| {
            !series(t, "t6", "postgres").is_empty()
        });
        assert_eq!(start_of(&text), start, "{case}: the start time is kept");
    }
    mode(server, "slow", 7);
    let text = wait_observed(server, "skipped in_progress", |t| {
        outcome(t, "t6", "postgres") == Some("skipped in_progress")
    });
    assert_eq!(series(&text, "t6", "postgres").len(), 2, "kept: {text}");
}
