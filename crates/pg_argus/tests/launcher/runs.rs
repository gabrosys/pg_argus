//! Collector runs of the launcher (design sections 3.2, 3.3, 6.8, 6.9).

use super::plan::{
    LIMIT, cluster, gauge, observed, outcome, query_dir, reload, replace, series, wait_observed,
    write,
};
use super::*;

const SIGTERM: i32 = 15;

/// The PID of a collector that waits in `pg_sleep`.
fn sleeping_collector(server: &Server) -> i32 {
    let query = "SELECT pid FROM pg_stat_activity
                 WHERE backend_type = 'pg_argus collector' AND wait_event = 'PgSleep'";
    let mut pid = 0;
    wait_until("a collector in pg_sleep", || {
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
        while alive(collector) && ended.elapsed() < LIMIT {
            sleep(Duration::from_millis(10));
        }
        let took = ended.elapsed();
        assert!(!alive(collector), "{case}: the collector still runs");
        if harness::timing() {
            assert!(
                took < Duration::from_secs(1),
                "{case}: the collector took {took:?}"
            );
        }
        // Terminated, not ended by its query, which sleeps 60 s.
        wait_log(
            server,
            &format!(
                "[{collector}] FATAL:  terminating background worker \"pg_argus collector\" due to administrator command"
            ),
        );
        let line = format!("(PID {collector}) exited with exit code 1");
        wait_log(server, &line);
        // The launcher restarts 10 s after it ends.
        wait_until("a new launcher", || {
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
    sleeping_collector(server);
    reload(
        server,
        "ALTER SYSTEM SET pg_argus.query_timeout = '60s';
         ALTER SYSTEM SET pg_argus.collector_run_budget = '60s';",
    );
    // Both from the launcher, measured from the connected mark in the segment.
    let after = |what: &str| -> Option<u64> {
        let line = format!("pg_argus test: collector {what} ");
        server.log().lines().find_map(|l| {
            let (_, rest) = l.split_once(line.as_str())?;
            rest.strip_suffix(" ms after it connected")?.parse().ok()
        })
    };
    wait_until("the collector ended", || after("ended").is_some());
    // The run deadline with the values the run started with is 1 + 2 x 1 + 10 s
    // after the connection; with the reloaded ones it would be 60 + 2 x 60 + 10 s.
    let (terminated, ended) = (after("terminated").unwrap(), after("ended").unwrap());
    assert!(
        (13_000..190_000).contains(&terminated),
        "terminated {terminated} ms after it connected"
    );
    assert!(
        ended >= terminated,
        "ended {ended} ms, terminated {terminated} ms"
    );
    if harness::timing() {
        for ms in [terminated, ended] {
            assert!(
                (12_000..=14_000).contains(&ms),
                "{ms} ms after it connected, not 1 + 2 x 1 + 10 s"
            );
        }
    }
    let deadline = "series argus_self_collector_deadlines_total  argus_self_collector_deadlines_total {phase=run} ";
    let text = wait_observed(server, "the deadline counted", |t| {
        t.lines()
            .any(|l| l.starts_with(deadline) && !l.starts_with(&format!("{deadline}0 ")))
    });
    let line = text.lines().find(|l| l.starts_with(deadline)).unwrap();
    assert!(line.starts_with(&format!("{deadline}1 ")), "{text}");
}

/// One query whose behaviour the table `t6` picks; `a_pre`, which runs before
/// it in the same collector, spends the run budget in mode `budget`.
const CASES: &str = "CREATE TABLE t6 (mode text, val int);
INSERT INTO t6 VALUES ('ok', 5);
GRANT SELECT ON t6 TO PUBLIC;
CREATE FUNCTION t6_case() RETURNS TABLE (l text, c int, v int) LANGUAGE plpgsql AS $$
DECLARE m text; x int;
BEGIN
  SELECT mode, val INTO m, x FROM t6;
  IF m = 'error' THEN RAISE EXCEPTION 'asked' USING ERRCODE = '22012'; END IF;
  IF m = 'denied' THEN RAISE EXCEPTION 'asked' USING ERRCODE = '42501'; END IF;
  IF m = 'timeout' THEN PERFORM pg_sleep(5); END IF;
  IF m = 'slow' THEN PERFORM pg_sleep(1.6); END IF;
  IF m = 'capped' THEN RETURN QUERY SELECT 'a', 5, g FROM generate_series(1, 100) g; RETURN; END IF;
  IF m = 'total' THEN
    RETURN QUERY SELECT repeat('x', 1000) || g, 5, g FROM generate_series(1, 9) g; RETURN;
  END IF;
  RETURN QUERY SELECT 'a', 5, x;
END $$;
CREATE DATABASE hog_db;";

fn mode(server: &Server, mode: &str, val: i32) {
    sql(
        server,
        &format!("UPDATE t6 SET mode = '{mode}', val = {val}"),
    );
}

/// The collector of `hog_db` holds the only slot for `seconds`, longer than
/// the interval of `t6`.
fn hog(server: &Server, seconds: f64) {
    reload(
        server,
        &format!("ALTER SYSTEM SET argus_test.hog = '{seconds}';"),
    );
}

#[test]
fn outcomes_reach_the_snapshot() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &format!(
            "t6:\n  query: \"SELECT l, c, v FROM t6_case()\"\n  metrics:\n    - l: {{usage: LABEL}}\n    - c: {{usage: COUNTER}}\n    - v: {{usage: GAUGE}}\n{}{}",
            gauge(
                "a_pre",
                "SELECT 1 AS v FROM t6, pg_sleep(CASE WHEN mode = 'budget' THEN 1.2 ELSE 0 END)",
                ""
            ),
            gauge(
                "hog",
                "SELECT 1 AS v FROM pg_sleep(coalesce(nullif(current_setting('argus_test.hog', true), ''), '0')::float8)",
                "  target_databases: ['hog_db']\n"
            ),
        ),
    );
    let cluster = cluster(
        false,
        &dir,
        &[
            "pg_argus.query_timeout = '2s'",
            "pg_argus.collector_run_budget = '1s'",
            "pg_argus.max_rows_per_query = 10",
            "pg_argus.max_snapshot_bytes = '4kB'",
            "pg_argus.max_collectors = 1",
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
    let has_v = |t: &str, v: i32| {
        series(t, "t6", "postgres")
            .iter()
            .any(|l| l.contains(&format!("_v {{l=a}} {v} ")))
    };
    // ok replaces.
    let text = wait_observed(server, "ok", |t| has_v(t, 5));
    let start = start_of(&text);
    mode(server, "ok", 7);
    wait_observed(server, "ok replaced", |t| has_v(t, 7) && !has_v(t, 5));
    // Each case stops the entry, and the outcome and the stop are seen in one
    // snapshot; `total` is an ok result over max_snapshot_bytes.
    let cases = [
        ("error", "error"),
        ("timeout", "timeout"),
        ("capped", "capped"),
        ("denied", "denied"),
        ("total", "capped"),
        ("no_slot", "skipped no_slot"),
        ("superuser", "skipped superuser"),
    ];
    for (case, expected) in cases {
        match case {
            "no_slot" => hog(server, 1.8),
            "superuser" => {
                // No round until the case ends: the collector, not planning,
                // finds the superuser. Its skip asks for a round at once,
                // which `nocheck` holds back.
                let before = state(server);
                set(server, "round_ms", 60_000);
                reload(server, "");
                wait_state(server, "a round after the reload", |s| {
                    s.n("reloads") > before.n("reloads")
                        && s.n("last_ok_round") > before.n("rounds_started")
                });
                set(server, "nocheck", 1);
                sql(server, "ALTER ROLE argus_monitor SUPERUSER");
            }
            _ => mode(server, case, 7),
        }
        let text = wait_observed(server, case, |t| {
            outcome(t, "t6", "postgres") == Some(expected) && series(t, "t6", "postgres").is_empty()
        });
        assert_eq!(outcome(&text, "t6", "postgres"), Some(expected), "{text}");
        match case {
            "no_slot" => hog(server, 0.0),
            "superuser" => {
                sql(server, "ALTER ROLE argus_monitor NOSUPERUSER");
                set(server, "nocheck", 0);
            }
            _ => mode(server, "ok", 7),
        }
        let text = wait_observed(server, "ok again", |t| has_v(t, 7));
        assert_eq!(start_of(&text), start, "{case}: the start time is kept");
    }
    // These keep the entry as it was.
    for (case, expected) in [
        ("slow", "skipped in_progress"),
        ("budget", "skipped run_budget"),
    ] {
        let held = series(&observed(server), "t6", "postgres")
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        assert_eq!(held.len(), 2, "{held:?}");
        mode(server, case, 7);
        let text = wait_observed(server, expected, |t| {
            outcome(t, "t6", "postgres") == Some(expected)
        });
        assert_eq!(series(&text, "t6", "postgres"), held, "{case}: no change");
        mode(server, "ok", 7);
    }
}

/// The collectors that ended, from the hook's line of the launcher's counters.
fn exits(text: &str) -> u64 {
    text.lines()
        .find_map(|l| {
            l.strip_prefix("counters ")?
                .split(' ')
                .find_map(|f| f.strip_prefix("exits="))
        })
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Ends once the test inserts a row: each statement of a volatile function takes a
/// new snapshot.
const GATE: &str = "CREATE TABLE gate (open bool);
GRANT SELECT ON gate TO PUBLIC;
CREATE FUNCTION argus_test_gate() RETURNS int LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  WHILE NOT EXISTS (SELECT 1 FROM gate) LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
  RETURN 1;
END $$;";

/// Design 6.5.
#[test]
fn a_late_result_of_an_old_version_is_discarded() {
    let dir = query_dir();
    let file = dir.join("a.yaml");
    // Its run deadline is past the hang guard.
    let cluster = cluster(false, &dir, &["pg_argus.query_timeout = '3600s'"]);
    let server = &cluster.primary;
    sql(server, GATE);
    // The old version runs until the gate opens, after the new version is planned.
    write(&file, &gauge("q", "SELECT argus_test_gate() AS v", ""));
    sleeping_collector(server);
    // The new version sleeps, so that the end of the old run is seen before the
    // new one ends.
    replace(&file, &gauge("q", "SELECT 2 AS v FROM pg_sleep(0.5)", ""));
    reload(server, "");
    let ok = |t: &str| {
        self_value(
            t,
            "argus_self_query_runs_total",
            "{query=q,database=postgres,outcome=ok}",
        )
    };
    let success = |t: &str| {
        self_value(
            t,
            "argus_self_query_last_success_timestamp_seconds",
            "{query=q,database=postgres}",
        )
    };
    let new_run = |t: &str| {
        series(t, "q", "postgres")
            .iter()
            .any(|l| l.contains(" {} 2 "))
    };
    let loads = format!(
        " argus_self_config_loads_total {{source={},outcome=ok}} 2 ",
        file.display()
    );
    let planned = wait_observed(server, "the new version planned", |t| t.contains(&loads));
    assert_eq!(exits(&planned), 0, "the old run still runs:\n{planned}");
    sql(server, "INSERT INTO gate VALUES (true)");
    let start = Instant::now();
    let mut old_ended = false;
    let text = loop {
        let text = observed(server);
        if new_run(&text) {
            break text;
        }
        assert_eq!(ok(&text), None, "before a run of the new version:\n{text}");
        assert_eq!(
            success(&text),
            None,
            "before a run of the new version:\n{text}"
        );
        if !old_ended && exits(&text) >= 1 {
            assert!(
                text.contains(&loads),
                "the old run ended after the new version was planned:\n{text}"
            );
            old_ended = true;
        }
        assert!(start.elapsed() < LIMIT, "a run of the new version:\n{text}");
        sleep(Duration::from_millis(20));
    };
    assert!(old_ended, "the old run was seen to end first:\n{text}");
    assert_eq!(ok(&text), Some(1.0), "{text}");
    assert!(success(&text).is_some(), "{text}");
}

/// Design 6.9: one result in transit in the launcher's memory.
#[test]
fn the_launcher_holds_one_result_at_a_time() {
    let dir = query_dir();
    let queries: Vec<String> = (0..10).map(|i| format!("q{i}")).collect();
    // The database as a label: the same series from two databases would be
    // duplicates.
    let file: String = queries
        .iter()
        .map(|q| {
            format!(
                "{q}:\n  query: \"SELECT current_database() AS d, 1 AS v FROM pg_sleep(0.05)\"\n  target_databases: ['postgres', 'two_db']\n  metrics:\n    - d: {{usage: LABEL}}\n    - v: {{usage: GAUGE}}\n"
            )
        })
        .collect();
    write(&dir.join("a.yaml"), &file);
    let cluster = cluster(false, &dir, &["pg_argus.max_collectors = 2"]);
    let server = &cluster.primary;
    sql(server, "CREATE DATABASE two_db");
    let all_reached = |t: &str| {
        ["postgres", "two_db"].iter().all(|d| {
            queries
                .iter()
                .all(|q| outcome(t, q, d) == Some("ok") && series(t, q, d).len() == 1)
        })
    };
    let text = wait_observed(server, "every outcome in the snapshot", all_reached);
    let most = |t: &str| -> u32 {
        t.lines()
            .find_map(|l| l.strip_prefix("held most="))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    assert_eq!(most(&text), 1, "{text}");
    server.assert_no_crash_restart();
}

/// Design 6.9: while one collector's result waits for its end marker, no other
/// queue is read, also when other queues hold results.
#[test]
fn a_result_waiting_for_its_end_stops_the_other_queues() {
    let dir = query_dir();
    let cluster = cluster(
        false,
        &dir,
        &[
            "pg_argus.max_collectors = 2",
            "pg_argus.collector_run_budget = '60s'",
        ],
    );
    let server = &cluster.primary;
    sql(server, "CREATE DATABASE two_db");
    let databases = ["postgres", "two_db"];
    let beside = |what: &str, database: &str| {
        server
            .data()
            .join(format!("../pg_argus_test_{what}_{database}"))
    };
    for database in databases {
        fs::write(beside("hold_end", database), "").unwrap();
    }
    set(server, "hold_reads", 1);
    write(
        &dir.join("a.yaml"),
        "q:\n  query: \"SELECT current_database() AS d, 1 AS v\"\n  target_databases: ['postgres', 'two_db']\n  metrics:\n    - d: {usage: LABEL}\n    - v: {usage: GAUGE}\n",
    );
    wait_until("both results in their queues", || {
        databases.iter().all(|d| beside("at_end", d).exists())
    });
    set(server, "hold_reads", 0);
    let decoded = |t: &str| -> u64 {
        t.lines()
            .find_map(|l| l.strip_prefix("decoded "))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    let most = |t: &str| -> u32 {
        t.lines()
            .find_map(|l| l.strip_prefix("held most="))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    // Both results wait in their queues: one read decodes both, or one.
    let text = wait_observed(server, "a decoded result", |t| decoded(t) >= 1);
    assert_eq!((decoded(&text), most(&text)), (1, 1), "{text}");
    for database in databases {
        fs::remove_file(beside("hold_end", database)).unwrap();
    }
    let text = wait_observed(server, "both outcomes", |t| {
        databases.iter().all(|d| outcome(t, "q", d) == Some("ok"))
    });
    assert!(decoded(&text) >= 2, "{text}");
    assert_eq!(most(&text), 1, "{text}");
    server.assert_no_crash_restart();
}
