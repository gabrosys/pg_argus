//! Role membership through initialize_acl(), and the timeouts of the server.

use super::*;

/// In one transaction: a round between the statements would see the role without its
/// grant, which the control without initialize_acl() keeps.
const ROLES: &str = "BEGIN; CREATE ROLE argus_monitor; GRANT pg_monitor TO argus_monitor;
                     CREATE ROLE su SUPERUSER; COMMIT;";

fn next_round(server: &Server) -> State {
    let started = state(server).n("rounds_started");
    wait_state(server, "the next round", |s| s.n("last_ok_round") > started)
}

fn roles(standby: bool, skip_acl: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    if skip_acl {
        set(server, "skip_acl", 1);
        restart_launcher(server);
    }
    running(server);
    set(server, "round_ms", 200);
    sql(&cluster.primary, ROLES);
    cluster.replayed();
    let first = next_round(server);
    assert_eq!(first.n("role_exists"), 1, "{first:?}");
    assert_eq!(first.n("role_monitor"), 1, "{first:?}");
    assert_eq!(first.n("role_super_privileges"), 0, "{first:?}");
    assert_eq!(first.n("role_super"), 0, "{first:?}");
    assert_eq!(first.n("acl_calls"), u64::from(!skip_acl), "{first:?}");

    sql(&cluster.primary, "REVOKE pg_monitor FROM argus_monitor");
    cluster.replayed();
    assert_eq!(
        sql(
            server,
            "SELECT pg_has_role('argus_monitor', 'pg_monitor', 'USAGE')"
        ),
        "f"
    );
    let mut revoked = next_round(server);
    if skip_acl {
        // Control: the membership cache of the process stays as it was.
        for _ in 0..4 {
            revoked = next_round(server);
        }
    }
    assert_eq!(
        revoked.n("role_monitor"),
        u64::from(skip_acl),
        "{revoked:?}"
    );

    sql(&cluster.primary, "GRANT su TO argus_monitor");
    cluster.replayed();
    let mut granted = next_round(server);
    if skip_acl {
        for _ in 0..4 {
            granted = next_round(server);
        }
    }
    assert_eq!(
        granted.n("role_super_privileges"),
        u64::from(!skip_acl),
        "{granted:?}"
    );
    assert_eq!(granted.n("role_super"), 0, "{granted:?}");
}

both!(
    a_revoke_and_a_superuser_grant_are_seen_in_the_next_round,
    roles_seen
);

fn roles_seen(standby: bool) {
    roles(standby, false);
}

primary!(control_without_initialize_acl_roles_stay_stale, roles_stale);

fn roles_stale(standby: bool) {
    roles(standby, true);
}

both!(
    initialize_acl_waits_under_the_round_timeout,
    acl_under_timeout
);

fn acl_under_timeout(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    // A test of the round timer.
    set(server, "round_timer", 1);
    set(server, "round_ms", 200);
    // The lock outlives the restart of the launcher: its first rounds call
    // initialize_acl(), which waits for pg_database and times out.
    let output = under_lock(
        &cluster,
        LOCK_PG_DATABASE,
        PG_DATABASE,
        &format!(
            "{}SELECT launcher_state();
             SELECT pg_terminate_backend({pid});
             {}DO $do$ DECLARE base bigint := launcher_value('rounds_timed_out'); n int := 0;
             BEGIN
               WHILE launcher_value('rounds_timed_out') < base + 3 LOOP
                 PERFORM pg_sleep(0.01);
                 n := n + 1;
                 IF n > {polls} THEN RAISE EXCEPTION 'no round timed out'; END IF;
               END LOOP;
             END $do$;
             {}SELECT launcher_state();",
            mark("held"),
            until(&format!(
                "launcher_value('starts') = {} AND launcher_value('pid') = launcher_value('block_pid')",
                before.n("starts") + 1
            )),
            mark("failing"),
            pid = before.pid("pid"),
            polls = harness::LIMIT.as_millis() / 10,
        ),
    );
    let found = marks(&output);
    let held = parse_state(&found["held"]);
    let failing = parse_state(&found["failing"]);
    assert_eq!(failing.n("starts"), before.n("starts") + 1, "{failing:?}");
    assert_eq!(failing.n("acl_ready"), 0, "{failing:?}");
    assert_eq!(
        failing.n("last_code"),
        failing.n("query_canceled"),
        "{failing:?}"
    );
    let calls = failing.n("acl_calls");
    assert!(calls >= 3, "{failing:?}");
    // Nothing was read after the start: no round succeeded.
    assert_eq!(failing.n("rounds_ok"), held.n("rounds_ok"), "{failing:?}");
    let ok = wait_state(server, "rounds after the lock", |s| {
        s.n("rounds_ok") >= before.n("rounds_ok") + 4
    });
    assert_eq!(ok.n("acl_ready"), 1, "{ok:?}");
    assert_eq!(ok.n("starts"), before.n("starts") + 1, "{ok:?}");
    // Once it succeeded, it is not called again.
    let failed_after = ok.n("rounds_failed") - before.n("rounds_failed");
    assert!(ok.n("acl_calls") <= failed_after + 1, "{ok:?}");
    let more = wait_state(server, "more rounds", |s| {
        s.n("rounds_ok") >= ok.n("rounds_ok") + 3
    });
    assert_eq!(more.n("acl_calls"), ok.n("acl_calls"), "{more:?}");
}

/// The test's sessions set the timeouts back to 0 through their role; a connection
/// can still meet `transaction_timeout` first, and is retried.
fn timeouts(standby: bool, keep: bool) {
    let cluster = Cluster::new(standby, &[]);
    sql(
        &cluster.primary,
        "ALTER ROLE postgres SET statement_timeout = 0;
         ALTER ROLE postgres SET lock_timeout = 0;
         ALTER ROLE postgres SET idle_in_transaction_session_timeout = 0;
         ALTER ROLE postgres SET transaction_timeout = 0;",
    );
    cluster.replayed();
    let server = cluster.target();
    let conf = server.data().join("postgresql.conf");
    let original = fs::read_to_string(&conf).unwrap();
    harness::append(
        &conf,
        "statement_timeout = 100ms
lock_timeout = 100ms
idle_in_transaction_session_timeout = 100ms
transaction_timeout = 100ms
",
    );
    if keep {
        set(server, "keep_timeouts", 1);
    }
    retry(|| server.psql("SELECT pg_reload_conf()"));
    // A launcher that starts with these settings.
    let before = retry(|| Ok(restart_launcher(server)));
    assert_eq!(before.n("timeouts_zero"), u64::from(!keep), "{before:?}");
    assert_eq!(
        retry(|| server.psql("SHOW transaction_timeout")),
        "0",
        "the session's own"
    );
    let pid = before.pid("pid");
    // A reload keeps the override.
    kill(pid, SIGHUP);
    let before = retry(|| {
        Ok(wait_state(server, "the reload", |s| {
            s.n("reloads") > before.n("reloads")
        }))
    });
    assert_eq!(before.n("timeouts_zero"), u64::from(!keep), "{before:?}");
    // The launcher waits for the lock: its transaction lasts at least 1 s, ten
    // times transaction_timeout. In the control a round under the lock can meet
    // transaction_timeout before the probe does: either ends the launcher, and
    // the lock is held until it has.
    let gone =
        format!("NOT EXISTS (SELECT 1 FROM pg_stat_get_activity({pid}) WHERE pid IS NOT NULL)");
    let observe = if keep {
        until(&gone)
    } else {
        format!("{}SELECT pg_sleep(1);", until(&waits_on_lock(pid)))
    };
    retry(|| {
        Ok(under_lock(
            &cluster,
            LOCK_PG_DATABASE,
            PG_DATABASE,
            &format!("SELECT launcher_set('probe', 1); {observe}"),
        ))
    });
    // The timeouts also end connections that are slow to start: the
    // remaining checks run without them. The launcher keeps its values.
    fs::write(&conf, &original).unwrap();
    retry(|| server.psql("SELECT pg_reload_conf()"));
    if keep {
        // Control: the launcher's transaction outlives transaction_timeout.
        wait_log(
            server,
            &format!("[{pid}] FATAL:  terminating connection due to transaction timeout"),
        );
        wait_until("the exit", || exit_lines(&server.log(), pid) == 1);
    } else {
        let after = retry(|| {
            Ok(wait_state(server, "the probe", |s| {
                s.n("probes_done") > before.n("probes_done")
            }))
        });
        assert_eq!(after.pid("pid"), pid, "{after:?}");
        assert_eq!(after.n("starts"), before.n("starts"));
        set(server, "round_ms", 200);
        let ok = after.n("rounds_ok");
        retry(|| Ok(wait_state(server, "rounds", |s| s.n("rounds_ok") >= ok + 3)));
        let log = server.log();
        assert_eq!(exit_lines(&log, pid), 0, "{log}");
        assert!(!log.contains(&format!("[{pid}] FATAL")), "{log}");
    }
}

fn retry<T>(mut f: impl FnMut() -> Result<T, String>) -> T {
    for _ in 0..60 {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(&mut f)) {
            Ok(Ok(value)) => return value,
            Ok(Err(error)) if error.contains("due to transaction timeout") => {}
            Ok(Err(error)) => panic!("{error}"),
            Err(panic) => {
                let text = panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                    .unwrap_or_default();
                if !text.contains("due to transaction timeout") {
                    std::panic::resume_unwind(panic);
                }
            }
        }
    }
    panic!("every connection met transaction_timeout");
}

primary!(
    a_server_transaction_timeout_of_100_ms_leaves_the_launcher,
    timeouts_zero
);

fn timeouts_zero(standby: bool) {
    timeouts(standby, false);
}

primary!(
    control_with_the_timeouts_of_the_server_the_launcher_ends,
    timeouts_kept
);

fn timeouts_kept(standby: bool) {
    timeouts(standby, true);
}

primary!(role_and_plan_interval_are_read_from_settings, settings_read);

fn settings_read(standby: bool) {
    let cluster = Cluster::new(
        standby,
        &[
            "pg_argus.role = 'other_role'",
            "pg_argus.plan_interval = '1s'",
        ],
    );
    let server = cluster.target();
    wait_log(server, "pg_argus: role \"other_role\" does not exist");
    let start = Instant::now();
    let first = state(server).n("rounds_started");
    let after = wait_state(server, "3 rounds", |s| s.n("rounds_started") >= first + 3);
    // The interval that the launcher scheduled its rounds with, not the default.
    assert_eq!(after.n("round_interval_ms"), 1000, "{after:?}");
    if harness::timing() {
        assert!(start.elapsed() <= Duration::from_secs(4));
    }
}

primary!(
    a_missing_role_is_logged_at_start_change_and_clear,
    missing_role_logged
);

/// Each line of the log about a missing role, in order.
fn role_lines(server: &Server) -> Vec<String> {
    server
        .log()
        .lines()
        .filter_map(|line| {
            line.split_once("pg_argus: role ")
                .map(|(_, rest)| rest.to_owned())
        })
        .collect()
}

fn three_rounds(server: &Server) {
    for _ in 0..3 {
        next_round(server);
    }
}

fn missing_role_logged(standby: bool) {
    let cluster = Cluster::new(standby, &["pg_argus.role = 'a'"]);
    let server = cluster.target();
    set(server, "round_ms", 200);
    let missing_a = "\"a\" does not exist";
    wait_log(server, missing_a);
    three_rounds(server);
    assert_eq!(role_lines(server), [missing_a]);

    let reloads = state(server).n("reloads");
    sql(
        server,
        "ALTER SYSTEM SET pg_argus.role = 'b'; SELECT pg_reload_conf();",
    );
    wait_state(server, "the reload", |s| s.n("reloads") > reloads);
    let missing_b = "\"b\" does not exist";
    wait_log(server, missing_b);
    three_rounds(server);
    assert_eq!(role_lines(server), [missing_a, missing_b]);

    // With pg_monitor, so that the role logs no line of its own.
    sql(server, "CREATE ROLE b IN ROLE pg_monitor");
    let exists_b = "\"b\" exists now";
    wait_log(server, exists_b);
    three_rounds(server);
    assert_eq!(role_lines(server), [missing_a, missing_b, exists_b]);
}

/// Design 3.3 step 4: the collector's skip, not the next round, makes the
/// launcher plan again.
#[test]
fn a_superuser_skip_replans_at_once() {
    let dir = plan::query_dir();
    plan::write(&dir.join("a.yaml"), &plan::gauge("q", "SELECT 1 AS v", ""));
    // Longer than the hang guard: no regular round comes before it.
    let cluster = plan::cluster(false, &dir, &["pg_argus.plan_interval = 3600s"]);
    let server = &cluster.primary;
    // The role came after the first round: a reload plans with it.
    reloaded(server, "");
    plan::wait_observed(server, "a run of q", |t| {
        plan::outcome(t, "q", "postgres") == Some("ok")
    });
    let before = state(server).n("rounds_started");
    sql(server, "ALTER ROLE argus_monitor SUPERUSER");
    harness::wait_until_within(
        harness::bound(Duration::from_secs(2)),
        "a new round within 2 s",
        || state(server).n("rounds_started") > before,
    );
    plan::wait_observed(server, "the superuser check", |t| {
        self_value(t, "argus_self_check", "{check=superuser}") == Some(1.0)
    });
}

/// Design 3.2 step 4 and 10.2: a role without the privileges of `pg_monitor`
/// fails its check and is logged once, and once again when it clears.
#[test]
fn a_role_without_pg_monitor_is_logged_once() {
    let dir = plan::query_dir();
    let cluster = plan::cluster(false, &dir, &[]);
    let server = &cluster.primary;
    set(server, "round_ms", 200);
    let monitor_lines = || -> Vec<String> {
        role_lines(server)
            .into_iter()
            .filter(|l| l.contains("pg_monitor"))
            .collect()
    };
    let check = |value: f64| {
        move |t: &str| self_value(t, "argus_self_check", "{check=pg_monitor}") == Some(value)
    };
    plan::wait_observed(server, "the role with pg_monitor", check(0.0));

    sql(server, "REVOKE pg_monitor FROM argus_monitor");
    let lacking = "\"argus_monitor\" does not have the privileges of pg_monitor";
    wait_log(server, lacking);
    plan::wait_observed(server, "the failed check", check(1.0));
    three_rounds(server);
    assert_eq!(monitor_lines(), [lacking]);

    sql(server, "GRANT pg_monitor TO argus_monitor");
    let has = "\"argus_monitor\" has the privileges of pg_monitor now";
    wait_log(server, has);
    plan::wait_observed(server, "the check passing again", check(0.0));
    three_rounds(server);
    assert_eq!(monitor_lines(), [lacking, has]);
}

/// Design 10.2: a change of `pg_argus.role` ends the condition of the old role
/// without a line about the new one.
#[test]
fn role_change_clears_no_new_role() {
    let cluster = Cluster::new(false, &["pg_argus.role = 'a'"]);
    let server = &cluster.primary;
    set(server, "round_ms", 200);
    let missing_a = "\"a\" does not exist";
    wait_log(server, missing_a);
    // With pg_monitor, so that the role logs no line of its own.
    sql(server, "CREATE ROLE b IN ROLE pg_monitor");
    reloaded(server, "ALTER SYSTEM SET pg_argus.role = 'b';");
    three_rounds(server);
    assert_eq!(role_lines(server), [missing_a]);
}

/// Design 10.2: as above, for the privileges of `pg_monitor`.
#[test]
fn monitor_change_clears_no_new_role() {
    let cluster = Cluster::new(false, &["pg_argus.role = 'a'"]);
    let server = &cluster.primary;
    set(server, "round_ms", 200);
    sql(server, "CREATE ROLE a; CREATE ROLE b IN ROLE pg_monitor");
    let lacking = "\"a\" does not have the privileges of pg_monitor";
    wait_log(server, lacking);
    reloaded(server, "ALTER SYSTEM SET pg_argus.role = 'b';");
    three_rounds(server);
    let monitor: Vec<String> = role_lines(server)
        .into_iter()
        .filter(|l| l.contains("pg_monitor"))
        .collect();
    assert_eq!(monitor, [lacking]);
}

/// Design 6.9 and 10.2: the superuser line names the role that it is about.
#[test]
fn superuser_change_names_new_role() {
    let cluster = Cluster::new(false, &["pg_argus.role = 'a'"]);
    let server = &cluster.primary;
    set(server, "round_ms", 200);
    sql(
        server,
        "CREATE ROLE a SUPERUSER; CREATE ROLE b SUPERUSER; CREATE ROLE c IN ROLE pg_monitor",
    );
    let line = |role: &str| {
        format!(
            "pg_argus: role \"{role}\" is a superuser or has the privileges of one: no query runs"
        )
    };
    wait_log(server, &line("a"));
    reloaded(server, "ALTER SYSTEM SET pg_argus.role = 'b';");
    wait_log(server, &line("b"));
    reloaded(server, "ALTER SYSTEM SET pg_argus.role = 'c';");
    three_rounds(server);
    let superuser: Vec<String> = role_lines(server)
        .into_iter()
        .filter(|l| l.contains("superuser"))
        .collect();
    let started = |role: &str| {
        line(role)
            .strip_prefix("pg_argus: role ")
            .unwrap()
            .to_owned()
    };
    assert_eq!(superuser, [started("a"), started("b")]);
}
