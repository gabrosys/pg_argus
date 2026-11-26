//! The round timeout: lock waits of a round end after 100 ms, and the loop
//! goes on.

use super::*;

/// Rounds every 200 ms, wakes every 20 ms: the wake stands for the drain.
fn drain_ticks(server: &Server) {
    set(server, "round_ms", 200);
    set(server, "tick_ms", 20);
    let before = state(server);
    wait_state(server, "rounds", |s| {
        s.n("rounds_ok") >= before.n("rounds_ok") + 2
    });
}

/// SQL of the observer that opens the window of a drain measure, once the
/// lock is held: the largest gap is measured again from here, and the state
/// is printed.
fn window() -> String {
    format!(
        "SELECT launcher_set('gap_reset', 1); {}SELECT launcher_state();\n",
        mark("before")
    )
}

/// While the lock is held, from the start of the window to the end of the
/// sample: rounds timed out, the cancel was their ERROR, and the largest gap
/// between two wakes, an open one included, stayed below 250 ms once the
/// time of the log writes inside it is taken out. A write to the log can
/// wait for the storage, which no timeout bounds (section 3.1); the first
/// round that times out logs the condition (section 10.2). The rounds after
/// the lock are reported: their time is not a lock wait.
fn check_drain(server: &Server, output: &str) {
    let found = marks(output);
    let before = parse_state(&found["before"]);
    // Command tags such as COMMIT follow the values.
    let released: Vec<u64> = found["released"]
        .iter()
        .filter_map(|v| v.parse().ok())
        .collect();
    let (gap, open, gap_less_log, open_less_log) =
        (released[1], released[2], released[3], released[4]);
    let after = wait_state(server, "a round after the lock", |s| {
        s.n("last_ok_round") > before.n("rounds_started")
            && s.n("rounds_timed_out") > before.n("rounds_timed_out")
    });
    let timed_out = after.n("rounds_timed_out") - before.n("rounds_timed_out");
    eprintln!(
        "drain gap {gap} us under the lock, {gap_less_log} us without log writes \
         (open {open}, {open_less_log}), {timed_out} rounds timed out, waits {:?}; \
         up to the first round after it: gap {} us, longest round less its log writes {} us \
         ({} us of log writes, {} major faults), load {}",
        found["waits"],
        after.n("max_gap_us"),
        after.n("max_round_less_log_us"),
        after.n("max_round_log_us"),
        after.n("max_round_faults"),
        load()
    );
    assert!(timed_out >= 3, "{after:?}");
    assert_eq!(after.n("last_code"), after.n("query_canceled"), "{after:?}");
    assert!(
        gap_less_log < 250_000 && open_less_log < 250_000,
        "{gap_less_log} {open_less_log} (with log writes {gap} {open})"
    );
    assert!(gap >= 100_000, "a round waited: {gap}");
    // The 100 ms timer bounds the whole round (3.2), with the slack of the
    // drain bound; the log writes in it are the storage's (3.1).
    assert!(after.n("max_round_less_log_us") < 250_000, "{after:?}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
}

both!(a_lock_on_pg_database_bounds_the_round, lock_round);

fn lock_round(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    running(server);
    drain_ticks(server);
    let pid = running(server).pid("pid");
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(&cluster, LOCK_PG_DATABASE, PG_DATABASE, 6, &observe);
    check_drain(server, &output);
    // The condition is logged once when it starts and once when it ends
    // (3.2, 10.2): one lock, one condition.
    let log = server.log();
    let started = format!("[{pid}] LOG:  pg_argus: planning round timed out");
    let lines = log.lines().filter(|line| line.ends_with(&started)).count();
    assert_eq!(lines, 1, "{log}");
    assert_eq!(
        log.matches("planning round succeeded after").count(),
        1,
        "{log}"
    );
}

both!(a_reindex_bounds_the_round, reindex_round);

fn reindex_round(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    assert_eq!(
        sql(
            &cluster.primary,
            "SELECT 'pg_authid_rolname_index'::regclass::oid"
        ),
        ROLNAME_INDEX.to_string()
    );
    restart_launcher(server);
    // Every round looks the role up in the index, not in the cache.
    set(server, "cold", 1);
    drain_ticks(server);
    let pid = running(server).pid("pid");
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(
        &cluster,
        "REINDEX INDEX pg_authid_rolname_index",
        ROLNAME_INDEX,
        6,
        &observe,
    );
    check_drain(server, &output);
}

/// `pg_authid`.
const PG_AUTHID: u32 = 1260;
/// The toast table of `pg_database`.
const PG_DATABASE_TOAST: u32 = 4177;

/// Waits until a session of `server` with `application_name` sleeps in
/// `pg_sleep`, inside `until`.
fn sleeping(server: &Server, application_name: &str) {
    wait_until(&format!("{application_name} waits"), || {
        sql(
            server,
            &format!(
                "SELECT count(*) > 0 FROM pg_stat_activity
                 WHERE application_name = '{application_name}' AND wait_event = 'PgSleep'"
            ),
        ) == "t"
    });
}

/// On a standby, a conflict with recovery cancels a round while it scans
/// `pg_database`: the replay of a prune of that table conflicts with the
/// scan's snapshot (`max_standby_streaming_delay = 0` cancels at once). The
/// round fails with that ERROR, the next one succeeds, and the same launcher
/// runs on with the plan of its last round.
#[test]
fn a_recovery_conflict_in_the_scan_fails_one_round() {
    let cluster = Cluster::new(true, &["max_standby_streaming_delay = 0"]);
    let primary = &cluster.primary;
    let standby = cluster.target();
    sql(primary, "CREATE DATABASE victim");
    cluster.replayed();
    let before = running(standby);
    let pid = before.pid("pid");
    // Rounds back to back, each holding its snapshot of pg_database for
    // 60 ms, below the round timeout: a snapshot taken before the update of
    // the row is replayed is still held when its prune is.
    set(standby, "round_ms", 20);
    set(standby, "scan_ms", 60);
    wait_state(standby, "rounds wait in the scan", |s| {
        s.n("scans_held") >= before.n("scans_held") + 3
    });
    let mut attempts = 0;
    let conflicted = loop {
        attempts += 1;
        // The update leaves a dead version, the vacuum prunes it, and the
        // switch sends both at once.
        sql(
            primary,
            &format!(
                "ALTER DATABASE victim CONNECTION LIMIT {attempts};
                 VACUUM pg_database;
                 SELECT 1 FROM pg_switch_wal();"
            ),
        );
        cluster.replayed();
        let now = state(standby);
        if now.n("conflicts") > before.n("conflicts") {
            break now;
        }
        assert!(attempts < 40, "no conflict in {attempts} attempts: {now:?}");
    };
    set(standby, "scan_ms", 0);
    let after = wait_state(standby, "a round after the conflict", |s| {
        s.n("rounds_ok") > conflicted.n("rounds_ok")
            && s.n("last_ok_round") > conflicted.n("rounds_started")
    });
    eprintln!(
        "conflict after {attempts} attempts; conflicts on the standby, snapshot {} buffer pin {}, load {}",
        sql(standby, "SELECT pg_stat_get_db_conflict_snapshot(0)"),
        sql(standby, "SELECT pg_stat_get_db_conflict_bufferpin(0)"),
        load()
    );
    assert_eq!(after.pid("pid"), pid, "{after:?}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
    assert!(after.n("databases") >= 2, "the plan: {after:?}");
    let log = standby.log();
    assert!(
        log.contains(&format!(
            "[{pid}] LOG:  pg_argus: planning round failed: canceling statement due to conflict with recovery"
        )),
        "{log}"
    );
    assert_eq!(exit_lines(&log, pid), 0, "{log}");
}

/// On a standby, the replay of DROP DATABASE waits until every process has
/// absorbed a ProcSignal barrier. The launcher absorbs it while its rounds
/// wait on the replayed lock on `pg_authid`: no "still waiting" line names
/// it, the drop is replayed while the lock is still held, and the same
/// launcher runs on.
///
/// The role exists, so every round scans `pg_authid` and its `table_open`
/// waits on the lock. Each step waits on an event: the observer for the
/// lock and for the launcher's lock wait, the dropper for the holder's sleep
/// after its WAL switch, so that the lock record comes first, and the holder
/// for the observer's file, which it writes once it has seen the drop.
#[test]
fn a_barrier_is_absorbed_while_a_round_waits_on_a_lock() {
    let cluster = Cluster::new(true, &[]);
    let primary = &cluster.primary;
    let standby = cluster.target();
    sql(primary, "CREATE DATABASE victim");
    sql(primary, "CREATE ROLE argus_monitor");
    cluster.replayed();
    let pid = running(standby).pid("pid");
    // Rounds back to back: the launcher waits on the lock nearly all the
    // time, 100 ms per round.
    set(standby, "round_ms", 1);
    wait_state(standby, "the role is read", |s| s.n("role_exists") == 1);
    let release = standby.data().parent().unwrap().join("release");
    let output = scope(|s| {
        // A login reads pg_authid, so every session connects before the lock.
        let observer = s.spawn(|| {
            standby.psql(&format!(
                "SET application_name = 'observer'; {}{}{}{}{}SELECT {};\nCOPY (SELECT 1) TO '{}';",
                until(&lock_held(PG_AUTHID)),
                until(&waits_on_lock(pid)),
                sample(pid, 1),
                until("NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'victim')"),
                mark("dropped"),
                lock_held(PG_AUTHID),
                release.display()
            ))
        });
        sleeping(standby, "observer");
        // pg_stat_get_activity, not pg_stat_activity: the view joins
        // pg_authid, whose lock it would wait for.
        let dropper = s.spawn(|| {
            primary.psql(&format!(
                "SET application_name = 'dropper'; {}DROP DATABASE victim;",
                until(&format!(
                    "{} AND EXISTS (SELECT 1 FROM pg_stat_get_activity(NULL)
                                     WHERE application_name = 'holder'
                                       AND wait_event = 'PgSleep')",
                    lock_held(PG_AUTHID)
                ))
            ))
        });
        sleeping(primary, "dropper");
        let holder = s.spawn(|| {
            primary.psql(&format!(
                "SET application_name = 'holder';
                 BEGIN; LOCK TABLE pg_authid IN ACCESS EXCLUSIVE MODE;
                 SELECT 1 FROM pg_switch_wal();
                 {}COMMIT;",
                until(&file_exists(&release))
            ))
        });
        let observed = observer.join().unwrap();
        let dropped = dropper.join().unwrap();
        let held = holder.join().unwrap();
        let (Ok(output), Ok(_), Ok(_)) = (&observed, &dropped, &held) else {
            panic!("observer: {observed:?}; dropper: {dropped:?}; holder: {held:?}");
        };
        output.clone()
    });
    let found = marks(&output);
    eprintln!(
        "barrier: launcher waits {:?}, load {}",
        found["waits"],
        load()
    );
    // The drop was replayed while the lock was still held: the lock is
    // still there once the drop is seen.
    assert_eq!(
        found["dropped"].first().map(String::as_str),
        Some("t"),
        "{output}"
    );
    // The observer's wait for `waits_on_lock` showed the lock wait.
    let after = wait_state(standby, "a round after the lock", |s| s.n("rounds_ok") >= 1);
    assert_eq!(after.pid("pid"), pid, "{after:?}");
    let log = standby.log();
    assert!(
        !log.contains(&format!(
            "still waiting for backend with PID {pid} to accept ProcSignalBarrier"
        )),
        "{log}"
    );
    assert_eq!(exit_lines(&log, pid), 0, "{log}");
}

both!(a_long_vacuum_full_bounds_the_round, long_vacuum_round);

/// A VACUUM FULL of `pg_database`, the case that section 3.2 names, holds
/// its AccessExclusiveLock while it waits for one on the table's toast
/// table, which another session reads (cluster.c, `copy_table_data` on 18,
/// repack.c on 19). Rounds time out while it runs. The observer waits for
/// the lock, measures, and then writes the file that ends the reader's
/// transaction, so the lock lasts until the measure is done.
fn long_vacuum_round(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid("pid");
    drain_ticks(server);
    let release = server.data().parent().unwrap().join("release");
    let output = scope(|s| {
        // A login reads pg_database: the observer connects before the lock.
        let observer = s.spawn(|| {
            server.psql(&format!(
                "SET application_name = 'observer'; {}{}{}COPY (SELECT 1) TO '{}';",
                until(&lock_held(PG_DATABASE)),
                window(),
                sample(pid, 2),
                release.display()
            ))
        });
        sleeping(server, "observer");
        // The switch sends the lock's record once the VACUUM waits for the
        // toast table, after it locked pg_database.
        let reader = s.spawn(|| {
            cluster.primary.psql(&format!(
                "SET application_name = 'toast_reader';
                 BEGIN; SELECT count(*) FROM pg_toast.pg_toast_{PG_DATABASE};
                 {}SELECT 1 FROM pg_switch_wal();
                 {}COMMIT;",
                until(&format!(
                    "EXISTS (SELECT 1 FROM pg_locks WHERE relation = {PG_DATABASE_TOAST}
                             AND mode = 'AccessExclusiveLock' AND NOT granted)"
                )),
                until(&file_exists(&release))
            ))
        });
        sleeping(&cluster.primary, "toast_reader");
        let vacuum = s.spawn(|| cluster.primary.psql("VACUUM FULL pg_database"));
        let observed = observer.join().unwrap();
        let read = reader.join().unwrap();
        let vacuumed = vacuum.join().unwrap();
        let (Ok(output), Ok(_), Ok(_)) = (&observed, &read, &vacuumed) else {
            panic!("observer: {observed:?}; reader: {read:?}; vacuum: {vacuumed:?}");
        };
        output.clone()
    });
    check_drain(server, &output);
}
