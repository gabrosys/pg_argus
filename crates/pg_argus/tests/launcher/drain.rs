//! The round timeout: lock waits of a round end after 100 ms, and the loop goes on.

use super::*;

/// The wake stands for the drain. These tests are about the round timer.
fn drain_ticks(server: &Server) {
    set(server, "round_timer", 1);
    set(server, "round_ms", 200);
    set(server, "tick_ms", 20);
    let before = state(server);
    wait_state(server, "rounds", |s| {
        s.n("rounds_ok") >= before.n("rounds_ok") + 2
    });
}

/// A catalog lock on the primary holds the walsender's login: a standby that falls
/// behind the recycled segments cannot reconnect until the lock ends.
const KEEP_WAL: &str = "wal_keep_size = '64MB'";

/// The window holds a drain, a reload and an encode; the receiver takes the requests.
fn cluster(standby: bool) -> (Cluster, Receiver) {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let conf = [KEEP_WAL, endpoint.as_str(), "pg_argus.export_interval = 1s"];
    (Cluster::new(standby, &conf), receiver)
}

/// Under the lock: a reload, then waits until three rounds timed out, a request was
/// encoded and the reload was taken, all while the lock is held.
fn window() -> String {
    let base = |n: u32| format!("split_part(current_setting('argus_test.base'), ' ', {n})::bigint");
    format!(
        "SELECT launcher_set('gap_reset', 1); {}SELECT launcher_state();\n\
         SELECT set_config('argus_test.base', launcher_value('rounds_timed_out') || ' ' \
           || launcher_value('encoded') || ' ' || launcher_value('reloads'), false);\n\
         SELECT pg_reload_conf();\n{}{}SELECT launcher_value('last_code');\n",
        mark("before"),
        until(&format!(
            "launcher_value('rounds_timed_out') >= {} + 3 AND launcher_value('encoded') > {} \
             AND launcher_value('reloads') > {}",
            base(1),
            base(2),
            base(3)
        )),
        mark("drained"),
    )
}

/// A log write can wait for the storage, which no timeout bounds (3.1): its time is
/// taken out of the gaps, and so is the run-queue wait, which is the scheduler's and
/// no work of the launcher. The rounds after the lock are not lock waits.
fn check_drain(server: &Server, output: &str) {
    let found = marks(output);
    let before = parse_state(&found["before"]);
    // The last round that failed under the lock ended by its timer (3.2).
    assert_eq!(
        found["drained"][0],
        before.n("query_canceled").to_string(),
        "{output}"
    );
    // Command tags such as COMMIT follow the values.
    let released: Vec<u64> = found["released"]
        .iter()
        .filter_map(|v| v.parse().ok())
        .collect();
    let (gap, open, gap_less_log, open_less_log, encoded, reloads) = (
        released[1],
        released[2],
        released[3],
        released[4],
        released[5],
        released[6],
    );
    let after = wait_state(server, "a round after the lock", |s| {
        s.n("last_ok_round") > before.n("rounds_started")
            && s.n("rounds_timed_out") > before.n("rounds_timed_out")
    });
    let timed_out = after.n("rounds_timed_out") - before.n("rounds_timed_out");
    eprintln!(
        "drain gap {gap} us under the lock, {gap_less_log} us without log writes and \
         run-queue wait \
         (open {open}, {open_less_log}), {timed_out} rounds timed out, waits {:?}; \
         up to the first round after it: gap {} us ({} us without log writes and run-queue \
         wait, at most {} us of which), longest round less its log writes {} us ({} us of \
         log writes, {} us of run-queue wait, {} major faults), load {}",
        found["waits"],
        after.n("max_gap_us"),
        after.n("max_gap_less_log_us"),
        after.n("max_gap_queue_us"),
        after.n("max_round_less_log_us"),
        after.n("max_round_log_us"),
        after.n("max_round_queue_us"),
        after.n("max_round_faults"),
        load()
    );
    // Rounds ended by their timer, a request was encoded and the reload taken while
    // the lock was held: the window waited for all three.
    assert!(timed_out >= 3, "{after:?}");
    assert!(encoded > before.n("encoded"), "{encoded} {before:?}");
    assert!(reloads > before.n("reloads"), "{reloads} {before:?}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
    if !harness::timing() {
        return;
    }
    // Section 3.1: at least every 100 ms, the log writes being the storage's.
    assert!(
        gap_less_log <= 100_000 && open_less_log <= 100_000,
        "{gap_less_log} {open_less_log} (with log writes {gap} {open})"
    );
    // The 100 ms timer bounds the whole round (3.2); the log writes in it are the
    // storage's (3.1).
    assert!(
        after.n("max_round_less_log_us") >= 100_000,
        "a round waited: {after:?}"
    );
    assert!(after.n("max_round_less_log_us") < 250_000, "{after:?}");
}

both!(a_lock_on_pg_database_bounds_the_round, lock_round);

fn lock_round(standby: bool) {
    let (cluster, _receiver) = cluster(standby);
    let server = cluster.target();
    running(server);
    drain_ticks(server);
    let pid = running(server).pid("pid");
    // No condition is open: the last round started succeeded.
    wait_state(server, "a round that succeeded last", |s| {
        s.n("last_ok_round") == s.n("rounds_started")
    });
    let start = server.log().len();
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(&cluster, LOCK_PG_DATABASE, PG_DATABASE, &observe);
    check_drain(server, &output);
    // Logged once when it starts and once when it ends (3.2, 10.2). The timer can
    // also end a round before or after the lock: each condition has its own pair.
    let prefix = format!("[{pid}] LOG:  pg_argus: planning round ");
    let mut lines: Vec<String> = Vec::new();
    let mut found = None;
    wait_until("the end of the condition under the lock", || {
        let log = server.log();
        lines = log
            .get(start..)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.contains(&prefix))
            .map(str::to_owned)
            .collect();
        found = lock_condition(&lines, &prefix);
        found.is_some()
    });
    let (first, last) = found.unwrap();
    let pairs = &lines[first..=last];
    for (i, line) in pairs.iter().enumerate() {
        assert_eq!(
            failed_rounds(line, &prefix).is_some(),
            i % 2 == 1,
            "{pairs:#?}"
        );
    }
    assert!(
        lines[last - 1].ends_with("pg_argus: planning round timed out"),
        "{pairs:#?}"
    );
}

/// The count of failed rounds that a line ending a condition names.
fn failed_rounds(line: &str, prefix: &str) -> Option<u64> {
    line.split_once(&format!("{prefix}succeeded after "))
        .and_then(|(_, rest)| rest.split(' ').next()?.parse().ok())
}

/// The lines from the first start of a condition to the end of the one under the
/// lock, in which every round failed, at least three. A first line that ends a
/// condition was written before the window.
fn lock_condition(lines: &[String], prefix: &str) -> Option<(usize, usize)> {
    let first = usize::from(
        lines
            .first()
            .is_some_and(|l| failed_rounds(l, prefix).is_some()),
    );
    let last = (first + 1..lines.len())
        .find(|&i| failed_rounds(&lines[i], prefix).is_some_and(|n| n >= 3))?;
    Some((first, last))
}

both!(a_reindex_bounds_the_round, reindex_round);

fn reindex_round(standby: bool) {
    let (cluster, _receiver) = cluster(standby);
    let server = cluster.target();
    assert_eq!(
        sql(
            &cluster.primary,
            "SELECT 'pg_authid_rolname_index'::regclass::oid"
        ),
        ROLNAME_INDEX.to_string()
    );
    restart_launcher(server);
    // So that every round looks the role up in the index.
    set(server, "cold", 1);
    drain_ticks(server);
    let pid = running(server).pid("pid");
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(
        &cluster,
        "REINDEX INDEX pg_authid_rolname_index",
        ROLNAME_INDEX,
        &observe,
    );
    check_drain(server, &output);
}

const PG_AUTHID: u32 = 1260;
const PG_DATABASE_TOAST: u32 = 4177;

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

/// Design 3.2: the replay of a prune of `pg_database` conflicts with the scan's
/// snapshot (`max_standby_streaming_delay = 0` cancels at once).
#[test]
fn a_recovery_conflict_in_the_scan_fails_one_round() {
    // No collector holds a snapshot on the primary.
    let cluster = Cluster::new(
        true,
        &[
            "max_standby_streaming_delay = 0",
            "pg_argus.builtin_metrics = off",
        ],
    );
    let primary = &cluster.primary;
    let standby = cluster.target();
    sql(primary, "CREATE DATABASE victim");
    cluster.replayed();
    let before = running(standby);
    let pid = before.pid("pid");
    // A round holds its snapshot of pg_database, and the buffer pin, until the
    // release below: it was taken before the update.
    set(standby, "round_ms", 20);
    set(standby, "scan_hold", 1);
    wait_state(standby, "a round holds its scan", |s| {
        s.n("scans_held") > before.n("scans_held")
    });
    // The update leaves a dead version, which the vacuum prunes once no snapshot
    // of the primary can see it; the switch sends both at once.
    let xid = sql(
        primary,
        "BEGIN; ALTER DATABASE victim CONNECTION LIMIT 1; SELECT pg_current_xact_id(); COMMIT;",
    )
    .lines()
    .find_map(|line| line.parse::<u64>().ok())
    .unwrap();
    sql(
        primary,
        &format!(
            "{}VACUUM pg_database;
             SELECT 1 FROM pg_switch_wal();",
            until(&format!(
                "NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid <> pg_backend_pid()
                   AND (age(backend_xmin) >= age('{xid}'::xid) OR age(backend_xid) >= age('{xid}'::xid)))"
            ))
        ),
    );
    cluster.replayed();
    let conflicted = wait_state(standby, "the conflict", |s| {
        s.n("conflicts") > before.n("conflicts")
    });
    set(standby, "scan_hold", 0);
    let after = wait_state(standby, "a round after the conflict", |s| {
        s.n("rounds_ok") > conflicted.n("rounds_ok")
            && s.n("last_ok_round") > conflicted.n("rounds_started")
    });
    eprintln!(
        "conflicts on the standby, snapshot {} buffer pin {}, load {}",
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

/// Design 3.2: the launcher absorbs the barrier of the replay of DROP DATABASE while
/// its rounds wait on the replayed lock on `pg_authid`.
#[test]
fn a_barrier_is_absorbed_while_a_round_waits_on_a_lock() {
    let cluster = Cluster::new(true, &[KEEP_WAL]);
    let primary = &cluster.primary;
    let standby = cluster.target();
    sql(primary, "CREATE DATABASE victim");
    sql(primary, "CREATE ROLE argus_monitor");
    cluster.replayed();
    let pid = running(standby).pid("pid");
    // The launcher then waits on the lock nearly all the time.
    set(standby, "round_ms", 1);
    wait_state(standby, "the role is read", |s| s.n("role_exists") == 1);
    let release = standby.data().parent().unwrap().join("release");
    let output = scope(|s| {
        // A login reads pg_authid, so every session connects before the lock.
        let observer = s.spawn(|| {
            standby.psql(&format!(
                "SET application_name = 'observer'; {}{}{}{}{}SELECT {};\n{}SELECT launcher_value('rounds_ok');\nCOPY (SELECT 1) TO '{}';",
                until(&lock_held(PG_AUTHID)),
                until(&waits_on_lock(pid)),
                sample(pid, 1),
                until("NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'victim')"),
                mark("dropped"),
                lock_held(PG_AUTHID),
                mark("ok_under_lock"),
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
    // Counted while the lock was held: rounds that ended before it do not count.
    let under_lock: u64 = found["ok_under_lock"]
        .first()
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let after = wait_state(standby, "a round after the lock", |s| {
        s.n("rounds_ok") > under_lock
    });
    assert_eq!(after.pid("pid"), pid, "{after:?}");
    let log = standby.log();
    // procsignal.c logs a wait of 5 s.
    if harness::timing() {
        assert!(
            !log.contains(&format!(
                "still waiting for backend with PID {pid} to accept ProcSignalBarrier"
            )),
            "{log}"
        );
    }
    assert_eq!(exit_lines(&log, pid), 0, "{log}");
}

both!(a_long_vacuum_full_bounds_the_round, long_vacuum_round);

/// Section 3.2 names it: VACUUM FULL holds its lock on `pg_database` while it waits
/// for the toast table (cluster.c on 18, repack.c on 19).
fn long_vacuum_round(standby: bool) {
    let (cluster, _receiver) = cluster(standby);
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
        // The switch sends the lock's record once the VACUUM waits for the toast table,
        // after it locked pg_database.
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

fn reset_gaps(server: &Server) {
    set(server, "gap_reset", 1);
    wait_state(server, "the reset is seen", |s| {
        s.n("gap_resets_seen") == s.n("gap_resets")
    });
}

/// The gaps of the drain tests count the launcher's work: 400 ms of CPU between two
/// checks shows in full, whatever is left out of them as storage or run-queue time.
#[test]
fn a_gap_counts_work() {
    let cluster = Cluster::new(false, &[]);
    let server = &cluster.primary;
    running(server);
    reset_gaps(server);
    set(server, "busy_ms", 400);
    let busy = wait_state(server, "the check after the busy wake", |s| {
        s.n("busy_done") == 1 && s.n("checks") > s.n("checks_at_busy")
    });
    assert!(busy.n("max_gap_less_log_us") >= 400_000, "{busy:?}");
}
