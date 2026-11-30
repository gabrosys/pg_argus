//! The round timeout: lock waits of a round end after 100 ms, and the loop goes on.

use super::*;

/// The wake stands for the drain.
fn drain_ticks(server: &Server) {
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
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let conf = [KEEP_WAL, endpoint.as_str(), "pg_argus.export_interval = 1s"];
    (Cluster::new(standby, &conf), receiver)
}

fn window() -> String {
    format!(
        "SELECT launcher_set('gap_reset', 1); {}SELECT launcher_state();\n\
         SELECT pg_reload_conf();\n",
        mark("before")
    )
}

/// A log write can wait for the storage, which no timeout bounds (3.1): its time is
/// taken out of the gaps, and so is the run-queue wait, which is the scheduler's and
/// no work of the launcher. The rounds after the lock are not lock waits.
fn check_drain(server: &Server, output: &str) {
    let found = marks(output);
    let before = parse_state(&found["before"]);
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
    assert!(timed_out >= 3, "{after:?}");
    assert_eq!(after.n("last_code"), after.n("query_canceled"), "{after:?}");
    assert!(encoded > before.n("encoded"), "{encoded} {before:?}");
    assert!(reloads > before.n("reloads"), "{reloads} {before:?}");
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
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
}

both!(a_lock_on_pg_database_bounds_the_round, lock_round);

fn lock_round(standby: bool) {
    let (cluster, _receiver) = cluster(standby);
    let server = cluster.target();
    running(server);
    drain_ticks(server);
    let pid = running(server).pid("pid");
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(&cluster, LOCK_PG_DATABASE, PG_DATABASE, 6, &observe);
    check_drain(server, &output);
    // Logged once when it starts and once when it ends (3.2, 10.2).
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
        6,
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
    let cluster = Cluster::new(true, &["max_standby_streaming_delay = 0"]);
    let primary = &cluster.primary;
    let standby = cluster.target();
    sql(primary, "CREATE DATABASE victim");
    cluster.replayed();
    let before = running(standby);
    let pid = before.pid("pid");
    // Each round holds its snapshot of pg_database for 60 ms: one taken before the
    // update is replayed is still held when its prune is.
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
    assert!(
        !log.contains(&format!(
            "still waiting for backend with PID {pid} to accept ProcSignalBarrier"
        )),
        "{log}"
    );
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

fn first_cpu(pid: i32) -> String {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let list = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .unwrap()
        .trim();
    list.split([',', '-']).next().unwrap().to_owned()
}

fn shell(command: &str) {
    let status = std::process::Command::new("sh")
        .args(["-c", command])
        .status()
        .unwrap();
    assert!(status.success(), "{command}");
}

/// The gaps of the drain tests count the launcher's work and leave out its run-queue
/// wait: 400 ms of CPU between two checks shows in full, and 20 ms of CPU behind a
/// competitor that holds the launcher's only CPU stays 20 ms, whatever its wall time.
#[test]
fn a_gap_counts_work_and_not_the_run_queue() {
    let cluster = Cluster::new(false, &[]);
    let server = &cluster.primary;
    let pid = running(server).pid("pid");
    reset_gaps(server);
    set(server, "busy_ms", 400);
    let busy = wait_state(server, "the busy wake", |s| s.n("busy_done") == 1);
    assert!(busy.n("max_gap_less_log_us") >= 400_000, "{busy:?}");

    let cpu = first_cpu(pid);
    let mut competitor = std::process::Command::new("taskset")
        .args(["-c", &cpu, "sh", "-c", "while :; do :; done"])
        .spawn()
        .unwrap();
    shell(&format!(
        "taskset -p -c {cpu} {pid} && renice -n 19 -p {pid}"
    ));
    reset_gaps(server);
    set(server, "busy_ms", 20);
    let queued = wait_state(server, "the queued wake", |s| s.n("busy_done") == 2);
    competitor.kill().unwrap();
    competitor.wait().unwrap();
    eprintln!("busy: {busy:?}\nqueued: {queued:?}");
    assert!(queued.n("max_gap_us") > 100_000, "{queued:?}");
    assert!(queued.n("max_gap_queue_us") > 0, "{queued:?}");
    assert!(queued.n("max_gap_less_log_us") <= 100_000, "{queued:?}");
}
