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
         up to the first round after it: gap {} us, longest round {} us, \
         longest log write {} us, load {}",
        found["waits"],
        after.n("max_gap_us"),
        after.n("max_round_us"),
        after.n("max_log_us"),
        load()
    );
    assert!(timed_out >= 3, "{after:?}");
    assert_eq!(after.n("last_code"), after.n("query_canceled"), "{after:?}");
    assert!(
        gap_less_log < 250_000 && open_less_log < 250_000,
        "{gap_less_log} {open_less_log} (with log writes {gap} {open})"
    );
    assert!(gap >= 100_000, "a round waited: {gap}");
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

both!(a_queued_vacuum_full_bounds_the_round, vacuum_round);

fn vacuum_round(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid("pid");
    drain_ticks(server);
    // A reader holds the table and an exclusive lock queues behind it: on a
    // primary VACUUM FULL, on a standby the replay of a LOCK TABLE. The
    // launcher's share lock then queues behind that one.
    let output = scope(|s| {
        let reader = s.spawn(|| {
            server.psql(&format!(
                "SET application_name = 'reader'; BEGIN; SELECT count(*) FROM pg_database;
                 {}{}{}COMMIT;",
                until(&lock_queued(PG_DATABASE)),
                window(),
                sample(pid, 2)
            ))
        });
        wait_until("the reader holds the table", || {
            sql(
                server,
                "SELECT count(*) > 0 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
                 WHERE a.application_name = 'reader' AND l.relation = 1262 AND l.granted",
            ) == "t"
        });
        let exclusive = if standby {
            "BEGIN; LOCK TABLE pg_database IN ACCESS EXCLUSIVE MODE; COMMIT;"
        } else {
            "VACUUM FULL pg_database"
        };
        let exclusive = s.spawn(|| cluster.primary.psql(exclusive));
        let output = reader.join().unwrap().unwrap();
        exclusive.join().unwrap().unwrap();
        output
    });
    check_drain(server, &output);
}
