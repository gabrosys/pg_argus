//! ProcSignal barriers: the commands of S4 and their replay, with a launcher that
//! checks, one that never checks, and an exporter in a long wait.

use super::*;

const EXPORTER: &str = "pg_argus test exporter";

/// Without a ProcSignal slot: a worker that waits on its latch and nothing else.
fn start_exporter(server: &Server) {
    assert_eq!(
        sql(
            server,
            &format!("SELECT start_handoff('pg_argus_test_exporter_main', '{EXPORTER}', 0)")
        ),
        "t"
    );
    wait_until("the exporter runs", || {
        server.worker_pid(EXPORTER).is_some()
    });
}

fn barrier_wait(name: &str) -> String {
    format!(
        "SET application_name = 'barrier_sampler';
         DO $do$ DECLARE n int := 0; ms int := 0; w text; BEGIN
           WHILE NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = '{name}') LOOP
             PERFORM pg_stat_clear_snapshot();
             PERFORM pg_sleep(0.005);
             n := n + 1;
             IF n > {polls} THEN RAISE EXCEPTION 'no session {name} in {limit:?}'; END IF;
           END LOOP;
           -- The command starts only once this name shows: a fast one cannot end unseen.
           PERFORM set_config('application_name', 'barrier_sampling', false);
           LOOP
             PERFORM pg_stat_clear_snapshot();
             SELECT wait_event INTO w FROM pg_stat_activity WHERE application_name = '{name}';
             EXIT WHEN NOT FOUND;
             IF w = 'ProcSignalBarrier' THEN ms := ms + 5; END IF;
             PERFORM pg_sleep(0.005);
           END LOOP;
           PERFORM set_config('argus_test.barrier_ms', ms::text, false);
         END $do$;
         SELECT current_setting('argus_test.barrier_ms');",
        polls = harness::LIMIT.as_millis() / 5,
        limit = harness::LIMIT,
    )
}

fn still_waiting(pid: i32) -> String {
    format!("still waiting for backend with PID {pid} to accept ProcSignalBarrier")
}

struct Barrier<'a> {
    setup: &'a str,
    command: &'a str,
    cleanup: &'a str,
    /// One mechanism for every command, so one command runs the controls.
    controls: bool,
}

fn barrier(case: &Barrier<'_>) {
    let cluster = Cluster::new(true, &["allow_in_place_tablespaces = on"]);
    let primary = &cluster.primary;
    let standby = cluster.standby.as_ref().unwrap();
    let primary_pid = running(primary).pid("pid");
    let standby_pid = running(standby).pid("pid");
    start_exporter(primary);
    start_exporter(standby);
    let exporters = [
        primary.worker_pid(EXPORTER).unwrap(),
        standby.worker_pid(EXPORTER).unwrap(),
    ];

    sql(primary, case.setup);
    cluster.replayed();
    let start = Instant::now();
    // Sampled every 5 ms: the time in the barrier wait is what S4 bounds, not its
    // checkpoints and copies.
    let barrier_ms = scope(|s| {
        let sampler = s.spawn(|| sql(primary, &barrier_wait("barrier_cmd")));
        // A barrier that never completes would end here, as an error.
        sql(
            primary,
            &format!(
                "SET application_name = 'barrier_cmd'; {}SET statement_timeout = '{}s'; {}",
                until(
                    "EXISTS (SELECT 1 FROM pg_stat_activity
                                WHERE application_name = 'barrier_sampling')"
                ),
                harness::LIMIT.as_secs(),
                case.command
            ),
        );
        sampler.join().unwrap().lines().last().unwrap().to_owned()
    });
    let on_primary = start.elapsed();
    let lsn = sql(primary, "SELECT pg_current_wal_insert_lsn()");
    harness::wait_for("the replay", || try_replayed(standby, &lsn));
    let with_replay = start.elapsed();
    let checkpoints: Vec<String> = primary
        .log()
        .lines()
        .filter(|line| line.contains("checkpoint complete"))
        .map(str::to_owned)
        .collect();
    eprintln!(
        "{}: {on_primary:?} on the primary, {barrier_ms} ms of it in the barrier, \
         {with_replay:?} with the replay, load {}; checkpoints: {checkpoints:#?}",
        case.command,
        load()
    );
    let barrier_ms: u64 = barrier_ms.parse().unwrap();
    // The command and its replay completed: the structural check.
    assert!(with_replay < harness::LIMIT, "{with_replay:?}");
    if harness::timing() {
        assert!(barrier_ms < 250, "{barrier_ms} ms in the barrier wait");
        // A command that waits 5 s for one process logs it (procsignal.c): the absence
        // of the line is the check; under I/O load SET TABLESPACE took 51 s with no wait
        // logged.
        assert!(!primary.log().contains(&still_waiting(primary_pid)));
        assert!(!standby.log().contains(&still_waiting(standby_pid)));
    }
    sql(primary, case.cleanup);
    cluster.replayed();
    if case.controls {
        controls(&cluster, case, [primary_pid, standby_pid]);
    }

    for log in [primary.log(), standby.log()] {
        for pid in exporters {
            if harness::timing() {
                assert!(!log.contains(&still_waiting(pid)), "{log}");
            }
        }
    }
    assert_eq!(primary.worker_pid(EXPORTER), Some(exporters[0]));
    assert_eq!(standby.worker_pid(EXPORTER), Some(exporters[1]));
}

fn controls(cluster: &Cluster, case: &Barrier<'_>, [primary_pid, standby_pid]: [i32; 2]) {
    let primary = &cluster.primary;
    let standby = cluster.standby.as_ref().unwrap();
    // Control: the primary's launcher never checks.
    sql(primary, case.setup);
    cluster.replayed();
    set(primary, "nocheck", 1);
    scope(|s| {
        let command = s.spawn(|| primary.psql(case.command));
        // Logged after 5 s of waiting for this launcher (procsignal.c), which never
        // absorbs the barrier until `nocheck` is cleared.
        wait_log(primary, &still_waiting(primary_pid));
        assert!(!command.is_finished(), "{} hangs", case.command);
        set(primary, "nocheck", 0);
        command.join().unwrap().unwrap();
    });
    cluster.replayed();
    sql(primary, case.cleanup);
    cluster.replayed();

    // Control: the standby's launcher never checks.
    sql(primary, case.setup);
    cluster.replayed();
    set(standby, "nocheck", 1);
    sql(primary, case.command);
    let lsn = sql(primary, "SELECT pg_current_wal_insert_lsn()");
    wait_log(standby, &still_waiting(standby_pid));
    assert!(
        !replayed(standby, &lsn),
        "the replay of {} hangs",
        case.command
    );
    set(standby, "nocheck", 0);
    harness::wait_for("the replay", || try_replayed(standby, &lsn));
    sql(primary, case.cleanup);
    cluster.replayed();
}

mod barriers {
    use super::{Barrier, barrier};

    #[test]
    fn drop_database() {
        barrier(&Barrier {
            setup: "CREATE DATABASE db1",
            command: "DROP DATABASE db1",
            cleanup: "SELECT 1",
            controls: true,
        });
    }

    #[test]
    fn set_tablespace() {
        barrier(&Barrier {
            setup: "CREATE TABLESPACE ts1 LOCATION ''; CREATE DATABASE db1",
            command: "ALTER DATABASE db1 SET TABLESPACE ts1",
            cleanup: "DROP DATABASE db1; DROP TABLESPACE ts1",
            controls: false,
        });
    }

    #[test]
    fn drop_tablespace_with_lingering_files() {
        // The file of the dropped table stays until the next checkpoint.
        barrier(&Barrier {
            setup: "CREATE TABLESPACE ts2 LOCATION '';
                    CREATE TABLE t2 (a int) TABLESPACE ts2;
                    INSERT INTO t2 VALUES (1); DROP TABLE t2",
            command: "DROP TABLESPACE ts2",
            cleanup: "SELECT 1",
            controls: false,
        });
    }

    #[cfg(feature = "pg19")]
    #[test]
    fn first_logical_slot() {
        barrier(&Barrier {
            setup: "SELECT 1",
            command: "SELECT 1 FROM pg_create_logical_replication_slot('ls', 'test_decoding')",
            cleanup: &format!(
                "SELECT pg_drop_replication_slot('ls');
                 DO $$ DECLARE n int := 0; BEGIN
                   WHILE current_setting('effective_wal_level') <> 'replica' LOOP
                     PERFORM pg_sleep(0.05);
                     n := n + 1;
                     IF n > {} THEN RAISE EXCEPTION 'still logical'; END IF;
                   END LOOP;
                 END $$",
                crate::harness::LIMIT.as_millis() / 50
            ),
            controls: false,
        });
    }
}

/// It needs a running-transactions record from the primary, which the primary
/// writes on request.
#[cfg(feature = "pg19")]
fn standby_slot(primary: &Server, standby: &Server) {
    scope(|s| {
        let create = s.spawn(|| {
            standby.psql("SELECT 1 FROM pg_create_logical_replication_slot('sb', 'test_decoding')")
        });
        let start = Instant::now();
        while !create.is_finished() {
            assert!(start.elapsed() < harness::LIMIT, "no standby slot");
            sql(primary, "SELECT pg_log_standby_snapshot()");
            sleep(Duration::from_millis(200));
        }
        assert_eq!(create.join().unwrap().as_deref(), Ok("1"));
    });
}

/// On 19 the end of recovery waits for a barrier when the standby has a
/// logical slot (logicalctl.c:766).
#[cfg(feature = "pg19")]
#[test]
fn a_promotion_with_a_logical_slot() {
    let opts = Options::default();
    let primary = Server::start(&opts);
    sql(&primary, &format!("{}{FUNCTIONS}", harness::HANDOFF_SQL));
    running(&primary);
    sql(
        &primary,
        "SELECT 1 FROM pg_create_logical_replication_slot('p', 'test_decoding')",
    );
    let main = primary.standby(&opts);
    let control = primary.standby(&opts);
    for standby in [&main, &control] {
        running(standby);
        harness::wait_for("decoding is on", || {
            Ok(try_sql(standby, "SHOW effective_wal_level")? == "logical")
        });
        standby_slot(&primary, standby);
    }

    let running_pid = running(&main).pid("pid");
    start_exporter(&main);
    let exporter = main.worker_pid(EXPORTER).unwrap();
    let start = Instant::now();
    // As in the first phase of `barrier`: the check is the absence of the
    // line, the time is bounded only against a hang (16.7 s seen at load 21).
    assert_eq!(
        sql(
            &main,
            &format!("SELECT pg_promote(true, {})", harness::LIMIT.as_secs())
        ),
        "t"
    );
    let promoted = start.elapsed();
    eprintln!("promotion: {promoted:?}, load {}", load());
    if harness::timing() {
        assert!(!main.log().contains(&still_waiting(running_pid)));
        assert!(!main.log().contains(&still_waiting(exporter)));
    }

    // Control: a launcher that never checks holds up the promotion.
    let pid = running(&control).pid("pid");
    set(&control, "nocheck", 1);
    assert_eq!(sql(&control, "SELECT pg_promote(true, 3)"), "f");
    assert_eq!(sql(&control, "SELECT pg_is_in_recovery()"), "t");
    wait_log(&control, &still_waiting(pid));
    set(&control, "nocheck", 0);
    harness::wait_for("the promotion", || {
        Ok(try_sql(&control, "SELECT pg_is_in_recovery()")? == "f")
    });
}

/// A barrier that is pending when a round's cancel is checked: `ProcessInterrupts`
/// raises the cancel first and clears `InterruptPending`, and no later
/// `CHECK_FOR_INTERRUPTS` runs it again. The launcher absorbs the barrier anyway
/// (section 3.1); the hook makes the two meet at one check.
#[test]
fn a_barrier_pending_at_the_cancel_of_a_round_is_absorbed() {
    let cluster = Cluster::new(false, &[]);
    let primary = &cluster.primary;
    let pid = running(primary).pid("pid");
    sql(primary, "CREATE DATABASE victim");
    set(primary, "round_ms", 20);
    let before = state(primary);
    set(primary, "collide", 1);
    wait_state(primary, "a round holds interrupts", |s| {
        s.n("colliding") == 1
    });
    // A barrier that is never absorbed would end here, as an error.
    sql(
        primary,
        &format!(
            "SET statement_timeout = '{}s';\nDROP DATABASE victim;",
            harness::LIMIT.as_secs()
        ),
    );
    // The barrier is absorbed at the check inside the round; the round ends after.
    let after = wait_state(primary, "the round of the collision ended", |s| {
        s.n("collisions") == 1 && s.n("rounds_failed") > before.n("rounds_failed")
    });
    assert_eq!(after.n("collided_with_barrier"), 1, "{after:?}");
    assert_eq!(after.n("last_code"), after.n("query_canceled"), "{after:?}");
    assert_eq!(after.pid("pid"), pid, "{after:?}");
    let log = primary.log();
    if harness::timing() {
        assert!(!log.contains(&still_waiting(pid)), "{log}");
    }
    assert_eq!(exit_lines(&log, pid), 0, "{log}");
}
