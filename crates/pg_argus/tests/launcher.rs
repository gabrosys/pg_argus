//! The launcher process (design sections 3.1 and 3.2): signals, restart,
//! shutdown, ProcSignal barriers, the timeout of a planning round, role
//! membership and the timeouts of the server. Most cases run on a primary
//! and on a standby, whose launcher is the one under test.
#![cfg(feature = "test-hooks")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    missing_docs,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use std::collections::HashMap;
use std::fs;
use std::thread::{scope, sleep};
use std::time::{Duration, Instant, SystemTime};

use harness::{Options, Server, kill, runs_in, wait_log, wait_until};

const NAME: &str = "pg_argus launcher";
const SIGHUP: i32 = 1;
const SIGINT: i32 = 2;

const FUNCTIONS: &str = "
CREATE FUNCTION launcher_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_set_wrapper';
CREATE FUNCTION launcher_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_state_wrapper';
CREATE FUNCTION launcher_value(text) RETURNS bigint LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_value_wrapper';
CREATE FUNCTION launcher_missing() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_missing_wrapper';
CREATE FUNCTION start_handoff(text, text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_start_handoff_worker_wrapper';
";

// ------------------------------------------------------------------ helpers

struct State(HashMap<String, String>);

impl State {
    fn n(&self, name: &str) -> u64 {
        self.0
            .get(name)
            .unwrap_or_else(|| panic!("no {name} in {self:?}"))
            .parse()
            .unwrap()
    }

    fn pid(&self) -> i32 {
        i32::try_from(self.n("pid")).unwrap()
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut pairs: Vec<_> = self.0.iter().collect();
        pairs.sort();
        write!(f, "{pairs:?}")
    }
}

fn state(server: &Server) -> State {
    let text = server
        .psql("SELECT launcher_state()")
        .expect("read the state");
    State(
        text.lines()
            .filter_map(|line| line.split_once('='))
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
    )
}

fn wait_state(server: &Server, what: &str, condition: impl Fn(&State) -> bool) -> State {
    let mut last = None;
    wait_until(what, || {
        let now = state(server);
        let done = condition(&now);
        last = Some(now);
        done
    });
    last.unwrap()
}

fn set(server: &Server, name: &str, value: i64) {
    assert_eq!(
        server
            .psql(&format!("SELECT launcher_set('{name}', {value})"))
            .as_deref(),
        Ok("t"),
        "{name}"
    );
}

fn sql(server: &Server, text: &str) -> String {
    server
        .psql(text)
        .unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// Waits until the launcher runs and has published itself; returns the
/// state then.
fn running(server: &Server) -> State {
    let state = wait_state(server, "the launcher runs", |s| {
        s.n("starts") >= 1 && s.n("pid") != 0 && s.n("pid") == s.n("block_pid")
    });
    wait_until("the launcher has its title", || {
        server.worker_pid(NAME) == Some(state.pid())
    });
    state
}

/// A primary, and a standby of it when `standby`. The launcher under test is
/// the standby's when there is one.
struct Cluster {
    primary: Server,
    standby: Option<Server>,
}

impl Cluster {
    fn new(standby: bool, conf: &[&str]) -> Cluster {
        let opts = Options::conf(conf);
        let primary = Server::start(&opts);
        sql(&primary, FUNCTIONS);
        running(&primary);
        let standby = standby.then(|| {
            let standby = primary.standby(&opts);
            running(&standby);
            standby
        });
        Cluster { primary, standby }
    }

    /// The server whose launcher is tested.
    fn target(&self) -> &Server {
        self.standby.as_ref().unwrap_or(&self.primary)
    }

    /// Waits until the standby, if any, has replayed what the primary wrote.
    fn replayed(&self) {
        if let Some(standby) = &self.standby {
            let lsn = sql(&self.primary, "SELECT pg_current_wal_insert_lsn()");
            wait_until("the standby replays", || replayed(standby, &lsn));
        }
    }
}

fn replayed(standby: &Server, lsn: &str) -> bool {
    sql(
        standby,
        &format!("SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn"),
    ) == "t"
}

/// Two tests of `body`: on a primary and on a standby.
macro_rules! both {
    ($name:ident, $body:ident) => {
        mod $name {
            #[test]
            fn primary() {
                super::$body(false);
            }
            #[test]
            fn standby() {
                super::$body(true);
            }
        }
    };
}

// A lock on pg_database, or on an index of pg_authid, makes every new
// connection wait: each test observes from a session that was open before
// the lock, in SQL.

/// SQL that waits, at most 120 s, until `condition` is true.
fn until(condition: &str) -> String {
    format!(
        "DO $do$ DECLARE n int := 0; BEGIN
           WHILE NOT ({condition}) LOOP
             PERFORM pg_stat_clear_snapshot();
             PERFORM pg_sleep(0.01);
             n := n + 1;
             IF n > 12000 THEN RAISE EXCEPTION 'not in 120 s: %', $c${condition}$c$; END IF;
           END LOOP;
         END $do$;\n"
    )
}

fn lock_held(oid: u32) -> String {
    format!(
        "EXISTS (SELECT 1 FROM pg_locks WHERE relation = {oid}
                 AND mode = 'AccessExclusiveLock' AND granted)"
    )
}

fn lock_queued(oid: u32) -> String {
    format!(
        "EXISTS (SELECT 1 FROM pg_locks WHERE relation = {oid}
                 AND mode = 'AccessExclusiveLock' AND NOT granted)"
    )
}

/// The launcher waits for a heavyweight lock on a relation.
fn waits_on_lock(pid: i32) -> String {
    format!("(SELECT wait_event FROM pg_stat_get_activity({pid})) IS NOT DISTINCT FROM 'relation'")
}

/// SQL that prints `mark:NAME`, so that `marks` finds what follows.
fn mark(name: &str) -> String {
    format!("SELECT 'mark:{name}';\n")
}

/// The output of a script, by mark: the lines after each `mark:` line.
fn marks(output: &str) -> HashMap<String, Vec<String>> {
    let mut found: HashMap<String, Vec<String>> = HashMap::new();
    let mut current = None;
    for line in output.lines() {
        if let Some(name) = line.strip_prefix("mark:") {
            current = Some(name.to_owned());
            found.entry(name.to_owned()).or_default();
        } else if let Some(name) = &current {
            found.get_mut(name).unwrap().push(line.to_owned());
        }
    }
    found
}

fn parse_state(lines: &[String]) -> State {
    State(
        lines
            .iter()
            .filter_map(|line| line.split_once('='))
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
    )
}

/// Runs `observe` on the target while the primary holds the lock that
/// `lock` takes on the relation `oid`. On a primary one session does both
/// and the lock goes at its end. On a standby the observer starts first and
/// waits for the replayed lock, which goes after `seconds` on the primary.
/// Returns the observer's output.
fn under_lock(cluster: &Cluster, lock: &str, oid: u32, seconds: u32, observe: &str) -> String {
    let Some(standby) = &cluster.standby else {
        return sql(
            &cluster.primary,
            &format!("BEGIN; {lock}; {observe} COMMIT;"),
        );
    };
    scope(|s| {
        let observer = s.spawn(|| {
            standby.psql(&format!(
                "SET application_name = 'observer'; {}{observe}",
                until(&lock_held(oid))
            ))
        });
        wait_until("the observer waits", || {
            sql(
                standby,
                "SELECT count(*) > 0 FROM pg_stat_activity
                 WHERE application_name = 'observer' AND wait_event = 'PgSleep'",
            ) == "t"
        });
        let holder = s.spawn(|| {
            cluster
                .primary
                // The lock's record sits in a page that nothing else fills
                // and is sent once flushed: a switch of the segment flushes
                // it (a flushed logical message does not on 19).
                .psql(&format!(
                    "BEGIN; {lock};
                     SELECT 1 FROM pg_switch_wal();
                     SELECT pg_sleep({seconds}); COMMIT;"
                ))
        });
        // A holder that failed leaves the observer waiting for a lock that
        // never comes, until its own limit; both results are reported.
        let observed = observer.join().unwrap();
        let held = holder.join().unwrap();
        let (Ok(output), Ok(_)) = (&observed, &held) else {
            panic!("observer: {observed:?}; holder: {held:?}");
        };
        output.clone()
    })
}

/// SQL that follows the wait event of the launcher for `seconds`, and
/// prints its changes, with their time in ms, after `mark:waits`; then,
/// after `mark:released`, the time on the launcher's clock, the largest gap
/// between two wakes so far and the time since the last wake, in us.
fn sample(pid: i32, seconds: u32) -> String {
    format!(
        "DO $do$ DECLARE w text; prev text := ''; acc text := '';
                         t0 timestamptz := clock_timestamp();
         BEGIN
           WHILE clock_timestamp() < t0 + interval '{seconds} s' LOOP
             PERFORM pg_stat_clear_snapshot();
             SELECT coalesce(wait_event_type, 'cpu') || '/' || coalesce(wait_event, '')
               INTO w FROM pg_stat_get_activity({pid});
             w := coalesce(w, 'gone');
             IF w <> prev THEN
               acc := acc || ' ' || round(extract(epoch FROM clock_timestamp() - t0) * 1000)
                      || ':' || w;
               prev := w;
             END IF;
             PERFORM pg_sleep(0.005);
           END LOOP;
           PERFORM set_config('argus_test.waits', acc, false);
         END $do$;
         {}SELECT current_setting('argus_test.waits');
         {}SELECT launcher_value('now');
         SELECT launcher_value('max_gap_us');
         SELECT (launcher_value('now') - launcher_value('last_wake')) / 1000;\n",
        mark("waits"),
        mark("released"),
    )
}

const LOCK_PG_DATABASE: &str = "LOCK TABLE pg_database IN ACCESS EXCLUSIVE MODE";
const PG_DATABASE: u32 = 1262;
/// `pg_authid_rolname_index`.
const ROLNAME_INDEX: u32 = 2676;

/// The first state in which the block no longer has the launcher of
/// `before`: its exit callback cleared the PID, before the restart 10 s later
/// publishes another.
fn cleared(server: &Server, before: &State) -> State {
    let cleared = wait_state(server, "the PID changes", |s| {
        s.n("block_pid") != before.n("pid")
    });
    assert_eq!(
        cleared.n("starts"),
        before.n("starts"),
        "before the restart: {cleared:?}"
    );
    cleared
}

fn load() -> String {
    fs::read_to_string("/proc/loadavg").unwrap_or_default()
}

fn exit_lines(log: &str, pid: i32) -> usize {
    log.lines()
        .filter(|line| line.contains(&format!("\"{NAME}\" (PID {pid}) exited with exit code 1")))
        .count()
}

/// User and system CPU time of `pid`, in clock ticks (proc(5)).
fn cpu_ticks(pid: i32) -> u64 {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    // utime and stime are fields 14 and 15; the state, field 3, is first.
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

/// SIGINT is in the set of ignored signals of `pid`.
fn ignores_sigint(pid: i32) -> bool {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("SigIgn:"))
        .unwrap()
        .trim();
    u64::from_str_radix(mask, 16).unwrap() & (1 << (SIGINT - 1)) != 0
}

// ------------------------------------------------------------ step 1

both!(a_cancel_leaves_the_launcher, cancel);

fn cancel(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid();
    assert!(ignores_sigint(pid), "SIGINT is ignored");
    for _ in 0..2 {
        assert_eq!(
            sql(server, &format!("SELECT pg_cancel_backend({pid})")),
            "t"
        );
    }
    kill(pid, SIGINT);
    sleep(Duration::from_secs(1));
    let after = state(server);
    assert_eq!(after.pid(), pid, "{after:?}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
    assert_eq!(server.worker_pid(NAME), Some(pid));
    // It still takes interrupts: a memory-context dump is answered.
    assert_eq!(
        sql(
            server,
            &format!("SELECT pg_log_backend_memory_contexts({pid})")
        ),
        "t"
    );
    wait_log(
        server,
        &format!("[{pid}] LOG:  logging memory contexts of PID {pid}"),
    );
    assert_eq!(exit_lines(&server.log(), pid), 0);
}

both!(a_terminated_launcher_restarts_after_10_s, terminate);

fn terminate(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid();
    let data = server.data();
    let (signalled, gone_at, cleared) = scope(|s| {
        let watch = s.spawn(|| {
            let start = Instant::now();
            while runs_in(pid, &data) && start.elapsed() < Duration::from_secs(150) {
                sleep(Duration::from_millis(1));
            }
            (SystemTime::now(), Instant::now())
        });
        let signalled = sql(
            server,
            &format!(
                "SELECT extract(epoch FROM clock_timestamp()) || ' ' || pg_terminate_backend({pid})"
            ),
        );
        let cleared = cleared(server, &before);
        (signalled, watch.join().unwrap(), cleared)
    });
    let (signalled, terminated) = signalled.split_once(' ').unwrap();
    assert_eq!(terminated, "true");
    let gone = gone_at
        .0
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        - signalled.parse::<f64>().unwrap();
    let gone = Duration::from_secs_f64(gone.max(0.0));
    assert_eq!(cleared.n("block_pid"), 0, "{cleared:?}");
    wait_until("a new launcher", || {
        server.worker_pid(NAME).is_some_and(|new| new != pid)
    });
    // From the end of the old one.
    let restart = gone_at.1.elapsed();
    let after = running(server);
    eprintln!(
        "terminate: gone after {gone:?}, restarted after {restart:?}, load {}",
        load()
    );
    assert!(gone < Duration::from_secs(1), "{gone:?}");
    assert!(
        restart >= Duration::from_secs(9) && restart <= Duration::from_secs(13),
        "{restart:?}"
    );
    assert_eq!(after.n("epoch"), before.n("epoch") + 1, "{after:?}");
    assert_eq!(after.n("block_epoch"), after.n("epoch"), "{after:?}");
    assert_ne!(after.pid(), pid);
    let log = server.log();
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    assert!(
        log.contains(&format!(
            "[{pid}] FATAL:  terminating background worker \"{NAME}\" due to administrator command"
        )),
        "{log}"
    );
}

fn shutdown(standby: bool, mode: &str) {
    let mut cluster = Cluster::new(standby, &[]);
    let pid = running(cluster.target()).pid();
    let server = cluster.standby.as_mut().unwrap_or(&mut cluster.primary);
    let elapsed = server.stop(mode);
    let log = server.log();
    eprintln!("{mode} stop in {elapsed:?}, load {}", load());
    assert_eq!(
        log.matches("pg_argus test: launcher started").count(),
        1,
        "no restart: {log}"
    );
    assert!(!runs_in(pid, &server.data()));
    if mode != "immediate" {
        assert_eq!(exit_lines(&log, pid), 1, "{log}");
    }
}

mod a_shutdown_restarts_nothing {
    #[test]
    fn smart_primary() {
        super::shutdown(false, "smart");
    }
    #[test]
    fn fast_primary() {
        super::shutdown(false, "fast");
    }
    #[test]
    fn immediate_primary() {
        super::shutdown(false, "immediate");
    }
    #[test]
    fn smart_standby() {
        super::shutdown(true, "smart");
    }
    #[test]
    fn fast_standby() {
        super::shutdown(true, "fast");
    }
    #[test]
    fn immediate_standby() {
        super::shutdown(true, "immediate");
    }
}

both!(sigterm_ends_a_lock_wait, sigterm_in_lock_wait);

fn sigterm_in_lock_wait(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid();
    let data = server.data();
    let (output, gone) = scope(|s| {
        let watch = s.spawn(|| {
            let start = Instant::now();
            while runs_in(pid, &data) && start.elapsed() < Duration::from_secs(150) {
                sleep(Duration::from_millis(1));
            }
            SystemTime::now()
        });
        let output = under_lock(
            &cluster,
            LOCK_PG_DATABASE,
            PG_DATABASE,
            15,
            &format!(
                "SELECT launcher_set('probe', 1);
                 {}{}SELECT extract(epoch FROM clock_timestamp());
                 SELECT pg_terminate_backend({pid});
                 {}",
                until(&waits_on_lock(pid)),
                mark("signalled"),
                until(&format!(
                    "NOT EXISTS (SELECT 1 FROM pg_stat_get_activity({pid}) WHERE pid IS NOT NULL)"
                )),
            ),
        );
        (output, watch.join().unwrap())
    });
    let signalled: f64 = marks(&output)["signalled"][0].parse().unwrap();
    let gone = gone
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        - signalled;
    eprintln!(
        "SIGTERM in a lock wait: gone after {gone:.4} s, load {}",
        load()
    );
    assert!((0.0..0.5).contains(&gone), "{gone}");
    // The postmaster logs the exit when it has reaped the process.
    wait_until("the exit line", || exit_lines(&server.log(), pid) >= 1);
    let log = server.log();
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    assert!(
        log.contains(&format!(
            "[{pid}] FATAL:  terminating background worker \"{NAME}\" due to administrator command"
        )),
        "{log}"
    );
}

both!(a_wake_consumed_by_a_lock_wait_is_not_lost, consumed_wake);

fn consumed_wake(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid();
    // Rounds every 60 s; a reload runs one at once and schedules the next.
    set(server, "round_ms", 60_000);
    let before = state(server);
    kill(pid, SIGHUP);
    wait_state(server, "the reload", |s| {
        s.n("reloads") == before.n("reloads") + 1 && s.n("rounds_ok") > before.n("rounds_ok")
    });
    let before = state(server);
    // The wait for the lock resets the latch that SIGHUP sets.
    let output = under_lock(
        &cluster,
        LOCK_PG_DATABASE,
        PG_DATABASE,
        10,
        &format!(
            "SELECT launcher_set('probe', 1);
             {}SELECT pg_reload_conf(); SELECT pg_sleep(0.3);
             {}SELECT launcher_value('reloads');
             {}SELECT wait_event FROM pg_stat_get_activity({pid});",
            until(&waits_on_lock(pid)),
            mark("reloads"),
            mark("wait"),
        ),
    );
    let found = marks(&output);
    assert_eq!(
        found["reloads"][0],
        before.n("reloads").to_string(),
        "not yet"
    );
    assert_eq!(found["wait"][0], "relation");
    let after = wait_state(server, "the reload after the lock", |s| {
        s.n("reloads") == before.n("reloads") + 1
    });
    let late = Duration::from_nanos(after.n("reload_at") - after.n("probe_end"));
    eprintln!(
        "consumed wake: reload {late:?} after the lock, load {}",
        load()
    );
    assert_eq!(after.n("probes_done"), before.n("probes_done") + 1);
    assert!(after.n("reload_at") >= after.n("probe_end"), "{after:?}");
    assert!(late < Duration::from_secs(1), "{late:?}");
    assert_eq!(after.pid(), pid);
}

both!(a_wake_consumed_by_an_inner_wait_is_not_lost, inner_wake);

/// The same with a wait of the test hooks that resets the latch at each
/// wake and ends at its own timeout only: no other wake can follow the
/// consumed one, so the reload waits for the loop's 60 s unless the state is
/// read before the wait.
fn inner_wake(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid();
    set(server, "round_ms", 60_000);
    let before = state(server);
    kill(pid, SIGHUP);
    wait_state(server, "the reload", |s| {
        s.n("reloads") == before.n("reloads") + 1 && s.n("rounds_ok") > before.n("rounds_ok")
    });
    let before = state(server);
    set(server, "inner_ms", 3000);
    wait_state(server, "the inner wait", |s| s.n("inner_active") == 1);
    kill(pid, SIGHUP);
    let after = wait_state(server, "the reload after the inner wait", |s| {
        s.n("reloads") == before.n("reloads") + 1
    });
    let late = Duration::from_nanos(after.n("reload_at").saturating_sub(after.n("inner_end")));
    eprintln!("inner wait: reload {late:?} after its end, load {}", load());
    assert!(after.n("inner_end") > before.n("inner_end"), "{after:?}");
    assert!(
        after.n("reload_at") >= after.n("inner_end"),
        "consumed: {after:?}"
    );
    assert!(late < Duration::from_secs(1), "{late:?}");
    assert_eq!(after.pid(), pid);
}

// ------------------------------------------------------------ step 2

const EXPORTER: &str = "pg_argus test exporter";

/// Starts an exporter double: a worker without a ProcSignal slot that waits
/// on its latch and nothing else.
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

fn still_waiting(pid: i32) -> String {
    format!("still waiting for backend with PID {pid} to accept ProcSignalBarrier")
}

/// A command that waits for a ProcSignal barrier, on the primary and in its
/// replay on a standby.
struct Barrier<'a> {
    setup: &'a str,
    command: &'a str,
    cleanup: &'a str,
}

fn barrier(case: &Barrier<'_>) {
    let cluster = Cluster::new(true, &["allow_in_place_tablespaces = on"]);
    let primary = &cluster.primary;
    let standby = cluster.standby.as_ref().unwrap();
    let primary_pid = running(primary).pid();
    let standby_pid = running(standby).pid();
    start_exporter(primary);
    start_exporter(standby);
    let exporters = [
        primary.worker_pid(EXPORTER).unwrap(),
        standby.worker_pid(EXPORTER).unwrap(),
    ];

    // Launchers that check and exporters in a long wait: nothing waits.
    sql(primary, case.setup);
    cluster.replayed();
    let start = Instant::now();
    // A barrier that never completes would end here, as an error.
    sql(
        primary,
        &format!("SET statement_timeout = '120s'; {}", case.command),
    );
    let on_primary = start.elapsed();
    let lsn = sql(primary, "SELECT pg_current_wal_insert_lsn()");
    wait_until("the replay", || replayed(standby, &lsn));
    let with_replay = start.elapsed();
    eprintln!(
        "{}: {on_primary:?} on the primary, {with_replay:?} with the replay, load {}",
        case.command,
        load()
    );
    // A command that waits 5 s for one process logs it (procsignal.c): the
    // absence of the line is the check. The time is bounded only against a
    // hang, by the harness's limit: under I/O load SET TABLESPACE took 51 s
    // with checkpoints and no barrier wait logged.
    assert!(with_replay < Duration::from_secs(120), "{with_replay:?}");
    assert!(!primary.log().contains(&still_waiting(primary_pid)));
    assert!(!standby.log().contains(&still_waiting(standby_pid)));
    sql(primary, case.cleanup);
    cluster.replayed();

    // Control: the primary's launcher never checks.
    sql(primary, case.setup);
    cluster.replayed();
    set(primary, "nocheck", 1);
    scope(|s| {
        let command = s.spawn(|| primary.psql(case.command));
        sleep(Duration::from_millis(2500));
        assert!(!command.is_finished(), "{} hangs", case.command);
        wait_log(primary, &still_waiting(primary_pid));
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
    sleep(Duration::from_millis(2500));
    assert!(
        !replayed(standby, &lsn),
        "the replay of {} hangs",
        case.command
    );
    wait_log(standby, &still_waiting(standby_pid));
    set(standby, "nocheck", 0);
    wait_until("the replay", || replayed(standby, &lsn));
    sql(primary, case.cleanup);
    cluster.replayed();

    for log in [primary.log(), standby.log()] {
        for pid in exporters {
            assert!(!log.contains(&still_waiting(pid)), "{log}");
        }
    }
    assert_eq!(primary.worker_pid(EXPORTER), Some(exporters[0]));
    assert_eq!(standby.worker_pid(EXPORTER), Some(exporters[1]));
}

mod barriers {
    use super::{Barrier, barrier};

    #[test]
    fn drop_database() {
        barrier(&Barrier {
            setup: "CREATE DATABASE db1",
            command: "DROP DATABASE db1",
            cleanup: "SELECT 1",
        });
    }

    #[test]
    fn set_tablespace() {
        barrier(&Barrier {
            setup: "CREATE TABLESPACE ts1 LOCATION ''; CREATE DATABASE db1",
            command: "ALTER DATABASE db1 SET TABLESPACE ts1",
            cleanup: "DROP DATABASE db1; DROP TABLESPACE ts1",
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
        });
    }

    #[cfg(feature = "pg19")]
    #[test]
    fn first_logical_slot() {
        barrier(&Barrier {
            setup: "SELECT 1",
            command: "SELECT 1 FROM pg_create_logical_replication_slot('ls', 'test_decoding')",
            cleanup: "SELECT pg_drop_replication_slot('ls');
                      DO $$ BEGIN
                        WHILE current_setting('effective_wal_level') <> 'replica' LOOP
                          PERFORM pg_sleep(0.05);
                        END LOOP;
                      END $$",
        });
    }
}

/// Creates a logical slot on a standby: it needs a running-transactions
/// record from the primary, which the primary writes on request.
#[cfg(feature = "pg19")]
fn standby_slot(primary: &Server, standby: &Server) {
    scope(|s| {
        let create = s.spawn(|| {
            standby.psql("SELECT 1 FROM pg_create_logical_replication_slot('sb', 'test_decoding')")
        });
        while !create.is_finished() {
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
    sql(&primary, FUNCTIONS);
    running(&primary);
    sql(
        &primary,
        "SELECT 1 FROM pg_create_logical_replication_slot('p', 'test_decoding')",
    );
    let main = primary.standby(&opts);
    let control = primary.standby(&opts);
    for standby in [&main, &control] {
        running(standby);
        wait_until("decoding is on", || {
            sql(standby, "SHOW effective_wal_level") == "logical"
        });
        standby_slot(&primary, standby);
    }

    // A launcher that checks and an exporter in a long wait.
    let running_pid = running(&main).pid();
    start_exporter(&main);
    let exporter = main.worker_pid(EXPORTER).unwrap();
    let start = Instant::now();
    assert_eq!(sql(&main, "SELECT pg_promote(true, 60)"), "t");
    let promoted = start.elapsed();
    eprintln!("promotion: {promoted:?}, load {}", load());
    assert!(promoted < Duration::from_secs(30), "{promoted:?}");
    assert!(!main.log().contains(&still_waiting(running_pid)));
    assert!(!main.log().contains(&still_waiting(exporter)));

    // Control: a launcher that never checks holds up the promotion.
    let pid = running(&control).pid();
    set(&control, "nocheck", 1);
    assert_eq!(sql(&control, "SELECT pg_promote(true, 3)"), "f");
    assert_eq!(sql(&control, "SELECT pg_is_in_recovery()"), "t");
    wait_log(&control, &still_waiting(pid));
    set(&control, "nocheck", 0);
    wait_until("the promotion", || {
        sql(&control, "SELECT pg_is_in_recovery()") == "f"
    });
}

// ------------------------------------------------------------ step 3

/// Rounds every 200 ms, wakes every 20 ms: the wake stands for the drain.
fn drain_ticks(server: &Server) {
    set(server, "round_ms", 200);
    set(server, "tick_ms", 20);
    let before = state(server);
    wait_state(server, "rounds", |s| {
        s.n("rounds_ok") >= before.n("rounds_ok") + 2
    });
}

/// SQL of the observer that opens the window of a drain measure: the
/// largest gap is measured again from here, and the state is printed.
///
/// It opens after the first round that timed out under this lock: that
/// round logs the condition (section 10.2), and a write to the log can wait
/// for the storage, which no timeout bounds (section 3.1).
fn window() -> String {
    format!(
        "DO $do$ DECLARE base bigint := launcher_value('rounds_timed_out'); n int := 0;
         BEGIN
           WHILE launcher_value('rounds_timed_out') <= base LOOP
             PERFORM pg_sleep(0.01);
             n := n + 1;
             IF n > 12000 THEN RAISE EXCEPTION 'no round timed out'; END IF;
           END LOOP;
         END $do$;
         SELECT launcher_set('gap_reset', 1); {}SELECT launcher_state();\n",
        mark("before")
    )
}

/// While the lock is held, from the start of the window to the end of the
/// sample: rounds timed out, the cancel was their ERROR, and the largest gap
/// between two wakes, an open one included, stayed below 250 ms. The rounds
/// after the lock are reported: their time is not a lock wait (section 3.1).
fn check_drain(server: &Server, output: &str) {
    let found = marks(output);
    let before = parse_state(&found["before"]);
    // Command tags such as COMMIT follow the values.
    let released: Vec<u64> = found["released"]
        .iter()
        .filter_map(|v| v.parse().ok())
        .collect();
    let (gap, open) = (released[1], released[2]);
    let after = wait_state(server, "a round after the lock", |s| {
        s.n("last_ok_round") > before.n("rounds_started")
            && s.n("rounds_timed_out") > before.n("rounds_timed_out")
    });
    let timed_out = after.n("rounds_timed_out") - before.n("rounds_timed_out");
    eprintln!(
        "drain gap {gap} us under the lock (open {open} us), {timed_out} rounds timed out, \
         waits {:?}; up to the first round after it: gap {} us, longest round {} us \
         ({} CPU ticks, {} major faults), longest log write {} us, load {}",
        found["waits"],
        after.n("max_gap_us"),
        after.n("max_round_us"),
        after.n("max_round_cpu"),
        after.n("max_round_faults"),
        after.n("max_log_us"),
        load()
    );
    assert!(timed_out >= 3, "{after:?}");
    assert_eq!(after.n("last_code"), after.n("query_canceled"), "{after:?}");
    assert!(gap < 250_000 && open < 250_000, "{gap} {open}");
    assert!(gap >= 100_000, "a round waited: {gap}");
    assert_eq!(after.n("starts"), before.n("starts"), "{after:?}");
}

both!(a_lock_on_pg_database_bounds_the_round, lock_round);

fn lock_round(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    running(server);
    drain_ticks(server);
    let pid = running(server).pid();
    let observe = format!("{}{}", window(), sample(pid, 2));
    let output = under_lock(&cluster, LOCK_PG_DATABASE, PG_DATABASE, 6, &observe);
    check_drain(server, &output);
}

/// The launcher uses the indexes of the shared catalogs only when it loaded
/// `global/pg_internal.init`, which a session writes after the start: a new
/// launcher is started after one.
fn restart_launcher(server: &Server) -> State {
    let before = running(server);
    sql(server, "SELECT 1");
    assert_eq!(
        sql(
            server,
            &format!("SELECT pg_terminate_backend({})", before.pid())
        ),
        "t"
    );
    wait_state(server, "a new launcher", |s| {
        s.n("starts") == before.n("starts") + 1 && s.n("pid") == s.n("block_pid")
    })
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
    let pid = running(server).pid();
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
    let pid = running(server).pid();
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

/// In one transaction: a round between the statements would see the role
/// without its grant, which the control without initialize_acl() keeps.
const ROLES: &str = "BEGIN; CREATE ROLE argus_monitor; GRANT pg_monitor TO argus_monitor;
                     CREATE ROLE su SUPERUSER; COMMIT;";

/// Waits for the first round that started after now, and returns its state.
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

both!(control_without_initialize_acl_roles_stay_stale, roles_stale);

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
    set(server, "round_ms", 200);
    // The lock outlives the restart of the launcher: its first rounds call
    // initialize_acl(), which waits for pg_database and times out.
    let output = under_lock(
        &cluster,
        LOCK_PG_DATABASE,
        PG_DATABASE,
        40,
        &format!(
            "{}SELECT launcher_state();
             SELECT pg_terminate_backend({pid});
             {}DO $do$ DECLARE base bigint := launcher_value('rounds_timed_out'); n int := 0;
             BEGIN
               WHILE launcher_value('rounds_timed_out') < base + 3 LOOP
                 PERFORM pg_sleep(0.01);
                 n := n + 1;
                 IF n > 12000 THEN RAISE EXCEPTION 'no round timed out'; END IF;
               END LOOP;
             END $do$;
             {}SELECT launcher_state();",
            mark("held"),
            until(&format!(
                "launcher_value('starts') = {} AND launcher_value('pid') = launcher_value('block_pid')",
                before.n("starts") + 1
            )),
            mark("failing"),
            pid = before.pid(),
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

/// Every timeout of the server at 100 ms. The test's sessions set them back
/// to 0 through their role; their connection can still meet
/// `transaction_timeout` before the role's settings apply, and is retried.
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
    let pid = before.pid();
    // A reload keeps the override.
    kill(pid, SIGHUP);
    let before = retry(|| {
        Ok(wait_state(server, "the reload", |s| {
            s.n("reloads") > before.n("reloads")
        }))
    });
    assert_eq!(before.n("timeouts_zero"), u64::from(!keep), "{before:?}");
    // The probe's transaction lasts 1 s, ten times transaction_timeout.
    retry(|| {
        Ok(under_lock(
            &cluster,
            LOCK_PG_DATABASE,
            PG_DATABASE,
            10,
            &format!(
                "SELECT launcher_set('probe', 1); {}SELECT pg_sleep(1);",
                // In the control a round under the lock can meet
                // transaction_timeout before the probe does: either ends it.
                if keep {
                    String::new()
                } else {
                    until(&waits_on_lock(pid))
                }
            ),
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
        assert_eq!(after.pid(), pid, "{after:?}");
        assert_eq!(after.n("starts"), before.n("starts"));
        set(server, "round_ms", 200);
        let ok = after.n("rounds_ok");
        retry(|| Ok(wait_state(server, "rounds", |s| s.n("rounds_ok") >= ok + 3)));
        let log = server.log();
        assert_eq!(exit_lines(&log, pid), 0, "{log}");
        assert!(!log.contains(&format!("[{pid}] FATAL")), "{log}");
    }
}

/// Runs `f` again while a connection meets `transaction_timeout` before the
/// settings of its role apply.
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

both!(
    a_server_transaction_timeout_of_100_ms_leaves_the_launcher,
    timeouts_zero
);

fn timeouts_zero(standby: bool) {
    timeouts(standby, false);
}

both!(
    control_with_the_timeouts_of_the_server_the_launcher_ends,
    timeouts_kept
);

fn timeouts_kept(standby: bool) {
    timeouts(standby, true);
}

// ------------------------------------------------------------ deaths

/// The launcher ends by FATAL, a C ERROR, an ERROR raised in Rust and a
/// panic: each time exit code 1, the exit callback clears the PID, and the
/// new launcher has the next epoch.
#[test]
fn a_launcher_that_dies_is_restarted_with_a_new_epoch() {
    let cluster = Cluster::new(false, &[]);
    let server = cluster.target();
    let cases = [
        (1, "FATAL:  pg_argus test launcher: FATAL as asked"),
        (2, "ERROR:  requested tranche is not registered"),
        (3, "ERROR:  pg_argus test launcher: ERROR as asked"),
        (4, "ERROR:  pg_argus test launcher: panic as asked"),
    ];
    for (kind, text) in cases {
        let before = running(server);
        let pid = before.pid();
        set(server, "die", kind);
        let cleared = cleared(server, &before);
        wait_until("the launcher ends", || !runs_in(pid, &server.data()));
        assert_eq!(cleared.n("block_pid"), 0, "{text}: {cleared:?}");
        let after = wait_state(server, "a new launcher", |s| {
            s.n("starts") == before.n("starts") + 1 && s.n("pid") == s.n("block_pid")
        });
        assert_eq!(after.n("epoch"), before.n("epoch") + 1, "{text}: {after:?}");
        let log = server.log();
        assert!(log.contains(&format!("[{pid}] {text}")), "{text}\n{log}");
        assert_eq!(exit_lines(&log, pid), 1, "{text}\n{log}");
    }
}

/// A request that a newer launcher discarded is missing for its launcher,
/// on the slot of the logs exporter.
#[test]
fn a_request_discarded_by_a_newer_launcher_is_missing() {
    let cluster = Cluster::new(false, &[]);
    assert_eq!(
        sql(&cluster.primary, "SELECT launcher_missing()"),
        "offered=true discarded=true own=missing failed=No slot=Free"
    );
}

/// No round runs while `pg_argus.enabled` is off.
#[test]
fn no_round_while_disabled() {
    let cluster = Cluster::new(false, &["pg_argus.enabled = off"]);
    let server = cluster.target();
    let pid = running(server).pid();
    set(server, "round_ms", 100);
    // It waits: no busy loop while no round is due.
    let cpu = cpu_ticks(pid);
    sleep(Duration::from_secs(2));
    let used = cpu_ticks(pid) - cpu;
    eprintln!("disabled: {used} CPU ticks in 2 s, load {}", load());
    assert!(used < 50, "{used} ticks of 10 ms");
    assert_eq!(state(server).n("rounds_started"), 0);
    sql(
        server,
        "ALTER SYSTEM SET pg_argus.enabled = on; SELECT pg_reload_conf()",
    );
    wait_state(server, "rounds", |s| s.n("rounds_ok") >= 2);
}
