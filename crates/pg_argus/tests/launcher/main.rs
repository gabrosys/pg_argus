//! The launcher process (design sections 3.1 and 3.2). Cases where recovery changes
//! what the launcher meets run on a standby too, whose launcher is the one tested.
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
    missing_docs,
    reason = "a test reports a failure by panicking"
)]

#[path = "../harness/mod.rs"]
mod harness;
#[path = "../harness/receiver.rs"]
mod receiver;

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::thread::{scope, sleep};
use std::time::{Duration, Instant, SystemTime};

use harness::{Options, Server, State, kill, runs_in, wait_log, wait_until};
use receiver::{Receiver, Reply};

const NAME: &str = harness::LAUNCHER;
const SIGHUP: i32 = 1;
const SIGINT: i32 = 2;

const FUNCTIONS: &str = "
CREATE FUNCTION launcher_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_set_wrapper';
CREATE FUNCTION launcher_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_state_wrapper';
CREATE FUNCTION launcher_value(text) RETURNS bigint LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_value_wrapper';
";

fn try_state(server: &Server) -> Result<State, String> {
    Ok(State::parse(&server.psql("SELECT launcher_state()")?))
}

fn state(server: &Server) -> State {
    try_state(server).unwrap_or_else(|error| panic!("read the state: {error}"))
}

fn wait_state(server: &Server, what: &str, condition: impl Fn(&State) -> bool) -> State {
    harness::wait_state(what, || try_state(server), condition)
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
    try_sql(server, text).unwrap_or_else(|error| panic!("{error}"))
}

/// For `harness::wait_for`, where a failed read is tried again.
fn try_sql(server: &Server, text: &str) -> Result<String, String> {
    server
        .psql(text)
        .map_err(|error| format!("{text}: {error}"))
}

fn running(server: &Server) -> State {
    let state = wait_state(server, "the launcher runs", |s| {
        s.n("starts") >= 1 && s.n("pid") != 0 && s.n("pid") == s.n("block_pid")
    });
    wait_until("the launcher has its title", || {
        server.worker_pid(NAME) == Some(state.pid("pid"))
    });
    state
}

struct Cluster {
    primary: Server,
    standby: Option<Server>,
}

impl Cluster {
    fn new(standby: bool, conf: &[&str]) -> Cluster {
        let opts = Options::conf(conf);
        let primary = Server::start(&opts);
        sql(&primary, &format!("{}{FUNCTIONS}", harness::HANDOFF_SQL));
        running(&primary);
        let standby = standby.then(|| {
            let standby = primary.standby(&opts);
            running(&standby);
            standby
        });
        Cluster { primary, standby }
    }

    fn target(&self) -> &Server {
        self.standby.as_ref().unwrap_or(&self.primary)
    }

    fn replayed(&self) {
        if let Some(standby) = &self.standby {
            let lsn = sql(&self.primary, "SELECT pg_current_wal_insert_lsn()");
            harness::wait_for("the standby replays", || try_replayed(standby, &lsn));
        }
    }
}

fn replayed(standby: &Server, lsn: &str) -> bool {
    try_replayed(standby, lsn).unwrap_or_else(|error| panic!("{error}"))
}

fn try_replayed(standby: &Server, lsn: &str) -> Result<bool, String> {
    let query = format!("SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn");
    Ok(try_sql(standby, &query)? == "t")
}

macro_rules! primary {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            $body(false);
        }
    };
}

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

// A lock on pg_database, or on an index of pg_authid, makes every new connection
// wait: each test observes from a session that was open before the lock.

/// Polls every 10 ms; the count of polls is the hang guard.
fn until(condition: &str) -> String {
    format!(
        "DO $do$ DECLARE n int := 0; BEGIN
           WHILE NOT ({condition}) LOOP
             PERFORM pg_stat_clear_snapshot();
             PERFORM pg_sleep(0.01);
             n := n + 1;
             IF n > {polls} THEN RAISE EXCEPTION 'not in {limit:?}: %', $c${condition}$c$; END IF;
           END LOOP;
         END $do$;\n",
        polls = harness::LIMIT.as_millis() / 10,
        limit = harness::LIMIT,
    )
}

fn lock_held(oid: u32) -> String {
    format!(
        "EXISTS (SELECT 1 FROM pg_locks WHERE relation = {oid}
                 AND mode = 'AccessExclusiveLock' AND granted)"
    )
}

/// A row is `IS NOT NULL` only when every field is, and `creation` is NULL on Linux.
fn file_exists(path: &Path) -> String {
    format!(
        "(pg_stat_file('{}', true)).size IS NOT NULL",
        path.display()
    )
}

fn waits_on_lock(pid: i32) -> String {
    format!("(SELECT wait_event FROM pg_stat_get_activity({pid})) IS NOT DISTINCT FROM 'relation'")
}

fn mark(name: &str) -> String {
    format!("SELECT 'mark:{name}';\n")
}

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
    State::parse(&lines.join("\n"))
}

/// On a primary one session takes the lock and observes; on a standby the observer
/// starts first and waits for the replayed lock, and the holder keeps it until the
/// observer has ended.
fn under_lock(cluster: &Cluster, lock: &str, oid: u32, observe: &str) -> String {
    let Some(standby) = &cluster.standby else {
        return sql(
            &cluster.primary,
            &format!("BEGIN; {lock}; {observe} COMMIT;"),
        );
    };
    let release = cluster.primary.data().parent().unwrap().join("release");
    // Left by an earlier call, it would release the holder at once.
    let _ = fs::remove_file(&release);
    scope(|s| {
        let observer = s.spawn(|| {
            standby.psql(&format!(
                "SET application_name = 'observer'; {}{observe}",
                until(&lock_held(oid))
            ))
        });
        harness::wait_for("the observer waits", || {
            let query = "SELECT count(*) > 0 FROM pg_stat_activity
                 WHERE application_name = 'observer' AND wait_event = 'PgSleep'";
            Ok(try_sql(standby, query)? == "t")
        });
        let holder = s.spawn(|| {
            cluster
                .primary
                // The lock's record is sent once flushed: a switch of the segment flushes it (a
                // flushed logical message does not on 19).
                .psql(&format!(
                    "BEGIN; {lock};
                     SELECT 1 FROM pg_switch_wal();
                     {}COMMIT;",
                    until(&file_exists(&release))
                ))
        });
        // A holder that failed leaves the observer waiting until its own limit; both
        // results are reported. The observer's end, also by an error, releases the
        // holder.
        let observed = observer.join().unwrap();
        fs::write(&release, "").unwrap();
        let held = holder.join().unwrap();
        let (Ok(output), Ok(_)) = (&observed, &held) else {
            panic!("observer: {observed:?}; holder: {held:?}");
        };
        output.clone()
    })
}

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
         SELECT launcher_value('open_gap_us');
         SELECT launcher_value('max_gap_less_log_us');
         SELECT launcher_value('open_gap_less_log_us');
         SELECT launcher_value('encoded');
         SELECT launcher_value('reloads');\n",
        mark("waits"),
        mark("released"),
    )
}

const LOCK_PG_DATABASE: &str = "LOCK TABLE pg_database IN ACCESS EXCLUSIVE MODE";
const PG_DATABASE: u32 = 1262;
const ROLNAME_INDEX: u32 = 2676;

/// `hold_start` holds the new launcher until this releases it, so no load moves
/// the read past the state without a launcher.
fn cleared(server: &Server, before: &State) -> State {
    let cleared = wait_state(server, "the PID changes", |s| {
        s.n("block_pid") != before.n("pid")
    });
    assert_eq!(
        cleared.n("starts"),
        before.n("starts"),
        "before the restart: {cleared:?}"
    );
    let old = before.pid("pid");
    wait_until("the new launcher's process", || {
        server.worker_pid(NAME).is_some_and(|new| new != old)
    });
    let held = state(server);
    assert_eq!(
        (held.n("block_pid"), held.n("starts")),
        (0, before.n("starts")),
        "held: {held:?}"
    );
    set(server, "hold_start", 0);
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

fn ignores_sigint(pid: i32) -> bool {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("SigIgn:"))
        .unwrap()
        .trim();
    u64::from_str_radix(mask, 16).unwrap() & (1 << (SIGINT - 1)) != 0
}

primary!(a_cancel_leaves_the_launcher, cancel);

fn cancel(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid("pid");
    assert!(ignores_sigint(pid), "SIGINT is ignored");
    for _ in 0..2 {
        assert_eq!(
            sql(server, &format!("SELECT pg_cancel_backend({pid})")),
            "t"
        );
    }
    // An ignored signal is discarded when it is sent: nothing stays pending.
    kill(pid, SIGINT);
    let after = state(server);
    assert_eq!(after.pid("pid"), pid, "{after:?}");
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

primary!(a_terminated_launcher_restarts_after_10_s, terminate);

fn terminate(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid("pid");
    let data = server.data();
    set(server, "hold_start", 1);
    let (signalled, gone_at, cleared) = scope(|s| {
        let watch = s.spawn(|| {
            let start = Instant::now();
            while runs_in(pid, &data) && start.elapsed() < harness::LIMIT {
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
    let restart = gone_at.1.elapsed();
    let after = running(server);
    eprintln!(
        "terminate: gone after {gone:?}, restarted after {restart:?}, load {}",
        load()
    );
    assert!(!runs_in(pid, &server.data()), "the old launcher still runs");
    if harness::timing() {
        assert!(gone < Duration::from_secs(1), "{gone:?}");
        assert!(
            restart >= Duration::from_secs(9) && restart <= Duration::from_secs(13),
            "{restart:?}"
        );
    }
    // The postmaster reaps the old launcher after its exit callbacks, and starts
    // the new one at least `bgw_restart_time` after the reap.
    let restarted = Duration::from_nanos(after.n("spawn_at").saturating_sub(after.n("exit_at")));
    assert!(
        after.n("exit_at") != 0 && restarted >= Duration::from_secs(10),
        "{restarted:?} {after:?}"
    );
    assert_eq!(after.n("epoch"), before.n("epoch") + 1, "{after:?}");
    assert_eq!(after.n("block_epoch"), after.n("epoch"), "{after:?}");
    assert_ne!(after.pid("pid"), pid);
    let log = server.log();
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    assert!(
        log.contains(&format!(
            "[{pid}] FATAL:  terminating background worker \"{NAME}\" due to administrator command"
        )),
        "{log}"
    );
}

fn day_ms(time: &str) -> u64 {
    let mut parts = time.split(':');
    let mut next = || parts.next().unwrap_or("0").parse::<f64>().unwrap_or(0.0);
    let (h, m, s) = (next(), next(), next());
    ((h * 60.0 + m) * 60.0 + s).mul_add(1000.0, 0.5) as u64
}

/// S3: from the launcher's logged receipt of SIGTERM to the `%m` time of the
/// postmaster's exit line.
fn receipt_to_exit(log: &str, pid: i32) -> u64 {
    let received = log
        .lines()
        .find_map(|line| line.split_once("pg_argus test: launcher SIGTERM at "))
        .map(|(_, at)| day_ms(at.trim()))
        .unwrap_or_else(|| panic!("no receipt of SIGTERM: {log}"));
    let exit = format!("background worker \"{NAME}\" (PID {pid}) exited");
    let exited = log
        .lines()
        .find(|line| line.contains(&exit))
        .and_then(|line| line.split_whitespace().nth(1))
        .map(day_ms)
        .unwrap_or_else(|| panic!("no exit: {log}"));
    exited.saturating_sub(received)
}

/// Design 3.1 and S3. An immediate stop is the postmaster's rule alone, and the
/// launcher has no branch on recovery: a smart and a fast stop of a primary.
fn shutdown(standby: bool, mode: &str) {
    let mut cluster = Cluster::new(standby, &[]);
    let pid = running(cluster.target()).pid("pid");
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
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    let took = receipt_to_exit(&log, pid);
    eprintln!("{mode} stop: the launcher exited {took} ms after its SIGTERM");
    if harness::timing() {
        assert!(took < 1_000, "{took} ms\n{log}");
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
}

both!(sigterm_ends_a_lock_wait, sigterm_in_lock_wait);

fn sigterm_in_lock_wait(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let pid = running(server).pid("pid");
    let data = server.data();
    let (output, gone) = scope(|s| {
        let watch = s.spawn(|| {
            let start = Instant::now();
            while runs_in(pid, &data) && start.elapsed() < harness::LIMIT {
                sleep(Duration::from_millis(1));
            }
            SystemTime::now()
        });
        let output = under_lock(
            &cluster,
            LOCK_PG_DATABASE,
            PG_DATABASE,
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
    assert!(!runs_in(pid, &server.data()), "the launcher still runs");
    if harness::timing() {
        assert!((0.0..0.5).contains(&gone), "{gone}");
    }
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

/// No round, collector run or export tick wakes the launcher within the hang guard:
/// a wake that a wait inside PostgreSQL consumed is recovered by the launcher
/// itself, or never.
const QUIET: [&str; 2] = [
    "pg_argus.builtin_metrics = off",
    "pg_argus.export_interval = 3600s",
];
const QUIET_ROUND_MS: i64 = 3_600_000;

/// After a reload and the round that it runs at once, the next round is an hour
/// away.
fn quiet(server: &Server) -> State {
    let pid = running(server).pid("pid");
    set(server, "round_ms", QUIET_ROUND_MS);
    let before = state(server);
    kill(pid, SIGHUP);
    wait_state(server, "the reload and its round", |s| {
        s.n("reloads") == before.n("reloads") + 1 && s.n("last_ok_round") > s.n("reload_round")
    })
}

/// Design 3.2: a lock wait resets the latch at each wake (proc.c). The signal is
/// counted as it arrives, while the probe waits for the lock that the observer
/// holds, and the probe is still waiting after it. The release of the lock can set
/// the latch once more: a launcher whose `pending()` leaves out the reload passes
/// here too, and `inner_wake` is the version that fails for it.
fn consumed_wake(standby: bool) {
    let cluster = Cluster::new(standby, &QUIET);
    let server = cluster.target();
    let before = quiet(server);
    let pid = before.pid("pid");
    let output = under_lock(
        &cluster,
        LOCK_PG_DATABASE,
        PG_DATABASE,
        &format!(
            "SELECT launcher_set('probe', 1);
             {}SELECT pg_reload_conf();
             {}{}{}SELECT launcher_value('reloads');",
            until(&waits_on_lock(pid)),
            until(&format!(
                "launcher_value('sighups') > {}",
                before.n("sighups")
            )),
            until(&waits_on_lock(pid)),
            mark("reloads"),
        ),
    );
    let found = marks(&output);
    assert_eq!(
        found["reloads"][0],
        before.n("reloads").to_string(),
        "not yet"
    );
    let after = wait_state(server, "the reload after the lock", |s| {
        s.n("reloads") == before.n("reloads") + 1
    });
    let late = Duration::from_nanos(after.n("reload_at").saturating_sub(after.n("probe_end")));
    eprintln!(
        "consumed wake: reload {late:?} after the lock, load {}",
        load()
    );
    assert_eq!(after.n("probes_done"), before.n("probes_done") + 1);
    assert!(after.n("reload_at") >= after.n("probe_end"), "{after:?}");
    if harness::timing() {
        assert!(late < Duration::from_secs(1), "{late:?}");
    }
    assert_eq!(after.pid("pid"), pid);
}

primary!(a_wake_consumed_by_an_inner_wait_is_not_lost, inner_wake);

/// Design 3.2: the inner wait ends when the test releases it, which sets no latch,
/// so no later wake rescues the consumed one. A read right after the signal proves
/// it came during the wait.
fn inner_wake(standby: bool) {
    let cluster = Cluster::new(standby, &QUIET);
    let server = cluster.target();
    let before = quiet(server);
    let pid = before.pid("pid");
    set(server, "inner", 1);
    wait_state(server, "the inner wait", |s| s.n("inner_active") == 1);
    kill(pid, SIGHUP);
    // Still inside: a signal sent before this read was taken during the wait,
    // whose loop runs until the release below.
    let during = state(server);
    assert_eq!(during.n("inner_active"), 1, "inside the wait: {during:?}");
    assert_eq!(during.n("inner_end"), before.n("inner_end"), "{during:?}");
    assert_eq!(
        during.n("reloads"),
        before.n("reloads"),
        "not yet: {during:?}"
    );
    set(server, "inner", 0);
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
    if harness::timing() {
        assert!(late < Duration::from_secs(1), "{late:?}");
    }
    assert_eq!(after.pid("pid"), pid);
}

/// The indexes of the shared catalogs are used only once `global/pg_internal.init`
/// is loaded, which a session writes after the start.
fn restart_launcher(server: &Server) -> State {
    let before = running(server);
    sql(server, "SELECT 1");
    assert_eq!(
        sql(
            server,
            &format!("SELECT pg_terminate_backend({})", before.pid("pid"))
        ),
        "t"
    );
    wait_state(server, "a new launcher", |s| {
        s.n("starts") == before.n("starts") + 1 && s.n("pid") == s.n("block_pid")
    })
}

mod abort;
mod barrier;
mod drain;
mod plan;
mod roles;
mod runs;

/// Design 3.1: FATAL and an ERROR (a panic), the two ways a process ends.
#[test]
fn a_launcher_that_dies_is_restarted_with_a_new_epoch() {
    let cluster = Cluster::new(false, &[]);
    let server = cluster.target();
    let cases = [
        (1, "FATAL:  pg_argus test launcher: FATAL as asked"),
        (4, "ERROR:  pg_argus test launcher: panic as asked"),
    ];
    // Wall-clock times, to match a stall with samples taken outside.
    let now = || {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
    };
    for (kind, text) in cases {
        let before = running(server);
        let pid = before.pid("pid");
        eprintln!(
            "deaths: case {kind}, launcher {pid}, postmaster {}, at {:.3}",
            server.postmaster(),
            now()
        );
        set(server, "hold_start", 1);
        set(server, "die", kind);
        let cleared = cleared(server, &before);
        eprintln!("deaths: case {kind} cleared at {:.3}", now());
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

/// Design 3.2 and 10.2.
#[test]
fn a_failed_round_is_logged_when_it_starts_and_ends() {
    let cluster = Cluster::new(false, &[]);
    let server = cluster.target();
    let pid = running(server).pid("pid");
    set(server, "round_ms", 100);
    // Only what this test makes counts: the lines after here, and rounds
    // that failed by the hook, not by the round timeout.
    let first = state(server);
    let start = server.log().len();
    let since = || server.log().get(start..).unwrap_or_default().to_owned();
    for (rounds, end) in [(1, "after 1 failed round"), (3, "after 3 failed rounds")] {
        let before = state(server);
        set(server, "fail_rounds", rounds);
        wait_state(server, "the failed rounds and one more", |s| {
            s.n("rounds_failed") >= before.n("rounds_failed") + rounds as u64
                && s.n("rounds_ok") > before.n("rounds_ok")
                && s.n("fail_rounds_left") == 0
        });
        // The whole line: "after 1 failed round" is also the start of the plural.
        let line = format!("[{pid}] LOG:  pg_argus: planning round succeeded {end}");
        wait_until(&line, || since().lines().any(|l| l.ends_with(&line)));
    }
    let after = state(server);
    assert_eq!(
        after.n("rounds_timed_out"),
        first.n("rounds_timed_out"),
        "no round timed out on its own: {after:?}"
    );
    assert_eq!(
        after.n("rounds_failed"),
        first.n("rounds_failed") + 4,
        "{after:?}"
    );
    let log = since();
    assert_eq!(
        log.matches(
            "pg_argus: planning round failed: pg_argus test launcher: round fails as asked"
        )
        .count(),
        2,
        "once per condition: {log}"
    );
    assert_eq!(
        log.matches("planning round succeeded after").count(),
        2,
        "{log}"
    );
    assert_eq!(after.pid("pid"), pid);
}

/// Design 3.2.
#[test]
fn no_round_while_disabled() {
    let cluster = Cluster::new(false, &["pg_argus.enabled = off"]);
    let server = cluster.target();
    let pid = running(server).pid("pid");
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

/// The value of a self-metric in the text that the launcher's hook writes;
/// `labels` as the hook writes them, `{k=v,...}`.
fn self_value(text: &str, metric: &str, labels: &str) -> Option<f64> {
    let middle = format!(" {metric} {labels} ");
    text.lines()
        .filter(|l| l.starts_with("series argus_self_"))
        .find_map(|l| {
            l.split_once(middle.as_str())?
                .1
                .split(' ')
                .next()?
                .parse()
                .ok()
        })
}

/// `argus.status()` of the library under test, which has no extension script.
const STATUS: &str = "CREATE SCHEMA argus;
CREATE FUNCTION argus.status() RETURNS TABLE (
    launcher_pid int, launcher_state text, metrics_exporter_pid int,
    metrics_exporter_state text, logs_exporter_pid int, logs_exporter_state text,
    configuration_generation bigint, last_plan timestamptz, last_plan_age_seconds float8,
    last_plan_outcome text, metrics_last_export timestamptz, metrics_last_export_outcome text,
    logs_last_export timestamptz, logs_last_export_outcome text, last_error text,
    last_error_time timestamptz)
    LANGUAGE c VOLATILE AS 'pg_argus', 'status_wrapper';";

fn reloaded(server: &Server, settings: &str) {
    let before = state(server).n("reloads");
    plan::reload(server, settings);
    wait_state(server, "the reload", |s| s.n("reloads") > before);
}

/// Design 4.1.
#[test]
fn disabled_stops_collectors_and_export() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let dir = plan::query_dir();
    plan::write(&dir.join("a.yaml"), &plan::gauge("q", "SELECT 1 AS v", ""));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let plan_interval = Duration::from_secs(5);
    let cluster = plan::cluster(
        false,
        &dir,
        &[
            endpoint.as_str(),
            "pg_argus.test_exporter = on",
            "pg_argus.export_interval = 1s",
            "pg_argus.plan_interval = 5s",
        ],
    );
    let server = &cluster.primary;
    sql(server, STATUS);
    let started = |t: &str| {
        self_value(t, "argus_self_collector_starts_total", "{outcome=started}").unwrap_or(0.0)
    };
    plan::wait_observed(server, "a collector start", |t| started(t) >= 1.0);
    wait_until("an export", || receiver.count() >= 1);

    reloaded(server, "ALTER SYSTEM SET pg_argus.enabled = off;");
    // A request handed over before the reload may still be on its way.
    harness::wait_for("the exporter is idle", || {
        Ok(try_sql(server, "SELECT metrics_exporter_state FROM argus.status()")? == "idle")
    });
    let (requests, starts) = (receiver.count(), started(&plan::observed(server)));
    sleep(Duration::from_secs(2));
    assert_eq!(receiver.count(), requests, "no request while disabled");
    let text = plan::observed(server);
    assert_eq!(
        started(&text),
        starts,
        "no collector start while disabled\n{text}"
    );

    let enabled = Instant::now();
    plan::reload(server, "ALTER SYSTEM SET pg_argus.enabled = on;");
    harness::wait_until_within(harness::bound(plan_interval), "a request after on", || {
        receiver.count() > requests
    });
    harness::wait_until_within(
        harness::bound(plan_interval.saturating_sub(enabled.elapsed())),
        "a collector start after on",
        || started(&plan::observed(server)) > starts,
    );
    server.assert_no_crash_restart();
}

/// Design 3.4 and 10.1.
#[test]
fn the_generation_survives_a_launcher_restart() {
    let cluster = Cluster::new(false, &[]);
    let server = cluster.target();
    sql(server, STATUS);
    reloaded(server, "");
    reloaded(server, "");
    // Frequent rounds of the new launcher rewrite the file: the text read is
    // its own.
    set(server, "round_ms", 200);
    restart_launcher(server);
    let _ = fs::remove_file(harness::observed_file(server));
    let text = plan::wait_observed(server, "the new launcher's self-metrics", |t| {
        t.contains(" argus_self_config_info {")
    });
    let status = sql(
        server,
        "SELECT configuration_generation FROM argus.status()",
    );
    assert_eq!(status, "2");
    let info = text
        .lines()
        .find(|l| l.contains(" argus_self_config_info {"))
        .unwrap();
    assert!(info.contains(&format!("{{generation={status},")), "{info}");
}
