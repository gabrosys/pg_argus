//! Planning rounds (design sections 3.2, 6.5, 6.6, S7, S8), observed through the
//! file that the launcher's test hook writes in the data directory.

use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;

use super::*;
pub(super) use harness::{LIMIT, observed, wait_observed};

pub(super) const ROLE: &str = "CREATE ROLE argus_monitor; GRANT pg_monitor TO argus_monitor;";

pub(super) fn jobs(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|l| l.strip_prefix("job "))
        .map(str::to_owned)
        .collect()
}

/// The launcher's count of started rounds and the end of the last one (`Mono`
/// nanoseconds), as of the plan in `text`.
pub(super) fn round(text: &str) -> (u64, u64) {
    let line = text
        .lines()
        .find_map(|l| l.strip_prefix("round "))
        .unwrap_or_else(|| panic!("no round: {text}"));
    let (n, ended) = line.split_once(" ended=").unwrap();
    (n.parse().unwrap(), ended.parse().unwrap())
}

/// The round whose plan the jobs of `text` are: the last that succeeded.
pub(super) fn plan_round(text: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix("plan_round "))
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no plan_round: {text}"))
}

pub(super) fn outcome<'a>(text: &'a str, query: &str, database: &str) -> Option<&'a str> {
    let prefix = format!("outcome {query} {database} ");
    text.lines().find_map(|l| l.strip_prefix(prefix.as_str()))
}

/// The series lines of `query` in `database`.
pub(super) fn series<'a>(text: &'a str, query: &str, database: &str) -> Vec<&'a str> {
    let prefix = format!("series {query} {database} ");
    text.lines()
        .filter_map(|l| l.strip_prefix(prefix.as_str()))
        .collect()
}

/// A directory of query files that passes the checks of design section 5.
pub(super) fn query_dir() -> PathBuf {
    let dir = harness::new_directory().join("queries");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

pub(super) fn write(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
}

/// Written beside and renamed over, as design section 6.5 asks.
pub(super) fn replace(path: &Path, text: &str) {
    let tmp = path.with_extension("tmp");
    write(&tmp, text);
    fs::rename(&tmp, path).unwrap();
}

pub(super) fn gauge(key: &str, sql: &str, extra: &str) -> String {
    format!("{key}:\n  query: \"{sql}\"\n{extra}  metrics:\n    - v: {{usage: GAUGE}}\n")
}

/// A primary with the role, the query files of `dir` and one-second rounds.
pub(super) fn cluster(standby: bool, dir: &Path, conf: &[&str]) -> Cluster {
    let files = format!("pg_argus.metrics_files = '{}/*.yaml'", dir.display());
    let mut lines = vec![
        "pg_argus.plan_interval = 1s",
        "pg_argus.default_interval = 1s",
        // The built-ins of tests/builtin.rs would add jobs to every plan here.
        "pg_argus.builtin_metrics = off",
        files.as_str(),
    ];
    lines.extend_from_slice(conf);
    let cluster = Cluster::new(standby, &lines);
    sql(&cluster.primary, ROLE);
    cluster.replayed();
    cluster
}

pub(super) fn reload(server: &Server, settings: &str) {
    sql(server, &format!("{settings} SELECT pg_reload_conf();"));
}

#[test]
fn databases_and_connect() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &gauge("q", "SELECT 1 AS v", "  target_databases: ['*']\n"),
    );
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    for statement in [
        "CREATE DATABASE ok_db",
        "CREATE DATABASE noconn_db",
        "REVOKE CONNECT ON DATABASE noconn_db FROM PUBLIC",
        "CREATE DATABASE invalid_db",
        "UPDATE pg_database SET datconnlimit = -2 WHERE datname = 'invalid_db'",
        "CREATE DATABASE tmpl_db IS_TEMPLATE true",
    ] {
        sql(server, statement);
    }
    // A round between the statements can plan a database before its REVOKE; a
    // round that starts after the last one sees them all.
    let last = state(server).n("rounds_started");
    let text = wait_observed(server, "a plan made after the statements", |t| {
        plan_round(t) > last
    });
    let mut planned = jobs(&text);
    planned.sort();
    assert_eq!(planned, ["q ok_db", "q postgres"], "{text}");
}

/// A `pg_database` row whose `datacl` is in its TOAST table, with no CONNECT for
/// the role.
pub(super) fn toasted_database(server: &Server, name: &str) {
    sql(server, &format!("CREATE DATABASE {name}"));
    sql(
        server,
        &format!(
            "REVOKE CONNECT ON DATABASE {name} FROM PUBLIC;
             DO $$ BEGIN
               FOR i IN 1..3000 LOOP EXECUTE format('CREATE ROLE t6_r%s', i); END LOOP;
               EXECUTE 'GRANT CONNECT ON DATABASE {name} TO '
                 || (SELECT string_agg('t6_r' || i, ',') FROM generate_series(1, 3000) i);
             END $$;"
        ),
    );
    assert_ne!(
        sql(server, "SELECT count(*) FROM pg_toast.pg_toast_1262"),
        "0",
        "datacl is out of line"
    );
}

#[test]
fn an_out_of_line_datacl_is_kept_without_the_check() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &gauge("q", "SELECT 1 AS v", "  target_databases: ['toast_*']\n"),
    );
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    let pid = running(server).pid("pid");
    toasted_database(server, "toast_db");
    let text = wait_observed(server, "a denied job in toast_db", |t| {
        outcome(t, "q", "toast_db") == Some("denied")
    });
    assert!(jobs(&text).contains(&"q toast_db".to_owned()), "{text}");
    assert_eq!(running(server).pid("pid"), pid, "the launcher did not end");
}

fn starts_in(log: &str, database: &str) -> Vec<u64> {
    let prefix = format!("pg_argus test: run started in {database} at ");
    log.lines()
        .filter_map(|l| l.split_once(prefix.as_str()))
        .filter_map(|(_, rest)| rest.strip_suffix(" ms")?.parse().ok())
        .collect()
}

#[test]
fn a_denied_database_runs_once_per_plan_interval() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &gauge("q", "SELECT 1 AS v", "  target_databases: ['toast_*']\n"),
    );
    let cluster = cluster(false, &dir, &["pg_argus.plan_interval = 2s"]);
    let server = &cluster.primary;
    let started = "the collector of database \"toast_db\" ended before it connected";
    // The runs once the condition has started: a run can start before the
    // first one has ended.
    let denied = || {
        let log = server.log();
        log.split_once(started)
            .map(|(_, after)| starts_in(after, "toast_db"))
            .unwrap_or_default()
    };
    toasted_database(server, "toast_db");
    wait_until("three runs of the denied database", || denied().len() >= 3);
    let starts = denied();
    for pair in starts.windows(2) {
        assert!(pair[1] - pair[0] >= 1800, "runs {starts:?}");
    }
    let cleared = "a collector connected to database \"toast_db\" again";
    sql(
        server,
        "GRANT CONNECT ON DATABASE toast_db TO argus_monitor",
    );
    wait_observed(server, "an ok job in toast_db", |t| {
        outcome(t, "q", "toast_db") == Some("ok")
    });
    sleep(Duration::from_secs(3));
    let log = server.log();
    assert_eq!(log.matches(started).count(), 1, "{log}");
    assert_eq!(log.matches(cleared).count(), 1, "{log}");
}

fn exported(text: &str, query: &str) -> bool {
    !series(text, query, "postgres").is_empty()
}

#[test]
fn reload_and_swap() {
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &format!(
            "{}{}",
            gauge("qa", "SELECT 1 AS v", ""),
            gauge("dup", "SELECT 1 AS v", "")
        ),
    );
    write(
        &dir.join("b.yaml"),
        &format!(
            "{}{}",
            gauge("qb", "SELECT 1 AS v", ""),
            gauge("dup", "SELECT 2 AS v", "")
        ),
    );
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    // Two files of the pattern, in name order: b's `dup` wins.
    let text = wait_observed(server, "both files", |t| {
        exported(t, "qa") && exported(t, "qb") && exported(t, "dup")
    });
    let dup = series(&text, "dup", "postgres");
    assert!(dup.len() == 1 && dup[0].contains("} 2 "), "{text}");

    // Of the rounds that start after the rename, the first checks the file and
    // the second, one second later, plans the query.
    let path = dir.join("a.yaml");
    let renamed = rounds_after_with(server, || {
        replace(&path, &gauge("qa2", "SELECT 1 AS v", ""));
    });
    let text = wait_observed(server, "the renamed file's query planned", |t| {
        jobs(t).contains(&"qa2 postgres".to_owned()) && !jobs(t).contains(&"qa postgres".to_owned())
    });
    let planned = plan_round(&text);
    assert!(
        planned > renamed && planned <= renamed + 2,
        "planned in round {planned}, renamed after {renamed}"
    );
    wait_observed(server, "the renamed file's query exported", |t| {
        exported(t, "qa2") && !exported(t, "qa")
    });

    // Longer than the hang guard: after the round of this reload, only a SIGHUP
    // and the second check of a file start one.
    let before = state(server);
    reload(server, "ALTER SYSTEM SET pg_argus.plan_interval = '3600s';");
    wait_state(server, "the reload and its round", |s| {
        s.n("reloads") > before.n("reloads") && s.n("last_ok_round") > s.n("reload_round")
    });
    write(&dir.join("c.yaml"), &gauge("qc", "SELECT 1 AS v", ""));
    // The launcher's clock and its count of rounds just before the SIGHUP.
    let sent = sql(
        server,
        "SELECT launcher_value('now'); SELECT launcher_value('rounds_started');
         SELECT pg_reload_conf();",
    );
    let mut values = sent.lines().map(|l| l.parse::<u64>().unwrap());
    let (sent, rounds) = (values.next().unwrap(), values.next().unwrap());
    let text = wait_observed(server, "the query after SIGHUP", |t| {
        jobs(t).contains(&"qc postgres".to_owned())
    });
    // At once, then the second check one second later.
    let planned = plan_round(&text);
    assert!(
        planned > rounds && planned <= rounds + 2,
        "planned in round {planned}, SIGHUP after {rounds}"
    );
    let took = Duration::from_nanos(round(&text).1.saturating_sub(sent));
    if harness::timing() {
        assert!(
            took <= Duration::from_secs(2),
            "at once plus the second check: {took:?}"
        );
    }
}

#[test]
fn a_file_written_in_two_parts_is_not_read_half() {
    let dir = query_dir();
    let cluster = cluster(false, &dir, &["pg_argus.plan_interval = 2s"]);
    let server = &cluster.primary;
    let half = gauge("half", "SELECT 1 AS v", "");
    let full = format!("{half}{}", gauge("full", "SELECT 1 AS v", ""));
    let path = dir.join("a.yaml");
    // One round sees the half, and none runs until the file is complete: the
    // second check cannot come between the two writes.
    hold_rounds(server);
    write(&path, &half);
    let seen = state(server);
    set(server, "pass_rounds", 1);
    wait_state(server, "a round that sees the half", |s| {
        s.n("pass_rounds_left") == 0
            && s.n("rounds_started") > seen.n("rounds_started")
            && s.n("last_ok_round") == s.n("rounds_started")
    });
    fs::write(&path, &full).unwrap();
    set(server, "hold_rounds", 0);
    let start = Instant::now();
    let mut half_alone = false;
    let mut done = false;
    while start.elapsed() < LIMIT && !done {
        let planned = jobs(&observed(server));
        let has = |q: &str| planned.contains(&format!("{q} postgres"));
        half_alone |= has("half") && !has("full");
        done = has("half") && has("full");
        sleep(Duration::from_millis(20));
    }
    assert!(done, "the complete file is planned");
    assert!(!half_alone, "a query of the half file was planned");
}

fn primary_only(standby: bool) {
    assert!(standby);
    let dir = query_dir();
    write(
        &dir.join("a.yaml"),
        &format!(
            "{}{}",
            gauge("any", "SELECT 1 AS v", ""),
            gauge("prim", "SELECT 1 AS v", "  primary: true\n")
        ),
    );
    let cluster = cluster(true, &dir, &[]);
    let standby = cluster.target();
    let text = wait_observed(standby, "the standby's plan", |t| {
        outcome(t, "any", "postgres") == Some("ok")
    });
    assert!(!jobs(&text).contains(&"prim postgres".to_owned()), "{text}");
    sleep(Duration::from_millis(1500));
    let text = observed(standby);
    assert_eq!(outcome(&text, "prim", "postgres"), None, "{text}");
    let promoted = rounds_after(
        standby,
        &format!("SELECT pg_promote(true, {})", LIMIT.as_secs()),
    );
    let text = wait_observed(standby, "the primary-only query planned", |t| {
        jobs(t).contains(&"prim postgres".to_owned())
    });
    // The first round after the promotion planned it (S8).
    assert_eq!(plan_round(&text), promoted + 1, "{text}");
    wait_observed(standby, "a run of the primary-only query", |t| {
        outcome(t, "prim", "postgres") == Some("ok")
    });
}

#[test]
fn primary_only_on_a_standby() {
    primary_only(true);
}

#[test]
fn a_superuser_role_plans_nothing() {
    let dir = query_dir();
    write(&dir.join("a.yaml"), &gauge("q", "SELECT 1 AS v", ""));
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    wait_observed(server, "the query exported", |t| exported(t, "q"));
    // The first round that starts after the grant commits plans nothing.
    let granted = rounds_after(server, "ALTER ROLE argus_monitor SUPERUSER");
    let text = wait_observed(server, "no job", |t| jobs(t).is_empty());
    let rounds = plan_round(&text);
    assert_eq!(rounds, granted + 1, "no job from round {rounds}");
    // Self-metrics only (tests/builtin.rs checks their names).
    let all: Vec<&str> = text.lines().filter(|l| l.starts_with("series ")).collect();
    assert!(
        all.iter().all(|l| l.split(' ').nth(2) == Some("")),
        "{text}"
    );
    assert!(
        all.contains(&"series argus_self_check  argus_self_check {check=superuser} 1 start=0"),
        "{text}"
    );
    let revoked = rounds_after(server, "ALTER ROLE argus_monitor NOSUPERUSER");
    let text = wait_observed(server, "jobs again", |t| !jobs(t).is_empty());
    let rounds = plan_round(&text);
    assert_eq!(rounds, revoked + 1, "jobs from round {rounds}");
    assert_eq!(jobs(&text), ["q postgres"], "{text}");
    let text = wait_observed(server, "exported again", |t| exported(t, "q"));
    assert!(
        text.contains("argus_self_check {check=superuser} 0 "),
        "{text}"
    );
}

/// Runs `statement` while no round runs and none can start, and returns the count of
/// started rounds, the last of which ended before the commit; rounds resume after.
fn rounds_after(server: &Server, statement: &str) -> u64 {
    rounds_after_with(server, || {
        sql(server, statement);
    })
}

fn rounds_after_with(server: &Server, change: impl FnOnce()) -> u64 {
    hold_rounds(server);
    change();
    let started = state(server).n("rounds_started");
    set(server, "hold_rounds", 0);
    started
}

/// Returns once no round runs and none can start.
fn hold_rounds(server: &Server) {
    let held = state(server).n("rounds_held");
    set(server, "hold_rounds", 1);
    // A due round skipped for the hold: the one before it has ended.
    wait_state(server, "a round held", |s| s.n("rounds_held") > held);
}

/// Waits for `n` more rounds to start, so that the ones before have ended.
fn rounds_pass(server: &Server, n: u64) {
    let seen = state(server).n("rounds_started");
    wait_state(server, "more rounds", |s| s.n("rounds_started") > seen + n);
}

#[test]
fn left_out_jobs_are_logged_once() {
    let dir = query_dir();
    let q = gauge("q", "SELECT 1 AS v", "  target_databases: ['db_*']\n");
    write(&dir.join("a.yaml"), &format!("{q}{}", gauge("bad", "", "")));
    let cluster = cluster(false, &dir, &["pg_argus.max_databases = 1"]);
    let server = &cluster.primary;
    sql(server, "CREATE DATABASE db_a");
    sql(server, "CREATE DATABASE db_b");
    let left = "pg_argus: query \"q\" is left out of database \"db_b\"";
    let disabled = "pg_argus: query \"bad\" is disabled";
    wait_until("both conditions logged", || {
        let log = server.log();
        log.contains(left) && log.contains(disabled)
    });
    rounds_pass(server, 3);
    let log = server.log();
    assert_eq!(log.matches(left).count(), 1, "{log}");
    assert_eq!(log.matches(disabled).count(), 1, "{log}");

    reload(server, "ALTER SYSTEM SET pg_argus.max_databases = 2;");
    replace(
        &dir.join("a.yaml"),
        &format!("{q}{}", gauge("bad", "SELECT 1 AS v", "")),
    );
    let left_cleared = "pg_argus: query \"q\" is no longer left out of database \"db_b\"";
    let disabled_cleared = "pg_argus: query \"bad\" is no longer disabled";
    wait_until("both conditions cleared", || {
        let log = server.log();
        log.contains(left_cleared) && log.contains(disabled_cleared)
    });
    rounds_pass(server, 3);
    let log = server.log();
    for line in [left, disabled, left_cleared, disabled_cleared] {
        assert_eq!(log.matches(line).count(), 1, "{line}:\n{log}");
    }
}

/// Design 6.5 and 10.2: a disabled query that is no longer loaded is not logged
/// as no longer disabled.
#[test]
fn removed_disabled_query_logs_nothing() {
    let dir = query_dir();
    // Its metric names start with `argus_self_`.
    write(
        &dir.join("a.yaml"),
        &gauge("q", "SELECT 1 AS v", "  name: self\n"),
    );
    write(&dir.join("b.yaml"), &gauge("p", "SELECT 1 AS v", ""));
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    let disabled = "pg_argus: query \"q\" is disabled";
    wait_log(server, disabled);
    reloaded(
        server,
        &format!(
            "ALTER SYSTEM SET pg_argus.metrics_files = '{}/b.yaml';",
            dir.display()
        ),
    );
    rounds_pass(server, 3);
    let log = server.log();
    assert_eq!(log.matches(disabled).count(), 1, "{log}");
    assert!(
        !log.contains("pg_argus: query \"q\" is no longer disabled"),
        "{log}"
    );
}

/// Design 10.2: a query that stays disabled for another reason logs the new
/// reason, not a clear.
#[test]
fn changed_disable_reason_logs_no_clear() {
    let dir = query_dir();
    // Its metric names start with `argus_self_`.
    write(
        &dir.join("a.yaml"),
        &gauge("q", "SELECT 1 AS v", "  name: self\n"),
    );
    let cluster = cluster(false, &dir, &[]);
    let server = &cluster.primary;
    let reserved = "pg_argus: query \"q\" is disabled: metric names start with \"argus_self_\"";
    wait_log(server, reserved);
    replace(&dir.join("a.yaml"), &gauge("q", "", ""));
    let empty = "pg_argus: query \"q\" is disabled: query text is empty";
    wait_log(server, empty);
    rounds_pass(server, 3);
    let log = server.log();
    assert_eq!(log.matches(reserved).count(), 1, "{log}");
    assert_eq!(log.matches(empty).count(), 1, "{log}");
    assert!(
        !log.contains("pg_argus: query \"q\" is no longer disabled"),
        "{log}"
    );
}
