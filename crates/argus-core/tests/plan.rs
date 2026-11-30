//! Tests of placement, scheduling and the self-metric share (design sections
//! 6.6, 6.7 and 6.9).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::definition::{CompileOptions, Disabled, parse_file};
use argus_core::files::{Merged, QueryTable};
use argus_core::pattern::Pattern;
use argus_core::plan::{
    Connect, Database, Job, LeftOut, Reason, Reported, Schedule, Server, Settings, SkipReason,
    next_tick, phase, plan,
};
use argus_core::version::PgVersion;

fn table(yaml: &str) -> QueryTable {
    let merged = Merged {
        queries: parse_file(yaml.as_bytes()).unwrap().queries,
        duplicates: 0,
    };
    let options = CompileOptions {
        prefix: "argus".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    };
    let mut table = QueryTable::new();
    table.reload(&merged, &options);
    table
}

fn query(key: &str, targets: &[&str]) -> String {
    let mut q =
        format!("{key}:\n  query: \"SELECT 1 AS v\"\n  metrics:\n    - v:\n        usage: GAUGE\n");
    if !targets.is_empty() {
        q.push_str("  target_databases:\n");
        for t in targets {
            q.push_str(&format!("    - \"{t}\"\n"));
        }
    }
    q
}

fn db(name: &[u8], template: bool) -> Database {
    Database {
        name: name.to_vec(),
        template,
        connectable: true,
        connect: Connect::Granted,
    }
}

fn settings() -> Settings {
    Settings {
        default_database: "app".to_owned(),
        exclude_queries: Vec::new(),
        exclude_databases: Vec::new(),
        max_databases: 50,
        query_intervals: Vec::new(),
        default_interval: Duration::from_secs(30),
        max_series_total: 50_000,
        self_series_per_job: 4,
    }
}

const SERVER: Server = Server {
    version: PgVersion {
        major: 18,
        minor: 0,
        patch: 7,
    },
    in_recovery: false,
};

fn pairs(jobs: &[Job]) -> Vec<(&str, &str)> {
    jobs.iter()
        .map(|j| (j.query.as_str(), j.database.as_str()))
        .collect()
}

#[test]
fn placement() {
    let yaml = [
        query("q_default", &[]),
        query("q_pat", &["db_*"]),
        query("q_tmpl", &["template1", "t*"]),
        query("q_utf8", &["b*"]),
        query("q_excluded", &[]),
    ]
    .concat();
    let databases = [
        db(b"app", false),
        db(b"postgres", false),
        db(b"template1", true),
        db(b"tmpl", true),
        db(b"db_d", false),
        db(b"db_c", false),
        db(b"db_b", false),
        db(b"db_a", false),
        db(b"bb", false),
        db(b"b\xff", false),
    ];
    let mut s = settings();
    s.max_databases = 2;
    s.exclude_databases = vec![Pattern::new("db_b").unwrap()];
    s.exclude_queries = vec![Pattern::new("q_ex*").unwrap()];
    let p = plan(&table(&yaml), &databases, &SERVER, &s);
    assert_eq!(
        pairs(&p.jobs),
        [
            ("q_default", "app"),
            ("q_pat", "db_a"),
            ("q_pat", "db_c"),
            ("q_tmpl", "template1"),
            ("q_utf8", "bb"),
        ]
    );
    assert_eq!(
        p.left_out,
        [LeftOut {
            query: "q_pat".to_owned(),
            database: "db_d".to_owned(),
            reason: Reason::MaxDatabases,
        }]
    );
}

fn job(query: &str, database: &str, ms: u64) -> Job {
    Job {
        query: query.to_owned(),
        database: database.to_owned(),
        interval: Duration::from_millis(ms),
        version: [0; 32],
    }
}

#[test]
fn schedule() {
    let zero = Mono::from_nanos(0);
    let s30 = Duration::from_secs(30);

    // The phase: FNV-1a 64 of "a" is 0xaf63dc4c8601ec8c.
    let p = phase("a", s30);
    assert_eq!(p.as_nanos(), 0xaf63_dc4c_8601_ec8c_u128 % 30_000_000_000);
    assert_eq!(
        u128::from(next_tick("a", s30, zero).as_nanos()),
        p.as_nanos()
    );

    // Jobs due within 1 s of each other share the run. Whole-second
    // intervals keep the sub-second phase of a database, hence 10.5 s.
    let (t10, t11) = (0..200)
        .map(|k| {
            Mono::from_nanos(
                phase("app", Duration::from_secs(10)).as_nanos() as u64 + k * 10_000_000_000,
            )
        })
        .find_map(|t| {
            let u = next_tick("app", Duration::from_millis(10_500), t);
            (u.saturating_since(t) < Duration::from_secs(1)).then_some((t, u))
        })
        .unwrap();
    assert!(t11 > t10);
    let mut schedule = Schedule::new(4);
    schedule.set_plan(
        &[job("q10", "app", 10_000), job("q11", "app", 10_500)],
        Mono::from_nanos(t10.as_nanos() - 1),
    );
    let polled = schedule.poll(t10);
    assert_eq!(polled.started.len(), 1);
    assert_eq!(polled.started[0].jobs.len(), 2);
    schedule.finished(polled.started[0].id, t10);
    assert!(schedule.poll(t11).started.is_empty());

    // 15 s and 30 s on one database: one start per 15 s tick.
    let mut schedule = Schedule::new(4);
    schedule.set_plan(
        &[job("q15", "app", 15_000), job("q30", "app", 30_000)],
        zero,
    );
    let end = Mono::from_nanos(300_000_000_000);
    let mut starts = Vec::new();
    while let Some(t) = schedule.next_due().filter(|t| *t <= end) {
        for s in schedule.poll(t).started {
            schedule.finished(s.id, t);
            starts.push(s.jobs.len());
        }
    }
    assert_eq!(starts.len(), 20);
    assert_eq!(starts.iter().filter(|n| **n == 2).count(), 10);

    // max_collectors = 1: further starts wait in arrival order.
    let names = ["d1", "d2", "d3"];
    let mut dues: Vec<(Mono, &str)> = names
        .iter()
        .map(|d| (next_tick(d, s30, zero), *d))
        .collect();
    dues.sort();
    let mut schedule = Schedule::new(1);
    let jobs: Vec<Job> = names.iter().map(|d| job("q", d, 30_000)).collect();
    schedule.set_plan(&jobs, zero);
    let mut order = Vec::new();
    let mut ids = Vec::new();
    for (t, _) in &dues {
        for s in schedule.poll(*t).started {
            order.push(s.database);
            ids.push(s.id);
        }
    }
    assert_eq!(order.len(), 1);
    let last = dues[2].0;
    for _ in 0..2 {
        schedule.finished(ids.pop().unwrap(), last);
        for s in schedule.poll(last).started {
            order.push(s.database);
            ids.push(s.id);
        }
    }
    let expected: Vec<&str> = dues.iter().map(|(_, d)| *d).collect();
    assert_eq!(order, expected);

    // A job that waits for a slot longer than its interval is skipped.
    let mut schedule = Schedule::new(1);
    schedule.set_plan(&jobs[..2], zero);
    let (ta, tb) = {
        let mut t = [next_tick("d1", s30, zero), next_tick("d2", s30, zero)];
        t.sort();
        (t[0], t[1])
    };
    let late = if next_tick("d1", s30, zero) == tb {
        "d1"
    } else {
        "d2"
    };
    assert_eq!(schedule.poll(ta).started.len(), 1);
    assert!(schedule.poll(tb).started.is_empty());
    let at_interval = schedule.poll(tb.saturating_add(s30));
    assert!(
        at_interval
            .skipped
            .iter()
            .all(|s| s.reason == SkipReason::InProgress)
    );
    let past = schedule.poll(
        tb.saturating_add(s30)
            .saturating_add(Duration::from_nanos(1)),
    );
    assert!(past.started.is_empty());
    assert_eq!(past.skipped.len(), 1);
    assert_eq!(
        (past.skipped[0].database.as_str(), past.skipped[0].reason),
        (late, SkipReason::NoSlot)
    );
}

#[test]
fn the_self_metric_share_stops_planning_at_a_quarter() {
    let yaml = [query("q1", &[]), query("q2", &[]), query("q3", &[])].concat();
    let mut s = settings();
    s.max_series_total = 40;
    s.self_series_per_job = 4;
    let p = plan(&table(&yaml), &[db(b"app", false)], &SERVER, &s);
    assert_eq!(pairs(&p.jobs), [("q1", "app"), ("q2", "app")]);
    assert_eq!(
        p.left_out,
        [LeftOut {
            query: "q3".to_owned(),
            database: "app".to_owned(),
            reason: Reason::SelfMetricShare,
        }]
    );
    assert_eq!(p.reserved_series, 8);
    assert_eq!(p.query_series_room, 32);
}

#[test]
fn a_job_readded_during_its_run_does_not_run_twice() {
    let zero = Mono::from_nanos(0);
    let j = job("q", "app", 30_000);
    let mut schedule = Schedule::new(4);
    schedule.set_plan(std::slice::from_ref(&j), zero);
    let t1 = schedule.next_due().unwrap();
    let first = schedule.poll(t1);
    assert_eq!(first.started.len(), 1);
    schedule.set_plan(&[], t1);
    schedule.set_plan(std::slice::from_ref(&j), t1);
    let t2 = schedule.next_due().unwrap();
    let during = schedule.poll(t2);
    assert!(during.started.is_empty(), "{during:?}");
    assert_eq!(
        during.skipped.iter().map(|s| s.reason).collect::<Vec<_>>(),
        [SkipReason::InProgress]
    );
    schedule.finished(first.started[0].id, t2);
    let t3 = schedule.next_due().unwrap();
    let after = schedule.poll(t3);
    assert_eq!(after.started.len(), 1, "{after:?}");
    assert_eq!(after.started[0].jobs.len(), 1);
    assert!(after.skipped.is_empty(), "{after:?}");
}

#[test]
fn left_out_is_reported_when_it_starts_and_clears() {
    // A job past `max_databases`.
    let yaml = query("q", &["db_*"]);
    let t = table(&yaml);
    let databases = [db(b"db_a", false), db(b"db_b", false)];
    let mut s = settings();
    s.max_databases = 1;
    let mut reported = Reported::new();
    let left = LeftOut {
        query: "q".to_owned(),
        database: "db_b".to_owned(),
        reason: Reason::MaxDatabases,
    };
    let round = |s: &Settings| plan(&t, &databases, &SERVER, s).left_out;
    let changes = reported.update(round(&s));
    assert_eq!(
        (changes.started, changes.cleared),
        (vec![left.clone()], vec![])
    );
    for _ in 0..3 {
        let changes = reported.update(round(&s));
        assert_eq!((changes.started, changes.cleared), (vec![], vec![]));
    }
    s.max_databases = 2;
    let changes = reported.update(round(&s));
    assert_eq!((changes.started, changes.cleared), (vec![], vec![left]));

    // A disabled query.
    let options = CompileOptions {
        prefix: "argus".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    };
    let merged = |yaml: &str| Merged {
        queries: parse_file(yaml.as_bytes()).unwrap().queries,
        duplicates: 0,
    };
    let broken = merged("q:\n  query: \"\"\n  metrics:\n    - v:\n        usage: GAUGE\n");
    let fixed = merged(&query("q", &[]));
    let mut t = QueryTable::new();
    let mut reported = Reported::new();
    let disabled = ("q".to_owned(), Disabled::EmptyQuery);
    let changes = reported.update(t.reload(&broken, &options).disabled);
    assert_eq!(
        (changes.started, changes.cleared),
        (vec![disabled.clone()], vec![])
    );
    for _ in 0..3 {
        let changes = reported.update(t.reload(&broken, &options).disabled);
        assert_eq!((changes.started, changes.cleared), (vec![], vec![]));
    }
    let changes = reported.update(t.reload(&fixed, &options).disabled);
    assert_eq!((changes.started, changes.cleared), (vec![], vec![disabled]));
}

/// Design 4.1 and 6.7: time with `pg_argus.enabled = off` is no wait for a slot.
#[test]
fn disabled_time_is_no_slot_wait() {
    let t = Mono::from_nanos(0);
    let interval = Duration::from_secs(30);
    let mut schedule = Schedule::new(1);
    schedule.set_plan(&[job("a", "d1", 30_000), job("j", "d2", 30_000)], t);
    schedule.run_once(["a"], t);
    let first = schedule.poll(t);
    assert_eq!(first.started.len(), 1, "{first:?}");
    schedule.run_once(["j"], t);
    let queued = schedule.poll(t);
    assert!(queued.started.is_empty(), "{queued:?}");
    assert!(queued.skipped.is_empty(), "{queued:?}");

    schedule.pause(t);
    let back = t.saturating_add(interval * 2);
    schedule.resume(back);
    let resumed = schedule.poll(back);
    assert!(
        !resumed
            .skipped
            .iter()
            .any(|s| s.query == "j" && s.reason == SkipReason::NoSlot),
        "{resumed:?}"
    );
    assert!(resumed.started.is_empty(), "{resumed:?}");

    schedule.finished(first.started[0].id, back);
    let freed = schedule.poll(back);
    assert_eq!(freed.started.len(), 1, "{freed:?}");
    assert_eq!(freed.started[0].database, "d2");
    assert_eq!(
        freed.started[0]
            .jobs
            .iter()
            .map(|(q, _)| q.as_str())
            .collect::<Vec<_>>(),
        ["j"]
    );
}
