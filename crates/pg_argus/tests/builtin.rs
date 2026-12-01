//! Built-in metrics, self-metrics and `argus.status()` (design sections 6.10,
//! 10.1 and 10.3), observed through the file that the launcher's test hook
//! writes in the data directory.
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

mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use harness::{Options, Server, observed, wait_observed};
use otlp_receiver::{Recording as Receiver, Reply};

const FUNCTIONS: &str = "
CREATE FUNCTION launcher_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_launcher_set_wrapper';
";

fn sql(server: &Server, text: &str) -> String {
    server
        .psql(text)
        .unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// A series line as `(metric, {labels}, value)`.
fn series(text: &str) -> Vec<(String, String, String)> {
    text.lines()
        .filter_map(|l| l.strip_prefix("series "))
        .filter_map(|l| {
            let mut parts = l.splitn(3, ' ');
            let _query = parts.next()?;
            let _database = parts.next()?;
            let rest = parts.next()?;
            let (metric, rest) = rest.split_once(' ')?;
            let (labels, rest) = rest.split_once("} ")?;
            let value = rest.split(' ').next()?;
            Some((metric.to_owned(), format!("{labels}}}"), value.to_owned()))
        })
        .collect()
}

/// The values of `metric` by label text.
fn values(text: &str, metric: &str) -> BTreeMap<String, String> {
    series(text)
        .into_iter()
        .filter(|(m, _, _)| m == metric)
        .map(|(_, l, v)| (l, v))
        .collect()
}

fn value(text: &str, metric: &str, labels: &str) -> Option<String> {
    values(text, metric).remove(labels)
}

fn query_dir() -> PathBuf {
    let dir = harness::new_directory().join("queries");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

fn write(path: &Path, text: &str) {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, text).unwrap();
    fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644)).unwrap();
    fs::rename(&tmp, path).unwrap();
}

fn gauge(key: &str, sql: &str, extra: &str) -> String {
    format!("{key}:\n  query: \"{sql}\"\n{extra}  metrics:\n    - v: {{usage: GAUGE}}\n")
}

/// A primary with the monitoring role, the files of `dir` and one-second
/// rounds and runs.
fn start(dir: &Path, conf: &[&str]) -> (Server, Options) {
    start_with(dir, conf, Options::default())
}

/// The package has no test hooks: no `launcher_set` there.
fn start_with(dir: &Path, conf: &[&str], base: Options) -> (Server, Options) {
    let files = format!("pg_argus.metrics_files = '{}/*.yaml'", dir.display());
    let mut lines = vec![
        "pg_argus.plan_interval = 1s",
        "pg_argus.default_interval = 1s",
        "pg_argus.export_interval = 1s",
        files.as_str(),
    ];
    lines.extend_from_slice(conf);
    let opts = Options {
        conf: lines.iter().map(|l| (*l).to_owned()).collect(),
        ..base
    };
    let server = Server::start(&opts);
    let functions = if opts.package { "" } else { FUNCTIONS };
    sql(
        &server,
        &format!("{functions} CREATE ROLE argus_monitor; GRANT pg_monitor TO argus_monitor;"),
    );
    (server, opts)
}

/// RFC 3339 of a UTC time `YYYY-MM-DDTHH:MI:SS.US`, the fraction without
/// trailing zeros.
fn rfc3339_nano(text: &str) -> String {
    match text.split_once('.') {
        Some((seconds, fraction)) => {
            let fraction = fraction.trim_end_matches('0');
            if fraction.is_empty() {
                format!("{seconds}Z")
            } else {
                format!("{seconds}.{fraction}Z")
            }
        }
        None => format!("{text}Z"),
    }
}

#[test]
fn sql_builtins() {
    let dir = query_dir();
    let (server, opts) = start(
        &dir,
        &[
            "pg_argus.metric_prefix = cnpg",
            "min_wal_size = '80MB'",
            "max_wal_size = '1GB'",
            "wal_keep_size = '32MB'",
            "max_slot_wal_keep_size = -1",
        ],
    );
    sql(&server, "CREATE DATABASE b1");
    let wal = server.data().join("pg_wal");
    fs::write(wal.join("000000010000000000000001.partial"), b"").unwrap();
    let status = wal.join("archive_status");
    for name in [
        "000000010000000000000071.ready",
        "000000010000000000000072.done",
        "000000010000000000000073.done",
    ] {
        fs::write(status.join(name), b"").unwrap();
    }
    let segments = || {
        fs::read_dir(&wal)
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| n.len() == 24 && n.bytes().all(|b| matches!(b, b'0'..=b'9' | b'A'..=b'F')))
            .count()
    };
    // Only a run that started after the files above were written. The text read
    // now counts run n of a job; run n + 1 may have been running during the
    // writes, and the launcher may also have started run n + 2 before it wrote
    // the text for run n + 1. Run n + 3 starts only after run n + 2 is applied,
    // in a later launcher wake than that text, so after this read.
    let before = observed(&server);
    let ok_runs = |t: &str, query: &str| -> u64 {
        value(
            t,
            "argus_self_query_runs_total",
            &format!("{{query={query},database=postgres,outcome=ok}}"),
        )
        .map_or(0, |v| v.parse().unwrap())
    };
    let fresh = |t: &str| {
        ["builtin_pg_wal", "builtin_pg_wal_archive_status"]
            .into_iter()
            .all(|query| ok_runs(t, query) >= ok_runs(&before, query) + 3)
    };
    // A segment can be added or recycled between a run and the read of the
    // directory here: the count of a run that matches a read is the one checked.
    let text = wait_observed(&server, "every SQL built-in", |t| {
        let lo = values(t, "cnpg_collector_lo_pages");
        let wal = values(t, "cnpg_collector_pg_wal");
        fresh(t)
            && lo.contains_key("{datname=postgres}")
            && lo.contains_key("{datname=b1}")
            && wal.len() == 6
            && wal.get("{value=count}") == Some(&segments().to_string())
            && values(t, "cnpg_collector_pg_wal_archive_status").len() == 2
            && !values(t, "cnpg_collector_wal_records").is_empty()
            && !values(t, "cnpg_collector_sync_replicas").is_empty()
    });
    let segments: usize = values(&text, "cnpg_collector_pg_wal")["{value=count}"]
        .parse()
        .unwrap();
    let lo: BTreeSet<String> = values(&text, "cnpg_collector_lo_pages")
        .into_keys()
        .collect();
    assert_eq!(
        lo,
        ["{datname=b1}", "{datname=postgres}"]
            .map(str::to_owned)
            .into(),
        "{text}"
    );
    let segment = 16.0 * 1024.0 * 1024.0;
    let pg_wal = values(&text, "cnpg_collector_pg_wal");
    let n = segments as f64;
    for (label, expected) in [
        ("count", n.to_string()),
        ("size", (n * segment).to_string()),
        ("min", "5".to_owned()),
        ("max", "64".to_owned()),
        ("keep", "2".to_owned()),
        ("slots_max", "NaN".to_owned()),
    ] {
        assert_eq!(
            pg_wal.get(&format!("{{value={label}}}")),
            Some(&expected),
            "{label}: {text}"
        );
    }
    let archive = values(&text, "cnpg_collector_pg_wal_archive_status");
    assert_eq!(
        archive.get("{value=ready}").map(String::as_str),
        Some("1"),
        "{text}"
    );
    assert_eq!(
        archive.get("{value=done}").map(String::as_str),
        Some("2"),
        "{text}"
    );
    let reset = sql(
        &server,
        "SELECT COALESCE(to_char(stats_reset AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), '') FROM pg_stat_wal",
    );
    let label = if reset.is_empty() {
        "{stats_reset=-infinity}".to_owned()
    } else {
        format!("{{stats_reset={}}}", rfc3339_nano(&reset))
    };
    for metric in ["wal_records", "wal_fpi", "wal_bytes", "wal_buffers_full"] {
        let found = values(&text, &format!("cnpg_collector_{metric}"));
        assert_eq!(
            found.keys().collect::<Vec<_>>(),
            [&label],
            "{metric}: {text}"
        );
    }
    for metric in ["wal_write", "wal_sync", "wal_write_time", "wal_sync_time"] {
        assert!(
            values(&text, &format!("cnpg_collector_{metric}")).is_empty(),
            "{metric} is below 18 only: {text}"
        );
    }
    assert_eq!(
        value(&text, "cnpg_collector_sync_replicas", "{value=observed}").as_deref(),
        Some("0"),
        "{text}"
    );
    let standby = server.standby(&opts);
    let text = wait_observed(&standby, "the built-ins on the standby", |t| {
        !values(t, "cnpg_collector_pg_wal").is_empty()
    });
    assert!(
        values(&text, "cnpg_collector_sync_replicas").is_empty(),
        "primary only: {text}"
    );
    server.assert_no_crash_restart();
}

#[test]
fn launcher_builtins() {
    let dir = query_dir();
    // Not cluster_name, which the harness would find in the process titles.
    let (server, _) = start_with(
        &dir,
        &["pg_argus.metric_prefix = cnpg"],
        Options {
            env: vec![("CLUSTER_NAME".to_owned(), "c9".to_owned())],
            ..Options::default()
        },
    );
    let up = |t: &str| value(t, "cnpg_collector_up", "{cluster=c9}");
    let text = wait_observed(&server, "collector_up 1", |t| up(t).as_deref() == Some("1"));
    let num: u64 = sql(&server, "SHOW server_version_num").parse().unwrap();
    let full = format!("{}.{}", num / 10000, num % 100);
    let number: f64 = full.parse().unwrap();
    assert_eq!(
        value(
            &text,
            "cnpg_collector_postgres_version",
            &format!("{{full={full},cluster=c9}}")
        ),
        Some(number.to_string()),
        "{text}"
    );
    let total = |t: &str| -> u64 {
        value(t, "cnpg_collector_collections_total", "{}").map_or(0, |v| v.parse().unwrap())
    };
    let first = total(&text);
    wait_observed(&server, "collections_total grows", |t| total(t) > first);
    // Every round fails until the test has seen 0: one failed round would show 0
    // for one round only, which a slow reader can miss.
    sql(&server, "SELECT launcher_set('fail_rounds', 1000000000)");
    wait_observed(&server, "collector_up 0", |t| up(t).as_deref() == Some("0"));
    sql(&server, "SELECT launcher_set('fail_rounds', 0)");
    wait_observed(&server, "collector_up 1 again", |t| {
        up(t).as_deref() == Some("1")
    });
    let last_error = |t: &str| value(t, "cnpg_last_error", "{}");
    assert_eq!(last_error(&observed(&server)).as_deref(), Some("0"));
    write(&dir.join("a.yaml"), &gauge("bad", "SELECT 1/0 AS v", ""));
    wait_observed(&server, "last_error 1", |t| {
        last_error(t).as_deref() == Some("1")
    });
    write(&dir.join("a.yaml"), &gauge("good", "SELECT 1 AS v", ""));
    wait_observed(&server, "last_error 0", |t| {
        last_error(t).as_deref() == Some("0") && t.contains("outcome good postgres ok")
    });
    server.assert_no_crash_restart();
}

/// The started planning rounds as of `text`, from the hook's `round` line.
fn rounds(text: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix("round "))
        .and_then(|l| l.split(' ').next())
        .unwrap_or_else(|| panic!("no round: {text}"))
        .parse()
        .unwrap()
}

/// Design 6.10: `collections_total` counts the planning rounds, failed ones too.
#[test]
fn collections_total_counts_every_round() {
    let dir = query_dir();
    let (server, _) = start(&dir, &[]);
    let total = |t: &str| -> Option<u64> {
        value(t, "argus_collector_collections_total", "{}").map(|v| v.parse().unwrap())
    };
    let before = wait_observed(&server, "collections_total", |t| total(t).is_some());
    sql(&server, "SELECT launcher_set('fail_rounds', 2)");
    let errors = |t: &str| {
        value(
            t,
            "argus_collector_collection_errors_total",
            "{collector=Collect.up}",
        )
    };
    let after = wait_observed(&server, "two failed rounds and one more", |t| {
        errors(t).as_deref() == Some("2") && rounds(t) >= rounds(&before) + 3
    });
    assert_eq!(
        total(&after).unwrap() - total(&before).unwrap(),
        rounds(&after) - rounds(&before),
        "before:\n{before}\nafter:\n{after}"
    );
    server.assert_no_crash_restart();
}

/// The attribute names of each phase 2 row of design 10.1.
const PHASE_2: &[(&str, &[&str])] = &[
    (
        "argus_self_query_runs_total",
        &["query", "database", "outcome"],
    ),
    (
        "argus_self_query_skips_total",
        &["query", "database", "reason"],
    ),
    (
        "argus_self_query_last_duration_seconds",
        &["query", "database"],
    ),
    (
        "argus_self_query_last_success_timestamp_seconds",
        &["query", "database"],
    ),
    ("argus_self_query_interval_seconds", &["query"]),
    ("argus_self_query_capped_series", &["query", "database"]),
    (
        "argus_self_query_dropped_series_total",
        &["query", "database", "reason"],
    ),
    ("argus_self_series", &[]),
    ("argus_self_config_loads_total", &["source", "outcome"]),
    ("argus_self_config_duplicate_queries_total", &["source"]),
    ("argus_self_config_info", &["generation", "hash"]),
    ("argus_self_check", &["check"]),
    ("argus_self_exports_total", &["outcome"]),
    ("argus_self_export_dropped_points_total", &[]),
    ("argus_self_last_export_success_timestamp_seconds", &[]),
    ("argus_self_collector_starts_total", &["outcome"]),
    ("argus_self_collector_deadlines_total", &["phase"]),
    ("argus_self_collector_exits_total", &["code"]),
    ("argus_self_text_replaced_total", &["signal"]),
    (
        "otel.sdk.exporter.metric_data_point.exported",
        &[
            "otel.component.type",
            "otel.component.name",
            "server.address",
            "server.port",
        ],
    ),
    (
        "otel.sdk.exporter.log.exported",
        &[
            "otel.component.type",
            "otel.component.name",
            "server.address",
            "server.port",
        ],
    ),
    (
        "otel.sdk.exporter.operation.duration",
        &[
            "otel.component.type",
            "otel.component.name",
            "server.address",
            "server.port",
            "http.response.status_code",
        ],
    ),
];

fn names(labels: &str) -> Vec<String> {
    let inner = labels.trim_start_matches('{').trim_end_matches('}');
    if inner.is_empty() {
        return Vec::new();
    }
    inner
        .split(',')
        .map(|kv| kv.split_once('=').map_or(kv, |(k, _)| k).to_owned())
        .collect()
}

fn missing(text: &str) -> Vec<&'static str> {
    let found = series(text);
    PHASE_2
        .iter()
        .filter(|(metric, labels)| {
            !found
                .iter()
                .any(|(m, l, _)| m == metric && names(l) == *labels)
        })
        .map(|(metric, _)| *metric)
        .collect()
}

#[test]
fn self_metrics_of_phase_2() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    let dir = query_dir();
    let logs = receiver.url().replace("/v1/metrics", "/v1/logs");
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let logs = format!("pg_argus.otlp_logs_endpoint = '{logs}'");
    // A duplicate series, a capped run and a run that the next one meets in progress.
    let files = [
        gauge("dup", "SELECT 1 AS v UNION ALL SELECT 2", ""),
        "cap:\n  query: \"SELECT g::text AS l, g AS v FROM generate_series(1, 20) g\"\n  metrics:\n    - l: {usage: LABEL}\n    - v: {usage: GAUGE}\n".to_owned(),
        gauge("slow", "SELECT 1 AS v FROM pg_sleep(1.5)", ""),
    ];
    write(&dir.join("a.yaml"), &files.concat());
    let (server, _) = start(
        &dir,
        &[
            endpoint.as_str(),
            logs.as_str(),
            "pg_argus.max_series_per_query = 10",
            "pg_argus.test_exporter = on",
        ],
    );
    let text = wait_observed(&server, "every phase 2 self-metric", |t| {
        missing(t).is_empty()
            && value(t, "argus_self_exports_total", "{outcome=ok}").is_some_and(|v| v != "0")
    });
    assert!(receiver.count() >= 1, "{text}");
    server.assert_no_crash_restart();
}

/// The label maps of the series of `metric`.
fn label_maps(text: &str, metric: &str) -> Vec<BTreeMap<String, String>> {
    values(text, metric)
        .into_keys()
        .map(|labels| {
            labels
                .trim_start_matches('{')
                .trim_end_matches('}')
                .split(',')
                .filter_map(|kv| kv.split_once('='))
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect()
        })
        .collect()
}

/// Design 10.1: the duration histogram has one series per status code, and a
/// failed one has the class of its status (section 9.3) as `error.type`.
#[test]
fn one_series_per_status_code() {
    const DURATION: &str = "otel.sdk.exporter.operation.duration";
    let receiver = Receiver::start(|n, _| {
        if n == 1 {
            Reply::Status(200)
        } else {
            Reply::Status(503)
        }
    })
    .unwrap();
    let dir = query_dir();
    write(&dir.join("a.yaml"), &gauge("q", "SELECT 1 AS v", ""));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let (server, _) = start(&dir, &[endpoint.as_str(), "pg_argus.test_exporter = on"]);
    let of = |maps: &[BTreeMap<String, String>], code: &str| -> Vec<BTreeMap<String, String>> {
        maps.iter()
            .filter(|m| m.get("http.response.status_code").map(String::as_str) == Some(code))
            .cloned()
            .collect()
    };
    let text = wait_observed(&server, "a series for 200 and one for 503", |t| {
        let maps = label_maps(t, DURATION);
        !of(&maps, "200").is_empty() && !of(&maps, "503").is_empty()
    });
    let maps = label_maps(&text, DURATION);
    let ok = of(&maps, "200");
    let failed = of(&maps, "503");
    assert_eq!((ok.len(), failed.len()), (1, 1), "{maps:?}");
    assert_eq!(ok[0].get("error.type"), None, "{maps:?}");
    assert_eq!(
        failed[0].get("error.type").map(String::as_str),
        Some("unavailable"),
        "{maps:?}"
    );
    assert!(receiver.count() >= 2, "{text}");
    server.assert_no_crash_restart();
}

fn status(server: &Server) -> BTreeMap<String, String> {
    let row = sql(server, "SELECT row_to_json(s) FROM argus.status() s");
    let mut map = BTreeMap::new();
    for field in row
        .trim_start_matches('{')
        .trim_end_matches('}')
        .split(",\"")
    {
        let (k, v) = field.split_once("\":").unwrap();
        map.insert(
            k.trim_matches('"').to_owned(),
            v.trim_matches('"').to_owned(),
        );
    }
    map
}

fn wait_status(
    server: &Server,
    what: &str,
    condition: impl Fn(&BTreeMap<String, String>) -> bool,
) -> BTreeMap<String, String> {
    let mut last = BTreeMap::new();
    harness::wait_until(what, || {
        last = status(server);
        condition(&last)
    });
    last
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn status_reads_the_block() {
    let receiver = Receiver::start(|_, _| Reply::Status(200)).unwrap();
    let dir = query_dir();
    write(&dir.join("a.yaml"), &gauge("bad", "SELECT 1/0 AS v", ""));
    let endpoint = format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url());
    let (server, _) = start_with(
        &dir,
        &[endpoint.as_str()],
        Options {
            package: true,
            ..Options::default()
        },
    );
    sql(&server, "CREATE EXTENSION pg_argus");
    assert_eq!(
        sql(
            &server,
            "SELECT n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname = 'status'"
        ),
        "argus"
    );
    let s = wait_status(&server, "an export and an error", |s| {
        s["metrics_last_export_outcome"] == "ok" && s["last_error"] != "null"
    });
    let launcher = server.worker_pid(harness::LAUNCHER).unwrap().to_string();
    let exporter = server
        .worker_pid("pg_argus metrics exporter")
        .unwrap()
        .to_string();
    assert_eq!(s["launcher_pid"], launcher, "{s:?}");
    assert_eq!(s["launcher_state"], "running", "{s:?}");
    assert_eq!(s["metrics_exporter_pid"], exporter, "{s:?}");
    assert!(
        ["idle", "exporting"].contains(&s["metrics_exporter_state"].as_str()),
        "{s:?}"
    );
    assert!(s.contains_key("logs_exporter_pid") && s.contains_key("logs_exporter_state"));
    assert_ne!(s["metrics_last_export"], "null", "{s:?}");
    assert!(
        s["last_error"].contains("\\\"bad\\\"") && s["last_error"].contains("SQLSTATE 22012"),
        "{s:?}"
    );
    let age: f64 = s["last_plan_age_seconds"].parse().unwrap();
    assert!(age >= 0.0, "{s:?}");
    if harness::timing() {
        assert!((0.0..2.0).contains(&age), "one-second rounds: {s:?}");
    }
    assert_ne!(s["last_plan"], "null", "{s:?}");
    let generation: u64 = s["configuration_generation"].parse().unwrap();
    sql(&server, "SELECT pg_reload_conf()");
    wait_status(&server, "the next generation", |s| {
        s["configuration_generation"] == (generation + 1).to_string()
    });
    server.assert_no_crash_restart();
}
