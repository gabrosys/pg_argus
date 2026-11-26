//! End to end (design sections 13.2 and 14): the extension's own launcher,
//! collectors and metrics exporter, from a query file to an OTLP receiver.
//! No test hook is used, so a build without them runs these too.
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
#[path = "harness/receiver.rs"]
mod receiver;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use harness::{Options, Server, wait_until};
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as Number;
use receiver::{Receiver, Reply};
use serde_json::Value;

/// Design 11.1, step 2 (NOLOGIN from 17 on).
const ROLE: &str = "CREATE ROLE argus_monitor NOLOGIN IN ROLE pg_monitor;";

/// N2: one event comes within 10 s.
const EVENT: Duration = Duration::from_secs(10);

const EXPORT_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Gauge,
    /// Monotonic and cumulative, as design 6.3 asks of a counter.
    Counter,
    Other,
}

/// A metric name and the attributes of one series.
type Series = (String, Vec<(String, String)>);

#[derive(Debug, Clone)]
struct Point {
    name: String,
    kind: Kind,
    attributes: Vec<(String, String)>,
    start: u64,
    time: u64,
    value: f64,
    /// Nanoseconds since the epoch at which the request arrived.
    arrived: u64,
}

fn nanos(at: SystemTime) -> u64 {
    u64::try_from(at.duration_since(UNIX_EPOCH).unwrap().as_nanos()).unwrap()
}

fn points(received: &[receiver::Received]) -> Vec<Point> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as Any;
    let mut out = Vec::new();
    for request in received {
        let metrics = request
            .request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics);
        for metric in metrics {
            let (kind, data) = match &metric.data {
                Some(Data::Gauge(g)) => (Kind::Gauge, g.data_points.as_slice()),
                // 2 is AGGREGATION_TEMPORALITY_CUMULATIVE.
                Some(Data::Sum(s)) if s.is_monotonic && s.aggregation_temporality == 2 => {
                    (Kind::Counter, s.data_points.as_slice())
                }
                Some(Data::Sum(s)) => (Kind::Other, s.data_points.as_slice()),
                _ => (Kind::Other, &[][..]),
            };
            for p in data {
                let attributes = p
                    .attributes
                    .iter()
                    .map(|kv| {
                        let value = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                            Some(Any::StringValue(s)) => s.clone(),
                            other => format!("{other:?}"),
                        };
                        (kv.key.clone(), value)
                    })
                    .collect();
                let value = match p.value {
                    Some(Number::AsDouble(d)) => d,
                    #[allow(clippy::cast_precision_loss, reason = "a comparison of values")]
                    Some(Number::AsInt(i)) => i as f64,
                    None => f64::NAN,
                };
                out.push(Point {
                    name: metric.name.clone(),
                    kind,
                    attributes,
                    start: p.start_time_unix_nano,
                    time: p.time_unix_nano,
                    value,
                    arrived: nanos(request.wall),
                });
            }
        }
    }
    out
}

fn fixture(name: &str) -> Vec<Value> {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("../argus-core/tests/fixtures/{name}"));
    serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap()
}

/// CNPG's default queries at the pinned commit (`tools/cnpg-fixtures/commits.env`),
/// as `yaml.json` holds them.
fn default_queries() -> Vec<u8> {
    let record = fixture("yaml.json")
        .into_iter()
        .find(|r| r["name"] == "default/queries")
        .expect("default/queries in yaml.json");
    base64::engine::general_purpose::STANDARD
        .decode(record["input"].as_str().unwrap())
        .unwrap()
}

/// What CNPG exports for its default queries on a standalone primary of this
/// major, from the conformance fixture: name to type and label keys.
fn expected() -> BTreeMap<String, (Kind, BTreeSet<String>)> {
    let prefix = format!("recorded/default-{}/", harness::MAJOR);
    let mut out = BTreeMap::new();
    for record in fixture("samples.json") {
        if !record["name"].as_str().unwrap().starts_with(&prefix) {
            continue;
        }
        for metric in record["metrics"].as_array().unwrap() {
            let kind = match metric["type"].as_str().unwrap() {
                "gauge" => Kind::Gauge,
                "counter" => Kind::Counter,
                other => panic!("type {other} in {metric}"),
            };
            let labels = metric["labels"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| pair[0].as_str().unwrap().to_owned())
                .collect();
            let name = metric["name"].as_str().unwrap().to_owned();
            out.insert(name, (kind, labels));
        }
    }
    assert!(!out.is_empty(), "no metric of {prefix} in samples.json");
    out
}

/// A directory with `queries.yaml`, readable by the server (design section 5).
fn query_file(text: &[u8]) -> PathBuf {
    let dir = harness::new_directory().join("queries");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    let file = dir.join("queries.yaml");
    fs::write(&file, text).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    file
}

fn options(receiver: &Receiver, file: &Path, prefix: &str, extra: &[&str]) -> Options {
    let mut conf = vec![
        format!("pg_argus.metrics_files = '{}'", file.display()),
        format!("pg_argus.metric_prefix = '{prefix}'"),
        format!("pg_argus.otlp_metrics_endpoint = '{}'", receiver.url()),
        "pg_argus.export_interval = '1s'".to_owned(),
        "pg_argus.plan_interval = '1s'".to_owned(),
        "pg_argus.default_interval = '1s'".to_owned(),
    ];
    // A build with the test hooks registers the exporter only on request.
    if cfg!(feature = "test-hooks") {
        conf.push("pg_argus.test_exporter = on".to_owned());
    }
    conf.extend(extra.iter().map(|line| (*line).to_owned()));
    Options {
        conf,
        ..Options::default()
    }
}

fn wait_points(receiver: &Receiver, what: &str, done: impl Fn(&[Point]) -> bool) -> Vec<Point> {
    let start = Instant::now();
    loop {
        let now = points(&receiver.received());
        if done(&now) {
            return now;
        }
        let names: BTreeSet<&str> = now.iter().map(|p| p.name.as_str()).collect();
        assert!(
            start.elapsed() < EVENT,
            "{what} within {EVENT:?}; {} requests, names: {names:?}",
            receiver.count()
        );
        sleep(Duration::from_millis(50));
    }
}

/// The `clone` and `clone3` calls of an `strace -f` output, by PID.
fn clones(text: &str) -> Vec<(i32, String)> {
    text.lines()
        .filter(|line| line.contains("clone(") || line.contains("clone3("))
        .filter_map(|line| {
            let (pid, rest) = line.split_once(' ')?;
            Some((pid.trim().parse().ok()?, rest.to_owned()))
        })
        .collect()
}

/// Design 14 and 6.3, S1, S2.
#[test]
fn cnpg_default_queries_flow() {
    let expected = expected();
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let file = query_file(&default_queries());
    let mut server = Server::start(&options(&receiver, &file, "cnpg", &[]));
    server.psql(ROLE).unwrap();
    // Again under strace, which follows every process the postmaster starts.
    server.stop("fast");
    let base = server.data().parent().unwrap().to_owned();
    let trace = base.join("strace.out");
    let log = fs::OpenOptions::new()
        .append(true)
        .open(base.join("log"))
        .unwrap();
    let mut strace = std::process::Command::new("strace")
        .args(["-f", "-qq", "-e", "trace=clone,clone3", "-o"])
        .arg(&trace)
        .arg(server.bin().join("postgres"))
        .arg("-D")
        .arg(server.data())
        .env("LC_ALL", "C")
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .expect("strace");
    wait_until("the traced server accepts connections", || {
        server.psql("SELECT 1").is_ok()
    });

    let names: BTreeSet<String> = expected.keys().cloned().collect();
    let got = wait_points(&receiver, "every metric of the fixture", |now| {
        let seen: BTreeSet<String> = now.iter().map(|p| p.name.clone()).collect();
        names.is_subset(&seen)
    });
    // The start time of a counter is the start of the run of its first sample.
    let first_run = got
        .iter()
        .filter(|p| p.kind == Kind::Counter)
        .map(|p| p.start)
        .min()
        .expect("a counter");
    let deadline = first_run + 3 * u64::try_from(EXPORT_INTERVAL.as_nanos()).unwrap();
    for (name, (kind, labels)) in &expected {
        let of: Vec<&Point> = got.iter().filter(|p| &p.name == name).collect();
        let first = of.iter().map(|p| p.arrived).min().unwrap();
        assert!(
            first <= deadline,
            "{name} arrived {} ms after the first run",
            (first - first_run) / 1_000_000
        );
        for p in of {
            assert_eq!(p.kind, *kind, "{name}: {p:?}");
            let keys: BTreeSet<String> = p.attributes.iter().map(|(k, _)| k.clone()).collect();
            assert_eq!(&keys, labels, "{name}: {p:?}");
        }
    }

    server.stop("fast");
    strace.wait().unwrap();
    server.assert_no_crash_restart();
    let all = clones(&fs::read_to_string(&trace).unwrap());
    // The postmaster's forks are clone calls too: the trace saw the server.
    assert!(!all.is_empty(), "strace saw no clone call");
    let threads: Vec<_> = all
        .iter()
        .filter(|(_, call)| call.contains("CLONE_THREAD"))
        .collect();
    assert!(threads.is_empty(), "threads: {threads:#?}");
}

/// Design 6.4 and 9.5.
#[test]
fn counters_keep_their_start_time() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let file = query_file(&default_queries());
    let server = Server::start(&options(&receiver, &file, "cnpg", &[]));
    server.psql(ROLE).unwrap();
    let exports = |now: &[Point]| -> BTreeSet<u64> {
        now.iter()
            .filter(|p| p.kind == Kind::Counter)
            .map(|p| p.time)
            .collect()
    };
    let got = wait_points(&receiver, "three exports with counters", |now| {
        exports(now).len() >= 3
    });
    let times: Vec<u64> = exports(&got).into_iter().take(3).collect();
    let series = |time: u64| -> BTreeMap<Series, (u64, f64)> {
        got.iter()
            .filter(|p| p.kind == Kind::Counter && p.time == time)
            .map(|p| ((p.name.clone(), p.attributes.clone()), (p.start, p.value)))
            .collect()
    };
    let mut compared = 0;
    for pair in times.windows(2) {
        let (before, after) = (series(pair[0]), series(pair[1]));
        for (key, (start, value)) in &before {
            let Some((start_after, value_after)) = after.get(key) else {
                continue;
            };
            assert_ne!(*start, 0, "{key:?}: a counter without a start time");
            assert_eq!(start, start_after, "{key:?}: the start time moved");
            assert!(
                value.is_nan() || value_after >= value,
                "{key:?}: {value} then {value_after}"
            );
            compared += 1;
        }
    }
    assert!(compared > 0, "no counter in two exports");
    for p in &got {
        if p.kind == Kind::Gauge {
            assert_eq!(p.start, 0, "a gauge with a start time: {p:?}");
        }
        assert!(
            p.time.abs_diff(p.arrived) <= 1_000_000_000,
            "the point's time is not the export time: {p:?}"
        );
    }
    server.assert_no_crash_restart();
}

/// Design S5: private pages of the anonymous private mappings, so without DSM
/// segments, the main shared memory and SysV segments, which are shared.
#[cfg(not(debug_assertions))]
fn private_anonymous_kib(pid: i32) -> u64 {
    let smaps = fs::read_to_string(format!("/proc/{pid}/smaps")).unwrap();
    let mut total = 0;
    let mut counted = false;
    for line in smaps.lines() {
        let mut fields = line.split_whitespace();
        let first = fields.next().unwrap_or_default();
        if first.contains('-') && !first.ends_with(':') {
            // A mapping: address, perms, offset, device, inode, path.
            let perms = fields.next().unwrap_or_default();
            let path = fields.nth(3).unwrap_or_default();
            counted = perms.ends_with('p') && (path.is_empty() || path.starts_with('['));
        } else if counted && (first == "Private_Clean:" || first == "Private_Dirty:") {
            total += fields.next().unwrap().parse::<u64>().unwrap();
        }
    }
    total
}

#[cfg(not(debug_assertions))]
const SERIES: usize = 50_000;

/// Design S5, on a release build only: a debug build cannot export 50 000
/// series within the 1 s export interval of the tests.
#[cfg(not(debug_assertions))]
#[test]
fn launcher_memory_at_50000_series() {
    let receiver = Receiver::start(|_, _| Reply::Status(200));
    let file = query_file(
        format!(
            "many:\n  query: \"SELECT 's' || i AS l, i AS v FROM generate_series(1, {SERIES}) AS i\"\n  metrics:\n    - l: {{usage: LABEL}}\n    - v: {{usage: GAUGE}}\n"
        )
        .as_bytes(),
    );
    let server = Server::start(&options(
        &receiver,
        &file,
        "argus",
        &[
            "pg_argus.max_rows_per_query = 100000",
            "pg_argus.max_series_per_query = 100000",
            "pg_argus.max_series_total = 100000",
        ],
    ));
    server.psql(ROLE).unwrap();
    // One export that carried every series: the snapshot held them all.
    wait_points(&receiver, "an export of every series", |now| {
        let mut per_export: BTreeMap<u64, usize> = BTreeMap::new();
        for p in now.iter().filter(|p| p.name == "argus_many_v") {
            *per_export.entry(p.time).or_default() += 1;
        }
        per_export.values().any(|n| *n >= SERIES)
    });
    let launcher = server.worker_pid(harness::LAUNCHER).expect("the launcher");
    let kib = private_anonymous_kib(launcher);
    eprintln!("launcher private anonymous memory: {kib} KiB");
    assert!(kib < 96 * 1024, "{kib} KiB");
    server.assert_no_crash_restart();
}
