//! Series parity with CNPG Monitoring (design 1.1):
//! per round, scrape A of CNPG's `/metrics`, the pg_argus points observed after
//! A, then scrape B. `PG_ARGUS_PACKAGES_DIR` as in `cnpg.rs`.
//! `PG_ARGUS_PARITY_RECORD=dir` keeps the inputs of every round;
//! `PG_ARGUS_PARITY_REPLAY=dir` checks recorded rounds again without kind.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::float_cmp,
    clippy::arithmetic_side_effects,
    clippy::string_slice,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

#[path = "harness/kube.rs"]
mod kube;
#[path = "harness/points.rs"]
mod points;
#[path = "harness/prom.rs"]
mod prom;
#[path = "harness/receiver.rs"]
mod receiver;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use kube::{ClusterSpec, Kind};
use points::{Kind as Instrument, Point, nanos, points};
use prost::Message as _;
use receiver::{Receiver, Reply};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAJOR: u32 = if cfg!(feature = "pg19") { 19 } else { 18 };
const OPERAND: &str = if cfg!(feature = "pg19") {
    "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"
} else {
    "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"
};
const POD: &str = "pg-1";
/// Runs and exports every second (N2): four seconds hold at least two exports.
const WINDOW: Duration = Duration::from_secs(4);

/// A metric name and its label pairs, sorted by key.
type Key = (String, Vec<(String, String)>);

#[derive(Debug, Clone, Copy)]
struct Seen {
    kind: Instrument,
    value: f64,
}

type Series = BTreeMap<Key, Seen>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    /// Settings, counts of objects, start times, built-ins.
    Exact,
    /// Counters and growing values, A <= pg_argus <= B.
    Between,
    /// Sizes, lags and ages.
    Present,
}

fn label<'a>(labels: &'a [(String, String)], key: &str) -> &'a str {
    labels.iter().find(|(k, _)| k == key).map_or("", |(_, v)| v)
}

/// Series that differ by design or by timing (design 1.2).
fn excluded((name, labels): &Key) -> bool {
    const NAMES: &[&str] = &[
        // Cluster-derived (1.2), the deprecated backup timestamps included.
        "cnpg_collector_replica_mode",
        "cnpg_collector_fencing_on",
        "cnpg_collector_nodes_used",
        "cnpg_collector_manual_switchover_required",
        "cnpg_collector_replicas_diverged",
        "cnpg_collector_first_recoverability_point",
        "cnpg_collector_last_available_backup_timestamp",
        "cnpg_collector_last_failed_backup_timestamp",
        // Exporter process (1.2) and the query errors of the scrape.
        "cnpg_cache_hits",
        "cnpg_cache_miss",
        "cnpg_last_update_timestamp",
        "cnpg_errors_total",
        // The `collector` label values differ from CNPG's.
        "cnpg_collector_collection_errors_total",
        // CNPG counts its scrapes,
        // pg_argus its planning rounds.
        "cnpg_collector_collections_total",
    ];
    // The Cluster here enables no CNPG-I plugin, so no plugin series exists.
    NAMES.contains(&name.as_str())
        || name.starts_with("go_")
        || name.starts_with("argus_self_")
        || name.starts_with("otel.sdk.")
        || (name == "cnpg_collector_sync_replicas" && label(labels, "value") != "observed")
        || (name == "cnpg_collector_pg_wal"
            && matches!(label(labels, "value"), "volume_size" | "volume_max"))
        || (name == "cnpg_collector_collection_duration_seconds"
            && label(labels, "collector") == "Collect.cnpg")
        || (name.starts_with("cnpg_backends_")
            && name != "cnpg_backends_waiting_total"
            && matches!(
                label(labels, "usename"),
                "cnpg_metrics_exporter" | "argus_monitor" | "postgres"
            ))
}

/// The tier of a gauge, from the parity rule applied to the default queries, the
/// built-ins and the page examples; `None` for a gauge nobody classified.
fn gauge_tier((name, labels): &Key) -> Option<Tier> {
    use Tier::{Between, Exact, Present};
    let name = name.strip_prefix("cnpg_")?;
    Some(match name {
        "collector_pg_wal" if label(labels, "value") == "size" => Present,
        "collector_up"
        | "collector_postgres_version"
        | "collector_last_collection_error"
        | "last_error"
        | "collector_pg_wal"
        | "collector_pg_wal_archive_status"
        | "collector_sync_replicas"
        | "backends_total"
        | "backends_waiting_total"
        | "pg_postmaster_start_time"
        | "pg_replication_in_recovery"
        | "pg_replication_is_wal_receiver_up"
        | "pg_replication_streaming_replicas"
        | "pg_replication_slots_active"
        | "pg_stat_archiver_stats_reset_time"
        | "pg_stat_bgwriter_stats_reset_time"
        | "pg_stat_checkpointer_stats_reset_time"
        | "pg_settings_setting"
        | "pg_extensions_update_available"
        | "some_query_rows" => Exact,
        "collector_wal_records"
        | "collector_wal_fpi"
        | "collector_wal_bytes"
        | "collector_wal_buffers_full"
        | "pg_stat_archiver_last_archived_time"
        | "pg_stat_archiver_last_failed_time"
        | "pg_stat_archiver_last_archived_wal_start_lsn"
        | "pg_stat_archiver_last_failed_wal_start_lsn" => Between,
        "collector_lo_pages"
        | "collector_collection_duration_seconds"
        | "backends_max_tx_duration_seconds"
        | "pg_database_size_bytes"
        | "pg_database_xid_age"
        | "pg_database_mxid_age"
        | "pg_replication_lag"
        | "pg_replication_slots_pg_wal_lsn_diff"
        | "pg_stat_archiver_seconds_since_last_archival"
        | "pg_stat_archiver_seconds_since_last_failure"
        | "pg_stat_replication_sent_diff_bytes"
        | "pg_stat_replication_write_diff_bytes"
        | "pg_stat_replication_flush_diff_bytes"
        | "pg_stat_replication_replay_diff_bytes"
        | "pg_stat_replication_write_lag_seconds"
        | "pg_stat_replication_flush_lag_seconds"
        | "pg_stat_replication_replay_lag_seconds" => Present,
        _ => return None,
    })
}

fn key(name: &str, labels: &[(String, String)]) -> Key {
    let mut labels = labels.to_vec();
    labels.sort();
    (name.to_owned(), labels)
}

fn from_scrape(text: &str) -> Series {
    let scrape = prom::parse(text).unwrap();
    let mut out = Series::new();
    for s in scrape.samples {
        let kind = match scrape.types.get(&s.name).map(String::as_str) {
            Some("counter") => Instrument::Counter,
            Some("gauge") => Instrument::Gauge,
            _ => Instrument::Other,
        };
        let k = key(&s.name, &s.labels);
        assert!(
            out.insert(
                k.clone(),
                Seen {
                    kind,
                    value: s.value
                }
            )
            .is_none(),
            "{k:?} twice in one scrape"
        );
    }
    out
}

/// The last point of each series observed after `after` that arrived before
/// `before` (nanoseconds since the epoch).
fn from_points(all: &[Point], after: u64, before: u64) -> Series {
    let mut out = Series::new();
    let mut times: BTreeMap<Key, u64> = BTreeMap::new();
    for p in all.iter().filter(|p| p.time > after && p.arrived < before) {
        let k = key(&p.name, &p.attributes);
        if times.get(&k).is_none_or(|t| *t <= p.time) {
            times.insert(k.clone(), p.time);
            out.insert(
                k,
                Seen {
                    kind: p.kind,
                    value: p.value,
                },
            );
        }
    }
    out
}

fn same(x: f64, y: f64) -> bool {
    x == y || (x.is_nan() && y.is_nan())
}

/// Series set, types and values on one round; the failures, one line each.
fn compare(a: &Series, argus: &Series, b: &Series) -> Vec<String> {
    let keep = |s: &Series| -> Series {
        s.iter()
            .filter(|(k, _)| !excluded(k))
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    };
    let (a, argus, b) = (keep(a), keep(argus), keep(b));
    let mut failures = Vec::new();
    let keys = |s: &Series| s.keys().cloned().collect::<BTreeSet<Key>>();
    let (ka, kp, kb) = (keys(&a), keys(&argus), keys(&b));
    for (what, x, y) in [("A", &ka, &kp), ("B", &kb, &kp)] {
        for k in x.difference(y) {
            failures.push(format!("T3.1 in {what}, not in pg_argus: {k:?}"));
        }
        for k in y.difference(x) {
            failures.push(format!("T3.1 in pg_argus, not in {what}: {k:?}"));
        }
    }
    for (k, p) in &argus {
        let (Some(sa), Some(sb)) = (a.get(k), b.get(k)) else {
            continue;
        };
        if sa.kind != p.kind || sb.kind != p.kind || p.kind == Instrument::Other {
            failures.push(format!(
                "T3.1 type of {k:?}: A {:?}, pg_argus {:?}, B {:?}",
                sa.kind, p.kind, sb.kind
            ));
            continue;
        }
        let tier = if p.kind == Instrument::Counter {
            Some(Tier::Between)
        } else {
            gauge_tier(k)
        };
        let (va, v, vb) = (sa.value, p.value, sb.value);
        let ok = match tier {
            Some(Tier::Exact) => same(va, v) && same(v, vb),
            Some(Tier::Between) => {
                (va <= v && v <= vb) || (va.is_nan() && v.is_nan() && vb.is_nan())
            }
            Some(Tier::Present) => true,
            None => {
                failures.push(format!("T3.2 no tier for {k:?}"));
                continue;
            }
        };
        if !ok {
            failures.push(format!("T3.2 {tier:?} {k:?}: A {va}, pg_argus {v}, B {vb}"));
        }
    }
    failures
}

/// A statistics reset between A and B: a reset time moved or a counter fell.
fn reset(a: &Series, b: &Series) -> bool {
    a.iter().any(|(k, sa)| {
        b.get(k).is_some_and(|sb| {
            (k.0.ends_with("stats_reset_time") && !same(sa.value, sb.value))
                || (sa.kind == Instrument::Counter && sb.value < sa.value)
        })
    }) || a
        .keys()
        .any(|k| k.1.iter().any(|(l, _)| l == "stats_reset") && !b.contains_key(k))
}

/// One recorded round: the scrapes, the window and the requests that arrived in it.
struct Round {
    a: String,
    b: String,
    after: u64,
    before: u64,
    requests: Vec<receiver::Received>,
}

impl Round {
    fn failures(&self) -> Vec<String> {
        compare(
            &from_scrape(&self.a),
            &from_points(&points(&self.requests), self.after, self.before),
            &from_scrape(&self.b),
        )
    }

    fn save(&self, dir: &Path) {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("a.prom"), &self.a).unwrap();
        fs::write(dir.join("b.prom"), &self.b).unwrap();
        fs::write(
            dir.join("window"),
            format!("{} {}", self.after, self.before),
        )
        .unwrap();
        for r in &self.requests {
            let name = format!("{:08}-{}.pb", r.number, nanos(r.wall));
            fs::write(dir.join(name), r.request.encode_to_vec()).unwrap();
        }
    }

    fn load(dir: &Path) -> Round {
        let window = fs::read_to_string(dir.join("window")).unwrap();
        let (after, before) = window.split_once(' ').unwrap();
        let mut requests = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let Some(stem) = path
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .strip_suffix(".pb")
            else {
                continue;
            };
            let (number, wall) = stem.split_once('-').unwrap();
            requests.push(receiver::Received {
                number: number.parse().unwrap(),
                at: Instant::now(),
                wall: UNIX_EPOCH + Duration::from_nanos(wall.parse().unwrap()),
                gzip: false,
                request: prost::Message::decode(fs::read(&path).unwrap().as_slice()).unwrap(),
            });
        }
        Round {
            a: fs::read_to_string(dir.join("a.prom")).unwrap(),
            b: fs::read_to_string(dir.join("b.prom")).unwrap(),
            after: after.parse().unwrap(),
            before: before.parse().unwrap(),
            requests,
        }
    }
}

/// The recorded rounds of `PG_ARGUS_PARITY_REPLAY` whose name starts with
/// `prefix`, checked again; `None` without it.
fn replay(prefix: &str) -> Option<Vec<String>> {
    let dir = PathBuf::from(std::env::var_os("PG_ARGUS_PARITY_REPLAY")?);
    let mut names: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with(prefix))
        .collect();
    names.sort();
    assert!(!names.is_empty(), "no round {prefix}* in {}", dir.display());
    Some(
        names
            .iter()
            .flat_map(|d| {
                let f = Round::load(d).failures();
                f.into_iter().map(move |l| format!("{}: {l}", d.display()))
            })
            .collect(),
    )
}

/// The extension image, loaded from its archive so that the tag is the one built.
fn extension_image() -> String {
    let dir = std::env::var_os("PG_ARGUS_PACKAGES_DIR").unwrap_or_else(|| {
        panic!("PG_ARGUS_PACKAGES_DIR is not set: run tools/package/oci.sh and set it to $CARGO_TARGET_DIR/packages")
    });
    let archive = PathBuf::from(dir).join(format!("pg_argus-{VERSION}-pg{MAJOR}.tar"));
    let status = Command::new("docker")
        .args(["load", "--quiet", "--input"])
        .arg(&archive)
        .status()
        .unwrap();
    assert!(status.success(), "docker load {}", archive.display());
    format!("pg_argus:{VERSION}-pg{MAJOR}")
}

/// The IPv4 gateway of the kind docker network: the host as the pods reach it.
fn gateway() -> IpAddr {
    let out = Command::new("docker")
        .args([
            "network",
            "inspect",
            "kind",
            "-f",
            "{{range .IPAM.Config}}{{.Gateway}} {{end}}",
        ])
        .output()
        .unwrap();
    String::from_utf8(out.stdout)
        .unwrap()
        .split_whitespace()
        .filter_map(|s| s.parse::<IpAddr>().ok())
        .find(IpAddr::is_ipv4)
        .expect("an IPv4 gateway of the kind network")
}

fn fixture_query(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../argus-core/tests/fixtures/yaml.json");
    let all: Vec<serde_json::Value> =
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
    let record = all
        .iter()
        .find(|r| r["name"] == name)
        .unwrap_or_else(|| panic!("{name} in yaml.json"));
    String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(record["input"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap()
}

fn custom_queries(text: &str) -> String {
    let mut out = String::from(
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: custom-queries\n  labels: {cnpg.io/reload: \"\"}\ndata:\n",
    );
    if !text.is_empty() {
        out.push_str("  page.metrics.yaml: |\n");
        for line in text.lines() {
            out.push_str("    ");
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

struct Bench {
    kind: Kind,
    receiver: Receiver,
    record: Option<PathBuf>,
}

impl Bench {
    /// One instance with both exporters; `custom` is the custom-queries key, if any.
    fn start(name: &str, custom: &str) -> Bench {
        let image = extension_image();
        let receiver = Receiver::start_on(gateway(), |_, _| Reply::Status(200));
        let kind = Kind::create(name);
        kind.load(&[&image]);
        kind.apply(&custom_queries(custom));
        kind.apply(
            "apiVersion: v1\nkind: Secret\nmetadata: {name: otlp-auth}\nstringData: {headers: 'x-test=t3'}\n",
        );
        let endpoint = receiver.url().replace("/v1/metrics", "");
        let mut monitoring = String::from("  monitoring:\n    metricsQueriesTTL: 0s\n");
        if !custom.is_empty() {
            monitoring.push_str(
                "    customQueriesConfigMap:\n      - {name: custom-queries, key: page.metrics.yaml}\n",
            );
        }
        let yaml = ClusterSpec {
            name: "pg",
            instances: 1,
            operand_image: OPERAND,
            extension_image: &image,
            otlp_endpoint: &endpoint,
            parameters: &[
                ("pg_argus.plan_interval", "1s"),
                ("pg_argus.default_interval", "1s"),
                ("pg_argus.export_interval", "1s"),
            ],
        }
        .yaml()
        .replacen("\nspec:\n", &format!("\nspec:\n{monitoring}"), 1);
        // The CNPG webhook can refuse a Cluster right after the rollout.
        let file = std::env::temp_dir().join(format!("{name}-cluster.yaml"));
        fs::write(&file, &yaml).unwrap();
        let start = Instant::now();
        loop {
            let out = kind.try_kubectl(&["apply", "-f", file.to_str().unwrap()]);
            if out.status.success() {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(180),
                "kubectl apply of the Cluster: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            sleep(Duration::from_secs(5));
        }
        let healthy = kind.wait_healthy("pg", Duration::from_secs(300));
        eprintln!("cluster pg healthy after {healthy:?}");
        // CNPG revokes CONNECT from PUBLIC and grants it to its own role (11.4).
        kind.psql(
            POD,
            "app",
            "GRANT CONNECT ON DATABASE app, postgres, template1 TO argus_monitor",
        );
        let record = std::env::var_os("PG_ARGUS_PARITY_RECORD").map(PathBuf::from);
        let bench = Bench {
            kind,
            receiver,
            record,
        };
        bench.wait(
            "pg_argus exports and CNPG answers",
            Duration::from_secs(120),
            |a, p| {
                a.keys().any(|k| k.0 == "cnpg_pg_settings_setting")
                    && p.keys().any(|k| k.0 == "cnpg_pg_settings_setting")
            },
        );
        bench
    }

    /// Scrape of `/metrics` through the API server; asserts the 200.
    fn scrape(&self) -> String {
        let path = format!("/api/v1/namespaces/default/pods/{POD}:9187/proxy/metrics");
        let out = self.kind.try_kubectl(&["get", "--raw", &path, "-v=6"]);
        let log = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && log.contains("status=\"200 OK\""),
            "scrape of {path}: {}\n{log}",
            out.status
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// CNPG's series now and pg_argus's of the last two seconds.
    fn now(&self) -> (Series, Series) {
        let since = nanos(SystemTime::now() - Duration::from_secs(2));
        (
            from_scrape(&self.scrape()),
            from_points(&points(&self.receiver.received()), since, u64::MAX),
        )
    }

    fn wait(&self, what: &str, limit: Duration, done: impl Fn(&Series, &Series) -> bool) {
        let start = Instant::now();
        loop {
            let (a, p) = self.now();
            if done(&a, &p) {
                eprintln!("{what} after {:?}", start.elapsed());
                return;
            }
            if start.elapsed() >= limit {
                let only = |x: &Series, y: &Series| -> Vec<Key> {
                    x.keys()
                        .filter(|k| !excluded(k) && !y.contains_key(*k))
                        .take(20)
                        .cloned()
                        .collect()
                };
                panic!(
                    "{what} within {limit:?}; only CNPG: {:?}; only pg_argus: {:?}",
                    only(&a, &p),
                    only(&p, &a)
                );
            }
            sleep(Duration::from_secs(2));
        }
    }

    fn round(&self, label: &str) -> Round {
        let a = self.scrape();
        let after = nanos(SystemTime::now());
        sleep(WINDOW);
        let before = nanos(SystemTime::now());
        let b = self.scrape();
        let requests = self
            .receiver
            .received()
            .into_iter()
            .filter(|r| (after..before).contains(&nanos(r.wall)))
            .collect();
        let round = Round {
            a,
            b,
            after,
            before,
            requests,
        };
        if let Some(dir) = &self.record {
            round.save(&dir.join(format!("{label}-{after}")));
        }
        round
    }

    /// The checks of one round, repeated once after a stats reset in the window.
    fn check(&self, label: &str) -> Vec<String> {
        let first = self.round(label);
        let failures = first.failures();
        if failures.is_empty() || !reset(&from_scrape(&first.a), &from_scrape(&first.b)) {
            return failures
                .into_iter()
                .map(|f| format!("{label}: {f}"))
                .collect();
        }
        eprintln!("{label}: a statistics reset in the window, once more");
        self.round(label)
            .failures()
            .into_iter()
            .map(|f| format!("{label}: {f}"))
            .collect()
    }
}

fn assert_none(failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The default queries.
#[test]
#[ignore = "needs kind and docker"]
fn default_queries_have_the_same_series() {
    if let Some(failures) = replay("default") {
        return assert_none(&failures);
    }
    let bench = Bench::start(&format!("argus-t3-{MAJOR}"), "");
    let mut failures = Vec::new();
    // Twice: a second round sees counters that moved since the first.
    for _ in 0..2 {
        failures.extend(bench.check("default"));
    }
    assert_none(&failures);
}

const SOME_TABLE: &str = "CREATE TABLE some_table (some_bool boolean);
INSERT INTO some_table VALUES (true);
GRANT SELECT ON some_table TO pg_monitor;";

/// The page examples: page/04, then page/05, 06 and 07 corrected, one at a time.
#[test]
#[ignore = "needs kind and docker"]
fn the_page_examples_have_the_same_series() {
    if let Some(failures) = replay("page") {
        return assert_none(&failures);
    }
    let bench = Bench::start(
        &format!("argus-t3-{MAJOR}"),
        &fixture_query("page/04/custom-queries"),
    );
    // page/05 reads some_table in the default database, 06 in albert, bb and
    // freddie, 07 in every database and template1: created from template1.
    for db in ["template1", "app", "postgres"] {
        bench.kind.psql(POD, db, SOME_TABLE);
    }
    for db in ["albert", "bb", "freddie"] {
        bench
            .kind
            .psql(POD, "postgres", &format!("CREATE DATABASE {db}"));
    }
    let mut failures = bench.check("page04");
    // page/04 gives the same series as the default `pg_replication`, so only the
    // duplicate count shows that pg_argus took the page's version.
    let duplicates = bench
        .receiver
        .received()
        .iter()
        .flat_map(|r| r.numbers("argus_self_config_duplicate_queries_total"))
        .map(|(_, v)| v)
        .fold(0.0, f64::max);
    if duplicates < 1.0 {
        failures.push(format!(
            "page04: pg_argus counts no duplicate query, so page/04 was not loaded: {duplicates}"
        ));
    }
    let rows = |labels: &[(&str, &str)]| -> Key {
        key(
            "cnpg_some_query_rows",
            &labels
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<Vec<_>>(),
        )
    };
    let stages: [(&str, Key); 3] = [
        ("page/05/corrected", rows(&[])),
        ("page/06/corrected", rows(&[("datname", "albert")])),
        ("page/07/corrected", rows(&[("datname", "template1")])),
    ];
    for (name, marker) in stages {
        bench.kind.apply(&custom_queries(&fixture_query(name)));
        // The kubelet refreshes the projected file in about 60 s.
        bench.wait(
            &format!("{name} in both"),
            Duration::from_secs(180),
            |a, p| a.contains_key(&marker) && p.contains_key(&marker),
        );
        let label = format!("page{}", &name[5..7]);
        failures.extend(bench.check(&label));
    }
    assert_none(&failures);
}
