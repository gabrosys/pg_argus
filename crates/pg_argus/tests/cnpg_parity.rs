//! Series parity with CNPG Monitoring (design 1.1):
//! per round, scrape A of CNPG's `/metrics`, the pg_argus points observed after
//! A, then scrape B. `PG_ARGUS_PACKAGES_DIR` as in `cnpg.rs`.
//! `PG_ARGUS_PARITY_RECORD=dir` keeps the inputs of every round;
//! `PG_ARGUS_PARITY_REPLAY=dir` checks recorded rounds again without kind, and
//! then fails, so that a variable left set cannot stand in for a kind run.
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

#[path = "harness/mod.rs"]
mod harness;
#[path = "harness/kube.rs"]
mod kube;
#[path = "harness/parity.rs"]
mod parity;
#[path = "harness/points.rs"]
mod points;
#[path = "harness/prom.rs"]
mod prom;

use std::fs;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use kube::{ClusterSpec, Kind, MAJOR, OPERAND, extension_image};
use otlp_receiver::{Recording as Receiver, Reply};
use parity::{Key, Series, compare, excluded, from_points, from_scrape, key, reset};
use points::{nanos, points};
use prost::Message as _;

const POD: &str = "pg-1";
/// The exports after scrape A that a round takes: runs and exports come every
/// second, so the last of three exports holds runs that started after A.
const EXPORTS: usize = 3;

/// One recorded round: the scrapes, the window and the requests that arrived in it.
struct Round {
    a: String,
    b: String,
    after: u64,
    before: u64,
    requests: Vec<otlp_receiver::Received>,
}

impl Round {
    fn failures(&self) -> Vec<String> {
        match from_points(&points(&self.requests), self.after, self.before) {
            Ok(argus) => compare(&from_scrape(&self.a), &argus, &from_scrape(&self.b)),
            Err(refused) => vec![refused],
        }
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
            requests.push(otlp_receiver::Received {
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
/// `prefix`, checked again, and a failure in any case; nothing without it.
fn replay(prefix: &str) {
    let Some(dir) = std::env::var_os("PG_ARGUS_PARITY_REPLAY").map(PathBuf::from) else {
        return;
    };
    let mut names: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with(prefix))
        .collect();
    names.sort();
    assert!(!names.is_empty(), "no round {prefix}* in {}", dir.display());
    let failures: Vec<String> = names
        .iter()
        .flat_map(|d| {
            let f = Round::load(d).failures();
            f.into_iter().map(move |l| format!("{}: {l}", d.display()))
        })
        .collect();
    panic!(
        "PG_ARGUS_PARITY_REPLAY is set: {} rounds replayed, no kind run; {} failures:\n{}",
        names.len(),
        failures.len(),
        failures.join("\n")
    );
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
        let kind = Kind::create(name);
        let receiver = Receiver::start_on(kind.gateway(), |_, _| Reply::Status(200)).unwrap();
        kind.load(&[&image]);
        kind.apply(&custom_queries(custom));
        kind.apply(
            "apiVersion: v1\nkind: Secret\nmetadata: {name: otlp-auth}\nstringData: {headers: 'x-test=t3'}\n",
        );
        let endpoint = receiver.base_url();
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
        kind.apply(&yaml);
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
        bench.wait("pg_argus exports and CNPG answers", |a, p| {
            a.keys().any(|k| k.0 == "cnpg_pg_settings_setting")
                && p.keys().any(|k| k.0 == "cnpg_pg_settings_setting")
        });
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

    /// CNPG's series now and pg_argus's of the last export that has ended: a
    /// request of a later export has arrived.
    fn now(&self) -> (Series, Series) {
        let received = self.receiver.received();
        let ticks = export_ticks(&received);
        let last = ticks
            .len()
            .checked_sub(2)
            .map_or(&[][..], |n| &ticks[n..=n]);
        let requests = requests_of(&received, last);
        (
            from_scrape(&self.scrape()),
            from_points(&points(&requests), 0, u64::MAX)
                .unwrap_or_else(|refused| panic!("{refused}")),
        )
    }

    fn wait(&self, what: &str, done: impl Fn(&Series, &Series) -> bool) {
        let start = Instant::now();
        let limit = harness::LIMIT;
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

    /// Bounded by requests, not by time: the requests of the first `EXPORTS`
    /// exports that ticked after scrape A, once a request of a later export shows
    /// that the last of them has ended; exports come one after the other.
    fn round(&self, label: &str) -> Round {
        let a = self.scrape();
        let after = nanos(SystemTime::now());
        let mut requests = Vec::new();
        harness::wait_until("the exports after scrape A", || {
            let received = self.receiver.received();
            let ticks: Vec<u64> = export_ticks(&received)
                .into_iter()
                .filter(|tick| *tick > after)
                .collect();
            if ticks.len() <= EXPORTS {
                return false;
            }
            requests = requests_of(&received, &ticks[..EXPORTS]);
            true
        });
        let before = nanos(SystemTime::now());
        let b = self.scrape();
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

/// The export time of each export, in the order of arrival: every point of a
/// request has its export's time.
fn export_ticks(received: &[otlp_receiver::Received]) -> Vec<u64> {
    let mut ticks: Vec<u64> = Vec::new();
    for r in received {
        if let Some(point) = points(std::slice::from_ref(r)).first()
            && ticks.last() != Some(&point.time)
        {
            ticks.push(point.time);
        }
    }
    ticks
}

/// The requests whose points have one of the export times `ticks`.
fn requests_of(
    received: &[otlp_receiver::Received],
    ticks: &[u64],
) -> Vec<otlp_receiver::Received> {
    received
        .iter()
        .filter(|r| {
            points(std::slice::from_ref(*r))
                .first()
                .is_some_and(|point| ticks.contains(&point.time))
        })
        .cloned()
        .collect()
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
    replay("default");
    let bench = Bench::start(&format!("argus-parity-{MAJOR}"), "");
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
    replay("page");
    let bench = Bench::start(
        &format!("argus-parity-{MAJOR}"),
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
        bench.wait(&format!("{name} in both"), |a, p| {
            a.contains_key(&marker) && p.contains_key(&marker)
        });
        let label = format!("page{}", &name[5..7]);
        failures.extend(bench.check(&label));
    }
    assert_none(&failures);
}
