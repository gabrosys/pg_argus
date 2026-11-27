//! Failover of a three-instance CNPG cluster (design 13.5, S1, S8; decision C8:
//! no load, no event conditions). `PG_ARGUS_PACKAGES_DIR` is
//! `$CARGO_TARGET_DIR/packages` after `tools/package/oci.sh`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

#[path = "harness/kube.rs"]
mod kube;
#[path = "harness/receiver.rs"]
mod receiver;

use std::net::IpAddr;
use std::path::PathBuf;
use std::process::Command;
use std::thread::sleep;
use std::time::{Duration, Instant};

use kube::{ClusterSpec, Kind};
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use receiver::{Receiver, Reply};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAJOR: u32 = if cfg!(feature = "pg19") { 19 } else { 18 };
const OPERAND: &str = if cfg!(feature = "pg19") {
    "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"
} else {
    "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"
};
const CLUSTER: &str = "pg";
const PRIMARY_ONLY: &str = "cnpg_failover_primary_value";
const EVERYWHERE: &str = "cnpg_failover_any_value";
/// plan_interval + default_interval + export_interval, all 1 s.
const PROMOTION_BOUND: Duration = Duration::from_secs(3);
/// The send of the export and its arrival at the receiver.
const ARRIVAL: Duration = Duration::from_secs(1);
/// CNPG's `quickDeletionPeriod` (tests/e2e/suite_test.go:74 at 1a61c1ac).
const QUICK_DELETION: u32 = 1;
/// CNPG's timeout for the new primary and the pg_rewind log (logs_test.go:195).
const REWIND_TIMEOUT: Duration = Duration::from_secs(180);

const CONFIG: &str = "apiVersion: v1
kind: ConfigMap
metadata: {name: custom-queries}
data:
  failover.metrics.yaml: |
    failover_primary:
      query: SELECT 1 AS value
      primary: true
      metrics:
        - value: {usage: GAUGE, description: primary only}
    failover_any:
      query: SELECT 1 AS value
      metrics:
        - value: {usage: GAUGE, description: every instance}
---
apiVersion: v1
kind: Secret
metadata: {name: otlp-auth}
stringData: {headers: 'x-test=t4'}
";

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

/// The host's address on the kind network, which pods reach through the node.
fn kind_gateway() -> IpAddr {
    let output = Command::new("docker")
        .args([
            "network",
            "inspect",
            "kind",
            "--format",
            "{{range .IPAM.Config}}{{.Gateway}} {{end}}",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "docker network inspect kind");
    String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .filter_map(|ip| ip.parse::<IpAddr>().ok())
        .find(IpAddr::is_ipv4)
        .expect("an IPv4 gateway on the kind network")
}

/// What one resource of one request says.
#[derive(Debug)]
struct Export {
    at: Instant,
    pod: String,
    uid: String,
    primary_only: bool,
    everywhere: bool,
}

fn exports(receiver: &Receiver) -> Vec<Export> {
    let mut out = Vec::new();
    for received in receiver.received() {
        for resource in &received.request.resource_metrics {
            let attribute = |key: &str| {
                resource
                    .resource
                    .iter()
                    .flat_map(|r| &r.attributes)
                    .find(|kv| kv.key == key)
                    .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
                        Value::StringValue(s) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_default()
            };
            let has = |name: &str| {
                resource
                    .scope_metrics
                    .iter()
                    .flat_map(|s| &s.metrics)
                    .any(|m| m.name == name)
            };
            out.push(Export {
                at: received.at,
                pod: attribute("k8s.pod.name"),
                uid: attribute("k8s.pod.uid"),
                primary_only: has(PRIMARY_ONLY),
                everywhere: has(EVERYWHERE),
            });
        }
    }
    out
}

/// Polls `done` every 200 ms; false after `timeout`.
fn wait_until(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while !done() {
        if start.elapsed() > timeout {
            return false;
        }
        sleep(Duration::from_millis(200));
    }
    true
}

fn pods(kind: &Kind) -> Vec<String> {
    let names = kind.kubectl(&[
        "get",
        "pods",
        "-l",
        &format!("cnpg.io/cluster={CLUSTER},cnpg.io/podRole=instance"),
        "-o",
        "jsonpath={.items[*].metadata.name}",
    ]);
    names.split_whitespace().map(str::to_owned).collect()
}

fn has_rewind_entry(log: &str) -> bool {
    log.lines().any(|line| {
        serde_json::from_str::<serde_json::Value>(line)
            .is_ok_and(|v| v.get("logger").and_then(|l| l.as_str()) == Some("pg_rewind"))
    })
}

/// Child-exit lines of the postmaster that name a pg_argus process and count as a
/// crash (S1): a signal, or an exit code other than 0 and 1.
fn argus_crash_lines(log: &str) -> Vec<String> {
    log.lines()
        .filter_map(|line| {
            let v = serde_json::from_str::<serde_json::Value>(line).ok()?;
            let message = v.pointer("/record/message")?.as_str()?;
            let exit_code = message
                .split_once("exited with exit code ")
                .map(|(_, code)| code.trim());
            let crash = message.contains("terminated by signal")
                || exit_code.is_some_and(|code| code != "0" && code != "1");
            (message.contains("pg_argus") && crash).then(|| line.to_owned())
        })
        .collect()
}

#[test]
#[ignore = "needs kind and docker"]
fn primary_only_queries_follow_the_failover() {
    let image = extension_image();
    let kind = Kind::create(&format!("argus-t4-{MAJOR}"));
    kind.load(&[OPERAND, &image]);
    let receiver = Receiver::start_on(kind_gateway(), |_, _| Reply::Status(200));
    kind.apply(CONFIG);
    let cluster = ClusterSpec {
        name: CLUSTER,
        instances: 3,
        operand_image: OPERAND,
        extension_image: &image,
        otlp_endpoint: &receiver.url(),
        parameters: &[
            ("pg_argus.plan_interval", "1s"),
            ("pg_argus.default_interval", "1s"),
            ("pg_argus.export_interval", "1s"),
        ],
    }
    .yaml();
    let file = std::env::temp_dir().join(format!("argus-t4-{MAJOR}-cluster.yaml"));
    std::fs::write(&file, cluster).unwrap();
    // The operator's rollout can end before its webhook answers on a loaded host.
    let mut refused = String::new();
    let applied = wait_until(Duration::from_secs(180), || {
        let output = kind.try_kubectl(&["apply", "-f", file.to_str().unwrap()]);
        refused = String::from_utf8_lossy(&output.stderr).into_owned();
        output.status.success()
    });
    std::fs::remove_file(&file).unwrap();
    assert!(applied, "kubectl apply of the Cluster: {refused}");
    let healthy = kind.wait_healthy(CLUSTER, Duration::from_secs(600));
    eprintln!("cluster healthy after {healthy:?}");
    let old = kind.current_primary(CLUSTER);
    kind.psql(&old, "app", "CREATE EXTENSION pg_argus");
    // CNPG revokes CONNECT on `app` from PUBLIC (design 11.4).
    kind.psql(
        &old,
        "app",
        "GRANT CONNECT ON DATABASE app TO argus_monitor",
    );
    let instances = pods(&kind);
    assert_eq!(instances.len(), 3, "instance pods: {instances:?}");

    let mut failures = Vec::new();
    let mut check = |what: &str, ok: bool, seen: String| {
        if !ok {
            failures.push(format!("{what}: {seen}"));
        }
    };

    // T4.1 before: every instance exports, only the primary the primary-only metric.
    let all_export = wait_until(Duration::from_secs(60), || {
        let seen = exports(&receiver);
        instances
            .iter()
            .all(|pod| seen.iter().any(|e| &e.pod == pod && e.everywhere))
    });
    assert!(
        all_export,
        "not every instance exported {EVERYWHERE} within 60 s: {:?}",
        exports(&receiver)
            .iter()
            .map(|e| &e.pod)
            .collect::<std::collections::BTreeSet<_>>()
    );
    sleep(3 * PROMOTION_BOUND);
    let before = exports(&receiver);
    let wrong: Vec<&Export> = before
        .iter()
        .filter(|e| e.primary_only && e.pod != old)
        .collect();
    check(
        "T4.1 before: primary-only metric from a standby",
        wrong.is_empty(),
        format!("{wrong:?}"),
    );
    check(
        "T4.1 before: primary-only metric from the primary",
        before.iter().any(|e| e.primary_only && e.pod == old),
        format!("none from {old}"),
    );
    let old_uid = kind.jsonpath("pod", &old, "{.metadata.uid}");
    let mut logs: Vec<(String, String)> = instances
        .iter()
        .map(|pod| (format!("{pod} before the failover"), kind.log(pod)))
        .collect();

    // The failover.
    let deleted = Instant::now();
    kind.delete_pod(&old, QUICK_DELETION);
    let mut new = String::new();
    let promoted = wait_until(REWIND_TIMEOUT, || {
        new = kind.current_primary(CLUSTER);
        !new.is_empty() && new != old
    });
    assert!(promoted, "status.currentPrimary still {old} after 180 s");
    let reported = Instant::now();
    eprintln!(
        "currentPrimary {old} -> {new} {:?} after the delete",
        reported - deleted
    );
    let first = |seen: &[Export]| {
        seen.iter()
            .filter(|e| e.pod == new && e.primary_only)
            .map(|e| e.at)
            .min()
    };
    wait_until(PROMOTION_BOUND + ARRIVAL + Duration::from_secs(30), || {
        first(&exports(&receiver)).is_some()
    });
    match first(&exports(&receiver)) {
        Some(at) => {
            let after = at.saturating_duration_since(reported);
            eprintln!("{new} exported {PRIMARY_ONLY} {after:?} after the report");
            check(
                "T4.1 the new primary exports the primary-only metric in time",
                after <= PROMOTION_BOUND + ARRIVAL,
                format!("{after:?} after currentPrimary changed"),
            );
        }
        None => check(
            "T4.1 the new primary exports the primary-only metric",
            false,
            format!("nothing from {new} within 34 s"),
        ),
    }

    // T4.2: the old primary comes back as a replica after pg_rewind.
    let mut old_log = String::new();
    let rewound = wait_until(REWIND_TIMEOUT.saturating_sub(deleted.elapsed()), || {
        let output = kind.try_kubectl(&["logs", &old, "-c", "postgres"]);
        old_log = String::from_utf8_lossy(&output.stdout).into_owned();
        has_rewind_entry(&old_log)
    });
    if !rewound {
        let pods = kind.try_kubectl(&["get", "pods", "-o", "wide"]);
        let status = kind.try_kubectl(&["get", "cluster", CLUSTER, "-o", "yaml"]);
        check(
            "T4.2 pg_rewind log entry in the old primary within 180 s",
            false,
            format!(
                "none in {old}; pods:\n{}\ncluster:\n{}\nlog of {old}:\n{old_log}",
                String::from_utf8_lossy(&pods.stdout),
                String::from_utf8_lossy(&status.stdout)
            ),
        );
    } else {
        eprintln!(
            "pg_rewind log entry in {old} {:?} after the delete",
            deleted.elapsed()
        );
    }
    kind.wait_healthy(CLUSTER, Duration::from_secs(300));
    let replica = kind.psql(&old, "app", "SELECT pg_is_in_recovery()");
    check("T4.2 the old primary is a replica", replica == "t", replica);
    let back = wait_until(Duration::from_secs(60), || {
        exports(&receiver)
            .iter()
            .any(|e| e.pod == old && e.uid != old_uid && e.everywhere)
    });
    check(
        "T4.2 the old primary exports again",
        back,
        format!("nothing from {old} with a new pod UID within 60 s"),
    );
    sleep(3 * PROMOTION_BOUND);

    // T4.1 after: no standby exports the primary-only metric. The old primary's
    // own requests (its pod UID) may still arrive after the delete.
    let wrong: Vec<Export> = exports(&receiver)
        .into_iter()
        .filter(|e| e.at >= deleted && e.primary_only && e.pod != new && e.uid != old_uid)
        .collect();
    check(
        "T4.1 after: primary-only metric from a standby",
        wrong.is_empty(),
        format!("{wrong:?}"),
    );

    // T4.2: no crash restart caused by pg_argus; a launcher on every instance.
    for pod in &instances {
        logs.push((format!("{pod} at the end"), kind.log(pod)));
        let launcher = kind.try_psql(
            pod,
            "app",
            "SELECT launcher_pid IS NOT NULL FROM argus.status()",
        );
        let seen = format!(
            "{}{}",
            String::from_utf8_lossy(&launcher.stdout),
            String::from_utf8_lossy(&launcher.stderr)
        );
        check(
            &format!("T4.2 argus.status() launcher PID on {pod}"),
            seen.trim() == "t",
            seen,
        );
    }
    for (what, log) in &logs {
        let lines = argus_crash_lines(log);
        check(
            &format!("T4.2 crash-restart line caused by pg_argus in {what}"),
            lines.is_empty(),
            lines.join("\n"),
        );
        for line in log
            .lines()
            .filter(|l| l.contains("terminating any other active server processes"))
        {
            eprintln!("crash restart in {what}, not named pg_argus: {line}");
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
