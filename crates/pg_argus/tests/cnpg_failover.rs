//! Failover of a three-instance CNPG cluster (design 13.5, S1, S8),
//! without load and without the event conditions. `PG_ARGUS_PACKAGES_DIR` is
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

#[path = "harness/mod.rs"]
mod harness;
#[path = "harness/kube.rs"]
mod kube;
#[path = "harness/receiver.rs"]
mod receiver;

use std::io::Read as _;
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kube::{ClusterSpec, Kind, MAJOR, OPERAND, extension_image};
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use receiver::{Receiver, Reply};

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

/// What one resource of one request says.
#[derive(Debug)]
struct Export {
    at: Instant,
    wall: SystemTime,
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
                wall: received.wall,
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

/// Child-exit lines of the postmaster that count as a crash (S1), a signal or an
/// exit code other than 0 and 1, of a pg_argus process or of a backend that was
/// running an `argus.` function ("Failed process was running: ...").
fn argus_crash_lines(log: &str) -> Vec<String> {
    log.lines()
        .filter_map(|line| {
            let v = serde_json::from_str::<serde_json::Value>(line).ok()?;
            let message = v.pointer("/record/message")?.as_str()?;
            let detail = v
                .pointer("/record/detail")
                .and_then(|d| d.as_str())
                .unwrap_or("");
            let exit_code = message
                .split_once("exited with exit code ")
                .map(|(_, code)| code.trim());
            let crash = message.contains("terminated by signal")
                || exit_code.is_some_and(|code| code != "0" && code != "1");
            let argus = message.contains("pg_argus") || detail.contains("argus.");
            (argus && crash).then(|| line.to_owned())
        })
        .collect()
}

/// When `pod` logged "received promote request", from its PostgreSQL log.
fn promote_request(kind: &Kind, pod: &str) -> Option<SystemTime> {
    let log_time = kind.log(pod).lines().find_map(|line| {
        let v = serde_json::from_str::<serde_json::Value>(line).ok()?;
        (v.pointer("/record/message")?.as_str()? == "received promote request")
            .then(|| v.pointer("/record/log_time")?.as_str().map(str::to_owned))?
    })?;
    let seconds: f64 = kind
        .psql(
            pod,
            "app",
            &format!("SELECT extract(epoch FROM timestamptz '{log_time}')"),
        )
        .parse()
        .unwrap();
    Some(UNIX_EPOCH + Duration::from_secs_f64(seconds))
}

#[test]
#[ignore = "needs kind and docker"]
fn primary_only_queries_follow_the_failover() {
    let image = extension_image();
    let kind = Kind::create(&format!("argus-failover-{MAJOR}"));
    kind.load(&[OPERAND, &image]);
    let receiver = Receiver::start_on(kind.gateway(), |_, _| Reply::Status(200));
    kind.apply(CONFIG);
    let cluster = ClusterSpec {
        name: CLUSTER,
        instances: 3,
        operand_image: OPERAND,
        extension_image: &image,
        otlp_endpoint: &receiver.base_url(),
        parameters: &[
            ("pg_argus.plan_interval", "1s"),
            ("pg_argus.default_interval", "1s"),
            ("pg_argus.export_interval", "1s"),
        ],
    }
    .yaml();
    kind.apply(&cluster);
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
    // The old primary's log up to its container's end, the delete included.
    let mut follow = kind.follow_log(&old);
    let mut stream = follow.stdout.take().unwrap();
    let streamed = std::thread::spawn(move || {
        let mut log = String::new();
        stream.read_to_string(&mut log).map(|_| log)
    });

    let mut failures = Vec::new();
    let mut check = |what: &str, ok: bool, seen: String| {
        if !ok {
            failures.push(format!("{what}: {seen}"));
        }
    };

    // Before: every instance exports, only the primary the primary-only metric.
    let all_export = wait_until(harness::LIMIT, || {
        let seen = exports(&receiver);
        instances
            .iter()
            .all(|pod| seen.iter().any(|e| &e.pod == pod && e.everywhere))
    });
    assert!(
        all_export,
        "not every instance exported {EVERYWHERE}: {:?}",
        exports(&receiver)
            .iter()
            .map(|e| &e.pod)
            .collect::<std::collections::BTreeSet<_>>()
    );
    wait_until(harness::LIMIT, || {
        exports(&receiver)
            .iter()
            .any(|e| e.primary_only && e.pod == old)
    });
    sleep(3 * PROMOTION_BOUND);
    let before = exports(&receiver);
    let wrong: Vec<&Export> = before
        .iter()
        .filter(|e| e.primary_only && e.pod != old)
        .collect();
    check(
        "before: primary-only metric from a standby",
        wrong.is_empty(),
        format!("{wrong:?}"),
    );
    check(
        "before: primary-only metric from the primary",
        before.iter().any(|e| e.primary_only && e.pod == old),
        format!("none from {old}"),
    );
    let old_uid = kind.jsonpath("pod", &old, "{.metadata.uid}");
    let mut logs: Vec<(String, String)> = instances
        .iter()
        .filter(|pod| **pod != old)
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
    wait_until(harness::LIMIT, || first(&exports(&receiver)).is_some());
    match first(&exports(&receiver)) {
        Some(at) => {
            let after = at.saturating_duration_since(reported);
            eprintln!("{new} exported {PRIMARY_ONLY} {after:?} after the report");
            if harness::timing() {
                check(
                    "the new primary exports the primary-only metric in time",
                    after <= PROMOTION_BOUND + ARRIVAL,
                    format!("{after:?} after currentPrimary changed"),
                );
            }
        }
        None => check(
            "the new primary exports the primary-only metric",
            false,
            format!("nothing from {new} within {:?}", harness::LIMIT),
        ),
    }

    // While a standby, the new primary exports no primary-only metric; checked once it
    // exported as a primary.
    let mut promote = None;
    wait_until(harness::LIMIT, || {
        promote = promote_request(&kind, &new);
        promote.is_some()
    });
    match promote {
        Some(promoted) => {
            let early: Vec<Export> = exports(&receiver)
                .into_iter()
                .filter(|e| e.pod == new && e.primary_only && e.wall < promoted)
                .collect();
            check(
                "before promotion: primary-only metric from the new primary",
                early.is_empty(),
                format!("{early:?}"),
            );
        }
        None => check(
            "the new primary's promote request",
            false,
            format!("no \"received promote request\" in the log of {new}"),
        ),
    }

    // The old primary comes back as a replica after pg_rewind.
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
            "pg_rewind log entry in the old primary",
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
    let ended = follow.try_wait().unwrap().is_some();
    if !ended {
        follow.kill().unwrap();
        follow.wait().unwrap();
    }
    check(
        "the log stream of the old primary ended with its container",
        ended,
        format!("kubectl logs --follow {old} still running"),
    );
    logs.push((
        format!("{old} up to the delete"),
        streamed.join().unwrap().unwrap(),
    ));
    let replica = kind.psql(&old, "app", "SELECT pg_is_in_recovery()");
    check("the old primary is a replica", replica == "t", replica);
    let back = wait_until(harness::LIMIT, || {
        exports(&receiver)
            .iter()
            .any(|e| e.pod == old && e.uid != old_uid && e.everywhere)
    });
    check(
        "the old primary exports again",
        back,
        format!("nothing from {old} with a new pod UID"),
    );
    sleep(3 * PROMOTION_BOUND);

    // After: no standby exports the primary-only metric. The old primary's
    // own requests (its pod UID) may still arrive after the delete.
    let wrong: Vec<Export> = exports(&receiver)
        .into_iter()
        .filter(|e| e.at >= deleted && e.primary_only && e.pod != new && e.uid != old_uid)
        .collect();
    check(
        "after: primary-only metric from a standby",
        wrong.is_empty(),
        format!("{wrong:?}"),
    );

    // No crash restart caused by pg_argus; a launcher on every instance.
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
            &format!("argus.status() launcher PID on {pod}"),
            seen.trim() == "t",
            seen,
        );
    }
    for (what, log) in &logs {
        let lines = argus_crash_lines(log);
        check(
            &format!("crash-restart line caused by pg_argus in {what}"),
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
