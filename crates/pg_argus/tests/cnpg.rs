//! pg_argus in a CNPG cluster on kind (design 11.2, tools/cnpg-e2e/README.md),
//! one major per test binary.
//! `PG_ARGUS_PACKAGES_DIR` is `$CARGO_TARGET_DIR/packages` after `tools/package/oci.sh`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    clippy::arithmetic_side_effects,
    clippy::float_cmp,
    reason = "a test reports a failure by panicking"
)]

#[path = "harness/mod.rs"]
mod harness;
#[path = "harness/kube.rs"]
mod kube;

use std::collections::BTreeMap;
use std::process::Command;
use std::time::{Duration, Instant};

use kube::{ClusterSpec, Kind, MAJOR, OPERAND, extension_image};
use otlp_receiver::{Recording as Receiver, Reply};

const COLLECTOR_SEEN: &str = "DO $$ BEGIN
  FOR i IN 1..600 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT FROM pg_stat_activity WHERE usename = 'argus_monitor'
               AND application_name = 'pg_argus' AND datname = 'app') THEN RETURN; END IF;
    PERFORM pg_sleep(0.05);
  END LOOP;
  RAISE EXCEPTION 'no collector session of argus_monitor, pg_argus, app in 30 s';
END $$";

#[test]
#[ignore = "needs kind and docker"]
fn the_extension_image_loads_in_a_cnpg_cluster() {
    let image = extension_image();
    let kind = Kind::create(&format!("argus-load-{MAJOR}"));
    kind.load(&[&image]);
    kind.apply(
        "apiVersion: v1
kind: ConfigMap
metadata: {name: custom-queries}
data: {}
---
apiVersion: v1
kind: Secret
metadata: {name: otlp-auth}
stringData: {headers: 'x-test=load'}
",
    );
    kind.apply(
        &ClusterSpec {
            name: "pg",
            instances: 1,
            operand_image: OPERAND,
            extension_image: &image,
            // Nothing listens: this test needs the exporter process, not the export.
            otlp_endpoint: "http://127.0.0.1:4318",
            parameters: &[
                ("pg_argus.plan_interval", "1s"),
                ("pg_argus.default_interval", "1s"),
            ],
        }
        .yaml(),
    );
    let healthy = kind.wait_healthy("pg", Duration::from_secs(300));
    eprintln!("cluster pg healthy after {healthy:?}");
    let pod = "pg-1";

    let mut failures = Vec::new();
    let mut check = |what: &str, ok: bool, seen: &str| {
        if !ok {
            failures.push(format!("{what}: {seen}"));
        }
    };
    let preload = kind.psql(pod, "app", "SHOW shared_preload_libraries");
    check("shared_preload_libraries", preload == "pg_argus", &preload);
    let path = kind.psql(pod, "app", "SHOW dynamic_library_path");
    check(
        "dynamic_library_path",
        path.split(':').any(|p| p == "/extensions/pg-argus/lib"),
        &path,
    );
    let create = kind.try_psql(pod, "app", "CREATE EXTENSION pg_argus");
    check(
        "CREATE EXTENSION",
        create.status.success(),
        &String::from_utf8_lossy(&create.stderr),
    );
    let pids = kind.try_psql(
        pod,
        "app",
        "SELECT launcher_pid IS NOT NULL AND metrics_exporter_pid IS NOT NULL FROM argus.status()",
    );
    let pids_seen = format!(
        "{}{}",
        String::from_utf8_lossy(&pids.stdout),
        String::from_utf8_lossy(&pids.stderr)
    );
    check("argus.status() PIDs", pids_seen.trim() == "t", &pids_seen);
    // Design 11.4: CNPG revokes CONNECT from PUBLIC; an administrator grants it to pg_argus.role.
    kind.psql(pod, "app", "GRANT CONNECT ON DATABASE app TO argus_monitor");
    let collector = kind.try_psql(pod, "app", COLLECTOR_SEEN);
    let log = kind.log(pod);
    let argus_lines: Vec<&str> = log.lines().filter(|l| l.contains("argus")).collect();
    check(
        "collector session",
        collector.status.success(),
        &format!(
            "{}status: {}\nlog:\n{}",
            String::from_utf8_lossy(&collector.stderr),
            String::from_utf8_lossy(
                &kind
                    .try_psql(pod, "app", "SELECT row_to_json(s) FROM argus.status() s")
                    .stdout
            ),
            argus_lines.join("\n")
        ),
    );
    for bad in [
        "terminating any other active server processes",
        "terminated by signal",
    ] {
        let lines: Vec<&str> = log.lines().filter(|l| l.contains(bad)).collect();
        check("instance log", lines.is_empty(), &lines.join("\n"));
    }

    let memory = Command::new("docker")
        .args([
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}} {{.MemUsage}}",
        ])
        .arg(format!("argus-load-{MAJOR}-control-plane"))
        .output()
        .unwrap();
    eprintln!(
        "kind node memory: {}",
        String::from_utf8_lossy(&memory.stdout)
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

const COLLECTOR: &str = "otel/opentelemetry-collector:0.165.0";

/// The string resource attributes of every resource of the request.
fn resource(received: &otlp_receiver::Received) -> BTreeMap<String, String> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    received
        .request
        .resource_metrics
        .iter()
        .filter_map(|r| r.resource.as_ref())
        .flat_map(|r| &r.attributes)
        .filter_map(|kv| match kv.value.as_ref()?.value.as_ref()? {
            Value::StringValue(s) => Some((kv.key.clone(), s.clone())),
            _ => None,
        })
        .collect()
}

fn wait_for(timeout: Duration, mut done: impl FnMut() -> bool) -> Option<Duration> {
    let start = Instant::now();
    loop {
        if done() {
            return Some(start.elapsed());
        }
        if start.elapsed() > timeout {
            return None;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

const COLLECTOR_YAML: &str = "apiVersion: v1
kind: ConfigMap
metadata: {name: otelcol}
data:
  config.yaml: |
    receivers:
      otlp:
        protocols:
          http: {endpoint: 0.0.0.0:4318}
    exporters:
      otlp_http: {endpoint: @FORWARD@}
    service:
      pipelines:
        metrics: {receivers: [otlp], exporters: [otlp_http]}
      telemetry:
        metrics:
          readers:
            - pull:
                exporter:
                  prometheus: {host: 0.0.0.0, port: 8888}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: otelcol}
spec:
  selector: {matchLabels: {app: otelcol}}
  template:
    metadata: {labels: {app: otelcol}}
    spec:
      containers:
        - name: otelcol
          image: @IMAGE@
          imagePullPolicy: Never
          args: [--config=/conf/config.yaml]
          ports: [{containerPort: 4318}, {containerPort: 8888}]
          volumeMounts: [{name: conf, mountPath: /conf}]
      volumes: [{name: conf, configMap: {name: otelcol}}]
---
apiVersion: v1
kind: Service
metadata: {name: otelcol}
spec:
  selector: {app: otelcol}
  ports:
    - {name: otlp-http, port: 4318}
    - {name: metrics, port: 8888}
";

/// The sum of the samples of `name` (or `name_total`) in a Prometheus exposition.
fn prometheus_sum(text: &str, name: &str) -> Option<f64> {
    let total = format!("{name}_total");
    let mut found = None;
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let metric = line.split(['{', ' ']).next().unwrap_or("");
        if metric == name || metric == total {
            let value: f64 = line.rsplit(' ').next().unwrap().parse().unwrap();
            *found.get_or_insert(0.0) += value;
            eprintln!("collector telemetry: {line}");
        }
    }
    found
}

/// The resource on every major; the env endpoint, the Collector and a ConfigMap
/// change on 18, in the same cluster.
#[test]
#[ignore = "needs kind and docker"]
fn exports_from_cnpg() {
    let image = extension_image();
    let name = format!("argus-export-{MAJOR}");
    let kind = Kind::create(&name);
    if MAJOR == 18 {
        kind.load(&[&image, COLLECTOR]);
    } else {
        kind.load(&[&image]);
    }
    let gateway = kind.gateway();
    let first = Receiver::start_on(gateway, |_, _| Reply::Status(200)).unwrap();
    let second = Receiver::start_on(gateway, |_, _| Reply::Status(200)).unwrap();
    kind.apply(
        "apiVersion: v1
kind: ConfigMap
metadata: {name: custom-queries}
data: {}
---
apiVersion: v1
kind: Secret
metadata: {name: otlp-auth}
stringData: {headers: 'x-test=export'}
",
    );
    let first_url = first.base_url();
    let cluster = ClusterSpec {
        name: "pg",
        instances: 1,
        operand_image: OPERAND,
        extension_image: &image,
        otlp_endpoint: &first_url,
        parameters: &[
            ("pg_argus.plan_interval", "1s"),
            ("pg_argus.default_interval", "1s"),
            ("pg_argus.export_interval", "1s"),
        ],
    }
    .yaml()
    // CNPG's own export variable, which pg_argus must ignore.
    .replace(
        "  env:\n",
        &format!(
            "  env:\n    - name: OTEL_EXPORTER_OTLP_ENDPOINT\n      value: {}\n",
            second.base_url()
        ),
    );
    kind.apply(&cluster);
    let healthy = kind.wait_healthy("pg", Duration::from_secs(300));
    eprintln!("cluster pg healthy after {healthy:?}");
    let pod = "pg-1";
    kind.psql(pod, "app", "GRANT CONNECT ON DATABASE app TO argus_monitor");
    let collector = kind.try_psql(pod, "app", COLLECTOR_SEEN);
    assert!(
        collector.status.success(),
        "{}",
        String::from_utf8_lossy(&collector.stderr)
    );

    let mut failures = Vec::new();
    let mut check = |what: &str, ok: bool, seen: &str| {
        if !ok {
            failures.push(format!("{what}: {seen}"));
        }
    };

    // The resource of the export.
    let before = first.count();
    let arrived = wait_for(harness::bound(Duration::from_secs(3)), || {
        first.count() > before
    });
    check(
        "a request after the start",
        arrived.is_some(),
        &format!("{} requests before, {} after", before, first.count()),
    );
    let uid = kind.jsonpath("pod", pod, "{.metadata.uid}");
    let node = kind.jsonpath("pod", pod, "{.spec.nodeName}");
    let expected: BTreeMap<&str, String> = [
        ("service.name", "pg".to_owned()),
        ("service.namespace", "default".to_owned()),
        ("service.instance.id", format!("default.{pod}.postgres")),
        ("k8s.namespace.name", "default".to_owned()),
        ("k8s.pod.name", pod.to_owned()),
        ("k8s.pod.uid", uid),
        ("k8s.node.name", node),
        ("k8s.container.name", "postgres".to_owned()),
        ("db.system.name", "postgresql".to_owned()),
    ]
    .into();
    match first.received().last() {
        None => check("resource", false, "no request"),
        Some(last) => {
            let got = resource(last);
            eprintln!("resource: {got:?}");
            for (key, value) in &expected {
                check(
                    &format!("resource {key}"),
                    got.get(*key) == Some(value),
                    &format!("{:?}, expected {value:?}", got.get(*key)),
                );
            }
        }
    }

    // The env endpoint is ignored: the second has been the env endpoint since
    // the pod started; the first receives more.
    let before = first.count();
    let more = wait_for(harness::LIMIT, || first.count() > before);
    check(
        "the first receives",
        more.is_some(),
        &format!("{before} then {}", first.count()),
    );
    // CNPG's instance manager exports its own logs to the variable's endpoint.
    let others = second.others();
    eprintln!("the env endpoint got, besides metrics: {others:?}");
    check(
        "the env endpoint receives no metrics",
        second.count() == 0,
        &format!("{} requests", second.count()),
    );
    check(
        "the env endpoint receives nothing from pg_argus",
        !others
            .iter()
            .any(|(_, agent)| agent.starts_with("pg_argus/")),
        &format!("{others:?}"),
    );

    if MAJOR == 18 {
        // A ConfigMap change reaches the plan.
        let probe = "cnpg_configmap_probe_value";
        let seen_before = first
            .received()
            .iter()
            .any(|r| !r.numbers(probe).is_empty());
        check("control: no probe before", !seen_before, "seen");
        let mark = first.count();
        kind.kubectl(&[
            "patch",
            "configmap",
            "custom-queries",
            "--type",
            "merge",
            "-p",
            r#"{"data":{"probe.metrics.yaml":"configmap_probe:\n  query: SELECT 1 AS value\n  metrics:\n    - value:\n        usage: GAUGE\n        description: ConfigMap probe\n"}}"#,
        ]);
        let arrived = wait_for(harness::LIMIT, || {
            first
                .received()
                .iter()
                .any(|r| r.number > mark && !r.numbers(probe).is_empty())
        });
        eprintln!("probe after {arrived:?}");
        check("the new key's metric", arrived.is_some(), "not arrived");

        // An OpenTelemetry Collector accepts the export.
        // The Collector forwards what it accepts, pg_argus's self-metrics included.
        let forwarded = Receiver::start_on(gateway, |_, _| Reply::Status(200)).unwrap();
        kind.apply(
            &COLLECTOR_YAML
                .replace("@IMAGE@", COLLECTOR)
                .replace("@FORWARD@", &forwarded.base_url()),
        );
        let timeout = format!("--timeout={}s", harness::LIMIT.as_secs());
        kind.kubectl(&["rollout", "status", "deployment/otelcol", &timeout]);
        let ip = kind.jsonpath("service", "otelcol", "{.spec.clusterIP}");
        let endpoint = format!("http://{ip}:4318");
        kind.kubectl(&[
            "patch",
            "cluster",
            "pg",
            "--type",
            "merge",
            "-p",
            &format!(
                r#"{{"spec":{{"postgresql":{{"parameters":{{"pg_argus.otlp_endpoint":"{endpoint}"}}}}}}}}"#
            ),
        ]);
        let reloaded = wait_for(harness::LIMIT, || {
            String::from_utf8_lossy(
                &kind
                    .try_psql(pod, "app", "SHOW pg_argus.otlp_endpoint")
                    .stdout,
            )
            .trim()
                == endpoint
        });
        check("endpoint reloaded", reloaded.is_some(), "not reloaded");
        let mut telemetry = String::new();
        let accepting = |telemetry: &str| {
            prometheus_sum(telemetry, "otelcol_receiver_accepted_metric_points")
                .is_some_and(|v| v > 0.0)
        };
        wait_for(harness::LIMIT, || {
            telemetry = kind.kubectl(&[
                "get",
                "--raw",
                "/api/v1/namespaces/default/services/otelcol:8888/proxy/metrics",
            ]);
            accepting(&telemetry)
        });
        let accepted = prometheus_sum(&telemetry, "otelcol_receiver_accepted_metric_points");
        let refused = prometheus_sum(&telemetry, "otelcol_receiver_refused_metric_points");
        check(
            "accepted > 0",
            accepted.is_some_and(|v| v > 0.0),
            &format!("{accepted:?}"),
        );
        check("refused = 0", refused == Some(0.0), &format!("{refused:?}"));
        // pg_argus's own count of failed exports, since its start.
        let last = |name: &str| -> Vec<(Vec<(String, String)>, f64)> {
            forwarded
                .received()
                .iter()
                .rev()
                .map(|r| r.numbers(name))
                .find(|points| !points.is_empty())
                .unwrap_or_default()
        };
        wait_for(harness::LIMIT, || {
            !last("argus_self_exports_total").is_empty()
        });
        let exports = last("argus_self_exports_total");
        eprintln!("argus_self_exports_total: {exports:?}");
        check(
            "pg_argus counts ok exports",
            exports
                .iter()
                .any(|(a, v)| a.contains(&("outcome".into(), "ok".into())) && *v > 0.0),
            &format!("{exports:?}"),
        );
        let failed: Vec<_> = exports
            .iter()
            .filter(|(a, v)| {
                *v != 0.0
                    && a.iter()
                        .any(|(k, o)| k == "outcome" && (o == "error" || o == "partial"))
            })
            .collect();
        check(
            "pg_argus's failed exports = 0",
            failed.is_empty(),
            &format!("{failed:?}"),
        );
        let dropped = last("argus_self_export_dropped_points_total");
        check(
            "pg_argus's dropped points = 0",
            dropped.iter().all(|(_, v)| *v == 0.0),
            &format!("{dropped:?}"),
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
