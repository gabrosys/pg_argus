//! pg_argus in a CNPG cluster on kind (design 11.2, 11.4), one major per test binary.
//! `PG_ARGUS_PACKAGES_DIR` is `$CARGO_TARGET_DIR/packages` after `tools/package/oci.sh`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

#[path = "harness/kube.rs"]
mod kube;

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use kube::{ClusterSpec, Kind};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAJOR: u32 = if cfg!(feature = "pg19") { 19 } else { 18 };
const OPERAND: &str = if cfg!(feature = "pg19") {
    "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"
} else {
    "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"
};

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
    let kind = Kind::create(&format!("argus-t1-{MAJOR}"));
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
stringData: {headers: 'x-test=t1'}
",
    );
    kind.apply(
        &ClusterSpec {
            name: "pg",
            instances: 1,
            operand_image: OPERAND,
            extension_image: &image,
            // Nothing listens: T1 needs the exporter process, not the export.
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
    // T1.1
    let preload = kind.psql(pod, "app", "SHOW shared_preload_libraries");
    check(
        "T1.1 shared_preload_libraries",
        preload == "pg_argus",
        &preload,
    );
    let path = kind.psql(pod, "app", "SHOW dynamic_library_path");
    check(
        "T1.1 dynamic_library_path",
        path.split(':').any(|p| p == "/extensions/pg-argus/lib"),
        &path,
    );
    let create = kind.try_psql(pod, "app", "CREATE EXTENSION pg_argus");
    check(
        "T1.1 CREATE EXTENSION",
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
    check(
        "T1.1 argus.status() PIDs",
        pids_seen.trim() == "t",
        &pids_seen,
    );
    // T1.2
    // Design 11.4: CNPG revokes CONNECT from PUBLIC; an administrator grants it to pg_argus.role.
    kind.psql(pod, "app", "GRANT CONNECT ON DATABASE app TO argus_monitor");
    let collector = kind.try_psql(pod, "app", COLLECTOR_SEEN);
    let log = kind.log(pod);
    let argus_lines: Vec<&str> = log.lines().filter(|l| l.contains("argus")).collect();
    check(
        "T1.2 collector session",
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
        check("T1.2 instance log", lines.is_empty(), &lines.join("\n"));
    }

    let memory = Command::new("docker")
        .args([
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}} {{.MemUsage}}",
        ])
        .arg(format!("argus-t1-{MAJOR}-control-plane"))
        .output()
        .unwrap();
    eprintln!(
        "kind node memory: {}",
        String::from_utf8_lossy(&memory.stdout)
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[path = "harness/receiver.rs"]
mod receiver;

use std::collections::BTreeMap;
use std::time::Instant;

use receiver::{Receiver, Reply};

const COLLECTOR: &str = "otel/opentelemetry-collector:0.165.0";

/// The IPv4 gateway of the kind network: the host as the pods reach it.
fn kind_gateway() -> std::net::IpAddr {
    let output = Command::new("docker")
        .args([
            "network",
            "inspect",
            "kind",
            "-f",
            "{{range .IPAM.Config}}{{.Gateway}} {{end}}",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "docker network inspect kind");
    String::from_utf8(output.stdout)
        .unwrap()
        .split_whitespace()
        .find_map(|g| g.parse::<std::net::Ipv4Addr>().ok())
        .expect("an IPv4 gateway on the kind network")
        .into()
}

fn base_url(receiver: &Receiver) -> String {
    receiver.url().trim_end_matches("/v1/metrics").to_owned()
}

/// The string resource attributes of every resource of the request.
fn resource(received: &receiver::Received) -> BTreeMap<String, String> {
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

/// The operator's rollout can end before its webhook answers, and etcd can time
/// out, on a loaded host.
fn apply_retrying(kind: &Kind, what: &str, yaml: &str) {
    let file = std::env::temp_dir().join(format!("argus-t2-{MAJOR}-{what}.yaml"));
    std::fs::write(&file, yaml).unwrap();
    let mut refused = String::new();
    let applied = wait_for(Duration::from_secs(180), || {
        let output = kind.try_kubectl(&["apply", "-f", file.to_str().unwrap()]);
        refused = String::from_utf8_lossy(&output.stderr).into_owned();
        output.status.success()
    });
    std::fs::remove_file(&file).unwrap();
    assert!(applied.is_some(), "kubectl apply of the {what}: {refused}");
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
      debug: {}
    service:
      pipelines:
        metrics: {receivers: [otlp], exporters: [debug]}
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

/// Phase 5 T2: T2.1 on every major; T2.2 to T2.4 on 18, in the same cluster.
#[test]
#[ignore = "needs kind and docker"]
fn exports_from_cnpg() {
    let image = extension_image();
    let name = format!("argus-t2-{MAJOR}");
    let kind = Kind::create(&name);
    if MAJOR == 18 {
        kind.load(&[&image, COLLECTOR]);
    } else {
        kind.load(&[&image]);
    }
    let gateway = kind_gateway();
    let first = Receiver::start_on(gateway, |_, _| Reply::Status(200));
    let second = Receiver::start_on(gateway, |_, _| Reply::Status(200));
    kind.apply(
        "apiVersion: v1
kind: ConfigMap
metadata: {name: custom-queries}
data: {}
---
apiVersion: v1
kind: Secret
metadata: {name: otlp-auth}
stringData: {headers: 'x-test=t2'}
",
    );
    let first_url = base_url(&first);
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
    // T2.2: CNPG's own export variable, which pg_argus must ignore.
    .replace(
        "  env:\n",
        &format!(
            "  env:\n    - name: OTEL_EXPORTER_OTLP_ENDPOINT\n      value: {}\n",
            base_url(&second)
        ),
    );
    apply_retrying(&kind, "cluster", &cluster);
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

    // T2.1 a_cnpg_instance_exports_with_its_resource
    let before = first.count();
    let arrived = wait_for(Duration::from_secs(3), || first.count() > before);
    check(
        "T2.1 a request within 3 export intervals",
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
        None => check("T2.1 resource", false, "no request"),
        Some(last) => {
            let got = resource(last);
            eprintln!("T2.1 resource: {got:?}");
            for (key, value) in &expected {
                check(
                    &format!("T2.1 resource {key}"),
                    got.get(*key) == Some(value),
                    &format!("{:?}, expected {value:?}", got.get(*key)),
                );
            }
        }
    }

    // T2.2 cnpg_env_endpoints_are_ignored: the second has been the env endpoint since
    // the pod started; 3 more export intervals with the first receiving.
    let before = first.count();
    std::thread::sleep(Duration::from_secs(3));
    check(
        "T2.2 the first receives",
        first.count() > before,
        &format!("{before} then {}", first.count()),
    );
    // CNPG's instance manager exports its own logs to the variable's endpoint.
    let others = second.others();
    eprintln!("T2.2 the env endpoint got, besides metrics: {others:?}");
    check(
        "T2.2 the env endpoint receives no metrics",
        second.count() == 0,
        &format!("{} requests", second.count()),
    );
    check(
        "T2.2 the env endpoint receives nothing from pg_argus",
        !others
            .iter()
            .any(|(_, agent)| agent.starts_with("pg_argus/")),
        &format!("{others:?}"),
    );

    if MAJOR == 18 {
        // T2.4 a_configmap_change_reaches_the_plan
        let probe = "cnpg_t2_probe_value";
        let seen_before = first
            .received()
            .iter()
            .any(|r| !r.numbers(probe).is_empty());
        check("T2.4 control: no probe before", !seen_before, "seen");
        let mark = first.count();
        kind.kubectl(&[
            "patch",
            "configmap",
            "custom-queries",
            "--type",
            "merge",
            "-p",
            r#"{"data":{"t2.metrics.yaml":"t2_probe:\n  query: SELECT 1 AS value\n  metrics:\n    - value:\n        usage: GAUGE\n        description: T2.4 probe\n"}}"#,
        ]);
        let arrived = wait_for(Duration::from_secs(150), || {
            first
                .received()
                .iter()
                .any(|r| r.number > mark && !r.numbers(probe).is_empty())
        });
        eprintln!("T2.4 probe after {arrived:?}");
        check(
            "T2.4 the new key's metric within 150 s",
            arrived.is_some(),
            "not arrived",
        );

        // T2.3 an_opentelemetry_collector_accepts_the_export
        apply_retrying(
            &kind,
            "collector",
            &COLLECTOR_YAML.replace("@IMAGE@", COLLECTOR),
        );
        kind.kubectl(&["rollout", "status", "deployment/otelcol", "--timeout=120s"]);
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
        let reloaded = wait_for(Duration::from_secs(60), || {
            String::from_utf8_lossy(
                &kind
                    .try_psql(pod, "app", "SHOW pg_argus.otlp_endpoint")
                    .stdout,
            )
            .trim()
                == endpoint
        });
        check("T2.3 endpoint reloaded", reloaded.is_some(), "not in 60 s");
        std::thread::sleep(Duration::from_secs(3));
        let telemetry = kind.kubectl(&[
            "get",
            "--raw",
            "/api/v1/namespaces/default/services/otelcol:8888/proxy/metrics",
        ]);
        let accepted = prometheus_sum(&telemetry, "otelcol_receiver_accepted_metric_points");
        let refused = prometheus_sum(&telemetry, "otelcol_receiver_refused_metric_points");
        check(
            "T2.3 accepted > 0",
            accepted.is_some_and(|v| v > 0.0),
            &format!("{accepted:?}"),
        );
        check(
            "T2.3 refused = 0",
            refused == Some(0.0),
            &format!("{refused:?}"),
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
