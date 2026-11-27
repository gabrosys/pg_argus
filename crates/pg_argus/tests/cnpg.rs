//! pg_argus in a CNPG cluster on kind (design 11.2, 11.4), one major per test binary.
//! `PG_ARGUS_PACKAGES_DIR` is `$CARGO_TARGET_DIR/packages` after `tools/package/oci.sh`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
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
