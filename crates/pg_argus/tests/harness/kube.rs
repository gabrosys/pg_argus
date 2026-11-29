//! A kind cluster with the CNPG operator, driven through `tools/cnpg-e2e/kind.sh`
//! and kubectl. Every kubectl call names the context: other kind clusters may run.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "each test binary uses some of these helpers, and a test reports a failure by panicking"
)]

use std::io::Write as _;
use std::net::IpAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const MAJOR: u32 = if cfg!(feature = "pg19") { 19 } else { 18 };
pub const OPERAND: &str = if cfg!(feature = "pg19") {
    "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"
} else {
    "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"
};
/// How long an apply is tried again: the operator's rollout can end before its
/// webhook answers, and etcd can time out, on a loaded host.
const APPLY_TIMEOUT: Duration = Duration::from_secs(180);
/// `kind delete` can fail under load ("did not receive an exit event").
const DELETE_ATTEMPTS: u32 = 3;

/// The extension image, loaded from its archive so that the tag is the one built.
/// `PG_ARGUS_PACKAGES_DIR` is `$CARGO_TARGET_DIR/packages` after `tools/package/oci.sh`.
pub fn extension_image() -> String {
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

fn tools() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tools/cnpg-e2e")
}

fn kubectl_bin() -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME");
    let local = PathBuf::from(home).join(".local/bin/kubectl");
    if local.exists() {
        local
    } else {
        PathBuf::from("kubectl")
    }
}

fn checked(what: &str, output: &Output) -> String {
    assert!(
        output.status.success(),
        "{what}: {}\n{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone()).unwrap()
}

/// The values of the placeholders of `cluster.yaml.tmpl`.
pub struct ClusterSpec<'a> {
    pub name: &'a str,
    pub instances: u32,
    pub operand_image: &'a str,
    pub extension_image: &'a str,
    pub otlp_endpoint: &'a str,
    /// Extra `spec.postgresql.parameters` entries.
    pub parameters: &'a [(&'a str, &'a str)],
}

impl ClusterSpec<'_> {
    pub fn yaml(&self) -> String {
        let template = std::fs::read_to_string(tools().join("cluster.yaml.tmpl")).unwrap();
        let parameters: String = self
            .parameters
            .iter()
            .map(|(k, v)| format!("      {k}: \"{v}\"\n"))
            .collect();
        template
            .replace("@NAME@", self.name)
            .replace("@INSTANCES@", &self.instances.to_string())
            .replace("@OPERAND_IMAGE@", self.operand_image)
            .replace("@EXTENSION_IMAGE@", self.extension_image)
            .replace("@OTLP_ENDPOINT@", self.otlp_endpoint)
            .replace("@PARAMETERS@\n", &parameters)
    }
}

/// Deleted on drop, also when the test fails.
pub struct Kind {
    pub name: String,
    context: String,
}

impl Kind {
    /// The cluster with the operator running.
    pub fn create(name: &str) -> Kind {
        let kind = Kind {
            name: name.to_owned(),
            context: format!("kind-{name}"),
        };
        kind.script(&["delete", name]);
        kind.script(&["create", name]);
        kind
    }

    fn script(&self, args: &[&str]) {
        let output = Command::new(tools().join("kind.sh"))
            .args(args)
            .stderr(Stdio::inherit())
            .output()
            .unwrap();
        checked(&format!("kind.sh {args:?}"), &output);
    }

    /// Local docker images into the node's containerd, for `pullPolicy: Never`.
    pub fn load(&self, images: &[&str]) {
        let mut args = vec!["load", self.name.as_str()];
        args.extend_from_slice(images);
        self.script(&args);
    }

    pub fn try_kubectl(&self, args: &[&str]) -> Output {
        Command::new(kubectl_bin())
            .arg("--context")
            .arg(&self.context)
            .args(args)
            .output()
            .unwrap()
    }

    pub fn kubectl(&self, args: &[&str]) -> String {
        checked(&format!("kubectl {args:?}"), &self.try_kubectl(args))
    }

    /// The IPv4 gateway of the kind network: the host as the pods reach it. The
    /// network exists once a cluster does.
    pub fn gateway(&self) -> IpAddr {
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
        checked("docker network inspect kind", &output)
            .split_whitespace()
            .filter_map(|ip| ip.parse::<IpAddr>().ok())
            .find(IpAddr::is_ipv4)
            .expect("an IPv4 gateway on the kind network")
    }

    fn try_apply(&self, yaml: &str) -> Output {
        let mut child = Command::new(kubectl_bin())
            .args(["--context", &self.context, "apply", "-f", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(yaml.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    }

    /// Tried again every 5 s for `APPLY_TIMEOUT`.
    pub fn apply(&self, yaml: &str) {
        let start = Instant::now();
        loop {
            let output = self.try_apply(yaml);
            if output.status.success() || start.elapsed() > APPLY_TIMEOUT {
                checked(&format!("kubectl apply of\n{yaml}"), &output);
                return;
            }
            sleep(Duration::from_secs(5));
        }
    }

    pub fn jsonpath(&self, kind: &str, name: &str, path: &str) -> String {
        self.kubectl(&["get", kind, name, "-o", &format!("jsonpath={path}")])
    }

    /// The time it took; panics after `timeout` with the cluster's status.
    pub fn wait_healthy(&self, cluster: &str, timeout: Duration) -> Duration {
        let start = Instant::now();
        loop {
            let phase =
                self.try_kubectl(&["get", "cluster", cluster, "-o", "jsonpath={.status.phase}"]);
            if String::from_utf8_lossy(&phase.stdout) == "Cluster in healthy state" {
                return start.elapsed();
            }
            if start.elapsed() > timeout {
                let status = self.try_kubectl(&["get", "cluster", cluster, "-o", "yaml"]);
                let pods = self.try_kubectl(&["get", "pods", "-o", "wide"]);
                panic!(
                    "cluster {cluster} not healthy within {timeout:?}:\n{}\n{}",
                    String::from_utf8_lossy(&status.stdout),
                    String::from_utf8_lossy(&pods.stdout)
                );
            }
            sleep(Duration::from_secs(2));
        }
    }

    pub fn try_psql(&self, pod: &str, database: &str, sql: &str) -> Output {
        self.try_kubectl(&[
            "exec",
            pod,
            "-c",
            "postgres",
            "--",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            database,
            "-c",
            sql,
        ])
    }

    /// Runs as the `postgres` superuser over the pod's local socket.
    pub fn psql(&self, pod: &str, database: &str, sql: &str) -> String {
        let output = self.try_psql(pod, database, sql);
        checked(&format!("psql in {pod}: {sql}"), &output)
            .trim_end()
            .to_owned()
    }

    /// The instance manager's log, PostgreSQL's log included (JSON lines), with
    /// the log of the container before it, if any: on a crash the instance manager
    /// exits and the kubelet starts a new container.
    pub fn log(&self, pod: &str) -> String {
        let previous = self.try_kubectl(&["logs", pod, "-c", "postgres", "--previous"]);
        let mut log = if previous.status.success() {
            String::from_utf8(previous.stdout).unwrap()
        } else {
            String::new()
        };
        log.push_str(&self.kubectl(&["logs", pod, "-c", "postgres"]));
        log
    }

    /// `log` as a stream on standard output, which ends with the container.
    pub fn follow_log(&self, pod: &str) -> Child {
        Command::new(kubectl_bin())
            .args([
                "--context",
                &self.context,
                "logs",
                "--follow",
                pod,
                "-c",
                "postgres",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    pub fn current_primary(&self, cluster: &str) -> String {
        self.jsonpath("cluster", cluster, "{.status.currentPrimary}")
    }

    pub fn delete_pod(&self, pod: &str, grace_seconds: u32) {
        self.kubectl(&[
            "delete",
            "pod",
            pod,
            &format!("--grace-period={grace_seconds}"),
            "--wait=false",
        ]);
    }
}

impl Drop for Kind {
    fn drop(&mut self) {
        for attempt in 1..=DELETE_ATTEMPTS {
            let status = Command::new(tools().join("kind.sh"))
                .args(["delete", &self.name])
                .status();
            if matches!(status, Ok(s) if s.success()) {
                return;
            }
            eprintln!(
                "kind.sh delete {} failed, attempt {attempt} of {DELETE_ATTEMPTS}: {status:?}",
                self.name
            );
            if attempt < DELETE_ATTEMPTS {
                sleep(Duration::from_secs(5));
            }
        }
    }
}
