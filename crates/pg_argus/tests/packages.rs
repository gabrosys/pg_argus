//! The packages of `tools/package` (design 11.1, 11.2), each installed in a
//! clean container. `PG_ARGUS_PACKAGES_DIR` is `$CARGO_TARGET_DIR/packages`
//! after `deb.sh`, `rpm.sh` and `oci.sh` for 18 and 19.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

use std::path::PathBuf;
use std::process::Command;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAJORS: [u32; 2] = [18, 19];
const CNPG_IMAGES: [(u32, &str); 2] = [
    (18, "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"),
    (19, "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"),
];

const PGDG_APT: &str = r#"
apt-get update -qq
apt-get install -qq -y --no-install-recommends ca-certificates curl >/dev/null
install -d /usr/share/postgresql-common/pgdg /etc/postgresql-common
curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc
echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt trixie-pgdg main" \
    >/etc/apt/sources.list.d/pgdg.list
echo 'create_main_cluster = false' >/etc/postgresql-common/createcluster.conf
apt-get update -qq
"#;

const PGDG_DNF: &str = r"
dnf install -q -y https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-x86_64/pgdg-redhat-repo-latest.noarch.rpm
dnf -q -y module disable postgresql
";

/// Starts a server in `/tmp/data` with the extra settings, as `$run` (empty or
/// a command that runs the rest as postgres), and prints one line per step.
const SERVER: &str = r#"
$run "$bin/initdb" -D /tmp/data >/dev/null
printf '%s\n' "shared_preload_libraries = 'pg_argus'" "listen_addresses = ''" \
    "unix_socket_directories = '/tmp'" "$settings" >>/tmp/data/postgresql.conf
$run "$bin/pg_ctl" -D /tmp/data -l /tmp/server.log -w start >/dev/null || { cat /tmp/server.log; exit 1; }
sql() { $run "$bin/psql" -X -At -v ON_ERROR_STOP=1 -h /tmp -d postgres -c "$1" 2>&1 | tr '\n' ' '; }
echo "preload: $(sql 'SHOW shared_preload_libraries')"
echo "create: $(sql 'CREATE EXTENSION pg_argus')"
echo "version: $(sql "SELECT extversion FROM pg_extension WHERE extname = 'pg_argus'")"
echo "status: $(sql 'SELECT count(*) > 0 FROM argus.status()')"
"#;

fn packages_dir() -> PathBuf {
    let dir = std::env::var_os("PG_ARGUS_PACKAGES_DIR").unwrap_or_else(|| {
        panic!("PG_ARGUS_PACKAGES_DIR is not set: run tools/package/{{deb,rpm,oci}}.sh and set it to $CARGO_TARGET_DIR/packages")
    });
    PathBuf::from(dir)
}

fn package(name: &str) -> PathBuf {
    let path = packages_dir().join(name);
    assert!(path.is_file(), "no package {}", path.display());
    path
}

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().expect("docker");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "docker {args:?} failed:\n{text}");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Checks the step lines of `SERVER` for each `(what, output)`: `status` after
/// the other steps of every major, as `argus.status()` is the newest part.
fn assert_loads(outputs: &[(String, String)], status: bool) {
    let step = |what: &str, out: &str, name: &str| {
        out.lines()
            .find_map(|line| line.strip_prefix(&format!("{name}: ")))
            .unwrap_or_else(|| panic!("{what}: no {name} line in:\n{out}"))
            .trim()
            .to_owned()
    };
    for (what, out) in outputs {
        assert_eq!(step(what, out, "preload"), "pg_argus", "{what}:\n{out}");
        assert_eq!(
            step(what, out, "create"),
            "CREATE EXTENSION",
            "{what}:\n{out}"
        );
        assert_eq!(step(what, out, "version"), VERSION, "{what}:\n{out}");
    }
    if status {
        for (what, out) in outputs {
            assert_eq!(step(what, out, "status"), "t", "{what}:\n{out}");
        }
    }
}

fn install_and_load(image: &str, file: &str, script: &str) -> String {
    let path = package(file);
    let mount = format!("{}:/pkgs/{file}:ro", path.display());
    docker(&[
        "run",
        "--rm",
        "-v",
        &mount,
        "--entrypoint",
        "sh",
        image,
        "-euc",
        script,
    ])
}

#[test]
#[ignore = "needs docker, the network and PG_ARGUS_PACKAGES_DIR"]
fn the_deb_installs_and_loads() {
    let mut outputs = Vec::new();
    for major in MAJORS {
        let file = format!("pg-argus-{major}_{VERSION}_amd64.deb");
        let script = format!(
            "{PGDG_APT}
apt-get install -qq -y --no-install-recommends /pkgs/{file} >/dev/null 2>&1
run='runuser -u postgres --' bin=/usr/lib/postgresql/{major}/bin settings=''
{SERVER}"
        );
        let out = install_and_load("debian:trixie-slim", &file, &script);
        outputs.push((file, out));
    }
    assert_loads(&outputs, true);
}

#[test]
#[ignore = "needs docker, the network and PG_ARGUS_PACKAGES_DIR"]
fn the_rpm_installs_and_loads() {
    let mut outputs = Vec::new();
    for major in MAJORS {
        let file = format!("pg_argus_{major}-{VERSION}.x86_64.rpm");
        let script = format!(
            "{PGDG_DNF}
dnf install -q -y /pkgs/{file} >/dev/null
run='runuser -u postgres --' bin=/usr/pgsql-{major}/bin settings=''
{SERVER}"
        );
        let out = install_and_load("rockylinux:9", &file, &script);
        outputs.push((file, out));
    }
    assert_loads(&outputs, true);
}

#[test]
#[ignore = "needs docker and PG_ARGUS_PACKAGES_DIR"]
fn the_oci_image_has_the_layout() {
    let mut outputs = Vec::new();
    for (major, operand) in CNPG_IMAGES {
        let tag = format!("pg_argus:{VERSION}-pg{major}");
        let archive = package(&format!("pg_argus-{VERSION}-pg{major}.tar"));
        docker(&["load", "--quiet", "--input", archive.to_str().unwrap()]);
        // As CNPG mounts an image volume and sets the paths (design 11.2).
        let mount = format!("type=image,source={tag},target=/extensions/pg_argus");
        let script = format!(
            "cd /extensions/pg_argus && find . ! -type d | sort | sed 's/^/file: /'
run='' bin=/usr/lib/postgresql/{major}/bin
settings=\"extension_control_path = '\\$system:/extensions/pg_argus/share'
dynamic_library_path = '\\$libdir:/extensions/pg_argus/lib'\"
{SERVER}"
        );
        let out = docker(&[
            "run",
            "--rm",
            "--mount",
            &mount,
            "--entrypoint",
            "sh",
            operand,
            "-euc",
            &script,
        ]);
        let files: Vec<&str> = out
            .lines()
            .filter_map(|line| line.strip_prefix("file: "))
            .collect();
        let sql = format!("./share/extension/pg_argus--{VERSION}.sql");
        assert_eq!(
            files,
            [
                "./lib/pg_argus.so",
                sql.as_str(),
                "./share/extension/pg_argus.control"
            ],
            "{tag}:\n{out}"
        );
        outputs.push((tag, out));
    }
    assert_loads(&outputs, false);
}
