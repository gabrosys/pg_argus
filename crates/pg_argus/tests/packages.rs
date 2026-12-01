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

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The release version, in the names of the packages.
const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAJORS: [u32; 2] = [18, 19];
const CNPG_IMAGES: [(u32, &str); 2] = [
    (18, "ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie"),
    (19, "ghcr.io/cloudnative-pg/postgresql:19.0-minimal-trixie"),
];

/// The SQL version of the extension (design 11.3): `default_version` of the control file.
fn sql_version() -> String {
    include_str!("../pg_argus.control")
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once('=')?;
            (name.trim() == "default_version").then(|| value.trim().trim_matches('\'').to_owned())
        })
        .expect("default_version in pg_argus.control")
}

/// The package architecture names of this host: (deb, rpm).
fn arch() -> (&'static str, &'static str) {
    match std::env::consts::ARCH {
        "x86_64" => ("amd64", "x86_64"),
        "aarch64" => ("arm64", "aarch64"),
        other => panic!(
            "no package architecture for {other}: the packages are built for x86_64 and aarch64"
        ),
    }
}

const PGDG_APT: &str = r#"
apt-get update -qq
apt-get install -qq -y --no-install-recommends ca-certificates curl >/dev/null
install -d /usr/share/postgresql-common/pgdg /etc/postgresql-common
curl -fsSL --retry 3 --retry-all-errors https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc
echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt trixie-pgdg main" \
    >/etc/apt/sources.list.d/pgdg.list
echo 'create_main_cluster = false' >/etc/postgresql-common/createcluster.conf
apt-get update -qq
"#;

const PGDG_DNF: &str = r"
dnf install -q -y https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-$(uname -m)/pgdg-redhat-repo-latest.noarch.rpm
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
        assert_eq!(step(what, out, "version"), sql_version(), "{what}:\n{out}");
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
        let file = format!("pg-argus-{major}_{VERSION}_{}.deb", arch().0);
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

/// The shared libraries of `pg_argus.so` as `dpkg-shlibdeps` gives them in
/// Debian trixie, then the server.
#[test]
#[ignore = "needs docker, the network and PG_ARGUS_PACKAGES_DIR"]
fn the_deb_depends_on_its_libraries() {
    for major in MAJORS {
        let file = format!("pg-argus-{major}_{VERSION}_{}.deb", arch().0);
        let script = format!(
            r#"apt-get update -qq
apt-get install -qq -y --no-install-recommends dpkg-dev >/dev/null
echo "depends: $(dpkg-deb -f /pkgs/{file} Depends)"
mkdir -p /tmp/x/debian && cd /tmp/x
printf 'Source: pg-argus\n\nPackage: pg-argus-{major}\nArchitecture: %s\n' "$(dpkg --print-architecture)" >debian/control
dpkg-deb -x /pkgs/{file} /tmp/x/root
vars=$(dpkg-shlibdeps -O -e/tmp/x/root/usr/lib/postgresql/{major}/lib/pg_argus.so)
echo "$vars" | sed -n 's/^shlibs:Depends=/shlibs: /p'"#
        );
        let out = install_and_load("debian:trixie-slim", &file, &script);
        let line = |name: &str| {
            out.lines()
                .find_map(|line| line.strip_prefix(&format!("{name}: ")))
                .unwrap_or_else(|| panic!("{file}: no {name} line in:\n{out}"))
                .trim()
                .to_owned()
        };
        let shlibs = line("shlibs");
        assert!(shlibs.contains("libc6"), "{file}:\n{out}");
        assert_eq!(
            line("depends"),
            format!("{shlibs}, postgresql-{major}"),
            "{file}:\n{out}"
        );
    }
}

#[test]
#[ignore = "needs docker, the network and PG_ARGUS_PACKAGES_DIR"]
fn the_rpm_installs_and_loads() {
    let mut outputs = Vec::new();
    for major in MAJORS {
        let file = format!("pg_argus_{major}-{VERSION}.{}.rpm", arch().1);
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
        assert_eq!(
            files,
            [
                "./lib/pg_argus.so",
                "./share/extension/pg_argus--0.2.1--1.0.sql",
                "./share/extension/pg_argus--1.0.sql",
                "./share/extension/pg_argus.control"
            ],
            "{tag}:\n{out}"
        );
        outputs.push((tag, out));
    }
    assert_loads(&outputs, false);
}

/// The lines `key=value` of a build record that `deb.sh` writes next to its deb.
fn build_record(path: &Path) -> HashMap<String, String> {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("no build record {}: {e}", path.display()));
    text.lines()
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn sha256(path: &Path) -> String {
    let out = Command::new("sha256sum")
        .arg(path)
        .output()
        .expect("sha256sum");
    assert!(out.status.success(), "sha256sum {}", path.display());
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()
        .expect("a hash")
        .to_owned()
}

/// `oci.sh` builds its deb against the operand's PostgreSQL version in its
/// own directory: the deb of `deb.sh` is the one its record names, built with
/// no version pinned, and the record of `oci.sh`'s build names the operand's
/// version.
#[test]
#[ignore = "needs docker, the network and PG_ARGUS_PACKAGES_DIR"]
fn oci_keeps_the_deb() {
    for (major, operand) in CNPG_IMAGES {
        let name = format!("pg-argus-{major}_{VERSION}_{}", arch().0);
        let deb = package(&format!("{name}.deb"));
        let release = build_record(&packages_dir().join(format!("{name}.build")));
        assert_eq!(
            release.get("pinned").map(String::as_str),
            Some(""),
            "{release:?}"
        );
        assert_eq!(release.get("sha256"), Some(&sha256(&deb)), "{release:?}");
        let staged = packages_dir().join(format!("stage/oci-deb-{major}/{name}.build"));
        let staged = build_record(&staged);
        let pg_version = docker(&[
            "run",
            "--rm",
            "--entrypoint",
            "dpkg-query",
            operand,
            "-W",
            "-f",
            "${Version}",
            &format!("postgresql-{major}"),
        ]);
        assert_eq!(staged.get("pinned"), Some(&pg_version), "{staged:?}");
        assert_eq!(staged.get("built_against"), Some(&pg_version), "{staged:?}");
    }
}
