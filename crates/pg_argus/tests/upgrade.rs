//! The SQL version of the extension (design 11.3): the install script of each
//! released version is kept in `tests/sql`, and every one of them updates to the
//! current version. The tests need `cargo pgrx package` output in
//! `PG_ARGUS_PACKAGE`; CI runs them.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use std::fs;
use std::path::{Path, PathBuf};

use harness::{Options, Server, new_directory, package};

/// The extension directory of the package.
fn package_extension() -> PathBuf {
    package().1.join("extension")
}

/// The `default_version` of a control file.
fn default_version(control: &Path) -> String {
    let text = fs::read_to_string(control)
        .unwrap_or_else(|error| panic!("{}: {error}", control.display()));
    text.lines()
        .find_map(|line| {
            let (name, value) = line.split_once('=')?;
            (name.trim() == "default_version").then(|| value.trim().trim_matches('\'').to_owned())
        })
        .unwrap_or_else(|| panic!("{}: no default_version", control.display()))
}

fn snapshots() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql")
}

/// The versions of the snapshots in `tests/sql`, sorted.
fn snapshot_versions() -> Vec<String> {
    let mut versions: Vec<String> = fs::read_dir(snapshots())
        .expect("read tests/sql")
        .map(|entry| entry.expect("an entry of tests/sql").file_name())
        .filter_map(|name| {
            let version = name
                .to_str()?
                .strip_prefix("pg_argus--")?
                .strip_suffix(".sql")?;
            (!version.contains("--")).then(|| version.to_owned())
        })
        .collect();
    versions.sort();
    versions
}

/// The statements of a script without comments, with each run of whitespace made
/// one space, sorted: pgrx does not keep the order of the items. A quoted literal
/// keeps its `--`, `/*` and `;`.
fn statements(sql: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if quoted {
            quoted = c != '\'';
            current.push(c);
            continue;
        }
        match c {
            '\'' => {
                quoted = true;
                current.push(c);
            }
            '-' if chars.peek() == Some(&'-') => {
                while chars.next_if(|&next| next != '\n').is_some() {}
                current.push(' ');
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut last = ' ';
                for next in chars.by_ref() {
                    if last == '*' && next == '/' {
                        break;
                    }
                    last = next;
                }
                current.push(' ');
            }
            ';' => found.push(std::mem::take(&mut current)),
            _ => current.push(c),
        }
    }
    found.push(current);
    let mut found: Vec<String> = found
        .iter()
        .map(|statement| statement.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|statement| !statement.is_empty())
        .collect();
    found.sort();
    found
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn the_schema_matches_its_version() {
    let extension = package_extension();
    let version = default_version(&extension.join("pg_argus.control"));
    let script = extension.join(format!("pg_argus--{version}.sql"));
    let installed =
        fs::read_to_string(&script).unwrap_or_else(|error| panic!("{}: {error}", script.display()));
    let snapshot = snapshots().join(format!("pg_argus--{version}.sql"));
    let advice = format!(
        "the install script of the package is not {}: when the SQL objects change, \
         add a new SQL version as default_version of pg_argus.control, its install \
         script as tests/sql/pg_argus--<new>.sql and sql/pg_argus--{version}--<new>.sql",
        snapshot.display()
    );
    let kept = fs::read_to_string(&snapshot).unwrap_or_else(|error| panic!("{advice}: {error}"));
    assert_eq!(statements(&installed), statements(&kept), "{advice}");
}

/// The members of the extension and the definitions of its functions, in `database`.
fn objects(server: &Server, database: &str) -> (String, String) {
    let member = "FROM pg_depend
        WHERE refclassid = 'pg_extension'::regclass AND deptype = 'e'
        AND refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pg_argus')";
    let members = server.psql_in(
        database,
        &format!("SELECT pg_describe_object(classid, objid, objsubid) {member} ORDER BY 1"),
    );
    let functions = server.psql_in(
        database,
        &format!(
            "SELECT pg_get_functiondef(objid) {member}
            AND classid = 'pg_proc'::regclass ORDER BY 1"
        ),
    );
    (members.unwrap(), functions.unwrap())
}

#[test]
#[ignore = "needs PG_ARGUS_PACKAGE"]
fn every_version_updates_to_the_current() {
    // The control file, install script and update scripts of the package, and an
    // install script for each earlier version.
    let base = new_directory();
    let extension = base.join("extension");
    fs::create_dir(&extension).expect("create a directory");
    for version in snapshot_versions() {
        let name = format!("pg_argus--{version}.sql");
        fs::copy(snapshots().join(&name), extension.join(&name)).expect("copy a snapshot");
    }
    for entry in fs::read_dir(package_extension()).expect("read the package") {
        let path = entry.expect("an entry of the package").path();
        fs::copy(
            &path,
            extension.join(path.file_name().expect("a file name")),
        )
        .expect("copy a file of the package");
    }
    let current = default_version(&extension.join("pg_argus.control"));
    // The harness writes its own extension_control_path first: the later line wins.
    let server = Server::start(&Options {
        package: true,
        ..Options::conf(&[&format!(
            "extension_control_path = '{}:$system'",
            base.display()
        )])
    });

    assert_eq!(
        server.psql("CREATE DATABASE fresh"),
        Ok("CREATE DATABASE".to_owned())
    );
    assert_eq!(
        server.psql_in("fresh", "CREATE EXTENSION pg_argus"),
        Ok("CREATE EXTENSION".to_owned())
    );
    let expected = objects(&server, "fresh");
    assert!(
        expected.0.contains("function argus.status()"),
        "{expected:?}"
    );

    let mut updated = Vec::new();
    for (index, version) in snapshot_versions().into_iter().enumerate() {
        if version == current {
            continue;
        }
        let database = format!("from_{index}");
        assert_eq!(
            server.psql(&format!("CREATE DATABASE {database}")),
            Ok("CREATE DATABASE".to_owned())
        );
        let update = server.psql_in(
            &database,
            &format!(
                "CREATE EXTENSION pg_argus VERSION '{version}';
                ALTER EXTENSION pg_argus UPDATE;
                SELECT extversion FROM pg_extension WHERE extname = 'pg_argus'"
            ),
        );
        assert_eq!(
            update.as_deref().map(|out| out.lines().last()),
            Ok(Some(current.as_str())),
            "from {version}: {update:?}"
        );
        assert_eq!(objects(&server, &database), expected, "from {version}");
        updated.push(version);
    }
    assert!(!updated.is_empty(), "no earlier version in tests/sql");
}
