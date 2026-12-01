//! The SQL version of the extension (design 11.3): the install script of each
//! released SQL version is kept in `tests/sql`, and every earlier one updates to
//! the current version. The tests need `cargo pgrx package` output in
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

/// The statements of a script without comments, sorted: pgrx does not keep the
/// order of the items. Outside quotes each run of whitespace is one space; a
/// quoted literal, identifier or dollar-quoted body is kept as it is.
fn statements(sql: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut current = String::new();
    let mut gap = false;
    let mut rest = sql;
    while let Some(c) = rest.chars().next() {
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map_or("", |(_, next)| next);
            gap = true;
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = after.split_once("*/").map_or("", |(_, next)| next);
            gap = true;
        } else if c.is_whitespace() {
            rest = rest.trim_start();
            gap = true;
        } else if let Some(after) = rest.strip_prefix(';') {
            found.push(std::mem::take(&mut current));
            gap = false;
            rest = after;
        } else {
            let (text, after) = quoted(rest)
                .or_else(|| rest.split_at_checked(c.len_utf8()))
                .unwrap_or((rest, ""));
            if gap && !current.is_empty() {
                current.push(' ');
            }
            gap = false;
            current.push_str(text);
            rest = after;
        }
    }
    found.push(current);
    found.retain(|statement| !statement.is_empty());
    found.sort();
    found
}

/// A quoted literal (`'...'`, `E'...'`), identifier (`"..."`) or dollar-quoted
/// body (`$tag$...$tag$`) at the start of `sql`, and what follows it.
fn quoted(sql: &str) -> Option<(&str, &str)> {
    let close = |open: &str, escapes: bool| -> Option<usize> {
        let quote = open.chars().last()?;
        let body = sql.strip_prefix(open)?;
        let mut escaped = false;
        let (at, _) = body.char_indices().find(|&(_, c)| {
            let end = c == quote && !escaped;
            escaped = escapes && c == '\\' && !escaped;
            end
        })?;
        open.len().checked_add(at)?.checked_add(quote.len_utf8())
    };
    let end = if sql.starts_with('\'') {
        close("'", false)?
    } else if sql.starts_with("E'") || sql.starts_with("e'") {
        close(&sql.chars().take(2).collect::<String>(), true)?
    } else if sql.starts_with('"') {
        close("\"", false)?
    } else {
        let (tag, _) = sql.strip_prefix('$')?.split_once('$')?;
        let plain = tag.chars().all(|c| c.is_alphanumeric() || c == '_');
        if !plain || tag.starts_with(|c: char| c.is_ascii_digit()) {
            return None;
        }
        let delimiter = format!("${tag}$");
        let body = sql.strip_prefix(delimiter.as_str())?;
        let at = body.find(delimiter.as_str())?;
        delimiter.len().checked_mul(2)?.checked_add(at)?
    };
    sql.split_at_checked(end)
}

/// Quoted text keeps its spaces, `;` and comment markers, and a dollar-quoted
/// body is compared as written.
#[test]
fn statements_keep_quoted_text() {
    let pgrx = "/* <begin connected objects> */\n-- crates/x.rs:32\nCREATE  FUNCTION \"status\"()\n\tRETURNS int /* i32 */\nAS 'MODULE_PATHNAME', 'status_wrapper';\n/* </end connected objects> */\nLOAD 'MODULE_PATHNAME';\n";
    assert_eq!(
        statements(pgrx),
        [
            "CREATE FUNCTION \"status\"() RETURNS int AS 'MODULE_PATHNAME', 'status_wrapper'",
            "LOAD 'MODULE_PATHNAME'"
        ]
    );
    // Whitespace, `;` and comment markers inside quotes are kept.
    assert_ne!(statements("SELECT 'a  b'"), statements("SELECT 'a b'"));
    assert_eq!(statements("SELECT 'a;--b/*c'"), ["SELECT 'a;--b/*c'"]);
    assert_eq!(statements("SELECT 'it''s'"), ["SELECT 'it''s'"]);
    assert_eq!(statements(r"SELECT E'a\'b;c'"), [r"SELECT E'a\'b;c'"]);
    assert_eq!(statements("SELECT \"a;b\""), ["SELECT \"a;b\""]);
    // A dollar-quoted body is one piece: reordering inside it is a change.
    let body =
        |a: &str, b: &str| format!("CREATE FUNCTION f() AS $fn$ {a}; {b}; $fn$ LANGUAGE sql");
    assert_eq!(statements(&body("SELECT 1", "SELECT 2")).len(), 1);
    assert_ne!(
        statements(&body("SELECT 1", "SELECT 2")),
        statements(&body("SELECT 2", "SELECT 1"))
    );
    assert_eq!(statements("SELECT $$x;y$$"), ["SELECT $$x;y$$"]);
    // Top-level order does not matter.
    assert_eq!(statements("B; A;"), statements("A;\nB"));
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
    }
}
