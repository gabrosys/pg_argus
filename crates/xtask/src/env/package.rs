//! The release package of pg_argus, from `cargo pgrx package` (design
//! section 13.3), with the layout that the integration tests read from
//! `PG_ARGUS_PACKAGE`: one `pg_argus.so` and one `pg_argus.control` under the
//! output directory.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The package's files that the server needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Package {
    /// The directory of `pg_argus.so`.
    pub library_dir: PathBuf,
    /// `default_version` of `pg_argus.control`.
    pub version: String,
}

/// The major of `pg_config --version` output `version`, such as
/// `PostgreSQL 18.1` or `PostgreSQL 19devel`.
pub fn major(version: &str) -> Option<u32> {
    let digits: String = version
        .trim()
        .strip_prefix("PostgreSQL ")?
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// The output directory for a server of `major`: `PG_ARGUS_PACKAGE` as the
/// integration tests take it, else `package/pg<major>` in the target
/// directory, so that the packages of two majors do not mix.
pub fn out_dir(root: &Path, major: u32) -> PathBuf {
    out_dir_from(
        std::env::var_os("PG_ARGUS_PACKAGE"),
        std::env::var_os("CARGO_TARGET_DIR"),
        root,
        major,
    )
}

/// [`out_dir`], from the values of `PG_ARGUS_PACKAGE` and
/// `CARGO_TARGET_DIR`.
fn out_dir_from(
    package: Option<OsString>,
    target: Option<OsString>,
    root: &Path,
    major: u32,
) -> PathBuf {
    if let Some(dir) = package.filter(|dir| !dir.is_empty()) {
        return PathBuf::from(dir);
    }
    target
        .filter(|dir| !dir.is_empty())
        .map_or_else(|| root.join("target"), PathBuf::from)
        .join("package")
        .join(format!("pg{major}"))
}

/// Builds the release package for the server of `pg_config`, of major
/// `major`, into `out`. Cargo rebuilds only what changed, so an up-to-date
/// package costs little.
pub fn build(root: &Path, pg_config: &Path, major: u32, out: &Path) -> Result<Package, String> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let mut command = Command::new(&cargo);
    command
        .current_dir(root)
        .args(["pgrx", "package", "-p", "pg_argus", "--pg-config"])
        .arg(pg_config)
        .args(["--no-default-features", "--features"])
        .arg(format!("pg{major}"))
        .arg("--out-dir")
        .arg(out)
        .arg("--cargo=--locked");
    let line = format!("{command:?}");
    let status = command.status().map_err(|err| format!("{line}: {err}"))?;
    if !status.success() {
        return Err(format!("{line}: {status}"));
    }
    let library = find_one(out, "pg_argus.so")?;
    let control = find_one(out, "pg_argus.control")?;
    let text =
        std::fs::read_to_string(&control).map_err(|err| format!("{}: {err}", control.display()))?;
    let version = default_version(&text)
        .ok_or_else(|| format!("{}: no default_version", control.display()))?;
    let library_dir = library
        .parent()
        .ok_or_else(|| format!("{}: no directory", library.display()))?
        .to_owned();
    Ok(Package {
        library_dir,
        version: version.to_owned(),
    })
}

/// `default_version` of a control file.
fn default_version(control: &str) -> Option<&str> {
    control.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == "default_version").then(|| value.trim().trim_matches('\''))
    })
}

/// The one file named `name` under `dir`.
fn find_one(dir: &Path, name: &str) -> Result<PathBuf, String> {
    let mut found = Vec::new();
    let mut directories = vec![dir.to_owned()];
    while let Some(directory) = directories.pop() {
        let entries = std::fs::read_dir(&directory)
            .map_err(|err| format!("{}: {err}", directory.display()))?;
        for entry in entries {
            let entry = entry.map_err(|err| format!("{}: {err}", directory.display()))?;
            let path = entry.path();
            let kind = entry
                .file_type()
                .map_err(|err| format!("{}: {err}", path.display()))?;
            if kind.is_dir() {
                directories.push(path);
            } else if entry.file_name() == name {
                found.push(path);
            }
        }
    }
    match <[PathBuf; 1]>::try_from(found) {
        Ok([path]) => Ok(path),
        Err(found) => Err(format!(
            "{}: {} files named {name}, not one: {found:?}",
            dir.display(),
            found.len()
        )),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a test reports a failure by panicking")]

    use super::*;

    #[test]
    fn majors() {
        assert_eq!(major("PostgreSQL 18.1\n"), Some(18));
        assert_eq!(major("PostgreSQL 19devel"), Some(19));
        assert_eq!(major("PostgreSQL 19beta1"), Some(19));
        assert_eq!(major("postgres 18"), None);
    }

    #[test]
    fn package_dir_per_major() {
        let root = Path::new("/r");
        assert_eq!(
            out_dir_from(None, None, root, 18),
            Path::new("/r/target/package/pg18")
        );
        assert_eq!(
            out_dir_from(None, Some("/t".into()), root, 19),
            Path::new("/t/package/pg19")
        );
        // PG_ARGUS_PACKAGE names the directory itself, as for the
        // integration tests.
        assert_eq!(
            out_dir_from(Some("/p".into()), Some("/t".into()), root, 19),
            Path::new("/p")
        );
    }

    #[test]
    fn control_version() {
        let control = "comment = 'x'\ndefault_version = '0.0.0'\nrelocatable = false\n";
        assert_eq!(default_version(control), Some("0.0.0"));
        assert_eq!(default_version("comment = 'x'\n"), None);
    }

    #[test]
    fn one_file_found() {
        let dir = std::env::temp_dir().join(format!("xtask-package-{}", std::process::id()));
        let lib = dir.join("prefix/lib");
        std::fs::create_dir_all(&lib).unwrap();
        std::fs::write(lib.join("pg_argus.so"), b"").unwrap();
        assert_eq!(
            find_one(&dir, "pg_argus.so").unwrap(),
            lib.join("pg_argus.so")
        );
        assert!(find_one(&dir, "pg_argus.control").is_err());
        let other = dir.join("other/lib");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("pg_argus.so"), b"").unwrap();
        assert!(find_one(&dir, "pg_argus.so").is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
