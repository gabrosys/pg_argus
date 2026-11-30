//! Tests of the query files and their reload (design sections 3.2 step 1, 5
//! and 6.5), on a fake file system.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::definition::CompileOptions;
use argus_core::files::{FileSet, Fs, FsError, Merged, QueryTable, Read, Round, Status};
use argus_core::plan::{Job, Schedule};
use argus_core::result::{Limits, RunBuilder, RunResult};
use argus_core::snapshot::{Applied, EntryKey, QueryDef, Snapshot};
use argus_core::value::Value;

#[derive(Default)]
struct FakeFs {
    files: BTreeMap<PathBuf, (Status, Vec<u8>)>,
    next_ino: u64,
    reads: usize,
    /// What the next read's `fstat` before and after report instead.
    before: Option<Status>,
    after: Option<Status>,
}

impl FakeFs {
    fn put(&mut self, path: &str, content: &str) {
        self.next_ino += 1;
        let status = Status {
            size: content.len() as u64,
            mtime: (self.next_ino as i64, 0),
            ctime: (self.next_ino as i64, 0),
            ino: self.next_ino,
            mode: 0o100_644,
            dir_mode: 0o40_755,
            ..Status::default()
        };
        self.files
            .insert(path.into(), (status, content.as_bytes().to_vec()));
    }

    fn status_of(&self, path: &str) -> Status {
        self.files[Path::new(path)].0
    }
}

impl Fs for FakeFs {
    fn status(&mut self, path: &Path) -> Result<Status, FsError> {
        self.files.get(path).map(|f| f.0).ok_or(FsError::Missing)
    }

    fn read(&mut self, path: &Path) -> Result<Read, FsError> {
        self.reads += 1;
        let (status, bytes) = self.files.get(path).cloned().ok_or(FsError::Missing)?;
        Ok(Read {
            before: self.before.take().unwrap_or(status),
            bytes,
            after: self.after.take().unwrap_or(status),
        })
    }

    fn list(&mut self, dir: &Path) -> Result<Vec<OsString>, FsError> {
        Ok(self
            .files
            .keys()
            .filter(|p| p.parent() == Some(dir))
            .filter_map(|p| p.file_name().map(OsString::from))
            .collect())
    }
}

fn query(key: &str, sql: &str) -> String {
    format!("{key}:\n  query: \"{sql}\"\n  metrics:\n    - v:\n        usage: GAUGE\n")
}

fn sql_of(m: &Merged, key: &str) -> Option<String> {
    m.queries.get(key).map(|q| q.sql.to_string())
}

fn paths(p: &[&str]) -> Vec<PathBuf> {
    p.iter().map(PathBuf::from).collect()
}

/// Two rounds one second apart, so that a changed file is read; the second.
fn settle(set: &mut FileSet, fs: &mut FakeFs, entries: &[PathBuf], now: &mut Mono) -> Round {
    set.refresh(fs, entries, *now);
    *now = now.saturating_add(Duration::from_secs(1));
    let round = set.refresh(fs, entries, *now);
    *now = now.saturating_add(Duration::from_secs(1));
    round
}

#[test]
fn each_file_row() {
    let mut fs = FakeFs::default();
    let mut set = FileSet::new();
    let mut now = Mono::from_nanos(1_000_000_000);
    let a = paths(&["/q/a.yaml"]);

    // Parses: its queries replace the previous version's.
    fs.put("/q/a.yaml", &query("q", "SELECT 1 AS v"));
    settle(&mut set, &mut fs, &a, &mut now);
    assert_eq!(sql_of(&set.merged(), "q").as_deref(), Some("SELECT 1 AS v"));
    fs.put("/q/a.yaml", &query("q", "SELECT 2 AS v"));
    let round = settle(&mut set, &mut fs, &a, &mut now);
    assert_eq!(round.loaded, a);
    assert_eq!(sql_of(&set.merged(), "q").as_deref(), Some("SELECT 2 AS v"));

    // Does not parse: the last good version stays, each attempt is counted,
    // the first is logged.
    fs.put("/q/a.yaml", "q: [");
    let round = settle(&mut set, &mut fs, &a, &mut now);
    assert_eq!((round.errors.len(), round.log.len()), (1, 1));
    let round = set.refresh(&mut fs, &a, now);
    assert_eq!((round.errors.len(), round.log.len()), (1, 0));
    assert_eq!(sql_of(&set.merged(), "q").as_deref(), Some("SELECT 2 AS v"));

    // Listed by exact name but missing: the last good version stays.
    fs.files.clear();
    let round = set.refresh(&mut fs, &a, now);
    assert_eq!(round.errors.len(), 1);
    assert_eq!(sql_of(&set.merged(), "q").as_deref(), Some("SELECT 2 AS v"));

    // Removed from the setting: its queries are removed.
    fs.put("/q/a.yaml", &query("q", "SELECT 2 AS v"));
    settle(&mut set, &mut fs, &a, &mut now);
    assert!(set.merged().queries.contains_key("q"));
    let round = set.refresh(&mut fs, &[], now);
    assert!(round.changed);
    assert!(set.merged().queries.is_empty());

    // No longer matched by a pattern: removed at the second miss 5 s after
    // the first.
    let p = paths(&["/p/*.yaml"]);
    fs.put("/p/x.yaml", &query("x", "SELECT 3 AS v"));
    settle(&mut set, &mut fs, &p, &mut now);
    assert!(set.merged().queries.contains_key("x"));
    fs.files.remove(Path::new("/p/x.yaml"));
    let first = now;
    set.refresh(&mut fs, &p, first);
    assert!(set.merged().queries.contains_key("x"), "first miss");
    set.refresh(
        &mut fs,
        &p,
        first.saturating_add(Duration::from_millis(4_999)),
    );
    assert!(set.merged().queries.contains_key("x"), "second miss < 5 s");
    set.refresh(&mut fs, &p, first.saturating_add(Duration::from_secs(5)));
    assert!(set.merged().queries.is_empty(), "second miss 5 s apart");
}

#[test]
fn a_kept_missing_file_loses_to_any_existing_file() {
    for order in [["/q/a.yaml", "/q/b.yaml"], ["/q/b.yaml", "/q/a.yaml"]] {
        let mut fs = FakeFs::default();
        let mut set = FileSet::new();
        let mut now = Mono::from_nanos(1_000_000_000);
        let entries = paths(&order);
        fs.put("/q/a.yaml", &query("q", "SELECT 1 AS a"));
        fs.put("/q/b.yaml", &query("q", "SELECT 1 AS b"));
        settle(&mut set, &mut fs, &entries, &mut now);
        assert_eq!(set.merged().duplicates, 1);
        fs.files.remove(Path::new("/q/a.yaml"));
        set.refresh(&mut fs, &entries, now);
        let merged = set.merged();
        assert_eq!(
            sql_of(&merged, "q").as_deref(),
            Some("SELECT 1 AS b"),
            "{order:?}"
        );
        assert_eq!(merged.duplicates, 0, "{order:?}");
    }
}

fn options() -> CompileOptions {
    CompileOptions {
        prefix: "argus".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    }
}

fn merged(queries: &[(&str, &str)]) -> Merged {
    let mut text = String::new();
    for (k, sql) in queries {
        text.push_str(&format!(
            "{k}:\n  query: \"{sql}\"\n  metrics:\n    - v:\n        usage: COUNTER\n"
        ));
    }
    Merged {
        queries: argus_core::definition::parse_file(text.as_bytes())
            .unwrap()
            .queries,
        duplicates: 0,
    }
}

/// The jobs of every query of `table` in `app`, as the launcher plans them.
fn jobs(table: &QueryTable) -> Vec<Job> {
    table
        .iter()
        .map(|(k, l)| Job {
            query: k.to_owned(),
            database: "app".to_owned(),
            interval: Duration::from_secs(30),
            version: l.compiled.fingerprint,
        })
        .collect()
}

/// What the entries of `jobs` hold, as the launcher hands it to the snapshot.
fn held(table: &QueryTable, jobs: &[Job]) -> Vec<(EntryKey, Arc<QueryDef>)> {
    jobs.iter()
        .map(|j| {
            let def = QueryDef::new(&table.get(&j.query).unwrap().compiled);
            (EntryKey::new(j.query.as_str(), "app"), Arc::new(def))
        })
        .collect()
}

/// A run of `key` in `table` whose counter is `value`, and its version.
fn run(table: &QueryTable, key: &str, value: f64) -> ([u8; 32], RunResult) {
    let compiled = &table.get(key).unwrap().compiled;
    let limits = Limits {
        max_series: 100,
        max_label_len: 1024,
    };
    let mut b = RunBuilder::new(compiled, limits);
    b.columns(&["v"]).unwrap();
    assert!(b.row(&[Value::Float(value)]).is_continue());
    (compiled.fingerprint, b.finish())
}

/// The start time of the exported series of each query.
fn starts(s: &Snapshot) -> Vec<(String, u64)> {
    s.iter()
        .map(|e| (e.key.query.to_string(), e.start_unix_nanos.unwrap()))
        .collect()
}

#[test]
fn each_query_row() {
    let mut table = QueryTable::new();
    let mut snapshot = Snapshot::new(100);
    let first = merged(&[
        ("k", "SELECT 1 AS v"),
        ("c", "SELECT 1 AS v"),
        ("r", "SELECT 1 AS v"),
    ]);
    table.reload(&first, &options());
    snapshot.set_plan(held(&table, &jobs(&table)));
    for q in ["k", "c", "r"] {
        let (version, result) = run(&table, q, 1.0);
        let applied = snapshot.apply(&EntryKey::new(q, "app"), &version, 10, result);
        assert_eq!(applied, Applied::Replaced);
    }
    // Runs of the first versions of c and r that end after the reload.
    let late_c = run(&table, "c", 2.0);
    let late_r = run(&table, "r", 2.0);

    let second = merged(&[
        ("k", "SELECT 1 AS v"),
        ("c", "SELECT 2 AS v"),
        ("n", "SELECT 1 AS v"),
    ]);
    let diff = table.reload(&second, &options());
    assert_eq!(diff.kept, ["k"]);
    assert_eq!(diff.new, ["n"]);
    assert_eq!(diff.changed, ["c"]);
    assert_eq!(diff.removed, ["r"]);
    let now = Mono::from_nanos(1_000_000_000);
    let jobs = jobs(&table);
    snapshot.set_plan(held(&table, &jobs));

    // Kept keeps its samples; changed and removed lose theirs.
    assert_eq!(starts(&snapshot), [("k".to_owned(), 10)]);
    // Results of the older versions that arrive later are discarded.
    for (q, (version, result)) in [("c", late_c), ("r", late_r)] {
        let applied = snapshot.apply(&EntryKey::new(q, "app"), &version, 20, result);
        assert_eq!(applied, Applied::Outdated, "{q}");
    }
    assert_eq!(starts(&snapshot), [("k".to_owned(), 10)]);
    // Kept keeps its start time; changed starts again.
    for q in ["k", "c", "n"] {
        let (version, result) = run(&table, q, 3.0);
        let applied = snapshot.apply(&EntryKey::new(q, "app"), &version, 20, result);
        assert_eq!(applied, Applied::Replaced, "{q}");
    }
    let expected = [("c", 20), ("k", 10), ("n", 20)].map(|(q, t)| (q.to_owned(), t));
    assert_eq!(starts(&snapshot), expected);

    // New and changed run once at once; kept keeps its schedule.
    let mut schedule = Schedule::new(4);
    schedule.set_plan(&jobs, now);
    schedule.run_once(diff.run_once(), now);
    let polled = schedule.poll(now);
    assert_eq!(polled.started.len(), 1);
    let started: Vec<&str> = polled.started[0]
        .jobs
        .iter()
        .map(|(q, _)| q.as_str())
        .collect();
    assert_eq!(started, ["c", "n"]);
}

#[test]
fn a_file_is_read_only_after_two_equal_checks() {
    let a = paths(&["/q/a.yaml"]);
    let start = Mono::from_nanos(1_000_000_000);
    let at = |s: u64| start.saturating_add(Duration::from_secs(s));

    // A change between the checks: nothing read.
    let mut fs = FakeFs::default();
    let mut set = FileSet::new();
    fs.put("/q/a.yaml", &query("q", "SELECT 1 AS v"));
    set.refresh(&mut fs, &a, at(0));
    fs.put("/q/a.yaml", &query("q", "SELECT 2 AS v"));
    set.refresh(&mut fs, &a, at(1));
    assert_eq!(fs.reads, 0);
    assert!(set.merged().queries.is_empty());
    // Equal status at the next check: read.
    set.refresh(&mut fs, &a, at(2));
    assert_eq!(fs.reads, 1);
    assert_eq!(sql_of(&set.merged(), "q").as_deref(), Some("SELECT 2 AS v"));

    // A change before or after the read: what was read is discarded.
    for before in [true, false] {
        let mut fs = FakeFs::default();
        let mut set = FileSet::new();
        fs.put("/q/a.yaml", &query("q", "SELECT 1 AS v"));
        let mut other = fs.status_of("/q/a.yaml");
        other.mtime.1 += 1;
        if before {
            fs.before = Some(other);
        } else {
            fs.after = Some(other);
        }
        set.refresh(&mut fs, &a, at(0));
        let round = set.refresh(&mut fs, &a, at(1));
        assert_eq!(fs.reads, 1);
        assert!(round.loaded.is_empty() && round.errors.is_empty());
        assert!(set.merged().queries.is_empty(), "before: {before}");
        // Left for the next round.
        set.refresh(&mut fs, &a, at(2));
        set.refresh(&mut fs, &a, at(3));
        assert!(set.merged().queries.contains_key("q"), "before: {before}");
    }
}

#[test]
fn the_total_of_16_mib_refuses_the_next_file() {
    const MIB: usize = 1024 * 1024;
    let mut fs = FakeFs::default();
    let mut set = FileSet::new();
    let mut now = Mono::from_nanos(1_000_000_000);
    let mut entries = Vec::new();
    for n in 0..17 {
        let path = format!("/q/f{n:02}.yaml");
        let mut text = query(&format!("q{n:02}"), "SELECT 1 AS v");
        let pad = MIB - text.len() - 2;
        text.push('#');
        text.push_str(&"x".repeat(pad));
        text.push('\n');
        assert_eq!(text.len(), MIB);
        fs.put(&path, &text);
        entries.push(PathBuf::from(path));
    }
    let round = settle(&mut set, &mut fs, &entries, &mut now);
    assert_eq!(round.loaded, entries[..16]);
    assert_eq!(round.errors.len(), 1);
    assert_eq!(round.errors[0].path, entries[16]);
    let merged = set.merged();
    assert_eq!(merged.queries.len(), 16);
    assert!(!merged.queries.contains_key("q16"));
}
