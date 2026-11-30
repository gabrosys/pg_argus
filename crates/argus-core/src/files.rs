//! The query files of `pg_argus.metrics_files` and their reload (design
//! sections 3.2 step 1, 5 and 6.5).
//!
//! The launcher calls [`FileSet::refresh`] every planning round. The file
//! system is behind [`Fs`], so that the checks of section 5 stay in the reader
//! and this logic runs without one.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::clock::Mono;
use crate::definition::{
    CompileOptions, Compiled, Disabled, Query, QueryFile, compile, parse_file,
};
use crate::pattern::{Pattern, is_pattern};

/// The bytes that the query files in use may hold together (design section 5).
pub const MAX_TOTAL_BYTES: u64 = 16 * 1024 * 1024;
/// The delay between the two checks of a changed file.
const SECOND_CHECK: Duration = Duration::from_secs(1);
/// How far apart the two misses of a file that a pattern no longer matches are.
const GONE_AFTER: Duration = Duration::from_secs(5);

/// What tells that a file changed (design section 3.2 step 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Status {
    /// The size in bytes.
    pub size: u64,
    /// The modification time: seconds and nanoseconds.
    pub mtime: (i64, i64),
    /// The status-change time: seconds and nanoseconds.
    pub ctime: (i64, i64),
    /// The inode.
    pub ino: u64,
    /// The owner.
    pub uid: u32,
    /// The mode, with the file type.
    pub mode: u32,
    /// The owner of the directory that holds the file.
    pub dir_uid: u32,
    /// The mode of that directory.
    pub dir_mode: u32,
}

/// Why a file has no status or content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    /// There is no file at the path.
    Missing,
    /// The file cannot be read or fails the checks of design section 5.
    Failed(String),
}

/// A file as the reader read it: `fstat` before and after the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    /// The status before the read.
    pub before: Status,
    /// The content.
    pub bytes: Vec<u8>,
    /// The status after the read.
    pub after: Status,
}

/// The file system as the query files need it.
pub trait Fs {
    /// The status of the file at `path`, links resolved.
    ///
    /// # Errors
    ///
    /// [`FsError::Missing`] when there is none.
    fn status(&mut self, path: &Path) -> Result<Status, FsError>;
    /// Opens, checks and reads the file at `path`.
    ///
    /// # Errors
    ///
    /// When the file is missing, cannot be read or fails the checks.
    fn read(&mut self, path: &Path) -> Result<Read, FsError>;
    /// The names of the entries of the directory `dir`.
    ///
    /// # Errors
    ///
    /// When the directory cannot be read.
    fn list(&mut self, dir: &Path) -> Result<Vec<OsString>, FsError>;
}

/// A file that a refused or failed load concerns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadError {
    /// The file.
    pub path: PathBuf,
    /// Why.
    pub reason: String,
}

/// What a round did.
#[derive(Debug, Default)]
pub struct Round {
    /// Files loaded, counted as `outcome="ok"`.
    pub loaded: Vec<PathBuf>,
    /// Failed attempts, each counted as `outcome="error"`.
    pub errors: Vec<LoadError>,
    /// The errors to log: the first of each failing streak of a file.
    pub log: Vec<LoadError>,
    /// The queries in use changed: a file loaded, was removed or went missing.
    pub changed: bool,
}

/// The queries of the files in use, merged.
#[derive(Debug, Default)]
pub struct Merged {
    /// The queries by key.
    pub queries: BTreeMap<String, Query>,
    /// Definitions that a later file replaced
    /// (`argus_self_config_duplicate_queries_total`).
    pub duplicates: u64,
}

#[derive(Debug)]
struct Good {
    file: QueryFile,
    size: u64,
}

#[derive(Debug, Default)]
struct File {
    good: Option<Good>,
    recorded: Option<Status>,
    /// The first check of a changed file and when it was made.
    pending: Option<(Status, Mono)>,
    failing: bool,
    missing: bool,
    /// Pattern files only: when a round first found it no longer matched.
    gone_since: Option<Mono>,
}

/// The query files and the last good version of each.
#[derive(Debug, Default)]
pub struct FileSet {
    files: BTreeMap<PathBuf, File>,
    /// The paths in the order of the setting, names in order within a pattern.
    order: Vec<PathBuf>,
}

impl FileSet {
    /// An empty set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Expands `entries` (the paths of `pg_argus.metrics_files`) and reloads
    /// the files that changed or failed last time.
    pub fn refresh(&mut self, fs: &mut dyn Fs, entries: &[PathBuf], now: Mono) -> Round {
        let mut round = Round::default();
        let mut order: Vec<PathBuf> = Vec::new();
        let mut exact: Vec<bool> = Vec::new();
        for entry in entries {
            let mut paths = self.expand(fs, entry, now, &mut round);
            exact.extend(std::iter::repeat_n(paths.1, paths.0.len()));
            order.append(&mut paths.0);
        }
        // A path reached twice keeps its first place.
        let mut seen = std::collections::BTreeSet::new();
        let (order, exact): (Vec<_>, Vec<_>) = order
            .into_iter()
            .zip(exact)
            .filter(|(p, _)| seen.insert(p.clone()))
            .unzip();
        let before = self.files.len();
        self.files.retain(|p, _| seen.contains(p));
        round.changed |= self.files.len() != before;
        let mut used: u64 = 0;
        for (path, exact) in order.iter().zip(exact) {
            let file = self.files.entry(path.clone()).or_default();
            if file.gone_since.is_none() {
                check(fs, path, file, exact, now, used, &mut round);
            }
            used = used.saturating_add(file.good.as_ref().map_or(0, |g| g.size));
        }
        self.order = order;
        round
    }

    /// The paths of `entry` and whether it is an exact name. A pattern file
    /// that is no longer matched stays until its second miss 5 s later.
    fn expand(
        &mut self,
        fs: &mut dyn Fs,
        entry: &Path,
        now: Mono,
        round: &mut Round,
    ) -> (Vec<PathBuf>, bool) {
        let (Some(dir), Some(name)) = (entry.parent(), entry.file_name().and_then(|n| n.to_str()))
        else {
            return (vec![entry.to_path_buf()], true);
        };
        if !is_pattern(name) {
            return (vec![entry.to_path_buf()], true);
        }
        let pattern = match Pattern::new(name) {
            Ok(p) => p,
            Err(e) => {
                round.errors.push(LoadError {
                    path: entry.to_path_buf(),
                    reason: e.to_string(),
                });
                return (Vec::new(), false);
            }
        };
        let matched = |p: &Path| {
            p.parent() == Some(dir)
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| pattern.matches(n))
        };
        let before: Vec<PathBuf> = self
            .order
            .iter()
            .filter(|p| matched(p) && self.files.contains_key(*p))
            .cloned()
            .collect();
        let names = match fs.list(dir) {
            Ok(names) => names,
            // A pattern whose directory cannot be read keeps what it matched.
            Err(e) => {
                round.errors.push(LoadError {
                    path: entry.to_path_buf(),
                    reason: reason(&e),
                });
                return (before, false);
            }
        };
        let names = names
            .into_iter()
            .filter_map(|n| n.into_string().ok())
            .filter(|n| pattern.matches(n));
        let mut paths: Vec<PathBuf> = names.map(|n| dir.join(n)).collect();
        for path in &paths {
            if let Some(file) = self.files.get_mut(path) {
                file.gone_since = None;
            }
        }
        for path in before {
            if paths.contains(&path) {
                continue;
            }
            let Some(file) = self.files.get_mut(&path) else {
                continue;
            };
            let since = *file.gone_since.get_or_insert(now);
            if now.saturating_since(since) < GONE_AFTER {
                round.changed |= !file.missing && file.good.is_some();
                file.missing = true;
                paths.push(path);
            }
        }
        paths.sort();
        (paths, false)
    }

    /// The queries of the files in use. A file kept although it is missing
    /// loses to any file that exists, and such a loss is no duplicate.
    #[must_use]
    pub fn merged(&self) -> Merged {
        let mut merged = Merged::default();
        let mut from_missing: BTreeMap<String, bool> = BTreeMap::new();
        let files: Vec<&File> = self
            .order
            .iter()
            .filter_map(|p| self.files.get(p))
            .collect();
        let missing = files.iter().filter(|f| f.missing);
        let existing = files.iter().filter(|f| !f.missing);
        for file in missing.chain(existing) {
            let Some(good) = &file.good else { continue };
            for (key, query) in &good.file.queries {
                let loser = from_missing.insert(key.clone(), file.missing);
                if loser.is_some_and(|was_missing| was_missing == file.missing) {
                    merged.duplicates = merged.duplicates.saturating_add(1);
                }
                merged.queries.insert(key.clone(), query.clone());
            }
        }
        merged
    }

    /// The bytes of the files in use, so that event files take what is left.
    #[must_use]
    pub fn bytes_in_use(&self) -> u64 {
        self.files
            .values()
            .filter_map(|f| f.good.as_ref())
            .fold(0, |sum, g| sum.saturating_add(g.size))
    }

    /// When a second check is due, for the launcher's next wake.
    #[must_use]
    pub fn next_check(&self) -> Option<Mono> {
        self.files
            .values()
            .filter_map(|f| f.pending.map(|(_, at)| at.saturating_add(SECOND_CHECK)))
            .min()
    }
}

fn reason(e: &FsError) -> String {
    match e {
        FsError::Missing => "missing".to_owned(),
        FsError::Failed(why) => why.clone(),
    }
}

fn fail(path: &Path, file: &mut File, why: String, round: &mut Round) {
    let error = LoadError {
        path: path.to_path_buf(),
        reason: why,
    };
    if !file.failing {
        round.log.push(error.clone());
    }
    file.failing = true;
    round.errors.push(error);
}

/// Checks one file; reads it at a second check one second later that finds
/// the same status.
fn check(
    fs: &mut dyn Fs,
    path: &Path,
    file: &mut File,
    exact: bool,
    now: Mono,
    used: u64,
    round: &mut Round,
) {
    let status = match fs.status(path) {
        Ok(s) => s,
        Err(e) => {
            file.pending = None;
            if e == FsError::Missing {
                round.changed |= !file.missing && file.good.is_some();
                file.missing = true;
                if !exact {
                    // Raced with a removal: the listing decides next round.
                    return;
                }
            }
            fail(path, file, reason(&e), round);
            return;
        }
    };
    if file.missing {
        file.missing = false;
        round.changed |= file.good.is_some();
    }
    if !file.failing && file.recorded == Some(status) {
        file.pending = None;
        return;
    }
    let due = match file.pending {
        Some((first, at)) if first == status => now.saturating_since(at) >= SECOND_CHECK,
        _ => false,
    };
    if !due {
        if file.pending.is_none_or(|(first, _)| first != status) {
            file.pending = Some((status, now));
        }
        return;
    }
    if used.saturating_add(status.size) > MAX_TOTAL_BYTES {
        file.pending = Some((status, now));
        fail(
            path,
            file,
            "the query files would hold more than 16 MiB".to_owned(),
            round,
        );
        return;
    }
    let read = match fs.read(path) {
        Ok(r) => r,
        Err(e) => {
            file.pending = Some((status, now));
            fail(path, file, reason(&e), round);
            return;
        }
    };
    if read.before != status || read.after != read.before {
        // Still being written: left for the next round.
        file.pending = Some((read.after, now));
        return;
    }
    file.pending = None;
    file.recorded = Some(read.before);
    match parse_file(&read.bytes) {
        Ok(parsed) => {
            file.good = Some(Good {
                file: parsed,
                size: u64::try_from(read.bytes.len()).unwrap_or(u64::MAX),
            });
            file.failing = false;
            round.changed = true;
            round.loaded.push(path.to_path_buf());
        }
        Err(e) => {
            // Tried again at the next round, so a passing error needs no edit.
            file.pending = Some((status, now));
            fail(path, file, e.to_string(), round);
        }
    }
}

/// A query in use: its definition and its compiled form.
#[derive(Debug, Clone)]
pub struct Loaded {
    /// The definition.
    pub query: Query,
    /// The compiled form; its fingerprint is the version of the query.
    pub compiled: Compiled,
}

/// What a reload did to the queries (the query table of design section 6.5).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Diff {
    /// Same fingerprint: samples, start times and schedule are kept.
    pub kept: Vec<String>,
    /// New: runs once right after the reload.
    pub new: Vec<String>,
    /// Changed: samples dropped, runs once right after the reload.
    pub changed: Vec<String>,
    /// Removed, or disabled since: samples dropped.
    pub removed: Vec<String>,
    /// Queries that get no metric, to log.
    pub disabled: Vec<(String, Disabled)>,
}

impl Diff {
    /// The queries that run once right after the reload.
    pub fn run_once(&self) -> impl Iterator<Item = &str> {
        self.new.iter().chain(&self.changed).map(String::as_str)
    }
}

/// The queries in use, by key.
#[derive(Debug, Default)]
pub struct QueryTable {
    queries: BTreeMap<String, Loaded>,
}

impl QueryTable {
    /// An empty table.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Compiles `merged` and replaces the table, comparing fingerprints.
    pub fn reload(&mut self, merged: &Merged, options: &CompileOptions) -> Diff {
        let mut diff = Diff::default();
        let mut queries = BTreeMap::new();
        for (key, query) in &merged.queries {
            match compile(key, query, options) {
                Ok(compiled) => {
                    match self.queries.get(key) {
                        Some(old) if old.compiled.fingerprint == compiled.fingerprint => {
                            diff.kept.push(key.clone());
                        }
                        Some(_) => diff.changed.push(key.clone()),
                        None => diff.new.push(key.clone()),
                    }
                    let loaded = Loaded {
                        query: query.clone(),
                        compiled,
                    };
                    queries.insert(key.clone(), loaded);
                }
                Err(why) => diff.disabled.push((key.clone(), why)),
            }
        }
        diff.removed = self
            .queries
            .keys()
            .filter(|k| !queries.contains_key(*k))
            .cloned()
            .collect();
        self.queries = queries;
        diff
    }

    /// The queries in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Loaded)> {
        self.queries.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// The query with key `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Loaded> {
        self.queries.get(key)
    }
}
