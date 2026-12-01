//! Planning and scheduling: jobs (query, database) from the queries in use
//! and the databases of a round (design sections 3.2 step 5, 6.6, 6.7 and
//! 6.9).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use crate::clock::Mono;
use crate::files::QueryTable;
use crate::pattern::{Pattern, is_pattern};
use crate::version::PgVersion;

/// Whether `pg_argus.role` has CONNECT on a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Connect {
    /// It has.
    Granted,
    /// It has not.
    Denied,
    /// Not checked: `datacl` is out of line (design section 3.2 step 3).
    Unknown,
}

/// A database of the planning round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    /// `datname`, which may not be valid UTF-8.
    pub name: Vec<u8>,
    /// `datistemplate`.
    pub template: bool,
    /// `datallowconn` and not marked invalid.
    pub connectable: bool,
    /// CONNECT for `pg_argus.role`.
    pub connect: Connect,
}

impl Database {
    fn usable(&self) -> Option<&str> {
        let name = std::str::from_utf8(&self.name).ok()?;
        (self.connectable && self.connect != Connect::Denied).then_some(name)
    }
}

/// The server as the round found it.
#[derive(Debug, Clone, Copy)]
pub struct Server {
    /// `server_version_num`.
    pub version: PgVersion,
    /// `RecoveryInProgress()`.
    pub in_recovery: bool,
}

/// The settings that planning reads.
#[derive(Debug, Clone)]
pub struct Settings {
    /// `pg_argus.default_database`.
    pub default_database: String,
    /// `pg_argus.exclude_queries`.
    pub exclude_queries: Vec<Pattern>,
    /// `pg_argus.exclude_databases`.
    pub exclude_databases: Vec<Pattern>,
    /// `pg_argus.max_databases`.
    pub max_databases: usize,
    /// `pg_argus.query_intervals`: first match wins.
    pub query_intervals: Vec<(Pattern, Duration)>,
    /// `pg_argus.default_interval`.
    pub default_interval: Duration,
    /// `pg_argus.max_series_total`.
    pub max_series_total: u64,
    /// The self-metric series with `query` and `database` of one job.
    pub self_series_per_job: u64,
}

/// A job: a query in a database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    /// The key of the query.
    pub query: String,
    /// The database.
    pub database: String,
    /// The run interval.
    pub interval: Duration,
    /// The version: the fingerprint of the query.
    pub version: [u8; 32],
}

/// Why planning created no job for a target, to log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    /// The database named exactly does not exist, allows no connections or
    /// denies CONNECT.
    Unavailable,
    /// Past `pg_argus.max_databases` for the query.
    MaxDatabases,
    /// Past the self-metric share of `max_series_total` (design section 6.9).
    SelfMetricShare,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => {
                "the database does not exist, allows no connections or denies CONNECT"
            }
            Self::MaxDatabases => "past pg_argus.max_databases",
            Self::SelfMetricShare => "past the self-metric share of pg_argus.max_series_total",
        })
    }
}

/// A target that got no job.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LeftOut {
    /// The key of the query.
    pub query: String,
    /// The database.
    pub database: String,
    /// Why.
    pub reason: Reason,
}

/// The jobs of a round.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// In query-name order, then database-name order.
    pub jobs: Vec<Job>,
    /// The targets to log.
    pub left_out: Vec<LeftOut>,
    /// The series reserved for the self-metrics of the jobs.
    pub reserved_series: u64,
    /// What `max_series_total` leaves for query series.
    pub query_series_room: u64,
}

/// Conditions that are logged when they start and when they clear, not at
/// every round (design section 10.2).
#[derive(Debug)]
pub struct Reported<K> {
    held: BTreeSet<K>,
}

/// What [`Reported::update`] found.
#[derive(Debug, PartialEq, Eq)]
pub struct Changes<K> {
    /// The conditions that hold now and did not before.
    pub started: Vec<K>,
    /// The conditions that held before and do not now.
    pub cleared: Vec<K>,
}

impl<K: Ord + Clone> Reported<K> {
    /// No condition holds.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            held: BTreeSet::new(),
        }
    }

    /// Takes the conditions that hold now.
    pub fn update(&mut self, now: impl IntoIterator<Item = K>) -> Changes<K> {
        let now: BTreeSet<K> = now.into_iter().collect();
        let changes = Changes {
            started: now.difference(&self.held).cloned().collect(),
            cleared: self.held.difference(&now).cloned().collect(),
        };
        self.held = now;
        changes
    }
}

impl<K: Ord + Clone> Default for Reported<K> {
    fn default() -> Self {
        Self::new()
    }
}

/// Plans the jobs of `queries` over `databases`.
#[must_use]
pub fn plan(queries: &QueryTable, databases: &[Database], server: &Server, s: &Settings) -> Plan {
    let by_name: BTreeMap<&str, &Database> = databases
        .iter()
        .filter_map(|d| std::str::from_utf8(&d.name).ok().map(|n| (n, d)))
        .collect();
    let excluded = |name: &str, patterns: &[Pattern]| patterns.iter().any(|p| p.matches(name));
    let mut out = Plan::default();
    for (key, loaded) in queries.iter() {
        if excluded(key, &s.exclude_queries)
            || (loaded.query.primary && server.in_recovery)
            || loaded
                .compiled
                .run_on_server
                .as_ref()
                .is_some_and(|c| !c.check(&server.version))
        {
            continue;
        }
        let interval = s
            .query_intervals
            .iter()
            .find(|(p, _)| p.matches(key))
            .map_or(s.default_interval, |(_, i)| *i);
        let default = [s.default_database.as_str().into()];
        let entries = if loaded.query.target_databases.is_empty() {
            &default[..]
        } else {
            &loaded.query.target_databases[..]
        };
        let mut targets = BTreeSet::new();
        for entry in entries {
            if is_pattern(entry) {
                // A malformed pattern matches nothing, as in the Go implementation.
                let Ok(pattern) = Pattern::new(entry) else {
                    continue;
                };
                targets.extend(
                    databases
                        .iter()
                        .filter(|d| !d.template)
                        .filter_map(Database::usable)
                        .filter(|n| pattern.matches(n) && !excluded(n, &s.exclude_databases)),
                );
            } else if !excluded(entry, &s.exclude_databases) {
                match by_name.get(&**entry).and_then(|d| d.usable()) {
                    Some(name) => {
                        targets.insert(name);
                    }
                    None => out.left_out.push(LeftOut {
                        query: key.to_owned(),
                        database: entry.to_string(),
                        reason: Reason::Unavailable,
                    }),
                }
            }
        }
        for (n, database) in targets.into_iter().enumerate() {
            let reason = if n >= s.max_databases {
                Some(Reason::MaxDatabases)
            } else if !within_share(out.jobs.len(), s) {
                Some(Reason::SelfMetricShare)
            } else {
                None
            };
            match reason {
                Some(reason) => out.left_out.push(LeftOut {
                    query: key.to_owned(),
                    database: database.to_owned(),
                    reason,
                }),
                None => out.jobs.push(Job {
                    query: key.to_owned(),
                    database: database.to_owned(),
                    interval,
                    version: loaded.compiled.fingerprint,
                }),
            }
        }
    }
    let jobs = u64::try_from(out.jobs.len()).unwrap_or(u64::MAX);
    out.reserved_series = jobs.saturating_mul(s.self_series_per_job);
    out.query_series_room = s.max_series_total.saturating_sub(out.reserved_series);
    out
}

/// Whether one more job keeps the self-metric reserve at or below a quarter
/// of `max_series_total`.
fn within_share(jobs: usize, s: &Settings) -> bool {
    let jobs = u64::try_from(jobs).unwrap_or(u64::MAX).saturating_add(1);
    jobs.saturating_mul(s.self_series_per_job).saturating_mul(4) <= s.max_series_total
}

/// FNV-1a, 64 bits: a hash that stays the same across builds and restarts.
#[must_use]
pub fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h: u64, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX).max(1)
}

/// The phase of `database` for `interval`: `hash(name) mod interval`.
#[must_use]
pub fn phase(database: &str, interval: Duration) -> Duration {
    let i = nanos(interval);
    Duration::from_nanos(fnv1a(database.as_bytes()).checked_rem(i).unwrap_or(0))
}

/// The first tick of `database` for `interval` after `after`, counted on the
/// monotonic clock from its zero.
#[must_use]
pub fn next_tick(database: &str, interval: Duration, after: Mono) -> Mono {
    let i = nanos(interval);
    let p = fnv1a(database.as_bytes()).checked_rem(i).unwrap_or(0);
    let t = after.as_nanos();
    let Some(since) = t.checked_sub(p) else {
        return Mono::from_nanos(p);
    };
    let k = (since.checked_div(i).unwrap_or(0)).saturating_add(1);
    Mono::from_nanos(p.saturating_add(k.saturating_mul(i)))
}

/// Jobs due within this of each other share a run.
pub const SHARE: Duration = Duration::from_secs(1);

/// Why a job did not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    /// Its previous run has not finished.
    InProgress,
    /// It waited for a slot longer than its interval (`no_slot`).
    NoSlot,
}

/// A job that was skipped, with outcome `skipped`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skip {
    /// The key of the query.
    pub query: String,
    /// The database.
    pub database: String,
    /// Why.
    pub reason: SkipReason,
}

/// A collector to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Start {
    /// The run, for [`Schedule::finished`].
    pub id: u64,
    /// The database.
    pub database: String,
    /// The jobs: keys of queries with their versions.
    pub jobs: Vec<(String, [u8; 32])>,
}

/// What [`Schedule::poll`] gives.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Polled {
    /// Collectors to start, in arrival order.
    pub started: Vec<Start>,
    /// Jobs skipped.
    pub skipped: Vec<Skip>,
}

#[derive(Debug)]
struct Entry {
    interval: Duration,
    version: [u8; 32],
    due: Mono,
    /// Queued or running.
    busy: bool,
    /// Runs once when its current run ends (a changed query).
    once_after: bool,
}

#[derive(Debug)]
struct Waiting {
    database: String,
    queries: Vec<String>,
    since: Mono,
}

/// The per-database schedule and the `pg_argus.max_collectors` queue
/// (design section 6.7).
#[derive(Debug)]
pub struct Schedule {
    max_collectors: usize,
    /// By (database, query).
    entries: BTreeMap<(String, String), Entry>,
    queue: VecDeque<Waiting>,
    running: BTreeMap<u64, Vec<(String, String)>>,
    next_id: u64,
    /// When [`Schedule::pause`] stopped the waits for a slot.
    paused: Option<Mono>,
}

impl Schedule {
    /// An empty schedule.
    #[must_use]
    pub fn new(max_collectors: usize) -> Self {
        Self {
            max_collectors,
            entries: BTreeMap::new(),
            queue: VecDeque::new(),
            running: BTreeMap::new(),
            next_id: 0,
            paused: None,
        }
    }

    /// Stops the waits for a slot at `now` (`pg_argus.enabled = off`, design
    /// section 4.1): until [`Schedule::resume`], the time does not count
    /// towards `no_slot`. A second call before the resume does nothing.
    pub fn pause(&mut self, now: Mono) {
        self.paused.get_or_insert(now);
    }

    /// Takes the waits for a slot up again at `now`: each waiting job has
    /// waited as long as it had when the schedule was paused, and one queued
    /// while it was paused has not waited yet.
    pub fn resume(&mut self, now: Mono) {
        let Some(paused) = self.paused.take() else {
            return;
        };
        let off = now.saturating_since(paused);
        for w in &mut self.queue {
            w.since = if w.since < paused {
                w.since.saturating_add(off)
            } else {
                now
            };
        }
    }

    /// Sets `pg_argus.max_collectors`.
    pub fn set_max_collectors(&mut self, n: usize) {
        self.max_collectors = n;
    }

    /// Takes the jobs of a new plan. A job planned before keeps its schedule
    /// and its run in progress.
    pub fn set_plan(&mut self, jobs: &[Job], now: Mono) {
        let mut entries = BTreeMap::new();
        for job in jobs {
            let key = (job.database.clone(), job.query.clone());
            let entry = match self.entries.remove(&key) {
                Some(mut e) => {
                    if e.interval != job.interval {
                        e.due = next_tick(&job.database, job.interval, now);
                    }
                    e.interval = job.interval;
                    e.version = job.version;
                    e
                }
                // A job planned again while a run of it from an earlier plan
                // is going waits for that run.
                None => Entry {
                    interval: job.interval,
                    version: job.version,
                    due: next_tick(&job.database, job.interval, now),
                    busy: self.running.values().any(|keys| keys.contains(&key)),
                    once_after: false,
                },
            };
            entries.insert(key, entry);
        }
        self.entries = entries;
        for w in &mut self.queue {
            w.queries
                .retain(|q| self.entries.contains_key(&(w.database.clone(), q.clone())));
        }
        self.queue.retain(|w| !w.queries.is_empty());
    }

    /// Runs every planned job of `queries` once now, outside the schedule
    /// (a new or changed query); a job whose run is in progress runs when it
    /// ends.
    pub fn run_once<'a>(&mut self, queries: impl IntoIterator<Item = &'a str>, now: Mono) {
        let queries: BTreeSet<&str> = queries.into_iter().collect();
        let mut runs: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for ((database, query), e) in &mut self.entries {
            if !queries.contains(query.as_str()) {
                continue;
            }
            if e.busy {
                e.once_after = true;
            } else {
                e.busy = true;
                runs.entry(database.clone())
                    .or_default()
                    .push(query.clone());
            }
        }
        for (database, queries) in runs {
            self.queue.push_back(Waiting {
                database,
                queries,
                since: now,
            });
        }
    }

    /// When the next job is due or a waiting job passes its interval.
    #[must_use]
    pub fn next_due(&self) -> Option<Mono> {
        let due = self.entries.values().map(|e| e.due);
        let expiry = self.queue.iter().flat_map(|w| {
            w.queries.iter().filter_map(|q| {
                let e = self.entries.get(&(w.database.clone(), q.clone()))?;
                w.since
                    .checked_add(e.interval)
                    .map(|t| t.saturating_add(Duration::from_nanos(1)))
            })
        });
        due.chain(expiry).min()
    }

    /// Queues the runs due at `now`, skips what must be skipped and starts
    /// what the free slots allow.
    pub fn poll(&mut self, now: Mono) -> Polled {
        let mut out = Polled::default();
        self.expire(now, &mut out);
        let horizon = now.saturating_add(SHARE);
        let mut due: Vec<(Mono, String)> = Vec::new();
        for ((database, _), e) in &self.entries {
            if e.due <= now {
                match due.iter_mut().find(|(_, d)| d == database) {
                    Some((t, _)) => *t = (*t).min(e.due),
                    None => due.push((e.due, database.clone())),
                }
            }
        }
        due.sort();
        for (_, database) in due {
            let mut queries = Vec::new();
            for ((d, query), e) in &mut self.entries {
                if *d != database || e.due > horizon {
                    continue;
                }
                e.due = next_tick(d, e.interval, e.due.max(now));
                if e.busy {
                    out.skipped.push(Skip {
                        query: query.clone(),
                        database: d.clone(),
                        reason: SkipReason::InProgress,
                    });
                } else {
                    e.busy = true;
                    queries.push(query.clone());
                }
            }
            if !queries.is_empty() {
                self.queue.push_back(Waiting {
                    database,
                    queries,
                    since: now,
                });
            }
        }
        while self.running.len() < self.max_collectors {
            let Some(w) = self.queue.pop_front() else {
                break;
            };
            let jobs = w
                .queries
                .iter()
                .filter_map(|q| {
                    let e = self.entries.get(&(w.database.clone(), q.clone()))?;
                    Some((q.clone(), e.version))
                })
                .collect();
            let id = self.next_id;
            self.next_id = self.next_id.wrapping_add(1);
            let keys = w.queries.iter().map(|q| (w.database.clone(), q.clone()));
            self.running.insert(id, keys.collect());
            out.started.push(Start {
                id,
                database: w.database,
                jobs,
            });
        }
        out
    }

    /// Skips the waiting jobs that waited longer than their interval.
    fn expire(&mut self, now: Mono, out: &mut Polled) {
        for w in &mut self.queue {
            w.queries.retain(|q| {
                let Some(e) = self.entries.get_mut(&(w.database.clone(), q.clone())) else {
                    return false;
                };
                if now.saturating_since(w.since) <= e.interval {
                    return true;
                }
                e.busy = false;
                out.skipped.push(Skip {
                    query: q.clone(),
                    database: w.database.clone(),
                    reason: SkipReason::NoSlot,
                });
                false
            });
        }
        self.queue.retain(|w| !w.queries.is_empty());
    }

    /// The run `id` ended: its slot is free.
    pub fn finished(&mut self, id: u64, now: Mono) {
        let Some(keys) = self.running.remove(&id) else {
            return;
        };
        let mut again: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for key in keys {
            if let Some(e) = self.entries.get_mut(&key) {
                e.busy = e.once_after;
                if std::mem::take(&mut e.once_after) {
                    again.entry(key.0).or_default().push(key.1);
                }
            }
        }
        for (database, queries) in again {
            self.queue.push_back(Waiting {
                database,
                queries,
                since: now,
            });
        }
    }
}
