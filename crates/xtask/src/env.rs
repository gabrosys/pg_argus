//! The environment of a run (design section 13.3): the release package, one
//! server from `PG_ARGUS_PG_CONFIG` in the data directory, the databases and
//! tables of the tier, the role of pg_argus, the query file and the OTLP
//! receiver.
//!
//! The data directory holds the harness's files in `stress/`: the query file
//! and the server log.

pub mod conf;
pub mod package;
pub mod queries;
pub mod server;

use std::fmt;
use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use otlp_receiver::{Receiver, Reply, Stats};

use crate::delivery::{self, Count, Ledger};
use crate::faults::history::{self, History};

use crate::measure::selfmetrics::{self, SelfMetrics};
use crate::report::Arm;
use crate::tier::{QuerySet, Tier};
use conf::Settings;
use package::Package;
use server::{Server, run};

/// The tables that `pgbench -i` creates in each database.
pub const PGBENCH_TABLES: u32 = 4;

/// An environment that cannot be built or used.
#[derive(Debug)]
pub enum EnvError {
    /// An environment variable that the run needs is not set.
    Var(&'static str, &'static str),
    /// The CNPG default queries cannot be read.
    Cnpg(String),
    /// The package cannot be built or read.
    Package(String),
    /// The server or one of its programs failed.
    Server(String),
    /// A file of the environment cannot be written or read.
    Io(PathBuf, io::Error),
    /// The environment is not what the tier asks for.
    Check(String),
    /// The part of the environment named is not built yet.
    NotBuilt(&'static str),
}

impl fmt::Display for EnvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Var(name, what) => write!(f, "{name} is not set: it names {what}"),
            Self::Cnpg(why) => write!(f, "CNPG default queries: {why}"),
            Self::Package(why) => write!(f, "package: {why}"),
            Self::Server(why) => write!(f, "server: {why}"),
            Self::Io(path, err) => write!(f, "{}: {err}", path.display()),
            Self::Check(why) => f.write_str(why),
            Self::NotBuilt(what) => write!(f, "{what} is not built yet"),
        }
    }
}

impl std::error::Error for EnvError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(_, err) => Some(err),
            _ => None,
        }
    }
}

fn var(name: &'static str, what: &'static str) -> Result<PathBuf, EnvError> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or(EnvError::Var(name, what))
}

/// The query file of `tier`, as text.
fn query_file(root: &Path, tier: &Tier) -> Result<String, EnvError> {
    match tier.queries {
        QuerySet::CnpgDefault => {
            let commit_file = root.join(queries::COMMIT_FILE);
            let text = fs::read_to_string(&commit_file)
                .map_err(|err| EnvError::Io(commit_file.clone(), err))?;
            let commit = queries::commit(&text).map_err(EnvError::Cnpg)?;
            let repo = var("CNPG_REPO", "a cloudnative-pg checkout")?;
            let map = queries::config_map(&repo, commit).map_err(EnvError::Cnpg)?;
            queries::queries(&map).map_err(EnvError::Cnpg)
        }
        QuerySet::Generated { .. } => Err(EnvError::NotBuilt("the generated query set")),
    }
}

/// A free TCP port on 127.0.0.1, as the integration tests take one.
fn free_port() -> Result<u16, EnvError> {
    let what = PathBuf::from("127.0.0.1:0");
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .map_err(|err| EnvError::Io(what, err))
}

/// Writes `text` to `path` with `mode`, whatever the umask: pg_argus refuses
/// a query file, or its directory, that the group or others can write.
fn write_file(path: &Path, text: &str, mode: u32) -> Result<(), EnvError> {
    fs::write(path, text)
        .and_then(|()| fs::set_permissions(path, fs::Permissions::from_mode(mode)))
        .map_err(|err| EnvError::Io(path.to_owned(), err))
}

/// Reads `read` every `poll` until an export newer than the first read has
/// arrived and no request came for `settle`, so that every request of that
/// export is in; gives up after `bound`, or at SIGINT or SIGTERM. Whether
/// the export arrived.
pub fn wait_for_export(
    mut read: impl FnMut() -> Stats,
    bound: Duration,
    settle: Duration,
    poll: Duration,
) -> bool {
    let started = Instant::now();
    let first = read();
    let mut last = first;
    let mut quiet_since: Option<Instant> = None;
    while started.elapsed() < bound {
        if !crate::interrupt::sleep(poll) {
            break;
        }
        let now = read();
        if now.exports > first.exports {
            match quiet_since {
                Some(since) if now.requests == last.requests => {
                    if since.elapsed() >= settle {
                        return true;
                    }
                }
                _ => quiet_since = Some(Instant::now()),
            }
        }
        last = now;
    }
    last.exports > first.exports
}

/// What the receiver got while the harness waited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Exports {
    /// From the start of the arm to the first export, when one came.
    pub first_after: Option<Duration>,
    /// How long the harness waited.
    pub window: Duration,
    /// The receiver's state at the end of the window.
    pub stats: Stats,
}

/// The environment of a run. Dropping it stops the server.
pub struct Environment {
    server: Server,
    receiver: Receiver,
    reply: Arc<Mutex<Reply>>,
    self_metrics: Arc<Mutex<SelfMetrics>>,
    history: Arc<Mutex<History>>,
    ledger: Arc<Mutex<Ledger>>,
    base_conf: String,
    settings: Settings,
    databases: Vec<String>,
    package: Package,
    arm: Option<Arm>,
    started: Option<Instant>,
}

impl fmt::Debug for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Environment")
            .field("server", &self.server)
            .field("receiver", &self.receiver)
            .field("arm", &self.arm)
            .finish_non_exhaustive()
    }
}

impl Environment {
    /// Builds the environment of `tier` under the workspace `root`, with the
    /// server's data in `data_dir`, which must be absent or empty. The
    /// server is left running without pg_argus.
    pub fn build(root: &Path, tier: &Tier, data_dir: &Path) -> Result<Self, EnvError> {
        if tier.tables < PGBENCH_TABLES {
            return Err(EnvError::Check(format!(
                "a tier needs at least the {PGBENCH_TABLES} tables of pgbench per database, not {}",
                tier.tables
            )));
        }
        let pg_config = var("PG_ARGUS_PG_CONFIG", "the pg_config of the server")?;
        let query_text = query_file(root, tier)?;

        let version = run(Command::new(&pg_config).arg("--version")).map_err(EnvError::Server)?;
        let major = package::major(&version).ok_or_else(|| {
            EnvError::Server(format!("{}: version {version:?}", pg_config.display()))
        })?;
        let bin = PathBuf::from(
            run(Command::new(&pg_config).arg("--bindir"))
                .map_err(EnvError::Server)?
                .trim(),
        );
        let package = package::build(root, &pg_config, major, &package::out_dir(root, major))
            .map_err(EnvError::Package)?;

        let stress = data_dir.join("stress");
        let server = Server::init(&bin, data_dir, &stress.join("server.log"), free_port()?)
            .map_err(EnvError::Server)?;
        fs::create_dir(&stress)
            .and_then(|()| fs::set_permissions(&stress, fs::Permissions::from_mode(0o755)))
            .map_err(|err| EnvError::Io(stress.clone(), err))?;
        let metrics_file = stress.join("queries.yaml");
        conf::check_list_path(&metrics_file).map_err(EnvError::Check)?;
        write_file(&metrics_file, &query_text, 0o644)?;

        let reply = Arc::new(Mutex::new(Reply::Status(200)));
        let answer = Arc::clone(&reply);
        let prefix = conf::METRIC_PREFIX;
        let history = Arc::new(Mutex::new(History::new(prefix)));
        let answered = Arc::clone(&history);
        let mut new_ledger = Ledger::new(prefix);
        new_ledger.set_query_metrics(delivery::query_metrics(
            prefix,
            &[query_text.as_bytes(), delivery::BUILTIN_QUERIES.as_bytes()],
        ));
        let ledger = Arc::new(Mutex::new(new_ledger));
        let delivered = Arc::clone(&ledger);
        let self_metrics = Arc::new(Mutex::new(SelfMetrics::default()));
        let observed = Arc::clone(&self_metrics);
        let receiver = Receiver::start_on(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            move |_, request| {
                let reply = *answer.lock().unwrap_or_else(PoisonError::into_inner);
                answered
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .record(request, reply, Instant::now(), SystemTime::now());
                if history::accepted(reply) {
                    delivered
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .record(request);
                }
                reply
            },
            move |arrival| {
                let arrived = Instant::now();
                observed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .observe(arrival.request, arrival.started, arrived);
            },
        )
        .map_err(|err| EnvError::Io(PathBuf::from("the OTLP receiver"), err))?;

        let conf_path = data_dir.join("postgresql.conf");
        let base_conf =
            fs::read_to_string(&conf_path).map_err(|err| EnvError::Io(conf_path, err))?;
        let settings = Settings {
            library_dir: package.library_dir.clone(),
            port: server.port(),
            max_connections: conf::max_connections(tier),
            metrics_file,
            control_file: None,
            otlp_endpoint: receiver.base_url(),
            interval_s: tier.interval_s,
            limits: tier.limits.clone(),
            metric_prefix: prefix.to_owned(),
        };
        let databases = (1..=tier.databases)
            .map(|n| format!("stress_{n}"))
            .collect();
        // From here on, a step that fails drops `env`, which stops the server.
        let mut env = Self {
            server,
            receiver,
            reply,
            self_metrics,
            history,
            ledger,
            base_conf,
            settings,
            databases,
            package,
            arm: None,
            started: None,
        };
        env.start(Arm::Without)?;
        env.create_databases(tier.tables)?;
        Ok(env)
    }

    fn create_databases(&self, tables: u32) -> Result<(), EnvError> {
        let server = &self.server;
        let mut grant = format!("GRANT CONNECT ON DATABASE {}", server::SUPERUSER);
        let mut statements = vec![format!(
            "CREATE ROLE {} NOLOGIN IN ROLE pg_monitor",
            conf::ROLE
        )];
        for database in &self.databases {
            statements.push(format!("CREATE DATABASE {database}"));
            grant.push_str(", ");
            grant.push_str(database);
        }
        grant.push_str(" TO ");
        grant.push_str(conf::ROLE);
        statements.push(grant);
        server
            .psql(server::SUPERUSER, &statements)
            .map_err(EnvError::Server)?;
        let extra: Vec<String> = (1..=tables.saturating_sub(PGBENCH_TABLES))
            .map(|n| format!("CREATE TABLE extra_{n} (id integer PRIMARY KEY, value text)"))
            .collect();
        for database in &self.databases {
            run(server
                .client("pgbench")
                .args(["-i", "-s", "1", "-q"])
                .arg(database))
            .map_err(EnvError::Server)?;
            if !extra.is_empty() {
                server.psql(database, &extra).map_err(EnvError::Server)?;
            }
        }
        Ok(())
    }

    /// Writes the configuration of `arm` and starts the server.
    pub fn start(&mut self, arm: Arm) -> Result<(), EnvError> {
        let path = self.server.data_dir().join("postgresql.conf");
        let text = conf::postgresql_conf(&self.base_conf, arm, &self.settings);
        fs::write(&path, text).map_err(|err| EnvError::Io(path, err))?;
        // A new server: its series and self-metrics counters start again.
        self.receiver.restart();
        self.self_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .restart();
        self.server.start().map_err(EnvError::Server)?;
        self.arm = Some(arm);
        self.started = Some(Instant::now());
        Ok(())
    }

    /// Starts the history of the exports, for the faults.
    pub fn enable_history(&self) {
        self.history
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .enable();
    }

    /// `read` of the history of the exports so far, under its lock.
    pub fn with_history<T>(&self, read: impl FnOnce(&History) -> T) -> T {
        read(&self.history.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// A copy of the history of the exports so far.
    pub fn history(&self) -> History {
        self.history
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every export that the receiver accepted so far, as the delivery
    /// check reads it.
    pub fn delivery_counts(&self) -> Vec<Count> {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .counts()
    }

    /// Points accepted so far of an export older than the one being
    /// received.
    pub fn late_points(&self) -> u64 {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .late()
    }

    /// The time of the latest export accepted, in nanoseconds since the Unix
    /// epoch.
    pub fn latest_export_ns(&self) -> Option<u64> {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .latest_time()
    }

    /// The distinct series accepted so far that `argus_self_series` counts.
    pub fn series_seen(&self) -> u64 {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .distinct_series()
    }

    /// From the next start, runs the server under strace with its files in
    /// `dir` (S2); `None` starts it without.
    pub fn set_trace(&mut self, dir: Option<PathBuf>) {
        self.server.set_trace(dir);
    }

    /// Every backend of the server restarted, after a crash: its series and
    /// self-metrics counters start again.
    pub fn backends_restarted(&self) {
        self.receiver.restart();
        self.self_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .restart();
    }

    /// A fault stopped the server ([`server::Server::stop_by`]).
    pub fn stopped_by_fault(&mut self) {
        self.server.stopped();
        self.arm = None;
        self.started = None;
    }

    /// When the running arm started.
    pub fn started(&self) -> Option<Instant> {
        self.started
    }

    /// Writes the query file of the positive controls, `text`, and lists it
    /// in `pg_argus.metrics_files` from the next start; `None` removes it.
    /// The controls are for the checks of the measurements only, never in a
    /// comparison run.
    pub fn set_controls(&mut self, text: Option<&str>) -> Result<(), EnvError> {
        let path = self.settings.metrics_file.with_file_name("controls.yaml");
        match text {
            Some(text) => {
                conf::check_list_path(&path).map_err(EnvError::Check)?;
                write_file(&path, text, 0o644)?;
                self.settings.control_file = Some(path);
            }
            None => self.settings.control_file = None,
        }
        Ok(())
    }

    /// Starts a window of the self-metrics that the receiver gets.
    pub fn reset_self_metrics(&self) {
        self.self_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reset();
    }

    /// The self-metrics figures of the window so far, and the rise of
    /// `argus_self_query_runs_total` of the query `query` with outcome `ok`.
    pub fn self_metrics(&self, query: &str) -> (selfmetrics::Figures, f64) {
        let state = self
            .self_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let ok_runs = state.rise(selfmetrics::RUNS, |attributes| {
            let has =
                |key: &str, value: &str| attributes.iter().any(|(k, v)| k == key && v == value);
            has("query", query) && has("outcome", "ok")
        });
        (state.figures(), ok_runs)
    }

    /// A copy of the self-metrics state of the window so far.
    pub fn self_metrics_state(&self) -> SelfMetrics {
        self.self_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Stops the server.
    pub fn stop(&mut self) -> Result<(), EnvError> {
        self.server.stop().map_err(EnvError::Server)?;
        self.arm = None;
        self.started = None;
        Ok(())
    }

    /// The arm running, if the server runs.
    pub fn arm(&self) -> Option<Arm> {
        self.arm
    }

    /// The server.
    pub fn server(&self) -> &Server {
        &self.server
    }

    /// The databases of the tier, in creation order.
    pub fn databases(&self) -> &[String] {
        &self.databases
    }

    /// The configuration that both arms share.
    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// The package that the server loads.
    pub fn package(&self) -> &Package {
        &self.package
    }

    /// The OTLP receiver.
    pub fn receiver(&self) -> &Receiver {
        &self.receiver
    }

    /// How the receiver answers from now on.
    pub fn set_reply(&self, reply: Reply) {
        *self.reply.lock().unwrap_or_else(PoisonError::into_inner) = reply;
    }

    /// `pg_argus.export_interval`.
    pub fn export_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.settings.interval_s))
    }

    /// `pg_argus.default_interval`, the interval of every query: the tier's,
    /// which the export interval shares.
    pub fn query_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.settings.interval_s))
    }

    /// Tables of the public schema of each database, and how many of them are
    /// `pgbench_*`.
    pub fn tables(&self) -> Result<Vec<(String, u64, u64)>, EnvError> {
        let count = "SELECT count(*) || ' ' || count(*) FILTER (WHERE tablename LIKE 'pgbench\\_%') \
                     FROM pg_catalog.pg_tables WHERE schemaname = 'public'";
        self.databases
            .iter()
            .map(|database| {
                let out = self
                    .server
                    .psql(database, &[count])
                    .map_err(EnvError::Server)?;
                let mut numbers = out.split_whitespace().map(str::parse::<u64>);
                match (numbers.next(), numbers.next()) {
                    (Some(Ok(all)), Some(Ok(pgbench))) => Ok((database.clone(), all, pgbench)),
                    _ => Err(EnvError::Server(format!("{database}: table count {out:?}"))),
                }
            })
            .collect()
    }

    /// Waits for the next export to arrive whole, at most 2 export
    /// intervals; whether it came.
    pub fn wait_for_next_export(&self) -> bool {
        wait_for_export(
            || self.receiver.stats(),
            self.export_interval().saturating_mul(2),
            Duration::from_millis(500),
            Duration::from_millis(100),
        )
    }

    /// Waits `window` from `started`, the start of the arm, and returns what
    /// the receiver got.
    pub fn wait_for_exports(&self, started: Instant, window: Duration) -> Exports {
        let poll = Duration::from_millis(100);
        let mut first_after = None;
        while started.elapsed() < window {
            if first_after.is_none() && self.receiver.stats().exports > 0 {
                first_after = Some(started.elapsed());
            }
            if !crate::interrupt::sleep(poll.min(window.saturating_sub(started.elapsed()))) {
                break;
            }
        }
        let stats = self.receiver.stats();
        if first_after.is_none() && stats.exports > 0 {
            first_after = Some(started.elapsed());
        }
        Exports {
            first_after,
            window,
            stats,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        reason = "the counts of a test are small"
    )]

    use super::*;

    fn stats(exports: u64, requests: u64) -> Stats {
        Stats {
            exports,
            requests,
            ..Stats::default()
        }
    }

    #[test]
    fn waits_for_next_export() {
        let ms = Duration::from_millis;
        // Export 4 comes at the 5th read, its requests until the 8th.
        let mut reads = 0_u64;
        let mut last = Stats::default();
        let arrived = wait_for_export(
            || {
                reads += 1;
                last = match reads {
                    1..=4 => stats(3, 10),
                    5..=7 => stats(4, 10 + reads),
                    _ => stats(4, 17),
                };
                last
            },
            ms(2000),
            ms(20),
            ms(1),
        );
        assert!(arrived);
        assert_eq!(last, stats(4, 17));
        assert!(reads > 8, "{reads} reads");

        // No export: gives up after the bound.
        let started = Instant::now();
        let arrived = wait_for_export(|| stats(3, 10), ms(50), ms(5), ms(1));
        assert!(!arrived);
        assert!(started.elapsed() >= ms(50));
    }
}
