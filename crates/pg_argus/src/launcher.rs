//! Launcher process (design sections 3.1 and 3.2).
#![expect(
    unsafe_code,
    reason = "signal handlers, timeouts, catalogs and the latch of PostgreSQL"
)]

mod catalog;
pub(crate) mod export;
mod fs;
mod runs;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString, c_int};
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use argus_core::clock::Mono;
use argus_core::convert::LabelSet;
use argus_core::definition::{self as definition, CompileOptions, Disabled, QueryFile};
use argus_core::files::{FileSet, QueryTable};
use argus_core::pattern::Pattern;
use argus_core::plan::{
    self, Connect, Job, LeftOut, Plan, Reported, Schedule, Settings, SkipReason, Start,
};
use argus_core::result::{RunResult, SampleValue, Series};
use argus_core::selfmetrics::{self as selfm, Table};
use argus_core::snapshot::{Applied, EntryKey, QueryDef, Snapshot};
use argus_core::wire::{JobDef, JobResult, Outcome, RunDef, RunLimits, SkipReason as WireSkip};
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::pg_sys::panic::CaughtError;
use pgrx::prelude::*;

use crate::hooks::launcher as hooks;
use crate::selfmetrics::{self, Builtins, Endpoints, Inputs, JobStats, Rounds};
use crate::{exporter, guc, shmem, signals};
pub(crate) use catalog::Catalogs;
use export::ExportState;
use runs::{Event, Finished, Runs};

pub(crate) const NAME: &str = "pg_argus launcher";

const RESTART: Duration = Duration::from_secs(10);

pub(crate) const ROUND_TIMEOUT: Duration = Duration::from_millis(100);

pub(crate) fn register_launcher() {
    hooks::init();
    BackgroundWorkerBuilder::new(NAME)
        .set_library("pg_argus")
        .set_function("pg_argus_launcher_main")
        // It also sets the start time to RecoveryFinished, so the start time
        // comes after it.
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(Some(RESTART))
        .load();
}

/// `SIG_IGN` on Linux.
const SIG_IGN: usize = 1;

/// A worker starts with signals blocked, so unblocking them last leaves no
/// moment with the handlers of `BackgroundWorkerMain`.
fn install_signals() {
    // SAFETY: SIG_IGN is the value 1, which sigaction takes as "ignore". A
    // function pointer that is not null is a valid value of the type; this
    // one is handed to sigaction and never called.
    let ignore = unsafe { std::mem::transmute::<usize, pg_sys::pqsigfunc>(SIG_IGN) };
    // SAFETY: called at the start of the worker, on its only thread, while
    // signals are still blocked. Both handlers have the signature of
    // pqsigfunc for this major.
    unsafe {
        pg_sys::pqsignal_be(signals::SIGTERM, hooks::sigterm_handler());
        pg_sys::pqsignal_be(signals::SIGHUP, Some(signals::on_config_reload));
        pg_sys::pqsignal_be(signals::SIGINT, ignore);
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// The timeouts of the server are set to 0, as the autovacuum launcher does:
/// `transaction_timeout` would end the process with FATAL during a long round.
fn connect() {
    // SAFETY: once, in a worker registered with a database connection; no
    // database and no user.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(std::ptr::null(), std::ptr::null(), 0);
    }
    if hooks::keep_timeouts() {
        return;
    }
    for name in [
        c"statement_timeout",
        c"lock_timeout",
        c"idle_in_transaction_session_timeout",
        c"transaction_timeout",
    ] {
        // SAFETY: settings of every supported major; the override source and
        // the superuser context let the value stand over the files at
        // every reload.
        unsafe {
            pg_sys::SetConfigOption(
                name.as_ptr(),
                c"0".as_ptr(),
                pg_sys::GucContext::PGC_SUSET,
                pg_sys::GucSource::PGC_S_OVERRIDE,
            );
        }
    }
}

/// Does what `StatementCancelHandler` does, inside `handle_sig_alarm`: a lock
/// wait wakes on the latch and its interrupt check raises the cancel.
unsafe extern "C-unwind" fn round_timed_out() {
    // SAFETY: signal-handler context. It writes two sig_atomic_t flags and
    // sets the process's own latch, which is async-signal safe; it allocates
    // nothing and sets no jump point.
    unsafe {
        if !pg_sys::proc_exit_inprogress {
            (&raw mut pg_sys::InterruptPending).write_volatile(1);
            (&raw mut pg_sys::QueryCancelPending).write_volatile(1);
        }
        signals::set_latch(pg_sys::MyLatch);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failure {
    pub(crate) code: PgSqlErrorCode,
    pub(crate) message: String,
    /// A 57014 with the round timeout fired is a lock wait that it ended.
    pub(crate) timed_out: bool,
}

impl Failure {
    fn from_caught(caught: &CaughtError) -> Failure {
        let report = crate::caught_report(caught);
        Failure {
            code: report.sql_error_code(),
            message: report.message().to_owned(),
            timed_out: false,
        }
    }

    pub(crate) fn is_timeout(&self) -> bool {
        self.timed_out && self.code == PgSqlErrorCode::ERRCODE_QUERY_CANCELED
    }
}

struct RoundTimer {
    id: pg_sys::TimeoutId::Type,
}

impl RoundTimer {
    /// Called once: `RegisterTimeout` raises FATAL beyond ten user timeouts.
    fn register() -> RoundTimer {
        // SAFETY: on the process's only thread, after InitializeTimeouts,
        // which BackgroundWorkerMain ran; the handler only sets flags.
        let id = unsafe {
            pg_sys::RegisterTimeout(pg_sys::TimeoutId::USER_TIMEOUT, Some(round_timed_out))
        };
        RoundTimer { id }
    }

    /// After the body, as in the autovacuum launcher: disable the timeout so
    /// that it cannot fire again, clear a cancel that no check took, abort.
    #[expect(
        clippy::result_large_err,
        reason = "the caught error moves out unchanged: boxing it would allocate before the abort releases what the ERROR held"
    )]
    fn run<T>(&self, body: impl FnOnce() -> T) -> Result<T, Failure> {
        let millis = c_int::try_from(ROUND_TIMEOUT.as_millis()).unwrap_or(c_int::MAX);
        // SAFETY: the timeout was registered by this process.
        unsafe { pg_sys::enable_timeout_after(self.id, millis) };
        let body = AssertUnwindSafe(body);
        let result = PgTryBuilder::new(move || {
            let body = body;
            // SAFETY: outside a transaction, on the process's only thread.
            unsafe {
                pg_sys::SetCurrentStatementStartTimestamp();
                pg_sys::StartTransactionCommand();
            }
            let value = (body.0)();
            // SAFETY: in the transaction started above.
            unsafe { pg_sys::CommitTransactionCommand() };
            Ok(value)
        })
        // This crate copies the ERROR after the abort, which releases what it
        // held; pgrx's own copy, before it, can only fail with a FATAL.
        .catch_others(Err)
        .execute();
        // SAFETY: the timeout is this process's; the flag is a sig_atomic_t
        // that the handler can no longer set once the timeout is disabled.
        let fired = unsafe {
            pg_sys::disable_timeout(self.id, true);
            (&raw mut pg_sys::QueryCancelPending).write_volatile(0);
            pg_sys::get_timeout_indicator(self.id, true)
        };
        result.map_err(|caught| {
            // SAFETY: the ERROR was caught at the top of the round, so no
            // PostgreSQL code is running; the abort works in every
            // transaction state, also none, and releases what the ERROR left:
            // locks, buffers, LWLocks.
            unsafe { pg_sys::AbortCurrentTransaction() };
            shmem::release_after_caught_error();
            let mut failure = Failure::from_caught(&caught);
            failure.timed_out = fired;
            failure
        })
    }
}

/// Waits on the latch for at most `timeout`, without sleeping when work is
/// pending: a wait inside PostgreSQL may have consumed the latch of a signal.
fn sleep(timeout: Duration) {
    check();
    let timeout = if pending() { Duration::ZERO } else { timeout };
    // A signal sets the latch, so the check after the wait takes it at once.
    hooks::wait_begins();
    crate::wait::latch_wait(Some(timeout), pg_sys::PG_WAIT_EXTENSION);
    hooks::wait_ends();
    check();
}

/// An interrupt check after each piece of work: a result, a start, a reload, an
/// encoded request. Each is short, so the launcher checks at least every 100 ms
/// (design section 3.1).
fn check() {
    if hooks::checks_interrupts() {
        hooks::checked();
        absorb_barrier();
        pgrx::check_for_interrupts();
    }
}

/// A barrier whose `InterruptPending` an earlier `ProcessInterrupts` cleared: the
/// round's cancel raises its ERROR before the barrier's turn (postgres.c:3414 and
/// 3532 on 18.7, 3489 and 3607 on 19.0), and no later `CHECK_FOR_INTERRUPTS` sees
/// it. The autovacuum launcher reads the flag itself in the same way
/// (autovacuum.c:777, 821 on 19.0).
fn absorb_barrier() {
    if barrier_pending() {
        // SAFETY: outside a critical section, on the process's only thread, as
        // `ProcessMainLoopInterrupts` calls it (interrupt.c:36).
        unsafe { pg_sys::ProcessProcSignalBarrier() };
    }
}

fn barrier_pending() -> bool {
    // SAFETY: a sig_atomic_t that the SIGUSR1 handler sets; a plain load.
    unsafe { (&raw const pg_sys::ProcSignalBarrierPending).read_volatile() != 0 }
}

/// Whether a signal or a request left work that its latch may no longer
/// announce: a reload, or an interrupt that no check has taken yet.
fn pending() -> bool {
    // SAFETY: sig_atomic_t flags that signal handlers set; reading them is a
    // plain load.
    let (reload, interrupt) = unsafe {
        (
            (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0,
            (&raw const pg_sys::InterruptPending).read_volatile() != 0,
        )
    };
    reload || ((interrupt || barrier_pending()) && hooks::checks_interrupts()) || hooks::pending()
}

/// Self-metric series that planning reserves per job (design section 6.9).
const SELF_SERIES_PER_JOB: u64 = selfmetrics::SERIES_PER_JOB;

/// The SQL built-ins of design section 6.10.
const BUILTIN_FILE: &[u8] = include_bytes!("builtin.yaml");

/// The built-in whose failed run reports -1, as CNPG does.
const SYNC_REPLICAS: &str = "builtin_sync_replicas";

/// A condition of the role, held with the role that it was logged for (design
/// section 10.2): `Some(true)` when it starts for `role`, `Some(false)` when it
/// clears for the same role. A change of the role ends the condition of the
/// old one without a line; `holds` is `None` when the round cannot tell.
fn held(held: &mut Option<CString>, role: &CStr, holds: Option<bool>) -> Option<bool> {
    if held.as_deref().is_some_and(|h| h != role) {
        *held = None;
    }
    match (held.is_some(), holds?) {
        (false, true) => {
            *held = Some(role.to_owned());
            Some(true)
        }
        (true, false) => {
            *held = None;
            Some(false)
        }
        _ => None,
    }
}

fn bump<K: Ord>(map: &mut BTreeMap<K, u64>, key: K) {
    let count = map.entry(key).or_default();
    *count = count.saturating_add(1);
}

fn unix_seconds() -> f64 {
    let nanos = runs::unix_nanos();
    #[expect(clippy::cast_precision_loss, reason = "a sample is a float")]
    let seconds = nanos as f64 / 1e9;
    seconds
}

fn sqlstate_text(outcome: Outcome) -> String {
    match outcome {
        Outcome::Error { sqlstate } => format!("error (SQLSTATE {})", selfm::sqlstate(sqlstate)),
        other => outcome_name(other).to_owned(),
    }
}

fn patterns(entries: Vec<String>) -> Vec<Pattern> {
    entries
        .iter()
        .filter_map(|e| Pattern::new(e).ok())
        .collect()
}

fn usize_of(n: u32) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn plan_settings() -> Settings {
    Settings {
        default_database: guc::text(&guc::DEFAULT_DATABASE)
            .to_string_lossy()
            .into_owned(),
        exclude_queries: patterns(guc::list_of(&guc::EXCLUDE_QUERIES)),
        exclude_databases: patterns(guc::list_of(&guc::EXCLUDE_DATABASES)),
        max_databases: usize_of(guc::count(&guc::MAX_DATABASES)),
        query_intervals: guc::query_intervals()
            .into_iter()
            .filter_map(|(p, i)| Some((Pattern::new(&p).ok()?, i)))
            .collect(),
        default_interval: guc::seconds(&guc::DEFAULT_INTERVAL),
        max_series_total: u64::from(guc::count(&guc::MAX_SERIES_TOTAL)),
        self_series_per_job: SELF_SERIES_PER_JOB,
    }
}

/// The limits and the role of a run, as the settings are when it starts.
fn run_def(database: &str, jobs: Vec<JobDef>) -> RunDef {
    RunDef {
        database: database.to_owned(),
        role: guc::text(&guc::ROLE).to_string_lossy().into_owned(),
        application_name: guc::text(&guc::APPLICATION_NAME)
            .to_string_lossy()
            .into_owned(),
        limits: RunLimits {
            query_timeout: guc::millis(&guc::QUERY_TIMEOUT),
            lock_timeout: guc::millis(&guc::LOCK_TIMEOUT),
            run_budget: guc::millis(&guc::COLLECTOR_RUN_BUDGET),
            max_rows: u64::from(guc::count(&guc::MAX_ROWS_PER_QUERY)),
            max_bytes: u64::from(guc::count(&guc::MAX_BYTES_PER_QUERY)),
            max_series: u64::from(guc::count(&guc::MAX_SERIES_PER_QUERY)),
            max_label_len: u64::from(guc::count(&guc::MAX_LABEL_VALUE_LENGTH)),
        },
        jobs,
    }
}

fn reads_settings(sql: &str) -> bool {
    let sql = sql.to_ascii_lowercase();
    sql.contains("pg_settings") || sql.contains("pg_show_all_settings")
}

fn outcome_name(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Ok => "ok",
        Outcome::Error { .. } => "error",
        Outcome::Timeout { .. } => "timeout",
        Outcome::Capped => "capped",
        Outcome::Denied => "denied",
        Outcome::Skipped(WireSkip::RunBudget) => "skipped run_budget",
        Outcome::Skipped(WireSkip::Superuser) => "skipped superuser",
    }
}

pub(crate) struct Launcher {
    timer: RoundTimer,
    acl_ready: bool,
    failing: bool,
    failed_rounds: u64,
    last: Option<Catalogs>,
    /// The role logged as missing, until it exists or the role changes.
    missing_role: Option<CString>,
    /// The role logged without the privileges of `pg_monitor`, until it has
    /// them or the role changes.
    no_monitor: Option<CString>,
    /// The role logged as a superuser, until it is none or the role changes.
    superuser: Option<CString>,
    files: FileSet,
    table: QueryTable,
    schedule: Schedule,
    jobs: Vec<Job>,
    snapshot: Snapshot,
    builtin: Option<QueryFile>,
    self_table: Table,
    builtin_table: Table,
    prefix: String,
    stats: BTreeMap<(String, String), JobStats>,
    loads: BTreeMap<(String, &'static str), u64>,
    duplicates: u64,
    rounds: Rounds,
    text_replaced: u64,
    endpoints: Endpoints,
    generation: u64,
    /// A collector found the role a superuser: plan again at once.
    replan: bool,
    seen: export::Counts,
    last_export_success: Option<f64>,
    runs: Runs,
    epoch: u64,
    export: ExportState,
    /// Databases whose collector ended before it connected, with the last
    /// start there: one run per plan interval until one connects.
    denied: BTreeMap<String, Mono>,
    /// The last outcome of each job, by (query, database).
    outcomes: BTreeMap<(String, String), &'static str>,
    /// The targets that planning left out, as last logged.
    left_out: Reported<LeftOut>,
    /// The queries that get no metric, as last logged.
    disabled: Reported<(String, Disabled)>,
}

impl Launcher {
    fn new(timer: RoundTimer, epoch: u64) -> Launcher {
        let mut loads = BTreeMap::new();
        let builtin = match definition::parse_file(BUILTIN_FILE) {
            Ok(file) => {
                loads.insert(("builtin".to_owned(), "ok"), 1);
                Some(file)
            }
            Err(error) => {
                loads.insert(("builtin".to_owned(), "error"), 1);
                logged(|| log!("pg_argus: the built-in queries do not load: {error}"));
                None
            }
        };
        let prefix = guc::text(&guc::METRIC_PREFIX)
            .to_string_lossy()
            .into_owned();
        Launcher {
            timer,
            acl_ready: false,
            failing: false,
            failed_rounds: 0,
            last: None,
            missing_role: None,
            no_monitor: None,
            superuser: None,
            files: FileSet::new(),
            table: QueryTable::new(),
            schedule: Schedule::new(usize_of(guc::count(&guc::MAX_COLLECTORS))),
            jobs: Vec::new(),
            snapshot: Snapshot::new(usize_of(guc::count(&guc::MAX_SERIES_TOTAL))),
            builtin,
            self_table: Table::new(&selfm::self_descs(), ""),
            builtin_table: Table::new(&selfm::builtin_descs(&prefix), "builtin:"),
            prefix,
            stats: BTreeMap::new(),
            loads,
            duplicates: 0,
            rounds: Rounds::default(),
            text_replaced: 0,
            endpoints: Endpoints::of(&exporter::resolve()),
            // The block keeps it across a launcher restart.
            generation: shmem::processes().generation,
            replan: false,
            seen: export::Counts::default(),
            last_export_success: None,
            runs: Runs::default(),
            epoch,
            export: ExportState::new(epoch, Mono::now()),
            denied: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            left_out: Reported::new(),
            disabled: Reported::new(),
        }
    }

    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "planning reads it; only the tests do so far")
    )]
    pub(crate) fn last(&self) -> Option<&Catalogs> {
        self.last.as_ref()
    }

    /// What the export tick encodes.
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "only the test hooks read it")
    )]
    pub(crate) fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "only the test hooks read them")
    )]
    pub(crate) fn jobs(&self) -> &[Job] {
        &self.jobs
    }

    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "only the test hooks read them")
    )]
    pub(crate) fn outcomes(&self) -> &BTreeMap<(String, String), &'static str> {
        &self.outcomes
    }

    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "only the test hooks read them")
    )]
    pub(crate) fn counters(&self) -> runs::Counters {
        self.runs.counters
    }

    fn round(&mut self) -> Result<Catalogs, Failure> {
        // Step 1 reads files, not catalogs: it runs before the timer.
        let entries: Vec<PathBuf> = guc::list_of(&guc::METRICS_FILES)
            .into_iter()
            .map(PathBuf::from)
            .collect();
        let started = Mono::now();
        let loaded = self.files.refresh(&mut fs::Disk, &entries, started);
        for path in &loaded.loaded {
            self.count_load(path.display().to_string(), "ok");
        }
        for error in &loaded.errors {
            self.count_load(error.path.display().to_string(), "error");
        }
        if loaded.changed {
            self.duplicates = self
                .duplicates
                .saturating_add(self.files.merged().duplicates);
        }
        for error in &loaded.log {
            logged(|| {
                log!(
                    "pg_argus: query file \"{}\" not loaded: {}",
                    error.path.display(),
                    error.reason
                );
            });
        }
        let acl_ready = Cell::new(self.acl_ready);
        check();
        // Its lock wait checks interrupts at every latch wake, and its timer bounds it
        // (section 3.2).
        hooks::wait_begins();
        let result = self.timer.run(|| {
            hooks::in_round();
            if !acl_ready.get() {
                init_acl();
                acl_ready.set(true);
            }
            catalog::read()
        });
        hooks::wait_ends();
        check();
        self.acl_ready = acl_ready.get();
        let ended = Mono::now();
        self.rounds.total = self.rounds.total.saturating_add(1);
        self.rounds.last_ok = result.is_ok();
        self.rounds.last_seconds = ended.saturating_since(started).as_secs_f64();
        if result.is_err() {
            self.rounds.failed = self.rounds.failed.saturating_add(1);
        }
        let ok = result.is_ok();
        let message = result.as_ref().err().map(|f| f.message.clone());
        let unix = runs::unix_nanos();
        shmem::update_status(|s| {
            s.plan_unix_nanos = unix;
            s.plan_mono_nanos = ended.as_nanos();
            s.plan_ok = ok;
            if let Some(message) = &message {
                shmem::set_error(s, unix, message);
            }
        });
        match &result {
            Ok(catalogs) => {
                self.plan(catalogs);
                self.last = Some(catalogs.clone());
                let role = guc::text(&guc::ROLE);
                match held(&mut self.missing_role, &role, Some(catalogs.role.is_none())) {
                    Some(true) => logged(|| {
                        log!(
                            "pg_argus: role \"{}\" does not exist",
                            role.to_string_lossy()
                        );
                    }),
                    Some(false) => logged(|| {
                        log!("pg_argus: role \"{}\" exists now", role.to_string_lossy());
                    }),
                    None => {}
                }
                // A missing role leaves the condition as it is.
                let no_monitor = catalogs.role.as_ref().map(|r| !r.monitor);
                match held(&mut self.no_monitor, &role, no_monitor) {
                    Some(true) => logged(|| {
                        log!(
                            "pg_argus: role \"{}\" does not have the privileges of pg_monitor",
                            role.to_string_lossy()
                        );
                    }),
                    Some(false) => logged(|| {
                        log!(
                            "pg_argus: role \"{}\" has the privileges of pg_monitor now",
                            role.to_string_lossy()
                        );
                    }),
                    None => {}
                }
                if std::mem::take(&mut self.failing) {
                    logged(|| {
                        if self.failed_rounds == 1 {
                            log!("pg_argus: planning round succeeded after 1 failed round");
                        } else {
                            log!(
                                "pg_argus: planning round succeeded after {} failed rounds",
                                self.failed_rounds
                            );
                        }
                    });
                }
                self.failed_rounds = 0;
            }
            Err(failure) => {
                self.failed_rounds = self.failed_rounds.saturating_add(1);
                if !self.failing {
                    logged(|| {
                        if failure.is_timeout() {
                            log!("pg_argus: planning round timed out");
                        } else {
                            log!("pg_argus: planning round failed: {}", failure.message);
                        }
                    });
                    self.failing = true;
                }
            }
        }
        result
    }

    /// Step 5 and the snapshot entries of the plan (design sections 6.5, 6.9).
    fn plan(&mut self, catalogs: &Catalogs) {
        let now = Mono::now();
        let options = CompileOptions {
            prefix: guc::text(&guc::METRIC_PREFIX)
                .to_string_lossy()
                .into_owned(),
            exclude_metrics: patterns(guc::list_of(&guc::EXCLUDE_METRICS)),
            max_labels: usize_of(guc::count(&guc::MAX_LABELS_PER_SERIES)),
        };
        let mut merged = self.files.merged();
        if guc::BUILTIN_METRICS.get()
            && let Some(file) = &self.builtin
        {
            // A query file that defines the same key replaces the built-in.
            for (key, query) in &file.queries {
                merged
                    .queries
                    .entry(key.clone())
                    .or_insert_with(|| query.clone());
            }
        }
        if options.prefix != self.prefix {
            self.builtin_table = Table::new(&selfm::builtin_descs(&options.prefix), "builtin:");
            self.prefix.clone_from(&options.prefix);
        }
        let mut diff = self.table.reload(&merged, &options);
        let disabled = std::mem::take(&mut diff.disabled);
        let still: BTreeSet<String> = disabled.iter().map(|(q, _)| q.clone()).collect();
        let changes = self.disabled.update(disabled);
        for (query, why) in &changes.started {
            logged(|| log!("pg_argus: query \"{query}\" is disabled: {why}"));
        }
        // A query that is gone, with its file or from it, clears without a
        // line; one disabled for another reason logs only its new start.
        for (query, _) in &changes.cleared {
            if merged.queries.contains_key(query) && !still.contains(query) {
                logged(|| log!("pg_argus: query \"{query}\" is no longer disabled"));
            }
        }
        let superuser = catalogs.superuser();
        let role = guc::text(&guc::ROLE);
        match held(&mut self.superuser, &role, Some(superuser)) {
            Some(true) => logged(|| {
                log!(
                    "pg_argus: role \"{}\" is a superuser or has the privileges of one: no query runs",
                    role.to_string_lossy()
                );
            }),
            Some(false) => logged(|| {
                log!(
                    "pg_argus: role \"{}\" is no longer a superuser",
                    role.to_string_lossy()
                );
            }),
            None => {}
        }
        let plan = match catalogs.server {
            Some(server) if !superuser && catalogs.role.is_some() => {
                let plan = plan::plan(&self.table, &catalogs.databases, &server, &plan_settings());
                // A round that plans nothing for another reason, which it
                // logs, leaves these as they are.
                let changes = self.left_out.update(plan.left_out.iter().cloned());
                for l in &changes.started {
                    logged(|| {
                        log!(
                            "pg_argus: query \"{}\" is left out of database \"{}\": {}",
                            l.query,
                            l.database,
                            l.reason
                        );
                    });
                }
                for l in &changes.cleared {
                    logged(|| {
                        log!(
                            "pg_argus: query \"{}\" is no longer left out of database \"{}\"",
                            l.query,
                            l.database
                        );
                    });
                }
                plan
            }
            _ => Plan::default(),
        };
        self.schedule
            .set_max_collectors(usize_of(guc::count(&guc::MAX_COLLECTORS)));
        self.schedule.set_plan(&plan.jobs, now);
        self.schedule.run_once(diff.run_once(), now);
        let s = &mut self.snapshot;
        s.set_max_series_total(usize_of(guc::count(&guc::MAX_SERIES_TOTAL)));
        s.set_max_bytes(usize_of(guc::count(&guc::MAX_SNAPSHOT_BYTES)));
        s.set_reserved(usize::try_from(plan.reserved_series).unwrap_or(usize::MAX));
        let planned: BTreeMap<(&str, &str), [u8; 32]> = plan
            .jobs
            .iter()
            .map(|j| ((j.query.as_str(), j.database.as_str()), j.version))
            .collect();
        let table = &self.table;
        s.set_plan(
            plan.jobs
                .iter()
                .filter_map(|job| {
                    let loaded = table.get(&job.query)?;
                    Some((
                        EntryKey::new(job.query.as_str(), job.database.as_str()),
                        Arc::new(QueryDef::new(&loaded.compiled)),
                    ))
                })
                .collect(),
        );
        self.outcomes
            .retain(|(q, d), _| planned.contains_key(&(q.as_str(), d.as_str())));
        self.stats
            .retain(|(q, d), _| planned.contains_key(&(q.as_str(), d.as_str())));
        self.jobs = plan.jobs;
    }

    /// Takes what the collectors sent and starts the runs that are due.
    fn work(&mut self) {
        let now = Mono::now();
        self.runs.enforce(now);
        while let Some(event) = self.runs.next() {
            match event {
                Event::Result(r) => {
                    self.apply(&r.database, &r.job, r.observed_unix_nanos, r.result);
                    hooks::result_released();
                }
                Event::Finished(finished) => self.finish(finished, now),
            }
            check();
        }
        // Time while disabled is no wait for a slot (design sections 4.1, 6.7).
        if !guc::ENABLED.get() {
            self.schedule.pause(now);
            return;
        }
        self.schedule.resume(now);
        let polled = self.schedule.poll(now);
        for skip in polled.skipped {
            let key = (skip.query, skip.database);
            if skip.reason == SkipReason::NoSlot {
                let _ = self.snapshot.fail(
                    &EntryKey::new(key.0.as_str(), key.1.as_str()),
                    &self.version(&key.0),
                );
                self.skip(&key, "no_slot");
                self.outcomes.insert(key, "skipped no_slot");
            } else {
                self.skip(&key, "in_progress");
                self.outcomes.insert(key, "skipped in_progress");
            }
        }
        for start in polled.started {
            self.start(start, now);
            check();
        }
    }

    fn version(&self, query: &str) -> [u8; 32] {
        self.table
            .get(query)
            .map_or([0; 32], |l| l.compiled.fingerprint)
    }

    fn start(&mut self, mut start: Start, now: Mono) {
        let plan_interval = guc::seconds(&guc::PLAN_INTERVAL);
        if let Some(last) = self.denied.get_mut(&start.database) {
            if now.saturating_since(*last) < plan_interval {
                self.schedule.finished(start.id, now);
                return;
            }
            *last = now;
        }
        // Only the versions that the table still holds: a changed query runs
        // again once this run ends.
        let table = &self.table;
        start
            .jobs
            .retain(|(q, v)| table.get(q).is_some_and(|l| l.compiled.fingerprint == *v));
        let jobs: Vec<JobDef> = start
            .jobs
            .iter()
            .filter_map(|(q, _)| {
                let loaded = table.get(q)?;
                Some(JobDef {
                    name: q.clone(),
                    sql: loaded.query.sql.to_string(),
                    predicate: loaded.query.predicate.to_string(),
                    reads_settings: reads_settings(&loaded.query.sql),
                    query: loaded.compiled.clone(),
                })
            })
            .collect();
        if jobs.is_empty() {
            self.schedule.finished(start.id, now);
            return;
        }
        let unchecked = self.last.as_ref().is_some_and(|c| {
            c.databases
                .iter()
                .any(|d| d.name == start.database.as_bytes() && d.connect == Connect::Unknown)
        });
        let def = run_def(&start.database, jobs);
        let database = start.database.clone();
        match self.runs.start(start, &def, unchecked) {
            Ok(()) => hooks::run_started(&database),
            Err(start) => {
                for (q, v) in &start.jobs {
                    let _ = self
                        .snapshot
                        .fail(&EntryKey::new(q.as_str(), start.database.as_str()), v);
                    let key = (q.clone(), start.database.clone());
                    self.skip(&key, "no_slot");
                    self.outcomes.insert(key, "skipped no_slot");
                }
                self.schedule.finished(start.id, now);
            }
        }
    }

    /// Ends a run, and applies the outcomes of the jobs whose result did not
    /// arrive.
    fn finish(&mut self, finished: runs::Finished, now: Mono) {
        let Finished {
            start,
            results,
            observed_unix_nanos,
            connected,
        } = finished;
        self.schedule.finished(start.id, now);
        let database = start.database.as_str();
        let denied = !results.is_empty() && results.iter().all(|r| r.outcome == Outcome::Denied);
        if connected {
            if self.denied.remove(database).is_some() {
                logged(|| {
                    log!("pg_argus: a collector connected to database \"{database}\" again");
                });
            }
        } else if denied && !self.denied.contains_key(database) {
            logged(|| {
                log!(
                    "pg_argus: the collector of database \"{database}\" ended before it connected: the role may lack CONNECT"
                );
            });
            self.denied.insert(database.to_owned(), now);
        }
        for result in results {
            let Some(job) = usize::try_from(result.job)
                .ok()
                .and_then(|j| start.jobs.get(j))
            else {
                continue;
            };
            self.apply(database, job, observed_unix_nanos, result);
            check();
        }
    }

    /// Applies one job's outcome to the snapshot (the table of design
    /// section 6.9).
    fn apply(
        &mut self,
        database: &str,
        (query, version): &(String, [u8; 32]),
        observed_unix_nanos: u64,
        result: JobResult,
    ) {
        if result.outcome == Outcome::Skipped(WireSkip::Superuser) {
            self.replan = true;
        }
        // A result of a version that a reload replaced or removed.
        if self.version(query) != *version {
            return;
        }
        let key = EntryKey::new(query.as_str(), database);
        let mut name = outcome_name(result.outcome);
        let stats = self
            .stats
            .entry((query.clone(), database.to_owned()))
            .or_default();
        let dropped = &result.result.dropped;
        let d = &mut stats.dropped;
        d.conversion = d.conversion.saturating_add(dropped.conversion);
        d.label = d.label.saturating_add(dropped.label);
        d.label_too_long = d.label_too_long.saturating_add(dropped.label_too_long);
        d.duplicate = d.duplicate.saturating_add(dropped.duplicate);
        let capped_series = result.result.capped_series;
        let series = u64::try_from(result.result.series.len()).unwrap_or(u64::MAX);
        self.text_replaced = self.text_replaced.saturating_add(result.text_replaced);
        match result.outcome {
            Outcome::Ok => {
                let applied =
                    self.snapshot
                        .apply(&key, version, observed_unix_nanos, result.result);
                if applied == Applied::Capped {
                    name = "capped";
                    stats.capped = Some(capped_series.unwrap_or(series));
                } else {
                    stats.last_success = Some(unix_seconds());
                }
            }
            Outcome::Skipped(WireSkip::RunBudget) => {}
            Outcome::Error { .. } | Outcome::Timeout { .. } if query == SYNC_REPLICAS => {
                let failed = sync_replicas_failed(&self.table, query);
                let _ = self
                    .snapshot
                    .apply(&key, version, observed_unix_nanos, failed);
            }
            _ => {
                let _ = self.snapshot.fail(&key, version);
            }
        }
        if let Outcome::Capped = result.outcome {
            stats.capped = Some(capped_series.unwrap_or(series));
        }
        match result.outcome {
            Outcome::Skipped(WireSkip::RunBudget) => {
                bump(&mut stats.skips, "run_budget");
            }
            Outcome::Skipped(WireSkip::Superuser) => {
                bump(&mut stats.skips, "superuser");
            }
            _ => {
                bump(&mut stats.runs, name);
                stats.last_duration = Some(result.duration.as_secs_f64());
            }
        }
        if matches!(
            result.outcome,
            Outcome::Error { .. } | Outcome::Timeout { .. } | Outcome::Denied
        ) {
            let message = format!(
                "query \"{query}\" in database \"{database}\": {}",
                sqlstate_text(result.outcome)
            );
            let unix = runs::unix_nanos();
            shmem::update_status(|s| shmem::set_error(s, unix, &message));
        }
        self.outcomes
            .insert((query.clone(), database.to_owned()), name);
    }

    fn count_load(&mut self, source: String, outcome: &'static str) {
        bump(&mut self.loads, (source, outcome));
    }

    fn skip(&mut self, key: &(String, String), reason: &'static str) {
        let stats = self.stats.entry(key.clone()).or_default();
        bump(&mut stats.skips, reason);
    }

    /// The checks of `argus_self_check` (design 10.1), true when one fails.
    fn checks(&self) -> Vec<(&'static str, bool)> {
        let mut checks = vec![("superuser", self.superuser.is_some())];
        let Some(catalogs) = &self.last else {
            return checks;
        };
        let setting = |name: &str| {
            catalogs
                .reported
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.as_str())
        };
        checks.push(("pg_monitor", !catalogs.role.is_some_and(|r| r.monitor)));
        for name in ["track_io_timing", "track_wal_io_timing"] {
            checks.push((name, setting(name) != Some("on")));
        }
        checks.push((
            "track_functions",
            setting("track_functions") == Some("none"),
        ));
        checks
    }

    /// Writes the self-metrics and the launcher's built-ins into the snapshot.
    fn publish(&mut self) {
        let mut intervals: BTreeMap<&str, f64> = BTreeMap::new();
        for job in &self.jobs {
            intervals.insert(&job.query, job.interval.as_secs_f64());
        }
        let c = self.runs.counters;
        let e = self.export.counts();
        let inputs = Inputs {
            jobs: Some(&self.stats),
            intervals: intervals
                .into_iter()
                .map(|(q, i)| (q.to_owned(), i))
                .collect(),
            series: self.snapshot.series_total(),
            loads: Some(&self.loads),
            duplicates: self.duplicates,
            generation: self.generation,
            hash: selfm::config_hash(self.table.iter().map(|(k, l)| (k, &l.compiled.fingerprint))),
            checks: self.checks(),
            exports: [
                ("ok", e.ok),
                ("partial", e.partial),
                ("error", e.error),
                ("skipped", e.skipped),
            ],
            dropped_points: e.dropped_points.saturating_add(shmem::Counters::get(
                &shmem::COUNTERS.get().undelivered,
                shmem::Exporter::Metrics,
            )),
            last_export_success: self.last_export_success,
            starts: [
                ("started", c.started),
                ("no_slot", c.no_slot),
                ("failed", c.failed),
            ],
            deadlines: [("connect", c.deadline_connect), ("run", c.deadline_run)],
            exits: [
                ("0", c.exits.saturating_sub(c.exits_failed)),
                ("1", c.exits_failed),
            ],
            text_replaced: self.text_replaced,
        };
        let points = selfmetrics::self_points(&inputs, &self.endpoints);
        let builtins = if guc::BUILTIN_METRICS.get() && self.superuser.is_none() {
            let last_error = self
                .outcomes
                .values()
                .any(|o| matches!(*o, "error" | "timeout" | "denied"));
            let version = self
                .last
                .as_ref()
                .and_then(|c| c.server)
                .map(|s| (s.version.major, s.version.patch));
            selfmetrics::builtin_points(&Builtins {
                rounds: self.rounds,
                version,
                cluster: &self.endpoints.cluster,
                last_error,
            })
        } else {
            Vec::new()
        };
        let now = runs::unix_nanos();
        let built = self
            .self_table
            .build(points)
            .into_iter()
            .chain(self.builtin_table.build(builtins));
        for b in built {
            self.snapshot.hold(b.key.clone(), Arc::clone(&b.def));
            let _ = self
                .snapshot
                .apply(&b.key, &b.def.fingerprint, now, b.result);
        }
    }

    /// Records an export that ended in this wake, for the status and 10.1.
    fn exported(&mut self) {
        let now = self.export.counts();
        let before = std::mem::replace(&mut self.seen, now);
        let outcome = if now.ok > before.ok {
            self.last_export_success = Some(unix_seconds());
            shmem::ExportOutcome::Ok
        } else if now.partial > before.partial {
            shmem::ExportOutcome::Partial
        } else if now.error > before.error {
            shmem::ExportOutcome::Error
        } else {
            return;
        };
        let unix = runs::unix_nanos();
        shmem::update_status(|s| {
            let [metrics, _] = &mut s.export_unix_nanos;
            *metrics = unix;
            let [metrics, _] = &mut s.export_outcome;
            *metrics = outcome;
        });
    }

    /// The next event besides a signal: a round, a start, a deadline.
    fn next_wake(&self, next_round: Mono) -> Mono {
        [
            Some(next_round),
            self.schedule.next_due().filter(|_| guc::ENABLED.get()),
            self.runs.next_deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(next_round)
    }

    fn run(&mut self) -> ! {
        let mut next_round = Mono::now();
        loop {
            if signals::take_reload() {
                // SAFETY: on the process's only thread, outside a
                // transaction, as every backend does after SIGHUP.
                unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
                self.generation = shmem::new_generation();
                self.export.configure();
                self.endpoints = Endpoints::of(&exporter::resolve());
                hooks::reloaded();
                next_round = Mono::now();
                check();
            }
            // The second check of a changed file is a round of its own.
            if let Some(check) = self.files.next_check() {
                next_round = next_round.min(check);
            }
            if Mono::now() >= next_round {
                // A skipped round is rescheduled, so that the wait does not
                // spin; a reload that enables rounds runs one at once.
                if guc::ENABLED.get() && hooks::rounds_run() {
                    let result = self.round();
                    hooks::round_ended(self, &result);
                    check();
                }
                let interval =
                    hooks::plan_interval().unwrap_or_else(|| guc::seconds(&guc::PLAN_INTERVAL));
                next_round = Mono::now().saturating_add(interval);
                if let Some(check) = self.files.next_check() {
                    next_round = next_round.min(check);
                }
            }
            self.work();
            if std::mem::take(&mut self.replan) {
                next_round = Mono::now();
            }
            // Only the launcher that the block names offers requests: a test
            // launcher may have taken its place.
            self.publish();
            check();
            let export = if shmem::published(self.epoch) {
                let export = self.export.wake(&self.snapshot, Mono::now());
                self.exported();
                check();
                export
            } else {
                None
            };
            hooks::on_wake();
            hooks::observe(self);
            let wake = self.next_wake(next_round).min(export.unwrap_or(next_round));
            sleep(hooks::tick(wake.saturating_since(Mono::now())));
        }
    }
}

/// `sync_replicas{value="observed"}` -1, as CNPG reports a failed count.
fn sync_replicas_failed(table: &QueryTable, query: &str) -> RunResult {
    let metric = table
        .get(query)
        .and_then(|l| {
            l.compiled
                .metrics
                .iter()
                .position(|m| m.name.ends_with("_sync_replicas"))
        })
        .and_then(|i| u32::try_from(i).ok())
        .unwrap_or(0);
    RunResult {
        series: vec![Series {
            metric,
            labels: Arc::new(LabelSet::new(["observed"])),
            value: SampleValue::Number(-1.0),
        }],
        dropped: argus_core::result::Dropped::default(),
        capped_series: None,
    }
}

/// A log write can wait for the storage (section 3.1): the test hooks take
/// its time out of the gaps between two wakes that they bound.
pub(crate) fn logged(write: impl FnOnce()) {
    let start = Mono::now();
    write();
    hooks::logged(Mono::now().saturating_since(start));
}

/// It opens `pg_database`, so it runs under the round timeout.
fn init_acl() {
    if hooks::skip_acl() {
        return;
    }
    hooks::acl_called();
    // SAFETY: in a transaction, after InitPostgres; the caller runs it until
    // it succeeds once, and no more, so each callback is registered once.
    unsafe { pg_sys::initialize_acl() };
}

#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_launcher_main(_arg: pg_sys::Datum) {
    install_signals();
    connect();
    let timer = RoundTimer::register();
    hooks::hold_start();
    let epoch = shmem::launcher_start();
    hooks::started(epoch);
    runs::register_exit();
    Launcher::new(timer, epoch).run()
}
