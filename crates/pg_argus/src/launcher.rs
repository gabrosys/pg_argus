//! Launcher process (design sections 3.1 and 3.2).
//!
//! A static background worker that connects to no database. It sets its
//! signal handlers before it unblocks signals, connects, sets the timeouts of
//! the server to 0, registers the timeout of a planning round, and publishes
//! itself in the shared block. Its loop then runs a planning round when one is
//! due and waits on its latch in between.
//!
//! A round reads the shared catalogs that planning needs, in one transaction
//! under [`ROUND_TIMEOUT`]. Planning itself is not built yet: the round reads
//! and reports, and plans nothing.
#![expect(
    unsafe_code,
    reason = "signal handlers, timeouts, catalogs and the latch of PostgreSQL"
)]

use std::cell::Cell;
use std::ffi::{CStr, c_int};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use argus_core::clock::Mono;
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::pg_sys::panic::CaughtError;
use pgrx::prelude::*;

use crate::shmem;

/// `bgw_name` and `bgw_type` of the launcher.
pub(crate) const NAME: &str = "pg_argus launcher";

/// The postmaster restarts the launcher this long after it exits with code 1.
const RESTART: Duration = Duration::from_secs(10);

/// Bound of the catalog lock waits of one planning round (section 3.2).
pub(crate) const ROUND_TIMEOUT: Duration = Duration::from_millis(100);

/// Time between two planning rounds: the default of `pg_argus.plan_interval`
/// (section 4.1), which the configuration does not define yet.
const PLAN_INTERVAL: Duration = Duration::from_secs(30);

/// The role that a round checks: the default of `pg_argus.role` (section
/// 4.1), which the configuration does not define yet.
const ROLE: &CStr = c"argus_monitor";

/// Registers the launcher. Called from `_PG_init`.
pub(crate) fn register_launcher() {
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::launcher::init();
    BackgroundWorkerBuilder::new(NAME)
        .set_library("pg_argus")
        .set_function("pg_argus_launcher_main")
        // Shared memory and a database connection; it also sets the start
        // time to RecoveryFinished, so the start time comes after it.
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(Some(RESTART))
        .load();
}

// ------------------------------------------------------------------ signals

#[cfg(feature = "pg18")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "die"]
    fn c_die(signal: c_int);
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "SignalHandlerForConfigReload"]
    fn c_reload(signal: c_int);
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" {
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "die"]
    fn c_die(signal: c_int, info: *const pg_sys::pg_signal_info);
    /// PostgreSQL's handler itself, not the guarded wrapper of pgrx.
    #[link_name = "SignalHandlerForConfigReload"]
    fn c_reload(signal: c_int, info: *const pg_sys::pg_signal_info);
}

unsafe extern "C-unwind" {
    /// `SetLatch` itself: the wrapper of pgrx sets a jump point, which a
    /// signal handler must not do.
    #[link_name = "SetLatch"]
    fn c_set_latch(latch: *mut pg_sys::Latch);
}

const SIGHUP: c_int = 1;
const SIGINT: c_int = 2;
const SIGTERM: c_int = 15;
/// `SIG_IGN` on Linux.
const SIG_IGN: usize = 1;

/// SIGTERM runs `die`, SIGHUP asks for a reload, SIGINT is ignored; then
/// signals are unblocked. A worker starts with them blocked, so the order
/// leaves no moment with the handlers of `BackgroundWorkerMain`.
fn install_signals() {
    // SAFETY: SIG_IGN is the value 1, which sigaction takes as "ignore". A
    // function pointer that is not null is a valid value of the type; this
    // one is handed to sigaction and never called.
    let ignore = unsafe { std::mem::transmute::<usize, pg_sys::pqsigfunc>(SIG_IGN) };
    // SAFETY: called at the start of the worker, on its only thread, while
    // signals are still blocked. Both handlers have the signature of
    // pqsigfunc for this major.
    unsafe {
        pg_sys::pqsignal_be(SIGTERM, Some(c_die));
        pg_sys::pqsignal_be(SIGHUP, Some(c_reload));
        pg_sys::pqsignal_be(SIGINT, ignore);
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// Takes a pending reload request.
fn take_reload() -> bool {
    // SAFETY: a sig_atomic_t that the SIGHUP handler sets and only this
    // thread clears.
    unsafe {
        let pending = (&raw const pg_sys::ConfigReloadPending).read_volatile() != 0;
        if pending {
            (&raw mut pg_sys::ConfigReloadPending).write_volatile(0);
        }
        pending
    }
}

/// Connects without a database, then sets the timeouts of the server to 0,
/// as the autovacuum launcher does: `transaction_timeout` would end the
/// process with FATAL during a long round.
fn connect() {
    // SAFETY: once, in a worker registered with a database connection; no
    // database and no user.
    unsafe {
        pg_sys::BackgroundWorkerInitializeConnection(std::ptr::null(), std::ptr::null(), 0);
    }
    #[cfg(feature = "test-hooks")]
    if crate::test_hooks::launcher::keep_timeouts() {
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

// ------------------------------------------------------------ round timeout

/// Handler of the round timeout. It runs inside `handle_sig_alarm`, a signal
/// handler, and does what `StatementCancelHandler` does: a lock wait wakes on
/// the latch and its interrupt check raises the cancel as an ERROR.
unsafe extern "C-unwind" fn round_timed_out() {
    // SAFETY: signal-handler context. It writes two sig_atomic_t flags and
    // sets the process's own latch, which is async-signal safe; it allocates
    // nothing and sets no jump point.
    unsafe {
        if !pg_sys::proc_exit_inprogress {
            (&raw mut pg_sys::InterruptPending).write_volatile(1);
            (&raw mut pg_sys::QueryCancelPending).write_volatile(1);
        }
        c_set_latch(pg_sys::MyLatch);
    }
}

/// Why a round failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failure {
    /// SQLSTATE of the ERROR.
    pub(crate) code: PgSqlErrorCode,
    /// Its message.
    pub(crate) message: String,
    /// The round timeout had fired: a 57014 with it is a lock wait that it
    /// ended.
    pub(crate) timed_out: bool,
}

impl Failure {
    fn from_caught(caught: &CaughtError) -> Failure {
        let report = match caught {
            CaughtError::PostgresError(report)
            | CaughtError::ErrorReport(report)
            | CaughtError::RustPanic {
                ereport: report, ..
            } => report,
        };
        Failure {
            code: report.sql_error_code(),
            message: report.message().to_owned(),
            timed_out: false,
        }
    }

    /// The round timeout ended a wait.
    pub(crate) fn is_timeout(&self) -> bool {
        self.timed_out && self.code == PgSqlErrorCode::ERRCODE_QUERY_CANCELED
    }
}

/// The timeout of a planning round, registered once per process.
struct RoundTimer {
    id: pg_sys::TimeoutId::Type,
}

impl RoundTimer {
    /// Registers the timeout. Called once, after the connection:
    /// `RegisterTimeout` raises FATAL beyond ten user timeouts.
    fn register() -> RoundTimer {
        // SAFETY: on the process's only thread, after InitializeTimeouts,
        // which BackgroundWorkerMain ran; the handler only sets flags.
        let id = unsafe {
            pg_sys::RegisterTimeout(pg_sys::TimeoutId::USER_TIMEOUT, Some(round_timed_out))
        };
        RoundTimer { id }
    }

    /// Runs `body` in one transaction under the round timeout. An ERROR
    /// aborts the transaction and is returned; a FATAL ends the process.
    ///
    /// The order after the body is that of the autovacuum launcher: disable
    /// the timeout, so that it cannot fire again, then clear a cancel that no
    /// interrupt check took, then abort.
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
        // The caught error stays as pgrx made it; this crate's own copy is
        // made after the abort, which releases what the ERROR left held.
        // pgrx itself copies the ERROR into Rust strings inside `execute`,
        // before this abort (`ErrorDataCopy::new`, pgrx-pg-sys 0.20.1
        // `panic.rs`): a failed allocation there is a FATAL with an LWLock
        // of the ERROR still held, which ShutdownPostgres then releases.
        // Only a catch without pgrx (sigsetjmp of its own) would avoid it.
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

// ------------------------------------------------------------------ round

/// What a round read from the catalogs.
#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "planning reads it; only the tests do so far")
)]
pub(crate) struct Catalogs {
    /// Databases that allow connections, are not templates and are valid.
    pub(crate) databases: u32,
    /// The checks of the role, None when it does not exist.
    pub(crate) role: Option<RoleCheck>,
}

/// The checks of step 4 of a planning round.
#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "planning reads it; only the tests do so far")
)]
pub(crate) struct RoleCheck {
    /// The role is a superuser.
    pub(crate) superuser: bool,
    /// It has the privileges of another role that is a superuser.
    pub(crate) superuser_privileges: bool,
    /// It has the privileges of `pg_monitor`.
    pub(crate) monitor: bool,
}

/// Calls `f` for every tuple of the shared catalog `relation`, read with a
/// heap scan, as the autovacuum launcher reads `pg_database`.
///
/// # Safety
/// In a transaction; `f` receives a tuple that is valid until it returns.
unsafe fn scan(relation: pg_sys::Oid, mut f: impl FnMut(pg_sys::HeapTuple)) {
    // SAFETY: the caller is in a transaction; the relation is a catalog, and
    // the scan is closed before the relation.
    unsafe {
        let rel = pg_sys::table_open(relation, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        let scan = pg_sys::systable_beginscan(
            rel,
            pg_sys::InvalidOid,
            false,
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
        );
        loop {
            let tuple = pg_sys::systable_getnext(scan);
            if tuple.is_null() {
                break;
            }
            f(tuple);
        }
        pg_sys::systable_endscan(scan);
        pg_sys::table_close(rel, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
    }
}

/// Reads `pg_database`, `pg_authid` and, through the membership checks,
/// `pg_auth_members`: what steps 3 and 4 of a planning round read. In a
/// transaction.
fn read_catalogs() -> Catalogs {
    let mut databases: u32 = 0;
    #[cfg(feature = "test-hooks")]
    let mut first = true;
    // SAFETY: in the round's transaction; the tuple is a pg_database row.
    unsafe {
        scan(pg_sys::DatabaseRelationId, |tuple| {
            #[cfg(feature = "test-hooks")]
            if std::mem::take(&mut first) {
                crate::test_hooks::launcher::in_scan();
            }
            let form = pg_sys::GETSTRUCT(tuple).cast::<pg_sys::FormData_pg_database>();
            if (*form).datallowconn
                && !(*form).datistemplate
                && !pg_sys::database_is_invalid_form(form)
            {
                databases = databases.saturating_add(1);
            }
        });
    }
    // SAFETY: in the transaction; missing_ok, so a missing role is no ERROR.
    let role = unsafe { pg_sys::get_role_oid(ROLE.as_ptr(), true) };
    if role == pg_sys::InvalidOid {
        return Catalogs {
            databases,
            role: None,
        };
    }
    let mut superusers = Vec::new();
    // SAFETY: in the transaction; the tuple is a pg_authid row.
    unsafe {
        scan(pg_sys::AuthIdRelationId, |tuple| {
            let form = pg_sys::GETSTRUCT(tuple).cast::<pg_sys::FormData_pg_authid>();
            if (*form).rolsuper {
                superusers.push((*form).oid);
            }
        });
    }
    // SAFETY: in the transaction, with OIDs of roles read above.
    let check = unsafe {
        RoleCheck {
            superuser: pg_sys::superuser_arg(role),
            superuser_privileges: superusers
                .iter()
                .any(|su| *su != role && pg_sys::has_privs_of_role(role, *su)),
            monitor: pg_sys::has_privs_of_role(role, pg_sys::Oid::from(pg_sys::ROLE_PG_MONITOR)),
        }
    };
    Catalogs {
        databases,
        role: Some(check),
    }
}

// ------------------------------------------------------------------- loop

/// How a wait of [`Loop`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wake {
    /// Work was pending before the wait, which did not sleep.
    Pending,
    /// The latch was set.
    Latch,
    /// The timeout passed.
    Timeout,
}

/// The wait of the launcher's loop.
#[derive(Debug)]
pub(crate) struct Loop {
    _private: (),
}

impl Loop {
    fn new() -> Loop {
        Loop { _private: () }
    }

    /// Waits on the latch for at most `timeout`.
    ///
    /// The order is: read the state, `WaitLatch`, `ResetLatch`,
    /// `CHECK_FOR_INTERRUPTS`. A wait inside PostgreSQL, for a lock for
    /// example, resets the latch and consumes the wake of a signal that came
    /// during it, so the state that a signal leaves is read right before the
    /// wait; when something is pending, the wait does not sleep.
    pub(crate) fn wait(&mut self, timeout: Duration) -> Wake {
        let pending = pending();
        let millis = if pending {
            0
        } else {
            crate::wait::whole_ms(timeout)
        };
        let events = pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH;
        // SAFETY: MyLatch is this process's latch; the wait watches it and
        // the postmaster, and ends the process when the postmaster dies.
        let rc = unsafe {
            let rc = pg_sys::WaitLatch(
                pg_sys::MyLatch,
                events as c_int,
                millis,
                pg_sys::PG_WAIT_EXTENSION,
            );
            pg_sys::ResetLatch(pg_sys::MyLatch);
            rc
        };
        if checks_interrupts() {
            pgrx::check_for_interrupts();
        }
        if pending {
            Wake::Pending
        } else if rc & pg_sys::WL_LATCH_SET as c_int != 0 {
            Wake::Latch
        } else {
            Wake::Timeout
        }
    }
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
    #[cfg(feature = "test-hooks")]
    {
        let interrupt = interrupt && crate::test_hooks::launcher::checks_interrupts();
        reload || interrupt || crate::test_hooks::launcher::pending()
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        reload || interrupt
    }
}

fn checks_interrupts() -> bool {
    #[cfg(feature = "test-hooks")]
    {
        crate::test_hooks::launcher::checks_interrupts()
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        true
    }
}

// --------------------------------------------------------------- launcher

/// The state of the launcher process.
pub(crate) struct Launcher {
    timer: RoundTimer,
    /// `initialize_acl()` has succeeded.
    acl_ready: bool,
    /// The last round failed: the condition was logged.
    failing: bool,
    /// Rounds that failed since the condition started.
    failed_rounds: u64,
    /// The last catalogs read.
    last: Option<Catalogs>,
}

impl Launcher {
    fn new(timer: RoundTimer) -> Launcher {
        Launcher {
            timer,
            acl_ready: false,
            failing: false,
            failed_rounds: 0,
            last: None,
        }
    }

    /// The last catalogs that a round read.
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "planning reads it; only the tests do so far")
    )]
    pub(crate) fn last(&self) -> Option<Catalogs> {
        self.last
    }

    /// One planning round: `initialize_acl()` until it has succeeded once,
    /// then the catalogs. A failure keeps what the last round read.
    fn round(&mut self) -> Result<Catalogs, Failure> {
        let acl_ready = Cell::new(self.acl_ready);
        let result = self.timer.run(|| {
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::launcher::in_round();
            if !acl_ready.get() {
                init_acl();
                acl_ready.set(true);
            }
            read_catalogs()
        });
        self.acl_ready = acl_ready.get();
        match &result {
            Ok(catalogs) => {
                self.last = Some(*catalogs);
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

    /// The loop of the process; it never returns.
    fn run(&mut self) -> ! {
        let mut wait = Loop::new();
        let mut next_round = Mono::now();
        loop {
            if take_reload() {
                // SAFETY: on the process's only thread, outside a
                // transaction, as every backend does after SIGHUP.
                unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
                #[cfg(feature = "test-hooks")]
                crate::test_hooks::launcher::reloaded();
                next_round = Mono::now();
            }
            if Mono::now() >= next_round {
                // Disabled, the round is skipped but rescheduled, so that
                // the wait does not spin; a reload that enables it runs one
                // at once.
                if rounds_run() {
                    let result = self.round();
                    #[cfg(feature = "test-hooks")]
                    crate::test_hooks::launcher::round_ended(self, &result);
                    #[cfg(not(feature = "test-hooks"))]
                    let _ = result;
                }
                next_round = Mono::now().saturating_add(plan_interval());
            }
            #[cfg(feature = "test-hooks")]
            crate::test_hooks::launcher::on_wake();
            let timeout = next_round.saturating_since(Mono::now());
            #[cfg(feature = "test-hooks")]
            let timeout = crate::test_hooks::launcher::tick(timeout);
            wait.wait(timeout);
        }
    }
}

/// Writes a line of the server log. A write can wait for the storage like
/// any other (section 3.1); the test hooks time it.
fn logged(write: impl FnOnce()) {
    #[cfg(feature = "test-hooks")]
    let start = Mono::now();
    write();
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::launcher::logged(Mono::now().saturating_since(start));
}

/// Registers the callbacks that keep role membership current; opens
/// `pg_database`, so it runs under the round timeout.
fn init_acl() {
    #[cfg(feature = "test-hooks")]
    if crate::test_hooks::launcher::skip_acl() {
        return;
    }
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::launcher::acl_called();
    // SAFETY: in a transaction, after InitPostgres; the caller runs it until
    // it succeeds once, and no more, so each callback is registered once.
    unsafe { pg_sys::initialize_acl() };
}

/// Whether rounds run: `pg_argus.enabled` is on.
fn rounds_run() -> bool {
    let enabled = crate::guc::ENABLED.get();
    #[cfg(feature = "test-hooks")]
    {
        enabled && crate::test_hooks::launcher::rounds_run()
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        enabled
    }
}

fn plan_interval() -> Duration {
    #[cfg(feature = "test-hooks")]
    {
        crate::test_hooks::launcher::plan_interval().unwrap_or(PLAN_INTERVAL)
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        PLAN_INTERVAL
    }
}

/// Entry point of the launcher.
#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_launcher_main(_arg: pg_sys::Datum) {
    install_signals();
    connect();
    let timer = RoundTimer::register();
    let epoch = shmem::launcher_start();
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::launcher::started(epoch);
    #[cfg(not(feature = "test-hooks"))]
    let _ = epoch;
    Launcher::new(timer).run()
}
