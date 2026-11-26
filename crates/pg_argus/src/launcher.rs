//! Launcher process (design sections 3.1 and 3.2).
#![expect(
    unsafe_code,
    reason = "signal handlers, timeouts, catalogs and the latch of PostgreSQL"
)]

use std::cell::Cell;
use std::ffi::c_int;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use argus_core::clock::Mono;
use pgrx::bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime};
use pgrx::pg_sys::panic::CaughtError;
use pgrx::prelude::*;

use crate::hooks::launcher as hooks;
use crate::{guc, shmem, signals};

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

#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "planning reads it; only the tests do so far")
)]
pub(crate) struct Catalogs {
    pub(crate) databases: u32,
    pub(crate) role: Option<RoleCheck>,
}

#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "planning reads it; only the tests do so far")
)]
pub(crate) struct RoleCheck {
    pub(crate) superuser: bool,
    pub(crate) superuser_privileges: bool,
    pub(crate) monitor: bool,
}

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

fn read_catalogs() -> Catalogs {
    let mut databases: u32 = 0;
    let mut first = true;
    // SAFETY: in the round's transaction; the tuple is a pg_database row.
    unsafe {
        scan(pg_sys::DatabaseRelationId, |tuple| {
            if std::mem::take(&mut first) {
                hooks::in_scan();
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
    let name = guc::text(&guc::ROLE);
    // SAFETY: in the transaction; missing_ok, so a missing role is no ERROR.
    let role = unsafe { pg_sys::get_role_oid(name.as_ptr(), true) };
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

/// Waits on the latch for at most `timeout`, without sleeping when work is
/// pending: a wait inside PostgreSQL may have consumed the latch of a signal.
fn sleep(timeout: Duration) {
    let timeout = if pending() { Duration::ZERO } else { timeout };
    crate::wait::latch_wait(Some(timeout), pg_sys::PG_WAIT_EXTENSION);
    if hooks::checks_interrupts() {
        pgrx::check_for_interrupts();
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
    reload || (interrupt && hooks::checks_interrupts()) || hooks::pending()
}

pub(crate) struct Launcher {
    timer: RoundTimer,
    acl_ready: bool,
    failing: bool,
    failed_rounds: u64,
    last: Option<Catalogs>,
    role_missing: bool,
}

impl Launcher {
    fn new(timer: RoundTimer) -> Launcher {
        Launcher {
            timer,
            acl_ready: false,
            failing: false,
            failed_rounds: 0,
            last: None,
            role_missing: false,
        }
    }

    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "planning reads it; only the tests do so far")
    )]
    pub(crate) fn last(&self) -> Option<Catalogs> {
        self.last
    }

    fn round(&mut self) -> Result<Catalogs, Failure> {
        let acl_ready = Cell::new(self.acl_ready);
        let result = self.timer.run(|| {
            hooks::in_round();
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
                let missing = catalogs.role.is_none();
                if missing && !self.role_missing {
                    let role = guc::text(&guc::ROLE);
                    logged(|| {
                        log!(
                            "pg_argus: role \"{}\" does not exist",
                            role.to_string_lossy()
                        );
                    });
                }
                self.role_missing = missing;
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

    fn run(&mut self) -> ! {
        let mut next_round = Mono::now();
        loop {
            if signals::take_reload() {
                // SAFETY: on the process's only thread, outside a
                // transaction, as every backend does after SIGHUP.
                unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
                hooks::reloaded();
                next_round = Mono::now();
            }
            if Mono::now() >= next_round {
                // A skipped round is rescheduled, so that the wait does not
                // spin; a reload that enables rounds runs one at once.
                if guc::ENABLED.get() && hooks::rounds_run() {
                    let result = self.round();
                    hooks::round_ended(self, &result);
                }
                let interval =
                    hooks::plan_interval().unwrap_or_else(|| guc::seconds(&guc::PLAN_INTERVAL));
                next_round = Mono::now().saturating_add(interval);
            }
            hooks::on_wake();
            sleep(hooks::tick(next_round.saturating_since(Mono::now())));
        }
    }
}

/// A log write can wait for the storage (section 3.1): the test hooks take
/// its time out of the gaps between two wakes that they bound.
fn logged(write: impl FnOnce()) {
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
    hooks::started(shmem::launcher_start());
    Launcher::new(timer).run()
}
