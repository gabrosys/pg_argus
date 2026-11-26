//! Execution of one job in a collector (design section 6.8).
//!
//! Each job runs in a read-only transaction of its own. An ERROR in it is
//! caught, the transaction is aborted, and the collector goes on with the
//! next job; an ERROR in step 6 ends the collector, because what the abort
//! then does depends on where step 6 failed.
//!
//! Rows reach the [`RowSink`] as text: each column goes through the output
//! function of its type, as `SPI_getvalue` does, and a NULL is `None`. The
//! bytes are those of the output function, in the database encoding.
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(
        dead_code,
        reason = "the collector's main, which runs the jobs, comes with its segment"
    )
)]
#![expect(
    unsafe_code,
    reason = "runs the job's transaction, settings and SPI calls through pg_sys"
)]

use std::cell::Cell;
use std::ffi::{CStr, CString, c_int};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use pgrx::pg_sys::panic::CaughtError;
use pgrx::{PgTryBuilder, check_for_interrupts, pg_sys};

/// Rows fetched from the cursor at a time.
const BATCH: std::ffi::c_long = 1_000;

/// Bytes of converted text between two interrupt checks inside a row.
const CHECK_BYTES: usize = 64 * 1024;

/// What a job runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JobSpec<'a> {
    /// Reported in `pg_stat_activity` while the job runs.
    pub(crate) name: &'a CStr,
    /// A query whose first column of its first row decides whether the job
    /// runs its query: true runs it, false and NULL do not.
    pub(crate) predicate: Option<&'a CStr>,
    pub(crate) query: &'a CStr,
    /// The statement timer of the predicate and the query together; zero
    /// arms none.
    pub(crate) query_timeout: Duration,
    pub(crate) lock_timeout: Duration,
    /// The query reads `pg_settings` or `pg_show_all_settings`: step 2 is
    /// skipped, so that it reports the server's values.
    pub(crate) reads_settings: bool,
}

/// How a job ended, before the outcome is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Committed; `rows` went to the sink. Also a false predicate, with 0.
    Ok { rows: u64 },
    /// An ERROR, with its SQLSTATE in PostgreSQL's packed form.
    Error { sqlstate: i32 },
    /// SQLSTATE 57014 (the statement timer) or 55P03 (`lock_timeout`).
    Timeout { sqlstate: i32 },
    /// SQLSTATE 42501.
    Denied,
    /// The sink asked to stop.
    Capped,
}

/// What the collector does after a job.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobResult {
    /// Report the outcome and run the next job.
    Continue(Outcome),
    /// Step 6 failed: run nothing more and exit with code 1.
    Exit,
}

/// What the sink wants after a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flow {
    Continue,
    /// Stop the query: the job ends as [`Outcome::Capped`].
    Cap,
}

/// Receives the rows of a job.
pub(crate) trait RowSink {
    /// One row, a value per column, `None` for NULL. The slices live until
    /// the call returns.
    fn row(&mut self, values: &[Option<&[u8]>]) -> Flow;
}

/// Number of interrupt checks of the job runner, for the tests.
#[cfg(feature = "test-hooks")]
pub(crate) static INTERRUPT_CHECKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn interrupt_check() {
    #[cfg(feature = "test-hooks")]
    INTERRUPT_CHECKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    check_for_interrupts();
}

/// Runs one job, outside any transaction, and leaves the process outside
/// one, in the memory context it was called in.
pub(crate) fn run_job(job: &JobSpec<'_>, sink: &mut dyn RowSink) -> JobResult {
    let in_step_6 = Cell::new(false);
    // SAFETY: a plain read of a pointer that only this thread writes.
    let context = unsafe { pg_sys::CurrentMemoryContext };
    // pgrx copies the caught ERROR into Rust strings inside `execute`,
    // before `abort` runs (`ErrorDataCopy::new`, pgrx-pg-sys 0.20.1
    // `panic.rs`): a failed allocation there is a FATAL with an LWLock of the
    // ERROR still held, which ShutdownPostgres then releases. Only a catch
    // without pgrx (sigsetjmp of its own) would avoid it.
    let result = PgTryBuilder::new(AssertUnwindSafe(|| Ok(body(job, sink, &in_step_6))))
        .catch_others(|error| {
            abort();
            Err(sqlstate(&error))
        })
        .execute();
    // SAFETY: `context` is the caller's context, which outlives the job: a
    // job's own contexts are those of its transaction.
    unsafe { pg_sys::MemoryContextSwitchTo(context) };
    release_advisory_locks();
    // SAFETY: outside a transaction; a null command is allowed for the idle
    // state.
    unsafe { pg_sys::pgstat_report_activity(pg_sys::BackendState::STATE_IDLE, std::ptr::null()) };
    match result {
        Ok(outcome) => JobResult::Continue(outcome),
        Err(_) if in_step_6.get() => JobResult::Exit,
        Err(code) => JobResult::Continue(classify(code)),
    }
}

/// Steps 1 to 6.
fn body(job: &JobSpec<'_>, sink: &mut dyn RowSink, in_step_6: &Cell<bool>) -> Outcome {
    // Step 1.
    // SAFETY: outside a transaction, which StartTransactionCommand needs;
    // `job.name` is NUL-terminated and pgstat copies it.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::pgstat_report_activity(pg_sys::BackendState::STATE_RUNNING, job.name.as_ptr());
        pg_sys::StartTransactionCommand();
    }
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::collector::after_start();
    set_local(c"transaction_read_only", c"on");
    // SAFETY: inside the transaction just started.
    let level = unsafe { pg_sys::NewGUCNestLevel() };

    // Step 2.
    if !job.reads_settings {
        set_local(c"lock_timeout", &millis(job.lock_timeout));
        set_local(c"jit", c"off");
        set_local(c"max_parallel_workers_per_gather", c"0");
        // A timer that the server's setting armed at the start is not moved
        // by a new value, only stopped by 0.
        set_local(c"transaction_timeout", c"0");
        // A timer of the server's value that fired before that reset left
        // its flag set, and the reset does not clear it. ProcessInterrupts
        // would act on it under the new value (postgres.c:3495-3505 on 18,
        // :3570-3580 on 19), so it is cleared: it belongs to the old value.
        // SAFETY: a sig_atomic_t of this process; the timer that sets it is
        // stopped.
        unsafe { (&raw mut pg_sys::TransactionTimeoutPending).write_volatile(0) };
        set_local(
            c"transaction_timeout",
            &millis(job.query_timeout.saturating_mul(2)),
        );
    }

    // Step 3.
    set_local(c"search_path", c"pg_catalog, public, pg_temp");
    let mut user = pg_sys::InvalidOid;
    let mut security: c_int = 0;
    // SAFETY: both pointers are to locals. The flag is a small constant.
    unsafe {
        pg_sys::GetUserIdAndSecContext(&mut user, &mut security);
        pg_sys::SetUserIdAndSecContext(
            user,
            security | pg_sys::SECURITY_RESTRICTED_OPERATION.cast_signed(),
        );
    }

    // Steps 4 and 5, under the statement timer.
    let timer = timer_millis(job.query_timeout);
    if timer > 0 {
        // SAFETY: InitPostgres registered STATEMENT_TIMEOUT.
        unsafe { pg_sys::enable_timeout_after(pg_sys::TimeoutId::STATEMENT_TIMEOUT, timer) };
    }
    let outcome = if job.predicate.is_none_or(predicate_holds) {
        query(job.query, sink)
    } else {
        Outcome::Ok { rows: 0 }
    };
    // SAFETY: disabling a timer that is not armed is allowed.
    unsafe { pg_sys::disable_timeout(pg_sys::TimeoutId::STATEMENT_TIMEOUT, false) };

    // Step 6.
    in_step_6.set(true);
    // SAFETY: `level` is the one opened above, in this transaction; `user`
    // and `security` are the values read before the switch.
    unsafe {
        pg_sys::AtEOXact_GUC(false, level);
        pg_sys::SetUserIdAndSecContext(user, security);
        pg_sys::CommitTransactionCommand();
    }
    in_step_6.set(false);
    outcome
}

/// Whether the predicate holds, read as CNPG reads it (design 6.1): the
/// first column of the first row scanned into Go's `sql.NullBool`
/// (`isCollectable`, `pkg/management/postgres/metrics/parser.go`). pgx v5.13.0
/// `stdlib` hands the value to `driver.Bool` as Go `bool` for boolean, as an
/// integer for int2, int4, int8, oid, xid and cid, as `float64` or
/// `time.Time` for float4, float8, date and the timestamps, as bytes for
/// bytea (and json, jsonb, xml, whose bytes are their text), and as the text
/// of the value for every other type (`initValueFuncs` in `stdlib/sql.go`).
/// `driver.Bool` then takes a bool, an integer 1 or 0, and text or bytes
/// through `strconv.ParseBool`: `1 t T TRUE true True` and `0 f F FALSE false
/// False`. No row and NULL are false. A float, a date or a timestamp is an
/// ERROR of the type, as CNPG fails the query then; any other value that no
/// rule reads is an ERROR of the value.
fn predicate_holds(predicate: &CStr) -> bool {
    let mut holds = false;
    with_cursor(predicate, |tuples, tupdesc, _count| {
        // SAFETY: `tupdesc` is the descriptor of the fetched rows. A query
        // without columns gives InvalidOid, which is refused below.
        let column_type = unsafe { pg_sys::SPI_gettypeid(tupdesc, 1) };
        if column_type == pg_sys::InvalidOid {
            predicate_type_error();
        }
        let mut null = false;
        // SAFETY: `batch` is called with one row at least, and column 1
        // exists.
        let datum = unsafe { pg_sys::SPI_getbinval(*tuples, tupdesc, 1, &mut null) };
        holds = if null {
            false
        } else if column_type == pg_sys::BOOLOID {
            datum.value() != 0
        } else {
            let refused = [
                pg_sys::FLOAT4OID,
                pg_sys::FLOAT8OID,
                pg_sys::DATEOID,
                pg_sys::TIMESTAMPOID,
                pg_sys::TIMESTAMPTZOID,
            ];
            if refused.contains(&column_type) {
                predicate_type_error();
            }
            let integer = [
                pg_sys::INT2OID,
                pg_sys::INT4OID,
                pg_sys::INT8OID,
                pg_sys::OIDOID,
                pg_sys::XIDOID,
                pg_sys::CIDOID,
            ]
            .contains(&column_type);
            let value = if column_type == pg_sys::BYTEAOID {
                // SAFETY: a bytea datum that is not NULL, of the fetched row,
                // read while the row's memory lives.
                unsafe { <Vec<u8> as pgrx::FromDatum>::from_datum(datum, false) }
                    .unwrap_or_else(|| predicate_value_error())
            } else {
                // SAFETY: the same row and column; SPI_getvalue returns the
                // output of the type's output function in the current
                // context, and a value that is not NULL gives a string.
                unsafe {
                    let value = pg_sys::SPI_getvalue(*tuples, tupdesc, 1);
                    if value.is_null() {
                        predicate_value_error();
                    }
                    CStr::from_ptr(value).to_bytes().to_vec()
                }
            };
            match (integer, value.as_slice()) {
                (true, b"1") => true,
                (true, b"0") => false,
                (false, b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True") => true,
                (false, b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False") => false,
                _ => predicate_value_error(),
            }
        };
        Flow::Cap
    });
    holds
}

/// The ERROR of a predicate whose column has a type that CNPG cannot read
/// as a boolean.
fn predicate_type_error() -> ! {
    pgrx::ereport!(
        ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
        "predicate query returned a value that cannot be read as a boolean"
    );
}

/// The ERROR of a predicate whose value is not one of the forms of a boolean.
fn predicate_value_error() -> ! {
    pgrx::ereport!(
        ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
        "invalid boolean value returned by the predicate query"
    );
}

/// Runs `query` and passes its rows to the sink.
fn query(query: &CStr, sink: &mut dyn RowSink) -> Outcome {
    let mut rows: u64 = 0;
    let mut capped = false;
    let mut converter: Option<Converter> = None;
    with_cursor(query, |tuples, tupdesc, count| {
        let converter = converter.get_or_insert_with(|| Converter::new(tupdesc));
        for index in 0..count {
            interrupt_check();
            // SAFETY: `index` < `count`, the number of rows in `tuples`.
            let tuple = unsafe { *tuples.add(index) };
            if converter.row(tuple, tupdesc, sink) == Flow::Cap {
                capped = true;
                return Flow::Cap;
            }
            rows = rows.saturating_add(1);
        }
        Flow::Continue
    });
    if capped {
        Outcome::Capped
    } else {
        Outcome::Ok { rows }
    }
}

/// Opens an SPI cursor on `sql` with `read_only` false, and calls `batch`
/// with the rows of each fetch, which it frees afterwards. Stops at the end
/// of the rows, or when `batch` returns [`Flow::Cap`].
fn with_cursor(
    sql: &CStr,
    mut batch: impl FnMut(*mut pg_sys::HeapTuple, pg_sys::TupleDesc, usize) -> Flow,
) {
    // SAFETY: inside the job's transaction. SPI_connect gives a procedure
    // context under the transaction, so an ERROR frees all of this with the
    // abort. `read_only` false: with true SPI refuses `SHOW`; the
    // transaction is read-only either way. The snapshot is popped before
    // SPI_finish.
    unsafe {
        if pg_sys::SPI_connect() != pg_sys::SPI_OK_CONNECT.cast_signed() {
            spi_error("SPI_connect failed");
        }
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
        let plan = pg_sys::SPI_prepare(sql.as_ptr(), 0, std::ptr::null_mut());
        if plan.is_null() {
            spi_error("SPI_prepare failed");
        }
        let portal = pg_sys::SPI_cursor_open(
            std::ptr::null(),
            plan,
            std::ptr::null_mut(),
            std::ptr::null(),
            false,
        );
        if portal.is_null() {
            spi_error("SPI_cursor_open failed");
        }
        loop {
            interrupt_check();
            pg_sys::SPI_cursor_fetch(portal, true, BATCH);
            let table = pg_sys::SPI_tuptable;
            let count = usize::try_from(pg_sys::SPI_processed).unwrap_or(usize::MAX);
            if table.is_null() {
                break;
            }
            let flow = if count > 0 {
                batch((*table).vals, (*table).tupdesc, count)
            } else {
                Flow::Cap
            };
            pg_sys::SPI_freetuptable(table);
            if flow == Flow::Cap || count < usize::try_from(BATCH).unwrap_or(usize::MAX) {
                break;
            }
        }
        pg_sys::SPI_cursor_close(portal);
        pg_sys::PopActiveSnapshot();
        pg_sys::SPI_finish();
    }
}

/// Raises an internal ERROR; SPI reports a failure that is not one this way.
fn spi_error(message: &'static str) -> ! {
    pgrx::ereport!(ERROR, pgrx::PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, message);
}

/// The output functions of a query's columns, and a memory context reset
/// after each row.
struct Converter {
    functions: Vec<Option<pg_sys::FmgrInfo>>,
    row_context: pg_sys::MemoryContext,
}

impl Converter {
    fn new(tupdesc: pg_sys::TupleDesc) -> Converter {
        // SAFETY: `tupdesc` is the descriptor of a fetched batch. Every
        // query result's descriptor is the same for all batches. The output
        // functions keep their state in the context current here, SPI's
        // procedure context, which lives until SPI_finish; the row context
        // is its child.
        unsafe {
            let columns = usize::try_from((*tupdesc).natts).unwrap_or(0);
            let mut functions = Vec::with_capacity(columns);
            for column in 0..columns {
                let attribute =
                    pg_sys::TupleDescAttr(tupdesc, c_int::try_from(column).unwrap_or(c_int::MAX));
                if (*attribute).attisdropped {
                    functions.push(None);
                    continue;
                }
                let mut output = pg_sys::InvalidOid;
                let mut varlena = false;
                pg_sys::getTypeOutputInfo((*attribute).atttypid, &mut output, &mut varlena);
                let mut function = pg_sys::FmgrInfo::default();
                pg_sys::fmgr_info(output, &mut function);
                functions.push(Some(function));
            }
            let row_context = pg_sys::AllocSetContextCreateInternal(
                pg_sys::CurrentMemoryContext,
                c"pg_argus row".as_ptr(),
                pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
            );
            Converter {
                functions,
                row_context,
            }
        }
    }

    /// Converts one row and passes it to the sink.
    fn row(
        &mut self,
        tuple: pg_sys::HeapTuple,
        tupdesc: pg_sys::TupleDesc,
        sink: &mut dyn RowSink,
    ) -> Flow {
        let mut since_check: usize = 0;
        let mut values: Vec<Option<&[u8]>> = Vec::with_capacity(self.functions.len());
        // SAFETY: `tuple` belongs to the batch of `tupdesc`; each text is
        // allocated in the row context, which is reset only after the sink
        // returns, so the slices outlive their use.
        unsafe {
            let caller = pg_sys::MemoryContextSwitchTo(self.row_context);
            for (column, function) in self.functions.iter_mut().enumerate() {
                let Some(function) = function else {
                    values.push(None);
                    continue;
                };
                let mut null = false;
                let datum = pg_sys::SPI_getbinval(tuple, tupdesc, column_number(column), &mut null);
                if null {
                    values.push(None);
                    continue;
                }
                let text = CStr::from_ptr(pg_sys::OutputFunctionCall(function, datum)).to_bytes();
                since_check = since_check.saturating_add(text.len());
                while since_check >= CHECK_BYTES {
                    since_check = since_check.saturating_sub(CHECK_BYTES);
                    interrupt_check();
                }
                values.push(Some(text));
            }
            pg_sys::MemoryContextSwitchTo(caller);
            let flow = sink.row(&values);
            drop(values);
            pg_sys::MemoryContextReset(self.row_context);
            flow
        }
    }
}

/// The 1-based number of column `index` of a descriptor, whose count is a
/// `c_int`.
fn column_number(index: usize) -> c_int {
    c_int::try_from(index).map_or(c_int::MAX, |index| index.saturating_add(1))
}

/// Sets `name` for the transaction. An invalid value raises an ERROR.
fn set_local(name: &CStr, value: &CStr) {
    // SAFETY: inside a transaction; both strings are NUL-terminated. elevel
    // 0 with PGC_S_SESSION means ERROR on a failure.
    unsafe {
        pg_sys::set_config_option(
            name.as_ptr(),
            value.as_ptr(),
            pg_sys::GucContext::PGC_USERSET,
            pg_sys::GucSource::PGC_S_SESSION,
            pg_sys::GucAction::GUC_ACTION_LOCAL,
            true,
            0,
            false,
        );
    }
}

/// A duration in whole milliseconds, at most `i32::MAX`, the limit of a
/// PostgreSQL timer.
fn timer_millis(duration: Duration) -> c_int {
    c_int::try_from(duration.as_millis()).unwrap_or(c_int::MAX)
}

/// A duration as a setting value in milliseconds.
fn millis(duration: Duration) -> CString {
    let text = format!("{}ms", timer_millis(duration));
    // A number and two letters have no NUL.
    CString::new(text).unwrap_or_default()
}

/// Step 6 of a failed job: the transaction is aborted. The statement timer
/// goes first, so that it cannot fire during the abort.
fn abort() {
    // SAFETY: called on the backend thread in the catch handler, with the
    // ERROR still on PostgreSQL's error stack, as PostgresMain does. The
    // counters are those of HOLD_INTERRUPTS and RESUME_INTERRUPTS.
    unsafe {
        let holdoff = &raw mut pg_sys::InterruptHoldoffCount;
        holdoff.write(holdoff.read().wrapping_add(1));
        pg_sys::disable_all_timeouts(false);
        (&raw mut pg_sys::QueryCancelPending).write_volatile(0);
        pg_sys::AbortCurrentTransaction();
        holdoff.write(holdoff.read().wrapping_sub(1));
    }
}

/// Releases the session-level advisory locks a query took, as `DISCARD ALL`
/// does. Outside a transaction, after a commit or an abort.
fn release_advisory_locks() {
    // SAFETY: the process has a PGPROC; USER_LOCKMETHOD is a valid method.
    unsafe { pg_sys::LockReleaseAll(pg_sys::USER_LOCKMETHOD as pg_sys::LOCKMETHODID, true) };
}

/// The SQLSTATE of a caught error.
fn sqlstate(error: &CaughtError) -> i32 {
    match error {
        CaughtError::PostgresError(report)
        | CaughtError::ErrorReport(report)
        | CaughtError::RustPanic {
            ereport: report, ..
        } => report.sql_error_code() as i32,
    }
}

fn classify(sqlstate: i32) -> Outcome {
    let code = |error: pgrx::PgSqlErrorCode| error as i32;
    if sqlstate == code(pgrx::PgSqlErrorCode::ERRCODE_QUERY_CANCELED)
        || sqlstate == code(pgrx::PgSqlErrorCode::ERRCODE_LOCK_NOT_AVAILABLE)
    {
        Outcome::Timeout { sqlstate }
    } else if sqlstate == code(pgrx::PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE) {
        Outcome::Denied
    } else {
        Outcome::Error { sqlstate }
    }
}
