//! Execution of one job in a collector (design section 6.8). An ERROR in step
//! 6 ends the collector: what the abort then does depends on where it failed.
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

use std::borrow::Cow;
use std::cell::Cell;
use std::ffi::{CStr, CString, c_int, c_long};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use argus_core::predicate::{Refusal, oid};
use argus_core::value::Value;
use pgrx::{FromDatum, PgTryBuilder, check_for_interrupts, pg_sys};

const BATCH: std::ffi::c_long = 1_000;

const CHECK_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
pub(crate) struct JobSpec<'a> {
    pub(crate) name: &'a CStr,
    pub(crate) predicate: Option<&'a CStr>,
    pub(crate) query: &'a CStr,
    pub(crate) query_timeout: Duration,
    pub(crate) lock_timeout: Duration,
    /// Skips step 2, so that a query of `pg_settings` reports the server's
    /// values.
    pub(crate) reads_settings: bool,
    pub(crate) limits: RowLimits,
}

/// The limits of step 5 that are checked on the raw values (design 4.3).
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowLimits {
    pub(crate) max_rows: u64,
    pub(crate) max_bytes: u64,
    pub(crate) max_label_len: u64,
}

impl RowLimits {
    pub(crate) const NONE: RowLimits = RowLimits {
        max_rows: u64::MAX,
        max_bytes: u64::MAX,
        max_label_len: u64::MAX,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Ok { rows: u64 },
    Error { sqlstate: i32 },
    Timeout { sqlstate: i32 },
    Denied,
    Capped,
}

#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobResult {
    Continue(Outcome),
    Exit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flow {
    Continue,
    Cap,
}

pub(crate) struct Column<'a> {
    pub(crate) name: &'a str,
}

pub(crate) trait RowSink {
    /// Whether values come as their types give them (design 6.3), or all as
    /// the text of their output function.
    fn typed(&self) -> bool;
    /// Once, before the first row: marks the label columns, whose raw size
    /// is checked before they are detoasted.
    fn columns(&mut self, _columns: &[Column<'_>], _labels: &mut [bool]) -> Flow {
        Flow::Continue
    }
    /// The values live until the call returns.
    fn row(&mut self, values: &[Value<'_>]) -> Flow;
    /// A row dropped for a label value above `max_label_len`.
    fn label_too_long(&mut self) {}
    /// A text value whose invalid UTF-8 was replaced.
    fn text_replaced(&mut self) {}
}

fn interrupt_check() {
    crate::hooks::collector::interrupt_checked();
    check_for_interrupts();
}

pub(crate) fn run_job(job: &JobSpec<'_>, sink: &mut dyn RowSink) -> JobResult {
    let in_step_6 = Cell::new(false);
    // SAFETY: a plain read of a pointer that only this thread writes.
    let context = unsafe { pg_sys::CurrentMemoryContext };
    // pgrx copies the ERROR into Rust strings before `abort`: a failed
    // allocation there is a FATAL with its LWLock held, which ShutdownPostgres frees.
    let result = PgTryBuilder::new(AssertUnwindSafe(|| Ok(body(job, sink, &in_step_6))))
        .catch_others(|error| {
            abort();
            Err(crate::caught_report(&error).sql_error_code() as i32)
        })
        .execute();
    // SAFETY: `context` is the caller's context, which outlives the job: a
    // job's own contexts are those of its transaction.
    unsafe { pg_sys::MemoryContextSwitchTo(context) };
    // A cancel or timeout that ended the job may have left a barrier that no
    // later check of the run would see.
    crate::signals::absorb_barrier();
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

fn body(job: &JobSpec<'_>, sink: &mut dyn RowSink, in_step_6: &Cell<bool>) -> Outcome {
    // Step 1.
    // SAFETY: outside a transaction, which StartTransactionCommand needs;
    // `job.name` is NUL-terminated and pgstat copies it.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::pgstat_report_activity(pg_sys::BackendState::STATE_RUNNING, job.name.as_ptr());
        pg_sys::StartTransactionCommand();
    }
    crate::hooks::collector::after_start();
    set_local(c"transaction_read_only", c"on");
    // SAFETY: inside the transaction just started.
    let level = unsafe { pg_sys::NewGUCNestLevel() };

    // Step 2.
    if !job.reads_settings {
        set_local(c"lock_timeout", &millis(job.lock_timeout));
        set_local(c"jit", c"off");
        set_local(c"max_parallel_workers_per_gather", c"0");
        // A new value does not move a timer armed at the start; 0 stops it.
        set_local(c"transaction_timeout", c"0");
        // The reset leaves the flag of a timer that fired, which would act
        // under the new value (postgres.c:3495-3505 on 18, :3570-3580 on 19).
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
        query(job.query, job.limits, sink)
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
    outcome
}

fn predicate_holds(predicate: &CStr) -> bool {
    let mut holds = false;
    // The Go implementation reads the predicate's rows to the end, where a later row can
    // still raise.
    with_cursor(predicate, true, |tuples, tupdesc, _count| {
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
        if null {
            return Flow::Cap;
        }
        let value = if column_type == pg_sys::BYTEAOID {
            // SAFETY: a bytea datum that is not NULL, of the fetched row,
            // read while the row's memory lives.
            unsafe { <Vec<u8> as pgrx::FromDatum>::from_datum(datum, false) }
                .unwrap_or_else(|| predicate_value_error())
        } else {
            // SAFETY: the same row and column; SPI_getvalue returns the
            // output of the type's output function in the current context,
            // and a value that is not NULL gives a string.
            unsafe {
                CStr::from_ptr(pg_sys::SPI_getvalue(*tuples, tupdesc, 1))
                    .to_bytes()
                    .to_vec()
            }
        };
        holds = match argus_core::predicate::holds(column_type.to_u32(), &value) {
            Ok(holds) => holds,
            Err(Refusal::Type) => predicate_type_error(),
            Err(Refusal::Value) => predicate_value_error(),
        };
        Flow::Cap
    });
    holds
}

const _: () = assert!(
    pg_sys::BYTEAOID.to_u32() == oid::BYTEA
        && pg_sys::BOOLOID.to_u32() == oid::BOOL
        && pg_sys::INT2OID.to_u32() == oid::INT2
        && pg_sys::INT4OID.to_u32() == oid::INT4
        && pg_sys::INT8OID.to_u32() == oid::INT8
        && pg_sys::OIDOID.to_u32() == oid::OID
        && pg_sys::XIDOID.to_u32() == oid::XID
        && pg_sys::CIDOID.to_u32() == oid::CID
        && pg_sys::FLOAT4OID.to_u32() == oid::FLOAT4
        && pg_sys::FLOAT8OID.to_u32() == oid::FLOAT8
        && pg_sys::DATEOID.to_u32() == oid::DATE
        && pg_sys::TIMESTAMPOID.to_u32() == oid::TIMESTAMP
        && pg_sys::TIMESTAMPTZOID.to_u32() == oid::TIMESTAMPTZ
);

fn predicate_type_error() -> ! {
    pgrx::ereport!(
        ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
        "predicate query returned a value that cannot be read as a boolean"
    );
}

fn predicate_value_error() -> ! {
    pgrx::ereport!(
        ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
        "invalid boolean value returned by the predicate query"
    );
}

fn query(query: &CStr, limits: RowLimits, sink: &mut dyn RowSink) -> Outcome {
    let mut rows: u64 = 0;
    let mut capped = false;
    let mut converter: Option<Converter> = None;
    with_cursor(query, false, |tuples, tupdesc, count| {
        let converter = converter.get_or_insert_with(|| Converter::new(tupdesc, limits, sink));
        if converter.flow == Flow::Cap {
            capped = true;
            return Flow::Cap;
        }
        for index in 0..count {
            interrupt_check();
            if rows >= limits.max_rows {
                capped = true;
                return Flow::Cap;
            }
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

fn with_cursor(
    sql: &CStr,
    drain: bool,
    mut batch: impl FnMut(*mut pg_sys::HeapTuple, pg_sys::TupleDesc, usize) -> Flow,
) {
    // SAFETY: inside the job's transaction. SPI_connect gives a procedure
    // context under the transaction, so an ERROR frees all of this with the
    // abort. `read_only` false: with true SPI refuses `SHOW`; the
    // transaction is read-only either way. The snapshot is popped before
    // SPI_finish.
    unsafe {
        // On 18 and 19 SPI_connect only returns SPI_OK_CONNECT, SPI_prepare
        // returns NULL only unconnected, and SPI_cursor_open never: they raise.
        pg_sys::SPI_connect();
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
        let plan = pg_sys::SPI_prepare(sql.as_ptr(), 0, std::ptr::null_mut());
        let portal = pg_sys::SPI_cursor_open(
            std::ptr::null(),
            plan,
            std::ptr::null_mut(),
            std::ptr::null(),
            false,
        );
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
        if drain {
            // FETCH_ALL; the executor checks for interrupts as it reads.
            pg_sys::SPI_cursor_move(portal, true, c_long::MAX);
        }
        pg_sys::SPI_cursor_close(portal);
        pg_sys::PopActiveSnapshot();
        pg_sys::SPI_finish();
    }
}

/// Unix seconds of 2000-01-01, PostgreSQL's epoch.
const PG_EPOCH_UNIX: i64 = 946_684_800;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Bool,
    Timestamp,
    Date,
    Bytea,
    /// The text of the output function.
    Text,
}

impl Kind {
    fn of(type_oid: pg_sys::Oid, typed: bool) -> Kind {
        if !typed {
            return Kind::Text;
        }
        match type_oid {
            pg_sys::INT2OID => Kind::Int2,
            pg_sys::INT4OID => Kind::Int4,
            pg_sys::INT8OID => Kind::Int8,
            pg_sys::FLOAT4OID => Kind::Float4,
            pg_sys::FLOAT8OID => Kind::Float8,
            pg_sys::BOOLOID => Kind::Bool,
            pg_sys::TIMESTAMPOID | pg_sys::TIMESTAMPTZOID => Kind::Timestamp,
            pg_sys::DATEOID => Kind::Date,
            pg_sys::BYTEAOID => Kind::Bytea,
            _ => Kind::Text,
        }
    }
}

struct ColumnPlan {
    kind: Kind,
    attlen: i16,
    label: bool,
    output: pg_sys::FmgrInfo,
}

/// A converted value, before the row's values borrow it.
enum Converted<'r> {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Unix(i64),
    Text(Cow<'r, str>),
    Bytes(&'r [u8]),
}

struct Converter {
    columns: Vec<Option<ColumnPlan>>,
    limits: RowLimits,
    bytes: u64,
    encoding: Encoding,
    /// `Cap` when the sink refused the columns.
    flow: Flow,
    row_context: pg_sys::MemoryContext,
}

impl Converter {
    fn new(tupdesc: pg_sys::TupleDesc, limits: RowLimits, sink: &mut dyn RowSink) -> Converter {
        let typed = sink.typed();
        let encoding = Encoding::database();
        let mut names: Vec<String> = Vec::new();
        // SAFETY: `tupdesc` is the descriptor of a fetched batch. Every
        // query result's descriptor is the same for all batches. The output
        // functions keep their state in the context current here, SPI's
        // procedure context, which lives until SPI_finish; the row context
        // is its child.
        let (columns, row_context) = unsafe {
            let count = usize::try_from((*tupdesc).natts).unwrap_or(0);
            let mut columns = Vec::with_capacity(count);
            for column in 0..count {
                let attribute =
                    pg_sys::TupleDescAttr(tupdesc, c_int::try_from(column).unwrap_or(c_int::MAX));
                if (*attribute).attisdropped {
                    columns.push(None);
                    continue;
                }
                let type_oid = (*attribute).atttypid;
                let name = CStr::from_ptr((*attribute).attname.data.as_ptr()).to_bytes();
                let utf8 = to_utf8(encoding, name, &mut 0);
                names.push(
                    utf8.unwrap_or_else(|| String::from_utf8_lossy(name))
                        .into_owned(),
                );
                let mut output = pg_sys::InvalidOid;
                let mut varlena = false;
                pg_sys::getTypeOutputInfo(type_oid, &mut output, &mut varlena);
                let mut function = pg_sys::FmgrInfo::default();
                pg_sys::fmgr_info(output, &mut function);
                columns.push(Some(ColumnPlan {
                    kind: Kind::of(type_oid, typed),
                    attlen: (*attribute).attlen,
                    label: false,
                    output: function,
                }));
            }
            let row_context = pg_sys::AllocSetContextCreateInternal(
                pg_sys::CurrentMemoryContext,
                c"pg_argus row".as_ptr(),
                pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
            );
            (columns, row_context)
        };
        let described: Vec<Column<'_>> = names.iter().map(|name| Column { name }).collect();
        let mut labels = vec![false; described.len()];
        let flow = sink.columns(&described, &mut labels);
        let mut columns = columns;
        for (plan, label) in columns.iter_mut().flatten().zip(labels) {
            plan.label = label;
        }
        Converter {
            columns,
            limits,
            bytes: 0,
            encoding,
            flow,
            row_context,
        }
    }

    fn row(
        &mut self,
        tuple: pg_sys::HeapTuple,
        tupdesc: pg_sys::TupleDesc,
        sink: &mut dyn RowSink,
    ) -> Flow {
        let mut since_check: usize = 0;
        let mut replaced: u64 = 0;
        let mut cells: Vec<Converted<'_>> = Vec::with_capacity(self.columns.len());
        // SAFETY: `tuple` belongs to the batch of `tupdesc`; each value is
        // read or allocated in the row context, which is reset only after
        // the sink returns, so the slices outlive their use.
        let flow = unsafe {
            let caller = pg_sys::MemoryContextSwitchTo(self.row_context);
            let mut flow = None;
            for (column, plan) in self.columns.iter_mut().enumerate() {
                let Some(plan) = plan else {
                    continue;
                };
                let mut null = false;
                let datum = pg_sys::SPI_getbinval(tuple, tupdesc, column_number(column), &mut null);
                if null {
                    cells.push(Converted::Null);
                    continue;
                }
                // Design 6.8 step 5: the sizes before any detoast or copy.
                let raw = raw_size(plan.attlen, datum);
                self.bytes = self
                    .bytes
                    .saturating_add(u64::try_from(raw).unwrap_or(u64::MAX));
                if self.bytes > self.limits.max_bytes {
                    flow = Some(Flow::Cap);
                    break;
                }
                if plan.label && u64::try_from(raw).unwrap_or(u64::MAX) > self.limits.max_label_len
                {
                    crate::hooks::collector::label_rejected_raw();
                    sink.label_too_long();
                    flow = Some(Flow::Continue);
                    break;
                }
                since_check = since_check.saturating_add(raw);
                while since_check >= CHECK_BYTES {
                    since_check = since_check.saturating_sub(CHECK_BYTES);
                    interrupt_check();
                }
                cells.push(cell(plan, datum, self.encoding, &mut replaced));
            }
            pg_sys::MemoryContextSwitchTo(caller);
            flow
        };
        for _ in 0..replaced {
            sink.text_replaced();
        }
        let flow = flow.unwrap_or_else(|| {
            let values: Vec<Value<'_>> = cells.iter().map(Converted::value).collect();
            sink.row(&values)
        });
        drop(cells);
        // SAFETY: nothing borrows the row context any more.
        unsafe { pg_sys::MemoryContextReset(self.row_context) };
        flow
    }
}

impl Converted<'_> {
    fn value(&self) -> Value<'_> {
        match self {
            Converted::Null => Value::Null,
            Converted::Int(v) => Value::Int(*v),
            Converted::Float(v) => Value::Float(*v),
            Converted::Bool(v) => Value::Bool(*v),
            Converted::Unix(v) => Value::UnixSeconds(*v),
            Converted::Text(v) => Value::Text(v),
            Converted::Bytes(v) => Value::Bytes(v),
        }
    }
}

/// # Safety
///
/// `datum` is a value, not NULL, of a column with this `attlen`.
unsafe fn raw_size(attlen: i16, datum: pg_sys::Datum) -> usize {
    match attlen {
        // SAFETY: a varlena, maybe toasted: the size is read from its
        // header or toast pointer, without fetching it.
        -1 => unsafe { pg_sys::toast_raw_datum_size(datum) }
            .saturating_sub(usize::try_from(pg_sys::VARHDRSZ).unwrap_or(0)),
        // SAFETY: a cstring datum points to a NUL-terminated string.
        -2 => unsafe { CStr::from_ptr(datum.cast_mut_ptr()) }.count_bytes(),
        len => usize::try_from(len).unwrap_or(0),
    }
}

/// # Safety
///
/// `datum` is a value, not NULL, of the column of `plan`, read in the row
/// context, which outlives the cell.
unsafe fn cell<'r>(
    plan: &mut ColumnPlan,
    datum: pg_sys::Datum,
    encoding: Encoding,
    replaced: &mut u64,
) -> Converted<'r> {
    // SAFETY: as the function requires; each type matches its column's.
    unsafe {
        match plan.kind {
            Kind::Int2 => {
                return Converted::Int(i16::from_datum(datum, false).map_or(0, i64::from));
            }
            Kind::Int4 => {
                return Converted::Int(i32::from_datum(datum, false).map_or(0, i64::from));
            }
            Kind::Int8 => return Converted::Int(i64::from_datum(datum, false).unwrap_or(0)),
            Kind::Float4 => {
                return Converted::Float(f32::from_datum(datum, false).map_or(0.0, f64::from));
            }
            Kind::Float8 => return Converted::Float(f64::from_datum(datum, false).unwrap_or(0.0)),
            Kind::Bool => return Converted::Bool(bool::from_datum(datum, false).unwrap_or(false)),
            Kind::Bytea => {
                return Converted::Bytes(<&[u8]>::from_datum(datum, false).unwrap_or_default());
            }
            // Infinite times have no Unix seconds: their text goes on.
            Kind::Timestamp => {
                let micros = i64::from_datum(datum, false).unwrap_or(0);
                if micros != i64::MAX && micros != i64::MIN {
                    return Converted::Unix(
                        micros.div_euclid(1_000_000).saturating_add(PG_EPOCH_UNIX),
                    );
                }
            }
            Kind::Date => {
                let days = i32::from_datum(datum, false).unwrap_or(0);
                if days != i32::MAX && days != i32::MIN {
                    return Converted::Unix(
                        i64::from(days)
                            .saturating_mul(86_400)
                            .saturating_add(PG_EPOCH_UNIX),
                    );
                }
            }
            Kind::Text => {}
        }
        let text = CStr::from_ptr(pg_sys::OutputFunctionCall(&mut plan.output, datum)).to_bytes();
        to_utf8(encoding, text, replaced).map_or(Converted::Bytes(NOT_UTF8), Converted::Text)
    }
}

/// What an unconvertible text becomes: bytes that are not UTF-8, which drop
/// a label's row (`label`) and a value's sample (`conversion`).
const NOT_UTF8: &[u8] = &[0xff];

/// The database encoding and its conversion to UTF-8.
#[derive(Debug, Clone, Copy)]
struct Encoding {
    id: c_int,
    /// `InvalidOid` where there is none, or none is needed.
    to_utf8: pg_sys::Oid,
}

impl Encoding {
    /// Inside the job's transaction, for the catalog lookup.
    fn database() -> Encoding {
        // SAFETY: a plain read of the database's encoding, set at connection.
        let id = unsafe { pg_sys::GetDatabaseEncoding() };
        let to_utf8 = if id == utf8_id() || id == sql_ascii_id() {
            pg_sys::InvalidOid
        } else {
            // SAFETY: inside a transaction, as the catalog lookup needs; it
            // returns InvalidOid where there is no conversion.
            unsafe { pg_sys::FindDefaultConversionProc(id, utf8_id()) }
        };
        Encoding { id, to_utf8 }
    }
}

fn utf8_id() -> c_int {
    c_int::try_from(pg_sys::pg_enc::PG_UTF8).unwrap_or(c_int::MAX)
}

fn sql_ascii_id() -> c_int {
    c_int::try_from(pg_sys::pg_enc::PG_SQL_ASCII).unwrap_or(c_int::MAX)
}

/// Text in the database encoding as UTF-8 (design 6.3), or `None` where
/// it has no conversion. `SQL_ASCII` has none, so invalid UTF-8 is replaced
/// here and counted.
fn to_utf8<'r>(encoding: Encoding, text: &'r [u8], replaced: &mut u64) -> Option<Cow<'r, str>> {
    if encoding.id != utf8_id() && encoding.id != sql_ascii_id() && !text.is_ascii() {
        return convert(encoding, text).map(Cow::Owned);
    }
    Some(match std::str::from_utf8(text) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => {
            *replaced = replaced.saturating_add(1);
            String::from_utf8_lossy(text)
        }
    })
}

/// Input bytes per conversion call, so that the output buffer's size fits a
/// `c_int`.
const CONVERT_PIECE: usize = 1 << 16;

/// The conversion with `noError`, which stops at a character it cannot
/// convert instead of raising 22021 or 22P05.
fn convert(encoding: Encoding, text: &[u8]) -> Option<String> {
    if encoding.to_utf8 == pg_sys::InvalidOid {
        return None;
    }
    let growth = usize::try_from(pg_sys::MAX_CONVERSION_GROWTH).ok()?;
    let mut buffer = vec![
        0_u8;
        text.len()
            .min(CONVERT_PIECE)
            .saturating_mul(growth)
            .saturating_add(1)
    ];
    let capacity = c_int::try_from(buffer.len()).ok()?;
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text;
    while !rest.is_empty() {
        // Design S3: one interrupt check per piece, as per CHECK_BYTES read.
        interrupt_check();
        let piece = rest.len().min(CONVERT_PIECE);
        // SAFETY: `rest` has `piece` bytes to read, and `buffer` has
        // `capacity` bytes, at least `piece * MAX_CONVERSION_GROWTH + 1`, so
        // the whole piece is converted. The conversion only reads `src`. It
        // returns the bytes read and NUL-terminates its output.
        let read = unsafe {
            pg_sys::pg_do_encoding_conversion_buf(
                encoding.to_utf8,
                encoding.id,
                utf8_id(),
                rest.as_ptr().cast_mut(),
                c_int::try_from(piece).ok()?,
                buffer.as_mut_ptr(),
                capacity,
                true,
            )
        };
        // Nothing read: a character without conversion, or cut at the end.
        let read = usize::try_from(read)
            .ok()
            .filter(|read| (1..=piece).contains(read))?;
        let written = buffer.iter().position(|byte| *byte == 0)?;
        out.extend_from_slice(buffer.get(..written)?);
        rest = rest.get(read..)?;
    }
    String::from_utf8(out).ok()
}

fn column_number(index: usize) -> c_int {
    c_int::try_from(index).map_or(c_int::MAX, |index| index.saturating_add(1))
}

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

/// At most `i32::MAX`, the limit of a PostgreSQL timer.
fn timer_millis(duration: Duration) -> c_int {
    c_int::try_from(duration.as_millis()).unwrap_or(c_int::MAX)
}

fn millis(duration: Duration) -> CString {
    let text = format!("{}ms", timer_millis(duration));
    // A number and two letters have no NUL.
    CString::new(text).unwrap_or_default()
}

/// The statement timer goes first, so that it cannot fire during the abort.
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

/// A query's session-level advisory locks would outlive its job.
fn release_advisory_locks() {
    // SAFETY: the process has a PGPROC; USER_LOCKMETHOD is a valid method.
    unsafe { pg_sys::LockReleaseAll(pg_sys::USER_LOCKMETHOD as pg_sys::LOCKMETHODID, true) };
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
