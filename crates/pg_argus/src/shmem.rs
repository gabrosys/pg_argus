//! Shared memory block and the hand-off slots (design section 3.4). Only this
//! module takes the LWLock, so the lints of `clippy.toml` are denied here.
#![deny(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types
)]
#![expect(
    unsafe_code,
    reason = "shared memory, latches, exit callbacks and segments of PostgreSQL"
)]
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(
        dead_code,
        reason = "without the test hooks nothing offers a request yet: the launcher side of the hand-off (offer, launcher_check, Created) has only the test launcher as its user"
    )
)]

use std::ffi::c_int;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use argus_core::clock::{Deadline, Mono};
use argus_core::handoff::{Failed, Outcome, RequestKey, Slot, SlotState};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, PgLwLock, pg_shmem_init};

const NAME: &std::ffi::CStr = c"pg_argus";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exporter {
    Metrics = 0,
    Logs = 1,
}

impl Exporter {
    const ALL: [Exporter; 2] = [Exporter::Metrics, Exporter::Logs];

    fn from_datum(arg: pg_sys::Datum) -> Option<Exporter> {
        Exporter::ALL
            .into_iter()
            .find(|exporter| *exporter as usize == arg.value())
    }
}

#[derive(Debug, Clone, Copy)]
struct Process {
    pid: i32,
    latch: *mut pg_sys::Latch,
}

impl Process {
    const NONE: Process = Process {
        pid: 0,
        latch: std::ptr::null_mut(),
    };

    fn me() -> Process {
        // SAFETY: both are set when the process starts, before this library
        // runs, and only its single thread writes them.
        unsafe {
            Process {
                pid: pg_sys::MyProcPid,
                latch: pg_sys::MyLatch,
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ExporterEntry {
    process: Process,
    slot: Slot,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Block {
    epoch: u64,
    /// The configuration generation: one more at each SIGHUP of the launcher.
    generation: u64,
    launcher: Process,
    exporters: [ExporterEntry; 2],
}

impl Block {
    const fn new() -> Block {
        Block {
            epoch: 0,
            generation: 0,
            launcher: Process::NONE,
            exporters: [ExporterEntry {
                process: Process::NONE,
                slot: Slot::new(),
            }; 2],
        }
    }

    fn entry(&mut self, exporter: Exporter) -> &mut ExporterEntry {
        let [metrics, logs] = &mut self.exporters;
        match exporter {
            Exporter::Metrics => metrics,
            Exporter::Logs => logs,
        }
    }
}

// SAFETY: Block is plain data without a reference. Its two kinds of pointer
// are latches of PGPROC entries, which live in the main shared memory
// segment: every process of the server maps it at the same address, and it
// is never unmapped while a process runs. A pointer that outlives its process
// points to the latch of the next owner of the entry, which costs that
// process a spurious wake and nothing else.
unsafe impl PGRXSharedMemory for Block {}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) failed_by_launcher: [AtomicU64; 2],
    pub(crate) failed_by_new_exporter: [AtomicU64; 2],
    pub(crate) undelivered: [AtomicU64; 2],
    /// `otel.sdk.exporter.*.exported` without and with `error.type`.
    pub(crate) exported: [AtomicU64; 2],
    pub(crate) not_exported: [AtomicU64; 2],
    /// `otel.sdk.exporter.operation.duration`, by exporter: one series per
    /// status and `error.type`, in the order they came, one of them kept for
    /// a success, and the last one for the errors that came once the others
    /// were taken.
    pub(crate) durations: [[Durations; DURATION_SERIES]; 2],
}

/// The duration series an exporter keeps. Until a success, which has no
/// `error.type`, has a series, the one before the last is kept for it. The
/// last one is kept for the errors whose status and `error.type` find no
/// other free series: they are observed in it as `error.type="_OTHER"`
/// without a status.
pub(crate) const DURATION_SERIES: usize = 32;

/// The bounds of the duration histogram, in seconds.
pub(crate) const DURATION_BOUNDS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

#[derive(Debug, Default)]
pub(crate) struct Durations {
    /// 0 while the series is free, else [`DurationKey::encode`].
    pub(crate) key: AtomicU64,
    pub(crate) buckets: [AtomicU64; 15],
    pub(crate) sum_nanos: AtomicU64,
    pub(crate) count: AtomicU64,
}

/// What tells the duration series apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DurationKey {
    /// The HTTP status, 0 for none.
    pub(crate) status: u16,
    /// The index of `error.type` in `argus_core::export::ERROR_TYPES`, or
    /// `None` for an operation that succeeded.
    pub(crate) error: Option<u8>,
}

impl DurationKey {
    const TAKEN: u64 = 1 << 32;

    fn encode(self) -> u64 {
        let error = self.error.map_or(0, |e| u64::from(e).saturating_add(1));
        Self::TAKEN | (u64::from(self.status) << 16) | error
    }

    pub(crate) fn decode(key: u64) -> Option<Self> {
        if key & Self::TAKEN == 0 {
            return None;
        }
        let status = u16::try_from((key >> 16) & 0xffff).ok()?;
        let error = u8::try_from(key & 0xffff).ok()?.checked_sub(1);
        Some(Self { status, error })
    }

    /// The key of the last series: `error.type` index 0 is `_OTHER` in
    /// `argus_core::export::ERROR_TYPES`, status 0 is none.
    pub(crate) const OVERFLOW: Self = Self {
        status: 0,
        error: Some(0),
    };

    /// Observes `length` in the series of this key among `series`, which it
    /// takes when none has the key yet, else in the last series, which has
    /// [`DurationKey::OVERFLOW`]. An error takes the last free series before
    /// that one only once a success has a series, so that a success never
    /// goes to the overflow series: the exporter's successes have one key,
    /// status 200 without `error.type`. One process writes a set of series.
    pub(crate) fn observe(self, series: &[Durations], length: std::time::Duration) {
        let Some((overflow, cells)) = series.split_last() else {
            return;
        };
        let key = self.encode();
        let overflow_key = Self::OVERFLOW.encode();
        // An operation of the overflow key has its series in the last one,
        // so that no two series have the same attributes.
        if key != overflow_key {
            let kept = cells.len().checked_sub(1);
            let may_take_kept = self.error.is_none()
                || cells.iter().any(|cell| {
                    Self::decode(cell.key.load(Relaxed)).is_some_and(|k| k.error.is_none())
                });
            for (at, cell) in cells.iter().enumerate() {
                let taken = cell.key.load(Relaxed);
                let found = taken == key
                    || (taken == 0
                        && (may_take_kept || Some(at) != kept)
                        && cell.key.compare_exchange(0, key, Relaxed, Relaxed).is_ok());
                if found {
                    cell.observe(length);
                    return;
                }
            }
        }
        // Only this function writes the key of the last series, and only
        // with the overflow key.
        let _ = overflow
            .key
            .compare_exchange(0, overflow_key, Relaxed, Relaxed);
        overflow.observe(length);
    }
}

impl Durations {
    fn observe(&self, length: std::time::Duration) {
        let seconds = length.as_secs_f64();
        let bucket = DURATION_BOUNDS
            .iter()
            .position(|b| seconds <= *b)
            .unwrap_or(DURATION_BOUNDS.len());
        if let Some(cell) = self.buckets.get(bucket) {
            cell.fetch_add(1, Relaxed);
        }
        let nanos = u64::try_from(length.as_nanos()).unwrap_or(u64::MAX);
        self.sum_nanos.fetch_add(nanos, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }
}

impl Counters {
    pub(crate) fn get(counter: &[AtomicU64; 2], exporter: Exporter) -> u64 {
        Self::cell(counter, exporter).load(Relaxed)
    }

    fn add(counter: &[AtomicU64; 2], exporter: Exporter) {
        Self::add_n(counter, exporter, 1);
    }

    pub(crate) fn add_n(counter: &[AtomicU64; 2], exporter: Exporter, n: u64) {
        Self::cell(counter, exporter).fetch_add(n, Relaxed);
    }

    fn cell(counter: &[AtomicU64; 2], exporter: Exporter) -> &AtomicU64 {
        let [metrics, logs] = counter;
        match exporter {
            Exporter::Metrics => metrics,
            Exporter::Logs => logs,
        }
    }
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Counters {}

// SAFETY: no other structure or tranche of the server is named `pg_argus`:
// the name is the library's.
pub(crate) static BLOCK: PgLwLock<Block> = unsafe { PgLwLock::new(NAME) };

// SAFETY: as for BLOCK, with a name of its own.
pub(crate) static COUNTERS: PgAtomic<Counters> = unsafe { PgAtomic::new(c"pg_argus counters") };

pub(crate) fn init() {
    pg_shmem_init!(BLOCK = Block::new());
    pg_shmem_init!(COUNTERS);
    pg_shmem_init!(STATUS = Status::new());
    crate::hooks::handoff::init_shmem();
}

/// `f` must not allocate, raise or wait.
fn with_block<R>(f: impl FnOnce(&mut Block) -> R) -> R {
    f(&mut BLOCK.exclusive())
}

#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Snapshot {
    pub(crate) slot: Slot,
    pub(crate) exporter_pid: i32,
    pub(crate) launcher_pid: i32,
    pub(crate) epoch: u64,
}

#[cfg(feature = "test-hooks")]
pub(crate) fn snapshot(exporter: Exporter) -> Snapshot {
    with_block(|block| {
        let launcher_pid = block.launcher.pid;
        let epoch = block.epoch;
        let entry = block.entry(exporter);
        Snapshot {
            slot: entry.slot,
            exporter_pid: entry.process.pid,
            launcher_pid,
            epoch,
        }
    })
}

#[cfg(feature = "test-hooks")]
pub(crate) fn under_lock(f: fn()) {
    with_block(|_| f());
}

pub(crate) fn lock_held_by_me() -> bool {
    // SAFETY: the tranche was requested in shmem_request_hook, so the lookup
    // finds it in every process of the server, and its lock lives in the main
    // shared memory segment.
    unsafe {
        let tranche = pg_sys::GetNamedLWLockTranche(NAME.as_ptr());
        pg_sys::LWLockHeldByMe(&raw mut (*tranche).lock)
    }
}

/// After an ERROR caught outside a transaction: error recovery resets the
/// interrupt holdoff, so pgrx's guard skips the release of the LWLock.
pub(crate) fn release_after_caught_error() {
    // SAFETY: called on the process's only thread, outside a critical
    // section; LWLockReleaseAll holds interrupts around each release itself.
    unsafe { pg_sys::LWLockReleaseAll() }
}

fn set_latch(latch: *mut pg_sys::Latch) {
    if !latch.is_null() {
        // SAFETY: a latch of a PGPROC entry, see `Block`; SetLatch on the
        // latch of a process that has gone is harmless.
        unsafe { pg_sys::SetLatch(latch) }
    }
}

fn register_exit(callback: unsafe extern "C-unwind" fn(c_int, pg_sys::Datum), arg: usize) {
    // SAFETY: called on the process's only thread, outside shmem_exit; the
    // callback is guarded and has the signature of pg_on_exit_callback.
    unsafe { pg_sys::before_shmem_exit(Some(callback), pg_sys::Datum::from(arg)) }
}

pub(crate) fn wake_launcher() {
    set_latch(with_block(|block| block.launcher.latch));
}

pub(crate) fn wake_exporter(exporter: Exporter) {
    set_latch(with_block(|block| block.entry(exporter).process.latch));
}

/// Requests of older epochs are left to [`launcher_check`].
pub(crate) fn launcher_start() -> u64 {
    register_exit(launcher_exit, 0);
    with_block(|block| {
        block.epoch = block.epoch.saturating_add(1);
        block.launcher = Process::me();
        block.epoch
    })
}

/// Whether the block still names this process as the launcher of `epoch`.
pub(crate) fn published(epoch: u64) -> bool {
    let me = Process::me().pid;
    with_block(|block| block.epoch == epoch && block.launcher.pid == me)
}

/// A reload of the launcher starts a new configuration generation.
pub(crate) fn new_generation() -> u64 {
    with_block(|block| {
        block.generation = block.generation.saturating_add(1);
        block.generation
    })
}

#[pg_guard]
unsafe extern "C-unwind" fn launcher_exit(_code: c_int, _arg: pg_sys::Datum) {
    let me = Process::me().pid;
    with_block(|block| {
        if block.launcher.pid == me {
            block.launcher = Process::NONE;
        }
    });
}

#[must_use = "the launcher still owns the segment of a refused request"]
pub(crate) fn offer(exporter: Exporter, key: RequestKey, handle: u32, deadline: Deadline) -> bool {
    let (offered, latch) = with_block(|block| {
        let entry = block.entry(exporter);
        (entry.slot.offer(key, handle, deadline), entry.process.latch)
    });
    if offered {
        set_latch(latch);
    }
    offered
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Own {
    Pending,
    Ended(Outcome),
    /// Cannot happen to a launcher that offered it.
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Checked {
    pub(crate) discarded_stale: bool,
    pub(crate) failed_stale: bool,
    pub(crate) exporter_alive: bool,
    pub(crate) failed: Failed,
    pub(crate) own: Option<Own>,
}

pub(crate) fn launcher_check(
    exporter: Exporter,
    epoch: u64,
    own: Option<RequestKey>,
    now: Mono,
) -> Checked {
    let checked = with_block(|block| {
        let entry = block.entry(exporter);
        let exporter_alive = entry.process.pid != 0;
        let failed_stale = match entry.slot.key() {
            Some(key) if key.epoch < epoch && entry.slot.state() == SlotState::Taken => {
                entry.slot.fail_dead(key, exporter_alive, now) != Failed::No
            }
            _ => false,
        };
        let discarded_stale = entry.slot.discard_stale(epoch);
        let (failed, own) = match own {
            None => (Failed::No, None),
            Some(key) => {
                let failed = entry.slot.fail_dead(key, exporter_alive, now);
                let state = match entry.slot.outcome(key) {
                    Some(outcome) if entry.slot.free(key) => Own::Ended(outcome),
                    _ if entry.slot.key() == Some(key) => Own::Pending,
                    _ => Own::Missing,
                };
                (failed, Some(state))
            }
        };
        Checked {
            discarded_stale,
            failed_stale,
            exporter_alive,
            failed,
            own,
        }
    });
    if checked.failed != Failed::No || checked.failed_stale {
        Counters::add(&COUNTERS.get().failed_by_launcher, exporter);
    }
    checked
}

/// It reads nothing but the block and the PID, so a FATAL anywhere before it
/// leaves it nothing half written.
#[pg_guard]
unsafe extern "C-unwind" fn exporter_exit(_code: c_int, arg: pg_sys::Datum) {
    let Some(exporter) = Exporter::from_datum(arg) else {
        return;
    };
    let me = Process::me().pid;
    let latch = with_block(|block| {
        let entry = block.entry(exporter);
        if entry.process.pid == me {
            entry.process = Process::NONE;
        }
        block.launcher.latch
    });
    set_latch(latch);
}

pub(crate) fn exporter_start(exporter: Exporter) -> bool {
    register_exit(exporter_exit, exporter as usize);
    let (reaped, latch) = with_block(|block| {
        let entry = block.entry(exporter);
        entry.process = Process::me();
        (entry.slot.reap_by_new_exporter(), block.launcher.latch)
    });
    if reaped {
        Counters::add(&COUNTERS.get().failed_by_new_exporter, exporter);
        set_latch(latch);
    }
    reaped
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Taken {
    pub(crate) key: RequestKey,
    pub(crate) handle: u32,
    pub(crate) deadline: Deadline,
}

pub(crate) fn exporter_take(exporter: Exporter) -> Option<Taken> {
    with_block(|block| {
        let slot = &mut block.entry(exporter).slot;
        let key = slot.key()?;
        let handle = slot.handle()?;
        let deadline = slot.deadline();
        (slot.state() == SlotState::Ready && slot.take(key)).then_some(Taken {
            key,
            handle,
            deadline,
        })
    })
}

#[must_use = "a refused outcome was not recorded"]
pub(crate) fn exporter_finish(exporter: Exporter, key: RequestKey, outcome: Outcome) -> bool {
    let (finished, latch) = with_block(|block| {
        let finished = block.entry(exporter).slot.finish(key, outcome);
        (finished, block.launcher.latch)
    });
    set_latch(latch);
    finished
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct Header {
    epoch: u64,
    id: u64,
    len: u64,
    /// Data points or log records in the request.
    points: u64,
}

const HEADER: usize = size_of::<Header>();

/// No `Drop`: `dsm_detach` takes LWLocks, which an unwind after an ERROR
/// must not do.
#[derive(Debug)]
pub(crate) struct Created {
    seg: *mut pg_sys::dsm_segment,
}

impl Created {
    pub(crate) fn new(key: RequestKey, payload: &[u8], points: u64) -> Option<Created> {
        let size = HEADER.checked_add(payload.len())?;
        let len = u64::try_from(payload.len()).ok()?;
        // Without a resource owner: the mapping stays until it is detached.
        let seg = crate::segment::create(size, crate::segment::Purpose::Request)?;
        // SAFETY: `seg` is a new mapping of `size` bytes, aligned to a page,
        // which nothing else uses yet.
        unsafe {
            let base = pg_sys::dsm_segment_address(seg).cast::<u8>();
            base.cast::<Header>().write(Header {
                epoch: key.epoch,
                id: key.id,
                len,
                points,
            });
            base.add(HEADER)
                .copy_from_nonoverlapping(payload.as_ptr(), payload.len());
        }
        Some(Created { seg })
    }

    pub(crate) fn handle(&self) -> u32 {
        // SAFETY: `seg` is mapped until `detach` consumes self.
        unsafe { pg_sys::dsm_segment_handle(self.seg) }
    }

    pub(crate) fn detach(self) {
        // SAFETY: `seg` is mapped, and this consumes the only owner.
        unsafe { pg_sys::dsm_detach(self.seg) }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachError {
    Gone,
    Mismatch,
}

#[derive(Debug)]
pub(crate) struct Attached {
    seg: *mut pg_sys::dsm_segment,
    len: usize,
    points: u64,
}

impl Attached {
    pub(crate) fn new(taken: &Taken) -> Result<Attached, AttachError> {
        // SAFETY: called on the process's only thread; dsm_attach returns
        // null for a handle whose segment is gone.
        let seg = unsafe { pg_sys::dsm_attach(taken.handle) };
        if seg.is_null() {
            return Err(AttachError::Gone);
        }
        // SAFETY: `seg` is mapped, and maps at least a page, so a header
        // fits; the launcher wrote it before the request was offered, under
        // the lock that this process took since.
        let (header, mapped) = unsafe {
            pg_sys::dsm_pin_mapping(seg);
            let base = pg_sys::dsm_segment_address(seg).cast::<Header>();
            (base.read(), pg_sys::dsm_segment_map_length(seg))
        };
        let len = usize::try_from(header.len).ok();
        let fits = len.is_some_and(|len| HEADER.checked_add(len).is_some_and(|end| end <= mapped));
        match len {
            Some(len) if fits && header.epoch == taken.key.epoch && header.id == taken.key.id => {
                Ok(Attached {
                    seg,
                    len,
                    points: header.points,
                })
            }
            _ => {
                Attached {
                    seg,
                    len: 0,
                    points: 0,
                }
                .detach();
                Err(AttachError::Mismatch)
            }
        }
    }

    pub(crate) fn payload(&self) -> &[u8] {
        // SAFETY: `new` checked that the mapping holds `len` bytes after the
        // header; the launcher does not write them after the offer.
        unsafe {
            let base = pg_sys::dsm_segment_address(self.seg).cast::<u8>();
            std::slice::from_raw_parts(base.add(HEADER), self.len)
        }
    }

    pub(crate) fn points(&self) -> u64 {
        self.points
    }

    pub(crate) fn detach(self) {
        // SAFETY: `seg` is mapped, and this consumes the only owner.
        unsafe { pg_sys::dsm_detach(self.seg) }
    }
}

/// What `argus.status()` reports besides the processes (design 10.3); the
/// launcher writes it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Status {
    /// The end of the last planning round, by both clocks; 0 for none.
    pub(crate) plan_unix_nanos: u64,
    pub(crate) plan_mono_nanos: u64,
    pub(crate) plan_ok: bool,
    /// The end of the last export of each signal and its outcome.
    pub(crate) export_unix_nanos: [u64; 2],
    pub(crate) export_outcome: [ExportOutcome; 2],
    pub(crate) error_unix_nanos: u64,
    pub(crate) error_len: usize,
    pub(crate) error: [u8; ERROR_BYTES],
}

pub(crate) const ERROR_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExportOutcome {
    None,
    Ok,
    Partial,
    Error,
}

impl ExportOutcome {
    pub(crate) fn name(self) -> Option<&'static str> {
        match self {
            ExportOutcome::None => None,
            ExportOutcome::Ok => Some("ok"),
            ExportOutcome::Partial => Some("partial"),
            ExportOutcome::Error => Some("error"),
        }
    }
}

impl Status {
    const fn new() -> Status {
        Status {
            plan_unix_nanos: 0,
            plan_mono_nanos: 0,
            plan_ok: false,
            export_unix_nanos: [0; 2],
            export_outcome: [ExportOutcome::None; 2],
            error_unix_nanos: 0,
            error_len: 0,
            error: [0; ERROR_BYTES],
        }
    }

    pub(crate) fn error(&self) -> Option<&str> {
        let bytes = self.error.get(..self.error_len)?;
        (!bytes.is_empty()).then(|| std::str::from_utf8(bytes).unwrap_or_default())
    }
}

// SAFETY: plain data without a pointer.
unsafe impl PGRXSharedMemory for Status {}

// SAFETY: as for BLOCK, with a name of its own.
pub(crate) static STATUS: PgLwLock<Status> = unsafe { PgLwLock::new(c"pg_argus status") };

/// `f` must not allocate, raise or wait.
pub(crate) fn update_status(f: impl FnOnce(&mut Status)) {
    f(&mut STATUS.exclusive());
}

pub(crate) fn status() -> Status {
    *STATUS.share()
}

/// Cut at a character boundary to the bytes that fit.
pub(crate) fn set_error(status: &mut Status, unix_nanos: u64, message: &str) {
    let mut len = message.len().min(ERROR_BYTES);
    while !message.is_char_boundary(len) {
        len = len.saturating_sub(1);
    }
    let bytes = message.as_bytes().get(..len).unwrap_or_default();
    if let Some(dst) = status.error.get_mut(..len) {
        dst.copy_from_slice(bytes);
    }
    status.error_len = len;
    status.error_unix_nanos = unix_nanos;
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Processes {
    pub(crate) launcher_pid: i32,
    pub(crate) exporter_pids: [i32; 2],
    pub(crate) exporter_busy: [bool; 2],
    pub(crate) generation: u64,
}

pub(crate) fn processes() -> Processes {
    with_block(|block| {
        let busy = |e: &ExporterEntry| e.slot.state() != SlotState::Free;
        let [metrics, logs] = &block.exporters;
        Processes {
            launcher_pid: block.launcher.pid,
            exporter_pids: [metrics.process.pid, logs.process.pid],
            exporter_busy: [busy(metrics), busy(logs)],
            generation: block.generation,
        }
    })
}
