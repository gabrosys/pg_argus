//! Shared memory block and the hand-off slots (design section 3.4).
//!
//! [`BLOCK`] is one structure under one LWLock of the tranche `pg_argus`: the
//! PIDs and latches of the launcher and the exporters, the launcher epoch,
//! and one [`Slot`] per exporter. [`COUNTERS`] holds atomics that are read
//! without the lock. pgrx keeps each in a shared structure of its own.
//!
//! Every function here that takes the lock holds it for a few loads and
//! stores: it allocates nothing, raises nothing and waits for nothing else
//! under it. Latches are set after the release.
//!
//! A process that catches an ERROR outside a transaction may still hold the
//! lock: PostgreSQL's error recovery resets the interrupt holdoff, after
//! which the guard of pgrx skips its release. Such a process calls
//! [`release_after_caught_error`], or ends.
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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use argus_core::clock::{Deadline, Mono};
use argus_core::handoff::{Failed, Outcome, RequestKey, Slot, SlotState};
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, PgLwLock, pg_shmem_init};

/// Name of the structure and of the LWLock tranche.
const NAME: &std::ffi::CStr = c"pg_argus";

/// An exporter, and the index of its slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exporter {
    /// The metrics exporter.
    Metrics = 0,
    /// The logs exporter.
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

/// A process of the block: no PID is 0.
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

    /// The calling process.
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

/// The structure under the LWLock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Block {
    /// Incremented by each launcher start; the first launcher has epoch 1.
    epoch: u64,
    launcher: Process,
    exporters: [ExporterEntry; 2],
}

impl Block {
    const fn new() -> Block {
        Block {
            epoch: 0,
            launcher: Process::NONE,
            exporters: [ExporterEntry {
                process: Process::NONE,
                slot: Slot::new(),
            }; 2],
        }
    }

    fn entry(&mut self, exporter: Exporter) -> &mut ExporterEntry {
        // The array has one entry per variant, indexed by its discriminant.
        let [metrics, logs] = &mut self.exporters;
        match exporter {
            Exporter::Metrics => metrics,
            Exporter::Logs => logs,
        }
    }

    /// The state of `exporter`'s slot.
    pub(crate) fn slot(&mut self, exporter: Exporter) -> Slot {
        self.entry(exporter).slot
    }

    /// The published PID of `exporter`, 0 for none.
    pub(crate) fn exporter_pid(&mut self, exporter: Exporter) -> i32 {
        self.entry(exporter).process.pid
    }

    /// The published PID of the launcher, 0 for none.
    pub(crate) fn launcher_pid(&self) -> i32 {
        self.launcher.pid
    }

    /// The epoch of the newest launcher.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

// SAFETY: Block is plain data without a reference. Its two kinds of pointer
// are latches of PGPROC entries, which live in the main shared memory
// segment: every process of the server maps it at the same address, and it
// is never unmapped while a process runs. A pointer that outlives its process
// points to the latch of the next owner of the entry, which costs that
// process a spurious wake and nothing else.
unsafe impl PGRXSharedMemory for Block {}

/// Counters of the hand-off, per exporter, read without the lock.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// Requests that the launcher failed because no exporter ran.
    pub(crate) failed_by_launcher: [AtomicU64; 2],
    /// Requests of a dead exporter that its successor failed.
    pub(crate) failed_by_new_exporter: [AtomicU64; 2],
    /// Points or records an exporter did not deliver: left unsent at the
    /// deadline, alone above the size limit, refused alone, or dropped with
    /// a request (`argus_self_export_dropped_points_total`, design 10.1).
    pub(crate) undelivered: [AtomicU64; 2],
}

impl Counters {
    /// The value of `counter` for `exporter`.
    pub(crate) fn get(counter: &[AtomicU64; 2], exporter: Exporter) -> u64 {
        Self::cell(counter, exporter).load(Relaxed)
    }

    fn add(counter: &[AtomicU64; 2], exporter: Exporter) {
        Self::add_n(counter, exporter, 1);
    }

    /// Adds `n` to `counter` for `exporter`.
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

/// Requests the shared memory, through `shmem_request_hook` and
/// `shmem_startup_hook`, each chained to the one before. Called from
/// `_PG_init` while the postmaster preloads the library.
pub(crate) fn init() {
    pg_shmem_init!(BLOCK = Block::new());
    pg_shmem_init!(COUNTERS);
    #[cfg(feature = "test-hooks")]
    crate::test_hooks::handoff::init_shmem();
}

/// Runs `f` under the lock in exclusive mode. `f` must not allocate, raise or
/// wait.
pub(crate) fn with_block<R>(f: impl FnOnce(&mut Block) -> R) -> R {
    f(&mut BLOCK.exclusive())
}

/// Whether this process holds the lock.
pub(crate) fn lock_held_by_me() -> bool {
    // SAFETY: the tranche was requested in shmem_request_hook, so the lookup
    // finds it in every process of the server, and its lock lives in the main
    // shared memory segment.
    unsafe {
        let tranche = pg_sys::GetNamedLWLockTranche(NAME.as_ptr());
        pg_sys::LWLockHeldByMe(&raw mut (*tranche).lock)
    }
}

/// Releases every LWLock of this process, after an ERROR was caught outside
/// a transaction. Within a transaction its abort does the same.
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

/// Wakes the launcher.
pub(crate) fn wake_launcher() {
    set_latch(with_block(|block| block.launcher.latch));
}

/// Wakes `exporter`.
pub(crate) fn wake_exporter(exporter: Exporter) {
    set_latch(with_block(|block| block.entry(exporter).process.latch));
}

// ---------------------------------------------------------------- launcher

/// The epoch of this process, 0 before `launcher_start`.
static MY_EPOCH: AtomicU64 = AtomicU64::new(0);

/// The last request ID that this launcher offered, per exporter.
static LAST_OFFERED: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];

/// Starts a launcher: registers the exit callback, then, in one hold of the
/// lock, increments the epoch and publishes the PID and latch. Returns the
/// new epoch. Requests of older epochs are left to [`launcher_check`].
pub(crate) fn launcher_start() -> u64 {
    debug_assert_eq!(MY_EPOCH.load(Relaxed), 0, "a launcher starts once");
    register_exit(launcher_exit, 0);
    let epoch = with_block(|block| {
        block.epoch = block.epoch.saturating_add(1);
        block.launcher = Process::me();
        block.epoch
    });
    MY_EPOCH.store(epoch, Relaxed);
    epoch
}

/// Clears the launcher's PID and latch, when they are still this process's.
#[pg_guard]
unsafe extern "C-unwind" fn launcher_exit(_code: c_int, _arg: pg_sys::Datum) {
    let me = Process::me().pid;
    with_block(|block| {
        if block.launcher.pid == me {
            block.launcher = Process::NONE;
        }
    });
}

/// The launcher offers a request to `exporter` and wakes it. False when the
/// slot is not free; the launcher still owns the segment then.
///
/// The launcher never offers a key twice: its IDs increase within its epoch.
#[must_use = "the launcher still owns the segment of a refused request"]
pub(crate) fn offer(exporter: Exporter, key: RequestKey, handle: u32, deadline: Deadline) -> bool {
    let last = LAST_OFFERED.get(exporter as usize);
    debug_assert!(
        key.epoch == MY_EPOCH.load(Relaxed) && last.is_some_and(|last| key.id > last.load(Relaxed)),
        "a launcher offers each key once, with increasing IDs of its own epoch"
    );
    let (offered, latch) = with_block(|block| {
        let entry = block.entry(exporter);
        (entry.slot.offer(key, handle, deadline), entry.process.latch)
    });
    if offered {
        if let Some(last) = last {
            last.store(key.id, Relaxed);
        }
        set_latch(latch);
    }
    offered
}

/// What became of the launcher's own request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Own {
    /// Still in the slot, not ended.
    Pending,
    /// Ended with this outcome; the slot is free again and the launcher
    /// destroys the segment.
    Ended(Outcome),
    /// Not in the slot. Cannot happen to a launcher that offered it.
    Missing,
}

/// What [`launcher_check`] did, in one hold of the lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Checked {
    /// It freed a ready or done request of an older epoch.
    pub(crate) discarded_stale: bool,
    /// It failed a taken request of an older epoch first, because no
    /// exporter PID was published.
    pub(crate) failed_stale: bool,
    /// Whether an exporter PID was published.
    pub(crate) exporter_alive: bool,
    /// It failed the own request, because no exporter ran.
    pub(crate) failed: Failed,
    /// The own request, when the launcher has one.
    pub(crate) own: Option<Own>,
}

/// The launcher's work on `exporter`'s slot at every wake while the slot is
/// not free: fail a taken request of an older epoch whose exporter is gone,
/// discard a stale request, fail its own request when nobody else would end
/// it, read the outcome and free the slot (design 3.4: the launcher marks a
/// taken request failed when it finds the exporter PID cleared).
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

// ---------------------------------------------------------------- exporter

/// Whether this process registered the exporter exit callback.
static EXIT_ATTACHED: AtomicBool = AtomicBool::new(false);
/// Whether this process published itself as an exporter.
static PUBLISHED: AtomicBool = AtomicBool::new(false);

/// Registers the exporter's `before_shmem_exit` callback, once per process.
/// [`exporter_start`] calls it before it publishes the PID.
pub(crate) fn attach_exit_callback(exporter: Exporter) {
    if !EXIT_ATTACHED.swap(true, Relaxed) {
        register_exit(exporter_exit, exporter as usize);
    }
}

/// Clears the exporter's PID and latch, when they are still this process's,
/// and wakes the launcher. It reads nothing but the block and the process's
/// PID, so a FATAL anywhere before it leaves it nothing half written.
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

/// Starts an exporter: registers the exit callback, then, in one hold of the
/// lock, publishes the PID and latch and fails a request that a predecessor
/// had taken. True when it failed one; it then wakes the launcher.
///
/// This is the only hold in which a taken request can be a predecessor's, so
/// it looks there and only there, once per process.
pub(crate) fn exporter_start(exporter: Exporter) -> bool {
    attach_exit_callback(exporter);
    let again = PUBLISHED.swap(true, Relaxed);
    debug_assert!(!again, "an exporter publishes its PID once");
    let (reaped, latch) = with_block(|block| {
        let entry = block.entry(exporter);
        entry.process = Process::me();
        (
            !again && entry.slot.reap_by_new_exporter(),
            block.launcher.latch,
        )
    });
    if reaped {
        Counters::add(&COUNTERS.get().failed_by_new_exporter, exporter);
        set_latch(latch);
    }
    reaped
}

/// A request that the exporter took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Taken {
    /// Its key.
    pub(crate) key: RequestKey,
    /// Its segment.
    pub(crate) handle: u32,
    /// Its deadline.
    pub(crate) deadline: Deadline,
}

/// The exporter takes the ready request of its slot, if there is one.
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

/// The exporter writes the outcome of the request it took and wakes the
/// launcher. False when the slot no longer holds that request as taken.
#[must_use = "a refused outcome was not recorded"]
pub(crate) fn exporter_finish(exporter: Exporter, key: RequestKey, outcome: Outcome) -> bool {
    let (finished, latch) = with_block(|block| {
        let finished = block.entry(exporter).slot.finish(key, outcome);
        (finished, block.launcher.latch)
    });
    set_latch(latch);
    finished
}

// ---------------------------------------------------------------- segments

/// The header of a request segment.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct Header {
    epoch: u64,
    id: u64,
    len: u64,
}

const HEADER: usize = size_of::<Header>();

/// A request segment that the launcher created and maps. It goes away when
/// the launcher detaches it, or exits, and no exporter maps it.
///
/// No `Drop`: `dsm_detach` takes LWLocks, which an unwind after an ERROR
/// must not do. A segment that is not detached is unmapped when the process
/// ends.
#[derive(Debug)]
pub(crate) struct Created {
    seg: *mut pg_sys::dsm_segment,
}

impl Created {
    /// Creates a segment with the header of `key` and `payload`. None when
    /// the server has no segment left.
    pub(crate) fn new(key: RequestKey, payload: &[u8]) -> Option<Created> {
        let size = HEADER.checked_add(payload.len())?;
        let len = u64::try_from(payload.len()).ok()?;
        let flags = pg_sys::DSM_CREATE_NULL_IF_MAXSEGMENTS as c_int;
        // SAFETY: called on the process's only thread. Without a resource
        // owner the mapping stays until it is detached; dsm_pin_mapping makes
        // that so when the caller has one.
        let seg = unsafe { pg_sys::dsm_create(size, flags) };
        if seg.is_null() {
            return None;
        }
        // SAFETY: `seg` is a new mapping of `size` bytes, aligned to a page,
        // which nothing else uses yet.
        unsafe {
            pg_sys::dsm_pin_mapping(seg);
            let base = pg_sys::dsm_segment_address(seg).cast::<u8>();
            base.cast::<Header>().write(Header {
                epoch: key.epoch,
                id: key.id,
                len,
            });
            base.add(HEADER)
                .copy_from_nonoverlapping(payload.as_ptr(), payload.len());
        }
        Some(Created { seg })
    }

    /// The handle for the slot.
    pub(crate) fn handle(&self) -> u32 {
        // SAFETY: `seg` is mapped until `detach` consumes self.
        unsafe { pg_sys::dsm_segment_handle(self.seg) }
    }

    /// Detaches the segment, which destroys it unless an exporter maps it.
    pub(crate) fn detach(self) {
        // SAFETY: `seg` is mapped, and this consumes the only owner.
        unsafe { pg_sys::dsm_detach(self.seg) }
    }
}

/// Why [`Attached::new`] failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachError {
    /// The segment is gone: its launcher has exited.
    Gone,
    /// The header names another request, or a length that does not fit.
    Mismatch,
}

/// A request segment that an exporter maps.
#[derive(Debug)]
pub(crate) struct Attached {
    seg: *mut pg_sys::dsm_segment,
    len: usize,
}

impl Attached {
    /// Attaches the segment of `taken` and checks its header. The caller
    /// finishes the request as failed on an error, and sends nothing.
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
                Ok(Attached { seg, len })
            }
            _ => {
                Attached { seg, len: 0 }.detach();
                Err(AttachError::Mismatch)
            }
        }
    }

    /// The request.
    pub(crate) fn payload(&self) -> &[u8] {
        // SAFETY: `new` checked that the mapping holds `len` bytes after the
        // header; the launcher does not write them after the offer.
        unsafe {
            let base = pg_sys::dsm_segment_address(self.seg).cast::<u8>();
            std::slice::from_raw_parts(base.add(HEADER), self.len)
        }
    }

    /// Detaches the segment.
    pub(crate) fn detach(self) {
        // SAFETY: `seg` is mapped, and this consumes the only owner.
        unsafe { pg_sys::dsm_detach(self.seg) }
    }
}
