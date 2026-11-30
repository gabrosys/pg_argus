//! The DSM segment of a collector run (design section 3.3): a header, the
//! encoded jobs and the result queue.
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "some items are used only by the test hooks")
)]
#![expect(unsafe_code, reason = "DSM segments and shm_mq through pg_sys")]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use argus_core::clock::Mono;
use argus_core::wire::VERSION;
use pgrx::{PgTryBuilder, pg_sys};

/// Room for the results of a run in flight (appendix B.6).
const QUEUE_BYTES: usize = 256 * 1024;

#[repr(C)]
struct Header {
    version: u32,
    launcher_pid: i32,
    /// `Mono` nanoseconds when the collector connected; 0 before.
    connected: AtomicU64,
    jobs_len: u64,
}

const fn maxalign(n: usize) -> usize {
    n.next_multiple_of(8)
}

const JOBS_AT: usize = maxalign(size_of::<Header>());

fn queue_at(jobs_len: usize) -> usize {
    maxalign(JOBS_AT.saturating_add(jobs_len))
}

/// What a new segment is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    /// The segment of a collector run.
    Run,
    /// The segment of an OTLP request handed to an exporter.
    Request,
}

/// `dsm_create`, with `None` at the limit of segments and in place of the
/// ERROR it raises when a segment does not fit (ENOSPC, dsm_impl.c:309 and
/// 911 on 18.7, also with `DSM_CREATE_NULL_IF_MAXSEGMENTS`): one collector
/// start or one export fails, and the launcher goes on. The mapping has no
/// resource owner. The failures of each purpose are logged when they start
/// and when they clear (design section 10.2).
pub(crate) fn create(size: usize, purpose: Purpose) -> Option<*mut pg_sys::dsm_segment> {
    let flags = i32::try_from(pg_sys::DSM_CREATE_NULL_IF_MAXSEGMENTS).unwrap_or(0);
    let size = crate::hooks::launcher::dsm_size(purpose, size);
    let owner = Owner::new();
    let created = PgTryBuilder::new(|| {
        // SAFETY: on the process's only thread, not in the postmaster; the
        // flag is a valid one, and the caller checks the result. pgrx puts
        // back the current memory context before it turns an ERROR into a
        // panic (pgrx-pg-sys 0.20.1 ffi.rs:205), and the catch flushes the
        // error state.
        Ok(unsafe { pg_sys::dsm_create(size, flags) })
    })
    // The message is copied to the Rust heap; the ERROR left no memory of
    // PostgreSQL that the copy needs.
    .catch_others(|caught| Err(crate::caught_report(&caught).message().to_owned()))
    .execute();
    let (seg, failure) = match created {
        Ok(seg) if seg.is_null() => (seg, Some(AT_LIMIT.to_owned())),
        Ok(seg) => (seg, None),
        Err(message) => {
            crate::shmem::release_after_caught_error();
            (std::ptr::null_mut(), Some(message))
        }
    };
    if !seg.is_null() {
        // SAFETY: a mapping that `owner` holds and has not released yet.
        unsafe { pg_sys::dsm_pin_mapping(seg) };
    }
    owner.release();
    report(purpose, failure.as_deref());
    (!seg.is_null()).then_some(seg)
}

/// The message of the ERROR that `dsm_create` raises at the limit without
/// `DSM_CREATE_NULL_IF_MAXSEGMENTS` (dsm.c:626 on 18.7).
const AT_LIMIT: &str = "too many dynamic shared memory segments";

/// Whether the last `create` of this process for each purpose failed, by
/// [`Purpose::Run`] and [`Purpose::Request`]: a request segment that fails at
/// every export is one condition, which the collector segments created in
/// between do not clear. Only the process's thread uses it.
static FAILING: [AtomicBool; 2] = [AtomicBool::new(false), AtomicBool::new(false)];

/// Logs the first failure of a run of them for `purpose`, with its message,
/// and the first success for `purpose` after it.
fn report(purpose: Purpose, failure: Option<&str>) {
    let [run, request] = &FAILING;
    let failing = match purpose {
        Purpose::Run => run,
        Purpose::Request => request,
    };
    match failure {
        Some(message) if !failing.swap(true, Ordering::Relaxed) => {
            crate::launcher::logged(|| {
                pgrx::log!("pg_argus: could not create a shared memory segment: {message}");
            });
        }
        None if failing.swap(false, Ordering::Relaxed) => {
            crate::launcher::logged(|| {
                pgrx::log!("pg_argus: shared memory segments can be created again");
            });
        }
        _ => {}
    }
}

/// The resource owner of one `dsm_create`: dsm_create allocates its descriptor
/// in TopMemoryContext and lists it before it can raise (dsm.c:537 and 576 on
/// 18.7), and only the release of an owner frees it then.
struct Owner {
    previous: pg_sys::ResourceOwner,
    owner: pg_sys::ResourceOwner,
}

impl Owner {
    fn new() -> Owner {
        // SAFETY: on the process's only thread; an owner without a parent,
        // which `release` deletes.
        unsafe {
            let previous = pg_sys::CurrentResourceOwner;
            let owner =
                pg_sys::ResourceOwnerCreate(std::ptr::null_mut(), c"pg_argus dsm_create".as_ptr());
            pg_sys::CurrentResourceOwner = owner;
            Owner { previous, owner }
        }
    }

    /// Detaches and frees what the owner still holds: the descriptor of a
    /// create that raised.
    fn release(self) {
        // SAFETY: the owner that `new` made, which is not current when it is
        // deleted (resowner.c ResourceOwnerDelete on 18.7). With `isTopLevel`
        // the lock phase does nothing for an owner without a parent, as for
        // the owner of an auxiliary process (ReleaseAuxProcessResources).
        unsafe {
            pg_sys::CurrentResourceOwner = self.previous;
            for phase in [
                pg_sys::ResourceReleasePhase::RESOURCE_RELEASE_BEFORE_LOCKS,
                pg_sys::ResourceReleasePhase::RESOURCE_RELEASE_LOCKS,
                pg_sys::ResourceReleasePhase::RESOURCE_RELEASE_AFTER_LOCKS,
            ] {
                pg_sys::ResourceOwnerRelease(self.owner, phase, false, true);
            }
            pg_sys::ResourceOwnerDelete(self.owner);
        }
    }
}

/// Mapped without a resource owner: the mapping lasts until `detach` or the
/// exit, not until the end of a transaction.
pub(crate) struct Segment {
    seg: *mut pg_sys::dsm_segment,
}

/// Restores the resource owner, also when the call in between raises.
struct NoOwner(pg_sys::ResourceOwner);

impl NoOwner {
    fn new() -> NoOwner {
        // SAFETY: a pointer of this process that only its thread writes;
        // with it NULL, dsm_attach makes a mapping without an owner
        // (dsm_create_descriptor, dsm.c 1201-1219 on 18.7).
        unsafe {
            let owner = pg_sys::CurrentResourceOwner;
            pg_sys::CurrentResourceOwner = std::ptr::null_mut();
            NoOwner(owner)
        }
    }
}

impl Drop for NoOwner {
    fn drop(&mut self) {
        // SAFETY: as in `new`; a plain store, no call into PostgreSQL.
        unsafe { pg_sys::CurrentResourceOwner = self.0 };
    }
}

impl Segment {
    /// The launcher's side: `None` at the limit of DSM segments.
    pub(crate) fn create(jobs: &[u8]) -> Option<Segment> {
        let queue = queue_at(jobs.len());
        let size = queue.saturating_add(QUEUE_BYTES);
        let seg = create(size, Purpose::Run)?;
        // SAFETY: the segment is `size` bytes, mapped at an address aligned
        // for any type; the header, the jobs and the queue fit at their
        // offsets. No other process has it yet.
        unsafe {
            let base = pg_sys::dsm_segment_address(seg).cast::<u8>();
            base.cast::<Header>().write(Header {
                version: VERSION,
                launcher_pid: pg_sys::MyProcPid,
                connected: AtomicU64::new(0),
                jobs_len: u64::try_from(jobs.len()).unwrap_or(u64::MAX),
            });
            std::ptr::copy_nonoverlapping(jobs.as_ptr(), base.add(JOBS_AT), jobs.len());
            let mq = pg_sys::shm_mq_create(base.add(queue).cast(), QUEUE_BYTES);
            pg_sys::shm_mq_set_receiver(mq, pg_sys::MyProc);
        }
        Some(Segment { seg })
    }

    /// The collector's side: `None` when the segment is gone or not of this
    /// format.
    pub(crate) fn attach(handle: pg_sys::dsm_handle) -> Option<Segment> {
        let owner = NoOwner::new();
        // SAFETY: any handle is accepted; an unknown one gives NULL.
        let seg = unsafe { pg_sys::dsm_attach(handle) };
        drop(owner);
        if seg.is_null() {
            return None;
        }
        let segment = Segment { seg };
        // SAFETY: the mapping is at least as long as the launcher made it;
        // the header is read only once its length is checked.
        let fits = unsafe {
            let len = pg_sys::dsm_segment_map_length(seg);
            len >= JOBS_AT && {
                let header = &*segment.header();
                let jobs = usize::try_from(header.jobs_len).unwrap_or(usize::MAX);
                header.version == VERSION
                    && queue_at(jobs).saturating_add(QUEUE_BYTES) <= len
                    && jobs <= len
            }
        };
        if fits {
            Some(segment)
        } else {
            segment.detach();
            None
        }
    }

    fn header(&self) -> *const Header {
        // SAFETY: a mapped segment starts with its header.
        unsafe { pg_sys::dsm_segment_address(self.seg).cast_const().cast() }
    }

    pub(crate) fn handle(&self) -> pg_sys::dsm_handle {
        // SAFETY: `seg` is mapped.
        unsafe { pg_sys::dsm_segment_handle(self.seg) }
    }

    pub(crate) fn jobs(&self) -> &[u8] {
        // SAFETY: `attach` or `create` checked that the jobs fit; they do not
        // change once the collector starts.
        unsafe {
            let len = usize::try_from((*self.header()).jobs_len).unwrap_or(0);
            std::slice::from_raw_parts(self.header().cast::<u8>().add(JOBS_AT), len)
        }
    }

    fn queue(&self) -> *mut pg_sys::shm_mq {
        // SAFETY: as in `jobs`; the queue follows them.
        unsafe {
            let len = usize::try_from((*self.header()).jobs_len).unwrap_or(0);
            pg_sys::dsm_segment_address(self.seg)
                .cast::<u8>()
                .add(queue_at(len))
                .cast()
        }
    }

    /// The receiver, in the launcher, which `create` made the receiver.
    pub(crate) fn receive_queue(&self) -> *mut pg_sys::shm_mq_handle {
        // SAFETY: the queue exists; detaching the segment detaches it.
        unsafe { pg_sys::shm_mq_attach(self.queue(), self.seg, std::ptr::null_mut()) }
    }

    /// The sender, in the collector.
    pub(crate) fn send_queue(&self) -> *mut pg_sys::shm_mq_handle {
        // SAFETY: as above; the sender is set before the attach, in this
        // process (shm_mq.c:224 on 18.7).
        unsafe {
            pg_sys::shm_mq_set_sender(self.queue(), pg_sys::MyProc);
            pg_sys::shm_mq_attach(self.queue(), self.seg, std::ptr::null_mut())
        }
    }

    pub(crate) fn connected(&self) -> Option<Mono> {
        // SAFETY: the header lives while the segment is mapped.
        let nanos = unsafe { (*self.header()).connected.load(Ordering::Acquire) };
        (nanos != 0).then(|| Mono::from_nanos(nanos))
    }

    /// Design 3.3 step 4, in the collector.
    pub(crate) fn mark_connected(&self) {
        // SAFETY: the header lives while the segment is mapped;
        // BackendPidGetProc returns null or the PGPROC of a live process,
        // whose latch is in shared memory.
        unsafe {
            let header = &*self.header();
            header
                .connected
                .store(Mono::now().as_nanos().max(1), Ordering::Release);
            let launcher = pg_sys::BackendPidGetProc(header.launcher_pid);
            if !launcher.is_null() {
                pg_sys::SetLatch(&raw mut (*launcher).procLatch);
            }
        }
    }

    pub(crate) fn detach(self) {
        // SAFETY: mapped by this process; the queue handles go with it.
        unsafe { pg_sys::dsm_detach(self.seg) };
    }
}
