//! The launcher's side of a collector run (design section 3.3): the
//! segment, the dynamic worker and the queue, read without blocking.
#![expect(unsafe_code, reason = "dynamic workers and shm_mq through pg_sys")]

use std::ffi::CStr;

use argus_core::clock::Mono;
use argus_core::result::RunResult;
use argus_core::wire::{self, JobResult, Message, Outcome, RunDef};
use pgrx::pg_sys;

use crate::collector;
use crate::hooks::launcher as hooks;
use crate::segment::Segment;

pub(crate) struct Run {
    segment: Segment,
    queue: *mut pg_sys::shm_mq_handle,
    worker: *mut pg_sys::BackgroundWorkerHandle,
    /// The one result decoded and waiting for its end marker.
    held: Option<JobResult>,
    delivered: Vec<bool>,
    ended: Vec<bool>,
    done: bool,
    received: (u32, u32),
}

pub(crate) enum Poll {
    Pending,
    /// A job's result, after its end marker. The next result stays in the
    /// queue until the following poll (design section 6.9).
    Result(JobResult),
    /// The collector ended: an `error` for each job whose result did not
    /// arrive with its end marker, whose partial result is discarded.
    Done(Vec<JobResult>),
}

/// What one message does to the run.
enum Taken {
    Next,
    Result(JobResult),
    /// A message that the collector cannot have sent.
    Invalid,
}

impl Run {
    /// `None` at the limit of DSM segments.
    pub(crate) fn create(def: &RunDef) -> Option<Run> {
        let segment = Segment::create(&wire::encode_run(def))?;
        let queue = segment.receive_queue();
        let jobs = def.jobs.len();
        Some(Run {
            segment,
            queue,
            worker: std::ptr::null_mut(),
            held: None,
            delivered: vec![false; jobs],
            ended: vec![false; jobs],
            done: false,
            received: (0, 0),
        })
    }

    /// False when no worker slot is free.
    pub(crate) fn start(&mut self, function: &CStr) -> bool {
        let mut worker = collector::worker(function, pg_sys::Datum::from(self.segment.handle()));
        // SAFETY: `worker` is complete; the handle is allocated in
        // TopMemoryContext, which `close` frees it from. Passing it to the
        // queue makes a collector that dies before it attaches be seen at
        // once (shm_mq.c:1179 on 18.7).
        unsafe {
            let caller = pg_sys::MemoryContextSwitchTo(pg_sys::TopMemoryContext);
            let registered = pg_sys::RegisterDynamicBackgroundWorker(&mut worker, &mut self.worker);
            pg_sys::MemoryContextSwitchTo(caller);
            if registered {
                pg_sys::shm_mq_set_handle(self.queue, self.worker);
            }
            registered
        }
    }

    /// The worker's handle, null before `start` succeeds.
    pub(crate) fn worker(&self) -> *mut pg_sys::BackgroundWorkerHandle {
        self.worker
    }

    pub(crate) fn connected(&self) -> Option<Mono> {
        self.segment.connected()
    }

    pub(crate) fn terminate(&self) {
        if !self.worker.is_null() {
            // SAFETY: the handle came from the registration; the call only
            // marks the slot.
            unsafe { pg_sys::TerminateBackgroundWorker(self.worker) };
        }
    }

    /// Reads the queue up to the next result whose end marker arrived, and
    /// returns at once.
    pub(crate) fn poll(&mut self) -> Poll {
        while !self.done {
            let mut len: usize = 0;
            let mut data: *mut std::ffi::c_void = std::ptr::null_mut();
            // SAFETY: the receiver's handle; with `nowait` the call does not
            // wait. The data lives until the next receive.
            let status = unsafe { pg_sys::shm_mq_receive(self.queue, &mut len, &mut data, true) };
            match status {
                pg_sys::shm_mq_result::SHM_MQ_SUCCESS => {
                    // SAFETY: `len` bytes at `data`, as the queue returned
                    // them.
                    let bytes = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), len) };
                    let taken = self.take(wire::decode_message(bytes));
                    if self.ended.iter().all(|ended| *ended) {
                        self.done = true;
                    }
                    match taken {
                        Taken::Next => {}
                        Taken::Result(result) => return Poll::Result(result),
                        Taken::Invalid => {
                            self.terminate();
                            self.done = true;
                        }
                    }
                }
                pg_sys::shm_mq_result::SHM_MQ_WOULD_BLOCK => return Poll::Pending,
                _ => self.done = true,
            }
        }
        Poll::Done(self.finish())
    }

    /// A decoded result is waiting for its end marker.
    pub(crate) fn holds(&self) -> bool {
        self.held.is_some()
    }

    /// Every job sent its end marker: the collector exits with code 0.
    pub(crate) fn complete(&self) -> bool {
        self.ended.iter().all(|ended| *ended)
    }

    /// The results and the end markers received.
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "only the test launcher reports it")
    )]
    pub(crate) fn received(&self) -> (u32, u32) {
        self.received
    }

    /// Holds a result until its end marker, which hands it out.
    fn take(&mut self, message: Result<Message, wire::WireError>) -> Taken {
        let index = |job: u32| usize::try_from(job).ok();
        match message {
            Ok(Message::Result(result)) => {
                hooks::result_decoded();
                self.received.0 = self.received.0.saturating_add(1);
                let open = index(result.job)
                    .and_then(|job| self.delivered.get(job))
                    .is_some_and(|delivered| !delivered);
                // A job out of range or already handed out, or a second
                // result before the end marker of the first.
                if !open || self.held.is_some() {
                    hooks::result_released();
                    self.discard();
                    return Taken::Invalid;
                }
                self.held = Some(result);
                Taken::Next
            }
            Ok(Message::End { job }) => {
                self.received.1 = self.received.1.saturating_add(1);
                let Some(slot) = index(job) else {
                    return Taken::Invalid;
                };
                let Some(ended) = self.ended.get_mut(slot) else {
                    return Taken::Invalid;
                };
                *ended = true;
                match self.held.take() {
                    Some(result) if result.job == job => {
                        if let Some(delivered) = self.delivered.get_mut(slot) {
                            *delivered = true;
                        }
                        Taken::Result(result)
                    }
                    Some(_) => {
                        hooks::result_released();
                        Taken::Invalid
                    }
                    None => Taken::Next,
                }
            }
            Err(_) => Taken::Invalid,
        }
    }

    /// Drops the result waiting for its end marker.
    fn discard(&mut self) {
        if self.held.take().is_some() {
            hooks::result_released();
        }
    }

    /// An `error` for each job whose result was not handed out.
    fn finish(&mut self) -> Vec<JobResult> {
        self.discard();
        (0_u32..)
            .zip(&self.delivered)
            .filter(|(_, delivered)| !**delivered)
            .map(|(job, _)| JobResult {
                job,
                outcome: Outcome::Error { sqlstate: 0 },
                rows: 0,
                duration: std::time::Duration::ZERO,
                text_replaced: 0,
                result: RunResult {
                    series: Vec::new(),
                    dropped: argus_core::result::Dropped::default(),
                    capped_series: None,
                },
            })
            .collect()
    }

    /// Detaching ends a collector's sends with `SHM_MQ_DETACHED`.
    pub(crate) fn close(self) {
        // SAFETY: the handles are this run's; the queue is detached before
        // its segment, and the worker handle is a palloc'd chunk.
        unsafe {
            pg_sys::shm_mq_detach(self.queue);
            if !self.worker.is_null() {
                pg_sys::pfree(self.worker.cast());
            }
        }
        self.segment.detach();
    }
}
