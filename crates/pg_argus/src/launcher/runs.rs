//! The collectors that the launcher runs (design section 3.3): starts, the
//! two deadlines and the results, read without blocking.
#![expect(
    unsafe_code,
    reason = "the exit callback and worker handles of PostgreSQL"
)]

use std::cell::RefCell;
use std::ffi::c_int;
use std::time::SystemTime;

use argus_core::clock::Mono;
use argus_core::collector::{Deadlines, Phase};
use argus_core::plan::Start;
use argus_core::wire::{JobResult, Outcome, RunDef};
use pgrx::pg_sys;
use pgrx::prelude::*;

use crate::runs::{Poll, Run};

thread_local! {
    /// The handles of the running collectors, for the exit callback: an ERROR
    /// unwinds the launcher's frames before `proc_exit` runs it.
    static RUNNING: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

/// Terminates every collector still running, so that none outlives the
/// launcher without its deadlines (design section 3.2).
#[pg_guard]
unsafe extern "C-unwind" fn terminate_all(_code: c_int, _arg: pg_sys::Datum) {
    let handles = RUNNING.with(|r| r.try_borrow().map(|r| r.clone()).unwrap_or_default());
    for handle in handles {
        // SAFETY: handles of registered workers, in TopMemoryContext until
        // their run is closed, which removes them first; the call only marks
        // the slot, also of a worker that has already ended.
        unsafe { pg_sys::TerminateBackgroundWorker(handle as *mut pg_sys::BackgroundWorkerHandle) };
    }
}

/// Once, at the launcher's start.
pub(crate) fn register_exit() {
    // SAFETY: on the launcher's only thread, outside shmem_exit; the callback
    // is guarded and has the signature of pg_on_exit_callback.
    unsafe { pg_sys::before_shmem_exit(Some(terminate_all), pg_sys::Datum::from(0)) };
}

/// Kept in launcher memory; the self-metrics export them.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Counters {
    pub(crate) started: u64,
    pub(crate) no_slot: u64,
    pub(crate) failed: u64,
    pub(crate) deadline_connect: u64,
    pub(crate) deadline_run: u64,
    pub(crate) exits: u64,
    /// Exits with code 1: a collector that did not end every job.
    pub(crate) exits_failed: u64,
}

struct Active {
    start: Start,
    run: Run,
    started: Mono,
    observed_unix_nanos: u64,
    deadlines: Deadlines,
    terminated: bool,
    unchecked: bool,
}

/// A job's result, handed out before the next one is read.
pub(crate) struct Received {
    pub(crate) database: String,
    pub(crate) job: (String, [u8; 32]),
    pub(crate) observed_unix_nanos: u64,
    pub(crate) result: JobResult,
}

pub(crate) enum Event {
    Result(Received),
    Finished(Finished),
}

/// A run whose collector ended.
pub(crate) struct Finished {
    pub(crate) start: Start,
    /// The jobs whose result did not arrive.
    pub(crate) results: Vec<JobResult>,
    pub(crate) observed_unix_nanos: u64,
    pub(crate) connected: bool,
}

#[derive(Default)]
pub(crate) struct Runs {
    active: Vec<Active>,
    pub(crate) counters: Counters,
}

pub(crate) fn unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

impl Runs {
    /// Starts the collector of `start`. `unchecked`: its database was kept
    /// without the CONNECT check. False when no segment or slot was free.
    pub(crate) fn start(
        &mut self,
        start: Start,
        def: &RunDef,
        unchecked: bool,
    ) -> Result<(), Start> {
        let Some(mut run) = Run::create(def) else {
            self.counters.failed = self.counters.failed.saturating_add(1);
            return Err(start);
        };
        if !run.start(c"pg_argus_collector_main") {
            self.counters.no_slot = self.counters.no_slot.saturating_add(1);
            run.close();
            return Err(start);
        }
        self.counters.started = self.counters.started.saturating_add(1);
        RUNNING.with(|r| r.borrow_mut().push(run.worker() as usize));
        self.active.push(Active {
            start,
            run,
            started: Mono::now(),
            observed_unix_nanos: unix_nanos(),
            deadlines: Deadlines::new(def.limits.run_budget, def.limits.query_timeout),
            terminated: false,
            unchecked,
        });
        Ok(())
    }

    /// Terminates the collectors past a deadline.
    pub(crate) fn enforce(&mut self, now: Mono) {
        for a in &mut self.active {
            if a.terminated {
                continue;
            }
            if let Some(phase) = a.deadlines.passed(Some(a.started), a.run.connected(), now) {
                a.run.terminate();
                a.terminated = true;
                crate::hooks::launcher::collector_ended(a.run.connected(), true, now);
                let counter = match phase {
                    Phase::Connect => &mut self.counters.deadline_connect,
                    Phase::Run => &mut self.counters.deadline_run,
                };
                *counter = counter.saturating_add(1);
            }
        }
    }

    /// The next result or ended run, without waiting. While a run holds a
    /// decoded result that waits for its end marker, no other queue is read,
    /// so that one result at a time is in the launcher's memory (design
    /// section 6.9).
    pub(crate) fn next(&mut self) -> Option<Event> {
        if !crate::hooks::launcher::reads_queues() {
            return None;
        }
        let holding = self.active.iter().position(|a| a.run.holds());
        let mut i = holding.unwrap_or(0);
        loop {
            let a = self.active.get_mut(i)?;
            match a.run.poll() {
                // Also when this poll decoded the result that waits.
                Poll::Pending if holding.is_some() || a.run.holds() => return None,
                Poll::Pending => i = i.saturating_add(1),
                Poll::Result(result) => {
                    let job = usize::try_from(result.job)
                        .ok()
                        .and_then(|j| a.start.jobs.get(j));
                    if let Some(job) = job {
                        return Some(Event::Result(Received {
                            database: a.start.database.clone(),
                            job: job.clone(),
                            observed_unix_nanos: a.observed_unix_nanos,
                            result,
                        }));
                    }
                    crate::hooks::launcher::result_released();
                }
                Poll::Done(results) => return Some(Event::Finished(self.end(i, results))),
            }
        }
    }

    fn end(&mut self, i: usize, mut results: Vec<JobResult>) -> Finished {
        let a = self.active.swap_remove(i);
        let handle = a.run.worker() as usize;
        RUNNING.with(|r| r.borrow_mut().retain(|h| *h != handle));
        let connected = a.run.connected().is_some();
        if a.terminated {
            crate::hooks::launcher::collector_ended(a.run.connected(), false, Mono::now());
        }
        if a.terminated || !a.run.complete() {
            self.counters.exits_failed = self.counters.exits_failed.saturating_add(1);
        }
        a.run.close();
        self.counters.exits = self.counters.exits.saturating_add(1);
        // A collector that ends before it connects to a database kept
        // without the check lacked CONNECT (design section 6.8).
        if !connected && a.unchecked {
            for r in &mut results {
                r.outcome = Outcome::Denied;
            }
        }
        Finished {
            start: a.start,
            results,
            observed_unix_nanos: a.observed_unix_nanos,
            connected,
        }
    }

    /// The next deadline of a collector not yet terminated.
    pub(crate) fn next_deadline(&self) -> Option<Mono> {
        self.active
            .iter()
            .filter(|a| !a.terminated)
            .filter_map(|a| a.deadlines.next(Some(a.started), a.run.connected()))
            .map(|(_, at)| at)
            .min()
    }
}
