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

/// Kept in launcher memory; the self-metrics export them (task T9).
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

/// A run whose collector ended.
pub(crate) struct Finished {
    pub(crate) start: Start,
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

    /// Enforces the deadlines and takes the runs that ended, without waiting.
    pub(crate) fn poll(&mut self, now: Mono) -> Vec<Finished> {
        let mut finished = Vec::new();
        let mut i = 0;
        while let Some(a) = self.active.get_mut(i) {
            if !a.terminated
                && let Some(phase) = a.deadlines.passed(Some(a.started), a.run.connected(), now)
            {
                {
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
            let Poll::Done(mut results) = a.run.poll() else {
                i = i.saturating_add(1);
                continue;
            };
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
            finished.push(Finished {
                start: a.start,
                results,
                observed_unix_nanos: a.observed_unix_nanos,
                connected,
            });
        }
        finished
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
