//! The hand-off slot between the launcher and an exporter (design section
//! 3.4). Plain data without a pointer, so it can live in shared memory.

use crate::clock::{Deadline, Mono};

/// The identity of a request: what the slot and its segment's header carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RequestKey {
    /// The epoch of the launcher that made the request.
    pub epoch: u64,
    /// The request ID, unique within the epoch.
    pub id: u64,
}

/// What became of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The endpoint accepted all of it.
    Accepted,
    /// The endpoint accepted a part of it.
    PartiallyAccepted {
        /// Data points or log records accepted.
        accepted: u64,
        /// Data points or log records rejected.
        rejected: u64,
    },
    /// The endpoint rejected it.
    Rejected,
    /// It failed after retries, could not be attached, or lost its exporter.
    /// The endpoint may still have accepted it.
    Failed,
}

/// The state of a [`Slot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotState {
    /// No request.
    Free,
    /// The launcher offers a request that no exporter has attached.
    Ready,
    /// An exporter works on the request.
    Taken,
    /// The request ended and the launcher has not freed the slot yet.
    Done(Outcome),
}

/// What [`Slot::fail_dead`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Failed {
    /// Nothing: the request is not to be failed.
    No,
    /// It failed a request that was ready.
    Ready,
    /// It failed a request that was taken.
    Taken,
}

/// The hand-off slot of one exporter. See the [module](self) documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    state: SlotState,
    key: RequestKey,
    handle: u32,
    /// As [`Deadline::to_raw`] gives it.
    deadline: u64,
}

impl Default for Slot {
    fn default() -> Self {
        Self::new()
    }
}

impl Slot {
    /// A free slot.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: SlotState::Free,
            key: RequestKey { epoch: 0, id: 0 },
            handle: 0,
            deadline: 0,
        }
    }

    /// The state.
    #[must_use]
    pub const fn state(&self) -> SlotState {
        self.state
    }

    /// The request in the slot, or `None` when it is free.
    #[must_use]
    pub const fn key(&self) -> Option<RequestKey> {
        match self.state {
            SlotState::Free => None,
            _ => Some(self.key),
        }
    }

    /// The segment handle of the request, or `None` when the slot is free.
    #[must_use]
    pub const fn handle(&self) -> Option<u32> {
        match self.state {
            SlotState::Free => None,
            _ => Some(self.handle),
        }
    }

    /// The deadline of the request; none when the slot is free.
    #[must_use]
    pub const fn deadline(&self) -> Deadline {
        Deadline::from_raw(self.deadline)
    }

    /// The outcome of `key`, or `None` when the slot holds another request or
    /// `key` has not ended.
    #[must_use]
    pub fn outcome(&self, key: RequestKey) -> Option<Outcome> {
        match self.state {
            SlotState::Done(outcome) if self.key == key => Some(outcome),
            _ => None,
        }
    }

    /// The launcher offers a request. Refused when the slot is not free: the
    /// launcher skips the tick (metrics) or keeps the batch (events).
    #[must_use = "the launcher still owns the segment of a refused request"]
    pub fn offer(&mut self, key: RequestKey, handle: u32, deadline: Deadline) -> bool {
        if self.state != SlotState::Free {
            return false;
        }
        *self = Self {
            state: SlotState::Ready,
            key,
            handle,
            deadline: deadline.to_raw(),
        };
        true
    }

    /// The exporter takes a ready request, before it attaches the segment.
    #[must_use = "only a taken request may be attached"]
    pub fn take(&mut self, key: RequestKey) -> bool {
        if self.state != SlotState::Ready || self.key != key {
            return false;
        }
        self.state = SlotState::Taken;
        true
    }

    /// The exporter writes the outcome of the request it took.
    #[must_use = "a refused outcome was not recorded"]
    pub fn finish(&mut self, key: RequestKey, outcome: Outcome) -> bool {
        if self.state != SlotState::Taken || self.key != key {
            return false;
        }
        self.state = SlotState::Done(outcome);
        true
    }

    /// The launcher fails a request that nobody else would end before the
    /// exporter restarts. `exporter_alive` is read under the same hold of the lock.
    pub fn fail_dead(&mut self, key: RequestKey, exporter_alive: bool, now: Mono) -> Failed {
        if exporter_alive || self.key != key {
            return Failed::No;
        }
        let failed = match self.state {
            SlotState::Taken => Failed::Taken,
            SlotState::Ready if self.deadline().has_passed(now) => Failed::Ready,
            _ => return Failed::No,
        };
        self.state = SlotState::Done(Outcome::Failed);
        failed
    }

    /// A new exporter fails the request its predecessor had taken. Called once,
    /// where it publishes its PID: the slot does not know who took a request.
    pub fn reap_by_new_exporter(&mut self) -> bool {
        if self.state != SlotState::Taken {
            return false;
        }
        self.state = SlotState::Done(Outcome::Failed);
        true
    }

    /// The launcher frees the slot of a request that ended, after it read
    /// the [`outcome`](Self::outcome).
    #[must_use = "a refused call freed nothing, so the segment is still in use"]
    pub fn free(&mut self, key: RequestKey) -> bool {
        if !matches!(self.state, SlotState::Done(_)) || self.key != key {
            return false;
        }
        *self = Self::new();
        true
    }

    /// The launcher of `epoch` discards a request of an older one. A taken one
    /// stays, so the launcher calls this whenever the slot is not free.
    pub fn discard_stale(&mut self, epoch: u64) -> bool {
        match self.state {
            SlotState::Ready | SlotState::Done(_) if self.key.epoch < epoch => {
                *self = Self::new();
                true
            }
            _ => false,
        }
    }
}
