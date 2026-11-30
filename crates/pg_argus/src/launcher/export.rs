//! The metric export tick of the launcher (design sections 3.4 and 9.3): one
//! request per hand-off, every request of an export with the same deadline.
#![cfg_attr(
    not(feature = "test-hooks"),
    expect(dead_code, reason = "some items are used only by the test hooks")
)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use argus_core::clock::{Deadline, Mono};
use argus_core::handoff::{Outcome, RequestKey};
use argus_core::otlp::{Cursor, Encoder, Resource};
use argus_core::snapshot::{Position, Snapshot};

use crate::exporter;
use crate::guc;
use crate::shmem::{self, Created, Exporter, Own};

/// What the exports did, for the self-metrics of section 10.1.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) ok: u64,
    pub(crate) partial: u64,
    pub(crate) error: u64,
    pub(crate) skipped: u64,
    /// Points left unsent at the deadline or above the byte cap; the exporter
    /// counts those it gave up in the shared counters.
    pub(crate) dropped_points: u64,
}

#[derive(Debug)]
struct InFlight {
    key: RequestKey,
    segment: Created,
}

#[derive(Debug)]
struct Current {
    tick: Mono,
    deadline: Mono,
    unix_nanos: u64,
    cursor: Cursor,
    accepted_any: bool,
    complete: bool,
    requests: u64,
}

#[derive(Debug)]
pub(crate) struct ExportState {
    epoch: u64,
    next_id: u64,
    enabled: bool,
    interval: Duration,
    encoder: Encoder,
    resource: Resource,
    next_tick: Mono,
    resume: Option<Position>,
    current: Option<Current>,
    in_flight: Option<InFlight>,
    counts: Counts,
}

/// The deadline of every request of an export.
fn deadline_after(interval: Duration) -> Duration {
    interval
        .saturating_mul(9)
        .checked_div(10)
        .unwrap_or_default()
}

fn unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

impl ExportState {
    /// The first tick is one export interval after `now`.
    pub(crate) fn new(epoch: u64, now: Mono) -> ExportState {
        let mut state = ExportState {
            epoch,
            next_id: 0,
            enabled: false,
            interval: Duration::from_secs(1),
            encoder: Encoder {
                max_points: 1,
                max_bytes: 1,
                version: env!("CARGO_PKG_VERSION"),
            },
            resource: Resource::new(&argus_core::otlp::ResourceInput::default()),
            next_tick: now,
            resume: None,
            current: None,
            in_flight: None,
            counts: Counts::default(),
        };
        state.configure();
        state.next_tick = now.saturating_add(state.interval);
        state
    }

    /// Reads the settings again, after a reload; an export under way keeps
    /// its deadline.
    pub(crate) fn configure(&mut self) {
        let export = exporter::resolve();
        self.enabled = guc::ENABLED.get() && export.metrics.is_some();
        self.interval = guc::seconds(&guc::EXPORT_INTERVAL).max(Duration::from_secs(1));
        self.encoder.max_points = export.max_points;
        self.encoder.max_bytes = export.max_request_bytes;
        self.resource = Resource::new(&export.resource);
    }

    pub(crate) fn counts(&self) -> Counts {
        self.counts
    }

    /// The tick of the export under way or of the last one.
    pub(crate) fn tick(&self) -> Option<Mono> {
        self.current.as_ref().map(|c| c.tick)
    }

    /// Takes the outcome of the request in the slot, starts the export of a
    /// due tick and hands over its next request. Returns when to wake next;
    /// the exporter sets the latch when it writes an outcome.
    pub(crate) fn wake(&mut self, snapshot: &Snapshot, now: Mono) -> Option<Mono> {
        self.check(now);
        self.advance(snapshot, now);
        if now >= self.next_tick {
            // Ticks missed while the launcher was busy are not made up.
            let mut tick = self.next_tick;
            while tick.saturating_add(self.interval) <= now {
                tick = tick.saturating_add(self.interval);
            }
            self.next_tick = tick.saturating_add(self.interval);
            if self.in_flight.is_some() || self.current.is_some() {
                self.counts.skipped = self.counts.skipped.saturating_add(1);
            } else if self.enabled && crate::hooks::launcher::exports_start() {
                self.current = Some(Current {
                    tick,
                    deadline: tick.saturating_add(deadline_after(self.interval)),
                    unix_nanos: unix_nanos(),
                    cursor: Cursor::start_after(self.resume.clone()),
                    accepted_any: false,
                    complete: true,
                    requests: 0,
                });
                self.advance(snapshot, now);
            }
        }
        let deadline = self.current.as_ref().map(|c| c.deadline);
        Some(deadline.map_or(self.next_tick, |d| d.min(self.next_tick)))
    }

    /// Reads the slot, and discards stale requests on every wake (3.4).
    fn check(&mut self, now: Mono) {
        let own = self.in_flight.as_ref().map(|f| f.key);
        let checked = shmem::launcher_check(Exporter::Metrics, self.epoch, own, now);
        let outcome = match checked.own {
            Some(Own::Ended(outcome)) => outcome,
            Some(Own::Missing) => Outcome::Failed,
            Some(Own::Pending) | None => return,
        };
        if let Some(flight) = self.in_flight.take() {
            flight.segment.detach();
        }
        if let Some(current) = self.current.as_mut() {
            match outcome {
                Outcome::Accepted => current.accepted_any = true,
                Outcome::PartiallyAccepted { accepted, .. } => {
                    current.accepted_any |= accepted > 0;
                    current.complete = false;
                }
                Outcome::Rejected | Outcome::Failed => current.complete = false,
            }
        }
    }

    /// Hands over the next request of the export under way, or ends it.
    fn advance(&mut self, snapshot: &Snapshot, now: Mono) {
        if self.in_flight.is_some() {
            return;
        }
        let Some(current) = self.current.as_mut() else {
            return;
        };
        if now >= current.deadline {
            let left = u64::try_from(current.cursor.remaining_points(snapshot)).unwrap_or(0);
            self.counts.dropped_points = self.counts.dropped_points.saturating_add(left);
            current.complete &= left == 0;
            self.resume = current.cursor.position();
            self.end();
            return;
        }
        loop {
            let Some(current) = self.current.as_mut() else {
                return;
            };
            let before = current.cursor.position();
            let Some(request) = self.encoder.next_request(
                snapshot,
                &self.resource,
                current.unix_nanos,
                &mut current.cursor,
            ) else {
                self.resume = None;
                self.end();
                return;
            };
            crate::hooks::launcher::request_encoded();
            let dropped = u64::try_from(request.dropped).unwrap_or(0);
            self.counts.dropped_points = self.counts.dropped_points.saturating_add(dropped);
            current.complete &= dropped == 0;
            if request.points == 0 {
                continue;
            }
            let points = u64::try_from(request.points).unwrap_or(0);
            self.next_id = self.next_id.saturating_add(1);
            let key = RequestKey {
                epoch: self.epoch,
                id: self.next_id,
            };
            let deadline = Deadline::At(current.deadline);
            let segment = Created::new(key, &request.body, points);
            match segment {
                Some(segment)
                    if !crate::hooks::export::offer_refused(key.id, &request.body)
                        && shmem::offer(Exporter::Metrics, key, segment.handle(), deadline) =>
                {
                    current.requests = current.requests.saturating_add(1);
                    self.in_flight = Some(InFlight { key, segment });
                }
                other => {
                    // The slot is taken by a request of an older epoch, or
                    // no segment is left: the export stops here.
                    if let Some(segment) = other {
                        segment.detach();
                    }
                    let first = current.requests == 0;
                    let left = u64::try_from(current.cursor.remaining_points(snapshot))
                        .unwrap_or(0)
                        .saturating_add(points);
                    if first {
                        self.counts.skipped = self.counts.skipped.saturating_add(1);
                        // The next export starts after this request, so that
                        // one that always fails keeps no other series from
                        // being sent (design section 9.3).
                        self.resume = current.cursor.position();
                        self.current = None;
                    } else {
                        self.counts.dropped_points =
                            self.counts.dropped_points.saturating_add(left);
                        current.complete = false;
                        // Not handed over: the next export starts with it.
                        self.resume = before;
                        self.end();
                    }
                }
            }
            return;
        }
    }

    fn end(&mut self) {
        let Some(current) = self.current.take() else {
            return;
        };
        let counter = if current.complete {
            &mut self.counts.ok
        } else if current.accepted_any {
            &mut self.counts.partial
        } else {
            &mut self.counts.error
        };
        *counter = counter.saturating_add(1);
    }
}
