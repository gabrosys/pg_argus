//! What the metrics exporter makes of the sends of one request (design
//! sections 9.3, 10.1 and 10.2).

use crate::handoff::Outcome;
use crate::http::client::PostError;
use crate::http::retry::{Failure, SendOutcome, State};

/// The text of a failure, for the log.
#[must_use]
pub fn describe(failure: &Failure) -> String {
    match failure {
        Failure::Status(status) => format!("the endpoint answered with status {status}"),
        Failure::Error(error) => error.to_string(),
        Failure::TooLarge => "a point is above the request size limit".to_owned(),
        Failure::Undecodable => "the request cannot be split".to_owned(),
    }
}

/// The condition of design 10.2 that a failure belongs to.
#[must_use]
pub fn kind(failure: &Failure) -> &'static str {
    match failure {
        // The endpoint cannot be reached or does not take data now: the
        // statuses that 9.3 retries, and the errors of the connection.
        Failure::Status(429 | 502 | 503 | 504)
        | Failure::Error(PostError::Connect(_) | PostError::Timeout(_)) => "unavailable",
        Failure::Error(PostError::Tls(_)) => "tls",
        Failure::Error(PostError::Lookup(_) | PostError::LookupUnavailable(_)) => "lookup",
        Failure::Error(_) => "exchange",
        // The last row of 9.3, and a point refused alone.
        Failure::Status(_) => "refused",
        Failure::TooLarge => "too large",
        Failure::Undecodable => "undecodable",
    }
}

/// The values of `error.type` of a failed export (design 10.1): `_OTHER`
/// for a request that failed without a failure of its sends, then those of
/// [`kind`].
pub const ERROR_TYPES: [&str; 8] = [
    "_OTHER",
    "unavailable",
    "tls",
    "lookup",
    "exchange",
    "refused",
    "too large",
    "undecodable",
];

/// The index in [`ERROR_TYPES`] of the failure of a failed request.
#[must_use]
pub fn error_type(failure: Option<&Failure>) -> usize {
    failure
        .and_then(|f| ERROR_TYPES.iter().position(|t| *t == kind(f)))
        .unwrap_or(0)
}

/// A line for the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Log {
    /// The export fails, for this reason: a warning.
    Failed(String),
    /// The export works again.
    Recovered,
}

/// The failure condition of the exporter.
#[derive(Debug, Default)]
pub struct Condition {
    /// The kind of the failure that was logged last, while it lasts.
    failing: Option<&'static str>,
}

impl Condition {
    /// A failure of `kind`: logged when no failure, or one of another kind,
    /// was logged last.
    pub fn failed(&mut self, kind: &'static str, why: &str) -> Option<Log> {
        (self.failing.replace(kind) != Some(kind)).then(|| Log::Failed(why.to_owned()))
    }

    /// [`Condition::failed`] with the kind and text of `failure`.
    pub fn failure(&mut self, failure: &Failure) -> Option<Log> {
        self.failed(kind(failure), &describe(failure))
    }

    /// The export works: logged when a failure was.
    pub fn recovered(&mut self) -> Option<Log> {
        self.failing.take().map(|_| Log::Recovered)
    }

    /// What the end of a request logs. Points listed in `partial_success` are
    /// the endpoint's verdict on the data, not a failure of the export.
    pub fn ended(&mut self, totals: &Totals) -> Option<Log> {
        if totals.stopped {
            return None;
        }
        match (&totals.last_failure, totals.all_done) {
            (Some(failure), true) if totals.dropped > 0 => self.failure(failure),
            (_, true) => self.recovered(),
            (Some(failure), false) => self.failure(failure),
            (None, false) => None,
        }
    }
}

/// What the sends of one request added up to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Totals {
    accepted: u64,
    rejected: u64,
    dropped: u64,
    unsent: u64,
    /// The part of `unsent` that the deadline left: those of a shutdown are
    /// sent again at the next start, so they are not undelivered.
    expired: u64,
    /// Every send of the current round ended in `Done`.
    all_done: bool,
    /// A shutdown ended a send.
    stopped: bool,
    last_failure: Option<Failure>,
}

impl Default for Totals {
    fn default() -> Totals {
        Totals {
            accepted: 0,
            rejected: 0,
            dropped: 0,
            unsent: 0,
            expired: 0,
            all_done: true,
            stopped: false,
            last_failure: None,
        }
    }
}

impl Totals {
    /// Adds one send.
    pub fn add(&mut self, sent: &SendOutcome) {
        self.accepted = self.accepted.saturating_add(sent.accepted);
        self.rejected = self.rejected.saturating_add(sent.rejected);
        self.dropped = self.dropped.saturating_add(sent.dropped);
        if sent.last_failure.is_some() {
            self.last_failure.clone_from(&sent.last_failure);
        }
        match sent.state {
            State::Done => {}
            // What a cancel left is sent again.
            State::Cancelled => self.all_done = false,
            State::Stopped => {
                self.stopped = true;
                self.leave(sent.unsent);
            }
            State::Expired => {
                self.leave(sent.unsent);
                self.expired = self.expired.saturating_add(sent.unsent);
            }
            _ => self.leave(sent.unsent),
        }
    }

    /// `items` points are left unsent, and not sent again.
    pub fn leave(&mut self, items: u64) {
        self.all_done = false;
        self.unsent = self.unsent.saturating_add(items);
    }

    /// `items` points of a request that failed before it was sent: dropped
    /// with it (design 10.1), and not sent again.
    pub fn drop_unsent(&mut self, items: u64) {
        self.leave(items);
        self.dropped = self.dropped.saturating_add(items);
    }

    /// A new round of sends, after a reload, for what the last one left.
    pub fn next_round(&mut self) {
        self.all_done = true;
    }

    /// A shutdown ended a send.
    #[must_use]
    pub fn stopped(&self) -> bool {
        self.stopped
    }

    /// The points that count as undelivered (design 10.1): dropped alone,
    /// above the limit or with a request, and unsent at the deadline.
    #[must_use]
    pub fn undelivered(&self) -> u64 {
        self.dropped.saturating_add(self.expired)
    }

    /// The last failure of the sends.
    #[must_use]
    pub const fn last_failure(&self) -> Option<&Failure> {
        self.last_failure.as_ref()
    }

    /// The HTTP status of the last failed attempt, when it had one.
    #[must_use]
    pub const fn last_status(&self) -> Option<u16> {
        match self.last_failure {
            Some(Failure::Status(status)) => Some(status),
            _ => None,
        }
    }

    /// The outcome for the slot, for a request of `items` points.
    #[must_use]
    pub fn outcome(&self, items: u64) -> Outcome {
        let delivered =
            self.accepted >= items && self.rejected == 0 && self.dropped == 0 && self.unsent == 0;
        if self.stopped {
            Outcome::Failed
        } else if delivered && self.all_done {
            Outcome::Accepted
        } else if self.accepted > 0 {
            Outcome::PartiallyAccepted {
                accepted: self.accepted,
                rejected: self.rejected,
            }
        } else if self.all_done {
            // Everything was refused or dropped; nothing was left.
            Outcome::Rejected
        } else {
            Outcome::Failed
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;
    use crate::http::client::Cause;
    use crate::http::retry::Leftover;

    fn sent(state: State, accepted: u64, dropped: u64, unsent: u64) -> SendOutcome {
        SendOutcome {
            accepted,
            rejected: 0,
            unsent,
            dropped,
            too_large: 0,
            retries: 0,
            message: None,
            last_success: None,
            last_failure: None,
            leftover: Leftover::Nothing,
            state,
        }
    }

    fn failed(mut outcome: SendOutcome, failure: Failure) -> SendOutcome {
        outcome.last_failure = Some(failure);
        outcome
    }

    fn totals(sends: &[SendOutcome]) -> Totals {
        let mut totals = Totals::default();
        for send in sends {
            totals.add(send);
        }
        totals
    }

    #[test]
    fn kinds_group_the_failures_of_one_condition() {
        let cause = || Cause::new("x");
        let cases = [
            (Failure::Error(PostError::Connect(cause())), "unavailable"),
            (Failure::Error(PostError::Timeout(cause())), "unavailable"),
            (Failure::Error(PostError::Tls(cause())), "tls"),
            (Failure::Error(PostError::Lookup(cause())), "lookup"),
            (
                Failure::Error(PostError::LookupUnavailable(cause())),
                "lookup",
            ),
            (Failure::Error(PostError::Protocol(cause())), "exchange"),
            (Failure::Error(PostError::Shutdown), "exchange"),
            (Failure::Status(502), "unavailable"),
            (Failure::Status(503), "unavailable"),
            (Failure::Status(504), "unavailable"),
            (Failure::Status(429), "unavailable"),
            (Failure::Status(404), "refused"),
            (Failure::Status(413), "refused"),
            (Failure::TooLarge, "too large"),
            (Failure::Undecodable, "undecodable"),
        ];
        for (failure, expected) in cases {
            assert_eq!(kind(&failure), expected, "{failure:?}");
        }
        assert_eq!(
            describe(&Failure::Status(404)),
            "the endpoint answered with status 404"
        );
        assert_eq!(
            describe(&Failure::TooLarge),
            "a point is above the request size limit"
        );
    }

    /// 502 and 503 in turn are one condition: logged once when it starts and
    /// once when it clears (10.2).
    #[test]
    fn a_condition_is_logged_when_it_starts_changes_and_clears() {
        let mut c = Condition::default();
        assert_eq!(c.recovered(), None, "nothing failed");
        assert!(matches!(
            c.failure(&Failure::Status(502)),
            Some(Log::Failed(_))
        ));
        assert_eq!(c.failure(&Failure::Status(503)), None);
        assert_eq!(c.failure(&Failure::Status(502)), None);
        assert_eq!(
            c.failure(&Failure::Status(404)),
            Some(Log::Failed(
                "the endpoint answered with status 404".to_owned()
            )),
            "another kind"
        );
        assert_eq!(c.recovered(), Some(Log::Recovered));
        assert_eq!(c.recovered(), None);
    }

    #[test]
    fn a_delivered_request_is_accepted_and_ends_a_failure() {
        let t = totals(&[sent(State::Done, 1, 0, 0)]);
        assert_eq!(t.outcome(1), Outcome::Accepted);
        assert_eq!(t.undelivered(), 0);
        let mut c = Condition::default();
        c.failed("setup", "no endpoint is set");
        assert_eq!(c.ended(&t), Some(Log::Recovered));
    }

    /// A status of the last row of 9.3 drops the request: rejected, counted,
    /// logged once and not as a recovery.
    #[test]
    fn a_refused_request_is_dropped_and_logged_once() {
        let refused = failed(sent(State::Done, 0, 1, 0), Failure::Status(404));
        let t = totals(&[refused]);
        assert_eq!(t.outcome(1), Outcome::Rejected);
        assert_eq!(t.undelivered(), 1);
        let mut c = Condition::default();
        assert_eq!(
            c.ended(&t),
            Some(Log::Failed(
                "the endpoint answered with status 404".to_owned()
            ))
        );
        assert_eq!(c.ended(&t), None, "not again");
    }

    /// A point alone above the limit is dropped without a post (9.2), and
    /// logged with that reason.
    #[test]
    fn a_point_above_the_limit_is_dropped_and_logged() {
        let t = totals(&[failed(sent(State::Done, 0, 1, 0), Failure::TooLarge)]);
        assert_eq!(t.outcome(1), Outcome::Rejected);
        assert_eq!(t.undelivered(), 1);
        assert_eq!(
            Condition::default().ended(&t),
            Some(Log::Failed(
                "a point is above the request size limit".to_owned()
            ))
        );
    }

    /// A refusal that led to a split, whose halves were accepted, logs
    /// nothing (10.2).
    #[test]
    fn a_split_that_was_delivered_logs_nothing() {
        let t = totals(&[failed(sent(State::Done, 64, 0, 0), Failure::Status(413))]);
        assert_eq!(t.outcome(64), Outcome::Accepted);
        assert_eq!(t.undelivered(), 0);
        assert_eq!(Condition::default().ended(&t), None);
    }

    /// Points left at the deadline are undelivered (10.1); those of a
    /// shutdown are not, and a shutdown logs nothing.
    #[test]
    fn the_deadline_and_a_shutdown_leave_points() {
        let expired = failed(sent(State::Expired, 0, 0, 1), Failure::Status(503));
        let t = totals(&[expired]);
        assert_eq!(t.outcome(1), Outcome::Failed);
        assert_eq!(t.undelivered(), 1);
        assert!(matches!(
            Condition::default().ended(&t),
            Some(Log::Failed(_))
        ));
        let t = totals(&[sent(State::Stopped, 0, 0, 1)]);
        assert!(t.stopped());
        assert_eq!(t.outcome(1), Outcome::Failed);
        assert_eq!(t.undelivered(), 0);
        let mut c = Condition::default();
        c.failed("unavailable", "x");
        assert_eq!(c.ended(&t), None);
    }

    /// What a cancel left goes into the next round; a request that cannot
    /// be set up leaves its points, which are not undelivered.
    #[test]
    fn a_cancel_and_a_setup_failure_leave_the_request_open() {
        let mut t = totals(&[sent(State::Cancelled, 0, 0, 0)]);
        assert_eq!(t.outcome(1), Outcome::Failed);
        t.next_round();
        t.add(&sent(State::Done, 1, 0, 0));
        assert_eq!(t.outcome(1), Outcome::Accepted);
        let mut t = Totals::default();
        t.leave(1);
        assert_eq!(t.outcome(1), Outcome::Failed);
        assert_eq!(t.undelivered(), 0);
    }

    #[test]
    fn a_partly_accepted_request_carries_the_counts() {
        let mut partial = sent(State::Done, 3, 0, 0);
        partial.rejected = 2;
        assert_eq!(
            totals(&[partial]).outcome(5),
            Outcome::PartiallyAccepted {
                accepted: 3,
                rejected: 2
            }
        );
    }
}
