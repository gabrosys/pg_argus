//! Retries, backoff and splitting of one OTLP request (design section 9.3).
//!
//! [`classify`] maps what [`Client::post`] returned to an [`Action`], by the
//! table of section 9.3. [`Sender::send`] holds one request, as an exporter
//! does (one in flight, section 9.1): it encodes the body once, posts it,
//! waits and posts again on a retry, and halves the body on a 400 or 413.
//! Everything that waits does so through [`Wait`], so a shutdown (S3) ends a
//! backoff at once, and nothing here starts a thread (S2).
//!
//! # The table
//!
//! | Response | Metrics | Logs |
//! |---|---|---|
//! | 2xx | [`Action::Accepted`] | same |
//! | 429, 502, 503, 504 | [`Action::Retry`] with the `Retry-After` | same |
//! | connection error, timeout | [`Action::Retry`] | same |
//! | 400, 413 | [`Action::Split`] | same |
//! | any other status | [`Action::Drop`] | [`Action::Block`] |
//! | TLS failure | [`Action::Retry`] | [`Action::Block`] |
//! | shutdown | [`Action::Stop`] | same |
//!
//! The failures of [`PostError`] without a row of their own: `Lookup` and
//! `LookupUnavailable` are connection errors (section 9.1: with no previous
//! address "the attempt fails as a connection error"); the exporter logs the
//! second with its own [`Reason`], and a reload ends the send through
//! [`Watch`]. `Tls` is a configuration error: logs block, as section 13.5
//! has them resume within `pg_argus.otlp_blocked_retry`, and metrics retry it
//! until the deadline. `Protocol` is retried as a connection error.
//!
//! # Retry-After and the backoff
//!
//! `Retry-After` is read in seconds or as an HTTP date in any of the three
//! formats of RFC 9110, is cut to one hour, and is zero for a date in the
//! past. Text that is neither is ignored. The wait is the larger of it and the
//! backoff, which advances either way, so a `Retry-After` of zero never
//! causes a retry without a wait. The backoff starts at 1 s, doubles up to
//! 60 s and is multiplied by a factor from 0.5 (included) to 1 (excluded),
//! from [`Jitter`].
//!
//! # Splitting
//!
//! A refused body is halved with [`halve_metrics`] or [`halve_logs`] and
//! each half is sent, the first one first, all inside the one deadline. The
//! halves that wait are on a stack, not in a recursion, so it holds at most
//! `1 + log2(n)` bodies for `n` items. A body above [`Request::max_bytes`] is
//! halved in the same way before it is posted (section 9.2). Before each
//! halving the deadline, a shutdown and [`Watch::cancelled`] are looked at.
//!
//! [`SendOutcome`] counts what was accepted, rejected, dropped and not sent;
//! [`Leftover`] holds the parts that were not delivered, so the caller never
//! sends a record twice. A send of logs has no deadline: its [`Watch`] is
//! told of each failed attempt (section 10.2) and asked at least once a
//! second whether to end, so that a reload applies.
//!
//! [`Client::post`]: super::client::Client::post
//! [`halve_metrics`]: crate::otlp::split::halve_metrics
//! [`halve_logs`]: crate::otlp::split::halve_logs

use std::borrow::Cow;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::client::{Client, PostError, Prepared, Response};
use super::endpoint::{Headers, Signal};
use super::wait::{Interest, Interrupt, Wait, Woken};
use crate::clock::{Clock, Deadline, SystemClock};
use crate::otlp::split::{Halves, halve_logs, halve_metrics};

/// The longest wait that a `Retry-After` can ask for.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(3600);
/// The first wait of the backoff.
const BACKOFF_START: Duration = Duration::from_secs(1);
/// The longest wait of the backoff, before the factor.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// The doublings after which the backoff is at its longest: 2^6 is above 60.
const BACKOFF_STEPS: u32 = 6;
/// The longest wait between two questions whether the send is cancelled.
const CANCEL_CHECK: Duration = Duration::from_secs(1);

// ---- classification ----

/// What to do about one response (section 9.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// The server has the data. Items that `partial_success` lists count as
    /// rejected.
    Accepted,
    /// Send again after a wait: the larger of the given one (from
    /// `Retry-After`) and the backoff.
    Retry(Option<Duration>),
    /// Halve the request and send each half.
    Split,
    /// Metrics: give the request up and count it.
    Drop,
    /// Logs: nothing is dropped. The caller tries again after
    /// `pg_argus.otlp_blocked_retry`, or at once after a reload.
    Block,
    /// A shutdown: end at once.
    Stop,
}

/// Why an [`Action`] was chosen, for a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// A 2xx status.
    Accepted,
    /// The status of the response.
    Status(u16),
    /// The connection failed.
    Connect,
    /// The attempt timed out.
    Timeout,
    /// The TLS handshake or the certificate failed.
    Tls,
    /// The host name did not resolve.
    Lookup,
    /// No lookup can run on this host (no `getent`, or the postmaster is
    /// PID 1): a condition of the configuration.
    LookupUnavailable,
    /// The answer was not HTTP/1.1, or the request could not be made.
    Protocol,
    /// A shutdown.
    Shutdown,
}

/// The [`Action`] of a result and the [`Reason`] for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Class {
    /// What to do.
    pub action: Action,
    /// Why.
    pub reason: Reason,
}

/// Decides what to do about the result of one post, by the table of section
/// 9.3. `now_unix` is the system clock in seconds, which a `Retry-After`
/// date is measured against.
#[must_use]
pub fn classify(result: &Result<Response, PostError>, signal: Signal, now_unix: u64) -> Class {
    let retry = |reason| Class {
        action: Action::Retry(None),
        reason,
    };
    match result {
        Ok(r) => {
            let (action, reason) = match r.status {
                200..=299 => (Action::Accepted, Reason::Accepted),
                429 | 502 | 503 | 504 => (
                    Action::Retry(
                        r.retry_after
                            .as_deref()
                            .and_then(|t| parse_retry_after(t, now_unix)),
                    ),
                    Reason::Status(r.status),
                ),
                400 | 413 => (Action::Split, Reason::Status(r.status)),
                _ => (
                    match signal {
                        Signal::Metrics => Action::Drop,
                        Signal::Logs => Action::Block,
                    },
                    Reason::Status(r.status),
                ),
            };
            Class { action, reason }
        }
        Err(PostError::Connect(_)) => retry(Reason::Connect),
        Err(PostError::Timeout(_)) => retry(Reason::Timeout),
        Err(PostError::Tls(_)) => Class {
            action: match signal {
                Signal::Metrics => Action::Retry(None),
                Signal::Logs => Action::Block,
            },
            reason: Reason::Tls,
        },
        Err(PostError::Lookup(_)) => retry(Reason::Lookup),
        Err(PostError::LookupUnavailable(_)) => retry(Reason::LookupUnavailable),
        Err(PostError::Shutdown) => Class {
            action: Action::Stop,
            reason: Reason::Shutdown,
        },
        // Protocol, and every kind that a later version of the client adds:
        // the request is sent again, as after a connection error.
        Err(_) => retry(Reason::Protocol),
    }
}

// ---- Retry-After ----

/// The wait that a `Retry-After` value asks for: whole seconds, or an HTTP
/// date (IMF-fixdate, RFC 850 or asctime) measured against `now_unix`. The
/// wait is cut to one hour, and is zero for a date that has passed. `None`
/// for anything else, which the caller ignores.
#[must_use]
pub fn parse_retry_after(text: &str, now_unix: u64) -> Option<Duration> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    if text.bytes().all(|b| b.is_ascii_digit()) {
        // More digits than a u64 holds is a wait of many years.
        let secs = text.parse::<u64>().unwrap_or(u64::MAX);
        return Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER));
    }
    let at = httpdate::parse_http_date(text).ok()?;
    // A date before 1970 has passed too.
    let at = at.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    Some(Duration::from_secs(at.saturating_sub(now_unix)).min(MAX_RETRY_AFTER))
}

// ---- backoff ----

/// The waits between attempts: 1 s, doubled each time, at most 60 s, each
/// multiplied by a factor from 0.5 (included) to 1 (excluded).
///
/// `rand` gives a number in `[0, 1)`; any other value, NaN included, is
/// brought into that range.
#[derive(Debug, Clone)]
pub struct Backoff<R> {
    rand: R,
    step: u32,
}

impl<R: FnMut() -> f64> Backoff<R> {
    /// A backoff at its first wait.
    pub const fn new(rand: R) -> Self {
        Self { rand, step: 0 }
    }

    /// The next wait, and the one after it is longer.
    pub fn next_delay(&mut self) -> Duration {
        let doublings = 1_u32.checked_shl(self.step.min(BACKOFF_STEPS)).unwrap_or(1);
        let base = BACKOFF_START.saturating_mul(doublings).min(BACKOFF_MAX);
        self.step = self.step.saturating_add(1);
        let u = (self.rand)();
        // Just below 1, so that the factor stays below 1.
        let u = if u.is_nan() {
            0.0
        } else {
            u.clamp(0.0, 0.999_999_999)
        };
        base.mul_f64(0.5 + 0.5 * u)
    }

    /// Starts again at the first wait, after a request went through.
    pub const fn reset(&mut self) {
        self.step = 0;
    }
}

/// A source of numbers in `[0, 1)` for the backoff.
pub trait Random: fmt::Debug + Send + Sync {
    /// The next number, from 0 (included) to 1 (excluded).
    fn unit(&self) -> f64;
}

/// The production [`Random`]: a counter hashed with the keys of a
/// [`RandomState`], which the standard library draws from the system. It is
/// not secure, and needs not be: it only spreads retries in time.
#[derive(Debug, Default)]
pub struct Jitter {
    keys: RandomState,
    count: AtomicU64,
}

impl Random for Jitter {
    fn unit(&self) -> f64 {
        let out = self
            .keys
            .hash_one(self.count.fetch_add(1, Ordering::Relaxed));
        // The top 53 bits, which an f64 holds exactly, over 2^53.
        #[allow(clippy::cast_precision_loss, reason = "53 bits fit an f64")]
        let mantissa = (out >> 11) as f64;
        mantissa / 9_007_199_254_740_992.0
    }
}

// ---- the sender ----

/// What [`Sender`] posts through: the [`Client`], or a script in a test.
pub trait Poster {
    /// Encodes `body` for [`post`](Self::post), once for a request, however
    /// often it is posted.
    fn prepare<'a>(&self, body: &'a [u8]) -> Prepared<'a>;

    /// Sends `body`, as [`Client::post`] does.
    ///
    /// # Errors
    ///
    /// [`PostError`], when no response came back.
    fn post(
        &self,
        headers: &Headers,
        body: &Prepared<'_>,
        timeout: Duration,
        mode: Interrupt,
    ) -> Result<Response, PostError>;
}

impl Poster for Client {
    fn prepare<'a>(&self, body: &'a [u8]) -> Prepared<'a> {
        Self::prepare(self, body)
    }

    fn post(
        &self,
        headers: &Headers,
        body: &Prepared<'_>,
        timeout: Duration,
        mode: Interrupt,
    ) -> Result<Response, PostError> {
        Self::post(self, headers, body, timeout, mode)
    }
}

impl<P: Poster + ?Sized> Poster for Arc<P> {
    fn prepare<'a>(&self, body: &'a [u8]) -> Prepared<'a> {
        (**self).prepare(body)
    }

    fn post(
        &self,
        headers: &Headers,
        body: &Prepared<'_>,
        timeout: Duration,
        mode: Interrupt,
    ) -> Result<Response, PostError> {
        (**self).post(headers, body, timeout, mode)
    }
}

/// Why something was not accepted, for a log line.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Failure {
    /// The server answered with this status.
    Status(u16),
    /// No answer came.
    Error(PostError),
    /// A point or record is alone above [`Request::max_bytes`]. It was not
    /// posted.
    TooLarge,
    /// A body above [`Request::max_bytes`] cannot be decoded, so it cannot be
    /// halved. It was not posted.
    Undecodable,
}

/// How a [`Sender::send`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum State {
    /// Every item was accepted, rejected or dropped.
    Done,
    /// The deadline came first. Items that were not sent are in
    /// [`SendOutcome::unsent`]. Metrics only, but the last send of the logs
    /// exporter has a deadline too, and nothing is dropped then either.
    Expired,
    /// Logs only: a status of the last row of the table, or a TLS failure,
    /// which the operator has to fix. Nothing was dropped.
    Blocked {
        /// [`Reason::Status`] or [`Reason::Tls`]; the cause of a TLS failure
        /// is in [`SendOutcome::last_failure`].
        reason: Reason,
    },
    /// A shutdown ended it.
    Stopped,
    /// The caller ended it ([`Watch::cancelled`]), for example to apply a
    /// reload. Nothing was dropped for it, and what was not delivered is in
    /// [`SendOutcome::leftover`].
    Cancelled,
}

/// What is left of a request that did not end in [`State::Done`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Leftover {
    /// Nothing: every item was dealt with.
    Nothing,
    /// All of the body the caller passed, which was never split. The caller
    /// still holds it.
    Whole,
    /// Bodies of the parts that were not delivered, in the order to send
    /// them. Parts that were delivered, rejected or dropped are not among
    /// them. The caller sends each as a request of its own. A part that was
    /// not reached can be above [`Request::max_bytes`]: its send halves it.
    Parts(Vec<LeftPart>),
}

/// A part of a request that was split and not delivered: an encoded request
/// of its own.
///
/// `Debug` prints the length of the body, which can hold query results and
/// server log text.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LeftPart {
    /// The encoded request.
    pub body: Vec<u8>,
    /// The data points or log records in it.
    pub items: u64,
}

impl fmt::Debug for LeftPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeftPart")
            .field("bytes", &self.body.len())
            .field("items", &self.items)
            .finish()
    }
}

/// One request for [`Sender::send`].
///
/// `Debug` prints the length of the body.
#[derive(Clone, Copy)]
pub struct Request<'a> {
    /// The encoded OTLP request.
    pub body: &'a [u8],
    /// The data points (metrics) or log records (logs) in `body`.
    ///
    /// The split of a count that is wrong is wrong in the same way; the
    /// halving itself works on the bodies.
    pub items: u64,
    /// `pg_argus.otlp_max_request_bytes`: no body above it is posted (section
    /// 9.2). A `body` that is larger is halved first, as one that the server
    /// refused, and a single point or record above it is counted as one that
    /// was refused. 0 counts as 1.
    pub max_bytes: usize,
    /// What `body` holds, which decides the column of the table.
    pub signal: Signal,
    /// When the request ends at the latest.
    pub deadline: Deadline,
    /// The configured headers.
    pub headers: &'a Headers,
    /// How every post and wait treats a pending shutdown.
    /// [`Interrupt::Ignore`] is for the last send of the logs exporter after
    /// SIGTERM, which a deadline bounds.
    pub mode: Interrupt,
}

impl fmt::Debug for Request<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("bytes", &self.body.len())
            .field("items", &self.items)
            .field("max_bytes", &self.max_bytes)
            .field("signal", &self.signal)
            .field("deadline", &self.deadline)
            .field("headers", &self.headers)
            .field("mode", &self.mode)
            .finish()
    }
}

/// The caller's side of a [`Sender::send`], which can take hours: without a
/// deadline, logs are retried for as long as the endpoint is down.
///
/// Both methods run on the calling thread between the steps of the send, so
/// they must not block. `()` never cancels and keeps nothing.
pub trait Watch {
    /// Whether the send has to end, for example because a reload changed the
    /// endpoint or turned the export off.
    ///
    /// It is asked after each post, before a body above
    /// [`Request::max_bytes`] is halved, and at least once a second in a
    /// wait. The
    /// [`Wait`] has consumed the wake of a reload by then, so the answer comes
    /// from the caller's own state. On `true` no further post is made and the
    /// send ends in [`State::Cancelled`], unless it has ended otherwise.
    fn cancelled(&mut self) -> bool {
        false
    }

    /// An attempt failed: the server did not accept the data. Called for
    /// each one, so that an outage can be logged when it starts (section
    /// 10.2), and before [`cancelled`](Self::cancelled) is asked. An attempt
    /// that a shutdown ended is none, and neither is what was not posted
    /// ([`Failure::TooLarge`], [`Failure::Undecodable`]).
    fn attempt_failed(&mut self, class: Class, failure: &Failure) {
        let _ = (class, failure);
    }
}

impl Watch for () {}

/// What [`Sender::send`] did with one request. The counts are of data
/// points for metrics and of log records for logs.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SendOutcome {
    /// Items the server took.
    pub accepted: u64,
    /// Items the server listed in `partial_success`, and logs records that it
    /// still refused alone, that are alone above [`Request::max_bytes`], or
    /// that were in a body that cannot be decoded.
    pub rejected: u64,
    /// Items not sent: the deadline, a block, a shutdown or a cancel came
    /// first.
    pub unsent: u64,
    /// Metrics only: points given up. A single point that was refused or is
    /// alone above [`Request::max_bytes`], a body that cannot be decoded, and
    /// a request that got a status of the last row of the table (with the
    /// parts of the request that had not been sent yet).
    pub dropped: u64,
    /// How many of `rejected` and `dropped` are alone above
    /// [`Request::max_bytes`] and were not posted, whatever came after them:
    /// [`last_failure`](Self::last_failure) can be a later one.
    pub too_large: u64,
    /// Attempts that repeated an earlier one. The first post of a half is
    /// none.
    pub retries: u32,
    /// The last `error_message` of a `partial_success`, as the client gave
    /// it: one clean line of at most 256 bytes.
    pub message: Option<String>,
    /// The status of the last answer that accepted data.
    pub last_success: Option<u16>,
    /// The last failure: of an attempt, or of what could not be posted at
    /// all. An attempt that a shutdown ended does not count.
    pub last_failure: Option<Failure>,
    /// What to send later.
    pub leftover: Leftover,
    /// How it ended.
    pub state: State,
}

/// The seconds of the system clock.
type UnixClock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Sends one request with retries (see the module documentation).
pub struct Sender<P = Client> {
    poster: P,
    wait: Arc<dyn Wait>,
    clock: Arc<dyn Clock>,
    random: Arc<dyn Random>,
    unix: UnixClock,
    otlp_timeout: Duration,
}

impl<P> fmt::Debug for Sender<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("otlp_timeout", &self.otlp_timeout)
            .finish_non_exhaustive()
    }
}

/// A part of the request that is waiting to be sent.
struct Part<'a> {
    body: Cow<'a, [u8]>,
    items: u64,
}

impl Sender<Client> {
    /// A sender on the real clocks, with [`Jitter`] for the factor.
    /// `wait` is the one the client was made with, and `otlp_timeout` is
    /// `pg_argus.otlp_timeout`.
    #[must_use]
    pub fn new(client: Client, wait: Arc<dyn Wait>, otlp_timeout: Duration) -> Self {
        Self::with_parts(
            client,
            wait,
            Arc::new(SystemClock),
            Arc::new(Jitter::default()),
            Arc::new(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
            }),
            otlp_timeout,
        )
    }
}

impl<P: Poster> Sender<P> {
    /// A sender on the given parts, which tests replace.
    #[must_use]
    pub fn with_parts(
        poster: P,
        wait: Arc<dyn Wait>,
        clock: Arc<dyn Clock>,
        random: Arc<dyn Random>,
        unix: UnixClock,
        otlp_timeout: Duration,
    ) -> Self {
        Self {
            poster,
            wait,
            clock,
            random,
            unix,
            otlp_timeout,
        }
    }

    /// Sends `request` until it is dealt with or its deadline, a shutdown, a
    /// block or `watch` ends it.
    ///
    /// Every attempt takes the smaller of `otlp_timeout` and the time left
    /// to the deadline, and none starts when no time is left. A wait that
    /// would reach the deadline is not made: no attempt could follow it, so
    /// the request ends then, with its items counted as unsent. Should a
    /// wait fail (it cannot, with no descriptor), the request stops as on a
    /// shutdown instead of spinning.
    #[must_use]
    pub fn send(&self, request: &Request<'_>, watch: &mut dyn Watch) -> SendOutcome {
        let Request {
            body,
            items,
            max_bytes,
            signal,
            deadline,
            headers,
            mode,
        } = *request;
        let mut out = SendOutcome {
            accepted: 0,
            rejected: 0,
            unsent: 0,
            dropped: 0,
            too_large: 0,
            retries: 0,
            message: None,
            last_success: None,
            last_failure: None,
            leftover: Leftover::Nothing,
            state: State::Done,
        };
        let mut stack = vec![Part {
            body: Cow::Borrowed(body),
            items,
        }];
        let mut split = false;
        let mut backoff = Backoff::new(|| self.random.unit());
        'parts: while let Some(part) = stack.pop() {
            if part.body.len() > max_bytes.max(1) {
                let end = self.ended(deadline, mode);
                let end = end.or_else(|| watch.cancelled().then_some(State::Cancelled));
                if let Some(state) = end {
                    stack.push(part);
                    out.state = state;
                    break;
                }
                match halve(&mut stack, part, signal) {
                    Ok(()) => split = true,
                    Err(Unsplit { items, undecodable }) => {
                        refuse(&mut out, signal, items);
                        out.last_failure = Some(if undecodable {
                            Failure::Undecodable
                        } else {
                            out.too_large = out.too_large.saturating_add(items);
                            Failure::TooLarge
                        });
                    }
                }
                continue;
            }
            let prepared = self.poster.prepare(&part.body);
            let mut repeated = false;
            loop {
                let left = deadline.remaining(self.clock.now());
                if left.is_some_and(|l| l.is_zero()) {
                    drop(prepared);
                    stack.push(part);
                    out.state = State::Expired;
                    break 'parts;
                }
                let timeout = left.map_or(self.otlp_timeout, |l| l.min(self.otlp_timeout));
                if repeated {
                    out.retries = out.retries.saturating_add(1);
                }
                let result = self.poster.post(headers, &prepared, timeout, mode);
                let class = classify(&result, signal, (self.unix)());
                if !matches!(class.action, Action::Accepted | Action::Stop) {
                    let failure = match &result {
                        Ok(r) => Failure::Status(r.status),
                        Err(e) => Failure::Error(e.clone()),
                    };
                    watch.attempt_failed(class, &failure);
                    out.last_failure = Some(failure);
                }
                let cancelled = watch.cancelled();
                match class.action {
                    // A body that was refused is not split either: what the
                    // reload brings may take it whole.
                    Action::Retry(_) | Action::Split if cancelled => {
                        drop(prepared);
                        stack.push(part);
                        out.state = State::Cancelled;
                        break 'parts;
                    }
                    Action::Accepted => {
                        let mut rejected = 0;
                        if let Ok(r) = result {
                            rejected = r.rejected.min(part.items);
                            out.last_success = Some(r.status);
                            out.message = r.message.or(out.message);
                        }
                        out.rejected = out.rejected.saturating_add(rejected);
                        out.accepted = out
                            .accepted
                            .saturating_add(part.items.saturating_sub(rejected));
                        backoff.reset();
                        if cancelled && !stack.is_empty() {
                            out.state = State::Cancelled;
                            break 'parts;
                        }
                        break;
                    }
                    Action::Retry(after) => {
                        let delay = after.unwrap_or_default().max(backoff.next_delay());
                        let time_left = deadline.remaining(self.clock.now());
                        let end = if time_left.is_some_and(|l| delay >= l) {
                            Some(State::Expired)
                        } else {
                            self.pause(delay, mode, watch)
                        };
                        if let Some(state) = end {
                            drop(prepared);
                            stack.push(part);
                            out.state = state;
                            break 'parts;
                        }
                        repeated = true;
                    }
                    Action::Split => {
                        // A refusal of a single item stands.
                        if part.items > 1
                            && let Some(state) = self.ended(deadline, mode)
                        {
                            drop(prepared);
                            stack.push(part);
                            out.state = state;
                            break 'parts;
                        }
                        match halve(&mut stack, part, signal) {
                            Ok(()) => split = true,
                            Err(Unsplit { items, .. }) => refuse(&mut out, signal, items),
                        }
                        break;
                    }
                    Action::Drop => {
                        let rest = stack
                            .iter()
                            .fold(part.items, |n, p| n.saturating_add(p.items));
                        out.dropped = out.dropped.saturating_add(rest);
                        stack.clear();
                        break 'parts;
                    }
                    Action::Block => {
                        drop(prepared);
                        stack.push(part);
                        out.state = State::Blocked {
                            reason: class.reason,
                        };
                        break 'parts;
                    }
                    Action::Stop => {
                        drop(prepared);
                        stack.push(part);
                        out.state = State::Stopped;
                        break 'parts;
                    }
                }
            }
        }
        out.unsent = stack.iter().fold(0, |n: u64, p| n.saturating_add(p.items));
        out.leftover = if stack.is_empty() {
            Leftover::Nothing
        } else if split {
            Leftover::Parts(
                stack
                    .into_iter()
                    .rev()
                    .map(|p| LeftPart {
                        items: p.items,
                        body: p.body.into_owned(),
                    })
                    .collect(),
            )
        } else {
            Leftover::Whole
        };
        out
    }

    /// How the request ends now, when the deadline has passed or a shutdown is
    /// pending that `mode` does not ignore.
    fn ended(&self, deadline: Deadline, mode: Interrupt) -> Option<State> {
        if deadline
            .remaining(self.clock.now())
            .is_some_and(|l| l.is_zero())
        {
            Some(State::Expired)
        } else if mode == Interrupt::OnShutdown && self.wait.shutdown_requested() {
            Some(State::Stopped)
        } else {
            None
        }
    }

    /// Waits `delay` through [`Wait`], asking `watch` at least every
    /// [`CANCEL_CHECK`]; a wake that is no shutdown goes on with what is left.
    /// Gives how the request ends, when it has to.
    fn pause(&self, delay: Duration, mode: Interrupt, watch: &mut dyn Watch) -> Option<State> {
        let end = self.clock.now().saturating_add(delay);
        loop {
            let left = end.saturating_since(self.clock.now());
            if left.is_zero() {
                return None;
            }
            match self
                .wait
                .wait(None, Interest::None, left.min(CANCEL_CHECK), mode)
            {
                // The time has passed, or a wake for someone else, which the
                // wait has consumed.
                Ok(Woken::TimedOut | Woken::Ready) => {}
                Ok(Woken::Shutdown) | Err(_) => return Some(State::Stopped),
            }
            if watch.cancelled() {
                return Some(State::Cancelled);
            }
        }
    }
}

/// A part that cannot be halved.
struct Unsplit {
    items: u64,
    /// Whether it does not decode. Else it has no more than one item.
    undecodable: bool,
}

/// Puts the halves of `part` on the stack, the first one on top.
fn halve(stack: &mut Vec<Part<'_>>, part: Part<'_>, signal: Signal) -> Result<(), Unsplit> {
    let halves = match signal {
        Signal::Metrics => halve_metrics(&part.body),
        Signal::Logs => halve_logs(&part.body),
    };
    let items = part.items;
    match halves {
        Halves::Two(first, second) => {
            let head = items / 2;
            let tail = items.saturating_sub(head);
            // The first half is sent first.
            stack.push(Part {
                body: Cow::Owned(second),
                items: tail,
            });
            stack.push(Part {
                body: Cow::Owned(first),
                items: head,
            });
            Ok(())
        }
        Halves::Single => Err(Unsplit {
            items,
            undecodable: false,
        }),
        Halves::Undecodable => Err(Unsplit {
            items,
            undecodable: true,
        }),
    }
}

/// Counts `items` that the server refused, or that are above the byte limit,
/// and that no split can narrow: logs records as rejected, metrics points as
/// dropped.
fn refuse(out: &mut SendOutcome, signal: Signal, items: u64) {
    match signal {
        Signal::Logs => out.rejected = out.rejected.saturating_add(items),
        Signal::Metrics => out.dropped = out.dropped.saturating_add(items),
    }
}
