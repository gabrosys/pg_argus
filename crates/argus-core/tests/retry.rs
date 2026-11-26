//! Tests of the retry rules (design section 9.3): the table of responses,
//! `Retry-After`, the backoff, and the state machine of `Sender::send` on a
//! scripted poster and a clock that moves only when a test says so. A few
//! cases at the end run a real `Client` against a local server.
#![cfg(feature = "test-support")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "a test reports a failure by panicking"
)]

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::fd::BorrowedFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

mod common;

use argus_core::clock::{Clock, Deadline, Mono, TestClock};
use argus_core::http::client::{
    Cause, Client, ClientOptions, Compression, PostError, Prepared, Response,
};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::lookup::{AddressCache, HostName, Lookup, LookupError};
use argus_core::http::retry::{
    Action, Backoff, Class, Failure, Jitter, LeftPart, Leftover, Poster, Random, Reason, Request,
    SendOutcome, Sender, State, Watch, classify, parse_retry_after,
};
use argus_core::http::tls::TlsSettings;
use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use argus_core::otlp::{Cursor, Encoder, Resource, ResourceInput};
use argus_core::result::{Limits, RunBuilder};
use argus_core::snapshot::{Applied, EntryKey, QueryDef, Snapshot};
use argus_core::value::Value;
use common::{Planned, built, scaled, within};
use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data,
};
use prost::Message;

const S: Duration = Duration::from_secs(1);

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ---- responses and errors ----

fn status(code: u16) -> Result<Response, PostError> {
    Ok(Response {
        status: code,
        retry_after: None,
        rejected: 0,
        message: None,
    })
}

fn status_ra(code: u16, ra: &str) -> Result<Response, PostError> {
    Ok(Response {
        status: code,
        retry_after: Some(ra.to_owned()),
        rejected: 0,
        message: None,
    })
}

fn accepted_with(rejected: u64) -> Result<Response, PostError> {
    Ok(Response {
        status: 200,
        retry_after: None,
        rejected,
        message: None,
    })
}

fn cause() -> Cause {
    // The text of a cause is made by the client; the way to get one is an
    // error of the client itself.
    match Client::new(
        options("http://127.0.0.1:1/"),
        Arc::new(TestWait::new().unwrap()),
        Arc::new(AddressCache::new(
            Loopback,
            Arc::new(TestClock::new(Mono::from_nanos(1))),
            Arc::new(TestWait::new().unwrap()),
            secs(1),
        )),
    )
    .unwrap()
    .post(
        &Headers::default(),
        &Prepared::identity(b""),
        Duration::ZERO,
        Interrupt::OnShutdown,
    ) {
        Err(PostError::Timeout(c)) => c,
        other => panic!("{other:?}"),
    }
}

fn class(r: &Result<Response, PostError>, signal: Signal) -> Action {
    classify(r, signal, 0).action
}

// ---- classify: the table of 9.3 ----

#[test]
fn every_row_of_the_table_for_both_signals() {
    use Action::{Accepted, Block, Drop, Retry, Split};
    for signal in [Signal::Metrics, Signal::Logs] {
        for code in [200, 201, 202, 204, 206, 299] {
            assert_eq!(class(&status(code), signal), Accepted, "{code}");
        }
        for code in [429, 502, 503, 504] {
            assert_eq!(class(&status(code), signal), Retry(None), "{code}");
        }
        for code in [400, 413] {
            assert_eq!(class(&status(code), signal), Split, "{code}");
        }
        // The last row: every other status.
        let other = if signal == Signal::Metrics {
            Drop
        } else {
            Block
        };
        for code in [
            100, 199, 300, 301, 302, 304, 401, 403, 404, 405, 408, 409, 410, 415, 422, 500, 501,
            505, 507, 599, 600, 999,
        ] {
            assert_eq!(class(&status(code), signal), other, "{code}");
        }
    }
}

#[test]
fn errors_without_a_response_are_retried_except_a_shutdown() {
    let errors = [
        (PostError::Connect(cause()), Reason::Connect),
        (PostError::Timeout(cause()), Reason::Timeout),
        (PostError::Lookup(cause()), Reason::Lookup),
        (
            PostError::LookupUnavailable(cause()),
            Reason::LookupUnavailable,
        ),
        (PostError::Protocol(cause()), Reason::Protocol),
    ];
    for signal in [Signal::Metrics, Signal::Logs] {
        for (e, reason) in &errors {
            let c = classify(&Err(e.clone()), signal, 0);
            assert_eq!(c.action, Action::Retry(None), "{e:?}");
            assert_eq!(c.reason, *reason, "{e:?}");
        }
        let c = classify(&Err(PostError::Shutdown), signal, 0);
        assert_eq!((c.action, c.reason), (Action::Stop, Reason::Shutdown));
    }
}

#[test]
fn a_tls_error_blocks_logs_and_is_retried_for_metrics() {
    let e = Err(PostError::Tls(cause()));
    let c = classify(&e, Signal::Logs, 0);
    assert_eq!((c.action, c.reason), (Action::Block, Reason::Tls));
    let c = classify(&e, Signal::Metrics, 0);
    assert_eq!((c.action, c.reason), (Action::Retry(None), Reason::Tls));
}

#[test]
fn logs_blocked_by_a_tls_error_drop_nothing_and_keep_the_cause() {
    let e = PostError::Tls(cause());
    let e2 = e.clone();
    let f = fx(move |_, _| Err(e2.clone()));
    let body = logs_body(&ids(5));
    let o = f.send(&body, 5, Signal::Logs, Deadline::None);
    assert_eq!(
        o.state,
        State::Blocked {
            reason: Reason::Tls
        }
    );
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 0, 0, 5));
    assert_eq!(o.leftover, Leftover::Whole);
    assert_eq!(o.last_failure, Some(Failure::Error(e)));
    assert_eq!(f.poster.calls().len(), 1);
    assert!(f.wait.waits().is_empty());
}

#[test]
fn metrics_retry_a_tls_error_until_the_deadline() {
    let f = fx_with(
        |_, _| Err(PostError::Tls(cause())),
        Duration::ZERO,
        &[],
        secs(5),
    );
    let o = f.send(
        &metrics_body(&ids(3)),
        3,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!(o.unsent, 3);
    assert!(f.poster.calls().len() > 1);
}

#[test]
fn the_reason_names_the_status() {
    let c = classify(&status(401), Signal::Logs, 0);
    assert_eq!((c.action, c.reason), (Action::Block, Reason::Status(401)));
    let c = classify(&status(200), Signal::Logs, 0);
    assert_eq!((c.action, c.reason), (Action::Accepted, Reason::Accepted));
    let c = classify(&status(503), Signal::Metrics, 0);
    assert_eq!(c.reason, Reason::Status(503));
}

#[test]
fn retry_after_goes_with_the_statuses_that_are_retried() {
    for code in [429, 502, 503, 504] {
        assert_eq!(
            class(&status_ra(code, "7"), Signal::Metrics),
            Action::Retry(Some(secs(7)))
        );
    }
    // Other statuses ignore it.
    assert_eq!(class(&status_ra(400, "7"), Signal::Logs), Action::Split);
    assert_eq!(class(&status_ra(401, "7"), Signal::Metrics), Action::Drop);
    assert_eq!(class(&status_ra(401, "7"), Signal::Logs), Action::Block);
    // Text that is no wait is ignored: the backoff applies.
    assert_eq!(
        class(&status_ra(429, "soon"), Signal::Logs),
        Action::Retry(None)
    );
}

#[test]
fn a_retry_after_date_is_made_a_wait_when_the_response_arrives() {
    let date = "Sun, 06 Nov 1994 08:49:37 GMT";
    let at = 784_111_777;
    let r = status_ra(503, date);
    assert_eq!(
        classify(&r, Signal::Metrics, at - 30).action,
        Action::Retry(Some(secs(30)))
    );
    assert_eq!(
        classify(&r, Signal::Metrics, at + 30).action,
        Action::Retry(Some(Duration::ZERO))
    );
}

// ---- Retry-After ----

const AT: u64 = 784_111_777; // Sun, 06 Nov 1994 08:49:37 GMT

#[test]
fn retry_after_in_seconds() {
    assert_eq!(parse_retry_after("120", 0), Some(secs(120)));
    assert_eq!(parse_retry_after("0", 0), Some(Duration::ZERO));
    assert_eq!(parse_retry_after("  5 ", 0), Some(secs(5)));
    assert_eq!(parse_retry_after("007", 0), Some(secs(7)));
    assert_eq!(parse_retry_after("3600", 0), Some(secs(3600)));
}

#[test]
fn retry_after_is_capped_at_one_hour() {
    assert_eq!(parse_retry_after("3601", 0), Some(secs(3600)));
    // Ten years.
    assert_eq!(parse_retry_after("315360000", 0), Some(secs(3600)));
    assert_eq!(
        parse_retry_after("99999999999999999999999999999", 0),
        Some(secs(3600))
    );
    // A date ten years ahead.
    assert_eq!(
        parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", AT - 10 * 365 * 86_400),
        Some(secs(3600))
    );
}

#[test]
fn retry_after_as_an_imf_fixdate() {
    let d = "Sun, 06 Nov 1994 08:49:37 GMT";
    assert_eq!(parse_retry_after(d, AT - 90), Some(secs(90)));
    assert_eq!(parse_retry_after(d, AT), Some(Duration::ZERO));
    // A date in the past is a zero wait.
    assert_eq!(parse_retry_after(d, AT + 1), Some(Duration::ZERO));
    assert_eq!(parse_retry_after(d, u64::MAX), Some(Duration::ZERO));
    // A leap day, and the end of a century that is a leap year.
    assert_eq!(
        parse_retry_after("Tue, 29 Feb 2000 00:00:00 GMT", 951_782_400 - 5),
        Some(secs(5))
    );
    assert_eq!(
        parse_retry_after("Fri, 01 Jan 2038 00:00:00 GMT", 2_145_916_800 - 60),
        Some(secs(60))
    );
}

#[test]
fn retry_after_as_an_rfc_850_date() {
    let d = "Sunday, 06-Nov-94 08:49:37 GMT";
    assert_eq!(parse_retry_after(d, AT - 90), Some(secs(90)));
    assert_eq!(parse_retry_after(d, AT + 90), Some(Duration::ZERO));
    // A two-digit year from 70 is of the last century: 94 is 1994.
    let now_2026 = 1_780_000_000;
    assert_eq!(parse_retry_after(d, now_2026), Some(Duration::ZERO));
    // And 30 is 2030.
    assert_eq!(
        parse_retry_after("Saturday, 02-Feb-30 00:00:00 GMT", now_2026),
        Some(secs(3600))
    );
}

#[test]
fn retry_after_as_an_asctime_date() {
    let d = "Sun Nov  6 08:49:37 1994";
    assert_eq!(parse_retry_after(d, AT - 90), Some(secs(90)));
    assert_eq!(parse_retry_after(d, AT + 90), Some(Duration::ZERO));
    assert_eq!(
        parse_retry_after("Sun Nov 06 08:49:37 1994", AT - 1),
        Some(secs(1))
    );
}

#[test]
fn retry_after_that_is_no_wait_is_ignored() {
    for text in [
        "",
        " ",
        "soon",
        "-5",
        "+5",
        "1.5",
        "1e3",
        "5s",
        "0x10",
        "Sun, 06 Nov 1994 08:49:37 PST",
        "Sun, 06 Nov 1994 08:49:37",
        "Sun, 31 Nov 1994 08:49:37 GMT",
        "Sun, 29 Feb 1995 08:49:37 GMT",
        "Sun, 06 Foo 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 24:00:00 GMT",
        "Sun, 06 Nov 1994 08:60:00 GMT",
        "Sun, 06 Nov 1994 08:49:61 GMT",
        "Sun, 00 Nov 1994 08:49:37 GMT",
        "Funday, 06 Nov 1994 08:49:37 GMT",
        "06 Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 99999 08:49:37 GMT",
        "Sun, 06 Nov 1994 8:49:37 GMT",
        "Sun Nov  6 08:49:37",
        "\u{0}",
        "١٢٣",
    ] {
        assert_eq!(parse_retry_after(text, AT), None, "{text:?}");
    }
}

// ---- backoff ----

fn fixed(v: f64) -> impl FnMut() -> f64 {
    move || v
}

#[test]
fn the_backoff_doubles_up_to_60_seconds_times_the_factor() {
    // A source of 0 gives the factor 0.5; the factor of 1 is not reached.
    let mut b = Backoff::new(fixed(0.0));
    let got: Vec<f64> = (0..10).map(|_| b.next_delay().as_secs_f64()).collect();
    assert_eq!(got, [0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0, 30.0]);
    // 32 s doubles to 64, which is cut to 60.
    let mut b = Backoff::new(fixed(0.5));
    let got: Vec<f64> = (0..8).map(|_| b.next_delay().as_secs_f64()).collect();
    assert_eq!(got, [0.75, 1.5, 3.0, 6.0, 12.0, 24.0, 45.0, 45.0]);
}

#[test]
fn the_backoff_starts_again_after_a_reset() {
    let mut b = Backoff::new(fixed(0.0));
    let _ = b.next_delay();
    let _ = b.next_delay();
    b.reset();
    assert_eq!(b.next_delay(), ms(500));
}

#[test]
fn the_factor_stays_in_its_range_whatever_the_source_says() {
    for v in [
        -1.0,
        0.0,
        0.999_999,
        1.0,
        2.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        let mut b = Backoff::new(fixed(v));
        for step in 0..100 {
            let d = b.next_delay();
            let base = (1_u64 << step.min(6)).min(60) as f64;
            assert!(
                d.as_secs_f64() >= base * 0.5 - 1e-9 && d.as_secs_f64() < base,
                "{v}: step {step} gave {d:?}"
            );
        }
    }
}

#[test]
fn the_jitter_is_in_range_and_moves() {
    let x = Jitter::default();
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..10_000 {
        let u = x.unit();
        assert!((0.0..1.0).contains(&u), "{u}");
        seen.insert(u.to_bits());
    }
    assert!(seen.len() > 9_990, "{}", seen.len());
    // Two sources, as two exporters have, differ.
    assert_ne!(
        Jitter::default().unit().to_bits(),
        Jitter::default().unit().to_bits()
    );
}

// ---- the scripted poster ----

#[derive(Debug, Clone)]
struct Call {
    /// The body as the poster got it.
    body: Vec<u8>,
    timeout: Duration,
    mode: Interrupt,
    at: Mono,
}

type Script = Box<dyn FnMut(&Call, usize) -> Result<Response, PostError> + Send>;

struct FakePoster {
    clock: Arc<TestClock>,
    calls: Mutex<Vec<Call>>,
    prepares: AtomicUsize,
    script: Mutex<Script>,
    /// The time a call takes on the clock.
    cost: Duration,
}

impl Poster for FakePoster {
    fn prepare<'a>(&self, body: &'a [u8]) -> Prepared<'a> {
        self.prepares.fetch_add(1, Ordering::SeqCst);
        Prepared::identity(body)
    }

    fn post(
        &self,
        _: &Headers,
        body: &Prepared<'_>,
        timeout: Duration,
        mode: Interrupt,
    ) -> Result<Response, PostError> {
        let call = Call {
            body: body.as_bytes().to_vec(),
            timeout,
            mode,
            at: self.clock.now(),
        };
        let n = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(call.clone());
            calls.len() - 1
        };
        let r = (self.script.lock().unwrap())(&call, n);
        self.clock.advance(self.cost.min(timeout));
        r
    }
}

impl FakePoster {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    /// The whole time passes.
    Full,
    /// Half of it passes and the wait reports a wake.
    Wake,
    /// A shutdown arrives.
    Shutdown,
}

#[derive(Debug)]
struct FakeWait {
    clock: Arc<TestClock>,
    waits: Mutex<Vec<(Duration, Interrupt)>>,
    steps: Mutex<VecDeque<Step>>,
    shutdown: AtomicBool,
}

impl Wait for FakeWait {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        assert!(fd.is_none() && interest == Interest::None);
        self.waits.lock().unwrap().push((timeout, mode));
        let step = self.steps.lock().unwrap().pop_front().unwrap_or(Step::Full);
        match step {
            Step::Full => {
                self.clock.advance(timeout);
                Ok(Woken::TimedOut)
            }
            Step::Wake => {
                self.clock.advance(timeout / 2);
                Ok(Woken::Ready)
            }
            Step::Shutdown => {
                self.shutdown.store(true, Ordering::SeqCst);
                Ok(Woken::Shutdown)
            }
        }
    }

    fn shutdown_requested(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }
}

impl FakeWait {
    fn waits(&self) -> Vec<Duration> {
        self.waits.lock().unwrap().iter().map(|w| w.0).collect()
    }
}

#[derive(Debug)]
struct Fixed(f64);

impl Random for Fixed {
    fn unit(&self) -> f64 {
        self.0
    }
}

struct Fx {
    clock: Arc<TestClock>,
    poster: Arc<FakePoster>,
    wait: Arc<FakeWait>,
    sender: Sender<Arc<FakePoster>>,
    start: Mono,
}

const START: Mono = Mono::from_nanos(1_000 * 1_000_000_000);

fn fx(script: impl FnMut(&Call, usize) -> Result<Response, PostError> + Send + 'static) -> Fx {
    fx_with(script, Duration::ZERO, &[], secs(10))
}

fn fx_with(
    script: impl FnMut(&Call, usize) -> Result<Response, PostError> + Send + 'static,
    cost: Duration,
    steps: &[Step],
    otlp_timeout: Duration,
) -> Fx {
    let clock = Arc::new(TestClock::new(START));
    let poster = Arc::new(FakePoster {
        clock: clock.clone(),
        calls: Mutex::new(Vec::new()),
        prepares: AtomicUsize::new(0),
        script: Mutex::new(Box::new(script)),
        cost,
    });
    let wait = Arc::new(FakeWait {
        clock: clock.clone(),
        waits: Mutex::new(Vec::new()),
        steps: Mutex::new(steps.iter().copied().collect()),
        shutdown: AtomicBool::new(false),
    });
    // A source of 0 makes every backoff the half of its base.
    let sender = Sender::with_parts(
        poster.clone(),
        wait.clone(),
        clock.clone(),
        Arc::new(Fixed(0.0)),
        Arc::new(|| AT),
        otlp_timeout,
    );
    Fx {
        clock,
        poster,
        wait,
        sender,
        start: START,
    }
}

impl Fx {
    fn deadline(&self, after: Duration) -> Deadline {
        Deadline::At(self.start.saturating_add(after))
    }

    fn send(&self, body: &[u8], items: u64, signal: Signal, deadline: Deadline) -> SendOutcome {
        self.send_watched(body, items, signal, deadline, &mut ())
    }

    fn send_watched(
        &self,
        body: &[u8],
        items: u64,
        signal: Signal,
        deadline: Deadline,
        watch: &mut dyn Watch,
    ) -> SendOutcome {
        let request = request(body, items, signal, deadline, Interrupt::OnShutdown);
        self.sender.send(&request, watch)
    }

    /// The time between the calls, for a poster that takes none.
    fn pauses(&self) -> Vec<Duration> {
        self.poster
            .calls()
            .windows(2)
            .map(|w| w[1].at.saturating_since(w[0].at))
            .collect()
    }
}

static NO_HEADERS: std::sync::LazyLock<Headers> = std::sync::LazyLock::new(Headers::default);

fn request(
    body: &[u8],
    items: u64,
    signal: Signal,
    deadline: Deadline,
    mode: Interrupt,
) -> Request<'_> {
    Request {
        body,
        items,
        max_bytes: 1 << 24,
        signal,
        deadline,
        headers: &NO_HEADERS,
        mode,
    }
}

/// A caller that cancels at its `at`-th question, counted from 1, and keeps
/// what it is told.
#[derive(Default)]
struct Caller {
    cancel_at: Option<usize>,
    asked: usize,
    failures: Vec<(Class, Failure)>,
}

impl Caller {
    fn cancelling(at: usize) -> Self {
        Self {
            cancel_at: Some(at),
            ..Self::default()
        }
    }
}

impl Watch for Caller {
    fn cancelled(&mut self) -> bool {
        self.asked += 1;
        self.cancel_at.is_some_and(|at| self.asked >= at)
    }

    fn attempt_failed(&mut self, class: Class, failure: &Failure) {
        self.failures.push((class, failure.clone()));
    }
}

// ---- bodies ----

fn text(v: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(any_value::Value::StringValue(v.to_owned())),
    })
}

fn metrics_body(ids: &[String]) -> Vec<u8> {
    let points = ids
        .iter()
        .map(|id| NumberDataPoint {
            attributes: vec![KeyValue {
                key: "id".into(),
                value: text(id),
                ..KeyValue::default()
            }],
            ..NumberDataPoint::default()
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "m".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: points,
                    })),
                    ..Metric::default()
                }],
                ..ScopeMetrics::default()
            }],
            ..ResourceMetrics::default()
        }],
    }
    .encode_to_vec()
}

fn logs_body(ids: &[String]) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: ids
                    .iter()
                    .map(|id| LogRecord {
                        body: text(id),
                        ..LogRecord::default()
                    })
                    .collect(),
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
    .encode_to_vec()
}

fn ids(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("id{i:05}")).collect()
}

/// The ids in a body of `signal`; `None` when it does not decode.
fn ids_of(body: &[u8], signal: Signal) -> Option<Vec<String>> {
    let string = |v: Option<&AnyValue>| match v.and_then(|v| v.value.clone()) {
        Some(any_value::Value::StringValue(s)) => Some(s),
        _ => None,
    };
    let mut out = Vec::new();
    match signal {
        Signal::Metrics => {
            let r = ExportMetricsServiceRequest::decode(body).ok()?;
            for m in r
                .resource_metrics
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
            {
                if let Some(Data::Gauge(g)) = &m.data {
                    for p in &g.data_points {
                        out.extend(string(p.attributes[0].value.as_ref()));
                    }
                }
            }
        }
        Signal::Logs => {
            let r = ExportLogsServiceRequest::decode(body).ok()?;
            for l in r
                .resource_logs
                .iter()
                .flat_map(|r| &r.scope_logs)
                .flat_map(|s| &s.log_records)
            {
                out.extend(string(l.body.as_ref()));
            }
        }
    }
    Some(out)
}

/// A script that refuses with `code` any body that holds `bad` and accepts
/// the rest.
fn refuse_bad(
    signal: Signal,
    bad: &'static str,
    code: u16,
) -> impl FnMut(&Call, usize) -> Result<Response, PostError> + Send {
    move |c, _| match ids_of(&c.body, signal) {
        Some(v) if v.iter().any(|i| i == bad) => status(code),
        _ => status(200),
    }
}

// ---- the state machine: metrics ----

#[test]
fn an_accepted_request_is_one_call_and_one_compression() {
    let f = fx(|_, _| status(200));
    let body = metrics_body(&ids(10));
    let o = f.send(&body, 10, Signal::Metrics, f.deadline(secs(10)));
    assert_eq!((o.accepted, o.rejected, o.unsent, o.dropped), (10, 0, 0, 0));
    assert_eq!(o.state, State::Done);
    assert_eq!(o.leftover, Leftover::Nothing);
    assert_eq!(f.poster.calls().len(), 1);
    assert_eq!(f.poster.prepares.load(Ordering::SeqCst), 1);
    assert!(f.wait.waits().is_empty());
}

#[test]
fn a_retried_request_is_prepared_once() {
    let f = fx(|_, n| if n < 4 { status(503) } else { status(200) });
    let body = metrics_body(&ids(10));
    let o = f.send(&body, 10, Signal::Metrics, f.deadline(secs(1000)));
    assert_eq!(o.accepted, 10);
    assert_eq!(f.poster.calls().len(), 5);
    assert_eq!(f.poster.prepares.load(Ordering::SeqCst), 1);
    assert_eq!(o.retries, 4);
    assert_eq!(o.last_failure, Some(Failure::Status(503)));
}

#[test]
fn a_partial_success_counts_as_rejected() {
    let f = fx(|_, _| accepted_with(3));
    let o = f.send(
        &metrics_body(&ids(10)),
        10,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (7, 3, 0, 0));
    // More than was sent cannot be rejected.
    let f = fx(|_, _| accepted_with(50));
    let o = f.send(
        &metrics_body(&ids(10)),
        10,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!((o.accepted, o.rejected), (0, 10));
    let f = fx(|_, _| accepted_with(2));
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!((o.accepted, o.rejected), (2, 2));
}

#[test]
fn the_backoff_applies_between_attempts() {
    let f = fx(|_, n| if n < 4 { status(503) } else { status(200) });
    let o = f.send(
        &metrics_body(&ids(2)),
        2,
        Signal::Metrics,
        f.deadline(secs(1000)),
    );
    assert_eq!(o.accepted, 2);
    // Half of 1, 2, 4 and 8 seconds.
    assert_eq!(f.pauses(), [ms(500), S, secs(2), secs(4)]);
}

#[test]
fn the_wait_is_the_larger_of_retry_after_and_the_backoff_which_still_grows() {
    let f = fx(|_, n| match n {
        0 => status_ra(429, "3"),
        1 => status(503),
        // 5 s ahead, where the backoff is 2 s.
        2 => status_ra(503, "Sun, 06 Nov 1994 08:49:42 GMT"),
        3 => status_ra(503, "3"),
        4 => status(503),
        _ => status(200),
    });
    let o = f.send(
        &metrics_body(&ids(2)),
        2,
        Signal::Metrics,
        f.deadline(secs(1000)),
    );
    assert_eq!(o.accepted, 2);
    // The backoff alone would be 0.5, 1, 2, 4 and 8 s.
    assert_eq!(f.pauses(), [secs(3), S, secs(5), secs(4), secs(8)]);
}

#[test]
fn a_retry_after_of_zero_or_in_the_past_waits_the_backoff() {
    for ra in [
        "0",
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 08:49:36 GMT",
    ] {
        let f = fx(move |_, n| {
            if n < 8 {
                status_ra(429, ra)
            } else {
                status(200)
            }
        });
        let o = f.send(&logs_body(&ids(2)), 2, Signal::Logs, Deadline::None);
        assert_eq!(o.accepted, 2);
        assert_eq!(
            f.pauses(),
            [
                ms(500),
                S,
                secs(2),
                secs(4),
                secs(8),
                secs(16),
                secs(30),
                secs(30)
            ],
            "{ra}"
        );
    }
}

#[test]
fn a_retry_after_of_ten_years_waits_one_hour() {
    let f = fx(|_, n| {
        if n == 0 {
            status_ra(429, "315360000")
        } else {
            status(200)
        }
    });
    let o = f.send(&logs_body(&ids(2)), 2, Signal::Logs, Deadline::None);
    assert_eq!(o.accepted, 2);
    assert_eq!(f.pauses(), [secs(3600)]);
}

#[test]
fn the_timeout_of_an_attempt_is_the_smaller_of_the_two() {
    let f = fx_with(|_, _| status(200), Duration::ZERO, &[], secs(5));
    let _ = f.send(
        &metrics_body(&ids(2)),
        2,
        Signal::Metrics,
        f.deadline(secs(3)),
    );
    assert_eq!(f.poster.calls()[0].timeout, secs(3));
    let f = fx_with(|_, _| status(200), Duration::ZERO, &[], secs(5));
    let _ = f.send(
        &metrics_body(&ids(2)),
        2,
        Signal::Metrics,
        f.deadline(secs(30)),
    );
    assert_eq!(f.poster.calls()[0].timeout, secs(5));
    let f = fx_with(|_, _| status(200), Duration::ZERO, &[], secs(5));
    let _ = f.send(&logs_body(&ids(2)), 2, Signal::Logs, Deadline::None);
    assert_eq!(f.poster.calls()[0].timeout, secs(5));
}

#[test]
fn metrics_stop_at_the_deadline_and_count_what_was_not_sent() {
    // Every attempt takes its whole timeout, as a hang does.
    let f = fx_with(
        |_, _| Err(PostError::Timeout(cause())),
        secs(5),
        &[],
        secs(5),
    );
    let o = f.send(
        &metrics_body(&ids(10)),
        10,
        Signal::Metrics,
        f.deadline(secs(20)),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 0, 0, 10));
    assert_eq!(o.leftover, Leftover::Whole);
    let calls = f.poster.calls();
    let end = f.start.saturating_add(secs(20));
    for c in &calls {
        assert!(c.at < end, "an attempt started at the deadline");
        assert!(
            c.at.saturating_add(c.timeout) <= end,
            "an attempt can pass it"
        );
    }
    assert!(f.clock.now() <= end);
}

// ---- an export of several requests ----

/// A snapshot with a gauge in each of `n` entries, with the entry in the
/// attribute `id`.
fn entries(n: usize) -> Snapshot {
    let c = built("q:\n  query: q\n  metrics:\n  - id: {usage: LABEL}\n  - g: {usage: GAUGE}\n");
    let def = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(1000);
    for id in ids(n) {
        let limits = Limits {
            max_series: 10,
            max_label_len: 100,
        };
        let mut b = RunBuilder::new(&c, limits);
        b.columns(&["id", "g"]).unwrap();
        assert!(b.row(&[Value::Text(&id), Value::Float(1.0)]).is_continue());
        let key = EntryKey::new("q", id.as_str());
        let applied = s.hold_and_apply(key, Arc::clone(&def), 10, b.finish());
        assert_eq!(applied, Applied::Replaced);
    }
    s
}

/// One export as the exporter makes it, requests of one point up to
/// `deadline`. Gives how many points were accepted and how many not sent, and
/// the cursor of the next export.
fn export(f: &Fx, snapshot: &Snapshot, from: Cursor, deadline: Deadline) -> (u64, u64, Cursor) {
    let encoder = Encoder {
        max_points: 1,
        max_bytes: 1 << 20,
        version: "0",
    };
    let resource = Resource::new(&ResourceInput::default());
    let mut cursor = from;
    let mut accepted = 0;
    loop {
        // A request that does not go through is the first of the next export.
        let here = cursor.position();
        let Some(r) = encoder.next_request(snapshot, &resource, 1, &mut cursor) else {
            return (accepted, 0, Cursor::start_after(None));
        };
        let o = f.send(&r.body, r.points as u64, Signal::Metrics, deadline);
        accepted += o.accepted;
        if o.state == State::Expired {
            let unsent = o.unsent + cursor.remaining_points(snapshot) as u64;
            return (accepted, unsent, Cursor::start_after(here));
        }
    }
}

#[test]
fn an_export_cut_short_resumes_at_the_first_entry_that_was_not_sent() {
    let snapshot = entries(7);
    // Each post takes 1 s; the endpoint of the second export fails at once.
    let down = Arc::new(AtomicBool::new(false));
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let f = {
        let (down, seen) = (down.clone(), seen.clone());
        fx_with(
            move |call, _| {
                if down.load(Ordering::SeqCst) {
                    return status(503);
                }
                seen.lock()
                    .unwrap()
                    .extend(ids_of(&call.body, Signal::Metrics).unwrap());
                status(200)
            },
            S,
            &[],
            secs(10),
        )
    };
    let took = || std::mem::take(&mut *seen.lock().unwrap());
    let at = |i: usize| ids(7)[i].clone();

    // The deadline is the same for all requests of an export: three fit.
    let (accepted, unsent, next) = export(
        &f,
        &snapshot,
        Cursor::start_after(None),
        f.deadline(secs(3)),
    );
    assert_eq!((accepted, unsent), (3, 4));
    assert_eq!(took(), [at(0), at(1), at(2)]);

    // An export of which nothing goes through changes the start of none.
    down.store(true, Ordering::SeqCst);
    let (accepted, unsent, next) = export(&f, &snapshot, next, f.deadline(secs(8)));
    assert_eq!((accepted, unsent), (0, 7));
    down.store(false, Ordering::SeqCst);

    // It goes on with the first that was not sent and wraps around.
    let start = f.clock.now().saturating_since(START);
    let (accepted, unsent, next) = export(&f, &snapshot, next, f.deadline(start + secs(5)));
    assert_eq!((accepted, unsent), (5, 2));
    assert_eq!(took(), [at(3), at(4), at(5), at(6), at(0)]);

    // With the time it needs, the next is whole.
    let start = f.clock.now().saturating_since(START);
    let (accepted, unsent, _) = export(&f, &snapshot, next, f.deadline(start + secs(60)));
    assert_eq!((accepted, unsent), (7, 0));
    assert_eq!(took(), [at(1), at(2), at(3), at(4), at(5), at(6), at(0)]);
}

#[test]
fn no_attempt_starts_when_no_time_is_left() {
    let f = fx(|_, _| status(200));
    let o = f.send(
        &metrics_body(&ids(3)),
        3,
        Signal::Metrics,
        f.deadline(Duration::ZERO),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!((o.accepted, o.unsent), (0, 3));
    assert!(f.poster.calls().is_empty());
    // A deadline in the past.
    f.clock.advance(secs(5));
    let o = f.send(
        &metrics_body(&ids(3)),
        3,
        Signal::Metrics,
        f.deadline(secs(1)),
    );
    assert_eq!(o.unsent, 3);
    assert!(f.poster.calls().is_empty());
}

#[test]
fn a_wait_that_would_pass_the_deadline_ends_the_export_at_once() {
    let f = fx(|_, _| status_ra(503, "600"));
    let o = f.send(
        &metrics_body(&ids(3)),
        3,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!(o.unsent, 3);
    assert!(
        f.wait.waits().is_empty(),
        "no wait to a deadline that no attempt follows"
    );
    assert_eq!(f.poster.calls().len(), 1);
}

#[test]
fn a_wake_that_the_caller_does_not_end_the_send_for_goes_on_waiting() {
    let f = fx_with(
        |_, n| {
            if n == 0 {
                status_ra(429, "3")
            } else {
                status(200)
            }
        },
        Duration::ZERO,
        &[Step::Wake, Step::Wake],
        secs(5),
    );
    let mut caller = Caller::default();
    let o = f.send_watched(
        &logs_body(&ids(2)),
        2,
        Signal::Logs,
        Deadline::None,
        &mut caller,
    );
    assert_eq!(o.accepted, 2);
    // Each wait is of a second at most. The first two are woken after half
    // of it, and the sender asks for what is left each time.
    assert_eq!(f.wait.waits(), [S, S, S, S]);
    assert_eq!(f.pauses(), [secs(3)]);
    // Once after each post and after each wait.
    assert_eq!(caller.asked, 2 + 4);
}

#[test]
fn a_cancel_in_a_wait_without_a_deadline_ends_the_send_within_a_second() {
    let f = fx(|_, _| status_ra(503, "3600"));
    let body = logs_body(&ids(4));
    // The question after the post, and then the one after each wait.
    let mut caller = Caller::cancelling(4);
    let o = f.send_watched(&body, 4, Signal::Logs, Deadline::None, &mut caller);
    assert_eq!(o.state, State::Cancelled);
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 0, 0, 4));
    assert_eq!(o.leftover, Leftover::Whole);
    assert_eq!(o.retries, 0);
    assert_eq!(f.poster.calls().len(), 1, "nothing is sent after a cancel");
    assert_eq!(f.wait.waits(), [S, S, S]);
    assert_eq!(f.clock.now(), f.start.saturating_add(secs(3)));
}

#[test]
fn a_cancel_seen_after_a_post_ends_the_send_without_a_wait() {
    for code in [503, 413] {
        let f = fx(move |_, _| status(code));
        let mut caller = Caller::cancelling(1);
        let o = f.send_watched(
            &logs_body(&ids(4)),
            4,
            Signal::Logs,
            Deadline::None,
            &mut caller,
        );
        assert_eq!(o.state, State::Cancelled, "{code}");
        // The body is not split: the next endpoint may take it whole.
        assert_eq!(o.leftover, Leftover::Whole);
        assert_eq!((o.rejected, o.unsent), (0, 4));
        assert!(f.wait.waits().is_empty());
        assert_eq!(f.poster.calls().len(), 1);
    }
}

#[test]
fn a_single_record_refused_as_a_cancel_arrives_is_kept() {
    let f = fx(|_, _| status(400));
    let mut caller = Caller::cancelling(1);
    let body = logs_body(&ids(1));
    let o = f.send_watched(&body, 1, Signal::Logs, Deadline::None, &mut caller);
    assert_eq!(o.state, State::Cancelled);
    assert_eq!((o.rejected, o.unsent), (0, 1));
}

/// It is kept to be sent again after the reload, also with the deadline past
/// or a shutdown pending, and as a part of a request that was split.
#[test]
fn a_single_item_refused_with_a_reload_pending_is_left_to_be_sent_again() {
    for (signal, code) in [(Signal::Metrics, 400), (Signal::Logs, 413)] {
        let body = |n| match signal {
            Signal::Metrics => metrics_body(&ids(n)),
            Signal::Logs => logs_body(&ids(n)),
        };
        for shutdown in [false, true] {
            // The answer takes all the time there is.
            let f = fx_with(move |_, _| status(code), secs(5), &[], secs(10));
            f.wait.shutdown.store(shutdown, Ordering::SeqCst);
            let mut caller = Caller::cancelling(1);
            let o = f.send_watched(&body(1), 1, signal, f.deadline(secs(5)), &mut caller);
            assert_eq!((o.state, o.unsent), (State::Cancelled, 1));
            assert_eq!((o.rejected, o.dropped), (0, 0));
            assert_eq!(o.leftover, Leftover::Whole);
            assert_eq!(o.last_failure, Some(Failure::Status(code)));
        }
        // Two items are refused and split; the reload comes with the refusal
        // of the first.
        let f = fx(move |_, _| status(code));
        let mut caller = Caller::cancelling(2);
        let o = f.send_watched(&body(2), 2, signal, Deadline::None, &mut caller);
        assert_eq!((o.state, o.unsent), (State::Cancelled, 2));
        assert_eq!((o.rejected, o.dropped), (0, 0));
        let Leftover::Parts(parts) = &o.leftover else {
            panic!("{:?}", o.leftover)
        };
        assert_eq!(ids_of_parts(parts, signal), ids(2));
        assert_eq!(f.poster.calls().len(), 2);
    }
}

#[test]
fn a_cancel_after_the_last_answer_is_done() {
    let f = fx(|_, _| status(200));
    let mut caller = Caller::cancelling(1);
    let body = logs_body(&ids(4));
    let o = f.send_watched(&body, 4, Signal::Logs, Deadline::None, &mut caller);
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.unsent), (4, 0));
    assert_eq!(o.leftover, Leftover::Nothing);
}

#[test]
fn a_cancel_in_a_split_leaves_what_was_not_delivered() {
    // Ten records are refused and halved; the cancel arrives with the answer
    // to the first half, which was accepted.
    let f = fx(|c, _| match ids_of(&c.body, Signal::Logs).unwrap().len() {
        10 => status(413),
        _ => status(200),
    });
    let mut caller = Caller::cancelling(2);
    let o = f.send_watched(
        &logs_body(&ids(10)),
        10,
        Signal::Logs,
        Deadline::None,
        &mut caller,
    );
    assert_eq!(o.state, State::Cancelled);
    assert_eq!((o.accepted, o.unsent), (5, 5));
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    let left: Vec<String> = parts
        .iter()
        .flat_map(|p| ids_of(&p.body, Signal::Logs).unwrap())
        .collect();
    assert_eq!(left, ids(10)[5..]);
    assert_eq!(f.poster.calls().len(), 2);
}

#[test]
fn a_block_and_a_shutdown_win_over_a_cancel() {
    let f = fx(|_, _| status(401));
    let mut caller = Caller::cancelling(1);
    let body = logs_body(&ids(2));
    let o = f.send_watched(&body, 2, Signal::Logs, Deadline::None, &mut caller);
    assert!(matches!(o.state, State::Blocked { .. }));
    assert_eq!((o.unsent, o.leftover), (2, Leftover::Whole));
    let f = fx(|_, _| Err(PostError::Shutdown));
    let mut caller = Caller::cancelling(1);
    let o = f.send_watched(&body, 2, Signal::Logs, Deadline::None, &mut caller);
    assert_eq!(o.state, State::Stopped);
}

#[test]
fn every_failed_attempt_is_reported_as_it_happens() {
    let f = fx(|_, n| match n {
        0 => status(503),
        1 => Err(PostError::Connect(cause())),
        2 => status(400),
        _ => status(200),
    });
    let mut caller = Caller::default();
    let o = f.send_watched(
        &logs_body(&ids(4)),
        4,
        Signal::Logs,
        Deadline::None,
        &mut caller,
    );
    assert_eq!(o.state, State::Done);
    let got: Vec<Reason> = caller.failures.iter().map(|f| f.0.reason).collect();
    assert_eq!(
        got,
        [Reason::Status(503), Reason::Connect, Reason::Status(400)]
    );
    assert_eq!(
        caller.failures[1].1,
        Failure::Error(PostError::Connect(cause()))
    );
    assert_eq!(o.last_failure, Some(Failure::Status(400)));
}

#[test]
fn a_shutdown_is_no_failed_attempt_and_keeps_the_last_error() {
    let f = fx(|_, n| {
        if n == 0 {
            status(503)
        } else {
            Err(PostError::Shutdown)
        }
    });
    let mut caller = Caller::default();
    let o = f.send_watched(
        &logs_body(&ids(4)),
        4,
        Signal::Logs,
        Deadline::None,
        &mut caller,
    );
    assert_eq!(o.state, State::Stopped);
    assert_eq!(caller.failures.len(), 1);
    assert_eq!(o.last_failure, Some(Failure::Status(503)));
}

#[test]
fn retries_count_the_attempts_that_were_repeated() {
    // One attempt, and a deadline that no second one fits in.
    let f = fx(|_, _| status_ra(503, "600"));
    let o = f.send(
        &metrics_body(&ids(3)),
        3,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!((o.state, o.retries), (State::Expired, 0));
    // A shutdown in the wait.
    let f = fx_with(
        |_, _| status(503),
        Duration::ZERO,
        &[Step::Shutdown],
        secs(5),
    );
    let o = f.send(&logs_body(&ids(3)), 3, Signal::Logs, Deadline::None);
    assert_eq!((o.state, o.retries), (State::Stopped, 0));
    // A half is no repetition.
    let f = fx(|_, n| if n == 0 { status(413) } else { status(200) });
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!((o.state, o.retries), (State::Done, 0));
}

#[test]
fn the_parts_left_carry_their_item_counts() {
    let f = fx(|c, _| match ids_of(&c.body, Signal::Logs).unwrap().len() {
        11 | 5 => status(400),
        _ => status(401),
    });
    let o = f.send(&logs_body(&ids(11)), 11, Signal::Logs, Deadline::None);
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    let counts: Vec<u64> = parts.iter().map(|p| p.items).collect();
    assert_eq!(counts, [2, 3, 6]);
    for p in parts {
        let n = ids_of(&p.body, Signal::Logs).unwrap().len();
        assert_eq!(n as u64, p.items);
    }
}

#[test]
fn the_outcome_keeps_the_message_and_the_status_of_a_success() {
    let f = fx(|_, n| match n {
        0 => status(413),
        1 => Ok(Response {
            status: 200,
            retry_after: None,
            rejected: 1,
            message: Some("quota".to_owned()),
        }),
        _ => status(202),
    });
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!((o.accepted, o.rejected), (3, 1));
    assert_eq!(o.message.as_deref(), Some("quota"));
    assert_eq!(o.last_success, Some(202));
    let f = fx(|_, _| status(401));
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!((o.message, o.last_success), (None, None));
}

#[test]
fn debug_prints_lengths_and_no_body() {
    let f = fx(|c, _| match ids_of(&c.body, Signal::Logs).unwrap().len() {
        4 => status(413),
        _ => status(401),
    });
    let body = logs_body(&ids(4));
    let o = f.send(&body, 4, Signal::Logs, Deadline::None);
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    let len = parts[0].body.len();
    for text in [
        format!("{o:?}"),
        format!("{:?}", o.leftover),
        format!("{:?}", parts[0]),
    ] {
        assert!(text.contains(&len.to_string()), "{text}");
        assert!(!text.contains("105, 100"), "the bytes of \"id\": {text}");
    }
    let text = format!(
        "{:?} {:?}",
        Prepared::identity(&body),
        request(&body, 4, Signal::Logs, Deadline::None, Interrupt::Ignore)
    );
    assert!(text.contains(&body.len().to_string()), "{text}");
    assert!(!text.contains("105, 100"), "{text}");
}

#[test]
fn a_shutdown_in_a_wait_stops() {
    let f = fx_with(
        |_, _| status(503),
        Duration::ZERO,
        &[Step::Shutdown],
        secs(5),
    );
    let o = f.send(
        &metrics_body(&ids(4)),
        4,
        Signal::Metrics,
        f.deadline(secs(100)),
    );
    assert_eq!(o.state, State::Stopped);
    assert_eq!((o.accepted, o.dropped, o.unsent), (0, 0, 4));
    assert_eq!(o.leftover, Leftover::Whole);
    assert_eq!(f.poster.calls().len(), 1);
    // The same for logs.
    let f = fx_with(
        |_, _| status(503),
        Duration::ZERO,
        &[Step::Shutdown],
        secs(5),
    );
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!(o.state, State::Stopped);
    assert_eq!((o.rejected, o.dropped, o.unsent), (0, 0, 4));
}

#[test]
fn a_shutdown_in_a_post_stops_and_sends_nothing_more() {
    let f = fx(|_, _| Err(PostError::Shutdown));
    let o = f.send(
        &metrics_body(&ids(4)),
        4,
        Signal::Metrics,
        f.deadline(secs(100)),
    );
    assert_eq!(o.state, State::Stopped);
    assert_eq!(o.unsent, 4);
    assert_eq!(f.poster.calls().len(), 1);
    assert!(f.wait.waits().is_empty());
}

#[test]
fn the_mode_goes_to_the_post_and_to_the_waits() {
    let f = fx(|_, n| if n == 0 { status(503) } else { status(200) });
    let o = f.sender.send(
        &request(
            &logs_body(&ids(2)),
            2,
            Signal::Logs,
            f.deadline(secs(30)),
            Interrupt::Ignore,
        ),
        &mut (),
    );
    assert_eq!(o.accepted, 2);
    assert_eq!(f.poster.calls()[0].mode, Interrupt::Ignore);
    assert_eq!(f.wait.waits.lock().unwrap()[0].1, Interrupt::Ignore);
}

#[test]
fn a_status_that_drops_a_metrics_request_counts_it() {
    for code in [401, 403, 404, 405, 500] {
        let f = fx(move |_, _| status(code));
        let o = f.send(
            &metrics_body(&ids(6)),
            6,
            Signal::Metrics,
            f.deadline(secs(10)),
        );
        assert_eq!(o.state, State::Done, "{code}");
        assert_eq!((o.accepted, o.dropped, o.unsent), (0, 6, 0), "{code}");
        assert_eq!(o.leftover, Leftover::Nothing);
        assert_eq!(f.poster.calls().len(), 1, "no retry of {code}");
        assert_eq!(o.last_failure, Some(Failure::Status(code)));
    }
}

#[test]
fn a_metrics_request_that_one_half_cannot_finish_drops_the_rest() {
    // The first half goes through, the second gets a 401: that half is
    // dropped, and so is nothing else that was delivered.
    let f = fx(|c, _| {
        let v = ids_of(&c.body, Signal::Metrics).unwrap();
        if v.len() == 8 {
            status(400)
        } else if v.contains(&"id00007".to_owned()) {
            status(401)
        } else {
            status(200)
        }
    });
    let o = f.send(
        &metrics_body(&ids(8)),
        8,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.dropped, o.unsent), (4, 4, 0));
}

// ---- splitting ----

#[test]
fn a_400_on_a_batch_with_one_bad_point_drops_that_point_only() {
    let n = 100;
    let f = fx(refuse_bad(Signal::Metrics, "id00042", 400));
    let o = f.send(
        &metrics_body(&ids(n)),
        n as u64,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.dropped, o.rejected, o.unsent), (99, 1, 0, 0));
    // Every good point was delivered once and the bad one never.
    let mut sent: Vec<String> = f
        .poster
        .calls()
        .iter()
        .filter_map(|c| ids_of(&c.body, Signal::Metrics))
        .filter(|v| !v.contains(&"id00042".to_owned()))
        .flatten()
        .collect();
    sent.sort();
    let mut want = ids(n);
    want.retain(|i| i != "id00042");
    assert_eq!(sent, want);
}

#[test]
fn a_413_splits_as_a_400_does() {
    let f = fx(|c, _| {
        if c.body.len() > 400 {
            status(413)
        } else {
            status(200)
        }
    });
    let body = metrics_body(&ids(64));
    assert!(body.len() > 400);
    let o = f.send(&body, 64, Signal::Metrics, f.deadline(secs(10)));
    assert_eq!((o.accepted, o.dropped, o.unsent), (64, 0, 0));
    assert!(
        f.poster
            .calls()
            .iter()
            .skip(1)
            .all(|c| c.body.len() < body.len())
    );
}

#[test]
fn a_single_log_record_that_is_refused_is_rejected_and_the_rest_go_through() {
    let n = 50;
    let f = fx(refuse_bad(Signal::Logs, "id00013", 400));
    let o = f.send(&logs_body(&ids(n)), n as u64, Signal::Logs, Deadline::None);
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (49, 1, 0, 0));
    assert_eq!(o.leftover, Leftover::Nothing);
}

#[test]
fn a_single_log_record_that_is_too_large_for_the_server_is_rejected() {
    for code in [400, 413] {
        let f = fx(move |_, _| status(code));
        let o = f.send(&logs_body(&ids(1)), 1, Signal::Logs, Deadline::None);
        assert_eq!(o.state, State::Done);
        assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 1, 0, 0));
        assert_eq!(o.last_failure, Some(Failure::Status(code)));
        assert_eq!(o.too_large, 0);
        assert_eq!(o.leftover, Leftover::Nothing);
        assert_eq!(f.poster.calls().len(), 1);
        assert!(f.pauses().is_empty());
    }
}

/// Sends `names` with a limit of `max_bytes`, to a server that accepts all.
fn capped(names: &[String], signal: Signal, max_bytes: usize) -> (SendOutcome, Vec<Vec<String>>) {
    let f = fx(|_, _| status(200));
    let body = match signal {
        Signal::Metrics => metrics_body(names),
        Signal::Logs => logs_body(names),
    };
    let items = names.len() as u64;
    let request = Request {
        max_bytes,
        ..request(&body, items, signal, Deadline::None, Interrupt::OnShutdown)
    };
    let o = f.sender.send(&request, &mut ());
    let calls = f.poster.calls();
    assert!(calls.iter().all(|c| c.body.len() <= max_bytes.max(1)));
    let sent = calls
        .iter()
        .map(|c| ids_of(&c.body, signal).unwrap())
        .collect();
    (o, sent)
}

#[test]
fn a_record_above_the_byte_limit_is_never_posted_and_the_rest_is() {
    for at in 0..5 {
        let mut names = ids(5);
        names[at] = "x".repeat(2_000);
        let (o, sent) = capped(&names, Signal::Logs, 1_000);
        assert_eq!(o.state, State::Done, "{at}");
        assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (4, 1, 0, 0));
        assert_eq!(o.leftover, Leftover::Nothing, "{at}");
        assert_eq!((o.retries, &o.last_failure), (0, &Some(Failure::TooLarge)));
        let mut want = names.clone();
        want.remove(at);
        assert_eq!(sent.concat(), want, "{at}");
    }
    // Alone, and nothing is left of it.
    let (o, sent) = capped(&["x".repeat(2_000)], Signal::Logs, 1_000);
    assert_eq!((o.rejected, o.unsent), (1, 0));
    assert_eq!((o.state, &o.leftover), (State::Done, &Leftover::Nothing));
    assert!(sent.is_empty());
    // A point counts as dropped, as one that the server refused.
    let (o, _) = capped(&["x".repeat(2_000)], Signal::Metrics, 1_000);
    assert_eq!((o.dropped, o.rejected, o.unsent), (1, 0, 0));
    assert_eq!(o.last_failure, Some(Failure::TooLarge));
}

#[test]
fn a_record_above_the_byte_limit_is_no_failed_attempt() {
    let mut names = ids(3);
    names[2] = "x".repeat(2_000);
    let f = fx(|_, n| if n == 0 { status(503) } else { status(200) });
    let body = logs_body(&names);
    let request = Request {
        max_bytes: 1_000,
        ..request(
            &body,
            3,
            Signal::Logs,
            Deadline::None,
            Interrupt::OnShutdown,
        )
    };
    let mut caller = Caller::default();
    let o = f.sender.send(&request, &mut caller);
    assert_eq!((o.accepted, o.rejected, o.retries), (2, 1, 1));
    // The last failure is the one that rejected a record.
    assert_eq!(o.last_failure, Some(Failure::TooLarge));
    let got: Vec<Reason> = caller.failures.iter().map(|f| f.0.reason).collect();
    assert_eq!(got, [Reason::Status(503)]);
}

#[test]
fn what_is_above_the_byte_limit_is_counted_whatever_fails_after_it() {
    for signal in [Signal::Metrics, Signal::Logs] {
        for at in [0, 2] {
            let mut names = ids(3);
            names[at] = "x".repeat(2_000);
            let body = match signal {
                Signal::Metrics => metrics_body(&names),
                Signal::Logs => logs_body(&names),
            };
            let f = fx(|_, n| if n == 0 { status(503) } else { status(200) });
            let request = Request {
                max_bytes: 1_000,
                ..request(&body, 3, signal, Deadline::None, Interrupt::OnShutdown)
            };
            let o = f.sender.send(&request, &mut ());
            assert_eq!(o.too_large, 1, "{at}");
            assert_eq!((o.accepted, o.rejected + o.dropped, o.retries), (2, 1, 1));
            let last = if at == 0 {
                Failure::Status(503)
            } else {
                Failure::TooLarge
            };
            assert_eq!(o.last_failure, Some(last), "{at}");
        }
    }
    // Each is counted, and one that the server refused is not.
    let mut names = ids(4);
    names[0] = "x".repeat(2_000);
    names[3] = "y".repeat(2_000);
    let body = logs_body(&names);
    let f = fx(refuse_bad(Signal::Logs, "id00001", 413));
    let request = Request {
        max_bytes: 1_000,
        ..request(
            &body,
            4,
            Signal::Logs,
            Deadline::None,
            Interrupt::OnShutdown,
        )
    };
    let o = f.sender.send(&request, &mut ());
    assert_eq!((o.too_large, o.rejected, o.accepted), (2, 3, 1));
}

#[test]
fn a_body_above_the_byte_limit_is_halved_until_it_fits() {
    for signal in [Signal::Metrics, Signal::Logs] {
        let names = ids(64);
        let whole = match signal {
            Signal::Metrics => metrics_body(&names),
            Signal::Logs => logs_body(&names),
        };
        let (o, sent) = capped(&names, signal, whole.len());
        assert_eq!((o.accepted, sent.len()), (64, 1), "the limit is included");
        let (o, sent) = capped(&names, signal, whole.len() - 1);
        assert_eq!((o.accepted, sent.len()), (64, 2));
        assert_eq!(sent.concat(), names);
    }
    // Nothing fits in zero bytes, as nothing fits in one.
    let (o, sent) = capped(&ids(3), Signal::Logs, 0);
    assert_eq!((o.rejected, sent.len()), (3, 0));
}

#[test]
fn a_body_above_the_byte_limit_that_does_not_decode_is_dropped_as_a_whole() {
    let junk = vec![0xff_u8; 40];
    let f = fx(|_, _| status(200));
    let request = Request {
        max_bytes: 39,
        ..request(
            &junk,
            7,
            Signal::Logs,
            Deadline::None,
            Interrupt::OnShutdown,
        )
    };
    let o = f.sender.send(&request, &mut ());
    assert_eq!((o.rejected, o.unsent, o.state), (7, 0, State::Done));
    assert_eq!(o.too_large, 0);
    assert_eq!(o.last_failure, Some(Failure::Undecodable));
    assert!(f.poster.calls().is_empty());
}

/// What a block leaves of `names`, of which the one at `at` is above a limit
/// of 1 000 bytes.
fn left_by_a_block(at: usize) -> (Vec<String>, SendOutcome, Vec<LeftPart>) {
    let mut names = ids(4);
    names[at] = "x".repeat(2_000);
    let body = logs_body(&names);
    let f = fx(|_, _| status(401));
    let request = Request {
        max_bytes: 1_000,
        ..request(
            &body,
            4,
            Signal::Logs,
            Deadline::None,
            Interrupt::OnShutdown,
        )
    };
    let o = f.sender.send(&request, &mut ());
    assert!(matches!(o.state, State::Blocked { .. }), "{:?}", o.state);
    assert_eq!(o.last_failure, Some(Failure::Status(401)));
    let Leftover::Parts(parts) = o.leftover.clone() else {
        panic!("{:?}", o.leftover)
    };
    (names, o, parts)
}

fn ids_of_parts(parts: &[LeftPart], signal: Signal) -> Vec<String> {
    parts
        .iter()
        .flat_map(|p| ids_of(&p.body, signal).unwrap())
        .collect()
}

#[test]
fn what_is_left_behind_a_record_above_the_byte_limit_holds_nothing_above_it() {
    let (names, o, parts) = left_by_a_block(0);
    assert_eq!((o.rejected, o.unsent), (1, 3));
    assert_eq!(ids_of_parts(&parts, Signal::Logs), names[1..]);
    assert!(parts.iter().all(|p| p.body.len() <= 1_000));
}

/// What was not reached is left as it was split so far, also above the limit:
/// the send of that part halves it.
#[test]
fn a_part_that_is_left_above_the_byte_limit_is_halved_when_it_is_sent() {
    for at in 0..4 {
        let (names, o, parts) = left_by_a_block(at);
        // The records before the first post are dealt with.
        let reached = usize::from(at == 0);
        assert_eq!((o.rejected, o.unsent), (reached as u64, 4 - reached as u64));
        assert_eq!(ids_of_parts(&parts, Signal::Logs), names[reached..]);
        let above = parts.iter().filter(|p| p.body.len() > 1_000).count();
        assert_eq!(above, 1 - reached, "{at}");
        let (mut sent, mut rejected) = (Vec::new(), 0);
        for p in &parts {
            let names = ids_of(&p.body, Signal::Logs).unwrap();
            assert_eq!(names.len() as u64, p.items);
            // It never posts a body above the limit.
            let (o, posted) = capped(&names, Signal::Logs, 1_000);
            assert_eq!(o.state, State::Done);
            rejected += o.rejected;
            sent.extend(posted.concat());
        }
        let mut want = names.clone();
        want.remove(at);
        assert_eq!(sent, want[..], "{at}");
        assert_eq!(rejected + o.rejected, 1, "{at}");
    }
}

/// A clock that moves by a second whenever it is read.
#[derive(Debug)]
struct Ticking(Arc<TestClock>);

impl Clock for Ticking {
    fn now(&self) -> Mono {
        let now = self.0.now();
        self.0.advance(S);
        now
    }
}

/// A wait with a shutdown that is requested when it is asked about for the
/// `at`-th time.
#[derive(Debug)]
struct ShutdownAt {
    at: usize,
    asked: AtomicUsize,
}

impl Wait for ShutdownAt {
    fn wait(
        &self,
        _: Option<BorrowedFd<'_>>,
        _: Interest,
        _: Duration,
        _: Interrupt,
    ) -> io::Result<Woken> {
        panic!("nothing waits");
    }

    fn shutdown_requested(&self) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst) + 1 >= self.at
    }
}

/// A sender as that of `fx`, with this wait and clock.
fn sender_on(f: &Fx, wait: Arc<dyn Wait>, clock: Arc<dyn Clock>) -> Sender<Arc<FakePoster>> {
    Sender::with_parts(
        f.poster.clone(),
        wait,
        clock,
        Arc::new(Fixed(0.0)),
        Arc::new(|| AT),
        secs(10),
    )
}

/// 64 records, the first above any limit of these tests and each body of more
/// than one record too: halving would go on to that record and reject it.
fn uneven(signal: Signal) -> (Vec<String>, Vec<u8>) {
    let mut names = ids(64);
    names[0] = "x".repeat(2_000);
    let body = match signal {
        Signal::Metrics => metrics_body(&names),
        Signal::Logs => logs_body(&names),
    };
    (names, body)
}

/// The outcome of a send of [`uneven`] that ended as `state` after `halvings`:
/// each leaves one part more, and nothing was posted, rejected or dropped.
fn assert_ended(o: &SendOutcome, f: &Fx, signal: Signal, state: State, halvings: usize) {
    assert_eq!(o.state, state);
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 0, 0, 64));
    assert_eq!(o.last_failure, None);
    assert!(f.poster.calls().is_empty());
    assert_eq!(f.poster.prepares.load(Ordering::SeqCst), 0);
    if halvings == 0 {
        assert_eq!(o.leftover, Leftover::Whole);
        return;
    }
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    assert_eq!(parts.len(), halvings + 1);
    assert_eq!(ids_of_parts(parts, signal), uneven(signal).0);
}

fn capped_request<'a>(
    body: &'a [u8],
    signal: Signal,
    deadline: Deadline,
    mode: Interrupt,
) -> Request<'a> {
    Request {
        max_bytes: 100,
        ..request(body, 64, signal, deadline, mode)
    }
}

#[test]
fn halving_for_the_byte_limit_ends_at_the_deadline() {
    for signal in [Signal::Metrics, Signal::Logs] {
        let body = uneven(signal).1;
        for halvings in 0..4 {
            let f = fx(|_, _| status(200));
            let sender = sender_on(&f, f.wait.clone(), Arc::new(Ticking(f.clock.clone())));
            // The clock is read once before each halving.
            let deadline = f.deadline(secs(halvings as u64));
            let request = capped_request(&body, signal, deadline, Interrupt::OnShutdown);
            let o = sender.send(&request, &mut ());
            assert_ended(&o, &f, signal, State::Expired, halvings);
        }
    }
}

#[test]
fn halving_for_the_byte_limit_ends_at_a_shutdown() {
    let body = uneven(Signal::Logs).1;
    for halvings in 0..4 {
        let f = fx(|_, _| status(200));
        let wait = Arc::new(ShutdownAt {
            at: halvings + 1,
            asked: AtomicUsize::new(0),
        });
        let sender = sender_on(&f, wait, f.clock.clone());
        let request = capped_request(&body, Signal::Logs, Deadline::None, Interrupt::OnShutdown);
        let o = sender.send(&request, &mut ());
        assert_ended(&o, &f, Signal::Logs, State::Stopped, halvings);
    }
    // The last send after SIGTERM goes on.
    let f = fx(|_, _| status(200));
    f.wait.shutdown.store(true, Ordering::SeqCst);
    let request = capped_request(&body, Signal::Logs, Deadline::None, Interrupt::Ignore);
    let o = f.sender.send(&request, &mut ());
    assert_eq!((o.state, o.unsent, o.rejected), (State::Done, 0, 1));
    assert_eq!(o.accepted, 63);
}

#[test]
fn halving_for_the_byte_limit_ends_at_a_cancel() {
    let body = uneven(Signal::Logs).1;
    for halvings in 0..4 {
        let f = fx(|_, _| status(200));
        let mut caller = Caller::cancelling(halvings + 1);
        let request = capped_request(&body, Signal::Logs, Deadline::None, Interrupt::OnShutdown);
        let o = f.sender.send(&request, &mut caller);
        assert_ended(&o, &f, Signal::Logs, State::Cancelled, halvings);
        assert_eq!(caller.asked, halvings + 1);
    }
}

/// The deadline comes before a shutdown, and both before a cancel.
#[test]
fn the_deadline_and_a_shutdown_win_over_a_cancel_before_a_halving() {
    let body = uneven(Signal::Logs).1;
    for (expired, shutdown, state) in [
        (true, true, State::Expired),
        (true, false, State::Expired),
        (false, true, State::Stopped),
        (false, false, State::Cancelled),
    ] {
        let f = fx(|_, _| status(200));
        f.wait.shutdown.store(shutdown, Ordering::SeqCst);
        let deadline = f.deadline(secs(u64::from(!expired)));
        let request = capped_request(&body, Signal::Logs, deadline, Interrupt::OnShutdown);
        let o = f.sender.send(&request, &mut Caller::cancelling(1));
        assert_ended(&o, &f, Signal::Logs, state, 0);
    }
}

#[test]
fn a_refused_body_is_not_halved_after_the_deadline_or_a_shutdown() {
    for (n, unsent) in [(8, 8), (2, 2), (1, 0)] {
        let body = logs_body(&ids(n));
        // The answer takes all the time there is.
        let f = fx_with(|_, _| status(413), secs(5), &[], secs(10));
        let o = f.send(&body, n as u64, Signal::Logs, f.deadline(secs(5)));
        assert_eq!((o.unsent, o.rejected), (unsent, 1 - unsent.min(1)));
        // A single record was refused, and that stands.
        let (state, left) = if n == 1 {
            (State::Done, Leftover::Nothing)
        } else {
            (State::Expired, Leftover::Whole)
        };
        assert_eq!((o.state, &o.leftover), (state, &left));
        // A shutdown that the post does not see.
        for mode in [Interrupt::OnShutdown, Interrupt::Ignore] {
            let f = fx(move |c, _| {
                let records = ids_of(&c.body, Signal::Logs).unwrap().len();
                status(if n > 1 && records == 1 { 200 } else { 413 })
            });
            f.wait.shutdown.store(true, Ordering::SeqCst);
            let request = request(&body, n as u64, Signal::Logs, Deadline::None, mode);
            let o = f.sender.send(&request, &mut ());
            if n == 1 {
                assert_eq!(o.state, State::Done);
            } else if mode == Interrupt::OnShutdown {
                assert_eq!((o.state, &o.leftover), (State::Stopped, &Leftover::Whole));
                assert_eq!(f.poster.calls().len(), 1);
            } else {
                assert_eq!((o.state, o.accepted), (State::Done, n as u64));
            }
        }
    }
}

/// The same between two refusals: what was split so far is left.
#[test]
fn a_refused_half_is_not_halved_after_the_deadline_or_a_shutdown() {
    let refuse = |c: &Call, _| {
        let records = ids_of(&c.body, Signal::Logs).unwrap().len();
        status(if records == 1 { 200 } else { 413 })
    };
    let body = logs_body(&ids(8));
    let assert_left = |f: &Fx, o: &SendOutcome, state| {
        assert_eq!((o.state, o.unsent, o.accepted), (state, 8, 0));
        assert_eq!(f.poster.calls().len(), 2);
        let Leftover::Parts(parts) = &o.leftover else {
            panic!("{:?}", o.leftover)
        };
        assert_eq!(parts.iter().map(|p| p.items).collect::<Vec<_>>(), [4, 4]);
        assert_eq!(ids_of_parts(parts, Signal::Logs), ids(8));
    };
    // The second answer takes the rest of the time.
    let f = fx_with(refuse, S, &[], secs(10));
    let o = f.send(&body, 8, Signal::Logs, f.deadline(secs(2)));
    assert_left(&f, &o, State::Expired);
    // A shutdown that comes between the two, looked at once for each refusal.
    let f = fx(refuse);
    let wait = Arc::new(ShutdownAt {
        at: 2,
        asked: AtomicUsize::new(0),
    });
    let sender = sender_on(&f, wait, f.clock.clone());
    let request = request(
        &body,
        8,
        Signal::Logs,
        Deadline::None,
        Interrupt::OnShutdown,
    );
    let o = sender.send(&request, &mut ());
    assert_left(&f, &o, State::Stopped);
}

#[test]
fn the_calls_of_a_split_are_bounded_by_the_halvings() {
    let n = 1024;
    let f = fx(refuse_bad(Signal::Logs, "id00500", 413));
    let o = f.send(&logs_body(&ids(n)), n as u64, Signal::Logs, Deadline::None);
    assert_eq!((o.accepted, o.rejected), (1023, 1));
    // One path down to the bad record, a good sibling at each level.
    assert!(
        f.poster.calls().len() <= 2 * 11 + 1,
        "{}",
        f.poster.calls().len()
    );
    assert_eq!(
        f.poster.prepares.load(Ordering::SeqCst),
        f.poster.calls().len()
    );
}

#[test]
fn a_split_stays_within_the_deadline() {
    // Each call takes 1 s and the deadline is 6 s: the halves that are left
    // are counted unsent, and the delivered ones as accepted.
    let f = fx_with(refuse_bad(Signal::Metrics, "id00000", 400), S, &[], secs(5));
    let o = f.send(
        &metrics_body(&ids(64)),
        64,
        Signal::Metrics,
        f.deadline(secs(6)),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!(o.accepted + o.dropped + o.rejected + o.unsent, 64);
    assert!(o.unsent > 0);
    assert!(f.clock.now() <= f.start.saturating_add(secs(6)));
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    let left: usize = parts
        .iter()
        .map(|p| ids_of(&p.body, Signal::Metrics).unwrap().len())
        .sum();
    assert_eq!(left as u64, o.unsent);
}

#[test]
fn a_body_that_does_not_decode_is_dropped_as_a_whole_on_a_400() {
    let junk = vec![0xff_u8; 40];
    let f = fx(|_, _| status(400));
    let o = f.send(&junk, 7, Signal::Metrics, f.deadline(secs(10)));
    assert_eq!(o.state, State::Done);
    assert_eq!((o.dropped, o.accepted, o.unsent), (7, 0, 0));
    assert_eq!(f.poster.calls().len(), 1);
    let f = fx(|_, _| status(413));
    let o = f.send(&junk, 7, Signal::Logs, Deadline::None);
    assert_eq!((o.rejected, o.accepted, o.unsent), (7, 0, 0));
    assert_eq!(o.state, State::Done);
}

#[test]
fn a_single_point_refused_at_once_is_dropped() {
    let f = fx(|_, _| status(400));
    let o = f.send(
        &metrics_body(&ids(1)),
        1,
        Signal::Metrics,
        f.deadline(secs(10)),
    );
    assert_eq!((o.dropped, o.accepted), (1, 0));
    assert_eq!(f.poster.calls().len(), 1);
}

// ---- the state machine: logs ----

#[test]
fn logs_in_the_last_row_are_blocked_and_nothing_is_dropped() {
    for code in [401, 403, 404, 405, 500, 301] {
        let f = fx(move |_, _| status(code));
        let body = logs_body(&ids(5));
        let o = f.send(&body, 5, Signal::Logs, Deadline::None);
        assert_eq!(
            o.state,
            State::Blocked {
                reason: Reason::Status(code)
            }
        );
        assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (0, 0, 0, 5));
        assert_eq!(o.leftover, Leftover::Whole);
        assert_eq!(f.poster.calls().len(), 1);
        assert!(
            f.wait.waits().is_empty(),
            "the caller waits, not the sender"
        );
    }
}

#[test]
fn logs_are_retried_without_a_deadline_with_a_backoff_that_stops_at_60_seconds() {
    let f = fx_with(
        |_, n| {
            if n < 12 {
                Err(PostError::Connect(cause()))
            } else {
                status(200)
            }
        },
        Duration::ZERO,
        &[],
        secs(5),
    );
    let o = f.send(&logs_body(&ids(3)), 3, Signal::Logs, Deadline::None);
    assert_eq!(o.state, State::Done);
    assert_eq!(o.accepted, 3);
    let waits = f.pauses();
    assert_eq!(waits.len(), 12);
    assert_eq!(
        waits[..7],
        [ms(500), S, secs(2), secs(4), secs(8), secs(16), secs(30)]
    );
    assert!(waits[7..].iter().all(|w| *w == secs(30)));
    assert!(matches!(
        o.last_failure,
        Some(Failure::Error(PostError::Connect(_)))
    ));
}

#[test]
fn logs_that_are_half_delivered_report_the_rest_so_that_nothing_is_sent_twice() {
    // The whole batch is too big, the first half is accepted, and the second
    // half meets a 401.
    let f = fx(|c, _| {
        let v = ids_of(&c.body, Signal::Logs).unwrap();
        if v.len() == 10 {
            status(413)
        } else if v.contains(&"id00009".to_owned()) {
            status(401)
        } else {
            status(200)
        }
    });
    let o = f.send(&logs_body(&ids(10)), 10, Signal::Logs, Deadline::None);
    assert_eq!(
        o.state,
        State::Blocked {
            reason: Reason::Status(401)
        }
    );
    assert_eq!((o.accepted, o.rejected, o.dropped, o.unsent), (5, 0, 0, 5));
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    assert_eq!(parts.len(), 1);
    assert_eq!(ids_of(&parts[0].body, Signal::Logs).unwrap(), ids(10)[5..]);
    // The caller sends what is left, as its own request.
    let g = fx(|_, _| status(200));
    let o = g.send(&parts[0].body, parts[0].items, Signal::Logs, Deadline::None);
    assert_eq!(o.accepted, 5);
}

#[test]
fn the_rest_of_a_blocked_split_keeps_its_order() {
    // Four records; the first quarter is accepted, the second is blocked,
    // and the remaining half is not tried.
    let f = fx(|c, _| {
        let v = ids_of(&c.body, Signal::Logs).unwrap();
        match (v.len(), v.first().map(String::as_str)) {
            (4, _) => status(400),
            (2, Some("id00000")) => status(400),
            (_, Some("id00001")) => status(401),
            _ => status(200),
        }
    });
    let o = f.send(&logs_body(&ids(4)), 4, Signal::Logs, Deadline::None);
    assert_eq!(
        o.state,
        State::Blocked {
            reason: Reason::Status(401)
        }
    );
    assert_eq!((o.accepted, o.unsent), (1, 3));
    let Leftover::Parts(parts) = &o.leftover else {
        panic!("{:?}", o.leftover)
    };
    let all: Vec<String> = parts
        .iter()
        .flat_map(|p| ids_of(&p.body, Signal::Logs).unwrap())
        .collect();
    assert_eq!(all, ids(4)[1..]);
}

#[test]
fn logs_with_a_deadline_stop_at_it_and_drop_nothing() {
    // The last send after SIGTERM has a deadline and ignores the shutdown.
    let f = fx_with(
        |_, _| Err(PostError::Timeout(cause())),
        secs(2),
        &[],
        secs(2),
    );
    let o = f.sender.send(
        &request(
            &logs_body(&ids(5)),
            5,
            Signal::Logs,
            f.deadline(secs(5)),
            Interrupt::Ignore,
        ),
        &mut (),
    );
    assert_eq!(o.state, State::Expired);
    assert_eq!((o.rejected, o.dropped, o.unsent), (0, 0, 5));
    assert_eq!(o.leftover, Leftover::Whole);
    assert!(f.clock.now() <= f.start.saturating_add(secs(5)));
}

#[test]
fn an_unavailable_lookup_is_retried_with_its_reason() {
    let e = PostError::LookupUnavailable(cause());
    let e2 = e.clone();
    let f = fx(move |_, n| if n < 2 { Err(e2.clone()) } else { status(200) });
    let o = f.send(&logs_body(&ids(2)), 2, Signal::Logs, Deadline::None);
    assert_eq!(o.state, State::Done);
    assert_eq!(o.last_failure, Some(Failure::Error(e.clone())));
    assert_eq!(
        classify(&Err(e), Signal::Logs, 0).reason,
        Reason::LookupUnavailable
    );
}

// ---- a real client ----

#[derive(Debug)]
struct Loopback;

impl Lookup for Loopback {
    fn lookup(&self, _: &HostName, _: Duration) -> Result<Vec<std::net::IpAddr>, LookupError> {
        Ok(vec![std::net::IpAddr::V4(Ipv4Addr::LOCALHOST)])
    }
}

fn options(url: &str) -> ClientOptions {
    ClientOptions {
        endpoint: Endpoint::full(url).unwrap(),
        signal: Signal::Metrics,
        compression: Compression::Gzip,
        tls: TlsSettings::default(),
        otlp_timeout: secs(5),
        version: "0",
    }
}

type Handler = Arc<dyn Fn(&mut TcpStream, &[u8]) + Send + Sync>;

struct Server {
    port: u16,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    accept: Option<thread::JoinHandle<()>>,
}

fn read_request(s: &mut TcpStream, stop: &AtomicBool) -> Option<Vec<u8>> {
    let mut data = Vec::new();
    let mut buf = [0_u8; 8192];
    let mut head_end = None;
    let mut want = usize::MAX;
    loop {
        if let Some(end) = head_end
            && data.len() >= end + want
        {
            let body = &data[end..end + want];
            let mut out = Vec::new();
            return Some(match GzDecoder::new(body).read_to_end(&mut out) {
                Ok(_) => out,
                Err(_) => body.to_vec(),
            });
        }
        if stop.load(Ordering::SeqCst) {
            return None;
        }
        match s.read(&mut buf) {
            Ok(0) => return None,
            Ok(n) => data.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(_) => return None,
        }
        if head_end.is_none()
            && let Some(i) = data.windows(4).position(|w| w == b"\r\n\r\n")
        {
            head_end = Some(i + 4);
            let head = String::from_utf8_lossy(&data[..i]).to_ascii_lowercase();
            want = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
        }
    }
}

fn reply(s: &mut TcpStream, code: u16, headers: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {code} X\r\nContent-Length: {}\r\n{headers}\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).unwrap();
    s.write_all(body).unwrap();
}

impl Server {
    fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let accept = {
            let (hits, stop) = (hits.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut s, _)) => {
                            s.set_nonblocking(false).unwrap();
                            s.set_read_timeout(Some(ms(50))).unwrap();
                            let (hits, stop, handler) =
                                (hits.clone(), stop.clone(), handler.clone());
                            thread::spawn(move || {
                                while let Some(body) = read_request(&mut s, &stop) {
                                    hits.fetch_add(1, Ordering::SeqCst);
                                    handler(&mut s, &body);
                                }
                            });
                        }
                        Err(_) => thread::sleep(ms(5)),
                    }
                }
            })
        };
        Self {
            port,
            hits,
            stop,
            accept: Some(accept),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}/v1/metrics", self.port)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.accept.take() {
            let _ = h.join();
        }
    }
}

fn real(url: &str, wait: Arc<TestWait>, otlp_timeout: Duration) -> Sender {
    let clock = Arc::new(TestClock::new(Mono::from_nanos(1_000_000_000_000)));
    let cache = Arc::new(AddressCache::new(Loopback, clock, wait.clone(), secs(10)));
    let mut o = options(url);
    o.otlp_timeout = otlp_timeout;
    let client = Client::new(o, wait.clone(), cache).unwrap();
    Sender::new(client, wait, otlp_timeout)
}

static LOCK: Mutex<()> = Mutex::new(());

#[test]
fn end_to_end_a_429_with_retry_after_and_then_a_200() {
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = n.clone();
    let server = Server::start(Arc::new(move |s, _| {
        if n2.fetch_add(1, Ordering::SeqCst) == 0 {
            reply(s, 429, "Retry-After: 0\r\n", b"");
        } else {
            let ok = ExportMetricsServiceResponse {
                partial_success: Some(ExportMetricsPartialSuccess {
                    rejected_data_points: 1,
                    error_message: "x".into(),
                }),
            };
            reply(
                s,
                200,
                "Content-Type: application/x-protobuf\r\n",
                &ok.encode_to_vec(),
            );
        }
    }));
    let sender = real(&server.url(), Arc::new(TestWait::new().unwrap()), secs(5));
    let start = Instant::now();
    let o = sender.send(
        &request(
            &metrics_body(&ids(10)),
            10,
            Signal::Metrics,
            Deadline::At(Mono::now().saturating_add(secs(20))),
            Interrupt::OnShutdown,
        ),
        &mut (),
    );
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.rejected), (9, 1));
    assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    assert!(start.elapsed() < within(secs(2)));
}

#[test]
fn end_to_end_a_retry_after_of_zero_does_not_spin() {
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let server = Server::start(Arc::new(|s, _| reply(s, 429, "Retry-After: 0\r\n", b"")));
    let sender = real(&server.url(), Arc::new(TestWait::new().unwrap()), secs(5));
    let deadline = Deadline::At(Mono::now().saturating_add(secs(2)));
    let body = metrics_body(&ids(3));
    let o = sender.send(
        &request(&body, 3, Signal::Metrics, deadline, Interrupt::OnShutdown),
        &mut (),
    );
    assert_eq!(o.state, State::Expired);
    // The waits are at least 0.5 and 1 s.
    let hits = server.hits.load(Ordering::SeqCst);
    assert!((1..=3).contains(&hits), "{hits}");
}

#[test]
fn end_to_end_a_reload_ends_a_send_without_a_deadline_within_two_seconds() {
    struct Reload(Arc<AtomicBool>);
    impl Watch for Reload {
        fn cancelled(&mut self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let server = Server::start(Arc::new(|s, _| {
        reply(s, 503, "Retry-After: 3600\r\n", b"");
    }));
    let sender = real(&server.url(), Arc::new(TestWait::new().unwrap()), secs(5));
    let reload = Arc::new(AtomicBool::new(false));
    let signal = {
        let reload = reload.clone();
        thread::spawn(move || {
            thread::sleep(ms(300));
            reload.store(true, Ordering::SeqCst);
        })
    };
    let start = Instant::now();
    let body = logs_body(&ids(3));
    let o = sender.send(
        &request(
            &body,
            3,
            Signal::Logs,
            Deadline::None,
            Interrupt::OnShutdown,
        ),
        &mut Reload(reload),
    );
    signal.join().unwrap();
    assert_eq!(o.state, State::Cancelled);
    assert_eq!((o.unsent, o.leftover), (3, Leftover::Whole));
    assert!(start.elapsed() < within(secs(2)), "{:?}", start.elapsed());
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
}

#[test]
fn end_to_end_a_400_on_a_batch_with_one_bad_record() {
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let server = Server::start(Arc::new(|s, body| {
        let bad = ids_of(body, Signal::Metrics).is_some_and(|v| v.iter().any(|i| i == "id00007"));
        reply(s, if bad { 400 } else { 200 }, "", b"");
    }));
    let sender = real(&server.url(), Arc::new(TestWait::new().unwrap()), secs(5));
    let o = sender.send(
        &request(
            &metrics_body(&ids(20)),
            20,
            Signal::Metrics,
            Deadline::At(Mono::now().saturating_add(secs(20))),
            Interrupt::OnShutdown,
        ),
        &mut (),
    );
    assert_eq!(o.state, State::Done);
    assert_eq!((o.accepted, o.dropped, o.unsent), (19, 1, 0));
}

#[test]
fn end_to_end_a_hang_ends_at_the_deadline() {
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let server = Server::start(Arc::new(|_, _| thread::sleep(scaled(secs(3)))));
    let sender = real(
        &server.url(),
        Arc::new(TestWait::new().unwrap()),
        scaled(secs(5)),
    );
    // The deadline, the server's delay and the send timeout are scaled with
    // the bounds: the send must end at the deadline, not at either of them.
    let deadline = scaled(ms(400));
    let start = Instant::now();
    let o = sender.send(
        &request(
            &metrics_body(&ids(10)),
            10,
            Signal::Metrics,
            Deadline::At(Mono::now().saturating_add(deadline)),
            Interrupt::OnShutdown,
        ),
        &mut (),
    );
    let took = start.elapsed();
    assert_eq!(o.state, State::Expired);
    assert_eq!((o.accepted, o.unsent), (0, 10));
    assert!(
        took >= deadline * 7 / 8 && took < within(ms(1200)),
        "{took:?}"
    );
}

#[test]
fn end_to_end_a_shutdown_in_a_backoff_ends_it_within_20_ms() {
    let _l = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let server = Server::start(Arc::new(|s, _| reply(s, 503, "", b"")));
    let mut best = Duration::MAX;
    for _ in 0..5 {
        let wait = Arc::new(TestWait::new().unwrap());
        let sender = real(&server.url(), wait.clone(), secs(5));
        let stopper = {
            let wait = wait.clone();
            thread::spawn(move || {
                // The first backoff is between 0.5 and 1 s.
                thread::sleep(ms(200));
                let at = Instant::now();
                wait.request_shutdown();
                at
            })
        };
        let o = sender.send(
            &request(
                &logs_body(&ids(3)),
                3,
                Signal::Logs,
                Deadline::None,
                Interrupt::OnShutdown,
            ),
            &mut (),
        );
        let returned = Instant::now();
        let at = stopper.join().unwrap();
        assert_eq!(o.state, State::Stopped);
        assert_eq!(o.unsent, 3);
        best = best.min(returned.saturating_duration_since(at));
    }
    assert!(best < within(ms(20)), "{best:?}");
}

// A clock far in the future gives no overflow: found by fuzzing, which gives
// any u64 as the time.
#[test]
fn retry_after_with_a_two_digit_year_survives_a_far_clock() {
    for now in [u64::MAX, u64::MAX / 2, 1 << 50, 400_000_000_000] {
        let _ = parse_retry_after("Sunday, 06-Nov-94 08:49:37 GMT", now);
    }
    assert_eq!(
        parse_retry_after("Sunday, 06-Nov-94 08:49:37 GMT", u64::MAX),
        Some(Duration::ZERO)
    );
}

// The input of a crash of the `headers` fuzz target, through each of its
// steps: the halving, the headers, the endpoint, the resource attributes and
// a `Retry-After` date against the clock made of the first eight bytes.
#[test]
fn the_headers_fuzz_crash_input_is_read() {
    let mut data = b"k=v,\0hC".to_vec();
    data.extend([0xcc; 35]);
    data.extend(b"u\xd2\x8f\xd0\x8f\xc5\xc5\x8b\xbfhost\0a\0Sunday, 06-Nov-94 08:49:37 GMT");
    assert_eq!(data.len(), 88);
    let _ = argus_core::otlp::split::halve_metrics(&data);
    let _ = argus_core::otlp::split::halve_logs(&data);
    let parts: Vec<String> = data
        .split(|b| *b == 0)
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect();
    assert_eq!(parts.len(), 4);
    // A trailing comma leaves an empty element.
    assert!(Headers::parse(&parts[0]).is_err());
    let _ = Endpoint::full(&parts[1]);
    let _ = Endpoint::base(&parts[1], Signal::Metrics);
    assert!(argus_core::otlp::parse_resource_attributes(&parts[2]).is_err());
    let now = u64::from_le_bytes(data[..8].try_into().unwrap());
    assert_eq!(parse_retry_after(&parts[3], now), Some(Duration::ZERO));
}
