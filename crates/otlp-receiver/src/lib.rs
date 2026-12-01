//! An OTLP/HTTP metrics receiver for the integration tests and the stress
//! harness of pg_argus (design section 13.3).
//!
//! It decodes every `ExportMetricsServiceRequest` body, gzip or not, checks
//! it against the OTLP schema and updates per-series state, without keeping
//! the request. Each decoded request is then passed to an observer: the
//! integration tests keep it with a [`Recorder`] ([`Recording`]), the stress
//! harness uses only the per-series state.
//!
//! # Series and exports
//!
//! A series is a metric name, its resource attributes and its point
//! attributes ([`Series`]). Every data point of one export carries the export
//! time as its timestamp (design section 9.5), so an export is the set of
//! points with one `time_unix_nano`, whatever the requests it was split into.
//! Exports are numbered from 1 in the order their time first appears.
//!
//! The [`Tracker`] counts:
//! - a gap for each export that a series missed between two that it
//!   appeared in, unless the test said that the run of its group (for
//!   example its database) ended in that export ([`Tracker::run_ended`]),
//!   or the server restarted in between ([`Tracker::restart`]);
//! - a decrease for each point of a cumulative monotonic sum, or of a
//!   cumulative histogram by its count, lower than the last one with the
//!   same start time;
//! - a vanished point for each point, newer than the latest export when
//!   [`Tracker::expect_gone`] was called, or than the time given to
//!   [`Tracker::expect_gone_after`], of a series matching its predicate;
//! - a schema error for each metric without a name or data, point with
//!   `time_unix_nano = 0`, cumulative point that starts after its time, sum
//!   or histogram without temporality, number point without value, histogram
//!   with inconsistent buckets, attribute with an empty key, and body that
//!   does not decode.
//!
//! # Answers
//!
//! The test's `answer` function chooses a [`Reply`] for each request, which
//! can delay, refuse, cut (reset) or rate-limit the exchange.

mod recording;
mod series;

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use prost::Message;

pub use recording::{Received, Recorder, Recording};
pub use series::{Series, Stats, Tracker};

/// How to answer one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// This status and an empty body.
    Status(u16),
    /// 200 with a `partial_success` that rejects this many points.
    Partial(i64),
    /// No answer; the connection stays open until the client closes it.
    Hang,
    /// This status after a wait.
    Delay(Duration, u16),
    /// This status with `Retry-After` of this many seconds.
    RetryAfter(u16, u64),
    /// No answer: this connection is closed, and so is the listener for this
    /// long, so that connections are refused (ECONNREFUSED); then the
    /// receiver listens again on the same port. Requests that arrive on
    /// other open connections meanwhile are closed unanswered.
    Refuse(Duration),
    /// No answer: the connection is reset (`SO_LINGER` 0, then closed), so
    /// the client sees ECONNRESET.
    Reset,
    /// 200, and from now on every connection reads and writes at most this
    /// many bytes per second in total; 0 lifts the limit.
    RateLimit(u64),
}

/// A decoded request, as the observer gets it.
#[derive(Debug, Clone, Copy)]
pub struct Arrival<'a> {
    /// From 1, in the order of arrival, counting every metric request.
    pub number: u64,
    /// The wall clock at arrival.
    pub wall: SystemTime,
    /// When the request line was read.
    pub started: Instant,
    /// Whether the body was gzip.
    pub gzip: bool,
    /// The uncompressed size of the body.
    pub size: usize,
    /// The request.
    pub request: &'a ExportMetricsServiceRequest,
}

type Answer = dyn Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync;
type Observer = dyn Fn(&Arrival<'_>) + Send + Sync;

/// Locks `mutex`, also after a panic of another holder: the data stays
/// usable, as each update is one push or one counter.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Bytes read or written at a time under a rate limit.
const CHUNK: usize = 4096;

struct Shared {
    ip: IpAddr,
    port: u16,
    answer: Box<Answer>,
    observer: Box<Observer>,
    tracker: Mutex<Tracker>,
    /// Path and `User-Agent` of the requests to `/v1/logs` and `/v1/traces`.
    others: Mutex<Vec<(String, String)>>,
    count: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
    /// For each `Reply::Hang`: from the request line to the client's close.
    hung: Mutex<Vec<Duration>>,
    /// Until when connections are refused.
    refuse_until: Mutex<Option<Instant>>,
    /// Bytes per second; 0 for no limit.
    rate: AtomicU64,
    /// When the bytes allowed so far under the rate limit are all through.
    paced_until: Mutex<Instant>,
    /// Whether the accepting thread holds a listener.
    listening: AtomicBool,
    stopped: AtomicBool,
}

impl Shared {
    fn refusing(&self) -> bool {
        lock(&self.refuse_until).is_some_and(|until| Instant::now() < until)
    }

    /// Refuses connections for `wait` from now.
    fn refuse_for(&self, wait: Duration) {
        let now = Instant::now();
        let until = now.checked_add(wait).unwrap_or(now);
        {
            let mut refuse = lock(&self.refuse_until);
            *refuse = Some(refuse.map_or(until, |u| u.max(until)));
        }
        self.wake();
    }

    /// Connects once, so that the accepting thread looks at its state.
    fn wake(&self) {
        let ip = match self.ip {
            IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
            ip => ip,
        };
        let _ = TcpStream::connect_timeout(&SocketAddr::new(ip, self.port), Duration::from_secs(1));
    }

    /// Waits until `bytes` more are allowed under the rate limit.
    fn pace(&self, bytes: usize) {
        let rate = self.rate.load(SeqCst);
        if rate == 0 {
            return;
        }
        let cost = Duration::try_from_secs_f64(bytes as f64 / rate as f64).unwrap_or(Duration::MAX);
        let until = {
            let mut paced = lock(&self.paced_until);
            let start = (*paced).max(Instant::now());
            *paced = start.checked_add(cost).unwrap_or(start);
            *paced
        };
        thread::sleep(until.saturating_duration_since(Instant::now()));
    }

    fn limited(&self) -> bool {
        self.rate.load(SeqCst) != 0
    }
}

/// A receiver listening on one port. Dropping it stops listening; open
/// connections end when their clients close them.
pub struct Receiver {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Receiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Receiver")
            .field("url", &self.url())
            .finish_non_exhaustive()
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.shared.stopped.store(true, SeqCst);
        self.shared.wake();
    }
}

impl Receiver {
    /// Listens on a free port of `ip`. `answer` gets the number of the
    /// request, from 1, and the request; `observer` then gets each decoded
    /// request.
    pub fn start_on(
        ip: IpAddr,
        answer: impl Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync + 'static,
        observer: impl Fn(&Arrival<'_>) + Send + Sync + 'static,
    ) -> io::Result<Receiver> {
        let listener = TcpListener::bind((ip, 0))?;
        let port = listener.local_addr()?.port();
        let shared = Arc::new(Shared {
            ip,
            port,
            answer: Box::new(answer),
            observer: Box::new(observer),
            tracker: Mutex::new(Tracker::default()),
            others: Mutex::new(Vec::new()),
            count: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
            hung: Mutex::new(Vec::new()),
            refuse_until: Mutex::new(None),
            rate: AtomicU64::new(0),
            paced_until: Mutex::new(Instant::now()),
            listening: AtomicBool::new(true),
            stopped: AtomicBool::new(false),
        });
        let accepting = Arc::clone(&shared);
        thread::Builder::new()
            .name("otlp-receiver".to_owned())
            .spawn(move || accept(listener, &accepting))?;
        Ok(Receiver { shared })
    }

    /// The metrics URL.
    pub fn url(&self) -> String {
        format!("{}/v1/metrics", self.base_url())
    }

    /// The URL without a path, for `pg_argus.otlp_endpoint`.
    pub fn base_url(&self) -> String {
        format!(
            "http://{}",
            SocketAddr::new(self.shared.ip, self.shared.port)
        )
    }

    /// Path and `User-Agent` of each request to `/v1/logs` or `/v1/traces`:
    /// answered 200, not decoded, not counted.
    pub fn others(&self) -> Vec<(String, String)> {
        lock(&self.shared.others).clone()
    }

    /// The metric requests that arrived, decoded or not: the number of the
    /// last one, which observers can have yet to see.
    pub fn count(&self) -> u64 {
        self.shared.count.load(SeqCst)
    }

    /// How long each request answered `Reply::Hang` stayed open, from its
    /// request line to the client's close.
    pub fn hung(&self) -> Vec<Duration> {
        lock(&self.shared.hung).clone()
    }

    /// Whether the receiver holds its listener: false from when a
    /// `Reply::Refuse` closes it until it is bound again.
    pub fn listening(&self) -> bool {
        self.shared.listening.load(SeqCst)
    }

    /// Ends a refusal now: the listener is bound again within about 10 ms.
    pub fn end_refusal(&self) {
        *lock(&self.shared.refuse_until) = None;
    }

    /// The most requests that were waiting for an answer at the same time.
    pub fn max_in_flight(&self) -> u64 {
        self.shared.max_in_flight.load(SeqCst)
    }

    /// What the per-series checks found so far.
    pub fn stats(&self) -> Stats {
        lock(&self.shared.tracker).stats()
    }

    /// See [`Tracker::export_number`].
    pub fn export_number(&self, time_unix_nano: u64) -> Option<u64> {
        lock(&self.shared.tracker).export_number(time_unix_nano)
    }

    /// See [`Tracker::run_ended`].
    pub fn run_ended(&self, export: u64, group: impl Fn(&Series) -> bool + Send + 'static) {
        lock(&self.shared.tracker).run_ended(export, group);
    }

    /// See [`Tracker::gapped`].
    pub fn gapped(&self) -> Vec<(Series, u64)> {
        lock(&self.shared.tracker).gapped()
    }

    /// See [`Tracker::restart`].
    pub fn restart(&self) {
        lock(&self.shared.tracker).restart();
    }

    /// See [`Tracker::expect_gone`].
    pub fn expect_gone(&self, group: impl Fn(&Series) -> bool + Send + 'static) {
        lock(&self.shared.tracker).expect_gone(group);
    }

    /// See [`Tracker::expect_gone_after`].
    pub fn expect_gone_after(
        &self,
        time_unix_nano: u64,
        group: impl Fn(&Series) -> bool + Send + 'static,
    ) {
        lock(&self.shared.tracker).expect_gone_after(time_unix_nano, group);
    }
}

/// Accepts connections until the receiver is dropped; while refusing, holds
/// no listener.
fn accept(listener: TcpListener, shared: &Arc<Shared>) {
    let mut listener = Some(listener);
    while !shared.stopped.load(SeqCst) {
        let Some(open) = &listener else {
            if shared.refusing() {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            match TcpListener::bind((shared.ip, shared.port)) {
                Ok(open) => {
                    listener = Some(open);
                    shared.listening.store(true, SeqCst);
                }
                Err(_) => thread::sleep(Duration::from_millis(10)),
            }
            continue;
        };
        let Ok((stream, _)) = open.accept() else {
            // Out of descriptors, for example: try again shortly.
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        if shared.stopped.load(SeqCst) {
            break;
        }
        if shared.refusing() {
            drop(stream);
            listener = None;
            shared.listening.store(false, SeqCst);
            continue;
        }
        let serving = Arc::clone(shared);
        // A connection whose thread cannot start is closed unanswered.
        let _ = thread::Builder::new()
            .name("otlp-receiver-conn".to_owned())
            .spawn(move || serve(stream, &serving));
    }
}

/// A stream that keeps to the rate limit.
struct Paced<'a> {
    stream: TcpStream,
    shared: &'a Shared,
}

impl Read for Paced<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = if self.shared.limited() {
            let n = buf.len().min(CHUNK);
            match buf.get_mut(..n) {
                Some(head) => self.stream.read(head)?,
                None => self.stream.read(buf)?,
            }
        } else {
            self.stream.read(buf)?
        };
        self.shared.pace(read);
        Ok(read)
    }
}

impl Write for Paced<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let head = if self.shared.limited() {
            buf.get(..buf.len().min(CHUNK)).unwrap_or(buf)
        } else {
            buf
        };
        let written = self.stream.write(head)?;
        self.shared.pace(written);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

struct Request {
    /// When its request line arrived.
    started: Instant,
    path: String,
    user_agent: String,
    body: Vec<u8>,
    gzip: bool,
}

/// `None` at the end of the connection.
fn read_request(reader: &mut impl BufRead) -> Option<Request> {
    let mut length = None;
    let mut gzip = false;
    let mut user_agent = String::new();
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let started = Instant::now();
    let path = line.split(' ').nth(1).unwrap_or("").to_owned();
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let header = line.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':')?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.parse::<usize>().ok();
        } else if name.eq_ignore_ascii_case("content-encoding") {
            gzip = value.eq_ignore_ascii_case("gzip");
        } else if name.eq_ignore_ascii_case("user-agent") {
            value.clone_into(&mut user_agent);
        }
    }
    // Without `Content-Length` (or with a chunked body, not decoded here) the
    // body is empty.
    let mut body = vec![0_u8; length.unwrap_or(0)];
    reader.read_exact(&mut body).ok()?;
    Some(Request {
        started,
        path,
        user_agent,
        body,
        gzip,
    })
}

/// The decoded body, or `None` when it does not decode.
fn decode(body: Vec<u8>, gzip: bool) -> (usize, Option<ExportMetricsServiceRequest>) {
    let raw = if gzip {
        let mut out = Vec::new();
        if GzDecoder::new(body.as_slice())
            .read_to_end(&mut out)
            .is_err()
        {
            return (body.len(), None);
        }
        out
    } else {
        body
    };
    (
        raw.len(),
        ExportMetricsServiceRequest::decode(raw.as_slice()).ok(),
    )
}

fn serve(stream: TcpStream, shared: &Shared) {
    let Ok(writer) = stream.try_clone() else {
        return;
    };
    let mut writer = Paced {
        stream: writer,
        shared,
    };
    let mut reader = BufReader::new(Paced { stream, shared });
    while let Some(Request {
        started,
        path,
        user_agent,
        body,
        gzip,
    }) = read_request(&mut reader)
    {
        if shared.refusing() {
            return;
        }
        // Logs and traces are not metrics.
        if path.ends_with("/v1/logs") || path.ends_with("/v1/traces") {
            lock(&shared.others).push((path, user_agent));
            let ok = "HTTP/1.1 200 X\r\nContent-Length: 0\r\n\r\n";
            if writer.write_all(ok.as_bytes()).is_err() {
                return;
            }
            continue;
        }
        let wall = SystemTime::now();
        let in_flight = shared.in_flight.fetch_add(1, SeqCst).saturating_add(1);
        shared.max_in_flight.fetch_max(in_flight, SeqCst);
        let number = shared.count.fetch_add(1, SeqCst).saturating_add(1);
        let (size, request) = decode(body, gzip);
        let reply = match &request {
            Some(request) => {
                let reply = (shared.answer)(number, request);
                lock(&shared.tracker).observe(request);
                (shared.observer)(&Arrival {
                    number,
                    wall,
                    started,
                    gzip,
                    size,
                    request,
                });
                reply
            }
            None => {
                lock(&shared.tracker).undecodable();
                Reply::Status(400)
            }
        };
        drop(request);
        let mut retry_after = String::new();
        let (status, body) = match reply {
            Reply::Status(status) => (status, Vec::new()),
            Reply::RetryAfter(status, seconds) => {
                retry_after = format!("Retry-After: {seconds}\r\n");
                (status, Vec::new())
            }
            Reply::Delay(wait, status) => {
                thread::sleep(wait);
                (status, Vec::new())
            }
            Reply::Partial(rejected) => (
                200,
                ExportMetricsServiceResponse {
                    partial_success: Some(ExportMetricsPartialSuccess {
                        rejected_data_points: rejected,
                        error_message: "rejected by the test".to_owned(),
                    }),
                }
                .encode_to_vec(),
            ),
            Reply::RateLimit(rate) => {
                shared.rate.store(rate, SeqCst);
                (200, Vec::new())
            }
            Reply::Hang => {
                // In flight until the client gives up and closes.
                let mut sink = [0_u8; 1024];
                while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
                lock(&shared.hung).push(started.elapsed());
                shared.in_flight.fetch_sub(1, SeqCst);
                return;
            }
            Reply::Reset => {
                shared.in_flight.fetch_sub(1, SeqCst);
                // Both handles share the socket: the reset goes out when
                // both are dropped, on return. Without the option, it is
                // a plain close.
                let _ = rustix::net::sockopt::set_socket_linger(
                    &reader.get_ref().stream,
                    Some(Duration::ZERO),
                );
                return;
            }
            Reply::Refuse(wait) => {
                shared.in_flight.fetch_sub(1, SeqCst);
                shared.refuse_for(wait);
                return;
            }
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/x-protobuf\r\n{retry_after}Content-Length: {}\r\n\r\n",
            body.len()
        );
        shared.in_flight.fetch_sub(1, SeqCst);
        if writer.write_all(head.as_bytes()).is_err() || writer.write_all(&body).is_err() {
            return;
        }
    }
}
