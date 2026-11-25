//! Tests of the OTLP HTTP client (design sections 4.6, 9.1, 9.3 and 9.4)
//! against servers of the test: plain TCP servers in threads that read a
//! request and write the bytes the case needs, and a TLS server made with
//! rustls and certificates made with rcgen.
//!
//! The proxy variables are read by ureq's default agent once per agent, and a
//! test cannot change the environment of its own process, so that case runs
//! this test binary again with the variables set (`proxy_variables_are_ignored`).
//!
//! Every test holds one lock, so that the timing bounds see no load from
//! another test.
#![cfg(feature = "test-support")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::cast_possible_truncation,
    reason = "a test reports a failure by panicking"
)]

use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use argus_core::clock::{Mono, TestClock};
use argus_core::http::client::{
    Client, ClientError, ClientOptions, Compression, Encoding, PostError,
};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::lookup::{AddressCache, HostName, Lookup, LookupError};
use argus_core::http::tls::{TlsSettings, TlsVersion};
use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceResponse,
};
use prost::Message;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};

static LOCK: Mutex<()> = Mutex::new(());

fn lock() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

const SECOND: Duration = Duration::from_secs(1);

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ---- the servers ----

/// A request as the server read it.
#[derive(Debug, Clone)]
struct Req {
    /// The connection it came on, from 0.
    conn: usize,
    line: String,
    /// Names in lower case.
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Req {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// The body as the application sees it: gunzipped when it says so.
    fn plain(&self) -> Vec<u8> {
        if self.header("content-encoding") == Some("gzip") {
            let mut out = Vec::new();
            GzDecoder::new(&self.body[..])
                .read_to_end(&mut out)
                .unwrap();
            out
        } else {
            self.body.clone()
        }
    }
}

/// What the handler does with the connection after the response.
#[derive(Clone, Copy, PartialEq)]
enum Next {
    Keep,
    Close,
}

type Handler = Arc<dyn Fn(&mut TcpStream, &Req) -> Next + Send + Sync>;

struct Server {
    addr: SocketAddr,
    accepts: Arc<AtomicUsize>,
    reqs: Arc<Mutex<Vec<Req>>>,
    stop: Arc<AtomicBool>,
    accept: Option<JoinHandle<()>>,
}

fn reply(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n", body.len()).into_bytes();
    for (k, v) in headers {
        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    out
}

fn ok_handler(status: u16, headers: Vec<(&'static str, String)>, body: Vec<u8>) -> Handler {
    Arc::new(move |s, _| {
        let h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        s.write_all(&reply(status, &h, &body)).unwrap();
        Next::Keep
    })
}

fn empty_ok() -> Handler {
    ok_handler(200, Vec::new(), Vec::new())
}

/// Reads one request; `None` when the peer is gone or the server stops.
fn read_req(s: &mut TcpStream, stop: &AtomicBool, conn: usize) -> Option<Req> {
    let mut data = Vec::new();
    let mut buf = [0_u8; 16384];
    let mut fill = |data: &mut Vec<u8>| -> bool {
        loop {
            if stop.load(Ordering::SeqCst) {
                return false;
            }
            match s.read(&mut buf) {
                Ok(0) => return false,
                Ok(n) => {
                    data.extend_from_slice(&buf[..n]);
                    return true;
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => return false,
            }
        }
    };
    let end = loop {
        if let Some(i) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if !fill(&mut data) {
            return None;
        }
    };
    let head = String::from_utf8_lossy(&data[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let line = lines.next()?.to_owned();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let len = headers
        .iter()
        .find(|(k, _)| k == "content-length")
        .and_then(|(_, v)| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = data[end..].to_vec();
    while body.len() < len {
        if !fill(&mut body) {
            return None;
        }
    }
    Some(Req {
        conn,
        line,
        headers,
        body,
    })
}

impl Server {
    fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let reqs = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let accept = {
            let (accepts, reqs, stop) = (accepts.clone(), reqs.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut s, _)) => {
                            let conn = accepts.fetch_add(1, Ordering::SeqCst);
                            s.set_nonblocking(false).unwrap();
                            s.set_read_timeout(Some(ms(50))).unwrap();
                            let (reqs, stop, handler) =
                                (reqs.clone(), stop.clone(), handler.clone());
                            thread::spawn(move || {
                                while let Some(req) = read_req(&mut s, &stop, conn) {
                                    reqs.lock().unwrap().push(req.clone());
                                    if handler(&mut s, &req) == Next::Close {
                                        return;
                                    }
                                }
                            });
                        }
                        Err(_) => thread::sleep(ms(5)),
                    }
                }
            })
        };
        Self {
            addr,
            accepts,
            reqs,
            stop,
            accept: Some(accept),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.addr.port())
    }

    fn accepts(&self) -> usize {
        self.accepts.load(Ordering::SeqCst)
    }

    fn reqs(&self) -> Vec<Req> {
        self.reqs.lock().unwrap().clone()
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

/// A server that sends `bytes` to whoever connects and then waits for the
/// peer to close.
fn raw_server(bytes: &'static [u8]) -> (SocketAddr, JoinHandle<()>) {
    raw_server_with(bytes, false)
}

/// As `raw_server`, closing the connection after the bytes when `close`.
fn raw_server_with(bytes: &'static [u8], close: bool) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let h = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut buf = [0_u8; 4096];
        let _ = s.read(&mut buf);
        let _ = s.write_all(bytes);
        let _ = s.flush();
        if close {
            return;
        }
        while matches!(s.read(&mut buf), Ok(n) if n > 0) {}
    });
    (addr, h)
}

fn refused() -> SocketAddr {
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a
}

// ---- the client ----

/// A lookup that answers 127.0.0.1 for every name and counts.
#[derive(Debug, Default)]
struct Loopback {
    calls: AtomicUsize,
}

impl Lookup for Loopback {
    fn lookup(&self, _: &HostName, _: Duration) -> Result<Vec<IpAddr>, LookupError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
    }
}

/// A lookup that fails as given, or waits for a shutdown.
#[derive(Debug)]
enum Failing {
    Error(LookupError),
    UntilShutdown(Arc<TestWait>),
}

impl Lookup for Failing {
    fn lookup(&self, _: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        match self {
            Self::Error(e) => Err(e.clone()),
            Self::UntilShutdown(w) => match w
                .wait(None, Interest::None, limit, Interrupt::OnShutdown)
                .unwrap()
            {
                Woken::Shutdown => Err(LookupError::Shutdown),
                _ => Err(LookupError::Timeout),
            },
        }
    }
}

struct Fx {
    wait: Arc<TestWait>,
    cache: Arc<AddressCache>,
    lookups: Arc<Loopback>,
}

fn fx_with(lookup: impl Lookup, wait: Arc<TestWait>) -> (Arc<TestWait>, Arc<AddressCache>) {
    let clock = Arc::new(TestClock::new(Mono::from_nanos(1_000_000_000_000)));
    let cache = Arc::new(AddressCache::new(lookup, clock, wait.clone(), 10 * SECOND));
    (wait, cache)
}

fn fx() -> Fx {
    let lookups = Arc::new(Loopback::default());
    let (wait, cache) = fx_with(lookups.clone(), Arc::new(TestWait::new().unwrap()));
    Fx {
        wait,
        cache,
        lookups,
    }
}

fn options(url: &str) -> ClientOptions {
    ClientOptions {
        endpoint: Endpoint::full(url).unwrap(),
        signal: Signal::Metrics,
        compression: Compression::Gzip,
        tls: TlsSettings::default(),
        otlp_timeout: 5 * SECOND,
    }
}

fn client_of(f: &Fx, o: ClientOptions) -> Client {
    Client::new(o, f.wait.clone(), f.cache.clone()).unwrap()
}

fn client(f: &Fx, url: &str) -> Client {
    client_of(f, options(url))
}

fn post(
    c: &Client,
    body: &[u8],
    timeout: Duration,
) -> Result<argus_core::http::client::Response, PostError> {
    c.post(
        &Headers::default(),
        &c.prepare(body),
        timeout,
        Interrupt::OnShutdown,
    )
}

fn body_of(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 7) as u8).collect()
}

// ---- requests ----

#[test]
fn the_request_has_the_headers_of_the_client_and_the_configured_ones() {
    let _l = lock();
    let s = Server::start(empty_ok());
    let f = fx();
    let c = client(&f, &s.url("/v1/metrics"));
    let h = Headers::parse("Authorization=Bearer abc,x-team=core").unwrap();
    let r = c
        .post(
            &h,
            &c.prepare(&body_of(1000)),
            5 * SECOND,
            Interrupt::OnShutdown,
        )
        .unwrap();
    assert_eq!(r.status, 200);
    let req = &s.reqs()[0];
    assert_eq!(req.line, "POST /v1/metrics HTTP/1.1");
    assert_eq!(req.header("content-type"), Some("application/x-protobuf"));
    assert_eq!(req.header("content-encoding"), Some("gzip"));
    assert_eq!(req.header("authorization"), Some("Bearer abc"));
    assert_eq!(req.header("x-team"), Some("core"));
    assert_eq!(
        req.header("user-agent"),
        Some(concat!("pg_argus/", env!("CARGO_PKG_VERSION")))
    );
    assert_eq!(
        req.header("content-length"),
        Some(&*req.body.len().to_string())
    );
    assert_eq!(req.header("accept-encoding"), None);
    assert_eq!(req.header("expect"), None, "100-continue is not used");
    assert_eq!(req.header("transfer-encoding"), None);
    assert_eq!(req.header("connection"), None);
}

#[test]
fn gzip_round_trips_and_none_sends_the_bytes() {
    let _l = lock();
    let s = Server::start(empty_ok());
    let f = fx();
    let body = body_of(200_000);
    let c = client(&f, &s.url("/"));
    post(&c, &body, 5 * SECOND).unwrap();
    let req = &s.reqs()[0];
    assert_eq!(req.header("content-encoding"), Some("gzip"));
    assert!(req.body.len() < body.len() / 10, "{}", req.body.len());
    assert_eq!(req.plain(), body);

    let mut o = options(&s.url("/"));
    o.compression = Compression::None;
    let c = client_of(&f, o);
    post(&c, &body, 5 * SECOND).unwrap();
    let req = &s.reqs()[1];
    assert_eq!(req.header("content-encoding"), None);
    assert_eq!(req.body, body);
    // An empty body is a valid request in both forms.
    post(&c, b"", 5 * SECOND).unwrap();
    assert_eq!(s.reqs()[2].body, b"");
    let c = client(&f, &s.url("/"));
    post(&c, b"", 5 * SECOND).unwrap();
    assert_eq!(s.reqs()[3].plain(), b"");
}

#[test]
fn incompressible_bodies_are_sent_as_gzip_all_the_same() {
    let _l = lock();
    let s = Server::start(empty_ok());
    let f = fx();
    let mut x = 0x2545_f491_4f6c_dd1d_u64;
    let body: Vec<u8> = (0..100_000)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect();
    post(&client(&f, &s.url("/")), &body, 5 * SECOND).unwrap();
    let req = &s.reqs()[0];
    assert_eq!(req.header("content-encoding"), Some("gzip"));
    assert!(req.body.len() < body.len() + body.len() / 100 + 64);
    assert_eq!(req.plain(), body);
}

#[test]
fn keep_alive_reuses_the_connection() {
    let _l = lock();
    let s = Server::start(empty_ok());
    let f = fx();
    let c = client(&f, &s.url("/"));
    for _ in 0..5 {
        assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    }
    assert_eq!(s.accepts(), 1);
    assert_eq!(s.reqs().len(), 5);
    assert!(s.reqs().iter().all(|r| r.conn == 0));
}

#[test]
fn a_redirect_is_returned_and_not_followed() {
    let _l = lock();
    let s = Server::start(ok_handler(
        302,
        vec![("Location", "http://127.0.0.1:1/elsewhere".to_owned())],
        b"moved".to_vec(),
    ));
    let f = fx();
    let c = client(&f, &s.url("/"));
    let r = post(&c, b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected), (302, 0));
    assert_eq!(s.reqs().len(), 1);
    // The same for the statuses that ureq would otherwise refuse to
    // redirect with a body.
    for code in [301_u16, 303, 307, 308] {
        let s = Server::start(ok_handler(
            code,
            vec![("Location", "/other".to_owned())],
            Vec::new(),
        ));
        let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
        assert_eq!(r.status, code);
        assert_eq!(s.reqs().len(), 1);
    }
}

#[test]
fn error_statuses_are_responses() {
    let _l = lock();
    let f = fx();
    for code in [400_u16, 401, 404, 413, 429, 500, 503] {
        let s = Server::start(ok_handler(code, Vec::new(), b"no".to_vec()));
        let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
        assert_eq!(r.status, code);
        assert_eq!(r.rejected, 0);
    }
}

#[test]
fn retry_after_is_given_as_the_server_wrote_it() {
    let _l = lock();
    let f = fx();
    for value in ["120", "Wed, 21 Oct 2026 07:28:00 GMT"] {
        let s = Server::start(ok_handler(
            429,
            vec![("Retry-After", value.to_owned())],
            Vec::new(),
        ));
        let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
        assert_eq!(r.status, 429);
        assert_eq!(r.retry_after.as_deref(), Some(value));
    }
    let s = Server::start(empty_ok());
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!(r.retry_after, None);
}

// ---- the environment ----

#[test]
fn proxy_variables_are_ignored() {
    let _l = lock();
    const CASE: &str = "ARGUS_CLIENT_PROXY_CASE";
    if std::env::var_os(CASE).is_some() {
        // The child: the control uses the proxy, the client does not.
        let s = Server::start(empty_ok());
        let control = ureq::Agent::new_with_config(
            ureq::config::Config::builder()
                .timeout_global(Some(ms(500)))
                .build(),
        )
        .get(s.url("/"))
        .call();
        assert!(control.is_err(), "the control went to the proxy");
        assert_eq!(s.accepts(), 0, "the control reached the server");
        let f = fx();
        let c = client(&f, &s.url("/"));
        assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
        assert_eq!(s.accepts(), 1);
        return;
    }
    let proxy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    proxy.set_nonblocking(true).unwrap();
    let url = format!("http://{}", proxy.local_addr().unwrap());
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args([
        "proxy_variables_are_ignored",
        "--exact",
        "--nocapture",
        "--test-threads=1",
    ])
    .env(CASE, "1")
    .env_remove("NO_PROXY")
    .env_remove("no_proxy");
    for var in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        cmd.env(var, &url);
    }
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    // Exactly the control's connection, not the client's.
    assert!(proxy.accept().is_ok());
    assert!(proxy.accept().is_err());
}

#[test]
fn the_tls_connector_is_built_for_https_only() {
    let _l = lock();
    let f = fx();
    let bad = TlsSettings {
        ca_file: Some(PathBuf::from("/nonexistent/ca.pem")),
        ..TlsSettings::default()
    };
    let mut o = options("http://127.0.0.1:1/");
    o.tls = bad.clone();
    assert!(Client::new(o, f.wait.clone(), f.cache.clone()).is_ok());
    let mut o = options("https://127.0.0.1:1/");
    o.tls = bad;
    let e = Client::new(o, f.wait.clone(), f.cache.clone()).unwrap_err();
    assert!(matches!(e, ClientError::Tls(_)), "{e:?}");
    assert!(e.to_string().contains("CA file"), "{e}");
}

// ---- responses ----

fn metrics_response(rejected: i64, message: &str) -> Vec<u8> {
    ExportMetricsServiceResponse {
        partial_success: Some(ExportMetricsPartialSuccess {
            rejected_data_points: rejected,
            error_message: message.to_owned(),
        }),
    }
    .encode_to_vec()
}

fn logs_response(rejected: i64, message: &str) -> Vec<u8> {
    ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: rejected,
            error_message: message.to_owned(),
        }),
    }
    .encode_to_vec()
}

fn proto(body: Vec<u8>) -> Handler {
    ok_handler(
        200,
        vec![("Content-Type", "application/x-protobuf".to_owned())],
        body,
    )
}

#[test]
fn partial_success_is_counted_per_signal() {
    let _l = lock();
    let f = fx();
    let s = Server::start(proto(metrics_response(7, "too old")));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected), (200, 7));
    assert_eq!(r.message.as_deref(), Some("too old"));

    let s = Server::start(proto(logs_response(3, "bad record")));
    let mut o = options(&s.url("/"));
    o.signal = Signal::Logs;
    let r = post(&client_of(&f, o), b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected), (200, 3));
    assert_eq!(r.message.as_deref(), Some("bad record"));

    // The other signal's field has another number: a logs answer read as
    // metrics finds no rejected points.
    let s = Server::start(proto(logs_response(3, "")));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!(r.status, 200);
}

#[test]
fn the_message_is_shortened_and_clean() {
    let _l = lock();
    let f = fx();
    let long = format!("a\u{0}b\u{7}\n{}\u{e9}", "x".repeat(300));
    let s = Server::start(proto(metrics_response(1, &long)));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    let m = r.message.unwrap();
    assert!(m.len() <= 256, "{}", m.len());
    assert!(m.starts_with("abxxx"), "{m}");
    assert!(!m.chars().any(char::is_control));
    // A cut inside a multi-byte character goes back to its start.
    let two = "\u{e9}".repeat(200);
    let s = Server::start(proto(metrics_response(1, &two)));
    let m = post(&client(&f, &s.url("/")), b"x", 5 * SECOND)
        .unwrap()
        .message
        .unwrap();
    assert_eq!(m.len(), 256);
    assert!(m.chars().all(|c| c == '\u{e9}'));
    // No message, no text.
    let s = Server::start(proto(metrics_response(2, "")));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!((r.rejected, r.message), (2, None));
}

#[test]
fn a_negative_count_is_none_and_a_failure_status_has_no_count() {
    let _l = lock();
    let f = fx();
    let s = Server::start(proto(metrics_response(-5, "")));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!(r.rejected, 0);
    let s = Server::start(ok_handler(
        503,
        vec![("Content-Type", "application/x-protobuf".to_owned())],
        metrics_response(9, "no"),
    ));
    let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected, r.message), (503, 0, None));
}

#[test]
fn an_undecodable_body_is_accepted() {
    let _l = lock();
    let f = fx();
    for (ctype, body) in [
        (
            "application/x-protobuf",
            b"\xff\xff\xff not protobuf".to_vec(),
        ),
        ("application/x-protobuf", vec![0x0a, 0x05, 1]),
        ("application/json", metrics_response(7, "json says")),
        ("text/plain", b"OK".to_vec()),
    ] {
        let s = Server::start(ok_handler(
            200,
            vec![("Content-Type", ctype.to_owned())],
            body,
        ));
        let r = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap();
        assert_eq!((r.status, r.rejected, r.message), (200, 0, None), "{ctype}");
    }
}

#[test]
fn empty_and_204_bodies_are_accepted_and_keep_the_connection() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|st, req| {
        let n = req.body.len();
        let r = if n == 1 {
            b"HTTP/1.1 204 No Content\r\n\r\n".to_vec()
        } else {
            reply(200, &[], b"")
        };
        st.write_all(&r).unwrap();
        Next::Keep
    }));
    let c = client(&f, &s.url("/"));
    let no_gzip = {
        let mut o = options(&s.url("/"));
        o.compression = Compression::None;
        client_of(&f, o)
    };
    assert_eq!(post(&no_gzip, b"x", 5 * SECOND).unwrap().status, 204);
    assert_eq!(post(&no_gzip, b"xy", 5 * SECOND).unwrap().status, 200);
    assert_eq!(post(&no_gzip, b"x", 5 * SECOND).unwrap().status, 204);
    drop(c);
    // `no_gzip` made the three requests on one connection.
    assert_eq!(s.accepts(), 1);
}

#[test]
fn chunked_responses_are_read() {
    let _l = lock();
    let f = fx();
    let body = metrics_response(4, "chunks");
    let (a, b) = body.split_at(3);
    let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/x-protobuf\r\n\r\n".to_vec();
    for part in [a, b] {
        wire.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        wire.extend_from_slice(part);
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"0\r\n\r\n");
    let wire = Arc::new(wire);
    let s = Server::start(Arc::new(move |st, _| {
        st.write_all(&wire).unwrap();
        Next::Keep
    }));
    let c = client(&f, &s.url("/"));
    for _ in 0..2 {
        let r = post(&c, b"x", 5 * SECOND).unwrap();
        assert_eq!((r.rejected, r.message.as_deref()), (4, Some("chunks")));
    }
    assert_eq!(s.accepts(), 1, "the chunked body ends the exchange");
}

#[test]
fn a_body_over_64_kib_is_not_searched_and_the_connection_is_closed() {
    let _l = lock();
    let f = fx();
    // A valid partial success, followed by padding that makes it long: the
    // count is in the part that is never read.
    let mut long = vec![0_u8; 70_000];
    let tail = metrics_response(9, "late");
    long.extend_from_slice(&tail);
    let handler: Handler = {
        let long = Arc::new(long);
        Arc::new(move |st, _| {
            st.write_all(&reply(
                200,
                &[("Content-Type", "application/x-protobuf")],
                &long,
            ))
            .unwrap();
            Next::Keep
        })
    };
    let s = Server::start(handler);
    let c = client(&f, &s.url("/"));
    let r = post(&c, b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected, r.message), (200, 0, None));
    let r = post(&c, b"x", 5 * SECOND).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(s.accepts(), 2, "each long body closes its connection");
}

#[test]
fn a_body_of_exactly_64_kib_is_read_and_the_connection_kept() {
    let _l = lock();
    let f = fx();
    let mut body = metrics_response(5, "edge");
    body.resize(64 * 1024, 0);
    // Zero bytes after a message are field 0 of wire type 0, which protobuf
    // refuses: the body does not decode and counts as accepted.
    let s = Server::start(proto(body));
    let c = client(&f, &s.url("/"));
    assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    assert_eq!(s.accepts(), 1);
}

// ---- failures ----

#[test]
fn a_refused_connection_is_a_connect_error() {
    let _l = lock();
    let f = fx();
    let a = refused();
    let c = client(&f, &format!("http://{a}/secret-path/v1/metrics"));
    let e = post(&c, b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Connect(_)), "{e:?}");
}

#[test]
fn a_silent_server_ends_with_the_timeout() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|_, _| {
        thread::sleep(Duration::from_secs(3));
        Next::Close
    }));
    let c = client(&f, &s.url("/"));
    let start = Instant::now();
    let e = post(&c, b"x", ms(300)).unwrap_err();
    let took = start.elapsed();
    assert!(matches!(e, PostError::Timeout(_)), "{e:?}");
    assert!(took >= ms(290) && took < ms(900), "{took:?}");
}

#[test]
fn a_zero_timeout_returns_without_a_connection() {
    let _l = lock();
    let f = fx();
    let s = Server::start(empty_ok());
    let c = client(&f, &s.url("/"));
    let e = post(&c, b"x", Duration::ZERO).unwrap_err();
    assert!(matches!(e, PostError::Timeout(_)), "{e:?}");
    assert_eq!(s.accepts(), 0);
}

#[test]
fn a_response_that_trickles_is_bounded_by_the_timeout() {
    let _l = lock();
    let f = fx();
    // The status line, one byte at a time.
    let s = Server::start(Arc::new(|st, _| {
        for b in b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n" {
            if st.write_all(&[*b]).is_err() {
                break;
            }
            thread::sleep(ms(40));
        }
        Next::Close
    }));
    let start = Instant::now();
    let e = post(&client(&f, &s.url("/")), b"x", ms(400)).unwrap_err();
    assert!(matches!(e, PostError::Timeout(_)), "{e:?}");
    assert!(start.elapsed() < ms(1000), "{:?}", start.elapsed());

    // The body, one byte at a time, after a status line that promises 1000.
    let s = Server::start(Arc::new(|st, _| {
        st.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n")
            .unwrap();
        for _ in 0..1000 {
            if st.write_all(&[1]).is_err() {
                break;
            }
            thread::sleep(ms(40));
        }
        Next::Close
    }));
    let c = client(&f, &s.url("/"));
    let start = Instant::now();
    // The status arrived, so the request counts as answered; the body is not
    // waited for beyond the timeout.
    let r = post(&c, b"x", ms(400)).unwrap();
    assert_eq!((r.status, r.rejected), (200, 0));
    assert!(start.elapsed() < ms(1000), "{:?}", start.elapsed());
}

#[test]
fn a_connection_dropped_before_the_status_line_is_a_connect_error() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|_, _| Next::Close));
    let e = post(&client(&f, &s.url("/")), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Connect(_)), "{e:?}");
    let (addr, h) = raw_server_with(b"HTTP/1.1 200", true);
    let e = post(&client(&f, &format!("http://{addr}/")), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Connect(_)), "{e:?}");
    h.join().unwrap();
}

#[test]
fn a_connection_dropped_after_the_status_line_is_an_answer() {
    let _l = lock();
    let f = fx();
    // The server promised 100 bytes, sent 10 and closed: the status counts,
    // the body does not decode, and the connection is not reused.
    let s = Server::start(Arc::new(|st, _| {
        st.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789")
            .unwrap();
        Next::Close
    }));
    let c = client(&f, &s.url("/"));
    let r = post(&c, b"x", 5 * SECOND).unwrap();
    assert_eq!((r.status, r.rejected, r.message), (200, 0, None));
    let r = post(&c, b"x", 5 * SECOND).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(s.accepts(), 2);
}

#[test]
fn garbage_is_a_protocol_error() {
    let _l = lock();
    let f = fx();
    let (addr, h) = raw_server(b"not http at all\r\n\r\n");
    let e = post(&client(&f, &format!("http://{addr}/")), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Protocol(_)), "{e:?}");
    h.join().unwrap();
    let (addr, h) = raw_server(b"HTTP/1.1 200 OK\r\nContent-Length: ten\r\n\r\n");
    let e = post(&client(&f, &format!("http://{addr}/")), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Protocol(_)), "{e:?}");
    h.join().unwrap();
}

#[test]
fn a_connection_that_failed_is_not_reused() {
    let _l = lock();
    let f = fx();
    let n = Arc::new(AtomicUsize::new(0));
    let s = Server::start({
        let n = n.clone();
        Arc::new(move |st, _| {
            if n.fetch_add(1, Ordering::SeqCst) == 0 {
                st.write_all(b"HTTP/1.1 200").unwrap();
                Next::Close
            } else {
                st.write_all(&reply(200, &[], b"")).unwrap();
                Next::Keep
            }
        })
    });
    let c = client(&f, &s.url("/"));
    assert!(post(&c, b"x", 5 * SECOND).is_err());
    assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    assert_eq!(s.accepts(), 2);
}

// ---- names ----

fn name_url(port: u16, scheme: &str) -> String {
    format!("{scheme}://collector.example:{port}/v1/metrics")
}

#[test]
fn lookup_failures_are_lookup_errors_and_timeouts_are_timeouts() {
    let _l = lock();
    for (err, want) in [
        (LookupError::NotFound, "lookup"),
        (LookupError::Failed("x".into()), "lookup"),
        (LookupError::Unavailable("no getent".into()), "unavailable"),
        (LookupError::Timeout, "timeout"),
        (LookupError::Shutdown, "shutdown"),
    ] {
        let (wait, cache) = fx_with(
            Failing::Error(err.clone()),
            Arc::new(TestWait::new().unwrap()),
        );
        let c = Client::new(options(&name_url(4318, "http")), wait, cache).unwrap();
        let e = post(&c, b"x", 5 * SECOND).unwrap_err();
        let got = match &e {
            PostError::Lookup(_) => "lookup",
            PostError::LookupUnavailable(_) => "unavailable",
            PostError::Timeout(_) => "timeout",
            PostError::Shutdown => "shutdown",
            other => panic!("{err:?}: {other:?}"),
        };
        assert_eq!(got, want, "{err:?}: {e:?}");
    }
}

#[test]
fn a_reload_keeps_the_cached_addresses() {
    let _l = lock();
    let f = fx();
    let s = Server::start(empty_ok());
    let url = name_url(s.addr.port(), "http");
    let c = client(&f, &url);
    assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    assert_eq!(f.lookups.calls.load(Ordering::SeqCst), 1);
    drop(c);
    // The new client takes the same cache and a new timeout.
    let mut o = options(&url);
    o.otlp_timeout = 2 * SECOND;
    let c = client_of(&f, o);
    assert_eq!(post(&c, b"x", 5 * SECOND).unwrap().status, 200);
    assert_eq!(f.lookups.calls.load(Ordering::SeqCst), 1);
    assert_eq!(s.accepts(), 2, "the new client has its own connection");
}

// ---- shutdown ----

#[test]
fn after_a_shutdown_ignore_still_sends_and_on_shutdown_does_not() {
    let _l = lock();
    let f = fx();
    let s = Server::start(empty_ok());
    let c = client(&f, &s.url("/"));
    f.wait.request_shutdown();
    let start = Instant::now();
    let r = c
        .post(
            &Headers::default(),
            &c.prepare(b"last"),
            2 * SECOND,
            Interrupt::Ignore,
        )
        .unwrap();
    assert_eq!(r.status, 200);
    assert!(start.elapsed() < 2 * SECOND);
    let n = s.reqs().len();
    let e = post(&c, b"x", 2 * SECOND).unwrap_err();
    assert_eq!(e, PostError::Shutdown);
    assert_eq!(s.reqs().len(), n, "nothing was sent");
}

#[test]
fn ignore_is_bounded_by_its_timeout() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|_, _| {
        thread::sleep(Duration::from_secs(3));
        Next::Close
    }));
    let c = client(&f, &s.url("/"));
    f.wait.request_shutdown();
    let start = Instant::now();
    let e = c
        .post(
            &Headers::default(),
            &c.prepare(b"x"),
            ms(300),
            Interrupt::Ignore,
        )
        .unwrap_err();
    assert!(matches!(e, PostError::Timeout(_)), "{e:?}");
    assert!(start.elapsed() < ms(900), "{:?}", start.elapsed());
}

/// Requests a shutdown in `after`, from a thread, and checks that `f`'s
/// result is `Shutdown` soon after.
fn shutdown_ends(f: &Fx, c: &Client, body: &[u8], after: Duration) {
    let wait = f.wait.clone();
    let t = thread::spawn(move || {
        thread::sleep(after);
        wait.request_shutdown();
    });
    let start = Instant::now();
    let e = c
        .post(
            &Headers::default(),
            &c.prepare(body),
            20 * SECOND,
            Interrupt::OnShutdown,
        )
        .unwrap_err();
    let took = start.elapsed();
    t.join().unwrap();
    assert_eq!(e, PostError::Shutdown, "{took:?}");
    assert!(took < after + ms(300), "{took:?}");
}

#[test]
fn a_shutdown_ends_a_wait_for_the_response() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|_, _| {
        thread::sleep(Duration::from_secs(5));
        Next::Close
    }));
    shutdown_ends(&f, &client(&f, &s.url("/")), b"x", ms(200));
}

#[test]
fn a_shutdown_ends_a_connect() {
    let _l = lock();
    let f = fx();
    // A listener whose accept queue is full does not answer a connect.
    let fd = rustix::net::socket(
        rustix::net::AddressFamily::INET,
        rustix::net::SocketType::STREAM,
        None,
    )
    .unwrap();
    rustix::net::bind(&fd, &SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
    rustix::net::listen(&fd, 0).unwrap();
    let l = TcpListener::from(fd);
    let a = l.local_addr().unwrap();
    let mut held = Vec::new();
    loop {
        match TcpStream::connect_timeout(&a, ms(200)) {
            Ok(s) => held.push(s),
            Err(e) if e.kind() == io::ErrorKind::TimedOut => break,
            Err(e) => panic!("{e}"),
        }
        assert!(held.len() < 16, "the accept queue does not fill");
    }
    shutdown_ends(&f, &client(&f, &format!("http://{a}/")), b"x", ms(200));
    drop(held);
}

#[test]
fn a_shutdown_ends_a_send() {
    let _l = lock();
    let f = fx();
    // The server never reads: the send blocks once the buffers are full.
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let a = l.local_addr().unwrap();
    let h = thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        thread::sleep(Duration::from_secs(3));
        drop(s);
    });
    let mut o = options(&format!("http://{a}/"));
    o.compression = Compression::None;
    let c = client_of(&f, o);
    shutdown_ends(&f, &c, &body_of(256 * 1024 * 1024), ms(300));
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_lookup() {
    let _l = lock();
    let wait = Arc::new(TestWait::new().unwrap());
    let (wait, cache) = fx_with(Failing::UntilShutdown(wait.clone()), wait);
    let f = Fx {
        wait,
        cache,
        lookups: Arc::new(Loopback::default()),
    };
    let c = client(&f, &name_url(4318, "http"));
    shutdown_ends(&f, &c, b"x", ms(200));
}

#[test]
fn the_mode_of_a_call_does_not_stay() {
    let _l = lock();
    let f = fx();
    let s = Server::start(Arc::new(|_, _| {
        thread::sleep(Duration::from_secs(5));
        Next::Close
    }));
    let c = client(&f, &s.url("/"));
    // An Ignore call that times out must leave the client in the mode that
    // ends a wait on shutdown.
    let e = c
        .post(
            &Headers::default(),
            &c.prepare(b"x"),
            ms(100),
            Interrupt::Ignore,
        )
        .unwrap_err();
    assert!(matches!(e, PostError::Timeout(_)), "{e:?}");
    shutdown_ends(&f, &c, b"x", ms(200));
}

// ---- TLS ----

struct Ca {
    params: CertificateParams,
    key: KeyPair,
    pem: String,
}

fn root(name: &str) -> Ca {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Ca {
        pem: cert.pem(),
        params,
        key,
    }
}

fn server_config(ca: &Ca, name: &str) -> Arc<ServerConfig> {
    let mut p = CertificateParams::new(vec![name.to_owned()]).unwrap();
    p.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let key = KeyPair::generate().unwrap();
    let issuer = Issuer::from_params(&ca.params, &ca.key);
    let cert = p.signed_by(&key, &issuer).unwrap();
    let chain: Vec<CertificateDer<'static>> = vec![cert.der().clone()];
    let key: PrivateKeyDer<'static> = PrivatePkcs8KeyDer::from(key.serialize_der()).into();
    Arc::new(
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap(),
    )
}

/// A TLS server that answers every request on its first connection with an
/// empty 200, until the client goes.
fn tls_server(cfg: Arc<ServerConfig>) -> (u16, JoinHandle<usize>) {
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = l.local_addr().unwrap().port();
    let h = thread::spawn(move || {
        let (stream, _) = l.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut conn = ServerConnection::new(cfg).unwrap();
        let mut stream = stream;
        while conn.is_handshaking() {
            if conn.complete_io(&mut stream).is_err() {
                return 0;
            }
        }
        let mut s = StreamOwned::new(conn, stream);
        let mut served = 0;
        let mut data = Vec::new();
        let mut buf = [0_u8; 8192];
        loop {
            match s.read(&mut buf) {
                Ok(n) if n > 0 => data.extend_from_slice(&buf[..n]),
                _ => return served,
            }
            // One request is the head plus a body of the length it says.
            if let Some(i) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&data[..i]).to_ascii_lowercase();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if data.len() >= i + 4 + len {
                    data.clear();
                    served += 1;
                    if s.write_all(&reply(200, &[], b"")).is_err() {
                        return served;
                    }
                }
            }
        }
    });
    (port, h)
}

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("client")
        .join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn https_posts_and_keeps_the_connection() {
    let _l = lock();
    let f = fx();
    let ca = root("ca");
    let dir = scratch("ok");
    let pem = dir.join("ca.pem");
    fs::write(&pem, &ca.pem).unwrap();
    let (port, h) = tls_server(server_config(&ca, "collector.example"));
    let mut o = options(&name_url(port, "https"));
    o.tls = TlsSettings {
        ca_file: Some(pem),
        min_version: TlsVersion::Tls12,
        ..TlsSettings::default()
    };
    let c = client_of(&f, o);
    for _ in 0..3 {
        assert_eq!(post(&c, b"hello", 5 * SECOND).unwrap().status, 200);
    }
    drop(c);
    assert_eq!(h.join().unwrap(), 3);
}

#[test]
fn an_untrusted_certificate_is_a_tls_error() {
    let _l = lock();
    let f = fx();
    let ca = root("ca");
    let theirs = root("theirs");
    let dir = scratch("untrusted");
    let pem = dir.join("ca.pem");
    fs::write(&pem, &ca.pem).unwrap();
    let (port, h) = tls_server(server_config(&theirs, "collector.example"));
    let mut o = options(&name_url(port, "https"));
    o.tls.ca_file = Some(pem);
    let e = post(&client_of(&f, o), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Tls(_)), "{e:?}");
    assert!(e.to_string().contains("UnknownIssuer"), "{e}");
    h.join().unwrap();
}

#[test]
fn a_server_that_does_not_speak_tls_is_a_tls_error() {
    let _l = lock();
    let f = fx();
    let ca = root("ca");
    let dir = scratch("plain");
    let pem = dir.join("ca.pem");
    fs::write(&pem, &ca.pem).unwrap();
    let (addr, h) = raw_server(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
    let mut o = options(&format!("https://collector.example:{}/", addr.port()));
    o.tls.ca_file = Some(pem);
    let e = post(&client_of(&f, o), b"x", 5 * SECOND).unwrap_err();
    assert!(matches!(e, PostError::Tls(_)), "{e:?}");
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_handshake() {
    let _l = lock();
    let f = fx();
    let ca = root("ca");
    let dir = scratch("handshake");
    let pem = dir.join("ca.pem");
    fs::write(&pem, &ca.pem).unwrap();
    // Accepts and says nothing.
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = l.local_addr().unwrap().port();
    let h = thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        thread::sleep(Duration::from_secs(2));
        drop(s);
    });
    let mut o = options(&name_url(port, "https"));
    o.tls.ca_file = Some(pem);
    shutdown_ends(&f, &client_of(&f, o), b"x", ms(200));
    h.join().unwrap();
}

// ---- secrets ----

#[test]
fn nothing_secret_is_in_debug_or_errors() {
    let _l = lock();
    let f = fx();
    let a = refused();
    let url = format!("http://{a}/token-in-path-ZZZ/v1/metrics");
    let o = options(&url);
    let c = client_of(&f, o.clone());
    let h = Headers::parse("Authorization=Bearer s3cr3t-VALUE").unwrap();
    let e = c
        .post(&h, &c.prepare(b"x"), 5 * SECOND, Interrupt::OnShutdown)
        .unwrap_err();
    let shown = [
        format!("{o:?}"),
        format!("{c:?}"),
        format!("{e:?}"),
        e.to_string(),
        format!("{h:?}"),
    ];
    for text in &shown {
        for secret in ["ZZZ", "s3cr3t", "VALUE", "token-in-path"] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }
    // The same for errors that carry the text of another layer.
    let (wait, cache) = fx_with(
        Failing::Error(LookupError::Failed("exit status 2".into())),
        Arc::new(TestWait::new().unwrap()),
    );
    let c = Client::new(
        options("http://host-ZZZ.example:4318/token-in-path-ZZZ/v1/metrics"),
        wait,
        cache,
    )
    .unwrap();
    let e = post(&c, b"x", SECOND).unwrap_err();
    for text in [format!("{e:?}"), e.to_string()] {
        assert!(!text.contains("token-in-path"), "{text}");
    }
}

// ---- one compression per request ----

#[test]
fn a_prepared_body_is_compressed_once_and_sent_as_it_is_each_time() {
    let _l = lock();
    let s = Server::start(empty_ok());
    let f = fx();
    let body = body_of(50_000);
    let c = client(&f, &s.url("/"));
    let p = c.prepare(&body);
    assert_eq!(p.encoding(), Encoding::Gzip);
    assert!(p.as_bytes().len() < body.len() / 10);
    for _ in 0..3 {
        c.post(&Headers::default(), &p, 5 * SECOND, Interrupt::OnShutdown)
            .unwrap();
    }
    let reqs = s.reqs();
    assert_eq!(reqs.len(), 3);
    for r in &reqs {
        assert_eq!(r.header("content-encoding"), Some("gzip"));
        assert_eq!(r.body, p.as_bytes(), "the bytes of the first compression");
        assert_eq!(r.plain(), body);
    }
}

#[test]
fn a_body_without_compression_is_prepared_as_it_is() {
    let f = fx();
    let mut o = options("http://127.0.0.1:1/");
    o.compression = Compression::None;
    let c = client_of(&f, o);
    let p = c.prepare(b"abc");
    assert_eq!(p.encoding(), Encoding::Identity);
    assert_eq!(p.as_bytes(), b"abc");
}
