//! The OTLP HTTP client (design sections 4.6, 9.1, 9.3 and 9.4).
//!
//! [`Client::prepare`] encodes a body once, and [`Client::post`] sends the
//! result and returns what the server answered, as often as the retry code
//! needs, without compressing it again.
//! It is a ureq agent on the connectors of this crate: [`SocketConnector`]
//! for the socket, [`TlsConnector`] over it for `https`, and the
//! [`AddressCache`] as the resolver. Nothing in it starts a thread (S2), and
//! every wait ends on a shutdown (S3) unless the caller asks
//! [`Interrupt::Ignore`] for the last send of the logs exporter.
//!
//! # Configuration of the agent
//!
//! - No proxy: the agent does not read `HTTP_PROXY`, `ALL_PROXY` and the
//!   like, which ureq reads by default.
//! - No redirect is followed, and a 3xx status is a response, not an error.
//! - A 4xx or 5xx status is a response too: the caller decides (section 9.3).
//! - `User-Agent: pg_argus/<version>` with the version of the options, no
//!   `Accept-Encoding`, and the response header is limited to 16 KiB.
//! - One idle connection is kept, for the endpoint, for [`MAX_IDLE_AGE`]
//!   (ureq's default of 15 s is shorter than an export interval, which would
//!   open a connection for every export); whether a kept connection is still
//!   usable is decided by the connectors, which see a close by the peer,
//!   and by the peer. One request is in flight per process (section 9.1).
//!   The request has a `Content-Length`, never `Expect: 100-continue`, and
//!   the connection is kept alive.
//! - The time limit is set on each request from the `timeout` argument and
//!   covers the lookup, the connection, the handshake, the send and the
//!   whole response, including its body.
//!
//! # Body
//!
//! With [`Compression::Gzip`] the body is compressed with flate2 (the pure
//! Rust backend) at level 1: the exporter has one thread and a deadline,
//! and the OTLP data compresses well at any level. A body that does not
//! shrink is sent as gzip all the same, which costs 18 bytes and five bytes
//! per 16 KiB block; so the output never exceeds the input by more than 0.1%
//! plus 64 bytes. [`Client::prepare`] does it once per request, outside the
//! `timeout` of an attempt: the caller counts its time against the deadline.
//! Should the encoder fail, which a write to memory does not, the request is
//! sent plain, and its [`Prepared`] says so.
//!
//! # Response
//!
//! The status, the text of `Retry-After` (the retry code parses
//! it) and, for a 2xx status, the count of rejected items of
//! `partial_success` are returned. At most 64 KiB of the body are read. A
//! longer body is not searched, and the connection is closed, as is one
//! whose body ends early or cannot be read: once the status line is in, the
//! server has answered, and the request is not repeated because its body was
//! lost (a body that cannot be decoded counts as accepted, section 9.3).
//! This holds for a shutdown that arrives while the body is read too. The
//! body is decoded only when its `Content-Type` is missing or
//! `application/x-protobuf`.
//!
//! A server may answer before it has read the whole body, for example with a
//! 413 or a 401, and close the connection or read no further. The answer is
//! read and returned like any other, the rest of the body is not sent, and the
//! connection is not reused (see [`socket`](super::socket)). A 2xx status that
//! comes this way is a `Protocol` error, and the request is repeated: a server
//! that does not have the whole request does not have the data.
//!
//! # Errors
//!
//! [`PostError`] says what the caller does about a failure. After any
//! `PostError` the connection is not reused: ureq returns a connection to
//! its pool only after a complete exchange.
//!
//! | ureq error | [`PostError`] |
//! |---|---|
//! | a shutdown, in the lookup, connect, handshake, send or receive | `Shutdown` |
//! | `Timeout` of any phase, or an I/O error of kind `TimedOut` | `Timeout` |
//! | a rustls failure, `Tls`, `TlsRequired`, an invalid server name | `Tls` |
//! | `HostNotFound`, a lookup that failed | `Lookup` |
//! | a lookup that cannot run here (no `getent`, postmaster PID 1) | `LookupUnavailable` |
//! | `Io` (refused, unreachable, reset, closed unanswered), `ConnectionFailed`, other | `Connect` |
//! | `Protocol`, `Http`, `LargeResponseHeader`, `BadUri`, and the rest | `Protocol` |
//! | a 2xx status before the whole request was sent | `Protocol` |
//!
//! The text of a cause never holds the URL, its path or a header value, and
//! has no control character.

use std::borrow::Cow;
use std::fmt;
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::time::Duration;

use flate2::Compression as Level;
use flate2::write::GzEncoder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceResponse;
use prost::Message;
use ureq::config::{AutoHeaderValue, Config};
use ureq::http::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use ureq::unversioned::transport::Connector;
use ureq::{Agent, Body, Error, Timeout};

use super::endpoint::{Endpoint, Headers, Signal};
use super::lookup::{AddressCache, LookupError, SharedCache};
use super::socket::{CutShort, InterruptMode, SocketConnector, is_interrupted, is_interrupted_io};
use super::tls::{TlsConnector, TlsError, TlsSettings, tls_error};
use super::wait::{Interrupt, Wait};

/// The most bytes of a response body that are read (section 9.1).
const MAX_BODY: usize = 64 * 1024;
/// The longest `error_message` that is kept.
const MAX_MESSAGE: usize = 256;
/// The longest `Retry-After` text that is kept; a date is 29 bytes.
const MAX_RETRY_AFTER: usize = 128;
/// How long an idle connection is kept (ureq's default is 15 s). Metrics go
/// out every export interval, which is longer than that, so the connection
/// would be new for every export. Ten minutes covers the intervals that make
/// sense; a peer that closes sooner is noticed when the connection is taken
/// from the pool, and a new one is made.
pub const MAX_IDLE_AGE: Duration = Duration::from_secs(600);
/// The longest cause of a [`PostError`], in characters.
const MAX_CAUSE: usize = 200;
/// The most bytes of response header ureq accepts.
const MAX_RESPONSE_HEADER: usize = 16 * 1024;

/// How the request body is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// `Content-Encoding: gzip`, level 1.
    Gzip,
    /// The protobuf bytes as they are.
    None,
}

/// How a [`Prepared`] body is encoded, as the `Content-Encoding` says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// `Content-Encoding: gzip`.
    Gzip,
    /// No `Content-Encoding`.
    Identity,
}

/// A request body as it goes on the wire, made once by [`Client::prepare`]
/// and sent as often as needed by [`Client::post`].
///
/// `Debug` prints the length of the body, which can hold query results and
/// server log text.
#[derive(Clone, PartialEq, Eq)]
pub struct Prepared<'a> {
    bytes: Cow<'a, [u8]>,
    encoding: Encoding,
}

impl fmt::Debug for Prepared<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Prepared")
            .field("bytes", &self.bytes.len())
            .field("encoding", &self.encoding)
            .finish()
    }
}

impl<'a> Prepared<'a> {
    /// `bytes` as they are, with no encoding. Useful to an implementation of
    /// a poster that does not compress.
    #[must_use]
    pub const fn identity(bytes: &'a [u8]) -> Self {
        Self {
            bytes: Cow::Borrowed(bytes),
            encoding: Encoding::Identity,
        }
    }
}

impl Prepared<'_> {
    /// The bytes that are sent.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// How they are encoded.
    #[must_use]
    pub const fn encoding(&self) -> Encoding {
        self.encoding
    }
}

/// What a [`Client`] needs to know about its endpoint.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Where requests go.
    pub endpoint: Endpoint,
    /// What the endpoint receives, which decides how a response is read.
    pub signal: Signal,
    /// How the body is encoded.
    pub compression: Compression,
    /// The TLS settings; used for an `https` endpoint only.
    pub tls: TlsSettings,
    /// `pg_argus.otlp_timeout`, which the address cache needs for its
    /// shortened lookup of section 9.1.
    pub otlp_timeout: Duration,
    /// The version in the `User-Agent`: that of the library that makes the
    /// client, not of this crate.
    pub version: &'static str,
}

/// Why a [`Client`] cannot be made.
#[derive(Debug)]
#[non_exhaustive]
pub enum ClientError {
    /// The TLS settings cannot be used.
    Tls(TlsError),
    /// The version has a character that a header value cannot hold.
    Version,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls(e) => write!(f, "cannot set up TLS: {e}"),
            Self::Version => f.write_str("version is not valid in a User-Agent header"),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tls(e) => Some(e),
            Self::Version => None,
        }
    }
}

/// The cause of a [`PostError`], written for a log line: one line, no
/// control character, at most 200 characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cause(String);

impl Cause {
    pub(crate) fn new(text: impl fmt::Display) -> Self {
        Self(
            text.to_string()
                .chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .take(MAX_CAUSE)
                .collect(),
        )
    }

    /// The text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why no response came back (section 9.3).
///
/// [`retry`](super::retry) decides what to do about it: `Shutdown` ends the
/// request, `Tls` blocks the logs export and is retried for metrics, and every
/// other kind is retried with a backoff, like a connection error.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PostError {
    /// The connection could not be made, or broke before the status line.
    Connect(Cause),
    /// The time of the request ran out.
    Timeout(Cause),
    /// The TLS handshake or the certificate failed.
    Tls(Cause),
    /// A shutdown ended the request, or was pending and none was sent.
    Shutdown,
    /// The host name has no address.
    Lookup(Cause),
    /// No lookup can run on this host: there is no `getent`, or the
    /// postmaster is PID 1 (section 9.1). It is a condition of the
    /// configuration, and the exporter treats it as a connection error all
    /// the same, but its log line names the cause.
    LookupUnavailable(Cause),
    /// The request cannot be made, the response is not HTTP/1.1, or a 2xx
    /// status came before the whole request was sent.
    Protocol(Cause),
}

impl fmt::Display for PostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(c) => write!(f, "connection to the endpoint failed: {c}"),
            Self::Timeout(c) => write!(f, "request timed out while {c}"),
            Self::Tls(c) => write!(f, "TLS failure: {c}"),
            Self::Shutdown => f.write_str("request interrupted by a shutdown"),
            Self::Lookup(c) => write!(f, "host name lookup failed: {c}"),
            Self::LookupUnavailable(c) => write!(f, "host name lookup unavailable: {c}"),
            Self::Protocol(c) => write!(f, "invalid HTTP exchange: {c}"),
        }
    }
}

impl std::error::Error for PostError {}

/// What the server answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// The status code.
    pub status: u16,
    /// The text of the `Retry-After` header, up to 128 characters.
    pub retry_after: Option<String>,
    /// Items that `partial_success` says the server rejected, for a 2xx
    /// status whose body decodes; else 0.
    pub rejected: u64,
    /// The `error_message` of `partial_success`, without control characters
    /// and cut to 256 bytes.
    pub message: Option<String>,
}

/// The client of one endpoint.
///
/// It is cheap to rebuild after a reload, and a new client given the same
/// [`AddressCache`] keeps its addresses.
pub struct Client {
    agent: Agent,
    endpoint: Endpoint,
    signal: Signal,
    compression: Compression,
    mode: InterruptMode,
    cut_short: CutShort,
    wait: Arc<dyn Wait>,
    cache: Arc<AddressCache>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("endpoint", &self.endpoint)
            .field("signal", &self.signal)
            .field("compression", &self.compression)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client that waits through `wait` and resolves through `cache`. It
    /// sets `options.otlp_timeout` on the cache.
    ///
    /// The TLS connector is built for an `https` endpoint only, so that
    /// settings that are wrong or roots that are missing do not stop an
    /// `http` one.
    ///
    /// # Errors
    ///
    /// [`ClientError::Tls`] when the TLS settings cannot be used, and
    /// [`ClientError::Version`] for a version that no header can hold.
    pub fn new(
        options: ClientOptions,
        wait: Arc<dyn Wait>,
        cache: Arc<AddressCache>,
    ) -> Result<Self, ClientError> {
        let user_agent = format!("pg_argus/{}", options.version);
        // ureq would panic on it when it makes a request.
        if HeaderValue::from_str(&user_agent).is_err() {
            return Err(ClientError::Version);
        }
        cache.set_otlp_timeout(options.otlp_timeout);
        let sock = SocketConnector::new(Arc::new(wait.clone()));
        let mode = sock.interrupt_mode();
        let cut_short = sock.cut_short();
        let config = Config::builder()
            .http_status_as_error(false)
            .proxy(None)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .user_agent(user_agent)
            .accept_encoding(AutoHeaderValue::None)
            .max_idle_connections(1)
            .max_idle_connections_per_host(1)
            .max_idle_age(MAX_IDLE_AGE)
            .max_response_header_size(MAX_RESPONSE_HEADER)
            .build();
        let resolver = SharedCache::new(cache.clone());
        let agent = if options.endpoint.is_plaintext() {
            Agent::with_parts(config, sock, resolver)
        } else {
            let tls = TlsConnector::new(&options.tls).map_err(ClientError::Tls)?;
            Agent::with_parts(config, sock.chain(tls), resolver)
        };
        Ok(Self {
            agent,
            endpoint: options.endpoint,
            signal: options.signal,
            compression: options.compression,
            mode,
            cut_short,
            wait,
            cache,
        })
    }

    /// Encodes `body` for [`post`](Self::post), once: the compression the
    /// client was made with, or none.
    #[must_use]
    pub fn prepare<'a>(&self, body: &'a [u8]) -> Prepared<'a> {
        match self.compression {
            Compression::Gzip => match gzip(body) {
                Ok(bytes) => Prepared {
                    bytes: Cow::Owned(bytes),
                    encoding: Encoding::Gzip,
                },
                Err(_) => Prepared {
                    bytes: Cow::Borrowed(body),
                    encoding: Encoding::Identity,
                },
            },
            Compression::None => Prepared {
                bytes: Cow::Borrowed(body),
                encoding: Encoding::Identity,
            },
        }
    }

    /// Sends `body` with `headers` and gives the response.
    ///
    /// `timeout` is the smaller of `pg_argus.otlp_timeout` and the time left
    /// to the export deadline: the caller works that out, and a zero
    /// `timeout` returns [`PostError::Timeout`] without a connection. With
    /// [`Interrupt::OnShutdown`] a shutdown that is pending returns
    /// [`PostError::Shutdown`] before anything is sent, and one that
    /// arrives ends the request at once. With [`Interrupt::Ignore`] the
    /// request runs to its end or its `timeout`.
    ///
    /// # Errors
    ///
    /// [`PostError`]; see the module documentation for the mapping.
    pub fn post(
        &self,
        headers: &Headers,
        body: &Prepared<'_>,
        timeout: Duration,
        mode: Interrupt,
    ) -> Result<Response, PostError> {
        // Set before anything can wait and put back on every path out.
        let _reset = ModeGuard::set(&self.mode, mode);
        if timeout.is_zero() {
            return Err(PostError::Timeout(Cause::new("no time was left")));
        }
        if mode == Interrupt::OnShutdown && self.wait.shutdown_requested() {
            return Err(PostError::Shutdown);
        }
        self.cut_short.clear();
        let response = self
            .exchange(headers, body, timeout)
            .map_err(|e| classify(e, self.cache.last_error()))?;
        if (200..=299).contains(&response.status) && self.cut_short.get() {
            return Err(PostError::Protocol(Cause::new(
                "the endpoint accepted the request before it was sent",
            )));
        }
        Ok(response)
    }

    fn exchange(
        &self,
        headers: &Headers,
        body: &Prepared<'_>,
        left: Duration,
    ) -> Result<Response, Error> {
        let mut request = self
            .agent
            .post(self.endpoint.as_uri().clone())
            .config()
            .timeout_global(Some(left))
            .build()
            .header("Content-Type", "application/x-protobuf");
        if body.encoding == Encoding::Gzip {
            request = request.header("Content-Encoding", "gzip");
        }
        for (name, value) in headers.iter() {
            request = request.header(name, value);
        }
        let (parts, mut reply) = request.send(body.as_bytes())?.into_parts();
        let status = parts.status.as_u16();
        let retry_after = parts
            .headers
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(|v| v.chars().take(MAX_RETRY_AFTER).collect());
        let protobuf = parts
            .headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_none_or(|v| {
                v.split(';')
                    .next()
                    .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/x-protobuf"))
            });
        let (rejected, message) = match read_body(&mut reply) {
            Some(bytes) if parts.status.is_success() && protobuf => {
                decode(self.signal, &bytes).unwrap_or((0, None))
            }
            _ => (0, None),
        };
        Ok(Response {
            status,
            retry_after,
            rejected,
            message,
        })
    }
}

/// Puts the interrupt mode back to its default when a call ends.
struct ModeGuard<'a>(&'a InterruptMode);

impl<'a> ModeGuard<'a> {
    fn set(cell: &'a InterruptMode, mode: Interrupt) -> Self {
        cell.set(mode);
        Self(cell)
    }
}

impl Drop for ModeGuard<'_> {
    fn drop(&mut self) {
        self.0.set(Interrupt::OnShutdown);
    }
}

fn gzip(body: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(
        Vec::with_capacity((body.len() / 4).saturating_add(64)),
        Level::fast(),
    );
    encoder.write_all(body)?;
    encoder.finish()
}

/// The body, when it is complete and at most [`MAX_BODY`] bytes. In every
/// other case it is dropped unread, which closes the connection.
fn read_body(body: &mut Body) -> Option<Vec<u8>> {
    let mut reader = body.as_reader();
    let mut out = Vec::new();
    let mut buf = [0_u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Some(out),
            Ok(n) => {
                out.extend_from_slice(buf.get(..n)?);
                if out.len() > MAX_BODY {
                    return None;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted && !is_interrupted_io(&e) => {}
            Err(_) => return None,
        }
    }
}

/// The count and the message of `partial_success`; `None` when the body
/// does not decode.
fn decode(signal: Signal, bytes: &[u8]) -> Option<(u64, Option<String>)> {
    let (rejected, message) = match signal {
        Signal::Metrics => {
            let p = ExportMetricsServiceResponse::decode(bytes)
                .ok()?
                .partial_success?;
            (p.rejected_data_points, p.error_message)
        }
        Signal::Logs => {
            let p = ExportLogsServiceResponse::decode(bytes)
                .ok()?
                .partial_success?;
            (p.rejected_log_records, p.error_message)
        }
    };
    Some((u64::try_from(rejected).unwrap_or(0), shorten(&message)))
}

/// Without control characters, at most [`MAX_MESSAGE`] bytes, cut between
/// characters; `None` when nothing is left.
fn shorten(message: &str) -> Option<String> {
    let mut out = String::new();
    for c in message.chars().filter(|c| !c.is_control()) {
        if out.len().saturating_add(c.len_utf8()) > MAX_MESSAGE {
            break;
        }
        out.push(c);
    }
    let out = out.trim().to_owned();
    (!out.is_empty()).then_some(out)
}

/// The [`PostError`] of a lookup that failed.
fn lookup_error(error: &LookupError) -> PostError {
    match error {
        LookupError::Unavailable(why) => PostError::LookupUnavailable(Cause::new(why)),
        LookupError::Shutdown => PostError::Shutdown,
        LookupError::Timeout => PostError::Timeout(Cause::new(phase(Timeout::Resolve))),
        other => PostError::Lookup(Cause::new(other)),
    }
}

fn phase(timeout: Timeout) -> &'static str {
    match timeout {
        Timeout::Resolve => "waiting for the host name lookup",
        Timeout::Connect => "connecting",
        Timeout::SendRequest => "sending the request",
        Timeout::SendBody => "sending the body",
        Timeout::RecvResponse => "waiting for the response",
        Timeout::RecvBody => "receiving the response body",
        Timeout::Global | Timeout::PerCall => "exchanging data",
        Timeout::PerRead => "reading",
        Timeout::PerWrite => "writing",
        _ => "exchanging data",
    }
}

/// The [`PostError`] of a ureq error; `last_lookup` is what the address
/// cache last failed with, which tells apart the failures of a lookup that
/// ureq reports alike.
fn classify(error: Error, last_lookup: Option<LookupError>) -> PostError {
    if is_interrupted(&error) {
        return PostError::Shutdown;
    }
    if let Some(tls) = tls_error(&error) {
        return PostError::Tls(Cause::new(tls));
    }
    match error {
        Error::Timeout(t) => match last_lookup {
            Some(e @ LookupError::Timeout) => lookup_error(&e),
            _ => PostError::Timeout(Cause::new(phase(t))),
        },
        Error::HostNotFound => match last_lookup {
            Some(e) => lookup_error(&e),
            None => PostError::Lookup(Cause::new("host name not found")),
        },
        Error::Io(e) => match e.kind() {
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => {
                PostError::Timeout(Cause::new("waiting for the network"))
            }
            _ => PostError::Connect(Cause::new(e)),
        },
        Error::ConnectionFailed => PostError::Connect(Cause::new("no connection could be made")),
        Error::Tls(why) => PostError::Tls(Cause::new(why)),
        Error::TlsRequired => PostError::Tls(Cause::new("the connection has no TLS")),
        Error::Other(e) => match e.downcast_ref::<LookupError>() {
            Some(l) => lookup_error(l),
            None => PostError::Connect(Cause::new(e)),
        },
        Error::Protocol(e) => PostError::Protocol(Cause::new(e)),
        Error::LargeResponseHeader(..) => {
            PostError::Protocol(Cause::new("the response header is too large"))
        }
        // These carry the URL or a header, so only their kind is said.
        Error::Http(_) => PostError::Protocol(Cause::new("a header is not valid")),
        Error::BadUri(_) => PostError::Protocol(Cause::new("the URL cannot be used")),
        Error::ConnectProxyFailed(_) | Error::InvalidProxyUrl => {
            PostError::Protocol(Cause::new("a proxy is configured"))
        }
        Error::StatusCode(_)
        | Error::RedirectFailed
        | Error::TooManyRedirects
        | Error::BodyExceedsLimit(_)
        | Error::RequireHttpsOnly(_) => {
            PostError::Protocol(Cause::new("the exchange does not follow the configuration"))
        }
        _ => PostError::Protocol(Cause::new("the request failed")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::Mono;
    use crate::http::socket::Interrupted;

    fn io_kind(kind: io::ErrorKind) -> Error {
        Error::Io(io::Error::from(kind))
    }

    #[test]
    fn every_error_kind_has_a_class() {
        let interrupted = || Error::Io(io::Error::other(Interrupted));
        let lookup_shutdown = || Error::Other(Box::new(LookupError::Shutdown));
        let tls = || {
            Error::Other(Box::new(rustls::Error::AlertReceived(
                rustls::AlertDescription::BadCertificate,
            )))
        };
        let tls_io = || {
            Error::Io(io::Error::other(rustls::Error::AlertReceived(
                rustls::AlertDescription::HandshakeFailure,
            )))
        };
        type Case = (
            &'static str,
            Error,
            Option<LookupError>,
            fn(&PostError) -> bool,
        );
        let cases: Vec<Case> = vec![
            ("shutdown io", interrupted(), None, |e| {
                *e == PostError::Shutdown
            }),
            ("shutdown lookup", lookup_shutdown(), None, |e| {
                *e == PostError::Shutdown
            }),
            (
                "lookup shutdown remembered",
                Error::HostNotFound,
                Some(LookupError::Shutdown),
                |e| *e == PostError::Shutdown,
            ),
            ("tls other", tls(), None, |e| matches!(e, PostError::Tls(_))),
            ("tls io", tls_io(), None, |e| matches!(e, PostError::Tls(_))),
            ("tls str", Error::Tls("x"), None, |e| {
                matches!(e, PostError::Tls(_))
            }),
            ("tls required", Error::TlsRequired, None, |e| {
                matches!(e, PostError::Tls(_))
            }),
            (
                "server name",
                Error::Other(Box::new(TlsError::ServerName("a b".into()))),
                None,
                |e| matches!(e, PostError::Tls(_)),
            ),
            (
                "timeout",
                Error::Timeout(Timeout::RecvResponse),
                None,
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "timeout global",
                Error::Timeout(Timeout::Global),
                None,
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "io timed out",
                io_kind(io::ErrorKind::TimedOut),
                None,
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "io would block",
                io_kind(io::ErrorKind::WouldBlock),
                None,
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "lookup timeout from a resolver",
                Error::Other(Box::new(LookupError::Timeout)),
                None,
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "lookup timeout remembered",
                Error::HostNotFound,
                Some(LookupError::Timeout),
                |e| matches!(e, PostError::Timeout(_)),
            ),
            (
                "lookup timeout under the limit of the request",
                Error::Timeout(Timeout::Global),
                Some(LookupError::Timeout),
                |e| matches!(e, PostError::Timeout(c) if c.as_str().contains("name lookup")),
            ),
            ("host not found", Error::HostNotFound, None, |e| {
                matches!(e, PostError::Lookup(_))
            }),
            (
                "lookup failed",
                Error::HostNotFound,
                Some(LookupError::Failed("x".into())),
                |e| matches!(e, PostError::Lookup(_)),
            ),
            (
                "lookup unavailable",
                Error::HostNotFound,
                Some(LookupError::Unavailable("x".into())),
                |e| matches!(e, PostError::LookupUnavailable(_)),
            ),
            (
                "lookup unavailable other",
                Error::Other(Box::new(LookupError::Unavailable("x".into()))),
                None,
                |e| matches!(e, PostError::LookupUnavailable(_)),
            ),
            (
                "lookup other",
                Error::Other(Box::new(LookupError::NotFound)),
                None,
                |e| matches!(e, PostError::Lookup(_)),
            ),
            (
                "refused",
                io_kind(io::ErrorKind::ConnectionRefused),
                None,
                |e| matches!(e, PostError::Connect(_)),
            ),
            (
                "reset",
                io_kind(io::ErrorKind::ConnectionReset),
                None,
                |e| matches!(e, PostError::Connect(_)),
            ),
            ("eof", io_kind(io::ErrorKind::UnexpectedEof), None, |e| {
                matches!(e, PostError::Connect(_))
            }),
            (
                "broken pipe",
                io_kind(io::ErrorKind::BrokenPipe),
                None,
                |e| matches!(e, PostError::Connect(_)),
            ),
            ("connection failed", Error::ConnectionFailed, None, |e| {
                matches!(e, PostError::Connect(_))
            }),
            (
                "other",
                Error::Other(Box::new(io::Error::other("x"))),
                None,
                |e| matches!(e, PostError::Connect(_)),
            ),
            (
                "large header",
                Error::LargeResponseHeader(2, 1),
                None,
                |e| matches!(e, PostError::Protocol(_)),
            ),
            (
                "http",
                Error::Http(
                    ureq::http::header::HeaderName::from_bytes(b"a b")
                        .unwrap_err()
                        .into(),
                ),
                None,
                |e| matches!(e, PostError::Protocol(_)),
            ),
            ("bad uri", Error::BadUri("x".into()), None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            ("status", Error::StatusCode(500), None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            ("redirect", Error::RedirectFailed, None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            ("redirects", Error::TooManyRedirects, None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            ("body limit", Error::BodyExceedsLimit(1), None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            (
                "https only",
                Error::RequireHttpsOnly("x".into()),
                None,
                |e| matches!(e, PostError::Protocol(_)),
            ),
            ("proxy", Error::InvalidProxyUrl, None, |e| {
                matches!(e, PostError::Protocol(_))
            }),
            (
                "proxy connect",
                Error::ConnectProxyFailed("x".into()),
                None,
                |e| matches!(e, PostError::Protocol(_)),
            ),
        ];
        for (name, error, lookup, check) in cases {
            let got = classify(error, lookup);
            assert!(check(&got), "{name}: {got:?}");
        }
    }

    #[test]
    fn the_text_of_a_cause_is_one_clean_line() {
        let c = Cause::new(format!("a\nb\u{0}c{}", "x".repeat(500)));
        assert!(!c.as_str().chars().any(char::is_control));
        assert_eq!(c.as_str().chars().count(), MAX_CAUSE);
        assert!(c.as_str().starts_with("a b c"));
    }

    #[test]
    fn an_error_that_holds_a_url_or_a_header_does_not_show_it() {
        for e in [
            Error::BadUri("http://h/secret-path".into()),
            Error::RequireHttpsOnly("http://h/secret-path".into()),
            Error::ConnectProxyFailed("secret-path".into()),
        ] {
            let p = classify(e, None);
            assert!(!format!("{p:?} {p}").contains("secret"), "{p:?}");
        }
    }

    #[derive(Debug)]
    struct NoWait;
    impl Wait for NoWait {
        fn wait(
            &self,
            _: Option<std::os::fd::BorrowedFd<'_>>,
            _: super::super::wait::Interest,
            _: Duration,
            _: Interrupt,
        ) -> io::Result<super::super::wait::Woken> {
            Ok(super::super::wait::Woken::TimedOut)
        }
        fn shutdown_requested(&self) -> bool {
            true
        }
    }
    #[derive(Debug)]
    struct NoLookup;
    impl super::super::lookup::Lookup for NoLookup {
        fn lookup(
            &self,
            _: &super::super::lookup::HostName,
            _: Duration,
        ) -> Result<Vec<std::net::IpAddr>, LookupError> {
            Err(LookupError::NotFound)
        }
    }
    #[derive(Debug)]
    struct FixedClock;
    impl crate::clock::Clock for FixedClock {
        fn now(&self) -> Mono {
            Mono::from_nanos(1)
        }
    }

    #[test]
    fn the_mode_goes_back_when_a_call_ends_before_it_starts() {
        let wait: Arc<dyn Wait> = Arc::new(NoWait);
        let cache = Arc::new(AddressCache::new(
            NoLookup,
            FixedClock,
            NoWait,
            Duration::from_secs(1),
        ));
        let options = ClientOptions {
            endpoint: Endpoint::full("http://127.0.0.1:1/").unwrap(),
            signal: Signal::Metrics,
            compression: Compression::None,
            tls: TlsSettings::default(),
            otlp_timeout: Duration::from_secs(1),
            version: "0",
        };
        let client = Client::new(options, wait, cache).unwrap();
        let none = Headers::default();
        for (timeout, mode) in [
            (Duration::ZERO, Interrupt::Ignore),
            (Duration::from_secs(1), Interrupt::OnShutdown),
        ] {
            let _ = client.post(&none, &client.prepare(b""), timeout, mode);
            assert_eq!(client.mode.get(), Interrupt::OnShutdown);
        }
        // A pending shutdown does not stop an Ignore call from trying.
        let e = client
            .post(
                &none,
                &client.prepare(b""),
                Duration::from_millis(50),
                Interrupt::Ignore,
            )
            .unwrap_err();
        assert!(!matches!(e, PostError::Shutdown), "{e:?}");
        assert_eq!(client.mode.get(), Interrupt::OnShutdown);
    }

    #[test]
    fn idle_connections_are_kept_for_ten_minutes() {
        // ureq's pool compares ages on its own clock, so a test cannot move
        // it (and one that sleeps 16 s is not worth it); the age that the
        // agent is built with is what is checked.
        assert_eq!(MAX_IDLE_AGE, Duration::from_secs(600));
        let wait: Arc<dyn Wait> = Arc::new(NoWait);
        let cache = Arc::new(AddressCache::new(
            NoLookup,
            FixedClock,
            NoWait,
            Duration::from_secs(1),
        ));
        let options = ClientOptions {
            endpoint: Endpoint::full("http://127.0.0.1:1/").unwrap(),
            signal: Signal::Metrics,
            compression: Compression::None,
            tls: TlsSettings::default(),
            otlp_timeout: Duration::from_secs(1),
            version: "0",
        };
        let client = Client::new(options, wait, cache).unwrap();
        assert_eq!(client.agent.config().max_idle_age(), MAX_IDLE_AGE);
        assert!(MAX_IDLE_AGE > Duration::from_secs(16));
    }
}
