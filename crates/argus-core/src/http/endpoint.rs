//! OTLP endpoints and request headers (design sections 4.6 and 9.1).
//!
//! Neither type shows a secret: an error names the rule that failed and, for
//! a list, the number of the element, never the text; `Debug` of an
//! [`Endpoint`] leaves out the path and `Debug` and `Display` of
//! [`Headers`] leave out the values.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};

use ureq::http::Uri;

use super::lookup::{HostError, HostName};
use crate::percent::{self, PercentError};

/// The path that follows a base URL.
const METRICS_PATH: &str = "/v1/metrics";
const LOGS_PATH: &str = "/v1/logs";

/// The signal an endpoint receives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// Metrics, at `/v1/metrics` below a base URL.
    Metrics,
    /// Logs, at `/v1/logs` below a base URL.
    Logs,
}

impl Signal {
    const fn path(self) -> &'static str {
        match self {
            Self::Metrics => METRICS_PATH,
            Self::Logs => LOGS_PATH,
        }
    }
}

/// The schemes an endpoint may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    /// `http`, without TLS.
    Http,
    /// `https`.
    Https,
}

impl Scheme {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    const fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

/// Why an endpoint is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointError {
    /// The text has a blank, a control character or a character that is not
    /// ASCII.
    BadCharacter,
    /// The text is not a URL that has a scheme and a host.
    Malformed,
    /// The scheme is neither `http` nor `https`.
    UnsupportedScheme,
    /// The URL has user information.
    UserInfo,
    /// The URL has a query.
    Query,
    /// The URL has a fragment.
    Fragment,
    /// The host is empty.
    NoHost,
    /// The host is neither an IP address nor a valid host name.
    BadHost(HostError),
    /// The port is not a number from 1 to 65535.
    BadPort,
}

impl fmt::Display for EndpointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadCharacter => f.write_str(
                "endpoint has a blank, a control character or a character that is not ASCII",
            ),
            Self::Malformed => f.write_str("endpoint is not a URL with a scheme and a host"),
            Self::UnsupportedScheme => f.write_str("endpoint scheme is not \"http\" or \"https\""),
            Self::UserInfo => f.write_str("endpoint has user information"),
            Self::Query => f.write_str("endpoint has a query"),
            Self::Fragment => f.write_str("endpoint has a fragment"),
            Self::NoHost => f.write_str("endpoint has no host"),
            Self::BadHost(e) => write!(f, "endpoint host is invalid: {e}"),
            Self::BadPort => f.write_str("endpoint port is not a number from 1 to 65535"),
        }
    }
}

impl std::error::Error for EndpointError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BadHost(e) => Some(e),
            _ => None,
        }
    }
}

/// A checked OTLP/HTTP endpoint URL.
///
/// The scheme is `http` or `https`; the host is an IP address or a name that
/// [`HostName`] accepts; the port, when given, is 1 to 65535. User
/// information, a query and a fragment are refused, so credentials come only
/// from [`Headers`].
#[derive(Clone, PartialEq, Eq)]
pub struct Endpoint {
    uri: Uri,
    scheme: Scheme,
    port: u16,
}

impl Endpoint {
    /// A base URL: `/v1/metrics` or `/v1/logs` is appended to its path.
    ///
    /// Trailing slashes of the base path are dropped first and the rest of
    /// the path, with its percent-encoding, is kept.
    ///
    /// # Errors
    ///
    /// [`EndpointError`] for the first rule `url` breaks.
    pub fn base(url: &str, signal: Signal) -> Result<Self, EndpointError> {
        let (uri, scheme, port) = parse(url)?;
        let path = uri.path().trim_end_matches('/');
        let path = format!("{path}{}", signal.path());
        Self::rebuild(&uri, scheme, port, &path)
    }

    /// A full URL, used as it is. An empty path becomes `/`.
    ///
    /// # Errors
    ///
    /// [`EndpointError`] for the first rule `url` breaks.
    pub fn full(url: &str) -> Result<Self, EndpointError> {
        let (uri, scheme, port) = parse(url)?;
        let path = uri.path().to_owned();
        Self::rebuild(&uri, scheme, port, &path)
    }

    fn rebuild(uri: &Uri, scheme: Scheme, port: u16, path: &str) -> Result<Self, EndpointError> {
        let authority = uri.authority().ok_or(EndpointError::Malformed)?;
        let rebuilt = format!("{}://{authority}{path}", scheme.as_str());
        let uri = rebuilt
            .parse::<Uri>()
            .map_err(|_| EndpointError::Malformed)?;
        Ok(Self { uri, scheme, port })
    }

    /// The URL for ureq.
    #[must_use]
    pub fn as_uri(&self) -> &Uri {
        &self.uri
    }

    /// The scheme.
    #[must_use]
    pub fn scheme(&self) -> Scheme {
        self.scheme
    }

    /// The host as written in the URL, so an IPv6 address keeps its
    /// brackets.
    #[must_use]
    pub fn host(&self) -> &str {
        self.uri.host().unwrap_or_default()
    }

    /// The port in the URL, or the default of the scheme (80 or 443).
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// True when the endpoint is `http`, so data and headers cross the
    /// network unencrypted (the warning of section 9.4).
    #[must_use]
    pub fn is_plaintext(&self) -> bool {
        self.scheme == Scheme::Http
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The path is left out: a deployment may put a token in it.
        f.debug_struct("Endpoint")
            .field("scheme", &self.scheme)
            .field("host", &self.host())
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

fn parse(url: &str) -> Result<(Uri, Scheme, u16), EndpointError> {
    if url
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || !c.is_ascii())
    {
        return Err(EndpointError::BadCharacter);
    }
    // Checked on the text: `Uri` does not read a fragment, and an empty
    // query is easy to miss.
    if url.contains('#') {
        return Err(EndpointError::Fragment);
    }
    if url.contains('?') {
        return Err(EndpointError::Query);
    }
    let uri = url.parse::<Uri>().map_err(|_| EndpointError::Malformed)?;
    let scheme = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("http") => Scheme::Http,
        Some(s) if s.eq_ignore_ascii_case("https") => Scheme::Https,
        Some(_) => return Err(EndpointError::UnsupportedScheme),
        None => return Err(EndpointError::Malformed),
    };
    let authority = uri.authority().ok_or(EndpointError::Malformed)?;
    if authority.as_str().contains('@') {
        return Err(EndpointError::UserInfo);
    }
    let port = match explicit_port(authority.as_str())? {
        Some(p) => p,
        None => scheme.default_port(),
    };
    check_host(uri.host().unwrap_or_default())?;
    Ok((uri, scheme, port))
}

/// The port written after the host, read from the text: `Uri` drops one that
/// is not a number below 65536, and reads `host:` as a host without a port.
fn explicit_port(authority: &str) -> Result<Option<u16>, EndpointError> {
    let port = match authority.rfind(']') {
        // After the brackets of an IPv6 host: nothing, or `:` and the port.
        Some(end) => match authority.get(end.saturating_add(1)..) {
            Some("") => return Ok(None),
            Some(rest) => rest.strip_prefix(':').ok_or(EndpointError::Malformed)?,
            None => return Err(EndpointError::Malformed),
        },
        None => match authority.rsplit_once(':') {
            Some((_, port)) => port,
            None => return Ok(None),
        },
    };
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(EndpointError::BadPort);
    }
    match port.parse::<u16>() {
        Ok(0) | Err(_) => Err(EndpointError::BadPort),
        Ok(p) => Ok(Some(p)),
    }
}

fn check_host(host: &str) -> Result<(), EndpointError> {
    if host.is_empty() {
        return Err(EndpointError::NoHost);
    }
    if let Some(inner) = host.strip_prefix('[') {
        let inner = inner.strip_suffix(']').ok_or(EndpointError::Malformed)?;
        return inner
            .parse::<Ipv6Addr>()
            .map(drop)
            .map_err(|_| EndpointError::Malformed);
    }
    if host.parse::<Ipv4Addr>().is_ok() {
        return Ok(());
    }
    HostName::parse(host)
        .map(drop)
        .map_err(EndpointError::BadHost)
}

/// Headers the client sets itself, which a user cannot set.
const RESERVED: [&str; 14] = [
    "content-type",
    "content-encoding",
    "content-length",
    "host",
    "transfer-encoding",
    "connection",
    "user-agent",
    "expect",
    "accept-encoding",
    "te",
    "trailer",
    "upgrade",
    "keep-alive",
    "proxy-connection",
];

/// Why a list of headers is refused. The numbers count the elements of the
/// list from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadersError {
    /// An element is empty, for example after a trailing comma.
    Empty(usize),
    /// An element has no `=`.
    NoSeparator(usize),
    /// An element has no name.
    EmptyKey(usize),
    /// A name is not an HTTP token.
    BadKey(usize),
    /// A name is one that the client sets itself.
    Reserved(usize),
    /// A `%` is not followed by two hexadecimal digits.
    BadEscape(usize),
    /// A value is not UTF-8 once it is decoded.
    NotUtf8(usize),
    /// A value has a control character once it is decoded.
    BadValue(usize),
}

impl fmt::Display for HeadersError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (n, what) = match *self {
            Self::Empty(n) => (n, "is empty"),
            Self::NoSeparator(n) => (n, "has no \"=\""),
            Self::EmptyKey(n) => (n, "has no name"),
            Self::BadKey(n) => (n, "has a name that is not an HTTP token"),
            Self::Reserved(n) => (n, "has a name that pg_argus sets itself"),
            Self::BadEscape(n) => (n, "has an invalid percent escape"),
            Self::NotUtf8(n) => (n, "is not valid UTF-8 after decoding"),
            Self::BadValue(n) => (n, "has a control character in its value"),
        };
        write!(f, "element {n} of the headers {what}")
    }
}

impl std::error::Error for HeadersError {}

/// Request headers from `key=value` pairs.
///
/// A repeated name keeps both pairs in order. `Debug` and `Display` list the
/// names and hide the values.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    /// Reads pairs separated by commas, as the headers file and
    /// `OTEL_EXPORTER_OTLP_HEADERS` give them.
    ///
    /// Blanks around a name and a value are trimmed and a value is
    /// percent-decoded. A list that is empty or only blanks gives no header.
    /// An element that is empty (also after a trailing comma), has no `=`,
    /// has an empty name or one that is not an HTTP token, or a bad escape,
    /// a decoded value that is not UTF-8 or holds a control character
    /// refuses the whole list, and so does a name that the client sets, in
    /// any case: `Content-Type`, `Content-Encoding`, `Content-Length`,
    /// `Host`, `Transfer-Encoding`, `Connection`, `User-Agent`, `Expect`,
    /// `Accept-Encoding`, `TE`, `Trailer`, `Upgrade`, `Keep-Alive` and
    /// `Proxy-Connection`.
    ///
    /// # Errors
    ///
    /// [`HeadersError`], with the number of the element.
    pub fn parse(list: &str) -> Result<Self, HeadersError> {
        if list.trim().is_empty() {
            return Ok(Self::default());
        }
        let mut out = Vec::new();
        for (n, element) in list.split(',').enumerate() {
            let n = n.saturating_add(1);
            if element.trim().is_empty() {
                return Err(HeadersError::Empty(n));
            }
            let (key, value) = element
                .split_once('=')
                .ok_or(HeadersError::NoSeparator(n))?;
            let key = key.trim();
            if key.is_empty() {
                return Err(HeadersError::EmptyKey(n));
            }
            if !key.bytes().all(is_token_byte) {
                return Err(HeadersError::BadKey(n));
            }
            if RESERVED.iter().any(|r| key.eq_ignore_ascii_case(r)) {
                return Err(HeadersError::Reserved(n));
            }
            let value = percent::decode(value.trim()).map_err(|e| match e {
                PercentError::BadEscape => HeadersError::BadEscape(n),
                PercentError::NotUtf8 => HeadersError::NotUtf8(n),
            })?;
            if value.chars().any(char::is_control) {
                return Err(HeadersError::BadValue(n));
            }
            out.push((key.to_owned(), value));
        }
        Ok(Self(out))
    }

    /// The pairs in the order given.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// The number of pairs.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// True when there is no pair.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A byte of an HTTP token (RFC 9110 section 5.6.2).
const fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for (key, _) in &self.0 {
            list.entry(&format_args!("{key}=<hidden>"));
        }
        list.finish()
    }
}

impl fmt::Display for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, (key, _)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{key}=<hidden>")?;
        }
        Ok(())
    }
}
