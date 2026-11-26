//! Host names and their addresses (design section 9.1).

use std::collections::HashSet;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::NextTimeout;
use ureq::unversioned::transport::time::Duration as UreqDuration;
use ureq::{Error, Timeout};

use super::wait::Wait;
use crate::clock::{Clock, Mono};

/// A cached lookup is used for this long.
const FRESH: Duration = Duration::from_secs(60);
/// A failed lookup is remembered for this long, and no lookup starts.
const FAILURE_MEMORY: Duration = Duration::from_secs(10);
/// Previous addresses are used up to this age after a failure.
const MAX_AGE: Duration = Duration::from_secs(3600);
/// Addresses kept per host, as many as ureq's resolver holds.
const MAX_ADDRESSES: usize = 16;
/// Longest host name in bytes (DNS limit in presentation form).
const MAX_HOST_BYTES: usize = 253;

/// Why a host name is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostError {
    /// The name is empty.
    Empty,
    /// The name is longer than 253 bytes.
    TooLong,
    /// The name starts with `-`, which `getent` would read as an option.
    LeadingHyphen,
    /// The name has a byte other than a letter, a digit, `-`, `.` or `_`.
    InvalidByte,
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "host name is empty",
            Self::TooLong => "host name is longer than 253 bytes",
            Self::LeadingHyphen => "host name starts with \"-\"",
            Self::InvalidByte => {
                "host name has a character other than a letter, a digit, \"-\", \".\" or \"_\""
            }
        })
    }
}

impl std::error::Error for HostError {}

/// A host name that is safe to pass to `getent` as an argument.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HostName(String);

impl HostName {
    /// Checks `s` and keeps it.
    pub fn parse(s: &str) -> Result<Self, HostError> {
        if s.is_empty() {
            return Err(HostError::Empty);
        }
        if s.len() > MAX_HOST_BYTES {
            return Err(HostError::TooLong);
        }
        if s.starts_with('-') {
            return Err(HostError::LeadingHyphen);
        }
        if !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        {
            return Err(HostError::InvalidByte);
        }
        Ok(Self(s.to_owned()))
    }

    /// The name as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The cache key: names differ in case only by accident of spelling.
    fn key(&self) -> String {
        self.0.to_ascii_lowercase()
    }
}

impl fmt::Display for HostName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a lookup gave no address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupError {
    /// A shutdown ended the lookup, or began before it started. Not a
    /// failure of the name: the cache does not remember it.
    Shutdown,
    /// The limit passed before the lookup ended.
    Timeout,
    /// The name has no address, the answer was empty, or the name server did
    /// not answer: `getent` exits with status 2 for the last one too.
    NotFound,
    /// No lookup can run here: there is no `getent`, or the postmaster is
    /// PID 1. The text says which.
    Unavailable(String),
    /// Any other failure: the child could not start, exited with an error,
    /// wrote too much, or wrote no address. The text says which.
    Failed(String),
}

impl fmt::Display for LookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shutdown => f.write_str("host name lookup interrupted by shutdown"),
            Self::Timeout => f.write_str("host name lookup timed out"),
            Self::NotFound => f.write_str("host name not found, or no answer from the name server"),
            Self::Unavailable(why) => write!(f, "host name lookup unavailable: {why}"),
            Self::Failed(why) => write!(f, "host name lookup failed: {why}"),
        }
    }
}

impl std::error::Error for LookupError {}

/// Finds the addresses of a host name.
pub trait Lookup: fmt::Debug + Send + Sync + 'static {
    /// Looks `host` up, taking at most `limit`. A shutdown that ends it is
    /// [`LookupError::Shutdown`].
    fn lookup(&self, host: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError>;
}

impl<L: Lookup + ?Sized> Lookup for Arc<L> {
    fn lookup(&self, host: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        (**self).lookup(host, limit)
    }
}

/// Reads the output of `getent ahosts <host>`. A scoped IPv6 address is
/// skipped: `IpAddr` cannot hold a scope.
pub fn parse_getent(out: &[u8]) -> Result<Vec<IpAddr>, LookupError> {
    let mut seen = HashSet::new();
    let mut found = Vec::new();
    for line in out.split(|b| *b == b'\n') {
        let Ok(line) = std::str::from_utf8(line) else {
            continue;
        };
        let mut fields = line.split_ascii_whitespace();
        let (Some(addr), Some(kind)) = (fields.next(), fields.next()) else {
            continue;
        };
        if !matches!(kind, "STREAM" | "DGRAM" | "RAW") {
            continue;
        }
        let Ok(addr) = addr.parse::<IpAddr>() else {
            continue;
        };
        let addr = addr.to_canonical();
        if seen.insert(addr) {
            found.push(addr);
        }
    }
    if found.is_empty() {
        Err(LookupError::Failed("output has no address".to_owned()))
    } else {
        Ok(found)
    }
}

/// What the cache knows about one host.
#[derive(Debug)]
struct Entry {
    key: String,
    addresses: Vec<IpAddr>,
    /// When `addresses` were looked up.
    fetched: Option<Mono>,
    /// The last failure and when it happened; cleared by a success.
    failure: Option<(Mono, LookupError)>,
}

impl Entry {
    fn new(key: String) -> Self {
        Self {
            key,
            addresses: Vec::new(),
            fetched: None,
            failure: None,
        }
    }

    /// The addresses when their age is at most `max`.
    fn within(&self, now: Mono, max: Duration) -> Option<Vec<IpAddr>> {
        let at = self.fetched?;
        if self.addresses.is_empty() || now.saturating_since(at) > max {
            return None;
        }
        Some(self.addresses.clone())
    }
}

/// The one host that the cache knows: an exporter talks to one endpoint.
#[derive(Debug, Default)]
struct State {
    entry: Option<Entry>,
}

impl State {
    /// The entry of `key`; another host's entry is dropped for it.
    fn touch(&mut self, key: &str) -> &mut Entry {
        if self.entry.as_ref().is_some_and(|e| e.key != key) {
            self.entry = None;
        }
        self.entry.get_or_insert_with(|| Entry::new(key.to_owned()))
    }
}

/// Addresses per host, with the failures of lookups remembered (design
/// section 9.1).
#[derive(Debug)]
pub struct AddressCache {
    lookup: Box<dyn Lookup>,
    clock: Box<dyn Clock>,
    wait: Box<dyn Wait>,
    /// `pg_argus.otlp_timeout` in nanoseconds; see [`Self::set_otlp_timeout`].
    otlp_timeout: AtomicU64,
    state: Mutex<State>,
    last_error: Mutex<Option<LookupError>>,
}

impl AddressCache {
    /// A cache that looks names up with `lookup`; `otlp_timeout` is
    /// `pg_argus.otlp_timeout`.
    #[must_use]
    pub fn new(
        lookup: impl Lookup,
        clock: impl Clock,
        wait: impl Wait,
        otlp_timeout: Duration,
    ) -> Self {
        Self {
            lookup: Box::new(lookup),
            clock: Box::new(clock),
            wait: Box::new(wait),
            otlp_timeout: AtomicU64::new(nanos(otlp_timeout)),
            state: Mutex::new(State::default()),
            last_error: Mutex::new(None),
        }
    }

    /// Sets `pg_argus.otlp_timeout` anew, so that a rebuilt client keeps the
    /// addresses of this cache.
    pub fn set_otlp_timeout(&self, otlp_timeout: Duration) {
        self.otlp_timeout
            .store(nanos(otlp_timeout), Ordering::Relaxed);
    }

    fn otlp_timeout(&self) -> Duration {
        Duration::from_nanos(self.otlp_timeout.load(Ordering::Relaxed))
    }

    /// The error of the last [`Resolver::resolve`] call: ureq reports the kinds
    /// of lookup failure alike.
    #[must_use]
    pub fn last_error(&self) -> Option<LookupError> {
        lock(&self.last_error).clone()
    }

    /// The addresses of `host`, from the cache or from a lookup taking at most
    /// `limit`.
    pub fn addresses(&self, host: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        let key = host.key();
        let now = self.clock.now();
        let previous = {
            let mut state = lock(&self.state);
            let entry = state.touch(&key);
            let previous = entry.within(now, MAX_AGE);
            if self.wait.shutdown_requested() {
                return previous.ok_or(LookupError::Shutdown);
            }
            if let Some(fresh) = entry.within(now, FRESH) {
                return Ok(fresh);
            }
            if let Some((at, error)) = &entry.failure
                && now.saturating_since(*at) <= FAILURE_MEMORY
            {
                return previous.ok_or_else(|| error.clone());
            }
            previous
        };
        let limit = match previous {
            Some(_) => limit.min(
                self.otlp_timeout()
                    .checked_div(4)
                    .unwrap_or(self.otlp_timeout()),
            ),
            None => limit,
        };
        // The lock is not held during the lookup.
        let answer = self.lookup.lookup(host, limit);

        let now = self.clock.now();
        let mut state = lock(&self.state);
        let entry = state.touch(&key);
        match answer {
            Ok(found) => {
                entry.addresses.clone_from(&found);
                entry.fetched = Some(now);
                entry.failure = None;
                Ok(found)
            }
            Err(error) => {
                // A shutdown says nothing about the name.
                if error != LookupError::Shutdown {
                    entry.failure = Some((now, error.clone()));
                }
                entry.within(now, MAX_AGE).ok_or(error)
            }
        }
    }

    fn resolve_uri(
        &self,
        uri: &Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, Error> {
        let scheme = uri
            .scheme()
            .ok_or_else(|| Error::BadUri("no scheme".to_owned()))?;
        let host = uri
            .host()
            .ok_or_else(|| Error::BadUri("no host".to_owned()))?;
        let port = uri
            .port_u16()
            .or(match scheme.as_str() {
                "http" => Some(80),
                "https" => Some(443),
                _ => None,
            })
            .ok_or_else(|| Error::BadUri("no port".to_owned()))?;

        let bare = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        let addresses = if let Ok(ip) = bare.parse::<IpAddr>() {
            vec![ip]
        } else {
            let name = HostName::parse(host).map_err(|e| Error::BadUri(e.to_string()))?;
            let limit = match timeout.after {
                UreqDuration::Exact(d) => d,
                UreqDuration::NotHappening => self.otlp_timeout(),
            };
            self.addresses(&name, limit).map_err(|e| {
                *lock(&self.last_error) = Some(e.clone());
                match e {
                    // The lookup ran out of time, whichever limit it had.
                    LookupError::Timeout => Error::Timeout(Timeout::Resolve),
                    LookupError::Shutdown => Error::Other(Box::new(e)),
                    LookupError::NotFound
                    | LookupError::Unavailable(_)
                    | LookupError::Failed(_) => Error::HostNotFound,
                }
            })?
        };

        let family = config.ip_family();
        let wanted = family.keep_wanted(addresses.into_iter().map(|ip| SocketAddr::new(ip, port)));
        let mut out = self.empty();
        for socket in wanted.take(MAX_ADDRESSES) {
            out.push(socket);
        }
        if out.is_empty() {
            Err(Error::HostNotFound)
        } else {
            Ok(out)
        }
    }
}

impl Resolver for AddressCache {
    fn resolve(
        &self,
        uri: &Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, Error> {
        *lock(&self.last_error) = None;
        self.resolve_uri(uri, config, timeout)
    }
}

/// `d` in nanoseconds, as far as a `u64` goes (584 years).
fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// An [`AddressCache`] shared with the caller, as a ureq [`Resolver`]: an
/// agent takes its resolver by value.
#[derive(Debug, Clone)]
pub struct SharedCache(Arc<AddressCache>);

impl SharedCache {
    /// A resolver on `cache`.
    #[must_use]
    pub fn new(cache: Arc<AddressCache>) -> Self {
        Self(cache)
    }

    /// The cache.
    #[must_use]
    pub fn cache(&self) -> Arc<AddressCache> {
        self.0.clone()
    }
}

impl Resolver for SharedCache {
    fn resolve(
        &self,
        uri: &Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, Error> {
        self.0.resolve(uri, config, timeout)
    }
}

/// Locks, ignoring poison: the data holds no invariant that a panic in
/// another holder could break half way.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
