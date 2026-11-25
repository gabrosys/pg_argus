//! The TLS connector of the HTTP client (design sections 4.6 and 9.4).
//!
//! [`TlsConnector`] is a ureq [`Connector`] that wraps the transport of the
//! connector before it in TLS for an `https` URL and passes any other
//! transport through. ureq's own rustls connector cannot carry
//! `otlp_tls_min_version` and `otlp_tls_server_name`, offers every TLS
//! version, and panics on a client key that does not match its certificate
//! (`src/tls/rustls.rs` in ureq 3.5.2), so this one builds the rustls
//! configuration itself.
//!
//! # Configuration
//!
//! - The crypto provider is `ring`, set on the builder: the connector never
//!   reads or sets the process default, which belongs to the host program.
//! - The roots are those of `rustls-native-certs` (the system store, or
//!   `SSL_CERT_FILE` and `SSL_CERT_DIR`, which replace it) plus the CA file of
//!   the settings. They are read once, in [`TlsConnector::new`]; no
//!   connection reads a file, looks a name up or starts a thread. A single
//!   root that cannot be loaded does not fail the connector while another
//!   loads; no root at all does.
//! - The server name is the one in the settings, else the host of the URL,
//!   an IP address as such (IPv6 without brackets). Verification of the
//!   certificate and of the name cannot be turned off.
//! - A client certificate needs its key and the other way round. The key is
//!   PKCS#8, PKCS#1 or SEC1, the first key of its file, and rustls compares
//!   it with the certificate when the connector is made, so a key that does
//!   not match is a [`TlsError`] and no handshake fails later.
//! - There is no ALPN (the client speaks HTTP/1.1 only) and no early data.
//!   Session resumption is rustls' default: an in-memory store of at most 256
//!   server names with at most 8 TLS 1.3 tickets each, a few hundred bytes
//!   a ticket. The exporter talks to one server, so it holds a handful of
//!   them.
//!
//! # Waits and errors
//!
//! The connector does no I/O of its own: every read and write goes through
//! the transport below, so its waits watch the shutdown signal, and the
//! handshake is bounded by the time the connection has left. Errors pass
//! through unchanged, so that a shutdown is still recognised by
//! [`is_interrupted`](super::socket::is_interrupted) and a timeout is still
//! [`Timeout`](ureq::Timeout). A TLS failure is an [`Error::Other`] that
//! holds the [`rustls::Error`], or an [`Error::Io`] that does when the
//! failure came with a read; [`tls_error`] finds it in either form. A peer
//! that closes the connection without `close_notify` is an
//! [`io::ErrorKind::UnexpectedEof`], so that a response cut short is never
//! taken for a whole one.
//!
//! Dropping the transport sends no `close_notify`: it would be a write that
//! could block.

use std::fmt;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, SupportedProtocolVersion};
use ureq::Error;
use ureq::unversioned::transport::time::Duration as UDuration;
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, Transport,
    TransportAdapter,
};

use super::socket::{elapsed, not_an_end};

/// The oldest TLS version the client offers (`pg_argus.otlp_tls_min_version`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TlsVersion {
    /// TLS 1.2 and 1.3.
    #[default]
    Tls12,
    /// TLS 1.3 only.
    Tls13,
}

/// The TLS settings of section 4.6.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TlsSettings {
    /// A PEM file of CA certificates, added to the system roots
    /// (`pg_argus.otlp_ca_file`).
    pub ca_file: Option<PathBuf>,
    /// A PEM file with the client certificate and its chain
    /// (`pg_argus.otlp_client_cert_file`). It needs [`Self::client_key`].
    pub client_cert: Option<PathBuf>,
    /// A PEM file with the private key of the client certificate
    /// (`pg_argus.otlp_client_key_file`). It needs [`Self::client_cert`].
    pub client_key: Option<PathBuf>,
    /// The name checked in the server certificate, instead of the host of
    /// the URL (`pg_argus.otlp_tls_server_name`).
    pub server_name: Option<String>,
    /// The oldest version offered.
    pub min_version: TlsVersion,
}

/// A TLS setting that cannot be used.
///
/// None of the messages carries key material; paths are named.
#[derive(Debug)]
#[non_exhaustive]
pub enum TlsError {
    /// The server name is not a DNS name or an IP address.
    ServerName(String),
    /// Neither the system nor the CA file gave a root certificate.
    NoRoots,
    /// The CA file cannot be used.
    CaFile {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// The client certificate file cannot be used.
    ClientCert {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// The client key file cannot be used.
    ClientKey {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// One of the client certificate and key is set without the other.
    ClientIdentityIncomplete,
    /// rustls refuses the client certificate with its key, for example
    /// because they do not match.
    ClientIdentity(rustls::Error),
    /// rustls refuses the configuration.
    Config(rustls::Error),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServerName(n) => write!(f, "invalid TLS server name \"{n}\""),
            Self::NoRoots => f.write_str("no root certificate could be loaded"),
            Self::CaFile { path, reason } => {
                write!(f, "cannot use CA file \"{}\": {reason}", path.display())
            }
            Self::ClientCert { path, reason } => write!(
                f,
                "cannot use client certificate file \"{}\": {reason}",
                path.display()
            ),
            Self::ClientKey { path, reason } => write!(
                f,
                "cannot use client key file \"{}\": {reason}",
                path.display()
            ),
            Self::ClientIdentityIncomplete => {
                f.write_str("client certificate and client key must be set together")
            }
            Self::ClientIdentity(e) => {
                write!(
                    f,
                    "client certificate and client key do not work together: {e}"
                )
            }
            Self::Config(e) => write!(f, "TLS configuration refused: {e}"),
        }
    }
}

impl std::error::Error for TlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ClientIdentity(e) | Self::Config(e) => Some(e),
            _ => None,
        }
    }
}

/// What kind of failure a system root store had, as far as the connector
/// keeps it (see [`TlsConnector::root_errors`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RootErrorKind {
    /// A file or a directory could not be read.
    Io(io::ErrorKind),
    /// The operating system's store failed.
    Os,
    /// A PEM file was malformed.
    Pem,
}

/// A ureq [`Connector`] that wraps an `https` connection in TLS.
///
/// It holds the rustls configuration, built once; a connection costs no file
/// read. The type is [`Send`] and [`Sync`].
pub struct TlsConnector {
    config: Arc<ClientConfig>,
    server_name: Option<ServerName<'static>>,
    roots: usize,
    root_errors: Vec<RootErrorKind>,
    roots_ignored: usize,
}

impl fmt::Debug for TlsConnector {
    /// Names no key material: the configuration is not printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConnector")
            .field("server_name", &self.server_name)
            .field("roots", &self.roots)
            .field("root_errors", &self.root_errors)
            .field("roots_ignored", &self.roots_ignored)
            .finish_non_exhaustive()
    }
}

impl TlsConnector {
    /// Builds the connector: reads the roots, the client certificate and its
    /// key, and checks the key against the certificate.
    ///
    /// # Errors
    ///
    /// A [`TlsError`] for a server name that is not valid, a file that is
    /// missing, unreadable or without a certificate or key, a certificate
    /// that is not valid, a client certificate without its key or the other
    /// way round, a key that does not match, and no root at all.
    pub fn new(settings: &TlsSettings) -> Result<Self, TlsError> {
        let server_name = match &settings.server_name {
            Some(n) => {
                Some(ServerName::try_from(n.clone()).map_err(|_| TlsError::ServerName(n.clone()))?)
            }
            None => None,
        };
        let identity = match (&settings.client_cert, &settings.client_key) {
            (None, None) => None,
            (Some(cert), Some(key)) => Some(read_identity(cert, key)?),
            _ => return Err(TlsError::ClientIdentityIncomplete),
        };

        let mut roots = RootCertStore::empty();
        // Errors on single certificates or directories are not fatal: the
        // rest of the store is as good as it was, and a store with nothing
        // is caught below.
        let system = rustls_native_certs::load_native_certs();
        let root_errors = system
            .errors
            .iter()
            .map(|e| match &e.kind {
                rustls_native_certs::ErrorKind::Io { inner, .. } => RootErrorKind::Io(inner.kind()),
                rustls_native_certs::ErrorKind::Os(_) => RootErrorKind::Os,
                _ => RootErrorKind::Pem,
            })
            .collect();
        let (_, roots_ignored) = roots.add_parsable_certificates(system.certs);
        if let Some(path) = &settings.ca_file {
            add_ca_file(&mut roots, path)?;
        }
        if roots.is_empty() {
            return Err(TlsError::NoRoots);
        }
        let root_count = roots.len();

        let versions: &[&SupportedProtocolVersion] = match settings.min_version {
            TlsVersion::Tls12 => &[&rustls::version::TLS13, &rustls::version::TLS12],
            TlsVersion::Tls13 => &[&rustls::version::TLS13],
        };
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(TlsError::Config)?
            .with_root_certificates(roots);
        let mut config = match identity {
            // rustls compares the key with the first certificate here.
            Some((chain, key)) => builder
                .with_client_auth_cert(chain, key)
                .map_err(TlsError::ClientIdentity)?,
            None => builder.with_no_client_auth(),
        };
        config.enable_early_data = false;
        config.alpn_protocols.clear();
        Ok(Self {
            config: Arc::new(config),
            server_name,
            roots: root_count,
            root_errors,
            roots_ignored,
        })
    }

    /// What failed while the system roots were read, one entry for each
    /// error: the connector works with the roots that did load, so this is
    /// for a warning. It holds kinds and no paths.
    #[must_use]
    pub fn root_errors(&self) -> &[RootErrorKind] {
        &self.root_errors
    }

    /// How many certificates of the system roots were refused as not
    /// parsable.
    #[must_use]
    pub fn roots_ignored(&self) -> usize {
        self.roots_ignored
    }

    /// How many root certificates the connector trusts.
    #[must_use]
    pub fn root_count(&self) -> usize {
        self.roots
    }
}

/// What is wrong with a PEM file, without the text of the file: a line of a
/// malformed key could be part of the key.
fn pem_reason(e: &pem::Error) -> String {
    match e {
        pem::Error::Io(e) => e.to_string(),
        pem::Error::NoItemsFound => "no PEM section of the expected kind".to_owned(),
        _ => "malformed PEM".to_owned(),
    }
}

fn read_identity(
    cert: &Path,
    key: &Path,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TlsError> {
    let cert_err = |reason: String| TlsError::ClientCert {
        path: cert.to_path_buf(),
        reason,
    };
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| cert_err(pem_reason(&e)))?;
    if chain.is_empty() {
        return Err(cert_err("no certificate found".to_owned()));
    }
    // The first key of the file, whatever its form.
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| TlsError::ClientKey {
        path: key.to_path_buf(),
        reason: match e {
            pem::Error::NoItemsFound => "no private key found".to_owned(),
            other => pem_reason(&other),
        },
    })?;
    Ok((chain, key))
}

fn add_ca_file(roots: &mut RootCertStore, path: &Path) -> Result<(), TlsError> {
    let err = |reason: String| TlsError::CaFile {
        path: path.to_path_buf(),
        reason,
    };
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| err(pem_reason(&e)))?;
    if certs.is_empty() {
        return Err(err("no certificate found".to_owned()));
    }
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| err(format!("certificate not valid: {e}")))?;
    }
    Ok(())
}

/// The TLS failure behind `error`: a [`rustls::Error`] (refused certificate
/// or name, alert, protocol error), or the [`TlsError::ServerName`] of a URL
/// host that is not a name, which the connector finds when it connects.
/// `downcast_ref` tells them apart.
///
/// It looks in the forms of this module: [`Error::Other`] and an
/// [`Error::Io`] that wraps a [`rustls::Error`].
#[must_use]
pub fn tls_error(error: &Error) -> Option<&(dyn std::error::Error + 'static)> {
    match error {
        Error::Other(e) => {
            if let Some(r) = e.downcast_ref::<rustls::Error>() {
                Some(r)
            } else {
                e.downcast_ref::<TlsError>()
                    .filter(|t| matches!(t, TlsError::ServerName(_)))
                    .map(|t| t as &(dyn std::error::Error + 'static))
            }
        }
        Error::Io(e) => e
            .get_ref()?
            .downcast_ref::<rustls::Error>()
            .map(|r| r as &(dyn std::error::Error + 'static)),
        _ => None,
    }
}

/// An error of rustls, or of the transport below as it came through rustls
/// in an [`io::Error`].
fn from_io(e: io::Error) -> Error {
    if e.get_ref().is_some_and(|i| i.is::<rustls::Error>()) {
        if let Some(inner) = e.into_inner() {
            return match inner.downcast::<rustls::Error>() {
                Ok(r) => Error::Other(r),
                Err(other) => Error::Other(other),
            };
        }
        // `get_ref` just said there is an inner error.
        return Error::Io(io::Error::other("TLS error"));
    }
    // Unwraps a ureq error that the transport below put in an io::Error. An
    // end that rustls reports (a stream cut without `close_notify`) is not
    // given the kind that ureq reads as the end of a body.
    match Error::from(e) {
        Error::Io(e) => Error::Io(not_an_end(e)),
        other => other,
    }
}

/// The name to check: the host of the URL, an IP address as such.
fn url_server_name(host: &str) -> Result<ServerName<'static>, TlsError> {
    let bare = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    ServerName::try_from(bare.to_owned()).map_err(|_| TlsError::ServerName(bare.to_owned()))
}

/// The time the handshake has left: what the connection had, less what it
/// has used.
fn handshake_timeout(details: &ConnectionDetails) -> NextTimeout {
    let mut t = details.timeout;
    if let UDuration::Exact(after) = t.after {
        let used = elapsed(details.now, (details.current_time)());
        t.after = UDuration::Exact(after.saturating_sub(used));
    }
    t
}

impl<In: Transport> Connector<In> for TlsConnector {
    type Out = Either<In, TlsTransport<In>>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, Error> {
        let Some(inner) = chained else {
            return Ok(None);
        };
        if !details.needs_tls() || inner.is_tls() {
            return Ok(Some(Either::A(inner)));
        }
        let name = match &self.server_name {
            Some(n) => n.clone(),
            None => {
                let host = details
                    .uri
                    .host()
                    .ok_or_else(|| Error::BadUri("no host in the URL".to_owned()))?;
                url_server_name(host).map_err(|e| Error::Other(Box::new(e)))?
            }
        };
        let mut conn = ClientConnection::new(self.config.clone(), name)
            .map_err(|e| Error::Other(Box::new(e)))?;
        let mut sock = TransportAdapter::new(inner, details.current_time.clone());
        sock.set_timeout(handshake_timeout(details));
        while conn.is_handshaking() {
            conn.complete_io(&mut sock).map_err(from_io)?;
        }
        Ok(Some(Either::B(TlsTransport {
            buffers: LazyBuffers::new(
                details.config.input_buffer_size(),
                details.config.output_buffer_size(),
            ),
            conn,
            sock,
            closed: false,
        })))
    }
}

/// A transport in TLS, over the transport of the connector before.
///
/// After an error it is closed for good.
pub struct TlsTransport<In: Transport> {
    buffers: LazyBuffers,
    conn: ClientConnection,
    sock: TransportAdapter<In>,
    closed: bool,
}

impl<In: Transport> fmt::Debug for TlsTransport<In> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsTransport")
            .field("transport", &self.sock.inner())
            .finish_non_exhaustive()
    }
}

impl<In: Transport> TlsTransport<In> {
    fn send(&mut self, amount: usize) -> Result<(), Error> {
        let Some(data) = self.buffers.output().get(..amount) else {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "more output than the buffer holds",
            )));
        };
        // rustls holds a limited amount of plaintext (64 KiB by default), so
        // the data goes in parts, and each part is sent before the next. Not
        // through `rustls::Stream::write`, which ignores an error of the
        // transport: a timeout or a shutdown must reach the caller.
        let mut rest = data;
        while !rest.is_empty() {
            let taken = self.conn.writer().write(rest).map_err(from_io)?;
            rest = rest.get(taken..).unwrap_or_default();
            let mut flushed = 0_usize;
            while self.conn.wants_write() {
                let n = self.conn.write_tls(&mut self.sock).map_err(from_io)?;
                if n == 0 {
                    return Err(Error::Io(io::ErrorKind::WriteZero.into()));
                }
                flushed = flushed.saturating_add(n);
            }
            if taken == 0 && flushed == 0 {
                return Err(Error::Io(io::ErrorKind::WriteZero.into()));
            }
        }
        Ok(())
    }

    /// Whether rustls holds nothing from the peer: it processes what it has
    /// already read and looks for plaintext, an end or an error. It reads
    /// nothing from the socket.
    fn nothing_pending(&mut self) -> bool {
        if self.conn.process_new_packets().is_err() {
            return false;
        }
        // A byte of plaintext, the end (`Ok(0)`) and an end without
        // `close_notify` all mean that the connection is not idle; only
        // `WouldBlock` does.
        matches!(
            self.conn.reader().read(&mut [0_u8; 1]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock
        )
    }

    fn receive(&mut self) -> Result<bool, Error> {
        let buf = self.buffers.input_append_buf();
        let n = rustls::Stream::new(&mut self.conn, &mut self.sock)
            .read(buf)
            .map_err(from_io)?;
        self.buffers.input_appended(n);
        Ok(n > 0)
    }
}

impl<In: Transport> Transport for TlsTransport<In> {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        // The timeout goes on unchanged: a TLS write may need to read.
        self.sock.set_timeout(timeout);
        let r = self.send(amount);
        if r.is_err() {
            self.closed = true;
        }
        r
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        self.sock.set_timeout(timeout);
        let r = self.receive();
        if r.is_err() {
            self.closed = true;
        }
        r
    }

    /// Open when nothing is waiting on an idle connection, at any layer:
    /// the socket has no byte and is not closed, the transport below holds no
    /// input, and rustls has no plaintext, no alert and no `close_notify`
    /// (a peer may send it and keep the socket open). Anything there is
    /// not the answer to the next request, so the connection is not reused.
    fn is_open(&mut self) -> bool {
        if self.closed {
            return false;
        }
        let open = self.sock.get_mut().buffers().input().is_empty()
            && self.sock.get_mut().is_open()
            && self.nothing_pending();
        if !open {
            self.closed = true;
        }
        open
    }

    fn is_tls(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(host: &str) -> ServerName<'static> {
        url_server_name(host).unwrap()
    }

    #[test]
    fn a_dns_host_is_a_dns_name() {
        assert!(matches!(name("collector.example"), ServerName::DnsName(_)));
    }

    #[test]
    fn ip_hosts_are_ip_addresses() {
        assert!(matches!(name("127.0.0.1"), ServerName::IpAddress(_)));
        assert!(matches!(name("::1"), ServerName::IpAddress(_)));
    }

    #[test]
    fn brackets_of_an_ipv6_host_are_stripped() {
        let n = name("[2001:db8::1]");
        assert_eq!(n.to_str(), "2001:db8::1");
        assert!(matches!(n, ServerName::IpAddress(_)));
    }

    #[test]
    fn a_host_that_is_no_name_is_refused() {
        assert!(url_server_name("a b").is_err());
        assert!(url_server_name("").is_err());
    }
}
