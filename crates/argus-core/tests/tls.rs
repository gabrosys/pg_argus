//! Tests of the TLS connector (design sections 4.6, 9.1 and 9.4): servers
//! made with rustls and certificates made with rcgen run in threads of the
//! test; the client is a ureq agent on a `SocketConnector` and a
//! `TlsConnector`.
//!
//! The system roots are read once, when the connector is made, from the
//! environment of the process. A test cannot change that environment, so
//! the `SSL_CERT_FILE` and `SSL_CERT_DIR` cases run this test binary again
//! with the variables set (`child_env_case`).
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
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod common;

use argus_core::http::socket::{
    InterruptMode, Received, SendSome, Sent, SocketConnector, is_interrupted, is_interrupted_io,
};
use argus_core::http::tls::{
    RootErrorKind, TlsConnector, TlsError, TlsSettings, TlsVersion, tls_error,
};
use argus_core::http::wait::{Interrupt, TestWait};
use common::{scaled, within};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384, PKCS_ED25519, PKCS_RSA_SHA256,
    SanType, date_time_ymd,
};
use rustls::crypto::cipher::{MessageEncrypter, OutboundChunks, OutboundPlainMessage};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ConnectionTrafficSecrets, ContentType, ProtocolVersion, RootCertStore, ServerConfig,
    ServerConnection, StreamOwned, SupportedCipherSuite, SupportedProtocolVersion,
};
use ureq::config::{Config, ConfigBuilder};
use ureq::http::Uri;
use ureq::typestate::AgentScope;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Agent, Error, Timeout};

static LOCK: Mutex<()> = Mutex::new(());

fn lock() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A directory of the test, empty of what an earlier run left.
fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("tls")
        .join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(dir: &Path, name: &str, content: impl AsRef<[u8]>) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, content).unwrap();
    path
}

// ---- certificates ----

struct Ca {
    params: CertificateParams,
    key: KeyPair,
    pem: String,
    der: CertificateDer<'static>,
}

impl Ca {
    fn issuer(&self) -> Issuer<'_, &KeyPair> {
        Issuer::from_params(&self.params, &self.key)
    }
}

fn ca_params(name: &str) -> CertificateParams {
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name.push(DnType::CommonName, name);
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    p
}

fn root(name: &str) -> Ca {
    let params = ca_params(name);
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Ca {
        pem: cert.pem(),
        der: cert.der().clone(),
        params,
        key,
    }
}

fn intermediate(parent: &Ca, name: &str) -> Ca {
    let params = ca_params(name);
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, &parent.issuer()).unwrap();
    Ca {
        pem: cert.pem(),
        der: cert.der().clone(),
        params,
        key,
    }
}

struct Leaf {
    chain: Vec<CertificateDer<'static>>,
    pem: String,
    key: KeyPair,
}

impl Leaf {
    fn key_der(&self) -> PrivateKeyDer<'static> {
        PrivatePkcs8KeyDer::from(self.key.serialize_der()).into()
    }
}

fn leaf_params(names: &[&str], client: bool) -> CertificateParams {
    let mut p =
        CertificateParams::new(names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>()).unwrap();
    p.extended_key_usages = vec![if client {
        ExtendedKeyUsagePurpose::ClientAuth
    } else {
        ExtendedKeyUsagePurpose::ServerAuth
    }];
    p
}

fn leaf_from(params: CertificateParams, key: KeyPair, issuer: &Ca, extra: &[&Ca]) -> Leaf {
    let cert = params.signed_by(&key, &issuer.issuer()).unwrap();
    let mut chain = vec![cert.der().clone()];
    chain.extend(extra.iter().map(|c| c.der.clone()));
    let mut pem = cert.pem();
    for c in extra {
        pem.push_str(&c.pem);
    }
    Leaf { chain, pem, key }
}

fn leaf(issuer: &Ca, names: &[&str]) -> Leaf {
    leaf_from(
        leaf_params(names, false),
        KeyPair::generate().unwrap(),
        issuer,
        &[],
    )
}

fn client_leaf(issuer: &Ca, key: KeyPair) -> Leaf {
    leaf_from(leaf_params(&["argus-client"], true), key, issuer, &[])
}

// ---- servers ----

type Tls = StreamOwned<ServerConnection, TcpStream>;

fn server_config(
    leaf: &Leaf,
    versions: &[&'static SupportedProtocolVersion],
    client_ca: Option<&Ca>,
) -> Arc<ServerConfig> {
    let builder = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(versions)
        .unwrap();
    let builder = match client_ca {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            roots.add(ca.der.clone()).unwrap();
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider())
                .build()
                .unwrap();
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    Arc::new(
        builder
            .with_single_cert(leaf.chain.clone(), leaf.key_der())
            .unwrap(),
    )
}

const BOTH: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13, &rustls::version::TLS12];
const ONLY_13: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13];
const ONLY_12: &[&SupportedProtocolVersion] = &[&rustls::version::TLS12];

/// A server that takes one connection and runs `f` on it in a thread.
fn serve<R: Send + 'static>(
    f: impl FnOnce(TcpStream) -> R + Send + 'static,
) -> (SocketAddr, JoinHandle<R>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        f(stream)
    });
    (addr, handle)
}

fn handshake(stream: TcpStream, cfg: &Arc<ServerConfig>) -> io::Result<Tls> {
    let mut conn = ServerConnection::new(cfg.clone()).unwrap();
    let mut stream = stream;
    while conn.is_handshaking() {
        conn.complete_io(&mut stream)?;
    }
    Ok(StreamOwned::new(conn, stream))
}

/// The head and the body of one request.
fn read_request(s: &mut Tls) -> io::Result<(String, Vec<u8>)> {
    let mut data = Vec::new();
    let mut buf = [0_u8; 16384];
    let end = loop {
        if let Some(i) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        let n = s.read(&mut buf)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        data.extend_from_slice(&buf[..n]);
    };
    let head = String::from_utf8_lossy(&data[..end]).into_owned();
    let len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let mut body = data[end..].to_vec();
    while body.len() < len {
        let n = s.read(&mut buf)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        body.extend_from_slice(&buf[..n]);
    }
    Ok((head, body))
}

fn respond(s: &mut Tls, body: &[u8]) -> io::Result<()> {
    write!(
        s,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    s.write_all(body)?;
    s.flush()
}

fn close(s: &mut Tls) {
    s.conn.send_close_notify();
    let _ = s.conn.complete_io(&mut s.sock);
}

/// One request answered with `body`, on a connection that closes cleanly.
fn answer_once(
    cfg: Arc<ServerConfig>,
    body: &'static [u8],
) -> (SocketAddr, JoinHandle<Option<(ProtocolVersion, bool)>>) {
    serve(move |stream| {
        let mut s = handshake(stream, &cfg).ok()?;
        read_request(&mut s).ok()?;
        let seen = (
            s.conn.protocol_version()?,
            s.conn.peer_certificates().is_some(),
        );
        respond(&mut s, body).ok()?;
        close(&mut s);
        Some(seen)
    })
}

// ---- the client ----

#[derive(Debug)]
struct Fixed(SocketAddr);

impl Resolver for Fixed {
    fn resolve(&self, _: &Uri, _: &Config, _: NextTimeout) -> Result<ResolvedSocketAddrs, Error> {
        let mut out = self.empty();
        out.push(self.0);
        Ok(out)
    }
}

struct Client {
    agent: Agent,
    wait: Arc<TestWait>,
    mode: InterruptMode,
    port: u16,
}

fn settings(ca: &Ca, dir: &Path) -> TlsSettings {
    TlsSettings {
        ca_file: Some(write(dir, "ca.pem", &ca.pem)),
        ..TlsSettings::default()
    }
}

fn client_with(
    addr: SocketAddr,
    settings: &TlsSettings,
    timeout: Option<Duration>,
) -> Result<Client, TlsError> {
    let config = Config::builder().timeout_global(timeout);
    client_of(addr, settings, config)
}

/// A client with what `config` sets, and what every client here has.
fn client_of(
    addr: SocketAddr,
    settings: &TlsSettings,
    config: ConfigBuilder<AgentScope>,
) -> Result<Client, TlsError> {
    let wait = Arc::new(TestWait::new().unwrap());
    let sock = SocketConnector::new(wait.clone());
    let mode = sock.interrupt_mode();
    let tls = TlsConnector::new(settings)?;
    let config = config
        .http_status_as_error(false)
        .proxy(None)
        .max_redirects(0)
        .build();
    Ok(Client {
        agent: Agent::with_parts(config, sock.chain(tls), Fixed(addr)),
        wait,
        mode,
        port: addr.port(),
    })
}

fn client(addr: SocketAddr, settings: &TlsSettings) -> Client {
    client_with(addr, settings, None).unwrap()
}

impl Client {
    fn url(&self, host: &str) -> String {
        format!("https://{host}:{}/", self.port)
    }

    fn get(&self, host: &str) -> Result<String, Error> {
        let mut r = self.agent.get(self.url(host)).call()?;
        assert_eq!(r.status(), 200);
        r.body_mut().read_to_string()
    }
}

fn tls_debug(e: &Error) -> String {
    format!(
        "{:?}",
        tls_error(e).unwrap_or_else(|| panic!("not a tls error: {e:?}"))
    )
}

// ---- trust ----

#[test]
fn trusted_ca_passes_on_tls13_and_tls12() {
    let _l = lock();
    let dir = scratch("trusted");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    for (versions, want) in [
        (BOTH, ProtocolVersion::TLSv1_3),
        (ONLY_13, ProtocolVersion::TLSv1_3),
        (ONLY_12, ProtocolVersion::TLSv1_2),
    ] {
        let (addr, h) = answer_once(server_config(&srv, versions, None), b"hello");
        let c = client(addr, &settings(&ca, &dir));
        assert_eq!(c.get("localhost").unwrap(), "hello");
        assert_eq!(h.join().unwrap().unwrap().0, want);
    }
}

#[test]
fn a_ca_file_with_several_certificates_and_text_passes() {
    let _l = lock();
    let dir = scratch("bundle");
    let other = root("other");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let bundle = format!("# a bundle\n{}\nnotes\n{}", other.pem, ca.pem);
    let s = TlsSettings {
        ca_file: Some(write(&dir, "bundle.pem", bundle)),
        ..TlsSettings::default()
    };
    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    assert_eq!(client(addr, &s).get("localhost").unwrap(), "ok");
    h.join().unwrap().unwrap();
}

#[test]
fn an_intermediate_sent_by_the_server_passes() {
    let _l = lock();
    let dir = scratch("inter_sent");
    let ca = root("ca");
    let inter = intermediate(&ca, "inter");
    let srv = leaf_from(
        leaf_params(&["localhost"], false),
        KeyPair::generate().unwrap(),
        &inter,
        &[&inter],
    );
    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    assert_eq!(
        client(addr, &settings(&ca, &dir)).get("localhost").unwrap(),
        "ok"
    );
    h.join().unwrap().unwrap();
}

#[test]
fn a_missing_intermediate_fails() {
    let _l = lock();
    let dir = scratch("inter_missing");
    let ca = root("ca");
    let inter = intermediate(&ca, "inter");
    let srv = leaf(&inter, &["localhost"]);
    for v in [ONLY_13, ONLY_12] {
        let (addr, h) = answer_once(server_config(&srv, v, None), b"ok");
        let e = client(addr, &settings(&ca, &dir))
            .get("localhost")
            .unwrap_err();
        assert!(tls_debug(&e).contains("UnknownIssuer"), "{e:?}");
        assert!(h.join().unwrap().is_none());
    }
}

#[test]
fn an_unknown_ca_fails() {
    let _l = lock();
    let dir = scratch("unknown_ca");
    let ca = root("ca");
    let theirs = root("theirs");
    let srv = leaf(&theirs, &["localhost"]);
    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    let e = client(addr, &settings(&ca, &dir))
        .get("localhost")
        .unwrap_err();
    assert!(tls_debug(&e).contains("UnknownIssuer"), "{e:?}");
    assert!(h.join().unwrap().is_none());
}

#[test]
fn a_self_signed_server_certificate_fails() {
    let _l = lock();
    let dir = scratch("self_signed");
    let ca = root("ca");
    let key = KeyPair::generate().unwrap();
    let params = leaf_params(&["localhost"], false);
    let cert = params.self_signed(&key).unwrap();
    let srv = Leaf {
        chain: vec![cert.der().clone()],
        pem: cert.pem(),
        key,
    };
    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    let e = client(addr, &settings(&ca, &dir))
        .get("localhost")
        .unwrap_err();
    assert!(tls_debug(&e).contains("InvalidCertificate"), "{e:?}");
    assert!(h.join().unwrap().is_none());
}

fn dated(ca: &Ca, from: (i32, u8, u8), to: (i32, u8, u8)) -> Leaf {
    let mut p = leaf_params(&["localhost"], false);
    p.not_before = date_time_ymd(from.0, from.1, from.2);
    p.not_after = date_time_ymd(to.0, to.1, to.2);
    leaf_from(p, KeyPair::generate().unwrap(), ca, &[])
}

#[test]
fn an_expired_and_a_not_yet_valid_certificate_fail() {
    let _l = lock();
    let dir = scratch("dates");
    let ca = root("ca");
    for (srv, word) in [
        (dated(&ca, (2020, 1, 1), (2021, 1, 1)), "Expired"),
        (dated(&ca, (3000, 1, 1), (3001, 1, 1)), "NotValidYet"),
    ] {
        let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
        let e = client(addr, &settings(&ca, &dir))
            .get("localhost")
            .unwrap_err();
        assert!(tls_debug(&e).contains(word), "{word}: {e:?}");
        assert!(h.join().unwrap().is_none());
    }
}

#[test]
fn a_wrong_host_name_fails_and_server_name_overrides_the_url_host() {
    let _l = lock();
    let dir = scratch("names");
    let ca = root("ca");
    let srv = leaf(&ca, &["argus.test"]);
    let cfg = server_config(&srv, BOTH, None);

    let (addr, h) = answer_once(cfg.clone(), b"ok");
    let e = client(addr, &settings(&ca, &dir))
        .get("localhost")
        .unwrap_err();
    assert!(tls_debug(&e).contains("NotValidForName"), "{e:?}");
    assert!(h.join().unwrap().is_none());

    let (addr, h) = answer_once(cfg.clone(), b"ok");
    let s = TlsSettings {
        server_name: Some("argus.test".into()),
        ..settings(&ca, &dir)
    };
    assert_eq!(client(addr, &s).get("localhost").unwrap(), "ok");
    h.join().unwrap().unwrap();

    // The override replaces the URL host: the host the URL names no longer
    // has to be in the certificate, and the name that is set has to.
    let (addr, h) = answer_once(cfg, b"ok");
    let s = TlsSettings {
        server_name: Some("other.test".into()),
        ..settings(&ca, &dir)
    };
    let e = client(addr, &s).get("argus.test").unwrap_err();
    assert!(tls_debug(&e).contains("NotValidForName"), "{e:?}");
    assert!(h.join().unwrap().is_none());
}

#[test]
fn an_ip_address_in_the_url_is_checked_as_an_ip_address() {
    let _l = lock();
    let dir = scratch("ip");
    let ca = root("ca");
    let mut p = leaf_params(&[], false);
    p.subject_alt_names = vec![SanType::IpAddress(Ipv4Addr::LOCALHOST.into())];
    let srv = leaf_from(p, KeyPair::generate().unwrap(), &ca, &[]);
    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    assert_eq!(
        client(addr, &settings(&ca, &dir)).get("127.0.0.1").unwrap(),
        "ok"
    );
    h.join().unwrap().unwrap();

    // A certificate that names only the host does not pass for its address.
    let named = leaf(&ca, &["localhost"]);
    let (addr, h) = answer_once(server_config(&named, BOTH, None), b"ok");
    let e = client(addr, &settings(&ca, &dir))
        .get("127.0.0.1")
        .unwrap_err();
    assert!(tls_debug(&e).contains("NotValidForName"), "{e:?}");
    assert!(h.join().unwrap().is_none());
}

#[test]
fn an_invalid_server_name_is_refused_when_the_connector_is_made() {
    let _l = lock();
    let s = TlsSettings {
        server_name: Some("not a name".into()),
        ..TlsSettings::default()
    };
    // The system roots may be empty on a build host: the name is checked
    // first, so that the error does not depend on them.
    let e = TlsConnector::new(&s).unwrap_err();
    assert!(e.to_string().contains("server name"), "{e}");
}

#[test]
fn a_url_host_that_is_no_name_is_a_tls_error() {
    let _l = lock();
    let dir = scratch("badhost");
    let ca = root("ca");
    let (addr, _h) = serve(|_| ());
    let c = client(addr, &settings(&ca, &dir));
    let e = c.get("-bad.example").unwrap_err();
    let t = tls_error(&e).unwrap_or_else(|| panic!("not a tls error: {e:?}"));
    assert!(
        matches!(t.downcast_ref::<TlsError>(), Some(TlsError::ServerName(_))),
        "{e:?}"
    );
}

// ---- versions ----

#[test]
fn min_version_13_refuses_a_12_server_and_accepts_a_13_server() {
    let _l = lock();
    let dir = scratch("min13");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let s = TlsSettings {
        min_version: TlsVersion::Tls13,
        ..settings(&ca, &dir)
    };
    let (addr, h) = answer_once(server_config(&srv, ONLY_12, None), b"ok");
    let e = client(addr, &s).get("localhost").unwrap_err();
    assert!(tls_error(&e).is_some(), "{e:?}");
    assert!(h.join().unwrap().is_none());

    let (addr, h) = answer_once(server_config(&srv, BOTH, None), b"ok");
    assert_eq!(client(addr, &s).get("localhost").unwrap(), "ok");
    assert_eq!(h.join().unwrap().unwrap().0, ProtocolVersion::TLSv1_3);
}

// ---- client certificates ----

fn mutual_server(
    ca: &Ca,
    client_ca: &Ca,
    versions: &[&'static SupportedProtocolVersion],
) -> Arc<ServerConfig> {
    let srv = leaf(ca, &["localhost"]);
    server_config(&srv, versions, Some(client_ca))
}

fn client_files(dir: &Path, cl: &Leaf, key_pem: &str) -> TlsSettings {
    TlsSettings {
        client_cert: Some(write(dir, "client.pem", &cl.pem)),
        client_key: Some(write(dir, "client.key", key_pem)),
        ..TlsSettings::default()
    }
}

#[test]
fn a_client_certificate_is_accepted() {
    let _l = lock();
    let dir = scratch("client_ok");
    let ca = root("ca");
    let cca = root("client-ca");
    for v in [ONLY_13, ONLY_12] {
        let cfg = mutual_server(&ca, &cca, v);
        let cl = client_leaf(&cca, KeyPair::generate().unwrap());
        let s = TlsSettings {
            ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
            ..client_files(&dir, &cl, &cl.key.serialize_pem())
        };
        let (addr, h) = answer_once(cfg, b"mutual");
        assert_eq!(client(addr, &s).get("localhost").unwrap(), "mutual");
        let (_, had_cert) = h.join().unwrap().unwrap();
        assert!(had_cert);
    }
}

#[test]
fn a_client_certificate_that_is_wanted_and_not_given_fails() {
    let _l = lock();
    let dir = scratch("client_missing");
    let ca = root("ca");
    let cca = root("client-ca");
    for v in [ONLY_13, ONLY_12] {
        let cfg = mutual_server(&ca, &cca, v);
        let (addr, h) = answer_once(cfg, b"mutual");
        let e = client(addr, &settings(&ca, &dir))
            .get("localhost")
            .unwrap_err();
        // TLS 1.3 shows the refusal on the first read, and a reset may come
        // before the alert: any error is a failure, and no body arrives.
        assert!(matches!(e, Error::Other(_) | Error::Io(_)), "{e:?}");
        assert!(h.join().unwrap().is_none());
    }
}

#[test]
fn a_client_certificate_from_a_ca_the_server_does_not_trust_fails() {
    let _l = lock();
    let dir = scratch("client_untrusted");
    let ca = root("ca");
    let cca = root("client-ca");
    let rogue = root("rogue");
    let cfg = mutual_server(&ca, &cca, BOTH);
    let cl = client_leaf(&rogue, KeyPair::generate().unwrap());
    let s = TlsSettings {
        ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
        ..client_files(&dir, &cl, &cl.key.serialize_pem())
    };
    let (addr, h) = answer_once(cfg, b"mutual");
    assert!(client(addr, &s).get("localhost").is_err());
    assert!(h.join().unwrap().is_none());
}

fn openssl(args: &[&str]) {
    let out = Command::new("openssl")
        .args(args)
        .output()
        .expect("openssl");
    assert!(out.status.success(), "openssl {args:?}: {out:?}");
}

/// Client keys in the forms the settings accept: the connector reads
/// PKCS#8, PKCS#1 and SEC1, for the first key of the file.
#[test]
fn client_keys_in_pkcs8_pkcs1_and_sec1_are_accepted() {
    let _l = lock();
    let dir = scratch("key_forms");
    let ca = root("ca");
    let cca = root("client-ca");
    let rsa_pkcs8 = dir.join("rsa8.pem");
    openssl(&[
        "genpkey",
        "-algorithm",
        "RSA",
        "-pkeyopt",
        "rsa_keygen_bits:2048",
        "-out",
        rsa_pkcs8.to_str().unwrap(),
    ]);
    let rsa_pkcs1 = dir.join("rsa1.pem");
    openssl(&[
        "rsa",
        "-traditional",
        "-in",
        rsa_pkcs8.to_str().unwrap(),
        "-out",
        rsa_pkcs1.to_str().unwrap(),
    ]);
    let rsa_pem = fs::read_to_string(&rsa_pkcs8).unwrap();
    let rsa_pair = KeyPair::from_pem_and_sign_algo(&rsa_pem, &PKCS_RSA_SHA256).unwrap();

    let ec = KeyPair::generate().unwrap();
    let ec_pkcs8 = write(&dir, "ec8.pem", ec.serialize_pem());
    let ec_sec1 = dir.join("ec1.pem");
    openssl(&[
        "pkey",
        "-traditional",
        "-in",
        ec_pkcs8.to_str().unwrap(),
        "-out",
        ec_sec1.to_str().unwrap(),
    ]);
    let ed = KeyPair::generate_for(&PKCS_ED25519).unwrap();
    let p384 = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();

    let cases: Vec<(&str, KeyPair, String)> = vec![
        ("rsa pkcs8", rsa_pair, rsa_pem.clone()),
        (
            "rsa pkcs1",
            KeyPair::from_pem_and_sign_algo(&rsa_pem, &PKCS_RSA_SHA256).unwrap(),
            fs::read_to_string(&rsa_pkcs1).unwrap(),
        ),
        (
            "ec pkcs8",
            ec.clone_for_test(),
            fs::read_to_string(&ec_pkcs8).unwrap(),
        ),
        (
            "ec sec1",
            ec.clone_for_test(),
            fs::read_to_string(&ec_sec1).unwrap(),
        ),
        ("ed25519", ed.clone_for_test(), ed.serialize_pem()),
        ("p384", p384.clone_for_test(), p384.serialize_pem()),
    ];
    for (name, pair, key_pem) in cases {
        let cl = client_leaf(&cca, pair);
        // A key before another key and a certificate in one file: the first
        // key is the one used.
        let combined = format!("{}{key_pem}{}", cl.pem, ec_extra());
        let s = TlsSettings {
            ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
            client_cert: Some(write(&dir, "both.pem", &combined)),
            client_key: Some(dir.join("both.pem")),
            ..TlsSettings::default()
        };
        let cfg = mutual_server(&ca, &cca, BOTH);
        let (addr, h) = answer_once(cfg, b"mutual");
        assert_eq!(
            client(addr, &s).get("localhost").unwrap(),
            "mutual",
            "{name}"
        );
        assert!(h.join().unwrap().unwrap().1, "{name}");
    }
}

/// A second, unrelated key that follows the first in a file.
fn ec_extra() -> String {
    KeyPair::generate().unwrap().serialize_pem()
}

trait CloneForTest {
    fn clone_for_test(&self) -> KeyPair;
}

impl CloneForTest for KeyPair {
    fn clone_for_test(&self) -> KeyPair {
        KeyPair::try_from(self.serialized_der()).unwrap()
    }
}

#[test]
fn a_key_that_does_not_match_the_certificate_is_a_tls_error() {
    let _l = lock();
    let dir = scratch("mismatch");
    let cca = root("client-ca");
    let rsa_pkcs8 = dir.join("rsa8.pem");
    openssl(&[
        "genpkey",
        "-algorithm",
        "RSA",
        "-pkeyopt",
        "rsa_keygen_bits:2048",
        "-out",
        rsa_pkcs8.to_str().unwrap(),
    ]);
    let rsa_pem = fs::read_to_string(&rsa_pkcs8).unwrap();
    let keys: Vec<(&str, String)> = vec![
        ("p256", KeyPair::generate().unwrap().serialize_pem()),
        (
            "p384",
            KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)
                .unwrap()
                .serialize_pem(),
        ),
        (
            "ed25519",
            KeyPair::generate_for(&PKCS_ED25519)
                .unwrap()
                .serialize_pem(),
        ),
        ("rsa", rsa_pem),
    ];
    let cert_keys = [
        KeyPair::generate().unwrap(),
        KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap(),
        KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap(),
        KeyPair::generate_for(&PKCS_ED25519).unwrap(),
    ];
    for (name, key_pem) in &keys {
        for ck in &cert_keys {
            let cl = client_leaf(&cca, ck.clone_for_test());
            let s = client_files(&dir, &cl, key_pem);
            let ca = root("ca");
            let s = TlsSettings {
                ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
                ..s
            };
            let e = TlsConnector::new(&s).expect_err(name);
            assert!(
                matches!(
                    e,
                    TlsError::ClientIdentity(rustls::Error::InconsistentKeys(_))
                ),
                "{name}: {e:?}"
            );
        }
    }
}

#[test]
fn broken_pem_files_are_tls_errors() {
    let _l = lock();
    let dir = scratch("broken");
    let ca = root("ca");
    let cl = client_leaf(&ca, KeyPair::generate().unwrap());
    let key = cl.key.serialize_pem();
    let good_cert = write(&dir, "cert.pem", &cl.pem);
    let good_key = write(&dir, "key.pem", &key);
    let good_ca = write(&dir, "ca.pem", &ca.pem);
    let empty = write(&dir, "empty.pem", "");
    let text = write(&dir, "text.pem", "no pem here\n");
    let bad_cert = write(
        &dir,
        "badcert.pem",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    );
    let bad_base64 = write(
        &dir,
        "b64.pem",
        "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
    );
    let truncated = write(&dir, "trunc.pem", "-----BEGIN CERTIFICATE-----\nAAAA\n");
    let cert_as_key = write(&dir, "certkey.pem", &cl.pem);
    let bad_key = write(
        &dir,
        "badkey.pem",
        "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
    );
    let missing = dir.join("missing.pem");

    let tls = |ca: Option<&Path>, c: Option<&Path>, k: Option<&Path>| TlsSettings {
        ca_file: ca.map(Path::to_path_buf),
        client_cert: c.map(Path::to_path_buf),
        client_key: k.map(Path::to_path_buf),
        ..TlsSettings::default()
    };
    let cases: Vec<(&str, TlsSettings)> = vec![
        ("ca empty", tls(Some(&empty), None, None)),
        ("ca text", tls(Some(&text), None, None)),
        ("ca junk cert", tls(Some(&bad_cert), None, None)),
        ("ca bad base64", tls(Some(&bad_base64), None, None)),
        ("ca truncated", tls(Some(&truncated), None, None)),
        ("ca missing", tls(Some(&missing), None, None)),
        ("ca is a directory", tls(Some(&dir), None, None)),
        (
            "cert empty",
            tls(Some(&good_ca), Some(&empty), Some(&good_key)),
        ),
        (
            "cert text",
            tls(Some(&good_ca), Some(&text), Some(&good_key)),
        ),
        (
            "cert junk",
            tls(Some(&good_ca), Some(&bad_cert), Some(&good_key)),
        ),
        (
            "cert missing",
            tls(Some(&good_ca), Some(&missing), Some(&good_key)),
        ),
        (
            "key empty",
            tls(Some(&good_ca), Some(&good_cert), Some(&empty)),
        ),
        (
            "key text",
            tls(Some(&good_ca), Some(&good_cert), Some(&text)),
        ),
        (
            "key is a cert",
            tls(Some(&good_ca), Some(&good_cert), Some(&cert_as_key)),
        ),
        (
            "key junk",
            tls(Some(&good_ca), Some(&good_cert), Some(&bad_key)),
        ),
        (
            "key missing",
            tls(Some(&good_ca), Some(&good_cert), Some(&missing)),
        ),
        (
            "cert without key",
            tls(Some(&good_ca), Some(&good_cert), None),
        ),
        (
            "key without cert",
            tls(Some(&good_ca), None, Some(&good_key)),
        ),
    ];
    for (name, s) in cases {
        let e = TlsConnector::new(&s).expect_err(name);
        assert!(!e.to_string().is_empty(), "{name}");
    }
    // And the good set is good.
    TlsConnector::new(&tls(Some(&good_ca), Some(&good_cert), Some(&good_key))).unwrap();
}

#[test]
fn errors_and_debug_output_carry_no_key_material() {
    let _l = lock();
    let dir = scratch("secret");
    let ca = root("ca");
    let cl = client_leaf(&ca, KeyPair::generate().unwrap());
    let secret = "SECRETKEYMATERIAL0123456789";
    let key = write(
        &dir,
        "key.pem",
        format!("-----BEGIN PRIVATE KEY-----\n{secret}\n-----END PRIVATE KEY-----\n"),
    );
    let s = TlsSettings {
        ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
        client_cert: Some(write(&dir, "cert.pem", &cl.pem)),
        client_key: Some(key),
        ..TlsSettings::default()
    };
    let e = TlsConnector::new(&s).unwrap_err();
    assert!(!format!("{e} {e:?}").contains(secret));
    // A good key is not in the Debug output of the connector either.
    let good = TlsSettings {
        client_key: Some(write(&dir, "good.pem", cl.key.serialize_pem())),
        ..s
    };
    let c = TlsConnector::new(&good).unwrap();
    let b64: String = cl
        .key
        .serialize_pem()
        .lines()
        .nth(1)
        .unwrap()
        .chars()
        .take(20)
        .collect();
    assert!(!format!("{c:?}").contains(&b64));
}

// ---- data ----

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

#[test]
fn a_megabyte_goes_each_way() {
    let _l = lock();
    let dir = scratch("megabyte");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    for v in [ONLY_13, ONLY_12] {
        let cfg = server_config(&srv, v, None);
        let (addr, h) = serve(move |stream| {
            let mut s = handshake(stream, &cfg).unwrap();
            let (head, body) = read_request(&mut s).unwrap();
            assert!(head.starts_with("POST "));
            respond(&mut s, &pattern(1 << 20)).unwrap();
            close(&mut s);
            body
        });
        let c = client(addr, &settings(&ca, &dir));
        let data = pattern(1 << 20);
        let mut r = c.agent.post(c.url("localhost")).send(&data[..]).unwrap();
        let got = r.body_mut().read_to_vec().unwrap();
        assert_eq!(got, data);
        assert_eq!(h.join().unwrap(), data);
    }
}

#[test]
fn a_connection_is_reused_for_the_next_request() {
    let _l = lock();
    let dir = scratch("reuse");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        for i in 0..3 {
            read_request(&mut s).unwrap();
            respond(&mut s, format!("n{i}").as_bytes()).unwrap();
        }
        close(&mut s);
    });
    let c = client(addr, &settings(&ca, &dir));
    for i in 0..3 {
        assert_eq!(c.get("localhost").unwrap(), format!("n{i}"));
    }
    h.join().unwrap();
}

#[test]
fn a_body_cut_off_without_close_notify_is_an_error() {
    let _l = lock();
    let dir = scratch("truncated");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    for v in [ONLY_13, ONLY_12] {
        let cfg = server_config(&srv, v, None);
        let (addr, h) = serve(move |stream| {
            let mut s = handshake(stream, &cfg).unwrap();
            read_request(&mut s).unwrap();
            // 100 bytes announced, 10 sent, and the socket goes with no
            // close_notify.
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789")
                .unwrap();
            s.flush().unwrap();
            drop(s);
        });
        let c = client(addr, &settings(&ca, &dir));
        let mut r = c.agent.get(c.url("localhost")).call().unwrap();
        let e = r.body_mut().read_to_vec().unwrap_err();
        // rustls reports the end without close_notify as an unexpected end
        // of file; it is the source of the error, whose own kind is not one
        // that ureq reads as the end of a body.
        let Error::Io(io) = &e else { panic!("{e:?}") };
        let source = io.get_ref().and_then(|s| s.downcast_ref::<io::Error>());
        assert_eq!(
            source.map(io::Error::kind),
            Some(io::ErrorKind::UnexpectedEof),
            "{e:?}"
        );
        h.join().unwrap();
    }
}

/// A server that takes `n` connections, one after the other, and runs `f`
/// with the number of each on its own thread, so that an earlier connection
/// stays open while a later one is served. A thread ends with its client.
fn serve_conns(
    n: usize,
    f: impl Fn(usize, TcpStream) + Send + Sync + 'static,
) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let f = Arc::new(f);
    let handle = thread::spawn(move || {
        let mut threads = Vec::new();
        for i in 0..n {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(20)))
                .unwrap();
            let f = f.clone();
            threads.push(thread::spawn(move || f(i, stream)));
        }
        for t in threads {
            t.join().unwrap();
        }
    });
    (addr, handle)
}

/// Waits until the client ends the connection.
fn until_closed(s: &mut Tls) {
    let mut buf = [0_u8; 256];
    while s.read(&mut buf).is_ok_and(|n| n > 0) {}
}

/// Two requests on a client; the server (`first`, run on the first
/// connection after it read the request) answers and leaves something on it
/// that is not an answer to a request. The second request must get its own answer, on a
/// new connection.
fn second_request_gets_its_own_answer(
    versions: &[&'static SupportedProtocolVersion],
    dir: &str,
    first: fn(&mut Tls),
) {
    second_request_of(Config::builder(), versions, dir, first);
}

/// [`second_request_gets_its_own_answer`] for a client with this `config`.
fn second_request_of(
    config: ConfigBuilder<AgentScope>,
    versions: &[&'static SupportedProtocolVersion],
    dir: &str,
    first: fn(&mut Tls),
) {
    let dir = scratch(dir);
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, versions, None);
    let (addr, h) = serve_conns(2, move |i, stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        read_request(&mut s).unwrap();
        if i == 0 {
            first(&mut s);
        } else {
            respond(&mut s, b"second").unwrap();
        }
        until_closed(&mut s);
    });
    let c = client_of(addr, &settings(&ca, &dir), config).unwrap();
    assert_eq!(c.get("localhost").unwrap(), "first");
    // The server's thread of the first connection may still be writing.
    thread::sleep(Duration::from_millis(100));
    assert_eq!(c.get("localhost").unwrap(), "second");
    drop(c);
    h.join().unwrap();
}

#[test]
fn an_unsolicited_second_answer_is_not_the_answer_to_the_next_request() {
    let _l = lock();
    for (name, v) in [("stale13", ONLY_13), ("stale12", ONLY_12)] {
        second_request_gets_its_own_answer(v, name, |s| {
            // In one write, so that it arrives with the first answer.
            s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfirst\
                  HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nSTALE",
            )
            .unwrap();
            s.flush().unwrap();
        });
    }
}

#[test]
fn ten_thousand_filler_bytes_after_an_answer_end_the_connection() {
    let _l = lock();
    for (name, v) in [("filler13", ONLY_13), ("filler12", ONLY_12)] {
        second_request_gets_its_own_answer(v, name, |s| {
            let mut data = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfirst".to_vec();
            data.extend_from_slice(&[b'x'; 10_000]);
            s.write_all(&data).unwrap();
            s.flush().unwrap();
        });
    }
}

/// The stale answer is in records of its own that came with the first one,
/// and is longer than what rustls reads at a time: some of it is in the input
/// of the transport below, and nowhere else. The two tests above have all of
/// it in the input of the TLS transport, which ureq looks at itself.
#[test]
fn a_stale_answer_in_the_input_of_the_socket_is_not_the_next_one() {
    let _l = lock();
    for (name, v) in [("below13", ONLY_13), ("below12", ONLY_12)] {
        second_request_gets_its_own_answer(v, name, |s| {
            // Both records are sent by the one flush.
            let mut w = s.conn.writer();
            w.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfirst")
                .unwrap();
            let pad = "x".repeat(6000);
            w.write_all(
                format!("HTTP/1.1 200 OK\r\nX-Pad: {pad}\r\nContent-Length: 5\r\n\r\nSTALE")
                    .as_bytes(),
            )
            .unwrap();
            s.flush().unwrap();
        });
    }
}

const FIRST: &str = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfirst";

/// The first answer fills the input buffer of the TLS transport to the byte,
/// so that the stale one of the same record stays in rustls, decrypted.
#[test]
fn a_stale_answer_that_rustls_has_decrypted_is_not_the_next_one() {
    let _l = lock();
    for (name, v) in [("plain13", ONLY_13), ("plain12", ONLY_12)] {
        let config = Config::builder().input_buffer_size(FIRST.len());
        second_request_of(config, v, name, |s| {
            s.write_all(format!("{FIRST}{}", FIRST.replace("first", "STALE")).as_bytes())
                .unwrap();
            s.flush().unwrap();
        });
    }
}

#[test]
fn a_close_notify_without_a_fin_ends_the_connection() {
    let _l = lock();
    for (name, v) in [("notify13", ONLY_13), ("notify12", ONLY_12)] {
        second_request_gets_its_own_answer(v, name, |s| {
            respond(s, b"first").unwrap();
            // The socket stays open: only the TLS layer says it is over.
            s.conn.send_close_notify();
            s.conn.complete_io(&mut s.sock).unwrap();
        });
    }
}

/// What the server sends on the first connection once its answer is read.
type Late = fn(&mut Tls);

/// Two requests on a client. The server runs `late` after the client has read
/// the first answer, and the client sends its second request after that: on
/// the same connection if `reused`, else on a new one.
fn idle(cfg: Arc<ServerConfig>, dir: &Path, ca: &Ca, late: Late, reused: bool) {
    idle_of(cfg, dir, ca, reused, move |cfg, stream, read| {
        let mut s = handshake(stream, cfg).unwrap();
        read_request(&mut s).unwrap();
        respond(&mut s, b"first").unwrap();
        read.recv().unwrap();
        late(&mut s);
        s
    });
}

/// [`idle`] for a server that answers the first request in `first`, waits in
/// it until the answer is read, and leaves what it wants on the connection.
fn idle_of(
    cfg: Arc<ServerConfig>,
    dir: &Path,
    ca: &Ca,
    reused: bool,
    first: impl Fn(&Arc<ServerConfig>, TcpStream, &mpsc::Receiver<()>) -> Tls + Send + Sync + 'static,
) {
    let (read_tx, read_rx) = mpsc::channel();
    let (left_tx, left_rx) = mpsc::channel();
    let read_rx = Mutex::new(read_rx);
    // A connection that is not expected is never accepted: the second
    // request then ends with the timeout of the client.
    let (addr, h) = serve_conns(if reused { 1 } else { 2 }, move |i, stream| {
        // So that what is left on the connection is sent at once.
        stream.set_nodelay(true).unwrap();
        if i == 0 {
            let mut s = first(&cfg, stream, &read_rx.lock().unwrap());
            left_tx.send(()).unwrap();
            if reused {
                read_request(&mut s).unwrap();
                respond(&mut s, b"reused").unwrap();
            }
            until_closed(&mut s);
        } else {
            let mut s = handshake(stream, &cfg).unwrap();
            read_request(&mut s).unwrap();
            respond(&mut s, b"new").unwrap();
            until_closed(&mut s);
        }
    });
    let config = Config::builder().timeout_global(Some(scaled(Duration::from_secs(10))));
    let c = client_of(addr, &settings(ca, dir), config).unwrap();
    assert_eq!(c.get("localhost").unwrap(), "first");
    read_tx.send(()).unwrap();
    left_rx.recv().unwrap();
    // It has been written; it arrives.
    thread::sleep(scaled(Duration::from_millis(20)));
    let want = if reused { "reused" } else { "new" };
    assert_eq!(c.get("localhost").unwrap(), want);
    drop(c);
    h.join().unwrap();
}

/// A configuration whose server answers before it has the client's `Finished`,
/// so that its `tickets` session tickets follow the answer.
fn late_tickets(srv: &Leaf, tickets: usize) -> Arc<ServerConfig> {
    let mut cfg = Arc::into_inner(server_config(srv, ONLY_13, None)).unwrap();
    cfg.send_half_rtt_data = true;
    cfg.send_tls13_tickets = tickets;
    Arc::new(cfg)
}

/// Such a server: it has answered, and waits for the client's `Finished`.
fn answer_early(cfg: &Arc<ServerConfig>, stream: &mut TcpStream) -> ServerConnection {
    let mut conn = ServerConnection::new(cfg.clone()).unwrap();
    while !conn.wants_write() {
        conn.read_tls(stream).unwrap();
        conn.process_new_packets().unwrap();
    }
    conn.writer().write_all(FIRST.as_bytes()).unwrap();
    while conn.wants_write() {
        conn.write_tls(stream).unwrap();
    }
    assert!(conn.is_handshaking());
    conn
}

/// The end of its handshake. Returns the records of its tickets, which were
/// not sent.
fn end_handshake(conn: &mut ServerConnection, stream: &mut TcpStream) -> Vec<u8> {
    while conn.is_handshaking() {
        conn.read_tls(stream).unwrap();
        conn.process_new_packets().unwrap();
    }
    let mut tickets = Vec::new();
    while conn.wants_write() {
        conn.write_tls(&mut tickets).unwrap();
    }
    tickets
}

/// The first request of such a server: the answer, then, once it is read, the
/// end of the handshake with the tickets, then `late`.
fn idle_tickets(dir: &str, tickets: usize, late: Late, reused: bool) {
    let dir = scratch(dir);
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = late_tickets(&srv, tickets);
    idle_of(cfg, &dir, &ca, reused, move |cfg, mut stream, read| {
        let mut conn = answer_early(cfg, &mut stream);
        read.recv().unwrap();
        while conn.is_handshaking() {
            conn.complete_io(&mut stream).unwrap();
        }
        while conn.wants_write() {
            conn.write_tls(&mut stream).unwrap();
        }
        let mut s = StreamOwned::new(conn, stream);
        read_request(&mut s).unwrap();
        late(&mut s);
        s
    });
}

fn nothing(_: &mut Tls) {}

fn key_update(s: &mut Tls) {
    s.conn.refresh_traffic_keys().unwrap();
    while s.conn.wants_write() {
        s.conn.write_tls(&mut s.sock).unwrap();
    }
}

fn unsolicited(s: &mut Tls) {
    respond(s, b"STALE").unwrap();
}

fn close_notify(s: &mut Tls) {
    // The socket stays open.
    close(s);
}

fn fin(s: &mut Tls) {
    s.sock.shutdown(std::net::Shutdown::Write).unwrap();
}

fn garbage(s: &mut Tls) {
    s.sock.write_all(b"this is no TLS record at all").unwrap();
}

/// A whole record that does not decrypt.
fn forged(s: &mut Tls) {
    let mut record = vec![23, 3, 3, 0, 40];
    record.extend_from_slice(&[7; 40]);
    s.sock.write_all(&record).unwrap();
}

/// The start of a record whose rest does not come.
fn half_record(s: &mut Tls) {
    s.sock.write_all(&[23, 3, 3, 0, 40, 1, 2, 3]).unwrap();
}

fn half_header(s: &mut Tls) {
    s.sock.write_all(&[23, 3]).unwrap();
}

/// A server, its configuration for `versions`, and the second request of a
/// client after `late`.
fn idle_with(versions: &[&'static SupportedProtocolVersion], dir: &str, late: Late, reused: bool) {
    let dir = scratch(dir);
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    idle(server_config(&srv, versions, None), &dir, &ca, late, reused);
}

#[test]
fn a_connection_with_late_session_tickets_is_reused() {
    let _l = lock();
    for tickets in [1, 2, 8] {
        idle_tickets("late-tickets", tickets, nothing, true);
    }
}

#[test]
fn a_connection_with_a_late_key_update_is_reused() {
    let _l = lock();
    idle_with(ONLY_13, "late-update", key_update, true);
    let three: Late = |s| (0..3).for_each(|_| key_update(s));
    idle_with(ONLY_13, "late-updates", three, true);
    idle_tickets("late-ticket-update", 2, key_update, true);
}

#[test]
fn a_connection_with_a_key_update_in_parts_is_reused_once_it_is_whole() {
    let _l = lock();
    idle_with(
        ONLY_13,
        "late-update-parts",
        |s| {
            s.conn.refresh_traffic_keys().unwrap();
            let mut record = Vec::new();
            while s.conn.wants_write() {
                s.conn.write_tls(&mut record).unwrap();
            }
            for part in record.chunks(3) {
                s.sock.write_all(part).unwrap();
            }
        },
        true,
    );
}

#[test]
fn what_is_no_ticket_or_key_update_on_an_idle_connection_ends_it() {
    let _l = lock();
    let cases: [(&str, Late); 7] = [
        ("unsolicited", unsolicited),
        ("close-notify", close_notify),
        ("fin", fin),
        ("garbage", garbage),
        ("forged", forged),
        ("half-record", half_record),
        ("half-header", half_header),
    ];
    for (name, late) in cases {
        for (v, versions) in [("13", ONLY_13), ("12", ONLY_12)] {
            idle_with(versions, &format!("late-{name}{v}"), late, false);
        }
        // After a ticket, which alone would not end it.
        idle_tickets(&format!("late-ticket-{name}"), 1, late, false);
    }
}

#[test]
fn a_key_update_does_not_hide_what_follows_it() {
    let _l = lock();
    let cases: [(&str, Late); 3] = [
        ("data", |s| {
            key_update(s);
            unsolicited(s);
        }),
        ("notify", |s| {
            key_update(s);
            close_notify(s);
        }),
        ("half", |s| {
            key_update(s);
            half_record(s);
        }),
    ];
    for (name, late) in cases {
        idle_with(ONLY_13, &format!("update-{name}"), late, false);
    }
}

/// The records of a server, made here: the one of rustls sends neither a
/// `HelloRequest` nor a warning on a connection that goes on, nor data before
/// the rest of a handshake message.
struct Records {
    encrypter: Box<dyn MessageEncrypter>,
    seq: u64,
}

impl Records {
    /// Goes on where `conn` is. Its configuration allows the extraction.
    fn after(conn: ServerConnection) -> Self {
        let suite = conn.negotiated_cipher_suite().unwrap();
        let (seq, secrets) = conn.dangerous_extract_secrets().unwrap().tx;
        let ConnectionTrafficSecrets::Aes256Gcm { key, iv } = secrets else {
            panic!("not AES-256-GCM")
        };
        let encrypter = match suite {
            SupportedCipherSuite::Tls12(suite) => {
                let (fixed, explicit) = iv.as_ref().split_at(4);
                suite.aead_alg.encrypter(key, fixed, explicit)
            }
            SupportedCipherSuite::Tls13(suite) => suite.aead_alg.encrypter(key, iv),
        };
        Self { encrypter, seq }
    }

    fn record(&mut self, typ: ContentType, payload: &[u8]) -> Vec<u8> {
        let message = OutboundPlainMessage {
            typ,
            version: ProtocolVersion::TLSv1_2,
            payload: OutboundChunks::Single(payload),
        };
        let record = self.encrypter.encrypt(message, self.seq).unwrap();
        self.seq += 1;
        record.encode()
    }
}

/// rustls ignores the one and refuses the other with a warning of its own, so
/// that only `is_open` can tell that the connection is not idle.
#[test]
fn what_tls12_ignores_on_an_idle_connection_ends_it() {
    let _l = lock();
    const WARNING: (ContentType, &[u8]) = (ContentType::Alert, &[1, 90]);
    const HELLO_REQUEST: (ContentType, &[u8]) = (ContentType::Handshake, &[0; 4]);
    for (name, (typ, payload)) in [("warning", WARNING), ("hello-request", HELLO_REQUEST)] {
        let dir = scratch(&format!("late12-{name}"));
        let ca = root("ca");
        let srv = leaf(&ca, &["localhost"]);
        let mut cfg = Arc::into_inner(server_config(&srv, ONLY_12, None)).unwrap();
        cfg.enable_secret_extraction = true;
        idle_of(Arc::new(cfg), &dir, &ca, false, move |cfg, stream, read| {
            let mut s = handshake(stream, cfg).unwrap();
            read_request(&mut s).unwrap();
            let StreamOwned { conn, mut sock } = s;
            let mut records = Records::after(conn);
            // The client takes these records: a warning before the answer
            // does not disturb it.
            let (warning, text) = WARNING;
            let mut answer = records.record(warning, text);
            answer.extend(records.record(ContentType::ApplicationData, FIRST.as_bytes()));
            sock.write_all(&answer).unwrap();
            read.recv().unwrap();
            sock.write_all(&records.record(typ, payload)).unwrap();
            // Only its socket is used from here on.
            StreamOwned::new(ServerConnection::new(cfg.clone()).unwrap(), sock)
        });
    }
}

/// A ticket that arrives in two parts, the second one after the next request.
/// Cut inside a record, it ends the connection; between two records, it does
/// not show, and the answer is read behind the rest.
#[test]
fn a_session_ticket_in_parts_ends_the_connection_unless_it_is_cut_between_records() {
    let _l = lock();
    for inside in [true, false] {
        let dir = scratch("late-ticket-parts");
        let ca = root("ca");
        let srv = leaf(&ca, &["localhost"]);
        let mut cfg = Arc::into_inner(late_tickets(&srv, 1)).unwrap();
        // The ticket takes more than one record of this size.
        cfg.max_fragment_size = Some(64);
        let cfg = Arc::new(cfg);
        let (read_tx, read_rx) = mpsc::channel();
        let (left_tx, left_rx) = mpsc::channel();
        let read_rx = Mutex::new(read_rx);
        let (addr, h) = serve_conns(if inside { 2 } else { 1 }, move |i, mut stream| {
            stream.set_nodelay(true).unwrap();
            if i == 1 {
                let mut s = handshake(stream, &cfg).unwrap();
                read_request(&mut s).unwrap();
                respond(&mut s, b"new").unwrap();
                until_closed(&mut s);
                return;
            }
            let mut conn = answer_early(&cfg, &mut stream);
            read_rx.lock().unwrap().recv().unwrap();
            let ticket = end_handshake(&mut conn, &mut stream);
            let first = 5 + usize::from(u16::from_be_bytes([ticket[3], ticket[4]]));
            assert!(ticket.len() > first + 5, "one record");
            let (now, later) = ticket.split_at(if inside { first + 7 } else { first });
            let mut s = StreamOwned::new(conn, stream);
            read_request(&mut s).unwrap();
            s.sock.write_all(now).unwrap();
            left_tx.send(()).unwrap();
            if inside {
                until_closed(&mut s);
                return;
            }
            read_request(&mut s).unwrap();
            s.sock.write_all(later).unwrap();
            respond(&mut s, b"reused").unwrap();
            until_closed(&mut s);
        });
        let config = Config::builder().timeout_global(Some(scaled(Duration::from_secs(10))));
        let c = client_of(addr, &settings(&ca, &dir), config).unwrap();
        assert_eq!(c.get("localhost").unwrap(), "first");
        read_tx.send(()).unwrap();
        left_rx.recv().unwrap();
        // It has been written; it arrives.
        thread::sleep(scaled(Duration::from_millis(20)));
        let want = if inside { "new" } else { "reused" };
        assert_eq!(c.get("localhost").unwrap(), want);
        drop(c);
        h.join().unwrap();
    }
}

/// A ticket cut between two records is safe because rustls takes no data
/// before the rest: it fails the read, and nothing of the data is an answer.
#[test]
fn data_before_the_rest_of_a_session_ticket_fails_the_read() {
    let _l = lock();
    let dir = scratch("late-ticket-interleaved");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    // With the rest of the ticket the same data is the answer.
    for rest in [true, false] {
        let mut cfg = Arc::into_inner(late_tickets(&srv, 1)).unwrap();
        cfg.max_fragment_size = Some(64);
        cfg.enable_secret_extraction = true;
        let cfg = Arc::new(cfg);
        let (read_tx, read_rx) = mpsc::channel::<()>();
        let (left_tx, left_rx) = mpsc::channel();
        let read_rx = Mutex::new(read_rx);
        let (addr, h) = serve_conns(1, move |_, mut stream| {
            stream.set_nodelay(true).unwrap();
            let mut conn = answer_early(&cfg, &mut stream);
            read_rx.lock().unwrap().recv().unwrap();
            let ticket = end_handshake(&mut conn, &mut stream);
            let mut ends = Vec::new();
            let mut end = 0;
            while end < ticket.len() {
                end += 5 + usize::from(u16::from_be_bytes([ticket[end + 3], ticket[end + 4]]));
                ends.push(end);
            }
            assert!(ends.len() > 1, "one record");
            let mut s = StreamOwned::new(conn, stream);
            read_request(&mut s).unwrap();
            s.sock.write_all(&ticket[..ends[0]]).unwrap();
            left_tx.send(()).unwrap();
            read_request(&mut s).unwrap();
            let StreamOwned { conn, mut sock } = s;
            let mut records = Records::after(conn);
            if rest {
                sock.write_all(&ticket[ends[0]..]).unwrap();
            } else {
                // In place of the records of the rest.
                records.seq -= u64::try_from(ends.len() - 1).unwrap();
            }
            let answer = FIRST.replace("first", "other");
            let data = records.record(ContentType::ApplicationData, answer.as_bytes());
            sock.write_all(&data).unwrap();
            // Until the client closes.
            while sock.read(&mut [0; 256]).is_ok_and(|n| n > 0) {}
        });
        let config = Config::builder().timeout_global(Some(scaled(Duration::from_secs(10))));
        let c = client_of(addr, &settings(&ca, &dir), config).unwrap();
        assert_eq!(c.get("localhost").unwrap(), "first");
        read_tx.send(()).unwrap();
        left_rx.recv().unwrap();
        // It has been written; it arrives.
        thread::sleep(scaled(Duration::from_millis(20)));
        match c.get("localhost") {
            Ok(text) if rest => assert_eq!(text, "other"),
            Err(e) if !rest => {
                let text = tls_debug(&e);
                assert!(
                    text.contains("MessageInterleavedWithHandshakeMessage"),
                    "{text}"
                );
            }
            other => panic!("{other:?}"),
        }
        drop(c);
        h.join().unwrap();
    }
}

/// A transport that forgets that a request on it was cut short, and calls
/// itself open.
#[derive(Debug)]
struct Forgetful<In>(In);

impl<In: SendSome> Connector<In> for Forgetful<()> {
    type Out = Forgetful<In>;

    fn connect(
        &self,
        _: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, Error> {
        Ok(chained.map(Forgetful))
    }
}

impl<In: SendSome> Transport for Forgetful<In> {
    fn buffers(&mut self) -> &mut dyn Buffers {
        self.0.buffers()
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        self.0.transmit_output(amount, timeout)
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        self.0.await_input(timeout)
    }

    fn is_open(&mut self) -> bool {
        true
    }
}

impl<In: SendSome> SendSome for Forgetful<In> {
    fn send_some(&mut self, data: &[u8], watch: bool, timeout: NextTimeout) -> Result<Sent, Error> {
        self.0.send_some(data, watch, timeout)
    }

    fn discard_output(&mut self) {}

    fn receive_now(&mut self, max: usize) -> Result<Received, Error> {
        self.0.receive_now(max)
    }
}

/// The TLS layer knows by itself that a request on it was cut short, whatever
/// the transport below says.
#[test]
fn a_connection_on_which_a_request_was_cut_short_is_not_reused() {
    let _l = lock();
    for (name, v) in [("cut13", ONLY_13), ("cut12", ONLY_12)] {
        let dir = scratch(name);
        let ca = root("ca");
        let srv = leaf(&ca, &["localhost"]);
        let cfg = server_config(&srv, v, None);
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let done_rx = Mutex::new(done_rx);
        let (addr, h) = serve_conns(2, move |i, stream| {
            let mut s = handshake(stream, &cfg).unwrap();
            if i == 0 {
                // The start of the request, and no more until the client is
                // done.
                assert!(s.read(&mut [0; 64]).unwrap() > 0);
                respond(&mut s, b"first").unwrap();
                let _ = done_rx.lock().unwrap().recv();
            } else {
                read_request(&mut s).unwrap();
                respond(&mut s, b"new").unwrap();
                until_closed(&mut s);
            }
        });
        let sock = SocketConnector::new(Arc::new(TestWait::new().unwrap()));
        let config = Config::builder()
            .timeout_global(Some(scaled(Duration::from_secs(10))))
            .proxy(None)
            .build();
        let tls = TlsConnector::new(&settings(&ca, &dir)).unwrap();
        let agent = Agent::with_parts(config, sock.chain(Forgetful(())).chain(tls), Fixed(addr));
        let url = format!("https://localhost:{}/", addr.port());
        // More than the buffers of a connection hold.
        let mut r = agent.post(&url).send(&vec![0; 16 << 20][..]).unwrap();
        assert_eq!(r.body_mut().read_to_string().unwrap(), "first");
        let mut r = agent.get(&url).call().unwrap();
        assert_eq!(r.body_mut().read_to_string().unwrap(), "new");
        drop(agent);
        drop(done_tx);
        h.join().unwrap();
    }
}

/// Tickets above what is read on an idle connection.
#[test]
fn a_flood_of_session_tickets_ends_the_connection() {
    let _l = lock();
    idle_tickets("late-flood", 300, nothing, false);
}

/// rustls refuses more than 32 of them without data in between.
#[test]
fn a_flood_of_key_updates_ends_the_connection() {
    let _l = lock();
    idle_with(
        ONLY_13,
        "late-update-flood",
        |s| (0..33).for_each(|_| key_update(s)),
        false,
    );
}

/// The half record comes with the answer, so that rustls already holds it
/// and the socket has nothing.
#[test]
fn half_a_record_behind_the_answer_ends_the_connection() {
    let _l = lock();
    for (name, v) in [("half13", ONLY_13), ("half12", ONLY_12)] {
        for half in [&[23, 3][..], &[23, 3, 3, 0, 40, 1, 2, 3][..]] {
            let dir = scratch(name);
            let ca = root("ca");
            let srv = leaf(&ca, &["localhost"]);
            let cfg = server_config(&srv, v, None);
            idle_of(cfg, &dir, &ca, false, move |cfg, stream, read| {
                let mut s = handshake(stream, cfg).unwrap();
                read_request(&mut s).unwrap();
                s.conn.writer().write_all(FIRST.as_bytes()).unwrap();
                let mut bytes = Vec::new();
                while s.conn.wants_write() {
                    s.conn.write_tls(&mut bytes).unwrap();
                }
                bytes.extend_from_slice(half);
                s.sock.write_all(&bytes).unwrap();
                read.recv().unwrap();
                s
            });
        }
    }
}

/// A response with no length and `Connection: close`: it ends where the
/// connection does.
fn close_delimited(
    versions: &[&'static SupportedProtocolVersion],
    dir: &str,
    notify: bool,
) -> Result<Vec<u8>, Error> {
    let dir = scratch(dir);
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, versions, None);
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        read_request(&mut s).unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nabc")
            .unwrap();
        s.flush().unwrap();
        if notify {
            close(&mut s);
        }
        drop(s);
    });
    let c = client(addr, &settings(&ca, &dir));
    let mut r = c.agent.get(c.url("localhost")).call().unwrap();
    let body = r.body_mut().read_to_vec();
    h.join().unwrap();
    body
}

#[test]
fn a_close_delimited_body_ends_at_close_notify() {
    let _l = lock();
    for (name, v) in [("cd13", ONLY_13), ("cd12", ONLY_12)] {
        assert_eq!(close_delimited(v, name, true).unwrap(), b"abc");
    }
}

#[test]
fn a_close_delimited_body_without_close_notify_is_an_error() {
    let _l = lock();
    for (name, v) in [("cut13", ONLY_13), ("cut12", ONLY_12)] {
        let e = close_delimited(v, name, false).unwrap_err();
        // Not `UnexpectedEof`, which ureq reads as the end of a body.
        let Error::Io(io) = &e else { panic!("{e:?}") };
        assert_eq!(io.kind(), io::ErrorKind::Other, "{e:?}");
        let source = io.get_ref().and_then(|s| s.downcast_ref::<io::Error>());
        assert_eq!(
            source.map(io::Error::kind),
            Some(io::ErrorKind::UnexpectedEof),
            "{e:?}"
        );
    }
}

#[test]
fn a_response_cut_off_before_its_head_is_an_error() {
    let _l = lock();
    let dir = scratch("head_cut");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        read_request(&mut s).unwrap();
        drop(s);
    });
    let c = client(addr, &settings(&ca, &dir));
    assert!(c.get("localhost").is_err());
    h.join().unwrap();
}

// ---- shutdown and timeouts ----

/// Calls `request_shutdown` after `after` and sends the instant of the call.
fn shutdown_later(wait: &Arc<TestWait>, after: Duration) -> mpsc::Receiver<Instant> {
    let (tx, rx) = mpsc::channel();
    let wait = wait.clone();
    thread::spawn(move || {
        thread::sleep(after);
        let asked = Instant::now();
        let _ = tx.send(asked);
        wait.request_shutdown();
    });
    rx
}

#[test]
fn a_shutdown_ends_a_stalled_handshake_at_once() {
    let _l = lock();
    let dir = scratch("stall_hs");
    let ca = root("ca");
    let (addr, h) = serve(|stream| {
        thread::sleep(Duration::from_secs(2));
        drop(stream);
    });
    let c = client(addr, &settings(&ca, &dir));
    let asked = shutdown_later(&c.wait, Duration::from_millis(150));
    let e = c.get("localhost").unwrap_err();
    let ended = Instant::now();
    let asked = asked.recv().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(
        ended.duration_since(asked) < within(Duration::from_millis(20)),
        "{:?}",
        ended.duration_since(asked)
    );
    h.join().unwrap();
}

#[test]
fn a_shutdown_is_ignored_in_mode_ignore_and_the_handshake_finishes() {
    let _l = lock();
    let dir = scratch("ignore_hs");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        thread::sleep(Duration::from_millis(400));
        let mut s = handshake(stream, &cfg).unwrap();
        read_request(&mut s).unwrap();
        respond(&mut s, b"late").unwrap();
        close(&mut s);
    });
    let c = client(addr, &settings(&ca, &dir));
    c.mode.set(Interrupt::Ignore);
    let _asked = shutdown_later(&c.wait, Duration::from_millis(100));
    assert_eq!(c.get("localhost").unwrap(), "late");
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_wait_for_the_response_at_once() {
    let _l = lock();
    let dir = scratch("stall_resp");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        let _ = read_request(&mut s);
        thread::sleep(Duration::from_secs(2));
    });
    let c = client(addr, &settings(&ca, &dir));
    let asked = shutdown_later(&c.wait, Duration::from_millis(250));
    let e = c.get("localhost").unwrap_err();
    let ended = Instant::now();
    let asked = asked.recv().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(ended.duration_since(asked) < within(Duration::from_millis(20)));
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_stalled_body_at_once() {
    let _l = lock();
    let dir = scratch("stall_body");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        let _ = read_request(&mut s);
        let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n0123456789");
        let _ = s.flush();
        thread::sleep(Duration::from_secs(2));
    });
    let c = client(addr, &settings(&ca, &dir));
    let mut r = c.agent.get(c.url("localhost")).call().unwrap();
    let asked = shutdown_later(&c.wait, Duration::from_millis(150));
    let e = r.body_mut().read_to_vec().unwrap_err();
    let ended = Instant::now();
    let asked = asked.recv().unwrap();
    let interrupted = match &e {
        Error::Io(io) => is_interrupted_io(io),
        other => is_interrupted(other),
    };
    assert!(interrupted, "{e:?}");
    assert!(ended.duration_since(asked) < within(Duration::from_millis(20)));
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_send_that_the_peer_does_not_read() {
    let _l = lock();
    let dir = scratch("stall_send");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let (addr, h) = serve(move |stream| {
        let s = handshake(stream, &cfg).unwrap();
        thread::sleep(Duration::from_secs(2));
        drop(s);
    });
    let c = client(addr, &settings(&ca, &dir));
    let asked = shutdown_later(&c.wait, Duration::from_millis(300));
    let data = vec![7_u8; 48 << 20];
    let e = c
        .agent
        .post(c.url("localhost"))
        .send(&data[..])
        .unwrap_err();
    let ended = Instant::now();
    let asked = asked.recv().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(ended.duration_since(asked) < within(Duration::from_millis(20)));
    h.join().unwrap();
}

/// Waits until `done` is set, or `at_most` has passed.
fn silent_until(done: &AtomicBool, at_most: Duration) {
    let start = Instant::now();
    while !done.load(Ordering::SeqCst) && start.elapsed() < at_most {
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_stalled_handshake_ends_with_a_timeout() {
    let _l = lock();
    let dir = scratch("timeout_hs");
    let ca = root("ca");
    // The timeout is scaled with the bound below, and the server stays silent
    // for longer than the bound until the test ends.
    let done = Arc::new(AtomicBool::new(false));
    let (addr, h) = serve({
        let done = done.clone();
        move |stream| {
            silent_until(&done, scaled(Duration::from_secs(2)));
            drop(stream);
        }
    });
    let c = client_with(
        addr,
        &settings(&ca, &dir),
        Some(scaled(Duration::from_millis(300))),
    )
    .unwrap();
    let start = Instant::now();
    let e = c.get("localhost").unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(start.elapsed() < within(Duration::from_millis(900)));
    done.store(true, Ordering::SeqCst);
    h.join().unwrap();
}

#[test]
fn a_stalled_response_ends_with_a_timeout() {
    let _l = lock();
    let dir = scratch("timeout_resp");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = server_config(&srv, BOTH, None);
    let done = Arc::new(AtomicBool::new(false));
    let done_in = done.clone();
    let (addr, h) = serve(move |stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        let _ = read_request(&mut s);
        silent_until(&done_in, scaled(Duration::from_secs(2)));
    });
    let c = client_with(
        addr,
        &settings(&ca, &dir),
        Some(scaled(Duration::from_millis(400))),
    )
    .unwrap();
    let start = Instant::now();
    let e = c.get("localhost").unwrap_err();
    assert!(
        matches!(e, Error::Timeout(Timeout::Global | Timeout::RecvResponse)),
        "{e:?}"
    );
    assert!(start.elapsed() < within(Duration::from_millis(1200)));
    done.store(true, Ordering::SeqCst);
    h.join().unwrap();
}

#[test]
fn a_plain_http_url_passes_through_without_tls() {
    let _l = lock();
    let (addr, h) = serve(|mut stream| {
        let mut buf = [0_u8; 1024];
        let _ = stream.read(&mut buf).unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nplain")
            .unwrap();
    });
    let c = client(addr, &TlsSettings::default_for_plain());
    let mut r = c
        .agent
        .get(format!("http://localhost:{}/", addr.port()))
        .call()
        .unwrap();
    assert_eq!(r.body_mut().read_to_string().unwrap(), "plain");
    h.join().unwrap();
}

trait PlainSettings {
    fn default_for_plain() -> TlsSettings;
}

impl PlainSettings for TlsSettings {
    /// Settings that need no system root: the CA file is the only root.
    fn default_for_plain() -> TlsSettings {
        let dir = scratch("plain");
        TlsSettings {
            ca_file: Some(write(&dir, "ca.pem", root("ca").pem)),
            ..TlsSettings::default()
        }
    }
}

// ---- system roots: SSL_CERT_FILE and SSL_CERT_DIR ----

/// What `child_env_case` needs from its parent: files in `dir`.
struct EnvFiles {
    dir: PathBuf,
}

fn env_files(name: &str) -> EnvFiles {
    let dir = scratch(name);
    let ca = root("env-ca");
    let other = root("env-other");
    let srv = leaf(&ca, &["localhost"]);
    write(&dir, "ca.pem", &ca.pem);
    write(&dir, "other.pem", &other.pem);
    write(&dir, "leaf.pem", &srv.pem);
    write(&dir, "leaf.key", srv.key.serialize_pem());
    // A directory in the layout of c_rehash, as SSL_CERT_DIR reads it.
    let certs = dir.join("certs");
    fs::create_dir_all(&certs).unwrap();
    write(&certs, "env-ca.pem", &ca.pem);
    EnvFiles { dir }
}

/// Runs `child_env_case` in a new process with `envs`, and checks that it
/// reached its end.
fn run_child(case: &str, files: &EnvFiles, envs: &[(&str, PathBuf)]) {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args([
        "--exact",
        "child_env_case",
        "--nocapture",
        "--test-threads=1",
    ])
    .env("ARGUS_TLS_CASE", case)
    .env("ARGUS_TLS_DIR", &files.dir)
    .env_remove("SSL_CERT_FILE")
    .env_remove("SSL_CERT_DIR");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains(&format!("CHILD-OK {case}")),
        "{case}: {out:?}"
    );
}

#[test]
fn ssl_cert_file_replaces_the_system_roots() {
    let _l = lock();
    let f = env_files("env_file");
    let ca = f.dir.join("ca.pem");
    run_child("ok", &f, &[("SSL_CERT_FILE", ca.clone())]);
    // Another CA in the file: the server's CA is no root.
    run_child(
        "untrusted",
        &f,
        &[("SSL_CERT_FILE", f.dir.join("other.pem"))],
    );
    // The file with a directory that does not exist: the roots of the file
    // are still loaded.
    run_child(
        "ok",
        &f,
        &[("SSL_CERT_FILE", ca), ("SSL_CERT_DIR", f.dir.join("nodir"))],
    );
}

#[test]
fn ssl_cert_dir_replaces_the_system_roots() {
    let _l = lock();
    let f = env_files("env_dir");
    run_child("ok", &f, &[("SSL_CERT_DIR", f.dir.join("certs"))]);
}

#[test]
fn the_ca_file_is_added_to_the_roots_of_the_environment() {
    let _l = lock();
    let f = env_files("env_plus");
    // The environment holds the other CA, the setting holds the server's.
    run_child(
        "plus_ca_file",
        &f,
        &[("SSL_CERT_FILE", f.dir.join("other.pem"))],
    );
}

#[test]
fn what_failed_while_the_roots_were_read_is_kept_for_a_warning() {
    let _l = lock();
    let f = env_files("env_errors");
    // The file loads; the directory does not exist.
    run_child(
        "load_errors",
        &f,
        &[
            ("SSL_CERT_FILE", f.dir.join("ca.pem")),
            ("SSL_CERT_DIR", f.dir.join("nodir")),
        ],
    );
    run_child("load_clean", &f, &[("SSL_CERT_FILE", f.dir.join("ca.pem"))]);
}

#[test]
fn no_root_at_all_is_a_tls_error() {
    let _l = lock();
    let f = env_files("env_none");
    run_child("none", &f, &[("SSL_CERT_FILE", f.dir.join("absent.pem"))]);
}

/// The body of the cases above, run in a process of its own: the roots are
/// read from the environment of the process, and a test cannot set
/// variables for the others. Without `ARGUS_TLS_CASE` it does nothing.
#[test]
fn child_env_case() {
    let Ok(case) = std::env::var("ARGUS_TLS_CASE") else {
        return;
    };
    let dir = PathBuf::from(std::env::var("ARGUS_TLS_DIR").unwrap());
    let plain = TlsSettings::default();
    match case.as_str() {
        "none" => {
            let e = TlsConnector::new(&plain).unwrap_err();
            assert!(e.to_string().contains("root"), "{e}");
        }
        "load_errors" => {
            let c = TlsConnector::new(&plain).unwrap();
            assert_eq!(c.root_count(), 1);
            assert_eq!(
                c.root_errors(),
                [RootErrorKind::Io(io::ErrorKind::NotFound)]
            );
            assert_eq!(c.roots_ignored(), 0);
        }
        "load_clean" => {
            let c = TlsConnector::new(&plain).unwrap();
            assert!(c.root_errors().is_empty());
        }
        "ok" | "untrusted" | "plus_ca_file" => {
            let s = if case == "plus_ca_file" {
                TlsSettings {
                    ca_file: Some(dir.join("ca.pem")),
                    ..plain
                }
            } else {
                plain
            };
            let expected = if case == "plus_ca_file" { 2 } else { 1 };
            let connector = TlsConnector::new(&s).unwrap();
            // The system roots are replaced, not added to: one root from the
            // file or the directory, and the CA file of the setting.
            assert_eq!(connector.root_count(), expected);
            let leaf_pem = fs::read(dir.join("leaf.pem")).unwrap();
            let key_pem = fs::read(dir.join("leaf.key")).unwrap();
            let chain: Vec<CertificateDer<'static>> =
                rustls::pki_types::pem::PemObject::pem_slice_iter(&leaf_pem)
                    .collect::<Result<_, _>>()
                    .unwrap();
            let key: PrivateKeyDer<'static> =
                rustls::pki_types::pem::PemObject::from_pem_slice(&key_pem).unwrap();
            let cfg = Arc::new(
                ServerConfig::builder_with_provider(provider())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(chain, key)
                    .unwrap(),
            );
            let (addr, h) = answer_once(cfg, b"ok");
            let wait = Arc::new(TestWait::new().unwrap());
            let agent = Agent::with_parts(
                Config::builder().http_status_as_error(false).build(),
                SocketConnector::new(wait).chain(connector),
                Fixed(addr),
            );
            let r = agent
                .get(format!("https://localhost:{}/", addr.port()))
                .call();
            if case == "untrusted" {
                let e = r.unwrap_err();
                assert!(tls_debug(&e).contains("UnknownIssuer"), "{e:?}");
            } else {
                assert_eq!(r.unwrap().body_mut().read_to_string().unwrap(), "ok");
            }
            let _ = h.join();
        }
        other => panic!("unknown case {other}"),
    }
    println!("CHILD-OK {case}");
}
