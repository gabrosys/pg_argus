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

use std::collections::HashMap;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod common;

use argus_core::http::socket::{SendSome, Sent, SocketConnector, is_interrupted};
use argus_core::http::tls::{
    RootErrorKind, TlsConnector, TlsError, TlsSettings, TlsVersion, tls_error,
};
use argus_core::http::wait::TestWait;
use argus_core::read::read_secret_file;
use common::tls::{
    BOTH, Ca, Leaf, ONLY_12, ONLY_13, Tls, answer_once, client_leaf, close, handshake, leaf,
    provider, read_request, respond, root, scratch, serve, server_config, write,
};
use common::{lock, scaled, within};
use rcgen::KeyPair;
use rustix::fs::{CWD, FileType, Mode, mknodat};
use rustls::crypto::cipher::{MessageEncrypter, OutboundChunks, OutboundPlainMessage};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{
    ConnectionTrafficSecrets, ContentType, HandshakeKind, ProtocolVersion, ServerConfig,
    ServerConnection, StreamOwned, SupportedCipherSuite, SupportedProtocolVersion,
};
use ureq::config::{Config, ConfigBuilder};
use ureq::http::Uri;
use ureq::typestate::AgentScope;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Agent, Error};
use zeroize::{Zeroize, ZeroizeOnDrop};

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
    let tls = TlsConnector::new(settings)?;
    let config = config
        .http_status_as_error(false)
        .proxy(None)
        .max_redirects(0)
        .build();
    Ok(Client {
        agent: Agent::with_parts(config, sock.chain(tls), Fixed(addr)),
        wait,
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

/// The holder of the key file content wipes it when dropped: it is
/// `ZeroizeOnDrop`, and the wipe its drop runs leaves nothing of the key.
#[test]
fn the_client_key_is_wiped_after_parsing() {
    fn wiped_on_drop<T: ZeroizeOnDrop>(_: &T) {}
    let _l = lock();
    let dir = scratch("key_wiped");
    let pem = KeyPair::generate().unwrap().serialize_pem();
    let path = write(&dir, "client.key", &pem);
    let mut key = read_secret_file(&path).unwrap();
    assert_eq!(key.as_slice(), pem.as_bytes());
    let capacity = key.capacity();
    wiped_on_drop(&key);
    key.zeroize();
    assert!(key.is_empty());
    assert_eq!(key.capacity(), capacity, "the buffer is kept, not freed");
    // The connector reads the key with the same holder and still parses it.
    let ca = root("ca");
    let cca = root("client-ca");
    let cl = client_leaf(&cca, KeyPair::from_pem(&pem).unwrap());
    let s = TlsSettings {
        ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
        ..client_files(&dir, &cl, &pem)
    };
    TlsConnector::new(&s).unwrap();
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

/// A key that is not the one of the certificate: an error, no panic.
#[test]
fn a_key_that_does_not_match_the_certificate_is_a_tls_error() {
    let _l = lock();
    let dir = scratch("mismatch");
    let cca = root("client-ca");
    let cl = client_leaf(&cca, KeyPair::generate().unwrap());
    let other = KeyPair::generate().unwrap().serialize_pem();
    let ca = root("ca");
    let s = TlsSettings {
        ca_file: Some(write(&dir, "ca.pem", &ca.pem)),
        ..client_files(&dir, &cl, &other)
    };
    let e = TlsConnector::new(&s).unwrap_err();
    assert!(
        matches!(
            e,
            TlsError::ClientIdentity(rustls::Error::InconsistentKeys(_))
        ),
        "{e:?}"
    );
}

/// A FIFO as the CA file, the client certificate or its key: refused at
/// once. A thread makes the connector, so a reader that blocks fails the test.
#[test]
fn ca_and_client_files_go_through_the_reader() {
    let _l = lock();
    let dir = scratch("fifo_files");
    let cca = root("client-ca");
    let key = KeyPair::generate().unwrap();
    let key_pem = key.serialize_pem();
    let cl = client_leaf(&cca, key);
    let ca = root("ca");
    let ca_file = Some(write(&dir, "ca.pem", &ca.pem));
    let pipe = fifo(&dir.join("fifo.pem"));
    let cases = [
        TlsSettings {
            ca_file: Some(pipe.clone()),
            ..TlsSettings::default()
        },
        TlsSettings {
            client_cert: Some(pipe.clone()),
            ca_file: ca_file.clone(),
            ..client_files(&dir, &cl, &key_pem)
        },
        TlsSettings {
            client_key: Some(pipe),
            ca_file,
            ..client_files(&dir, &cl, &key_pem)
        },
    ];
    for s in cases {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(TlsConnector::new(&s).map(|_| ()));
        });
        let e = rx
            .recv_timeout(scaled(Duration::from_secs(60)))
            .expect("the connector blocked on the FIFO")
            .unwrap_err();
        assert!(
            matches!(
                e,
                TlsError::CaFile { .. } | TlsError::ClientCert { .. } | TlsError::ClientKey { .. }
            ) && e.to_string().contains("not a regular file"),
            "{e:?}"
        );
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
    let cert_as_key = write(&dir, "certkey.pem", &cl.pem);
    let missing = dir.join("missing.pem");

    let tls = |ca: Option<&Path>, c: Option<&Path>, k: Option<&Path>| TlsSettings {
        ca_file: ca.map(Path::to_path_buf),
        client_cert: c.map(Path::to_path_buf),
        client_key: k.map(Path::to_path_buf),
        ..TlsSettings::default()
    };
    let cases: Vec<(&str, TlsSettings)> = vec![
        ("ca empty", tls(Some(&empty), None, None)),
        ("ca missing", tls(Some(&missing), None, None)),
        ("ca is a directory", tls(Some(&dir), None, None)),
        (
            "cert empty",
            tls(Some(&good_ca), Some(&empty), Some(&good_key)),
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
            "key is a cert",
            tls(Some(&good_ca), Some(&good_cert), Some(&cert_as_key)),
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
    let (written, first_written) = mpsc::channel();
    let (addr, h) = serve_conns(2, move |i, stream| {
        let mut s = handshake(stream, &cfg).unwrap();
        read_request(&mut s).unwrap();
        if i == 0 {
            first(&mut s);
            written.send(()).unwrap();
        } else {
            respond(&mut s, b"second").unwrap();
        }
        until_closed(&mut s);
    });
    let c = client_of(addr, &settings(&ca, &dir), config).unwrap();
    assert_eq!(c.get("localhost").unwrap(), "first");
    // The server's thread of the first connection may still be writing: the
    // second request comes once all of it is written.
    first_written
        .recv_timeout(scaled(Duration::from_secs(60)))
        .unwrap();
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

/// Anything that arrives on an idle connection ends it: the next request
/// takes a new one.
#[test]
fn anything_on_an_idle_connection_ends_it() {
    let _l = lock();
    let cases: [(&str, Late); 10] = [
        ("unsolicited", unsolicited),
        ("close-notify", close_notify),
        ("fin", fin),
        ("garbage", garbage),
        ("forged", forged),
        ("half-record", half_record),
        ("half-header", half_header),
        ("key-update", key_update),
        ("key-update-parts", |s| {
            s.conn.refresh_traffic_keys().unwrap();
            let mut record = Vec::new();
            while s.conn.wants_write() {
                s.conn.write_tls(&mut record).unwrap();
            }
            for part in record.chunks(3) {
                s.sock.write_all(part).unwrap();
            }
        }),
        ("key-updates", |s| (0..33).for_each(|_| key_update(s))),
    ];
    for (name, late) in cases {
        idle_with(ONLY_13, &format!("late-{name}13"), late, false);
        if !name.starts_with("key-update") {
            idle_with(ONLY_12, &format!("late-{name}12"), late, false);
        }
    }
    // Session tickets after the answer, up to more than is read at once.
    for tickets in [1, 8, 300] {
        idle_tickets(&format!("late-tickets-{tickets}"), tickets, nothing, false);
    }
}

/// 9.4: a TLS 1.3 ticket that follows the first answer ends the idle connection
/// unread, so the next request makes a full handshake.
#[test]
fn a_late_ticket_costs_a_new_handshake() {
    let _l = lock();
    let dir = scratch("late-ticket-handshake");
    let ca = root("ca");
    let srv = leaf(&ca, &["localhost"]);
    let cfg = late_tickets(&srv, 1);
    let kinds = Arc::new(Mutex::new(Vec::new()));
    let (read_tx, read_rx) = mpsc::channel::<()>();
    let read_rx = Mutex::new(read_rx);
    let seen = kinds.clone();
    let (addr, h) = serve_conns(2, move |i, mut stream| {
        stream.set_nodelay(true).unwrap();
        let mut s = if i == 0 {
            let mut conn = answer_early(&cfg, &mut stream);
            read_rx.lock().unwrap().recv().unwrap();
            while conn.is_handshaking() {
                conn.complete_io(&mut stream).unwrap();
            }
            // The ticket.
            while conn.wants_write() {
                conn.write_tls(&mut stream).unwrap();
            }
            seen.lock().unwrap().push(conn.handshake_kind());
            let mut s = StreamOwned::new(conn, stream);
            read_request(&mut s).unwrap();
            s
        } else {
            let mut s = handshake(stream, &cfg).unwrap();
            seen.lock().unwrap().push(s.conn.handshake_kind());
            read_request(&mut s).unwrap();
            respond(&mut s, b"new").unwrap();
            s
        };
        until_closed(&mut s);
    });
    let config = Config::builder().timeout_global(Some(scaled(Duration::from_secs(10))));
    let c = client_of(addr, &settings(&ca, &dir), config).unwrap();
    assert_eq!(c.get("localhost").unwrap(), "first");
    read_tx.send(()).unwrap();
    thread::sleep(scaled(Duration::from_millis(50)));
    assert_eq!(c.get("localhost").unwrap(), "new");
    drop(c);
    h.join().unwrap();
    let kinds = kinds.lock().unwrap();
    assert_eq!(*kinds, [Some(HandshakeKind::Full); 2]);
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

/// A body that ends where the connection does ends at `close_notify`; without
/// it, the end is an error and not `UnexpectedEof`, which ureq reads as the
/// end of a body.
#[test]
fn a_close_delimited_body_ends_at_close_notify_only() {
    let _l = lock();
    for (name, v) in [("cd13", ONLY_13), ("cd12", ONLY_12)] {
        assert_eq!(close_delimited(v, name, true).unwrap(), b"abc");
        let e = close_delimited(v, &format!("{name}-cut"), false).unwrap_err();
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
    // A child blocked on a FIFO fails the case instead of hanging the test.
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("{case}: the child did not end within 20 s");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let out = child.wait_with_output().unwrap();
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

fn fifo(path: &Path) -> PathBuf {
    mknodat(CWD, path, FileType::Fifo, Mode::from_raw_mode(0o644), 0).unwrap();
    path.to_path_buf()
}

#[test]
fn ssl_cert_file_and_dir_go_through_the_reader() {
    let _l = lock();
    let f = env_files("env_reader");
    let certs = f.dir.join("certs");
    symlink(f.dir.join("nowhere.pem"), certs.join("dangling.pem")).unwrap();
    fifo(&certs.join("fifo.pem"));
    // A valid root past the size limit: refused, so it is no root.
    let mut big = fs::read(f.dir.join("other.pem")).unwrap();
    big.resize(2 << 20, b'\n');
    write(&certs, "big.pem", big);
    // A file that is no PEM, also named from a second directory: one warning.
    write(
        &certs,
        "bad.pem",
        "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
    );
    let more = f.dir.join("more");
    fs::create_dir(&more).unwrap();
    symlink(certs.join("bad.pem"), more.join("bad-link.pem")).unwrap();
    // The same root in a second file: one root.
    write(
        &more,
        "copy.pem",
        fs::read(certs.join("env-ca.pem")).unwrap(),
    );
    let dirs = std::env::join_paths([&certs, &more]).unwrap();
    run_child(
        "reader",
        &f,
        &[
            ("SSL_CERT_FILE", fifo(&f.dir.join("fifo.pem"))),
            ("SSL_CERT_DIR", PathBuf::from(dirs)),
        ],
    );
}

#[test]
fn a_ca_file_without_pem_block_warns() {
    let _l = lock();
    let f = env_files("env_no_pem");
    let certs = f.dir.join("certs");
    write(
        &certs,
        "env-other.pem",
        fs::read(f.dir.join("other.pem")).unwrap(),
    );
    write(&certs, "notes.txt", "not a certificate\n");
    run_child("no_pem", &f, &[("SSL_CERT_DIR", certs)]);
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
            let kinds: Vec<_> = c.root_errors().iter().map(|e| e.kind).collect();
            assert_eq!(kinds, [RootErrorKind::Io(io::ErrorKind::NotFound)]);
            assert_eq!(c.roots_ignored(), 0);
        }
        "reader" => {
            let asked = Instant::now();
            let c = TlsConnector::new(&plain).unwrap();
            assert!(asked.elapsed() < within(Duration::from_secs(1)));
            assert_eq!(c.root_count(), 1);
            let mut errors = HashMap::new();
            for e in c.root_errors() {
                *errors.entry(e.kind).or_insert(0) += 1;
            }
            let want = HashMap::from([
                (RootErrorKind::NotRegular, 1),
                (RootErrorKind::TooLarge, 1),
                (RootErrorKind::Pem, 1),
            ]);
            assert_eq!(errors, want);
        }
        "no_pem" => {
            let c = TlsConnector::new(&plain).unwrap();
            // The two roots of the other files are kept.
            assert_eq!(c.root_count(), 2);
            let notes = dir.join("certs").join("notes.txt");
            let [e] = c.root_errors() else {
                panic!("one warning wanted: {:?}", c.root_errors());
            };
            assert_eq!(e.kind, RootErrorKind::NoPem);
            assert_eq!(e.path.as_deref(), Some(notes.as_path()));
            assert!(e.to_string().contains(&*notes.to_string_lossy()), "{e}");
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
