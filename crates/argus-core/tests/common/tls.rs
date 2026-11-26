//! Certificates made with rcgen and TLS servers made with rustls, in threads
//! of the test.

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ProtocolVersion, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    SupportedProtocolVersion,
};

pub fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A directory of the test, empty of what an earlier run left.
pub fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(env!("CARGO_CRATE_NAME"))
        .join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn write(dir: &Path, name: &str, content: impl AsRef<[u8]>) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, content).unwrap();
    path
}

// ---- certificates ----

pub struct Ca {
    pub params: CertificateParams,
    pub key: KeyPair,
    pub pem: String,
    pub der: CertificateDer<'static>,
}

impl Ca {
    pub fn issuer(&self) -> Issuer<'_, &KeyPair> {
        Issuer::from_params(&self.params, &self.key)
    }
}

pub fn ca_params(name: &str) -> CertificateParams {
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name.push(DnType::CommonName, name);
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    p
}

pub fn root(name: &str) -> Ca {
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

pub fn intermediate(parent: &Ca, name: &str) -> Ca {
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

pub struct Leaf {
    pub chain: Vec<CertificateDer<'static>>,
    pub pem: String,
    pub key: KeyPair,
}

impl Leaf {
    pub fn key_der(&self) -> PrivateKeyDer<'static> {
        PrivatePkcs8KeyDer::from(self.key.serialize_der()).into()
    }
}

pub fn leaf_params(names: &[&str], client: bool) -> CertificateParams {
    let mut p =
        CertificateParams::new(names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>()).unwrap();
    p.extended_key_usages = vec![if client {
        ExtendedKeyUsagePurpose::ClientAuth
    } else {
        ExtendedKeyUsagePurpose::ServerAuth
    }];
    p
}

pub fn leaf_from(params: CertificateParams, key: KeyPair, issuer: &Ca, extra: &[&Ca]) -> Leaf {
    let cert = params.signed_by(&key, &issuer.issuer()).unwrap();
    let mut chain = vec![cert.der().clone()];
    chain.extend(extra.iter().map(|c| c.der.clone()));
    let mut pem = cert.pem();
    for c in extra {
        pem.push_str(&c.pem);
    }
    Leaf { chain, pem, key }
}

pub fn leaf(issuer: &Ca, names: &[&str]) -> Leaf {
    leaf_from(
        leaf_params(names, false),
        KeyPair::generate().unwrap(),
        issuer,
        &[],
    )
}

pub fn client_leaf(issuer: &Ca, key: KeyPair) -> Leaf {
    leaf_from(leaf_params(&["argus-client"], true), key, issuer, &[])
}

// ---- servers ----

pub type Tls = StreamOwned<ServerConnection, TcpStream>;

pub fn server_config(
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

pub const BOTH: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13, &rustls::version::TLS12];
pub const ONLY_13: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13];
pub const ONLY_12: &[&SupportedProtocolVersion] = &[&rustls::version::TLS12];

/// A server that takes one connection and runs `f` on it in a thread.
pub fn serve<R: Send + 'static>(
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

pub fn handshake(stream: TcpStream, cfg: &Arc<ServerConfig>) -> io::Result<Tls> {
    let mut conn = ServerConnection::new(cfg.clone()).unwrap();
    let mut stream = stream;
    while conn.is_handshaking() {
        conn.complete_io(&mut stream)?;
    }
    Ok(StreamOwned::new(conn, stream))
}

/// The head and the body of one request.
pub fn read_request(s: &mut Tls) -> io::Result<(String, Vec<u8>)> {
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

pub fn respond(s: &mut Tls, body: &[u8]) -> io::Result<()> {
    write!(
        s,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    s.write_all(body)?;
    s.flush()
}

pub fn close(s: &mut Tls) {
    s.conn.send_close_notify();
    let _ = s.conn.complete_io(&mut s.sock);
}

/// One request answered with `body`, on a connection that closes cleanly.
pub fn answer_once(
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
