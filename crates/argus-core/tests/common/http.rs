//! A plain HTTP server for the tests: a thread that accepts, and one thread
//! per connection that reads each request and runs the handler of the case.

use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use argus_core::http::lookup::{HostName, Lookup, LookupError};
use flate2::read::GzDecoder;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A request as the server read it.
#[derive(Debug, Clone)]
pub struct Req {
    /// The connection it came on, from 0.
    pub conn: usize,
    pub line: String,
    /// Names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Req {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// The body as the application sees it: gunzipped when it says so.
    pub fn plain(&self) -> Vec<u8> {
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
pub enum Next {
    Keep,
    Close,
}

pub type Handler = Arc<dyn Fn(&mut TcpStream, &Req) -> Next + Send + Sync>;

pub struct Server {
    pub addr: SocketAddr,
    pub accepts: Arc<AtomicUsize>,
    pub reqs: Arc<Mutex<Vec<Req>>>,
    pub stop: Arc<AtomicBool>,
    pub accept: Option<JoinHandle<()>>,
}

pub fn reply(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n", body.len()).into_bytes();
    for (k, v) in headers {
        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    out
}

pub fn ok_handler(status: u16, headers: Vec<(&'static str, String)>, body: Vec<u8>) -> Handler {
    Arc::new(move |s, _| {
        let h: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        s.write_all(&reply(status, &h, &body)).unwrap();
        Next::Keep
    })
}

pub fn empty_ok() -> Handler {
    ok_handler(200, Vec::new(), Vec::new())
}

/// Reads one request; `None` when the peer is gone or the server stops.
pub fn read_req(s: &mut TcpStream, stop: &AtomicBool, conn: usize) -> Option<Req> {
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
    pub fn start(handler: Handler) -> Self {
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

    pub fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.addr.port())
    }

    pub fn accepts(&self) -> usize {
        self.accepts.load(Ordering::SeqCst)
    }

    pub fn reqs(&self) -> Vec<Req> {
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
pub fn raw_server(bytes: &'static [u8]) -> (SocketAddr, JoinHandle<()>) {
    raw_server_with(bytes, false)
}

/// As `raw_server`, closing the connection after the bytes when `close`.
pub fn raw_server_with(bytes: &'static [u8], close: bool) -> (SocketAddr, JoinHandle<()>) {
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

/// An address where nothing listens, and the socket that holds its port: it
/// is bound and does not listen, so a connect to it is refused (connect(2):
/// ECONNREFUSED, "found no one listening") and no other socket takes the port.
pub fn refused() -> (SocketAddr, OwnedFd) {
    use rustix::net::{AddressFamily, SocketType, bind, getsockname, socket};
    let fd = socket(AddressFamily::INET, SocketType::STREAM, None).unwrap();
    bind(&fd, &SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
    let a = SocketAddr::try_from(getsockname(&fd).unwrap()).unwrap();
    (a, fd)
}

/// A lookup that answers 127.0.0.1 for every name and counts.
#[derive(Debug, Default)]
pub struct Loopback {
    pub calls: AtomicUsize,
}

impl Lookup for Loopback {
    fn lookup(&self, _: &HostName, _: Duration) -> Result<Vec<IpAddr>, LookupError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
    }
}
