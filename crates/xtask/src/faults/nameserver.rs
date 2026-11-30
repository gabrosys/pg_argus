//! The name servers of the name server fault: each answers, on UDP and TCP
//! port 53 of one loopback address, the A queries for the names under
//! [`ZONE`] with 127.0.0.1, the other queries for those names with no
//! record, and every other name with NXDOMAIN. It can also read queries and
//! never answer, or answer each after a delay.
//!
//! Only the DNS messages that glibc's stub resolver sends are understood
//! (RFC 1035 section 4): one question, no compression in it; anything else
//! is read and left unanswered.

use std::io::{self, Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// The names that the servers answer: this one and those under it.
pub const ZONE: &str = "receiver.stress.test";

/// The address of every name of [`ZONE`]: the receiver's.
pub const ADDRESS: Ipv4Addr = Ipv4Addr::LOCALHOST;

/// How often a server thread looks at its stop flag and its due answers.
const POLL: Duration = Duration::from_millis(20);

/// The type of an A record, and the class IN.
const TYPE_A: u16 = 1;
const CLASS_IN: u16 = 1;

/// The end of the longest name: the 12-byte header, then 255 bytes.
const NAME_END: usize = 267;

/// How a server treats a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Answers at once.
    Answer,
    /// Reads it and never answers.
    Silent,
    /// Answers after this long.
    Delay(Duration),
}

/// The question of a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query<'a> {
    /// The message ID.
    pub id: u16,
    /// Whether recursion was desired.
    pub recursion: bool,
    /// The name, in lower case, without the final dot.
    pub name: String,
    /// QTYPE.
    pub qtype: u16,
    /// QCLASS.
    pub qclass: u16,
    /// The question as it came, to be copied into the answer.
    pub question: &'a [u8],
}

fn u16_at(bytes: &[u8], at: usize) -> Option<u16> {
    let pair = bytes.get(at..at.checked_add(2)?)?;
    Some(u16::from_be_bytes([*pair.first()?, *pair.get(1)?]))
}

/// The query in `packet`; none when it is not a standard query with one
/// question whose name is uncompressed.
pub fn parse(packet: &[u8]) -> Option<Query<'_>> {
    let id = u16_at(packet, 0)?;
    let flags = *packet.get(2)?;
    // QR = 0 (a query) and OPCODE = 0 (a standard query).
    if flags & 0xF8 != 0 || u16_at(packet, 4)? != 1 {
        return None;
    }
    let mut at = 12_usize;
    let mut labels: Vec<String> = Vec::new();
    loop {
        let length = usize::from(*packet.get(at)?);
        at = at.checked_add(1)?;
        if length == 0 {
            break;
        }
        // A pointer or a reserved label type, or a label over 63 bytes.
        if length > 63 {
            return None;
        }
        let label = packet.get(at..at.checked_add(length)?)?;
        labels.push(String::from_utf8_lossy(label).to_ascii_lowercase());
        at = at.checked_add(length)?;
        // A name is at most 255 bytes (RFC 1035 section 3.1).
        if at > NAME_END {
            return None;
        }
    }
    let qtype = u16_at(packet, at)?;
    let qclass = u16_at(packet, at.checked_add(2)?)?;
    let end = at.checked_add(4)?;
    Some(Query {
        id,
        recursion: flags & 0x01 != 0,
        name: labels.join("."),
        qtype,
        qclass,
        question: packet.get(12..end)?,
    })
}

/// Whether `name` is [`ZONE`] or under it.
pub fn serves(name: &str) -> bool {
    name == ZONE
        || name
            .strip_suffix(ZONE)
            .is_some_and(|head| head.ends_with('.'))
}

/// The answer to `query`: [`ADDRESS`] for an A query of a name of [`ZONE`],
/// no record for its other types, NXDOMAIN for any other name.
pub fn answer(query: &Query<'_>) -> Vec<u8> {
    let known = serves(&query.name);
    let record = known && query.qtype == TYPE_A && query.qclass == CLASS_IN;
    let mut out = Vec::with_capacity(query.question.len().saturating_add(28));
    out.extend_from_slice(&query.id.to_be_bytes());
    // QR = 1, AA = 1, RD as asked; RA = 1; RCODE 0 or 3 (NXDOMAIN).
    out.push(0x84 | u8::from(query.recursion));
    out.push(if known { 0x80 } else { 0x83 });
    out.extend_from_slice(&1_u16.to_be_bytes());
    out.extend_from_slice(&u16::from(record).to_be_bytes());
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(query.question);
    if record {
        // The name by a pointer to the question's, at offset 12; TTL 0.
        out.extend_from_slice(&[0xC0, 0x0C]);
        out.extend_from_slice(&TYPE_A.to_be_bytes());
        out.extend_from_slice(&CLASS_IN.to_be_bytes());
        out.extend_from_slice(&[0, 0, 0, 0, 0, 4]);
        out.extend_from_slice(&ADDRESS.octets());
    }
    out
}

/// What the threads of a server share.
#[derive(Debug)]
struct Shared {
    mode: Mutex<Mode>,
    queries: AtomicU64,
    stop: AtomicBool,
}

impl Shared {
    fn mode(&self) -> Mode {
        *self.mode.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
}

/// A name server on one address. Dropping it stops it.
#[derive(Debug)]
pub struct NameServer {
    address: SocketAddr,
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

impl NameServer {
    /// Starts a server on UDP and TCP `ip`:`port` in `mode`; with port 0,
    /// on the port that the system gives the UDP socket.
    pub fn start(ip: IpAddr, port: u16, mode: Mode) -> io::Result<Self> {
        let udp = UdpSocket::bind((ip, port))?;
        let address = udp.local_addr()?;
        let tcp = TcpListener::bind(address)?;
        udp.set_read_timeout(Some(POLL))?;
        tcp.set_nonblocking(true)?;
        let shared = Arc::new(Shared {
            mode: Mutex::new(mode),
            queries: AtomicU64::new(0),
            stop: AtomicBool::new(false),
        });
        let threads = vec![
            {
                let shared = Arc::clone(&shared);
                thread::spawn(move || serve_udp(&udp, &shared))
            },
            {
                let shared = Arc::clone(&shared);
                thread::spawn(move || serve_tcp(&tcp, &shared))
            },
        ];
        Ok(Self {
            address,
            shared,
            threads,
        })
    }

    /// Its address.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Changes how it treats the next queries.
    pub fn set_mode(&self, mode: Mode) {
        *self
            .shared
            .mode
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = mode;
    }

    /// The queries it has read, over UDP and TCP.
    pub fn queries(&self) -> u64 {
        self.shared.queries.load(Ordering::SeqCst)
    }
}

impl Drop for NameServer {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        for thread in self.threads.drain(..) {
            // A thread that panicked has nothing left to stop.
            let _ = thread.join();
        }
    }
}

/// When `mode` answers a query read at `now`; none when it never does.
fn due(mode: Mode, now: Instant) -> Option<Instant> {
    match mode {
        Mode::Answer => Some(now),
        Mode::Silent => None,
        Mode::Delay(delay) => now.checked_add(delay),
    }
}

fn serve_udp(socket: &UdpSocket, shared: &Shared) {
    let mut pending: Vec<(Instant, SocketAddr, Vec<u8>)> = Vec::new();
    let mut buf = [0_u8; 1500];
    while !shared.stopped() {
        let now = Instant::now();
        pending.retain(|(at, peer, bytes)| {
            if *at > now {
                return true;
            }
            // A lost answer is a lost datagram, as on any network.
            let _ = socket.send_to(bytes, peer);
            false
        });
        let Ok((read, peer)) = socket.recv_from(&mut buf) else {
            continue;
        };
        shared.queries.fetch_add(1, Ordering::SeqCst);
        let Some(query) = buf.get(..read).and_then(parse) else {
            continue;
        };
        if let Some(at) = due(shared.mode(), Instant::now()) {
            pending.push((at, peer, answer(&query)));
        }
    }
}

fn serve_tcp(listener: &TcpListener, shared: &Arc<Shared>) {
    let mut connections = Vec::new();
    while !shared.stopped() {
        match listener.accept() {
            Ok((stream, _)) => {
                let shared = Arc::clone(shared);
                connections.push(thread::spawn(move || serve_connection(stream, &shared)));
            }
            Err(_) => thread::sleep(POLL),
        }
    }
    for connection in connections {
        // A thread that panicked has nothing left to stop.
        let _ = connection.join();
    }
}

/// Fills `buf` from `stream`, which has a read timeout; false at the end
/// of the stream, an error or a stop.
fn fill(stream: &mut TcpStream, buf: &mut [u8], shared: &Shared) -> bool {
    let mut filled = 0_usize;
    while filled < buf.len() {
        if shared.stopped() {
            return false;
        }
        match buf.get_mut(filled..).map(|rest| stream.read(rest)) {
            Some(Ok(0)) | None => return false,
            Some(Ok(read)) => filled = filled.saturating_add(read),
            Some(Err(err))
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Some(Err(_)) => return false,
        }
    }
    true
}

/// Waits until `at` or a stop; whether it was reached.
fn wait_until(at: Instant, shared: &Shared) -> bool {
    while Instant::now() < at {
        if shared.stopped() {
            return false;
        }
        thread::sleep(POLL.min(at.saturating_duration_since(Instant::now())));
    }
    true
}

/// Serves the queries of one TCP connection, each with its two-byte length
/// (RFC 1035 section 4.2.2), one at a time.
fn serve_connection(mut stream: TcpStream, shared: &Shared) {
    if stream.set_nonblocking(false).is_err() || stream.set_read_timeout(Some(POLL)).is_err() {
        return;
    }
    let mut length = [0_u8; 2];
    while fill(&mut stream, &mut length, shared) {
        let mut message = vec![0_u8; usize::from(u16::from_be_bytes(length))];
        if !fill(&mut stream, &mut message, shared) {
            return;
        }
        shared.queries.fetch_add(1, Ordering::SeqCst);
        let Some(query) = parse(&message) else {
            continue;
        };
        let Some(at) = due(shared.mode(), Instant::now()) else {
            continue;
        };
        if !wait_until(at, shared) {
            return;
        }
        let reply = answer(&query);
        let Ok(size) = u16::try_from(reply.len()) else {
            continue;
        };
        if stream
            .write_all(&size.to_be_bytes())
            .and_then(|()| stream.write_all(&reply))
            .is_err()
        {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;

    /// A query as glibc sends it: ID, RD, one question.
    fn query(id: u16, name: &str, qtype: u16) -> Vec<u8> {
        let mut out = id.to_be_bytes().to_vec();
        out.extend_from_slice(&[0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0]);
        for label in name.split('.') {
            out.push(u8::try_from(label.len()).unwrap());
            out.extend_from_slice(label.as_bytes());
        }
        out.push(0);
        out.extend_from_slice(&qtype.to_be_bytes());
        out.extend_from_slice(&CLASS_IN.to_be_bytes());
        out
    }

    #[test]
    fn name_server_answers() {
        let packet = query(0xBEEF, "Dead.Receiver.Stress.Test", TYPE_A);
        let parsed = parse(&packet).unwrap();
        assert_eq!(parsed.id, 0xBEEF);
        assert!(parsed.recursion);
        assert_eq!(parsed.name, "dead.receiver.stress.test");
        assert_eq!(parsed.question, &packet[12..]);
        let reply = answer(&parsed);
        // ID, QR AA RD, RA and NOERROR, one question and one answer.
        assert_eq!(
            &reply[..12],
            &[0xBE, 0xEF, 0x85, 0x80, 0, 1, 0, 1, 0, 0, 0, 0]
        );
        assert_eq!(&reply[12..packet.len()], &packet[12..]);
        assert_eq!(
            &reply[packet.len()..],
            &[0xC0, 0x0C, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 127, 0, 0, 1]
        );
        // AAAA of a name of the zone: no record, NOERROR.
        let aaaa = answer(&parse(&query(7, ZONE, 28)).unwrap());
        assert_eq!(&aaaa[2..8], &[0x85, 0x80, 0, 1, 0, 0]);
        // Another name: NXDOMAIN.
        let other = answer(&parse(&query(7, "stress.test", TYPE_A)).unwrap());
        assert_eq!(&other[2..8], &[0x85, 0x83, 0, 1, 0, 0]);
        assert!(!serves("xreceiver.stress.test"));
        assert!(serves("a.receiver.stress.test"));
        // An answer, two questions, a compressed name, a cut message.
        let mut reply_in = packet.clone();
        reply_in[2] |= 0x80;
        assert_eq!(parse(&reply_in), None);
        let mut two = packet.clone();
        two[5] = 2;
        assert_eq!(parse(&two), None);
        let mut pointer = packet.clone();
        pointer[12] = 0xC0;
        assert_eq!(parse(&pointer), None);
        assert_eq!(parse(&packet[..packet.len() - 1]), None);
    }

    fn ask_udp(server: &NameServer, wait: Duration) -> Option<Vec<u8>> {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        socket.set_read_timeout(Some(wait)).unwrap();
        socket
            .send_to(&query(1, ZONE, TYPE_A), server.address())
            .unwrap();
        let mut buf = [0_u8; 512];
        let (read, _) = socket.recv_from(&mut buf).ok()?;
        Some(buf[..read].to_vec())
    }

    fn ask_tcp(server: &NameServer, wait: Duration) -> Option<Vec<u8>> {
        let mut stream = TcpStream::connect(server.address()).unwrap();
        stream.set_read_timeout(Some(wait)).unwrap();
        let message = query(2, ZONE, TYPE_A);
        let length = u16::try_from(message.len()).unwrap().to_be_bytes();
        stream.write_all(&length).unwrap();
        stream.write_all(&message).unwrap();
        let mut length = [0_u8; 2];
        stream.read_exact(&mut length).ok()?;
        let mut reply = vec![0_u8; usize::from(u16::from_be_bytes(length))];
        stream.read_exact(&mut reply).ok()?;
        Some(reply)
    }

    #[test]
    fn name_server_modes() {
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let server = NameServer::start(ip, 0, Mode::Answer).unwrap();
        let wait = Duration::from_secs(2);
        let udp = ask_udp(&server, wait).unwrap();
        assert_eq!(&udp[udp.len() - 4..], &[127, 0, 0, 1]);
        let tcp = ask_tcp(&server, wait).unwrap();
        assert_eq!(&tcp[..2], &[0, 2]);
        assert_eq!(&tcp[tcp.len() - 4..], &[127, 0, 0, 1]);
        assert_eq!(server.queries(), 2);

        server.set_mode(Mode::Silent);
        let short = Duration::from_millis(300);
        assert_eq!(ask_udp(&server, short), None);
        assert_eq!(ask_tcp(&server, short), None);
        assert_eq!(server.queries(), 4);

        server.set_mode(Mode::Delay(Duration::from_millis(500)));
        assert_eq!(ask_udp(&server, short), None);
        let started = Instant::now();
        assert!(ask_udp(&server, wait).is_some());
        assert!(started.elapsed() >= Duration::from_millis(450));
        let started = Instant::now();
        assert!(ask_tcp(&server, wait).is_some());
        assert!(started.elapsed() >= Duration::from_millis(450));
        drop(server);
    }
}
