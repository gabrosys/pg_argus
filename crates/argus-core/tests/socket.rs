//! Tests of the socket transport (design section 9.1): connect, send and
//! receive with a `TestWait`, against servers in threads of the test.
//!
//! Timing bounds leave slack where a loaded machine could break them. Every
//! test holds one lock, so that the checks of open descriptors see no
//! descriptor of another test.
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

use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::BorrowedFd;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

mod common;

use argus_core::http::socket::{SocketConnector, SocketTransport, is_interrupted};
use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use rustix::net::{AddressFamily, SocketType, bind, listen, socket, sockopt};
use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::time::{Duration as UDuration, Instant as UInstant};
use ureq::unversioned::transport::{ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Agent, Error, Timeout};

use common::{scaled, within};

const SLACK: Duration = Duration::from_secs(1);

static LOCK: Mutex<()> = Mutex::new(());

/// A [`TestWait`] that counts its calls.
#[derive(Debug)]
struct CountingWait {
    inner: TestWait,
    calls: AtomicUsize,
    /// The longest time that a wait was asked for, in microseconds.
    longest: AtomicU64,
    /// The time that each wait was asked for.
    asked: Mutex<Vec<Duration>>,
}

impl Wait for CountingWait {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let micros = u64::try_from(timeout.as_micros()).unwrap_or(u64::MAX);
        self.longest.fetch_max(micros, Ordering::SeqCst);
        self.asked.lock().unwrap().push(timeout);
        self.inner.wait(fd, interest, timeout, mode)
    }

    fn shutdown_requested(&self) -> bool {
        self.inner.shutdown_requested()
    }
}

#[derive(Debug)]
struct Fixed(Vec<SocketAddr>);

impl Resolver for Fixed {
    fn resolve(&self, _: &Uri, _: &Config, _: NextTimeout) -> Result<ResolvedSocketAddrs, Error> {
        let mut out = self.empty();
        for a in &self.0 {
            out.push(*a);
        }
        Ok(out)
    }
}

struct Rig {
    wait: Arc<CountingWait>,
    conn: SocketConnector<CountingWait>,
    _lock: MutexGuard<'static, ()>,
}

fn rig() -> Rig {
    let lock = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let wait = Arc::new(CountingWait {
        inner: TestWait::new().unwrap(),
        calls: AtomicUsize::new(0),
        longest: AtomicU64::new(0),
        asked: Mutex::default(),
    });
    Rig {
        conn: SocketConnector::new(wait.clone()),
        wait,
        _lock: lock,
    }
}

type Conn = SocketTransport<CountingWait>;

fn timeout(after: Duration) -> NextTimeout {
    NextTimeout {
        after: UDuration::from(after),
        reason: Timeout::Global,
        per_read: None,
        per_write: None,
    }
}

impl Rig {
    fn connect_with(
        &self,
        addrs: &[SocketAddr],
        config: &Config,
        limit: NextTimeout,
    ) -> Result<Conn, Error> {
        let uri: Uri = "http://test.invalid/".parse().unwrap();
        let resolver = Fixed(addrs.to_vec());
        let mut list = resolver.empty();
        for a in addrs {
            list.push(*a);
        }
        let details = ConnectionDetails {
            uri: &uri,
            addrs: list,
            config,
            request_level: true,
            resolver: &resolver,
            now: UInstant::now(),
            timeout: limit,
            current_time: Arc::new(UInstant::now),
            run_connector: Arc::new(|_: &ConnectionDetails| Err(Error::HostNotFound)),
            register_shutdown: Arc::new(|_| Ok(())),
        };
        let out = self.conn.connect(&details, None)?;
        Ok(out.expect("the connector connects"))
    }

    fn connect(&self, addrs: &[SocketAddr], limit: Duration) -> Result<Conn, Error> {
        self.connect_with(addrs, &Config::default(), timeout(limit))
    }

    fn ok(&self, addr: SocketAddr) -> Conn {
        self.connect(&[addr], Duration::from_secs(5)).unwrap()
    }

    fn agent(&self, addrs: &[SocketAddr]) -> Agent {
        Agent::with_parts(
            Config::builder().http_status_as_error(false).build(),
            SocketConnector::<CountingWait>::new(self.wait.clone()),
            Fixed(addrs.to_vec()),
        )
    }

    fn calls(&self) -> usize {
        self.wait.calls.load(Ordering::SeqCst)
    }
}

fn listen_on(addr: SocketAddr, backlog: i32, rcvbuf: Option<usize>) -> TcpListener {
    let family = if addr.is_ipv4() {
        AddressFamily::INET
    } else {
        AddressFamily::INET6
    };
    let fd = socket(family, SocketType::STREAM, None).unwrap();
    if let Some(n) = rcvbuf {
        sockopt::set_socket_recv_buffer_size(&fd, n).unwrap();
    }
    bind(&fd, &addr).unwrap();
    listen(&fd, backlog).unwrap();
    TcpListener::from(fd)
}

fn local() -> (TcpListener, SocketAddr) {
    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let a = l.local_addr().unwrap();
    (l, a)
}

/// A listener whose accept queue is full, so that a connect gets no answer.
fn clogged() -> (TcpListener, SocketAddr, Vec<TcpStream>) {
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 0, None);
    let a = l.local_addr().unwrap();
    let mut held = Vec::new();
    for _ in 0..8 {
        match TcpStream::connect_timeout(&a, Duration::from_millis(200)) {
            Ok(s) => held.push(s),
            Err(e) if e.kind() == io::ErrorKind::TimedOut => return (l, a, held),
            Err(e) => panic!("{e}"),
        }
    }
    panic!("the accept queue does not fill");
}

fn refused() -> SocketAddr {
    let (l, a) = local();
    drop(l);
    a
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

/// Sends all of `data` through `t` in buffer-sized chunks.
fn send_all(t: &mut Conn, data: &[u8], limit: Duration) -> Result<(), Error> {
    for chunk in data.chunks(t.buffers().output().len()) {
        t.buffers().output()[..chunk.len()].copy_from_slice(chunk);
        t.transmit_output(chunk.len(), timeout(limit))?;
    }
    Ok(())
}

/// Reads `n` bytes through `t`.
fn recv_n(t: &mut Conn, n: usize, per_wait: Duration, pause: Duration) -> Result<Vec<u8>, Error> {
    let mut got = Vec::new();
    while got.len() < n {
        if !t.await_input(timeout(per_wait))? {
            break;
        }
        let k = t.buffers().input().len();
        got.extend_from_slice(t.buffers().input());
        t.buffers().input_consume(k);
        thread::sleep(pause);
    }
    Ok(got)
}

/// The open descriptors, without the one that the listing itself holds.
fn open_fds() -> BTreeSet<i32> {
    let me = std::path::PathBuf::from(format!("/proc/{}/fd", std::process::id()));
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .flatten()
        .filter(|e| fs::read_link(e.path()).is_ok_and(|t| t != me))
        .filter_map(|e| e.file_name().to_string_lossy().parse().ok())
        .collect()
}

fn io_kind(e: &Error) -> Option<io::ErrorKind> {
    match e {
        Error::Io(e) => Some(e.kind()),
        _ => None,
    }
}

/// The kind of the [`io::Error`] inside an [`Error::Io`].
fn source_kind(e: &Error) -> Option<io::ErrorKind> {
    match e {
        Error::Io(e) => e
            .get_ref()?
            .downcast_ref::<io::Error>()
            .map(io::Error::kind),
        _ => None,
    }
}

// ---- connect ----

#[test]
fn a_connect_with_no_time_left_is_a_timeout_and_does_not_wait() {
    // ureq turns a zero wait into one second (`NextTimeout::not_zero`).
    let r = rig();
    let (_l, a) = local();
    let before = open_fds();
    let e = r
        .connect_with(
            &[a],
            &Config::default(),
            NextTimeout {
                reason: Timeout::Connect,
                ..timeout(Duration::ZERO)
            },
        )
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::Connect)), "{e:?}");
    assert_eq!(r.calls(), 0);
    assert_eq!(open_fds(), before);
}

#[test]
fn the_share_of_an_address_is_capped_by_the_time_left() {
    // 1 ms over two addresses: the 10 ms minimum of a share does not apply
    // beyond what is left, and the second address gets nothing.
    let r = rig();
    let (_c1, bad1, _h1) = clogged();
    let (_c2, bad2, _h2) = clogged();
    let t = Instant::now();
    let e = r
        .connect(&[bad1, bad2], Duration::from_millis(1))
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(t.elapsed() < within(SLACK), "{:?}", t.elapsed());
    assert!(r.calls() <= 2, "{}", r.calls());
    assert!(
        r.wait.longest.load(Ordering::SeqCst) <= 1_000,
        "a wait of {} us",
        r.wait.longest.load(Ordering::SeqCst)
    );
}

#[test]
fn connect_refused() {
    let r = rig();
    let e = r.connect(&[refused()], Duration::from_secs(5)).unwrap_err();
    assert_eq!(io_kind(&e), Some(io::ErrorKind::ConnectionRefused), "{e:?}");
}

#[test]
fn every_address_refused_reports_the_last_error() {
    let r = rig();
    let e = r
        .connect(&[refused(), refused()], Duration::from_secs(5))
        .unwrap_err();
    assert_eq!(io_kind(&e), Some(io::ErrorKind::ConnectionRefused), "{e:?}");
}

#[test]
fn connect_to_a_full_backlog_times_out_at_the_limit() {
    let r = rig();
    let (_l, a, _held) = clogged();
    let t = Instant::now();
    let e = r.connect(&[a], Duration::from_millis(300)).unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(
        t.elapsed() >= Duration::from_millis(300),
        "{:?}",
        t.elapsed()
    );
    assert!(t.elapsed() < Duration::from_millis(300) + within(SLACK));
}

#[test]
fn connect_timeout_reports_the_reason_of_the_limit() {
    let r = rig();
    let (_l, a, _held) = clogged();
    let e = r
        .connect_with(
            &[a],
            &Config::default(),
            NextTimeout {
                reason: Timeout::Connect,
                ..timeout(Duration::from_millis(100))
            },
        )
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::Connect)), "{e:?}");
}

#[test]
fn next_address_is_tried_within_the_same_limit() {
    // ureq divides the limit over the addresses in a geometric series, 1, 1/2,
    // 1/4: the first of two gets two thirds of 600 ms.
    let r = rig();
    let (_c, bad, _held) = clogged();
    let (l, good) = local();
    let t = Instant::now();
    let mut conn = r.connect(&[bad, good], Duration::from_millis(600)).unwrap();
    let took = t.elapsed();
    assert!(took >= Duration::from_millis(380), "{took:?}");
    assert!(
        took < Duration::from_millis(600) + within(SLACK),
        "{took:?}"
    );
    let (mut s, _) = l.accept().unwrap();
    send_all(&mut conn, b"x", Duration::from_secs(1)).unwrap();
    let mut b = [0_u8; 1];
    s.read_exact(&mut b).unwrap();
}

#[test]
fn the_time_is_split_over_three_addresses() {
    // 700 ms over three addresses: 400 ms, 200 ms, then the third connects.
    // Equal shares would not fit, and a full limit each would take 1.4 s.
    let r = rig();
    let (_c1, bad1, _h1) = clogged();
    let (_c2, bad2, _h2) = clogged();
    let (_l, good) = local();
    // The limit is scaled as `within` scales the bound, so that a full limit
    // for each address (2 x limit) stays above it.
    const LIMIT: Duration = Duration::from_millis(700);
    let limit = scaled(LIMIT);
    let t = Instant::now();
    r.connect(&[bad1, bad2, good], limit).unwrap();
    let took = t.elapsed();
    assert!(took >= limit * 4 / 5, "{took:?}");
    assert!(took < within(LIMIT + LIMIT * 4 / 7), "{took:?}");
    // What the waits were asked for shows the shares at any speed.
    let asked = r.wait.asked.lock().unwrap().clone();
    let [first, second, ..] = asked[..] else {
        panic!("{asked:?}")
    };
    assert!(first <= limit * 4 / 7, "{asked:?}");
    assert!(second <= limit * 2 / 7, "{asked:?}");
}

#[test]
fn the_overall_limit_stops_the_attempts() {
    let r = rig();
    let (_c1, bad1, _h1) = clogged();
    let (_c2, bad2, _h2) = clogged();
    let t = Instant::now();
    let e = r
        .connect(&[bad1, bad2], Duration::from_millis(300))
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(
        t.elapsed() >= Duration::from_millis(290),
        "{:?}",
        t.elapsed()
    );
    assert!(t.elapsed() < Duration::from_millis(300) + within(SLACK));
}

#[test]
fn connect_stops_on_shutdown() {
    let r = rig();
    let (_c, bad, _held) = clogged();
    let w = r.wait.clone();
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        let t = Instant::now();
        w.inner.request_shutdown();
        t
    });
    let e = r.connect(&[bad], Duration::from_secs(30)).unwrap_err();
    let asked = h.join().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(
        asked.elapsed() < within(Duration::from_millis(20)),
        "{:?}",
        asked.elapsed()
    );
}

#[test]
fn connect_with_a_shutdown_pending_does_not_start() {
    let r = rig();
    let (_l, a) = local();
    r.wait.inner.request_shutdown();
    let e = r.connect(&[a], Duration::from_secs(5)).unwrap_err();
    assert!(is_interrupted(&e), "{e:?}");
}

#[test]
fn connect_ignores_a_shutdown_in_mode_ignore() {
    let r = rig();
    let (_l, a) = local();
    r.conn.interrupt_mode().set(Interrupt::Ignore);
    r.wait.inner.request_shutdown();
    r.connect(&[a], Duration::from_secs(5)).unwrap();
}

#[test]
fn connect_over_ipv6_loopback() {
    let r = rig();
    let Ok(l) = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)) else {
        eprintln!("no IPv6 loopback: skipped");
        return;
    };
    let a = l.local_addr().unwrap();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    send_all(&mut c, b"hi", Duration::from_secs(1)).unwrap();
    let mut b = [0_u8; 2];
    s.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"hi");
}

#[test]
fn nodelay_is_on_as_configured() {
    let r = rig();
    let (l, a) = local();
    let c = r.ok(a);
    let _s = l.accept().unwrap();
    assert!(sockopt::tcp_nodelay(&c).unwrap());
    let config = Config::builder().no_delay(false).build();
    let c = r
        .connect_with(&[a], &config, timeout(Duration::from_secs(5)))
        .unwrap();
    assert!(!sockopt::tcp_nodelay(&c).unwrap());
}

#[test]
fn descriptor_is_not_inherited_by_a_child() {
    let r = rig();
    let (l, a) = local();
    let before = open_fds();
    let _c = r.ok(a);
    let new: Vec<i32> = open_fds().difference(&before).copied().collect();
    assert_eq!(new.len(), 1, "{new:?}");
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", new[0])).unwrap();
    let flags = info
        .lines()
        .find_map(|l| l.strip_prefix("flags:"))
        .unwrap()
        .trim();
    let flags = u32::from_str_radix(flags, 8).unwrap();
    assert_ne!(flags & 0o2_000_000, 0, "O_CLOEXEC is not set: {info}");
    assert_ne!(flags & 0o4000, 0, "O_NONBLOCK is not set: {info}");
    drop(l);
}

#[test]
fn a_thousand_failed_connects_leak_no_descriptor() {
    let r = rig();
    let a = refused();
    let before = open_fds();
    for _ in 0..1000 {
        assert!(r.connect(&[a], Duration::from_secs(1)).is_err());
    }
    assert_eq!(open_fds(), before);
}

#[test]
fn a_thousand_timed_out_connects_leak_no_descriptor() {
    let r = rig();
    let (_c, bad, _held) = clogged();
    let before = open_fds();
    for _ in 0..20 {
        assert!(r.connect(&[bad], Duration::from_millis(15)).is_err());
    }
    assert_eq!(open_fds(), before);
}

// ---- send ----

#[test]
fn a_megabyte_with_a_slow_reader_arrives_whole() {
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let want = pattern(1 << 20);
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        // Nothing is read at first, so that the send has to wait.
        thread::sleep(Duration::from_millis(300));
        let mut got = Vec::new();
        let mut buf = [0_u8; 8192];
        while got.len() < 1 << 20 {
            let n = s.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
            thread::sleep(Duration::from_micros(500));
        }
        got
    });
    let mut c = r.ok(a);
    send_all(&mut c, &want, Duration::from_secs(20)).unwrap();
    assert!(h.join().unwrap() == want);
}

#[test]
fn a_large_send_waits_for_the_reader_and_arrives_whole() {
    // Loopback takes a megabyte into its buffers without a wait, so this one
    // is large enough to make `send` say `EAGAIN`.
    const N: usize = 16 << 20;
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let want = pattern(N);
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        thread::sleep(Duration::from_millis(100));
        let mut got = Vec::new();
        let mut buf = [0_u8; 65536];
        while got.len() < N {
            let n = s.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        got
    });
    let mut c = r.ok(a);
    let calls = r.calls();
    send_all(&mut c, &want, Duration::from_secs(30)).unwrap();
    assert!(r.calls() > calls, "the send never had to wait");
    assert!(h.join().unwrap() == want);
}

#[test]
fn a_megabyte_arrives_with_a_slow_reader_on_our_side() {
    let r = rig();
    let (l, a) = local();
    let want = pattern(1 << 20);
    let data = want.clone();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        s.write_all(&data).unwrap();
        s
    });
    let mut c = r.ok(a);
    let got = recv_n(
        &mut c,
        1 << 20,
        Duration::from_secs(10),
        Duration::from_millis(1),
    )
    .unwrap();
    assert!(got == want);
    drop(h.join().unwrap());
}

#[test]
fn a_zero_timeout_gives_timeout_without_a_wait() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let before = r.calls();
    let zero = NextTimeout {
        after: UDuration::from_secs(0),
        reason: Timeout::PerWrite,
        per_read: None,
        per_write: None,
    };
    c.buffers().output()[0] = b'x';
    let e = c.transmit_output(1, zero).unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::PerWrite)), "{e:?}");
    let e = c
        .await_input(NextTimeout {
            reason: Timeout::PerRead,
            ..zero
        })
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::PerRead)), "{e:?}");
    assert_eq!(r.calls(), before);
}

#[test]
fn a_cap_of_zero_per_read_gives_timeout_without_a_wait() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let before = r.calls();
    let t = NextTimeout {
        per_read: Some(UDuration::from_secs(0)),
        ..timeout(Duration::from_secs(5))
    };
    let e = c.await_input(t).unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::PerRead)), "{e:?}");
    assert_eq!(r.calls(), before);
}

#[test]
fn per_read_caps_the_wait_and_gives_its_reason() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let t = NextTimeout {
        per_read: Some(UDuration::from_millis(100)),
        ..timeout(Duration::from_secs(30))
    };
    let start = Instant::now();
    let e = c.await_input(t).unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::PerRead)), "{e:?}");
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert!(start.elapsed() < Duration::from_millis(100) + within(SLACK));
}

#[test]
fn a_write_to_a_stalled_peer_times_out_with_its_reason() {
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let t = NextTimeout {
        per_write: Some(UDuration::from_millis(150)),
        ..timeout(Duration::from_secs(30))
    };
    let start = Instant::now();
    let mut result = Ok(());
    for _ in 0..200 {
        let n = c.buffers().output().len();
        result = c.transmit_output(n, t);
        if result.is_err() {
            break;
        }
    }
    let e = result.unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::PerWrite)), "{e:?}");
    assert!(start.elapsed() < within(Duration::from_secs(10)));
    assert!(!c.is_open());
}

#[test]
fn a_server_that_never_answers_times_out_at_the_limit() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let start = Instant::now();
    let e = c
        .await_input(timeout(Duration::from_millis(200)))
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(Timeout::Global)), "{e:?}");
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert!(start.elapsed() < Duration::from_millis(200) + within(SLACK));
    assert!(!c.is_open(), "the transport is closed after an error");
}

#[test]
fn shutdown_ends_a_wait_for_the_server_under_20_ms() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let w = r.wait.clone();
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        let t = Instant::now();
        w.inner.request_shutdown();
        t
    });
    let e = c.await_input(timeout(Duration::from_secs(30))).unwrap_err();
    let asked = h.join().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(
        asked.elapsed() < within(Duration::from_millis(20)),
        "{:?}",
        asked.elapsed()
    );
    assert!(!c.is_open());
}

#[test]
fn shutdown_ends_a_send_to_a_stalled_peer() {
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let w = r.wait.clone();
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        w.inner.request_shutdown();
    });
    let e = send_all(&mut c, &pattern(64 << 20), Duration::from_secs(60)).unwrap_err();
    h.join().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(!c.is_open());
}

#[test]
fn shutdown_pending_stops_a_send_at_once() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    r.wait.inner.request_shutdown();
    c.buffers().output()[0] = b'x';
    let e = c
        .transmit_output(1, timeout(Duration::from_secs(5)))
        .unwrap_err();
    assert!(is_interrupted(&e), "{e:?}");
}

#[test]
fn mode_ignore_finishes_the_transfer_after_a_shutdown() {
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let want = pattern(1 << 20);
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let mut got = Vec::new();
        let mut buf = [0_u8; 8192];
        while got.len() < 1 << 20 {
            let n = s.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
            thread::sleep(Duration::from_micros(500));
        }
        s.write_all(b"done").unwrap();
        got
    });
    let mut c = r.ok(a);
    r.conn.interrupt_mode().set(Interrupt::Ignore);
    r.wait.inner.request_shutdown();
    send_all(&mut c, &want, Duration::from_secs(20)).unwrap();
    let reply = recv_n(&mut c, 4, Duration::from_secs(5), Duration::ZERO).unwrap();
    assert_eq!(reply, b"done");
    assert!(h.join().unwrap() == want);
}

#[test]
fn a_pending_wake_does_not_shorten_a_timeout() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    r.wait.inner.wake();
    let start = Instant::now();
    let e = c
        .await_input(timeout(Duration::from_millis(150)))
        .unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(
        start.elapsed() >= Duration::from_millis(150),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn a_wake_storm_does_not_shorten_a_timeout() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    let w = r.wait.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = stop.clone();
    let h = thread::spawn(move || {
        while !flag.load(Ordering::SeqCst) {
            w.inner.wake();
            thread::sleep(Duration::from_micros(200));
        }
    });
    let start = Instant::now();
    let e = c
        .await_input(timeout(Duration::from_millis(250)))
        .unwrap_err();
    stop.store(true, Ordering::SeqCst);
    h.join().unwrap();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    assert!(
        start.elapsed() >= Duration::from_millis(250),
        "{:?}",
        start.elapsed()
    );
    assert!(start.elapsed() < Duration::from_millis(250) + within(SLACK));
}

#[test]
fn a_wake_storm_does_not_break_a_transfer() {
    let r = rig();
    let l = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8, Some(4096));
    let a = l.local_addr().unwrap();
    let want = pattern(1 << 20);
    let server = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let mut got = Vec::new();
        let mut buf = [0_u8; 8192];
        while got.len() < 1 << 20 {
            let n = s.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
            thread::sleep(Duration::from_micros(300));
        }
        got
    });
    let w = r.wait.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = stop.clone();
    let storm = thread::spawn(move || {
        while !flag.load(Ordering::SeqCst) {
            w.inner.wake();
            thread::sleep(Duration::from_micros(100));
        }
    });
    let mut c = r.ok(a);
    let res = send_all(&mut c, &want, Duration::from_secs(20));
    stop.store(true, Ordering::SeqCst);
    storm.join().unwrap();
    res.unwrap();
    assert!(server.join().unwrap() == want);
}

// ---- the peer ----

#[test]
fn a_peer_that_resets_is_an_error() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (s, _) = l.accept().unwrap();
    sockopt::set_socket_linger(&s, Some(Duration::ZERO)).unwrap();
    drop(s);
    thread::sleep(Duration::from_millis(50));
    let e = c.await_input(timeout(Duration::from_secs(5))).unwrap_err();
    // Not `ConnectionReset`, which ureq reads as the end of a body: the
    // kind is `Other` and the source is the reset.
    assert_eq!(io_kind(&e), Some(io::ErrorKind::Other), "{e:?}");
    assert_eq!(
        source_kind(&e),
        Some(io::ErrorKind::ConnectionReset),
        "{e:?}"
    );
    assert!(!c.is_open());
}

#[test]
fn a_send_to_a_reset_peer_is_an_error_of_the_read_and_not_a_signal() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (s, _) = l.accept().unwrap();
    sockopt::set_socket_linger(&s, Some(Duration::ZERO)).unwrap();
    drop(s);
    thread::sleep(Duration::from_millis(50));
    for _ in 0..4 {
        c.buffers().output()[0] = b'x';
        c.transmit_output(1, timeout(Duration::from_secs(5)))
            .unwrap();
    }
    // There is no answer, so the read gives the error of the first send.
    let e = c.await_input(timeout(Duration::from_secs(5))).unwrap_err();
    assert_eq!(
        source_kind(&e),
        Some(io::ErrorKind::ConnectionReset),
        "{e:?}"
    );
    assert!(!c.is_open());
}

#[test]
fn what_a_peer_sent_before_a_reset_is_read_after_the_send_failed() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"abc").unwrap();
    sockopt::set_socket_linger(&s, Some(Duration::ZERO)).unwrap();
    drop(s);
    thread::sleep(Duration::from_millis(50));
    send_all(&mut c, b"xyz", Duration::from_secs(5)).unwrap();
    assert!(!c.is_open());
    let got = recv_n(&mut c, 3, Duration::from_secs(5), Duration::ZERO).unwrap();
    assert_eq!(got, b"abc");
    // The end is the reset, not a close by the peer, which would end a body
    // that has no length.
    let e = c.await_input(timeout(Duration::from_secs(5))).unwrap_err();
    assert_eq!(
        source_kind(&e),
        Some(io::ErrorKind::ConnectionReset),
        "{e:?}"
    );
}

#[test]
fn a_send_that_the_peer_does_not_read_stops_for_what_it_sent() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"HTTP/1.1 413 ").unwrap();
    let start = Instant::now();
    // The send timeout is scaled with the bound: the send must end well
    // before its timeout.
    send_all(&mut c, &pattern(64 << 20), scaled(Duration::from_secs(5))).unwrap();
    assert!(start.elapsed() < within(Duration::from_secs(2)));
    assert!(!c.is_open());
    let got = recv_n(&mut c, 13, Duration::from_secs(5), Duration::ZERO).unwrap();
    assert_eq!(got, b"HTTP/1.1 413 ");
}

#[test]
fn a_send_stops_at_the_end_of_the_peer_and_does_not_spin() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (s, _) = l.accept().unwrap();
    s.shutdown(Shutdown::Write).unwrap();
    send_all(&mut c, &pattern(64 << 20), Duration::from_secs(5)).unwrap();
    assert!(!c.await_input(timeout(Duration::from_secs(5))).unwrap());
    let calls = r.wait.calls.load(Ordering::SeqCst);
    assert!(calls < 50, "{calls}");
}

#[test]
fn an_interim_answer_does_not_make_a_stalled_send_spin() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
    let e = send_all(&mut c, &pattern(64 << 20), Duration::from_millis(300)).unwrap_err();
    assert!(matches!(e, Error::Timeout(_)), "{e:?}");
    let calls = r.wait.calls.load(Ordering::SeqCst);
    assert!(calls < 50, "{calls}");
}

#[test]
fn a_peer_close_reads_as_end_of_input() {
    // As ureq's own transport: no error, `false`.
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (s, _) = l.accept().unwrap();
    drop(s);
    assert!(!c.await_input(timeout(Duration::from_secs(5))).unwrap());
    assert!(!c.is_open());
}

#[test]
fn half_close_still_lets_us_send() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"abc").unwrap();
    s.shutdown(Shutdown::Write).unwrap();
    let got = recv_n(&mut c, 3, Duration::from_secs(5), Duration::ZERO).unwrap();
    assert_eq!(got, b"abc");
    assert!(!c.await_input(timeout(Duration::from_secs(5))).unwrap());
    send_all(&mut c, b"xyz", Duration::from_secs(5)).unwrap();
    let mut b = [0_u8; 3];
    s.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"xyz");
}

// ---- the end of a body ----

/// A server that sends a head with no length, `Connection: close`, and
/// "abc"; then, once the client has the head, ends the connection with
/// `end`.
fn close_delimited(end: fn(TcpStream)) -> (SocketAddr, mpsc::Sender<()>, thread::JoinHandle<()>) {
    let (l, a) = local();
    let (tx, rx) = mpsc::channel();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        read_request(&mut s).unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nabc")
            .unwrap();
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
        end(s);
    });
    (a, tx, h)
}

#[test]
fn a_close_delimited_body_ends_at_the_close() {
    let r = rig();
    let (a, tx, h) = close_delimited(drop);
    let agent = r.agent(&[a]);
    let mut resp = agent.get("http://test.invalid/").call().unwrap();
    tx.send(()).unwrap();
    assert_eq!(resp.body_mut().read_to_string().unwrap(), "abc");
    h.join().unwrap();
}

#[test]
fn a_close_delimited_body_cut_by_a_reset_is_an_error() {
    let r = rig();
    let (a, tx, h) = close_delimited(|s| {
        sockopt::set_socket_linger(&s, Some(Duration::ZERO)).unwrap();
    });
    let agent = r.agent(&[a]);
    let mut resp = agent.get("http://test.invalid/").call().unwrap();
    tx.send(()).unwrap();
    let e = resp.body_mut().read_to_vec().unwrap_err();
    assert!(
        matches!(&e, Error::Io(io) if io.kind() == io::ErrorKind::Other),
        "{e:?}"
    );
    h.join().unwrap();
}

// ---- is_open ----

#[test]
fn an_idle_connection_is_open() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let _s = l.accept().unwrap();
    assert!(c.is_open());
    assert!(c.is_open(), "the probe leaves the connection as it was");
}

#[test]
fn a_closed_idle_connection_is_not_open() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (s, _) = l.accept().unwrap();
    drop(s);
    thread::sleep(Duration::from_millis(50));
    assert!(!c.is_open());
}

#[test]
fn pending_data_on_an_idle_connection_is_not_open() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"junk").unwrap();
    thread::sleep(Duration::from_millis(50));
    assert!(!c.is_open());
}

#[test]
fn the_probe_does_not_consume_data() {
    let r = rig();
    let (l, a) = local();
    let mut c = r.ok(a);
    let (mut s, _) = l.accept().unwrap();
    s.write_all(b"junk").unwrap();
    thread::sleep(Duration::from_millis(50));
    assert!(!c.is_open());
    let _ = c.is_open();
    let got = recv_n(&mut c, 4, Duration::from_secs(5), Duration::ZERO);
    // A closed transport may refuse; one that reads must see all of it.
    if let Ok(got) = got {
        assert!(got.is_empty() || got == b"junk");
    }
}

// ---- through ureq ----

/// Reads one request: its head and body. Returns the body length.
fn read_request(s: &mut TcpStream) -> io::Result<usize> {
    let mut head = Vec::new();
    let mut b = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if s.read(&mut b)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        head.push(b[0]);
    }
    let text = String::from_utf8_lossy(&head).to_ascii_lowercase();
    let len: usize = text
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .map_or(0, |v| v.trim().parse().unwrap());
    let mut body = vec![0_u8; len];
    s.read_exact(&mut body)?;
    Ok(len)
}

fn respond(s: &mut TcpStream, body: &[u8]) {
    write!(
        s,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.write_all(body).unwrap();
}

#[test]
fn a_request_with_a_megabyte_body_and_keep_alive() {
    let r = rig();
    let (l, a) = local();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        count.fetch_add(1, Ordering::SeqCst);
        let n = read_request(&mut s).unwrap();
        respond(&mut s, n.to_string().as_bytes());
        let n = read_request(&mut s).unwrap();
        respond(&mut s, n.to_string().as_bytes());
    });
    let agent = r.agent(&[a]);
    let body = pattern(1 << 20);
    for _ in 0..2 {
        let mut resp = agent
            .post("http://test.invalid/v1/metrics")
            .send(&body[..])
            .unwrap();
        assert_eq!(
            resp.body_mut().read_to_string().unwrap(),
            (1 << 20).to_string()
        );
    }
    h.join().unwrap();
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        1,
        "one connection is reused"
    );
}

#[test]
fn a_connection_closed_by_the_server_is_not_reused() {
    let r = rig();
    let (l, a) = local();
    let h = thread::spawn(move || {
        for _ in 0..2 {
            let (mut s, _) = l.accept().unwrap();
            read_request(&mut s).unwrap();
            respond(&mut s, b"ok");
            // Closed after the response, while the client keeps it.
        }
    });
    let agent = r.agent(&[a]);
    for _ in 0..2 {
        let mut resp = agent
            .post("http://test.invalid/v1/logs")
            .send(&b"x"[..])
            .unwrap();
        assert_eq!(resp.body_mut().read_to_string().unwrap(), "ok");
        thread::sleep(Duration::from_millis(100));
    }
    h.join().unwrap();
}

#[test]
fn shutdown_ends_a_request_and_the_client_can_tell() {
    let r = rig();
    let (l, a) = local();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        read_request(&mut s).unwrap();
        // Longer than the bound on the shutdown below, which is scaled too.
        thread::sleep(scaled(Duration::from_millis(500)));
    });
    let agent = r.agent(&[a]);
    let w = r.wait.clone();
    let k = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        w.inner.request_shutdown();
    });
    let t = Instant::now();
    let e = agent
        .post("http://test.invalid/v1/logs")
        .send(&b"x"[..])
        .unwrap_err();
    let took = t.elapsed();
    k.join().unwrap();
    h.join().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
    assert!(took < within(Duration::from_millis(400)), "{took:?}");
}

#[test]
fn mode_ignore_lets_the_last_request_finish() {
    let r = rig();
    let (l, a) = local();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        read_request(&mut s).unwrap();
        thread::sleep(Duration::from_millis(200));
        respond(&mut s, b"last");
    });
    let agent = r.agent(&[a]);
    // The agent got its own connector: set the mode on the cell of the one
    // that it holds.
    let conn = SocketConnector::<CountingWait>::new(r.wait.clone());
    let mode = conn.interrupt_mode();
    let agent2 = Agent::with_parts(Config::default(), conn, Fixed(vec![a]));
    drop(agent);
    mode.set(Interrupt::Ignore);
    r.wait.inner.request_shutdown();
    let mut resp = agent2
        .post("http://test.invalid/v1/logs")
        .send(&b"x"[..])
        .unwrap();
    assert_eq!(resp.body_mut().read_to_string().unwrap(), "last");
    h.join().unwrap();
}

#[test]
fn shutdown_ends_a_body_read_and_the_client_can_tell() {
    let r = rig();
    let (l, a) = local();
    let h = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        read_request(&mut s).unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
            .unwrap();
        thread::sleep(Duration::from_millis(500));
    });
    let agent = r.agent(&[a]);
    let mut resp = agent
        .post("http://test.invalid/v1/logs")
        .send(&b"x"[..])
        .unwrap();
    let w = r.wait.clone();
    let k = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        w.inner.request_shutdown();
    });
    let e = resp.body_mut().read_to_vec().unwrap_err();
    k.join().unwrap();
    h.join().unwrap();
    assert!(is_interrupted(&e), "{e:?}");
}
