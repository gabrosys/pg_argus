//! The socket transport of the HTTP client (design section 9.1).
//!
//! [`SocketConnector`] is a ureq [`Connector`] that opens a non-blocking
//! TCP socket and [`SocketTransport`] is its [`Transport`]. Every wait goes
//! through [`Wait`], so that a shutdown ends a connect, a send or a receive
//! at once: PostgreSQL installs its signal handlers with `SA_RESTART`, and
//! a blocking read would not return. The crate has no `unsafe` code, so the
//! sockets are made with `rustix`.
//!
//! The transport never blocks in a system call: it sends and receives with
//! `MSG_DONTWAIT`, waits when the call says `EAGAIN`, and sends with
//! `MSG_NOSIGNAL`, so that a closed peer is an error and never a `SIGPIPE`
//! for the exporter.
//!
//! # Interrupt mode
//!
//! A send normally stops on shutdown, but the last send of the logs
//! exporter, made after SIGTERM, must not (section 9.1). ureq passes no
//! such option to a transport, so the connector holds it in a cell shared
//! with the client, [`InterruptMode`]. The client sets it before each call
//! and a transport reads it at each wait, so that the mode of the request in
//! flight applies. The process has one request in flight (section 9.1), so
//! nothing races on it.
//!
//! # An answer before the request is sent
//!
//! A server may answer before it has read the whole request, for example
//! with a 413 or a 401, and close the connection or read no further. The
//! answer is what the retry code needs, so a send that cannot go on looks for
//! it: when the socket buffer is full and the peer has sent something or
//! closed its side, and when the send meets `EPIPE` or `ECONNRESET`. The rest
//! of the output is then discarded, as if it had been sent, and the next
//! [`Transport::await_input`] reads what the peer sent. The connection is not
//! closed for it, but it is never open for another request. After `EPIPE` or
//! `ECONNRESET` with no answer, that read gives the error of the send.
//!
//! A full buffer alone does not cut a request: a server may answer at the
//! headers and still read the body. With an answer pending, a send waits for
//! room for up to one second in all (any bytes sent start it again) before
//! it stops for the answer. A closed side of the peer stops it at once.
//!
//! An interim answer (1xx) ends no send: a server that asks for the body gets
//! it. Under TLS the bytes can also be a session ticket, which only the layer
//! above can tell, so it sends through [`SendSome`] and decides itself.
//!
//! # Errors
//!
//! A shutdown ends a call with an [`Error::Io`] whose source is
//! [`Interrupted`]; [`is_interrupted`] and [`is_interrupted_io`] recognise
//! it. After any error that a call returns the transport is closed and
//! [`Transport::is_open`] says no.

use std::fmt;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use rustix::io::Errno;
use rustix::net::{
    AddressFamily, RecvFlags, SendFlags, Shutdown, SocketFlags, SocketType, connect, recv, send,
    socket_with, sockopt,
};
use ureq::config::Config;
use ureq::unversioned::transport::time::{Duration as UDuration, Instant as UInstant};
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, LazyBuffers, NextTimeout, ShutdownHandle, Transport,
};
use ureq::{Error, Timeout};

use super::lookup::LookupError;
use super::wait::{Interest, Interrupt, Wait, Woken};
use crate::clock::Mono;

/// The least time one address gets, as in ureq's own TCP transport.
const MIN_PER_ADDRESS: Duration = Duration::from_millis(10);

const ON_SHUTDOWN: u8 = 0;
const IGNORE: u8 = 1;

/// The interrupt mode of the request in flight, shared between a
/// [`SocketConnector`] and the client that drives it.
///
/// Cloning gives another handle to the same cell. The default is
/// [`Interrupt::OnShutdown`]. The client sets the mode before each call
/// and every wait of that call reads it; the process has one request in
/// flight, so a set and a wait never race.
#[derive(Debug, Clone, Default)]
pub struct InterruptMode(Arc<AtomicU8>);

impl InterruptMode {
    /// Sets the mode for the calls that follow.
    pub fn set(&self, mode: Interrupt) {
        let v = match mode {
            Interrupt::OnShutdown => ON_SHUTDOWN,
            Interrupt::Ignore => IGNORE,
        };
        self.0.store(v, Ordering::SeqCst);
    }

    /// The mode now set.
    #[must_use]
    pub fn get(&self) -> Interrupt {
        match self.0.load(Ordering::SeqCst) {
            IGNORE => Interrupt::Ignore,
            _ => Interrupt::OnShutdown,
        }
    }
}

/// Whether the request in flight was cut short: the rest of its output was
/// discarded, because the peer answered early or the connection broke.
///
/// It is shared as [`InterruptMode`] is: cloning gives another handle to the
/// same cell. The client clears it before a request. A success that answers
/// a request cut short does not mean that the peer has the data.
#[derive(Debug, Clone, Default)]
pub struct CutShort(Arc<AtomicBool>);

impl CutShort {
    /// Forgets the request before.
    pub fn clear(&self) {
        self.0.store(false, Ordering::SeqCst);
    }

    /// Whether a request was cut short since it was cleared.
    #[must_use]
    pub fn get(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    fn set(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The transport stopped because a shutdown is pending.
///
/// It is the source of the [`io::Error`] in an [`Error::Io`]; test for it
/// with [`is_interrupted`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Interrupted;

impl fmt::Display for Interrupted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("operation interrupted by a shutdown request")
    }
}

impl std::error::Error for Interrupted {}

fn interrupted() -> Error {
    Error::Io(io::Error::other(Interrupted))
}

/// Whether `error` is the end of a call by a shutdown: from a wait of the
/// transport, or from the host name lookup ([`LookupError::Shutdown`]).
#[must_use]
pub fn is_interrupted(error: &Error) -> bool {
    match error {
        Error::Io(e) => is_interrupted_io(e),
        Error::Other(e) => {
            e.is::<Interrupted>()
                || e.downcast_ref::<LookupError>()
                    .is_some_and(|l| *l == LookupError::Shutdown)
        }
        _ => false,
    }
}

/// Whether `error` is the end of a call by a shutdown, as an [`io::Error`]:
/// the form in which ureq returns a failure while a response body is read.
#[must_use]
pub fn is_interrupted_io(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|e| e.is::<Interrupted>())
}

/// A ureq [`Connector`] that opens non-blocking TCP sockets and waits through
/// a [`Wait`].
///
/// It is the first connector of a chain: it ignores a connection that a
/// previous connector made, and it never makes a TLS or proxy connection.
#[derive(Debug)]
pub struct SocketConnector<W: Wait> {
    wait: Arc<W>,
    interrupt: InterruptMode,
    cut_short: CutShort,
}

impl<W: Wait> SocketConnector<W> {
    /// A connector that waits through `wait`, in mode
    /// [`Interrupt::OnShutdown`] until the client says otherwise.
    #[must_use]
    pub fn new(wait: Arc<W>) -> Self {
        Self {
            wait,
            interrupt: InterruptMode::default(),
            cut_short: CutShort::default(),
        }
    }

    /// The cell of the interrupt mode, to keep with the client.
    #[must_use]
    pub fn interrupt_mode(&self) -> InterruptMode {
        self.interrupt.clone()
    }

    /// The cell that says whether a request was cut short, to keep with the
    /// client.
    #[must_use]
    pub fn cut_short(&self) -> CutShort {
        self.cut_short.clone()
    }
}

/// The descriptor, shared weakly with ureq so that it can shut the
/// connection down from another handle.
#[derive(Debug)]
struct Sock(OwnedFd);

impl ShutdownHandle for Sock {
    fn shutdown(&self) {
        // An error means that the connection is already down.
        let _ = rustix::net::shutdown(&self.0, Shutdown::Both);
    }
}

impl<W: Wait> Connector<()> for SocketConnector<W> {
    type Out = SocketTransport<W>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        _chained: Option<()>,
    ) -> Result<Option<Self::Out>, Error> {
        let mode = self.interrupt.get();
        let fd = connect_any(&*self.wait, mode, details)?;
        let sock = Arc::new(Sock(fd));
        let shutdown: Weak<dyn ShutdownHandle> = Arc::downgrade(&sock) as Weak<dyn ShutdownHandle>;
        (details.register_shutdown)(shutdown)?;
        let config = details.config;
        Ok(Some(SocketTransport {
            sock,
            buffers: LazyBuffers::new(config.input_buffer_size(), config.output_buffer_size()),
            wait: self.wait.clone(),
            interrupt: self.interrupt.clone(),
            cut_short: self.cut_short.clone(),
            closed: false,
            stopped: false,
            broken: None,
            received: false,
            watch: true,
        }))
    }
}

/// The share of `total` for the address at `weight` of `total_weight`.
///
/// ureq gives each address a part of the time of the whole connect, in a
/// geometric series that sums to the whole: for 10 s and 4 addresses, 5.33 s,
/// 2.67 s, 1.33 s and 0.67 s, never less than 10 ms (`try_connect_with` in
/// ureq 3.5.2, `src/unversioned/transport/tcp.rs`, after curl's design).
fn share(total: Duration, weight: f64, total_weight: f64) -> Duration {
    let secs = total.as_secs_f64() * weight / total_weight;
    Duration::from_millis((secs * 1000.0) as u64).max(MIN_PER_ADDRESS)
}

/// Whether a failed connect concerns the address only, so that the next one
/// may work.
///
/// ureq's own transport moves on after a refused connection or a route
/// that does not exist (`is_addr_specific_error`, ureq 3.5.2). So does this
/// one, and also after what `socket(2)` and `connect(2)` report for one
/// address in a host with several: `EAFNOSUPPORT` and `EPROTONOSUPPORT` (no
/// IPv6 in the kernel), `EACCES` and `EPERM` (a firewall rule or an
/// address that may not be reached), `ETIMEDOUT` (the kernel gave up on
/// that address), `ECONNRESET`, `ECONNABORTED`, `EHOSTDOWN` and
/// `EADDRINUSE` (no local port for that route).
///
/// The test is on the error number: the kinds of `ECONNRESET` and
/// `ECONNABORTED` are not given to a caller (see [`io_error`]).
fn is_addr_specific(e: &io::Error) -> bool {
    let code = e.raw_os_error().or_else(|| {
        e.get_ref()?
            .downcast_ref::<io::Error>()
            .and_then(io::Error::raw_os_error)
    });
    let Some(code) = code else {
        return false;
    };
    [
        Errno::CONNREFUSED,
        Errno::HOSTUNREACH,
        Errno::NETUNREACH,
        Errno::NETDOWN,
        Errno::ADDRNOTAVAIL,
        Errno::AFNOSUPPORT,
        Errno::PROTONOSUPPORT,
        Errno::ACCESS,
        Errno::PERM,
        Errno::TIMEDOUT,
        Errno::CONNRESET,
        Errno::CONNABORTED,
        Errno::HOSTDOWN,
        Errno::ADDRINUSE,
    ]
    .iter()
    .any(|n| n.raw_os_error() == code)
}

pub(super) fn elapsed(start: UInstant, now: UInstant) -> Duration {
    match (start, now) {
        (UInstant::Exact(a), UInstant::Exact(b)) => b.saturating_duration_since(a),
        _ => Duration::ZERO,
    }
}

/// Tries the addresses in order, as ureq's TCP transport does: the time is
/// split in a geometric series, an address that was refused or is
/// unreachable leaves its share to the next, and the last error is the one
/// reported. A timeout reports the reason of `details.timeout` once its
/// whole time has passed.
///
/// No attempt gets more than the time left. A connect with no time left is a
/// timeout at once: ureq's `NextTimeout::not_zero` would turn a zero into one
/// second, and the minimum share of an address would let the attempts
/// outlast the limit.
fn connect_any<W: Wait>(
    wait: &W,
    mode: Interrupt,
    details: &ConnectionDetails,
) -> Result<OwnedFd, Error> {
    let total = exact(details.timeout.after);
    let time_left =
        || total.map(|t| t.saturating_sub(elapsed(details.now, (details.current_time)())));
    if total.is_some_and(|t| t.is_zero()) {
        return Err(Error::Timeout(details.timeout.reason));
    }
    let n = i32::try_from(details.addrs.len()).unwrap_or(i32::MAX);
    let total_weight = 2.0 * (1.0 - 0.5_f64.powi(n));
    let mut weight = 1.0_f64;
    let mut last: Option<Error> = None;
    for addr in details.addrs.iter() {
        let left = time_left();
        if left.is_some_and(|l| l.is_zero()) {
            return Err(Error::Timeout(details.timeout.reason));
        }
        let per_addr = total.map(|t| {
            let own = share(t, weight, total_weight);
            left.map_or(own, |l| own.min(l))
        });
        match connect_one(wait, mode, *addr, per_addr, details.config) {
            Ok(fd) => return Ok(fd),
            Err(Error::Io(e)) if is_addr_specific(&e) => {
                last = Some(Error::Io(e));
                // The weight stays: the address used no time (as ureq).
                continue;
            }
            Err(e @ Error::Timeout(_)) => {
                if time_left().is_some_and(|l| l.is_zero()) {
                    return Err(Error::Timeout(details.timeout.reason));
                }
                last = Some(e);
            }
            Err(e) => return Err(e),
        }
        weight /= 2.0;
    }
    Err(last.unwrap_or_else(|| {
        Error::Io(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "connection refused",
        ))
    }))
}

fn connect_one<W: Wait>(
    wait: &W,
    mode: Interrupt,
    addr: std::net::SocketAddr,
    limit: Option<Duration>,
    config: &Config,
) -> Result<OwnedFd, Error> {
    if mode == Interrupt::OnShutdown && wait.shutdown_requested() {
        return Err(interrupted());
    }
    let family = if addr.is_ipv4() {
        AddressFamily::INET
    } else {
        AddressFamily::INET6
    };
    let fd = socket_with(
        family,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(io_error)?;
    match connect(&fd, &addr) {
        Ok(()) => {}
        // A connect that a signal interrupted goes on in the background, as
        // one in progress does.
        Err(Errno::INPROGRESS | Errno::INTR) => {
            let deadline = deadline(limit);
            match wait_for(wait, &fd, Interest::Write, deadline, mode)? {
                Step::Ready => {}
                Step::TimedOut => return Err(Error::Timeout(Timeout::Connect)),
            }
            if let Err(e) = sockopt::socket_error(&fd).map_err(io_error)? {
                return Err(io_error(e));
            }
        }
        Err(e) => return Err(io_error(e)),
    }
    if config.no_delay() {
        sockopt::set_tcp_nodelay(&fd, true).map_err(io_error)?;
    }
    Ok(fd)
}

fn io_error(e: Errno) -> Error {
    Error::Io(not_an_end(io::Error::from(e)))
}

/// `error` with a kind that ureq does not read as the end of a body.
///
/// While it reads a body, ureq takes `UnexpectedEof`, `ConnectionReset` and
/// `ConnectionAborted` from a transport as the end of the stream. A body
/// that has no length ends at the close of the connection, so a reset or a
/// TLS stream cut without `close_notify` would pass for a whole body. Any
/// other kind is an error of the read. The error goes on as the source, so
/// that its kind and its message are not lost.
pub(super) fn not_an_end(error: io::Error) -> io::Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted => io::Error::other(error),
        _ => error,
    }
}

/// The monotonic point `after` from now; none means as far as the clock
/// goes.
fn deadline(after: Option<Duration>) -> Mono {
    Mono::now().saturating_add(after.unwrap_or(Duration::MAX))
}

enum Step {
    Ready,
    TimedOut,
}

/// Waits for `fd` until `deadline`. The caller has just seen `EAGAIN`, so a
/// deadline that has passed is a timeout, without a wait.
fn wait_for<W: Wait>(
    wait: &W,
    fd: &OwnedFd,
    interest: Interest,
    deadline: Mono,
    mode: Interrupt,
) -> Result<Step, Error> {
    let left = deadline.saturating_since(Mono::now());
    if left.is_zero() {
        return Ok(Step::TimedOut);
    }
    match wait.wait(Some(fd.as_fd()), interest, left, mode) {
        Ok(Woken::Ready) => Ok(Step::Ready),
        Ok(Woken::TimedOut) => Ok(Step::TimedOut),
        Ok(Woken::Shutdown) => Err(interrupted()),
        Err(e) => Err(Error::Io(e)),
    }
}

/// How a [`SendSome::send_some`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Sent {
    /// This many bytes were sent, at least one.
    Bytes(usize),
    /// Nothing was sent, because the peer does not read, and there is
    /// something to read from it: bytes, or the end of its side.
    Input,
    /// The connection is broken for sending. What the peer sent before is
    /// still to be read; with nothing left, the read gives the error.
    Broken,
}

/// A transport under TLS: a send that can stop for what the peer sends, and a
/// receive that does not wait.
pub trait SendSome: Transport {
    /// Sends the first part of `data`, waiting until the peer takes some.
    ///
    /// With `watch` the wait ends with [`Sent::Input`] as soon as there is
    /// something to read; a byte that is there is not consumed. The wait is
    /// bounded by `timeout`, and a shutdown ends it.
    ///
    /// # Errors
    ///
    /// Those of [`Transport::transmit_output`]; a broken connection is
    /// [`Sent::Broken`] instead.
    fn send_some(&mut self, data: &[u8], watch: bool, timeout: NextTimeout) -> Result<Sent, Error>;

    /// Notes that the layer above discards the rest of its request: the
    /// request was cut short, and the connection is not for another one.
    fn discard_output(&mut self);

    /// Takes at most `max` bytes of what has arrived into the input buffer,
    /// without a wait. `max` is at least one and the input buffer is empty.
    ///
    /// # Errors
    ///
    /// The peer ended its side, or the connection is not open for another
    /// request.
    fn receive_now(&mut self, max: usize) -> Result<Received, Error>;
}

/// What [`SendSome::receive_now`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Received {
    /// Bytes, now in the input buffer.
    Some,
    /// Nothing has arrived.
    Nothing,
}

/// The start of a status line up to the first digit of an interim status.
const INTERIM: [&[u8]; 2] = [b"HTTP/1.1 1", b"HTTP/1.0 1"];

/// Whether `input` is the start of an interim answer (1xx), after which the
/// peer still wants the body.
pub(super) fn is_interim(input: &[u8]) -> bool {
    INTERIM.iter().any(|i| input.starts_with(i))
}

/// A connected, non-blocking TCP socket as a ureq [`Transport`].
///
/// It never blocks outside [`Wait`]. After an error it is closed for good.
#[derive(Debug)]
pub struct SocketTransport<W: Wait> {
    sock: Arc<Sock>,
    buffers: LazyBuffers,
    wait: Arc<W>,
    interrupt: InterruptMode,
    cut_short: CutShort,
    closed: bool,
    /// The output is discarded: what the peer sent is to be read.
    stopped: bool,
    /// The error that ended the sends.
    broken: Option<Errno>,
    /// The peer sent something after `broken`.
    received: bool,
    /// Whether a send looks for an answer: not after an interim one, until
    /// the next read.
    watch: bool,
}

impl<W: Wait> SocketTransport<W> {
    fn close(&mut self) {
        self.closed = true;
        self.sock.shutdown();
    }

    fn send_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        let mode = self.interrupt.get();
        let deadline = deadline(exact(timeout.after));
        let mut sent = 0;
        while !self.stopped && sent < amount {
            let Some(rest) = self.buffers.output().get(sent..amount) else {
                return Err(Error::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "more output than the buffer holds",
                )));
            };
            let step = send_step(
                &self.sock.0,
                &*self.wait,
                rest,
                self.watch,
                deadline,
                timeout.reason,
                mode,
            )?;
            match step {
                SendStep::Bytes(n) => sent = sent.saturating_add(n),
                SendStep::Input => {
                    let mut start = [0_u8; INTERIM[0].len()];
                    let interim = peek(&self.sock.0, &mut start)
                        .is_ok_and(|n| start.get(..n).is_some_and(is_interim));
                    if interim {
                        self.watch = false;
                    } else {
                        self.discard_output();
                    }
                }
                SendStep::Broken(e) => {
                    self.broken.get_or_insert(e);
                    self.discard_output();
                }
            }
        }
        Ok(())
    }

    fn fill_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        let mode = self.interrupt.get();
        let deadline = deadline(exact(timeout.after));
        let buf = self.buffers.input_append_buf();
        loop {
            if mode == Interrupt::OnShutdown && self.wait.shutdown_requested() {
                return Err(interrupted());
            }
            match recv(&self.sock.0, &mut *buf, RecvFlags::DONTWAIT) {
                Ok((0, _)) => {
                    return match self.broken {
                        // The send took the error of the reset, so that the
                        // end read here is not one the peer made, or there is
                        // no answer.
                        Some(e) if e == Errno::CONNRESET || !self.received => Err(io_error(e)),
                        _ => Ok(false),
                    };
                }
                Ok((n, _)) => {
                    self.received = true;
                    self.buffers.input_appended(n);
                    return Ok(true);
                }
                Err(Errno::INTR) => {}
                Err(Errno::AGAIN) => {
                    match wait_for(&*self.wait, &self.sock.0, Interest::Read, deadline, mode)? {
                        Step::Ready => {}
                        Step::TimedOut => return Err(Error::Timeout(timeout.reason)),
                    }
                }
                Err(e) => return Err(io_error(e)),
            }
        }
    }
}

enum SendStep {
    Bytes(usize),
    Input,
    Broken(Errno),
}

/// How long a send waits for room, with an answer pending and no progress,
/// before the request is cut short for it.
const GRACE: Duration = Duration::from_secs(1);

/// One send of the start of `data`, with the waits for room before it.
///
/// With an answer pending (`watch`), a full buffer does not cut the request
/// at once: a server may answer at the headers and still read the body, so
/// the send waits for room up to [`GRACE`] in all. The call ends at the first
/// bytes sent, so that any progress starts the grace again.
fn send_step<W: Wait>(
    fd: &OwnedFd,
    wait: &W,
    data: &[u8],
    watch: bool,
    deadline: Mono,
    reason: Timeout,
    mode: Interrupt,
) -> Result<SendStep, Error> {
    let interest = if watch {
        Interest::ReadWrite
    } else {
        Interest::Write
    };
    // The end of the grace, once an answer is seen.
    let mut grace: Option<Mono> = None;
    loop {
        if mode == Interrupt::OnShutdown && wait.shutdown_requested() {
            return Err(interrupted());
        }
        match send(fd, data, SendFlags::NOSIGNAL | SendFlags::DONTWAIT) {
            Ok(0) => return Err(Error::Io(io::ErrorKind::WriteZero.into())),
            Ok(n) => return Ok(SendStep::Bytes(n)),
            Err(Errno::INTR) => {}
            Err(Errno::AGAIN) => {
                if let Some(end) = grace {
                    // Only room matters now: the answer is known.
                    match wait_for(wait, fd, Interest::Write, end.min(deadline), mode)? {
                        Step::Ready => {}
                        Step::TimedOut if Mono::now() >= deadline => {
                            return Err(Error::Timeout(reason));
                        }
                        Step::TimedOut => return Ok(SendStep::Input),
                    }
                    continue;
                }
                match wait_for(wait, fd, interest, deadline, mode)? {
                    Step::Ready => {}
                    Step::TimedOut => return Err(Error::Timeout(reason)),
                }
                // The wait does not say which of the two it found.
                if watch {
                    match peek(fd, &mut [0_u8; 1]) {
                        // The peer closed its side: nothing more to wait for.
                        Ok(0) => return Ok(SendStep::Input),
                        Ok(_) => grace = Some(Mono::now().saturating_add(GRACE)),
                        Err(Errno::AGAIN) => {}
                        Err(e @ (Errno::PIPE | Errno::CONNRESET)) => {
                            return Ok(SendStep::Broken(e));
                        }
                        Err(e) => return Err(io_error(e)),
                    }
                }
            }
            Err(e @ (Errno::PIPE | Errno::CONNRESET)) => return Ok(SendStep::Broken(e)),
            Err(e) => return Err(io_error(e)),
        }
    }
}

/// What can be read now, without taking it: the bytes copied to `buf`, 0 at
/// the end of the peer's side.
fn peek(fd: &OwnedFd, buf: &mut [u8]) -> Result<usize, Errno> {
    loop {
        match recv(fd, &mut *buf, RecvFlags::PEEK | RecvFlags::DONTWAIT) {
            Ok((n, _)) => return Ok(n),
            Err(Errno::INTR) => {}
            Err(e) => return Err(e),
        }
    }
}

/// The time of `d`, or none when it never ends.
fn exact(d: UDuration) -> Option<Duration> {
    match d {
        UDuration::Exact(d) => Some(d),
        UDuration::NotHappening => None,
    }
}

impl<W: Wait> AsFd for SocketTransport<W> {
    /// The socket, to read its options. Reading from or writing to it
    /// directly bypasses the waits of the transport.
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.sock.0.as_fd()
    }
}

impl<W: Wait> Transport for SocketTransport<W> {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        let timeout = timeout.for_write();
        if timeout.after.is_zero() {
            self.close();
            return Err(Error::Timeout(timeout.reason));
        }
        let result = self.send_output(amount, timeout);
        if result.is_err() {
            self.close();
        }
        result
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        let timeout = timeout.for_read();
        // The sends of the request are over.
        self.watch = true;
        if timeout.after.is_zero() {
            self.close();
            return Err(Error::Timeout(timeout.reason));
        }
        let result = self.fill_input(timeout);
        if result.is_err() {
            self.close();
        }
        result
    }

    /// Open when no request was cut short on it, and the peer has not closed
    /// it and sent nothing: a byte
    /// waiting on an idle connection is data that nobody asked for, so the
    /// connection is not reused. The probe peeks without blocking and
    /// consumes nothing.
    fn is_open(&mut self) -> bool {
        if self.closed || self.stopped || self.broken.is_some() {
            return false;
        }
        // Data, end of input or an error.
        let open = matches!(peek(&self.sock.0, &mut [0_u8; 1]), Err(Errno::AGAIN));
        if !open {
            self.close();
        }
        open
    }
}

impl<W: Wait> SendSome for SocketTransport<W> {
    fn send_some(&mut self, data: &[u8], watch: bool, timeout: NextTimeout) -> Result<Sent, Error> {
        let timeout = timeout.for_write();
        if timeout.after.is_zero() {
            self.close();
            return Err(Error::Timeout(timeout.reason));
        }
        let step = send_step(
            &self.sock.0,
            &*self.wait,
            data,
            watch,
            deadline(exact(timeout.after)),
            timeout.reason,
            self.interrupt.get(),
        );
        match step {
            Ok(SendStep::Bytes(n)) => Ok(Sent::Bytes(n)),
            Ok(SendStep::Input) => Ok(Sent::Input),
            Ok(SendStep::Broken(e)) => {
                self.broken.get_or_insert(e);
                Ok(Sent::Broken)
            }
            Err(e) => {
                self.close();
                Err(e)
            }
        }
    }

    fn discard_output(&mut self) {
        self.stopped = true;
        self.cut_short.set();
    }

    fn receive_now(&mut self, max: usize) -> Result<Received, Error> {
        if self.closed || self.stopped || self.broken.is_some() {
            return Err(Error::Io(io::ErrorKind::NotConnected.into()));
        }
        let buf = self.buffers.input_append_buf();
        let n = buf.len().min(max);
        let buf = buf.get_mut(..n).unwrap_or_default();
        let received = loop {
            match recv(&self.sock.0, &mut *buf, RecvFlags::DONTWAIT) {
                Err(Errno::INTR) => {}
                r => break r,
            }
        };
        match received {
            Ok((n, _)) if n > 0 => {
                self.received = true;
                self.buffers.input_appended(n);
                Ok(Received::Some)
            }
            Err(Errno::AGAIN) => Ok(Received::Nothing),
            other => {
                self.close();
                Err(match other {
                    Err(e) => io_error(e),
                    Ok(_) => Error::Io(not_an_end(io::ErrorKind::UnexpectedEof.into())),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(d: Duration) -> u128 {
        d.as_millis()
    }

    #[test]
    fn four_addresses_share_ten_seconds_as_ureq_documents() {
        let total = Duration::from_secs(10);
        let total_weight = 2.0 * (1.0 - 0.5_f64.powi(4));
        let shares: Vec<u128> = [1.0, 0.5, 0.25, 0.125]
            .iter()
            .map(|w| ms(share(total, *w, total_weight)))
            .collect();
        assert_eq!(shares, [5333, 2666, 1333, 666]);
    }

    #[test]
    fn one_address_gets_the_whole_time() {
        let total = Duration::from_secs(7);
        assert_eq!(share(total, 1.0, 2.0 * (1.0 - 0.5)), total);
    }

    #[test]
    fn a_share_is_not_below_10_ms() {
        let total = Duration::from_millis(20);
        let total_weight = 2.0 * (1.0 - 0.5_f64.powi(8));
        assert_eq!(share(total, 1.0 / 128.0, total_weight), MIN_PER_ADDRESS);
    }

    fn os(e: Errno) -> io::Error {
        io::Error::from(e)
    }

    #[test]
    fn errors_of_one_address_move_on_to_the_next() {
        for e in [
            Errno::CONNREFUSED,
            Errno::HOSTUNREACH,
            Errno::NETUNREACH,
            Errno::NETDOWN,
            Errno::ADDRNOTAVAIL,
            Errno::AFNOSUPPORT,
            Errno::PROTONOSUPPORT,
            Errno::ACCESS,
            Errno::PERM,
            Errno::TIMEDOUT,
            Errno::CONNRESET,
            Errno::CONNABORTED,
            Errno::HOSTDOWN,
            Errno::ADDRINUSE,
        ] {
            assert!(is_addr_specific(&os(e)), "{e}");
            // As `io_error` gives them to a caller.
            assert!(is_addr_specific(&not_an_end(os(e))), "wrapped {e}");
        }
    }

    #[test]
    fn other_errors_do_not_move_on() {
        for e in [Errno::MFILE, Errno::NOMEM, Errno::INVAL, Errno::NOBUFS] {
            assert!(!is_addr_specific(&os(e)), "{e}");
        }
        assert!(!is_addr_specific(&io::Error::other("no number")));
    }

    #[test]
    fn a_reset_and_an_end_are_not_an_end_for_ureq() {
        for kind in [
            io::ErrorKind::UnexpectedEof,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::ConnectionAborted,
        ] {
            let e = not_an_end(io::Error::from(kind));
            assert_eq!(e.kind(), io::ErrorKind::Other);
            let source = e.get_ref().and_then(|s| s.downcast_ref::<io::Error>());
            assert_eq!(source.map(io::Error::kind), Some(kind));
        }
        let e = not_an_end(io::Error::from(io::ErrorKind::BrokenPipe));
        assert_eq!(e.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn an_interim_answer_is_one_with_a_status_of_1xx() {
        for t in ["HTTP/1.1 100 Continue", "HTTP/1.1 103 x", "HTTP/1.0 100"] {
            assert!(is_interim(t.as_bytes()), "{t}");
        }
        for t in ["HTTP/1.1 200 OK", "HTTP/1.1 413", "", "HTTP/1.1 ", "x"] {
            assert!(!is_interim(t.as_bytes()), "{t}");
        }
    }

    #[test]
    fn a_lookup_interrupted_by_a_shutdown_is_a_shutdown() {
        let e = Error::Other(Box::new(LookupError::Shutdown));
        assert!(is_interrupted(&e));
        let e = Error::Other(Box::new(LookupError::Timeout));
        assert!(!is_interrupted(&e));
    }

    #[test]
    fn the_mode_cell_is_shared_by_its_clones() {
        let a = InterruptMode::default();
        let b = a.clone();
        assert_eq!(b.get(), Interrupt::OnShutdown);
        a.set(Interrupt::Ignore);
        assert_eq!(b.get(), Interrupt::Ignore);
        b.set(Interrupt::OnShutdown);
        assert_eq!(a.get(), Interrupt::OnShutdown);
    }
}
