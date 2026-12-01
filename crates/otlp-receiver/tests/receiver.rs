//! The receiver over HTTP: its state and its replies (design sections 13.3
//! and 13.5).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

mod common;

use std::io::{ErrorKind, Read as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use common::{Client, gauge, request};
use opentelemetry_proto::tonic::metrics::v1::Metric;
use otlp_receiver::{Receiver, Recording, Reply};
use prost::Message as _;

const S: u64 = 1_000_000_000;

fn address(receiver: &Receiver) -> SocketAddr {
    receiver
        .base_url()
        .trim_start_matches("http://")
        .parse()
        .unwrap()
}

fn localhost() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

#[test]
fn keeps_no_request() {
    let receiver = Receiver::start_on(localhost(), |_, _| Reply::Status(200), |_| {}).unwrap();
    let mut client = Client::connect(address(&receiver)).unwrap();
    let names: Vec<String> = (0..1_000).map(|i| format!("s{i}")).collect();
    for n in 1..=1_000_u64 {
        let metrics: Vec<Metric> = names
            .iter()
            .map(|s| gauge("argus_value", &[("series", s)], n * S, 1.0))
            .collect();
        let body = request(metrics).encode_to_vec();
        assert_eq!(client.post(&body).unwrap().status, 200);
    }
    let stats = receiver.stats();
    assert_eq!(stats.requests, 1_000);
    assert_eq!(stats.points, 1_000_000);
    assert_eq!(stats.exports, 1_000);
    assert_eq!(stats.series, 1_000);
    assert_eq!(stats.gaps, 0);
    assert_eq!(stats.schema_errors, 0);
}

/// A receiver that answers each request with the reply set last.
fn scripted() -> (Receiver, Arc<Mutex<Reply>>) {
    let next = Arc::new(Mutex::new(Reply::Status(200)));
    let reply = Arc::clone(&next);
    let receiver =
        Receiver::start_on(localhost(), move |_, _| *reply.lock().unwrap(), |_| {}).unwrap();
    (receiver, next)
}

fn small() -> Vec<u8> {
    request(vec![gauge("g", &[], S, 1.0)]).encode_to_vec()
}

#[test]
fn replies() {
    let (receiver, next) = scripted();
    let to = address(&receiver);

    // Status, as asked.
    for status in [429, 503] {
        *next.lock().unwrap() = Reply::Status(status);
        let mut client = Client::connect(to).unwrap();
        assert_eq!(client.post(&small()).unwrap().status, status);
    }

    // Delay: the status after the wait.
    *next.lock().unwrap() = Reply::Delay(Duration::from_millis(200), 503);
    let mut client = Client::connect(to).unwrap();
    let started = Instant::now();
    assert_eq!(client.post(&small()).unwrap().status, 503);
    assert!(started.elapsed() >= Duration::from_millis(200));

    // Hang: no byte until the client closes.
    *next.lock().unwrap() = Reply::Hang;
    let mut client = Client::connect(to).unwrap();
    client.send(&small()).unwrap();
    let mut stream = client.stream().try_clone().unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut byte = [0_u8; 1];
    let error = stream.read(&mut byte).unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "{error}"
    );
    assert!(receiver.hung().is_empty());
    drop(stream);
    drop(client);
    let deadline = Instant::now() + Duration::from_secs(5);
    while receiver.hung().is_empty() && Instant::now() < deadline {
        sleep(Duration::from_millis(10));
    }
    assert_eq!(receiver.hung().len(), 1);

    // Reset: the client sees ECONNRESET.
    *next.lock().unwrap() = Reply::Reset;
    let mut client = Client::connect(to).unwrap();
    let error = client.post(&small()).err().expect("an error");
    assert_eq!(error.kind(), ErrorKind::ConnectionReset, "{error}");

    // Refuse: connections are refused, then accepted again on the same port.
    *next.lock().unwrap() = Reply::Refuse(Duration::from_secs(2));
    let mut client = Client::connect(to).unwrap();
    assert!(client.post(&small()).is_err());
    *next.lock().unwrap() = Reply::Status(200);
    let deadline = Instant::now() + Duration::from_secs(1);
    // A connection still in the handshake when the listener closes is reset,
    // not refused: wait for a refusal.
    let refused = loop {
        let early = Instant::now() < deadline;
        match TcpStream::connect(to) {
            Err(e) if e.kind() == ErrorKind::ConnectionReset && early => {
                sleep(Duration::from_millis(10));
            }
            Err(e) => break e,
            Ok(_) if early => sleep(Duration::from_millis(10)),
            Ok(_) => panic!("connections still accepted"),
        }
    };
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused, "{refused}");
    sleep(Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut client = loop {
        match Client::connect(to) {
            Ok(client) => break client,
            Err(e) if Instant::now() < deadline => {
                assert_eq!(e.kind(), ErrorKind::ConnectionRefused, "{e}");
                sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("not listening again: {e}"),
        }
    };
    assert_eq!(client.post(&small()).unwrap().status, 200);

    // RateLimit(1 Mbit/s): 1 MiB takes at least 8 s.
    *next.lock().unwrap() = Reply::RateLimit(125_000);
    let mut client = Client::connect(to).unwrap();
    assert_eq!(client.post(&small()).unwrap().status, 200);
    *next.lock().unwrap() = Reply::Status(200);
    let big = "x".repeat(1 << 20);
    let body = request(vec![gauge("g", &[("big", &big)], 2 * S, 1.0)]).encode_to_vec();
    assert!(body.len() >= 1 << 20);
    let started = Instant::now();
    assert_eq!(client.post(&body).unwrap().status, 200);
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(8), "{took:?}");
}

/// A request counts once it is also in `received`: a test that waits on
/// `count` then reads it.
#[test]
fn a_recording_counts_what_it_holds() {
    let answering = Arc::new(Barrier::new(2));
    let held = Arc::clone(&answering);
    let recording = Recording::start(move |_, _| {
        held.wait();
        held.wait();
        Reply::Status(200)
    })
    .unwrap();
    let to: SocketAddr = recording
        .base_url()
        .trim_start_matches("http://")
        .parse()
        .unwrap();
    let client = thread::spawn(move || Client::connect(to).unwrap().post(&small()).unwrap());
    // The request is numbered and being answered, not yet recorded.
    answering.wait();
    assert_eq!(recording.receiver().count(), 1);
    assert_eq!(recording.count(), 0);
    assert!(recording.received().is_empty());
    answering.wait();
    assert_eq!(client.join().unwrap().status, 200);
    assert_eq!(recording.count(), 1);
    assert_eq!(recording.received().len(), 1);
}
