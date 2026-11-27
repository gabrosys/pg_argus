//! An OTLP/HTTP receiver for the tests: it decodes the
//! `ExportMetricsServiceRequest` bodies, gzip or not, records them, and
//! answers each request as the test tells it.
#![allow(dead_code, reason = "each test file uses a part of it")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use prost::Message;

/// How to answer one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// This status and an empty body.
    Status(u16),
    /// 200 with a `partial_success` that rejects this many points.
    Partial(i64),
    /// No answer; the connection stays open until the client closes it.
    Hang,
    /// This status after a wait.
    Delay(Duration, u16),
}

/// A request that arrived.
#[derive(Debug, Clone)]
pub struct Received {
    /// From 1, in the order of arrival.
    pub number: u64,
    pub at: Instant,
    /// The wall clock at arrival, for the times of the data points.
    pub wall: SystemTime,
    pub gzip: bool,
    pub request: ExportMetricsServiceRequest,
}

impl Received {
    /// The data points of the request.
    pub fn points(&self) -> usize {
        use opentelemetry_proto::tonic::metrics::v1::metric::Data;
        self.request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .map(|m| match &m.data {
                Some(Data::Gauge(g)) => g.data_points.len(),
                Some(Data::Sum(s)) => s.data_points.len(),
                Some(Data::Histogram(h)) => h.data_points.len(),
                _ => 0,
            })
            .sum()
    }

    /// The number points of the metrics named `name`: their string attributes
    /// and value.
    pub fn numbers(&self, name: &str) -> Vec<(Vec<(String, String)>, f64)> {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;
        use opentelemetry_proto::tonic::metrics::v1::metric::Data;
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as Number;
        self.request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .filter(|m| m.name == name)
            .flat_map(|m| match &m.data {
                Some(Data::Gauge(g)) => g.data_points.as_slice(),
                Some(Data::Sum(s)) => s.data_points.as_slice(),
                _ => &[],
            })
            .map(|p| {
                let attributes = p
                    .attributes
                    .iter()
                    .filter_map(|kv| match kv.value.as_ref()?.value.as_ref()? {
                        Value::StringValue(s) => Some((kv.key.clone(), s.clone())),
                        _ => None,
                    })
                    .collect();
                let value = match p.value {
                    Some(Number::AsDouble(v)) => v,
                    Some(Number::AsInt(v)) => v as f64,
                    None => f64::NAN,
                };
                (attributes, value)
            })
            .collect()
    }

    /// The value of attribute `key` of every number point, in order.
    pub fn attribute(&self, key: &str) -> Vec<String> {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;
        use opentelemetry_proto::tonic::metrics::v1::metric::Data;
        self.request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .flat_map(|m| match &m.data {
                Some(Data::Gauge(g)) => g.data_points.as_slice(),
                Some(Data::Sum(s)) => s.data_points.as_slice(),
                _ => &[],
            })
            .filter_map(|p| {
                let kv = p.attributes.iter().find(|kv| kv.key == key)?;
                match kv.value.as_ref()?.value.as_ref()? {
                    Value::StringValue(s) => Some(s.clone()),
                    _ => None,
                }
            })
            .collect()
    }
}

type Answer = dyn Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync;

struct Shared {
    answer: Box<Answer>,
    received: Mutex<Vec<Received>>,
    count: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
}

pub struct Receiver {
    ip: IpAddr,
    port: u16,
    shared: Arc<Shared>,
}

impl Receiver {
    /// Listens on a free port of 127.0.0.1; `answer` gets the number of the
    /// request, from 1, and the request.
    pub fn start(
        answer: impl Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync + 'static,
    ) -> Receiver {
        Receiver::start_on(IpAddr::V4(Ipv4Addr::LOCALHOST), answer)
    }

    /// As `start`, on a free port of `ip`: an address that pods reach.
    pub fn start_on(
        ip: IpAddr,
        answer: impl Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync + 'static,
    ) -> Receiver {
        let listener = TcpListener::bind((ip, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Shared {
            answer: Box::new(answer),
            received: Mutex::new(Vec::new()),
            count: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
        });
        let accepting = Arc::clone(&shared);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let shared = Arc::clone(&accepting);
                thread::spawn(move || serve(stream, &shared));
            }
        });
        Receiver { ip, port, shared }
    }

    pub fn url(&self) -> String {
        format!(
            "http://{}/v1/metrics",
            std::net::SocketAddr::new(self.ip, self.port)
        )
    }

    pub fn received(&self) -> Vec<Received> {
        self.shared.received.lock().unwrap().clone()
    }

    pub fn count(&self) -> u64 {
        self.shared.count.load(SeqCst)
    }

    /// The most requests that were waiting for an answer at the same time.
    pub fn max_in_flight(&self) -> u64 {
        self.shared.max_in_flight.load(SeqCst)
    }
}

/// The body and whether it was gzip; `None` at the end of the connection.
fn read_request(reader: &mut BufReader<TcpStream>) -> Option<(Vec<u8>, bool)> {
    let mut length = None;
    let mut gzip = false;
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let header = line.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':')?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.parse::<usize>().ok();
        } else if name.eq_ignore_ascii_case("content-encoding") {
            gzip = value.eq_ignore_ascii_case("gzip");
        }
    }
    let mut body = vec![0_u8; length.expect("the request has a Content-Length")];
    reader.read_exact(&mut body).ok()?;
    Some((body, gzip))
}

fn serve(stream: TcpStream, shared: &Shared) {
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    while let Some((body, gzip)) = read_request(&mut reader) {
        let wall = SystemTime::now();
        let in_flight = shared.in_flight.fetch_add(1, SeqCst) + 1;
        shared.max_in_flight.fetch_max(in_flight, SeqCst);
        let number = shared.count.fetch_add(1, SeqCst) + 1;
        let raw = if gzip {
            let mut out = Vec::new();
            GzDecoder::new(body.as_slice())
                .read_to_end(&mut out)
                .unwrap();
            out
        } else {
            body
        };
        let request = ExportMetricsServiceRequest::decode(raw.as_slice()).unwrap();
        let reply = (shared.answer)(number, &request);
        shared.received.lock().unwrap().push(Received {
            number,
            at: Instant::now(),
            wall,
            gzip,
            request,
        });
        let (status, body) = match reply {
            Reply::Status(status) => (status, Vec::new()),
            Reply::Delay(wait, status) => {
                thread::sleep(wait);
                (status, Vec::new())
            }
            Reply::Partial(rejected) => (
                200,
                ExportMetricsServiceResponse {
                    partial_success: Some(ExportMetricsPartialSuccess {
                        rejected_data_points: rejected,
                        error_message: "rejected by the test".to_owned(),
                    }),
                }
                .encode_to_vec(),
            ),
            Reply::Hang => {
                // In flight until the client gives up and closes.
                let mut sink = [0_u8; 1024];
                while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
                shared.in_flight.fetch_sub(1, SeqCst);
                return;
            }
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        shared.in_flight.fetch_sub(1, SeqCst);
        if writer.write_all(head.as_bytes()).is_err() || writer.write_all(&body).is_err() {
            return;
        }
    }
}
