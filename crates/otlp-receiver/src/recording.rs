//! An observer that keeps every request, for the integration tests that
//! assert on what was exported. The stress harness does not use it.

use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as Number;

use crate::{Arrival, Receiver, Reply, lock};

/// A request that arrived.
#[derive(Debug, Clone)]
pub struct Received {
    /// From 1, in the order of arrival.
    pub number: u64,
    /// When it was recorded, after the answer was chosen.
    pub at: Instant,
    /// The wall clock at arrival, for the times of the data points.
    pub wall: SystemTime,
    /// Whether the body was gzip.
    pub gzip: bool,
    /// The decoded request.
    pub request: ExportMetricsServiceRequest,
}

impl Received {
    /// The data points of the request.
    pub fn points(&self) -> usize {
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
            .fold(0, usize::saturating_add)
    }

    /// The number points of the metrics named `name`: their string attributes
    /// and value.
    pub fn numbers(&self, name: &str) -> Vec<(Vec<(String, String)>, f64)> {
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

#[derive(Debug, Default)]
struct Recorded {
    received: Vec<Received>,
    /// The uncompressed size of each body, in the order of `received`.
    sizes: Vec<usize>,
}

/// An observer that keeps a copy of every request.
#[derive(Debug, Default)]
pub struct Recorder {
    recorded: Mutex<Recorded>,
}

impl Recorder {
    /// Keeps `arrival`.
    pub fn record(&self, arrival: &Arrival<'_>) {
        let mut recorded = lock(&self.recorded);
        recorded.sizes.push(arrival.size);
        recorded.received.push(Received {
            number: arrival.number,
            at: Instant::now(),
            wall: arrival.wall,
            gzip: arrival.gzip,
            request: arrival.request.clone(),
        });
    }

    /// The requests kept, in the order of arrival.
    pub fn received(&self) -> Vec<Received> {
        lock(&self.recorded).received.clone()
    }

    /// The uncompressed size of the body of each request in `received`.
    pub fn sizes(&self) -> Vec<usize> {
        lock(&self.recorded).sizes.clone()
    }

    /// The requests kept: one that counts is also in `received`.
    pub fn count(&self) -> u64 {
        u64::try_from(lock(&self.recorded).received.len()).unwrap_or(u64::MAX)
    }
}

/// A receiver with a `Recorder`: the receiver of the integration tests.
#[derive(Debug)]
pub struct Recording {
    receiver: Receiver,
    recorder: Arc<Recorder>,
}

impl Recording {
    /// Listens on a free port of 127.0.0.1; `answer` gets the number of the
    /// request, from 1, and the request.
    pub fn start(
        answer: impl Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync + 'static,
    ) -> io::Result<Recording> {
        Recording::start_on(IpAddr::V4(Ipv4Addr::LOCALHOST), answer)
    }

    /// As `start`, on a free port of `ip`: an address that pods reach.
    pub fn start_on(
        ip: IpAddr,
        answer: impl Fn(u64, &ExportMetricsServiceRequest) -> Reply + Send + Sync + 'static,
    ) -> io::Result<Recording> {
        let recorder = Arc::new(Recorder::default());
        let observer = Arc::clone(&recorder);
        let receiver = Receiver::start_on(ip, answer, move |arrival| observer.record(arrival))?;
        Ok(Recording { receiver, recorder })
    }

    /// The receiver, for its per-series state and checks.
    pub fn receiver(&self) -> &Receiver {
        &self.receiver
    }

    /// The metrics URL.
    pub fn url(&self) -> String {
        self.receiver.url()
    }

    /// The URL without a path, for `pg_argus.otlp_endpoint`.
    pub fn base_url(&self) -> String {
        self.receiver.base_url()
    }

    /// The metric requests that arrived and decoded, in order.
    pub fn received(&self) -> Vec<Received> {
        self.recorder.received()
    }

    /// The uncompressed size of the body of each request in `received`.
    pub fn sizes(&self) -> Vec<usize> {
        self.recorder.sizes()
    }

    /// See `Receiver::others`.
    pub fn others(&self) -> Vec<(String, String)> {
        self.receiver.others()
    }

    /// The metric requests that arrived and decoded: one that counts is also
    /// in `received`, while `Receiver::count` can be ahead of it.
    pub fn count(&self) -> u64 {
        self.recorder.count()
    }

    /// See `Receiver::hung`.
    pub fn hung(&self) -> Vec<Duration> {
        self.receiver.hung()
    }

    /// See `Receiver::max_in_flight`.
    pub fn max_in_flight(&self) -> u64 {
        self.receiver.max_in_flight()
    }
}
