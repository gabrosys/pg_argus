//! The number points of the requests a test receiver got, flattened.
#![allow(
    dead_code,
    clippy::unwrap_used,
    reason = "each test binary uses some of these helpers, and a test reports a failure by panicking"
)]

use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as Number;

use crate::receiver::Received;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Gauge,
    /// Monotonic and cumulative, as design 6.3 asks of a counter.
    Counter,
    Other,
}

#[derive(Debug, Clone)]
pub struct Point {
    pub name: String,
    pub kind: Kind,
    pub attributes: Vec<(String, String)>,
    pub start: u64,
    pub time: u64,
    pub value: f64,
    /// Nanoseconds since the epoch at which the request arrived.
    pub arrived: u64,
    /// The number of the request, from 1, in the order of arrival.
    pub request: u64,
}

pub fn nanos(at: SystemTime) -> u64 {
    u64::try_from(at.duration_since(UNIX_EPOCH).unwrap().as_nanos()).unwrap()
}

pub fn points(received: &[Received]) -> Vec<Point> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as Any;
    let mut out = Vec::new();
    for request in received {
        let metrics = request
            .request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics);
        for metric in metrics {
            let (kind, data) = match &metric.data {
                Some(Data::Gauge(g)) => (Kind::Gauge, g.data_points.as_slice()),
                // 2 is AGGREGATION_TEMPORALITY_CUMULATIVE.
                Some(Data::Sum(s)) if s.is_monotonic && s.aggregation_temporality == 2 => {
                    (Kind::Counter, s.data_points.as_slice())
                }
                Some(Data::Sum(s)) => (Kind::Other, s.data_points.as_slice()),
                _ => (Kind::Other, &[][..]),
            };
            for p in data {
                let attributes = p
                    .attributes
                    .iter()
                    .map(|kv| {
                        let value = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                            Some(Any::StringValue(s)) => s.clone(),
                            other => format!("{other:?}"),
                        };
                        (kv.key.clone(), value)
                    })
                    .collect();
                let value = match p.value {
                    Some(Number::AsDouble(d)) => d,
                    #[allow(clippy::cast_precision_loss, reason = "a comparison of values")]
                    Some(Number::AsInt(i)) => i as f64,
                    None => f64::NAN,
                };
                out.push(Point {
                    name: metric.name.clone(),
                    kind,
                    attributes,
                    start: p.start_time_unix_nano,
                    time: p.time_unix_nano,
                    value,
                    arrived: nanos(request.wall),
                    request: request.number,
                });
            }
        }
    }
    out
}
