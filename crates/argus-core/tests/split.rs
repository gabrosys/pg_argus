//! The splitter of refused bodies works on the wire format (design section
//! 9.3). Here it is compared with one that decodes the body, which is kept for
//! this: on requests of every kind, and on bytes that are damaged, the outcome
//! is the same, and the halves hold the same.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use argus_core::otlp::split::{Halves, halve_logs, halve_metrics};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, EntityRef, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, exemplar::Value as ExemplarValue, exponential_histogram_data_point::Buckets,
    metric::Data, number_data_point::Value as NumberValue, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

/// The splitter that decodes the body and encodes both halves.
mod reference {
    use super::*;

    /// Halves an encoded `ExportMetricsServiceRequest` by data points.
    pub fn metrics(body: &[u8]) -> Halves {
        let Ok(request) = ExportMetricsServiceRequest::decode(body) else {
            return Halves::Undecodable;
        };
        let total: usize = request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .map(points)
            .fold(0, usize::saturating_add);
        if total < 2 {
            return Halves::Single;
        }
        let mut quota = total / 2;
        let (mut first, mut second) = (Vec::new(), Vec::new());
        for resource in request.resource_metrics {
            let (mut a_scopes, mut b_scopes) = (Vec::new(), Vec::new());
            for scope in resource.scope_metrics {
                let (mut a_metrics, mut b_metrics) = (Vec::new(), Vec::new());
                for metric in scope.metrics {
                    let (a, b) = split_metric(metric, &mut quota);
                    a_metrics.extend(a);
                    b_metrics.extend(b);
                }
                let parts = (scope.scope, scope.schema_url);
                a_scopes.extend(keep(a_metrics, |metrics| ScopeMetrics {
                    scope: parts.0.clone(),
                    metrics,
                    schema_url: parts.1.clone(),
                }));
                b_scopes.extend(keep(b_metrics, |metrics| ScopeMetrics {
                    scope: parts.0.clone(),
                    metrics,
                    schema_url: parts.1.clone(),
                }));
            }
            let parts = (resource.resource, resource.schema_url);
            first.extend(keep(a_scopes, |scope_metrics| ResourceMetrics {
                resource: parts.0.clone(),
                scope_metrics,
                schema_url: parts.1.clone(),
            }));
            second.extend(keep(b_scopes, |scope_metrics| ResourceMetrics {
                resource: parts.0.clone(),
                scope_metrics,
                schema_url: parts.1.clone(),
            }));
        }
        // One at a time: what was decoded of the first is freed before the second.
        let first = ExportMetricsServiceRequest {
            resource_metrics: first,
        }
        .encode_to_vec();
        let second = ExportMetricsServiceRequest {
            resource_metrics: second,
        }
        .encode_to_vec();
        Halves::Two(first, second)
    }

    /// Halves an encoded `ExportLogsServiceRequest` by log records.
    pub fn logs(body: &[u8]) -> Halves {
        let Ok(request) = ExportLogsServiceRequest::decode(body) else {
            return Halves::Undecodable;
        };
        let total: usize = request
            .resource_logs
            .iter()
            .flat_map(|r| &r.scope_logs)
            .map(|s| s.log_records.len())
            .fold(0, usize::saturating_add);
        if total < 2 {
            return Halves::Single;
        }
        let mut quota = total / 2;
        let (mut first, mut second) = (Vec::new(), Vec::new());
        for resource in request.resource_logs {
            let (mut a_scopes, mut b_scopes) = (Vec::new(), Vec::new());
            for scope in resource.scope_logs {
                let (a, b) = cut(scope.log_records, &mut quota);
                let parts = (scope.scope, scope.schema_url);
                a_scopes.extend(keep(a, |log_records| ScopeLogs {
                    scope: parts.0.clone(),
                    log_records,
                    schema_url: parts.1.clone(),
                }));
                b_scopes.extend(keep(b, |log_records| ScopeLogs {
                    scope: parts.0.clone(),
                    log_records,
                    schema_url: parts.1.clone(),
                }));
            }
            let parts = (resource.resource, resource.schema_url);
            first.extend(keep(a_scopes, |scope_logs| ResourceLogs {
                resource: parts.0.clone(),
                scope_logs,
                schema_url: parts.1.clone(),
            }));
            second.extend(keep(b_scopes, |scope_logs| ResourceLogs {
                resource: parts.0.clone(),
                scope_logs,
                schema_url: parts.1.clone(),
            }));
        }
        // One at a time: what was decoded of the first is freed before the second.
        let first = ExportLogsServiceRequest {
            resource_logs: first,
        }
        .encode_to_vec();
        let second = ExportLogsServiceRequest {
            resource_logs: second,
        }
        .encode_to_vec();
        Halves::Two(first, second)
    }

    /// `make(items)`, unless there are no items.
    fn keep<T, U>(items: Vec<T>, make: impl FnOnce(Vec<T>) -> U) -> Option<U> {
        (!items.is_empty()).then(|| make(items))
    }

    /// The first `quota` items, and the rest. `quota` goes down by what was
    /// taken.
    fn cut<T>(mut items: Vec<T>, quota: &mut usize) -> (Vec<T>, Vec<T>) {
        let n = (*quota).min(items.len());
        let rest = items.split_off(n);
        *quota = quota.saturating_sub(n);
        (items, rest)
    }

    fn points(metric: &Metric) -> usize {
        match &metric.data {
            Some(Data::Gauge(d)) => d.data_points.len(),
            Some(Data::Sum(d)) => d.data_points.len(),
            Some(Data::Histogram(d)) => d.data_points.len(),
            Some(Data::ExponentialHistogram(d)) => d.data_points.len(),
            Some(Data::Summary(d)) => d.data_points.len(),
            None => 0,
        }
    }

    /// The metric cut in two at the quota: each part keeps the name,
    /// description, unit and metadata, and what the instrument has besides its
    /// points. A part without points is `None`.
    fn split_metric(metric: Metric, quota: &mut usize) -> (Option<Metric>, Option<Metric>) {
        let Metric {
            name,
            description,
            unit,
            metadata,
            data,
        } = metric;
        let make = |data: Data| Metric {
            name: name.clone(),
            description: description.clone(),
            unit: unit.clone(),
            metadata: metadata.clone(),
            data: Some(data),
        };
        let parts = match data {
            None => return (None, None),
            Some(Data::Gauge(d)) => {
                let (a, b) = cut(d.data_points, quota);
                (
                    keep(a, |data_points| Data::Gauge(Gauge { data_points })),
                    keep(b, |data_points| Data::Gauge(Gauge { data_points })),
                )
            }
            Some(Data::Sum(d)) => {
                let (a, b) = cut(d.data_points, quota);
                let sum = |data_points| {
                    Data::Sum(Sum {
                        data_points,
                        aggregation_temporality: d.aggregation_temporality,
                        is_monotonic: d.is_monotonic,
                    })
                };
                (keep(a, sum), keep(b, sum))
            }
            Some(Data::Histogram(d)) => {
                let (a, b) = cut(d.data_points, quota);
                let histogram = |data_points| {
                    Data::Histogram(Histogram {
                        data_points,
                        aggregation_temporality: d.aggregation_temporality,
                    })
                };
                (keep(a, histogram), keep(b, histogram))
            }
            Some(Data::ExponentialHistogram(d)) => {
                let (a, b) = cut(d.data_points, quota);
                let histogram = |data_points| {
                    Data::ExponentialHistogram(
                        opentelemetry_proto::tonic::metrics::v1::ExponentialHistogram {
                            data_points,
                            aggregation_temporality: d.aggregation_temporality,
                        },
                    )
                };
                (keep(a, histogram), keep(b, histogram))
            }
            Some(Data::Summary(d)) => {
                let (a, b) = cut(d.data_points, quota);
                (
                    keep(a, |data_points| {
                        Data::Summary(opentelemetry_proto::tonic::metrics::v1::Summary {
                            data_points,
                        })
                    }),
                    keep(b, |data_points| {
                        Data::Summary(opentelemetry_proto::tonic::metrics::v1::Summary {
                            data_points,
                        })
                    }),
                )
            }
        };
        (parts.0.map(make), parts.1.map(make))
    }
}

// --- the comparison ---------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signal {
    Metrics,
    Logs,
}

impl Signal {
    fn halve(self, body: &[u8]) -> Halves {
        match self {
            Self::Metrics => halve_metrics(body),
            Self::Logs => halve_logs(body),
        }
    }

    fn reference(self, body: &[u8]) -> Halves {
        match self {
            Self::Metrics => reference::metrics(body),
            Self::Logs => reference::logs(body),
        }
    }

    /// The body as the decoder sees it, encoded again: two bodies that a
    /// receiver cannot tell apart give the same bytes.
    fn seen(self, body: &[u8]) -> Vec<u8> {
        match self {
            Self::Metrics => ExportMetricsServiceRequest::decode(body)
                .unwrap()
                .encode_to_vec(),
            Self::Logs => ExportLogsServiceRequest::decode(body)
                .unwrap()
                .encode_to_vec(),
        }
    }

    fn decodes(self, body: &[u8]) -> bool {
        match self {
            Self::Metrics => ExportMetricsServiceRequest::decode(body).is_ok(),
            Self::Logs => ExportLogsServiceRequest::decode(body).is_ok(),
        }
    }

    /// Each point or record, encoded, in order.
    fn items(self, body: &[u8]) -> Vec<Vec<u8>> {
        fn each<T: Message>(items: &[T]) -> Vec<Vec<u8>> {
            items.iter().map(Message::encode_to_vec).collect()
        }
        match self {
            Self::Metrics => ExportMetricsServiceRequest::decode(body)
                .unwrap()
                .resource_metrics
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
                .flat_map(|m| match &m.data {
                    Some(Data::Gauge(d)) => each(&d.data_points),
                    Some(Data::Sum(d)) => each(&d.data_points),
                    Some(Data::Histogram(d)) => each(&d.data_points),
                    Some(Data::ExponentialHistogram(d)) => each(&d.data_points),
                    Some(Data::Summary(d)) => each(&d.data_points),
                    None => Vec::new(),
                })
                .collect(),
            Self::Logs => ExportLogsServiceRequest::decode(body)
                .unwrap()
                .resource_logs
                .iter()
                .flat_map(|r| &r.scope_logs)
                .flat_map(|s| each(&s.log_records))
                .collect(),
        }
    }
}

const SIGNALS: [Signal; 2] = [Signal::Metrics, Signal::Logs];

/// Compares with the reference. Returns the outcome.
fn same(signal: Signal, body: &[u8]) -> Halves {
    let got = signal.halve(body);
    let want = signal.reference(body);
    match (&got, &want) {
        (Halves::Two(a, b), Halves::Two(wa, wb)) => {
            assert_eq!(signal.seen(a), *wa, "first half of {body:02x?}");
            assert_eq!(signal.seen(b), *wb, "second half of {body:02x?}");
            let items = signal.items(body);
            let (ia, ib) = (signal.items(a), signal.items(b));
            assert_eq!(ia.len(), items.len() / 2);
            assert_eq!([ia, ib].concat(), items);
            for half in [a, b] {
                assert!(half.len() <= body.len());
                assert_eq!(half.capacity(), half.len());
            }
        }
        _ => assert_eq!(got, want, "{signal:?} {body:02x?}"),
    }
    got
}

/// Halves down to single items. Returns them, and the number of steps.
fn to_the_end(signal: Signal, body: Vec<u8>) -> (Vec<Vec<u8>>, usize) {
    let (mut out, mut steps) = (Vec::new(), 0);
    let mut stack = vec![body];
    while let Some(body) = stack.pop() {
        match same(signal, &body) {
            Halves::Two(a, b) => {
                steps += 1;
                stack.push(b);
                stack.push(a);
            }
            Halves::Single => out.extend(signal.items(&body)),
            Halves::Undecodable => panic!("undecodable"),
        }
    }
    (out, steps)
}

// --- random requests --------------------------------------------------------

/// xorshift64*: the same numbers in every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Below `n`.
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() >> 33).unwrap() % n
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn many<T>(&mut self, max: usize, mut make: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let n = self.below(max + 1);
        (0..n).map(|_| make(self)).collect()
    }

    fn text(&mut self) -> String {
        let n = if self.one_in(20) { 300 } else { 12 };
        self.many(n, |r| {
            ['a', 'Z', '0', '\u{e9}', '\u{20ac}', '\u{1f600}'][r.below(6)]
        })
        .into_iter()
        .collect()
    }

    fn bytes(&mut self) -> Vec<u8> {
        self.many(16, |r| r.next().to_le_bytes()[0])
    }

    fn double(&mut self) -> f64 {
        f64::from_bits(self.next())
    }

    fn u32(&mut self) -> u32 {
        u32::try_from(self.next() >> 32).unwrap() >> self.below(32)
    }

    fn i32(&mut self) -> i32 {
        self.u32().cast_signed()
    }

    fn value(&mut self, depth: usize) -> AnyValue {
        let deeper = if depth < 4 { 8 } else { 6 };
        AnyValue {
            value: match self.below(deeper + 1) {
                0 => None,
                1 => Some(Value::StringValue(self.text())),
                2 => Some(Value::BoolValue(self.one_in(2))),
                3 => Some(Value::IntValue(self.next().cast_signed())),
                4 => Some(Value::DoubleValue(self.double())),
                5 => Some(Value::BytesValue(self.bytes())),
                6 => Some(Value::StringValueStrindex(self.i32())),
                7 => Some(Value::ArrayValue(ArrayValue {
                    values: self.many(3, |r| r.value(depth + 1)),
                })),
                _ => Some(Value::KvlistValue(KeyValueList {
                    values: self.many(3, |r| r.pair(depth + 1)),
                })),
            },
        }
    }

    fn pair(&mut self, depth: usize) -> KeyValue {
        KeyValue {
            key: self.text(),
            value: (!self.one_in(5)).then(|| self.value(depth)),
            key_strindex: if self.one_in(5) { self.i32() } else { 0 },
        }
    }

    fn pairs(&mut self) -> Vec<KeyValue> {
        self.many(3, |r| r.pair(0))
    }

    fn resource(&mut self) -> Option<Resource> {
        (!self.one_in(4)).then(|| Resource {
            attributes: self.pairs(),
            dropped_attributes_count: self.u32(),
            entity_refs: self.many(1, |r| EntityRef {
                schema_url: r.text(),
                r#type: r.text(),
                id_keys: r.many(2, Self::text),
                description_keys: r.many(2, Self::text),
            }),
        })
    }

    fn scope(&mut self) -> Option<InstrumentationScope> {
        (!self.one_in(4)).then(|| InstrumentationScope {
            name: self.text(),
            version: self.text(),
            attributes: self.pairs(),
            dropped_attributes_count: self.u32(),
        })
    }

    fn exemplars(&mut self) -> Vec<Exemplar> {
        self.many(2, |r| Exemplar {
            filtered_attributes: r.pairs(),
            time_unix_nano: r.next(),
            span_id: r.bytes(),
            trace_id: r.bytes(),
            value: match r.below(3) {
                0 => None,
                1 => Some(ExemplarValue::AsDouble(r.double())),
                _ => Some(ExemplarValue::AsInt(r.next().cast_signed())),
            },
        })
    }

    fn number(&mut self) -> NumberDataPoint {
        NumberDataPoint {
            attributes: self.pairs(),
            start_time_unix_nano: self.next(),
            time_unix_nano: self.next(),
            exemplars: self.exemplars(),
            flags: self.u32(),
            value: match self.below(3) {
                0 => None,
                1 => Some(NumberValue::AsDouble(self.double())),
                _ => Some(NumberValue::AsInt(self.next().cast_signed())),
            },
        }
    }

    fn histogram(&mut self) -> HistogramDataPoint {
        HistogramDataPoint {
            attributes: self.pairs(),
            start_time_unix_nano: self.next(),
            time_unix_nano: self.next(),
            count: self.next(),
            sum: self.one_in(2).then(|| self.double()),
            bucket_counts: self.many(20, Self::next),
            explicit_bounds: self.many(19, Self::double),
            exemplars: self.exemplars(),
            flags: self.u32(),
            min: self.one_in(2).then(|| self.double()),
            max: self.one_in(2).then(|| self.double()),
        }
    }

    fn buckets(&mut self) -> Option<Buckets> {
        self.one_in(2).then(|| Buckets {
            offset: self.i32(),
            bucket_counts: self.many(9, Self::next),
        })
    }

    fn exponential(&mut self) -> ExponentialHistogramDataPoint {
        ExponentialHistogramDataPoint {
            attributes: self.pairs(),
            start_time_unix_nano: self.next(),
            time_unix_nano: self.next(),
            count: self.next(),
            sum: self.one_in(2).then(|| self.double()),
            scale: self.i32(),
            zero_count: self.next(),
            positive: self.buckets(),
            negative: self.buckets(),
            flags: self.u32(),
            exemplars: self.exemplars(),
            min: self.one_in(2).then(|| self.double()),
            max: self.one_in(2).then(|| self.double()),
            zero_threshold: self.double(),
        }
    }

    fn summary(&mut self) -> SummaryDataPoint {
        SummaryDataPoint {
            attributes: self.pairs(),
            start_time_unix_nano: self.next(),
            time_unix_nano: self.next(),
            count: self.next(),
            sum: self.double(),
            quantile_values: self.many(3, |r| ValueAtQuantile {
                quantile: r.double(),
                value: r.double(),
            }),
            flags: self.u32(),
        }
    }

    fn metric(&mut self) -> Metric {
        Metric {
            name: self.text(),
            description: self.text(),
            unit: self.text(),
            metadata: self.pairs(),
            data: match self.below(6) {
                0 => None,
                1 => Some(Data::Gauge(Gauge {
                    data_points: self.many(4, Self::number),
                })),
                2 => Some(Data::Sum(Sum {
                    data_points: self.many(4, Self::number),
                    aggregation_temporality: self.i32(),
                    is_monotonic: self.one_in(2),
                })),
                3 => Some(Data::Histogram(Histogram {
                    data_points: self.many(4, Self::histogram),
                    aggregation_temporality: self.i32(),
                })),
                4 => Some(Data::ExponentialHistogram(ExponentialHistogram {
                    data_points: self.many(3, Self::exponential),
                    aggregation_temporality: self.i32(),
                })),
                _ => Some(Data::Summary(Summary {
                    data_points: self.many(3, Self::summary),
                })),
            },
        }
    }

    fn metrics(&mut self) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: self.many(2, |r| ResourceMetrics {
                resource: r.resource(),
                scope_metrics: r.many(2, |r| ScopeMetrics {
                    scope: r.scope(),
                    metrics: r.many(3, Self::metric),
                    schema_url: r.text(),
                }),
                schema_url: r.text(),
            }),
        }
    }

    fn logs(&mut self) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: self.many(2, |r| ResourceLogs {
                resource: r.resource(),
                scope_logs: r.many(2, |r| ScopeLogs {
                    scope: r.scope(),
                    log_records: r.many(5, |r| LogRecord {
                        time_unix_nano: r.next(),
                        observed_time_unix_nano: r.next(),
                        severity_number: r.i32(),
                        severity_text: r.text(),
                        body: (!r.one_in(4)).then(|| r.value(0)),
                        attributes: r.pairs(),
                        dropped_attributes_count: r.u32(),
                        flags: r.u32(),
                        trace_id: r.bytes(),
                        span_id: r.bytes(),
                        event_name: r.text(),
                    }),
                    schema_url: r.text(),
                }),
                schema_url: r.text(),
            }),
        }
    }

    fn body(&mut self, signal: Signal) -> Vec<u8> {
        match signal {
            Signal::Metrics => self.metrics().encode_to_vec(),
            Signal::Logs => self.logs().encode_to_vec(),
        }
    }
}

// --- the wire ---------------------------------------------------------------

fn varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while v > 0x7f {
        out.push(u8::try_from(v & 0x7f).unwrap() | 0x80);
        v >>= 7;
    }
    out.push(u8::try_from(v).unwrap());
    out
}

/// The same value in `len` bytes.
fn long_varint(v: u64, len: usize) -> Vec<u8> {
    let mut out = varint(v);
    while out.len() < len {
        *out.last_mut().unwrap() |= 0x80;
        out.push(0);
    }
    out
}

fn key(tag: u32, wire: u8) -> Vec<u8> {
    varint(u64::from(tag) << 3 | u64::from(wire))
}

fn bytes(tag: u32, content: &[u8]) -> Vec<u8> {
    [
        key(tag, 2),
        varint(u64::try_from(content.len()).unwrap()),
        content.to_vec(),
    ]
    .concat()
}

/// `content` in the fields of the path, outermost first.
fn wrap(path: &[u32], content: &[u8]) -> Vec<u8> {
    path.iter()
        .rev()
        .fold(content.to_vec(), |inner, tag| bytes(*tag, &inner))
}

/// Unknown fields of every wire type, a group in a group among them.
fn unknown(mark: &str) -> Vec<u8> {
    [
        key(1000, 0),
        varint(300),
        key(1001, 1),
        vec![1; 8],
        bytes(1002, mark.as_bytes()),
        key(1003, 3),
        bytes(1, b"\xff"),
        key(7, 3),
        key(7, 4),
        key(1003, 4),
        key(1004, 5),
        vec![2; 4],
    ]
    .concat()
}

fn holds(body: &[u8], part: &[u8]) -> usize {
    body.windows(part.len()).filter(|w| *w == part).count()
}

/// The way to each kind of message.
const PATHS: [(Signal, &[u32]); 35] = [
    (Signal::Metrics, &[]),
    (Signal::Metrics, &[1]),
    (Signal::Metrics, &[1, 1]),
    (Signal::Metrics, &[1, 1, 1]),
    (Signal::Metrics, &[1, 1, 3]),
    (Signal::Metrics, &[1, 2]),
    (Signal::Metrics, &[1, 2, 1]),
    (Signal::Metrics, &[1, 2, 1, 3]),
    (Signal::Metrics, &[1, 2, 2]),
    (Signal::Metrics, &[1, 2, 2, 12]),
    (Signal::Metrics, &[1, 2, 2, 5]),
    (Signal::Metrics, &[1, 2, 2, 7]),
    (Signal::Metrics, &[1, 2, 2, 9]),
    (Signal::Metrics, &[1, 2, 2, 10]),
    (Signal::Metrics, &[1, 2, 2, 11]),
    (Signal::Metrics, &[1, 2, 2, 5, 1]),
    (Signal::Metrics, &[1, 2, 2, 7, 1]),
    (Signal::Metrics, &[1, 2, 2, 9, 1]),
    (Signal::Metrics, &[1, 2, 2, 10, 1]),
    (Signal::Metrics, &[1, 2, 2, 11, 1]),
    (Signal::Metrics, &[1, 2, 2, 5, 1, 5]),
    (Signal::Metrics, &[1, 2, 2, 5, 1, 7]),
    (Signal::Metrics, &[1, 2, 2, 9, 1, 8]),
    (Signal::Metrics, &[1, 2, 2, 10, 1, 8]),
    (Signal::Metrics, &[1, 2, 2, 10, 1, 9]),
    (Signal::Metrics, &[1, 2, 2, 11, 1, 6]),
    (Signal::Logs, &[]),
    (Signal::Logs, &[1]),
    (Signal::Logs, &[1, 1]),
    (Signal::Logs, &[1, 2]),
    (Signal::Logs, &[1, 2, 1]),
    (Signal::Logs, &[1, 2, 2]),
    (Signal::Logs, &[1, 2, 2, 5]),
    (Signal::Logs, &[1, 2, 2, 5, 5]),
    (Signal::Logs, &[1, 2, 2, 5, 6]),
];

// --- tests ------------------------------------------------------------------

#[test]
fn random_requests_are_halved_as_by_the_decoder_and_to_the_same_bytes() {
    let mut r = Random(0x9e37_79b9_7f4a_7c15);
    let mut split = [0; 2];
    for round in 0..2000 {
        let signal = SIGNALS[round % 2];
        let body = r.body(signal);
        let got = same(signal, &body);
        // An encoder writes what the decoder would: nothing changes a byte.
        assert_eq!(got, signal.reference(&body));
        if matches!(got, Halves::Two(..)) {
            split[round % 2] += 1;
        }
    }
    assert!(split.iter().all(|n| *n > 200), "{split:?}");
}

#[test]
fn halving_to_the_end_gives_every_item_once_in_order() {
    let mut r = Random(0xd1b5_4a32_d192_ed03);
    for round in 0..200 {
        let signal = SIGNALS[round % 2];
        let body = r.body(signal);
        let items = signal.items(&body);
        let (out, steps) = to_the_end(signal, body);
        assert_eq!(steps, items.len().saturating_sub(1));
        assert_eq!(out, items);
    }
}

#[test]
fn every_length_of_prefix_is_written() {
    // The lengths around 1, 2 and 3 bytes of prefix.
    for len in [
        0, 100, 110, 120, 127, 128, 129, 16_000, 16_370, 16_390, 2_097_200,
    ] {
        for items in [2, 3] {
            let body = wrap(
                &[1],
                &wrap(
                    &[2],
                    &vec![bytes(2, &bytes(3, &vec![b'a'; len])); items].concat(),
                ),
            );
            assert!(matches!(same(Signal::Logs, &body), Halves::Two(..)));
        }
    }
}

#[test]
fn every_truncation_and_every_damaged_byte_is_told_as_by_the_decoder() {
    let mut r = Random(0xa076_1d64_78bd_642f);
    let mut outcomes = [0; 3];
    let mut note = |h: Halves| {
        outcomes[match h {
            Halves::Two(..) => 0,
            Halves::Single => 1,
            Halves::Undecodable => 2,
        }] += 1;
    };
    for round in 0..24 {
        let signal = SIGNALS[round % 2];
        let mut body = r.body(signal);
        while !(100..1500).contains(&body.len()) {
            body = r.body(signal);
        }
        for end in 0..body.len() {
            note(same(signal, &body[..end]));
        }
        for at in 0..body.len() {
            let mut damaged = body.clone();
            // The wire types, then any value.
            for bit in 0..3 {
                damaged[at] = body[at] ^ (1 << bit);
                note(same(signal, &damaged));
            }
            for value in [0, 0x7f, 0x80, 0xff, r.next().to_le_bytes()[0]] {
                damaged[at] = value;
                note(same(signal, &damaged));
            }
        }
    }
    assert!(outcomes.iter().all(|n| *n > 1000), "{outcomes:?}");
}

#[test]
fn bytes_that_are_inserted_removed_and_repeated_are_told_as_by_the_decoder() {
    let mut r = Random(0xe703_7ed1_a0b4_28db);
    let huge: Vec<Vec<u8>> = [
        u64::MAX,
        u64::MAX - 1,
        1 << 63,
        (1 << 63) - 1,
        1 << 32,
        (1 << 32) - 1,
        (1 << 31) - 1,
        1 << 24,
    ]
    .into_iter()
    .map(varint)
    .chain([
        vec![0xff; 10],
        vec![0x80; 11],
        [vec![0xff; 9], vec![2]].concat(),
        [vec![0x80; 9], vec![1]].concat(),
        [vec![0x80; 10], vec![0]].concat(),
    ])
    .collect();
    for round in 0..6000 {
        let signal = SIGNALS[round % 2];
        let mut body = r.body(signal);
        for _ in 0..=r.below(3) {
            let at = r.below(body.len() + 1);
            let end = at + r.below((body.len() - at).min(40) + 1);
            let part = match r.below(6) {
                0 => Vec::new(),
                1 => huge[r.below(huge.len())].clone(),
                2 => unknown("u"),
                3 => r.bytes(),
                4 => body[at..end].repeat(2),
                _ => long_varint(u64::from(r.u32()), 1 + r.below(12)),
            };
            body.splice(at..end, part);
        }
        let _ = same(signal, &body);
        // What is no request of one signal can be one of the other.
        let _ = same(SIGNALS[(round + 1) % 2], &body);
        // Two requests after each other are one.
        let joined = [body, r.body(signal)].concat();
        let _ = same(signal, &joined);
    }
}

#[test]
fn any_bytes_are_told_as_by_the_decoder() {
    let mut r = Random(0x8ebc_6af0_9c88_c6e3);
    for round in 0..100_000 {
        // Small values make keys and lengths that fit.
        let small = round % 2 == 0;
        let body = r.many(24, |r| {
            if small {
                u8::try_from(r.below(20)).unwrap()
            } else {
                r.next().to_le_bytes()[0]
            }
        });
        for signal in SIGNALS {
            let _ = same(signal, &body);
        }
    }
}

#[test]
fn every_field_of_every_message_takes_the_wire_types_of_the_decoder() {
    let contents: Vec<Vec<u8>> = vec![
        vec![],
        vec![0],
        vec![1],
        vec![8],
        vec![8, 1],
        vec![0xff],
        vec![0x80, 1],
        vec![0x80],
        vec![0xc3],
        vec![0xc3, 0xa9],
        vec![0; 4],
        vec![0; 8],
        vec![1; 8],
        vec![0; 9],
        vec![0xff; 8],
        vec![0xff; 16],
        vec![0xff; 10],
        [vec![0xff; 9], vec![1]].concat(),
        vec![10, 0],
        vec![10, 1, 0xff],
        vec![18, 0],
        vec![11, 12],
    ];
    let (mut taken, mut refused) = (0, 0);
    for (signal, path) in PATHS {
        // Two items, so that what is taken is halved: the second message at
        // each path after a whole one.
        let items: Vec<u8> = match signal {
            Signal::Metrics => wrap(&[1, 2, 2, 5], &[bytes(1, &[]), bytes(1, &[])].concat()),
            Signal::Logs => wrap(&[1, 2], &[bytes(2, &[]), bytes(2, &[])].concat()),
        };
        for tag in 0..=17 {
            for wire in 0..8 {
                let mut values: Vec<Vec<u8>> = contents.clone();
                if wire == 2 {
                    values = contents
                        .iter()
                        .map(|c| [varint(u64::try_from(c.len()).unwrap()), c.clone()].concat())
                        .collect();
                } else if wire == 3 {
                    values.push(key(tag, 4));
                    values.push(key(tag + 1, 4));
                    values.push([key(1, 0), vec![1], key(tag, 4)].concat());
                }
                for value in values {
                    let field = [key(tag, wire), value].concat();
                    let body = [items.clone(), wrap(path, &field)].concat();
                    match same(signal, &body) {
                        Halves::Two(..) => taken += 1,
                        Halves::Undecodable => refused += 1,
                        Halves::Single => panic!("one item"),
                    }
                }
            }
        }
    }
    assert!(taken > 5000 && refused > 50_000, "{taken} {refused}");
}

#[test]
fn nesting_is_bounded_as_by_the_decoder() {
    let two = wrap(&[1, 2], &[bytes(2, &[]), bytes(2, &[])].concat());
    let record = |inner: &[u8]| [two.clone(), wrap(&[1, 2, 2], inner)].concat();
    let mut outcomes = [0; 2];
    let mut check = |body: &[u8]| match same(Signal::Logs, body) {
        Halves::Two(..) => outcomes[0] += 1,
        Halves::Undecodable => outcomes[1] += 1,
        Halves::Single => panic!("one item"),
    };
    for depth in 85..110 {
        // An unknown group in a group and so on, at the top and in a record.
        let open = key(1000, 3).repeat(depth);
        let close = key(1000, 4).repeat(depth);
        let groups = [open.clone(), close.clone()].concat();
        check(&[two.clone(), groups.clone()].concat());
        check(&record(&groups));
        check(&record(&[open.clone(), key(5, 0), vec![1], close].concat()));
        check(&record(&open));
        // Arrays in arrays: two messages each.
        for inner in [
            vec![],
            bytes(1, b"text"),
            unknown("deep"),
            [key(1000, 0), vec![1]].concat(),
            groups.clone(),
        ] {
            let arrays = (0..depth / 2).fold(inner.clone(), |v, _| bytes(5, &bytes(1, &v)));
            check(&record(&bytes(5, &arrays)));
            // And lists: three.
            let lists = (0..depth / 3).fold(inner, |v, _| bytes(6, &bytes(1, &bytes(2, &v))));
            check(&record(&bytes(5, &lists)));
        }
        // One level more than `arrays` has.
        let odd = (0..depth / 2).fold(bytes(5, &[]), |v, _| bytes(5, &bytes(1, &v)));
        check(&record(&bytes(5, &odd)));
    }
    assert!(outcomes.iter().all(|n| *n > 50), "{outcomes:?}");
}

#[test]
fn a_body_that_nests_without_end_is_refused() {
    let groups = vec![11; 1 << 20];
    let values = (0..2000).fold(Vec::new(), |v, _| bytes(5, &bytes(1, &v)));
    let deep = wrap(&[1, 2, 2, 5], &values);
    for signal in SIGNALS {
        assert_eq!(signal.halve(&groups), Halves::Undecodable);
    }
    assert_eq!(halve_logs(&deep), Halves::Undecodable);
}

#[test]
fn unknown_fields_are_kept_at_every_level() {
    let metric = |points: &[u8], name: &str| {
        [
            bytes(1, name.as_bytes()),
            unknown("metric"),
            bytes(7, points),
        ]
        .concat()
    };
    let points = [
        unknown("sum1"),
        key(3, 0),
        vec![1],
        bytes(1, &unknown("p1")),
        bytes(1, &unknown("p2")),
        bytes(1, &unknown("p3")),
        unknown("sum2"),
        key(2, 0),
        vec![2],
    ]
    .concat();
    let scope = [
        unknown("scope"),
        bytes(2, &metric(&points, "m")),
        bytes(3, b"url"),
        bytes(1, &[bytes(1, b"lib"), unknown("lib")].concat()),
    ]
    .concat();
    let resource = [
        bytes(2, &scope),
        unknown("rm"),
        bytes(1, &unknown("resource")),
        unknown("last"),
    ]
    .concat();
    let body = [unknown("top"), bytes(1, &resource), unknown("end")].concat();
    let Halves::Two(a, b) = same(Signal::Metrics, &body) else {
        panic!("not halved");
    };
    for half in [&a, &b] {
        for mark in [
            "top", "end", "rm", "resource", "last", "scope", "lib", "metric", "sum1", "sum2",
        ] {
            assert_eq!(holds(half, &unknown(mark)), 1, "{mark}");
        }
    }
    let of = |half: &[u8]| ["p1", "p2", "p3"].map(|p| holds(half, &unknown(p)));
    assert_eq!(of(&a), [1, 0, 0]);
    assert_eq!(of(&b), [0, 1, 1]);

    let record = |mark| bytes(2, &unknown(mark));
    let scope = [
        unknown("scope"),
        record("r1"),
        record("r2"),
        unknown("after"),
    ]
    .concat();
    let body = [
        bytes(1, &[unknown("rl"), bytes(2, &scope)].concat()),
        unknown("top"),
    ]
    .concat();
    let Halves::Two(a, b) = same(Signal::Logs, &body) else {
        panic!("not halved");
    };
    for (half, with, without) in [(&a, "r1", "r2"), (&b, "r2", "r1")] {
        for mark in ["scope", "after", "rl", "top", with] {
            assert_eq!(holds(half, &unknown(mark)), 1, "{mark}");
        }
        assert_eq!(holds(half, &unknown(without)), 0);
    }

    // A resource that goes to one half, and not as a whole, for its scope
    // without records: its fields without a length go there too.
    let cut = |mark| {
        [
            unknown(mark),
            bytes(2, b""),
            bytes(2, &bytes(2, &unknown("record"))),
        ]
        .concat()
    };
    let body = [bytes(1, &cut("one")), bytes(1, &cut("two"))].concat();
    let Halves::Two(a, b) = same(Signal::Logs, &body) else {
        panic!("not halved");
    };
    for (half, with, without) in [(&a, "one", "two"), (&b, "two", "one")] {
        assert_eq!(holds(half, &unknown(with)), 1, "{with}");
        assert_eq!(holds(half, &unknown(without)), 0, "{without}");
    }
}

#[test]
fn fields_in_another_order_and_in_parts_are_as_for_the_decoder() {
    let mut r = Random(0x5899_65cc_7537_4cc3);
    let tags = [5, 7, 9, 10, 11];
    let mut split = 0;
    for _ in 0..3000 {
        // A metric with several data fields: of one kind they are merged, and
        // another kind replaces what came before.
        let kinds = 1 + r.below(3);
        let mut metric = Vec::new();
        for _ in 0..r.below(6) {
            let tag = tags[r.below(kinds)];
            let mut data = r.many(3, |r| {
                let point = [bytes(7, &r.pair(3).encode_to_vec()), unknown("p")];
                bytes(
                    1,
                    if tag == 7 || tag == 5 {
                        &point[0]
                    } else {
                        &point[1]
                    },
                )
            });
            if r.one_in(2) {
                data.push([key(2, 0), vec![1]].concat());
            }
            metric.push(bytes(tag, &data.concat()));
            if r.one_in(2) {
                metric.push(bytes(1, r.text().as_bytes()));
            }
        }
        // The scope and the resource after their items, and twice.
        let mut scope = r.many(2, |_| bytes(2, &metric.concat()));
        scope.push(bytes(1, &r.scope().unwrap_or_default().encode_to_vec()));
        scope.push(bytes(2, &metric.concat()));
        scope.push(bytes(1, &r.scope().unwrap_or_default().encode_to_vec()));
        let mut resource = r.many(2, |_| bytes(2, &scope.concat()));
        resource.push(bytes(1, &r.resource().unwrap_or_default().encode_to_vec()));
        resource.push(bytes(2, &scope.concat()));
        resource.push(bytes(1, &r.resource().unwrap_or_default().encode_to_vec()));
        let body = bytes(1, &resource.concat());
        split += usize::from(matches!(same(Signal::Metrics, &body), Halves::Two(..)));
    }
    assert!(split > 1000, "{split}");
}

#[test]
fn over_long_keys_and_lengths_are_as_for_the_decoder() {
    for len in 1..12 {
        let long = |tag: u64, content: &[u8]| {
            [
                long_varint(tag << 3 | 2, len),
                long_varint(u64::try_from(content.len()).unwrap(), len),
                content.to_vec(),
            ]
            .concat()
        };
        let point = long(1, &[]);
        let metric = long(5, &[point.clone(), point.clone(), point].concat());
        let body = long(1, &long(2, &long(2, &metric)));
        let got = same(Signal::Metrics, &body);
        assert_eq!(matches!(got, Halves::Two(..)), len <= 10, "{len}");
        assert_eq!(matches!(got, Halves::Undecodable), len > 10, "{len}");
    }
}

#[test]
fn a_message_that_is_not_cut_keeps_its_bytes() {
    let long = |tag: u64, content: &[u8]| {
        [
            long_varint(tag << 3 | 2, 4),
            long_varint(u64::try_from(content.len()).unwrap(), 5),
            content.to_vec(),
        ]
        .concat()
    };
    let metric = |name: &[u8]| long(2, &[bytes(1, name), long(5, &long(1, &[]))].concat());
    let scope = [metric(b"one"), metric(b"two"), metric(b"three")];
    let body = bytes(1, &bytes(2, &scope.concat()));
    let Halves::Two(a, b) = same(Signal::Metrics, &body) else {
        panic!("not halved");
    };
    assert_eq!(a, bytes(1, &bytes(2, &scope[0])));
    assert_eq!(b, bytes(1, &bytes(2, &scope[1..].concat())));
}

#[test]
fn data_that_is_replaced_is_left_out() {
    let points = |mark: &str| bytes(1, &unknown(mark)).repeat(2);
    let metric = [
        bytes(7, &points("old")),
        bytes(7, &points("old")),
        bytes(9, &points("new")),
    ]
    .concat();
    // With one metric the cut is in it; with two it is between them.
    for metrics in [1, 2] {
        let body = wrap(&[1, 2], &bytes(2, &metric).repeat(metrics));
        let Halves::Two(a, b) = same(Signal::Metrics, &body) else {
            panic!("not halved");
        };
        for half in [&a, &b] {
            assert_eq!(holds(half, &unknown("old")), 0);
            assert_eq!(holds(half, &unknown("new")), metrics);
        }
    }
}

// --- the table of fields ----------------------------------------------------

/// Every tag up to this one is tried. That no field has a later one follows
/// from the number of fields.
const LAST_TAG: u32 = 2047;

/// The fields that a decoder knows: it refuses a group in place of each, and
/// takes one as an unknown field.
fn known(decodes: impl Fn(&[u8]) -> bool) -> Vec<u32> {
    (1..=LAST_TAG)
        .filter(|tag| !decodes(&[key(*tag, 3), key(*tag, 4)].concat()))
        .collect()
}

/// The name of a message, the number of its fields and the tags that the
/// decoder knows. The fields are named one by one, and so are the variants of
/// a `oneof`: the compiler refuses one that the dependency has and this list
/// has not.
macro_rules! message {
    ($type:ident { $($field:ident),* } $($oneof:ident { $($variant:ident),* })?) => {{
        let $type { $($field: _),* } = $type::default();
        let names: &[&str] = &[$(stringify!($field)),*];
        #[allow(unused_mut, reason = "not every message has a oneof")]
        let mut fields = names.len();
        $(
            let _ = |v: $oneof| match v {
                $($oneof::$variant(_) => {})*
            };
            let variants: &[&str] = &[$(stringify!($variant)),*];
            // In place of the one field that holds them.
            fields += variants.len() - 1;
        )?
        (
            stringify!($type),
            fields,
            known(|body| $type::decode(body).is_ok()),
        )
    }};
}

#[test]
fn every_field_of_the_dependency_has_a_tag_that_is_tried() {
    let messages = [
        message!(ExportMetricsServiceRequest { resource_metrics }),
        message!(ResourceMetrics {
            resource,
            scope_metrics,
            schema_url
        }),
        message!(ScopeMetrics {
            scope,
            metrics,
            schema_url
        }),
        message!(Metric { name, description, unit, metadata, data }
            Data { Gauge, Sum, Histogram, ExponentialHistogram, Summary }),
        message!(Gauge { data_points }),
        message!(Sum {
            data_points,
            aggregation_temporality,
            is_monotonic
        }),
        message!(Histogram {
            data_points,
            aggregation_temporality
        }),
        message!(ExponentialHistogram {
            data_points,
            aggregation_temporality
        }),
        message!(Summary { data_points }),
        message!(NumberDataPoint { attributes, start_time_unix_nano, time_unix_nano, exemplars, flags, value }
            NumberValue { AsDouble, AsInt }),
        message!(HistogramDataPoint {
            attributes,
            start_time_unix_nano,
            time_unix_nano,
            count,
            sum,
            bucket_counts,
            explicit_bounds,
            exemplars,
            flags,
            min,
            max
        }),
        message!(ExponentialHistogramDataPoint {
            attributes,
            start_time_unix_nano,
            time_unix_nano,
            count,
            sum,
            scale,
            zero_count,
            positive,
            negative,
            flags,
            exemplars,
            min,
            max,
            zero_threshold
        }),
        message!(Buckets {
            offset,
            bucket_counts
        }),
        message!(SummaryDataPoint {
            attributes,
            start_time_unix_nano,
            time_unix_nano,
            count,
            sum,
            quantile_values,
            flags
        }),
        message!(ValueAtQuantile { quantile, value }),
        message!(Exemplar { filtered_attributes, time_unix_nano, span_id, trace_id, value }
            ExemplarValue { AsDouble, AsInt }),
        message!(ExportLogsServiceRequest { resource_logs }),
        message!(ResourceLogs {
            resource,
            scope_logs,
            schema_url
        }),
        message!(ScopeLogs {
            scope,
            log_records,
            schema_url
        }),
        message!(LogRecord {
            time_unix_nano,
            observed_time_unix_nano,
            severity_number,
            severity_text,
            body,
            attributes,
            dropped_attributes_count,
            flags,
            trace_id,
            span_id,
            event_name
        }),
        message!(Resource {
            attributes,
            dropped_attributes_count,
            entity_refs
        }),
        message!(EntityRef {
            schema_url,
            r#type,
            id_keys,
            description_keys
        }),
        message!(InstrumentationScope {
            name,
            version,
            attributes,
            dropped_attributes_count
        }),
        message!(KeyValue {
            key,
            value,
            key_strindex
        }),
        message!(KeyValueList { values }),
        message!(ArrayValue { values }),
        message!(AnyValue { value }
            Value { StringValue, BoolValue, IntValue, DoubleValue, ArrayValue, KvlistValue, BytesValue, StringValueStrindex }),
    ];
    for (name, fields, tags) in messages {
        assert_eq!(tags.len(), fields, "{name}: {tags:?}");
    }
}

/// Every way down to a message, of at most this many fields, as the decoder
/// has them: all 27 messages, each behind each field that holds it, and
/// values in values.
const LONGEST: usize = 8;

fn paths(signal: Signal) -> Vec<Vec<u32>> {
    let mut all = vec![Vec::new()];
    let mut at = 0;
    while let Some(path) = all.get(at).cloned() {
        at += 1;
        if path.len() == LONGEST {
            continue;
        }
        for tag in known_at(signal, &path) {
            // Open groups: text, bytes, packed numbers, and no message.
            let mut inner = path.clone();
            inner.push(tag);
            if signal.decodes(&wrap(&path, &bytes(tag, &[])))
                && !signal.decodes(&wrap(&inner, &[0x0b; 8]))
            {
                all.push(inner);
            }
        }
    }
    all
}

fn known_at(signal: Signal, path: &[u32]) -> Vec<u32> {
    known(|body| signal.decodes(&wrap(path, body)))
}

#[test]
fn every_field_behind_every_path_is_in_the_table() {
    let contents: [&[u8]; 8] = [
        &[],
        &[0],
        &[0xff],
        &[0x0b],
        &[0xff; 8],
        &[0x0b; 8],
        &[1; 9],
        &[0x80, 1],
    ];
    let all = SIGNALS.map(|signal| (signal, paths(signal)));
    for (signal, path) in PATHS {
        assert!(
            all.iter()
                .any(|(s, all)| *s == signal && all.iter().any(|p| p == path))
        );
    }
    let mut missing = std::collections::BTreeSet::new();
    let mut tried = 0;
    for (signal, paths) in all {
        for path in paths {
            let known = known_at(signal, &path);
            let table = table_at(signal, &path);
            let mut differ = |tag| missing.insert((format!("{signal:?}"), path.clone(), tag));
            for tag in 1..=LAST_TAG {
                if known.contains(&tag) != table.contains(&tag) {
                    differ(tag);
                }
            }
            for tag in known {
                for wire in 0..6 {
                    for content in contents {
                        let value = if wire == 2 {
                            [
                                varint(u64::try_from(content.len()).unwrap()),
                                content.to_vec(),
                            ]
                            .concat()
                        } else {
                            content.to_vec()
                        };
                        let body = wrap(&path, &[key(tag, wire), value].concat());
                        let taken = signal.halve(&body) != Halves::Undecodable;
                        if taken != signal.decodes(&body) {
                            differ(tag);
                        }
                        tried += 1;
                    }
                }
            }
        }
    }
    assert!(missing.is_empty(), "{missing:?}");
    assert!(tried > 10_000, "{tried}");
}

/// The fields that the splitter knows at a path.
fn table_at(signal: Signal, path: &[u32]) -> Vec<u32> {
    known(|body| signal.halve(&wrap(path, body)) != Halves::Undecodable)
}
