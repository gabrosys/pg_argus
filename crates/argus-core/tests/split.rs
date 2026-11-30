//! The halving of refused bodies (design section 9.3), on random requests of
//! every kind: each half holds its share of the points or records, in order,
//! each with the resource, scope and metric it had.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

mod common;

use std::sync::Arc;

use argus_core::otlp::split::{Halves, halve_logs, halve_metrics};
use argus_core::otlp::{Cursor, Encoder, ResourceInput};
use argus_core::snapshot::{Applied, QueryDef, Snapshot};
use argus_core::value::Value as Cell;
use common::{Planned, built, key, run_with};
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

// --- the check --------------------------------------------------------------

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

    /// Each point or record, in order, as a request of its own with the
    /// resource, scope and metric around it. A resource, scope or metric
    /// without an item gives nothing.
    fn items(self, body: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Metrics => {
                for r in ExportMetricsServiceRequest::decode(body)
                    .unwrap()
                    .resource_metrics
                {
                    for s in &r.scope_metrics {
                        for m in &s.metrics {
                            for one in each_point(m) {
                                let request = ExportMetricsServiceRequest {
                                    resource_metrics: vec![ResourceMetrics {
                                        scope_metrics: vec![ScopeMetrics {
                                            metrics: vec![one],
                                            ..s.clone()
                                        }],
                                        ..r.clone()
                                    }],
                                };
                                out.push(request.encode_to_vec());
                            }
                        }
                    }
                }
            }
            Self::Logs => {
                for r in ExportLogsServiceRequest::decode(body)
                    .unwrap()
                    .resource_logs
                {
                    for s in &r.scope_logs {
                        for record in &s.log_records {
                            let request = ExportLogsServiceRequest {
                                resource_logs: vec![ResourceLogs {
                                    scope_logs: vec![ScopeLogs {
                                        log_records: vec![record.clone()],
                                        ..s.clone()
                                    }],
                                    ..r.clone()
                                }],
                            };
                            out.push(request.encode_to_vec());
                        }
                    }
                }
            }
        }
        out
    }

    /// Whether every resource, scope and metric of the body has an item.
    fn none_empty(self, body: &[u8]) -> bool {
        match self {
            Self::Metrics => ExportMetricsServiceRequest::decode(body)
                .unwrap()
                .resource_metrics
                .iter()
                .all(|r| {
                    !r.scope_metrics.is_empty()
                        && r.scope_metrics.iter().all(|s| {
                            !s.metrics.is_empty()
                                && s.metrics.iter().all(|m| !each_point(m).is_empty())
                        })
                }),
            Self::Logs => ExportLogsServiceRequest::decode(body)
                .unwrap()
                .resource_logs
                .iter()
                .all(|r| {
                    !r.scope_logs.is_empty()
                        && r.scope_logs.iter().all(|s| !s.log_records.is_empty())
                }),
        }
    }
}

/// The metric once for each point, with that point alone.
fn each_point(m: &Metric) -> Vec<Metric> {
    fn only<T>(points: &mut Vec<T>, i: usize) {
        let point = points.swap_remove(i);
        *points = vec![point];
    }
    let n = match &m.data {
        Some(Data::Gauge(d)) => d.data_points.len(),
        Some(Data::Sum(d)) => d.data_points.len(),
        Some(Data::Histogram(d)) => d.data_points.len(),
        Some(Data::ExponentialHistogram(d)) => d.data_points.len(),
        Some(Data::Summary(d)) => d.data_points.len(),
        None => 0,
    };
    (0..n)
        .map(|i| {
            let mut one = m.clone();
            match one.data.as_mut().unwrap() {
                Data::Gauge(d) => only(&mut d.data_points, i),
                Data::Sum(d) => only(&mut d.data_points, i),
                Data::Histogram(d) => only(&mut d.data_points, i),
                Data::ExponentialHistogram(d) => only(&mut d.data_points, i),
                Data::Summary(d) => only(&mut d.data_points, i),
            }
            one
        })
        .collect()
}

const SIGNALS: [Signal; 2] = [Signal::Metrics, Signal::Logs];

/// Halves once and checks the halves. Returns the outcome.
fn checked(signal: Signal, body: &[u8]) -> Halves {
    let got = signal.halve(body);
    let items = signal.items(body);
    match &got {
        Halves::Two(a, b) => {
            let (ia, ib) = (signal.items(a), signal.items(b));
            assert_eq!(ia.len(), items.len() / 2);
            assert_eq!([ia, ib].concat(), items);
            for half in [a, b] {
                assert!(signal.none_empty(half));
                assert!(half.len() <= body.len());
                assert_eq!(half.capacity(), half.len());
            }
        }
        Halves::Single => assert!(items.len() < 2),
        Halves::Undecodable => panic!("{signal:?} {body:02x?} is undecodable"),
    }
    got
}

/// Halves down to single items. Returns them, and the number of steps.
fn to_the_end(signal: Signal, body: Vec<u8>) -> (Vec<Vec<u8>>, usize) {
    let (mut out, mut steps) = (Vec::new(), 0);
    let mut stack = vec![body];
    while let Some(body) = stack.pop() {
        match checked(signal, &body) {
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

fn bytes(tag: u32, content: &[u8]) -> Vec<u8> {
    [
        varint(u64::from(tag) << 3 | 2),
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

// --- tests ------------------------------------------------------------------

#[test]
fn random_requests_are_halved_by_items_in_order() {
    let mut r = Random(0x9e37_79b9_7f4a_7c15);
    let mut split = [0; 2];
    for round in 0..2000 {
        let signal = SIGNALS[round % 2];
        let body = r.body(signal);
        if matches!(checked(signal, &body), Halves::Two(..)) {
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
fn halving_keeps_every_point_of_an_encoded_body() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n",
    );
    let d = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(1_000);
    for db in ["a", "b", "c"] {
        let labels: Vec<String> = (0..7).map(|i| format!("{db}{i}")).collect();
        let rows: Vec<Vec<Cell<'_>>> = (0..7_u32)
            .zip(&labels)
            .map(|(i, l)| vec![Cell::Text(l), Cell::Float(f64::from(i)), Cell::Float(-1.5)])
            .collect();
        let r = run_with(&c, &["l", "c", "g"], &rows, 1_000, 1_000);
        let applied = s.hold_and_apply(key("q", db), Arc::clone(&d), 1_000, r);
        assert_eq!(applied, Applied::Replaced);
    }
    let encoder = Encoder {
        max_points: 1_000,
        max_bytes: 1 << 20,
        version: "1.0.0",
    };
    let resource = argus_core::otlp::Resource::new(&ResourceInput::default());
    let body = encoder
        .next_request(&s, &resource, 5_000, &mut Cursor::start_after(None))
        .unwrap()
        .body;
    let items = Signal::Metrics.items(&body);
    assert_eq!(items.len(), 42);
    let (out, steps) = to_the_end(Signal::Metrics, body);
    assert_eq!(steps, 41);
    assert_eq!(out, items);
}

#[test]
fn a_body_that_does_not_decode_is_refused() {
    // Groups without end, values nested without end, and a cut length.
    let groups = vec![11; 1 << 20];
    let values = (0..2000).fold(Vec::new(), |v, _| bytes(5, &bytes(1, &v)));
    let deep = wrap(&[1, 2, 2, 5], &values);
    for signal in SIGNALS {
        assert_eq!(signal.halve(&groups), Halves::Undecodable);
        assert_eq!(signal.halve(&[0x0a, 0x05, 0x01]), Halves::Undecodable);
    }
    assert_eq!(halve_logs(&deep), Halves::Undecodable);
}
