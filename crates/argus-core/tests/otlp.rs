//! Tests of the OTLP encoding (design sections 4.6, 6.3, 6.4, 9.2, 9.3, 9.5
//! and 9.6).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]
#![allow(
    unused_must_use,
    reason = "a test that looks at the export needs no outcome"
)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use argus_core::definition::Compiled;
use argus_core::otlp::split::{Halves, halve_logs, halve_metrics};
use argus_core::otlp::{
    Cursor, EncodedRequest, Encoder, Resource, ResourceInput, parse_resource_attributes,
    resource_attributes_valid,
};
use argus_core::result::RunResult;
use argus_core::snapshot::{Position, QueryDef, Snapshot};
use argus_core::value::Value;
use common::{COUNTER, Planned, built, key, run_with};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    Sum, metric::Data, number_data_point,
};
use prost::Message;

const NOW: u64 = 5_000;

/// A version that the core crate does not have.
const VERSION: &str = "9.8.7-lib";

const QUERY: &str = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - c: {usage: COUNTER, description: a counter}\n  - g: {usage: GAUGE}\n";
const HISTOGRAM: &str = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - h: {usage: HISTOGRAM, description: a histogram}\n";

fn run(c: &Compiled, names: &[&str], rows: &[Vec<Value<'_>>]) -> RunResult {
    run_with(c, names, rows, 1_000_000, 100_000)
}

fn encoder(max_points: usize, max_bytes: usize) -> Encoder {
    Encoder {
        max_points,
        max_bytes,
        version: VERSION,
    }
}

fn resource() -> Resource {
    Resource::new(&ResourceInput::default())
}

/// A snapshot of counters `c` in `databases`, each with the labels `0..n`.
fn counters(databases: &[&str], n: usize, observed: u64) -> Snapshot {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(10_000_000);
    for db in databases {
        add_counters(&mut s, &c, &d, db, n, observed);
    }
    s
}

fn add_counters(s: &mut Snapshot, c: &Compiled, d: &Arc<QueryDef>, db: &str, n: usize, at: u64) {
    let labels: Vec<String> = (0..n).map(|i| format!("{db}{i:06}")).collect();
    let rows: Vec<Vec<Value<'_>>> = labels
        .iter()
        .map(|l| vec![Value::Text(l), Value::Float(7.0)])
        .collect();
    let r = run(c, &["l", "c"], &rows);
    s.hold_and_apply(key("q", db), Arc::clone(d), at, r);
}

fn all(e: &Encoder, s: &Snapshot, r: &Resource, cursor: &mut Cursor) -> Vec<EncodedRequest> {
    let mut out = Vec::new();
    while let Some(req) = e.next_request(s, r, NOW, cursor) {
        out.push(req);
        assert!(out.len() < 100_000, "the export does not end");
    }
    out
}

fn decode(body: &[u8]) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest::decode(body).unwrap()
}

fn text(v: &Option<AnyValue>) -> String {
    match v.as_ref().and_then(|v| v.value.as_ref()) {
        Some(any_value::Value::StringValue(s)) => s.clone(),
        other => panic!("not a string: {other:?}"),
    }
}

/// `name=value` of the attributes, comma separated.
fn attrs(kv: &[KeyValue]) -> String {
    kv.iter()
        .map(|kv| format!("{}={}", kv.key, text(&kv.value)))
        .collect::<Vec<_>>()
        .join(",")
}

/// Every point of a request as `metric|attributes`.
fn point_ids(req: &ExportMetricsServiceRequest) -> Vec<String> {
    let mut out = Vec::new();
    for rm in &req.resource_metrics {
        for sm in &rm.scope_metrics {
            for m in &sm.metrics {
                match m.data.as_ref().unwrap_or(&Data::Gauge(Gauge::default())) {
                    Data::Gauge(g) => out.extend(
                        g.data_points
                            .iter()
                            .map(|p| format!("{}|{}", m.name, attrs(&p.attributes))),
                    ),
                    Data::Sum(g) => out.extend(
                        g.data_points
                            .iter()
                            .map(|p| format!("{}|{}", m.name, attrs(&p.attributes))),
                    ),
                    Data::Histogram(g) => out.extend(
                        g.data_points
                            .iter()
                            .map(|p| format!("{}|{}", m.name, attrs(&p.attributes))),
                    ),
                    other => panic!("{other:?}"),
                }
            }
        }
    }
    out
}

fn first_metrics(req: &ExportMetricsServiceRequest) -> &[Metric] {
    &req.resource_metrics[0].scope_metrics[0].metrics
}

fn number(p: &NumberDataPoint) -> f64 {
    match p.value {
        Some(number_data_point::Value::AsDouble(f)) => f,
        other => panic!("{other:?}"),
    }
}

// --- the shape of a request ----------------------------------------------

/// One entry of [`QUERY`]: two labels, a counter and a gauge.
fn mixed() -> Snapshot {
    let c = built(QUERY);
    let d = Arc::new(QueryDef::new(&c));
    let r = run(
        &c,
        &["l", "m", "c", "g"],
        &[
            vec![
                Value::Text("x"),
                Value::Text(""),
                Value::Float(5.0),
                Value::Float(-1.5),
            ],
            vec![
                Value::Text("y"),
                Value::Text("z"),
                Value::Float(f64::NAN),
                Value::Float(f64::INFINITY),
            ],
        ],
    );
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "a"), d, 1_000, r);
    s
}

#[test]
fn a_counter_is_a_monotonic_cumulative_sum_with_a_start_time() {
    let s = mixed();
    let mut cur = Cursor::start_after(None);
    let reqs = all(&encoder(2000, 1 << 24), &s, &resource(), &mut cur);
    assert_eq!(reqs.len(), 1);
    let req = decode(&reqs[0].body);
    let metrics = first_metrics(&req);
    let m = metrics.iter().find(|m| m.name == "cnpg_q_c").unwrap();
    assert_eq!(m.description, "a counter");
    assert_eq!(m.unit, "");
    let Some(Data::Sum(sum)) = &m.data else {
        panic!("not a sum");
    };
    assert!(sum.is_monotonic);
    assert_eq!(sum.aggregation_temporality, 2);
    assert_eq!(sum.data_points.len(), 2);
    let p = &sum.data_points[0];
    assert_eq!(p.start_time_unix_nano, 1_000);
    assert_eq!(p.time_unix_nano, NOW);
    assert_eq!(number(p), 5.0);
    // NaN is sent as it is.
    assert!(number(&sum.data_points[1]).is_nan());
}

#[test]
fn a_gauge_has_no_start_time() {
    let s = mixed();
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    let m = first_metrics(&req)
        .iter()
        .find(|m| m.name == "cnpg_q_g")
        .unwrap();
    let Some(Data::Gauge(g)) = &m.data else {
        panic!("not a gauge");
    };
    assert_eq!(g.data_points.len(), 2);
    assert!(g.data_points.iter().all(|p| p.start_time_unix_nano == 0));
    assert!(g.data_points.iter().all(|p| p.time_unix_nano == NOW));
    assert_eq!(number(&g.data_points[0]), -1.5);
    assert_eq!(number(&g.data_points[1]), f64::INFINITY);
    assert_eq!(m.description, "");
}

#[test]
fn attributes_keep_yaml_order_and_empty_values() {
    let s = mixed();
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    let ids = point_ids(&req);
    assert!(ids.contains(&"cnpg_q_c|l=x,m=".to_owned()), "{ids:?}");
    assert!(ids.contains(&"cnpg_q_g|l=y,m=z".to_owned()), "{ids:?}");
}

#[test]
fn the_body_is_what_prost_encodes_of_what_it_decodes() {
    let s = mixed();
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    assert_eq!(reqs[0].points, 4);
    let req = decode(&reqs[0].body);
    assert_eq!(req.encode_to_vec(), reqs[0].body);
}

#[test]
fn scope_and_resource_are_set_once() {
    let s = mixed();
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    assert_eq!(req.resource_metrics.len(), 1);
    let rm = &req.resource_metrics[0];
    assert_eq!(rm.scope_metrics.len(), 1);
    let scope = rm.scope_metrics[0].scope.as_ref().unwrap();
    assert_eq!(scope.name, "pg_argus");
    assert_eq!(scope.version, VERSION);
    let r = rm.resource.as_ref().unwrap();
    let got: Vec<(String, String)> = r
        .attributes
        .iter()
        .map(|kv| (kv.key.clone(), text(&kv.value)))
        .collect();
    assert_eq!(got, attributes_of(&resource()));
}

#[test]
fn a_histogram_has_bounds_cumulative_counts_and_a_start_time() {
    let c = built(HISTOGRAM);
    let d = Arc::new(QueryDef::new(&c));
    let rows = [
        vec![
            Value::Text("a"),
            Value::Text("{1,2}"),
            Value::Text("{1,3}"),
            Value::Float(7.5),
            Value::Int(4),
        ],
        vec![
            Value::Text("b"),
            Value::Text("{1,2}"),
            Value::Text("{0,0}"),
            Value::Null,
            Value::Int(0),
        ],
    ];
    let r = run(&c, &["l", "h", "h_bucket", "h_sum", "h_count"], &rows);
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "a"), d, 900, r);
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    let m = &first_metrics(&req)[0];
    assert_eq!(m.name, "cnpg_q_h");
    assert_eq!(m.description, "a histogram");
    let Some(Data::Histogram(h)) = &m.data else {
        panic!("not a histogram");
    };
    assert_eq!(h.aggregation_temporality, 2);
    assert_eq!(h.data_points.len(), 2);
    let p = &h.data_points[0];
    assert_eq!(p.explicit_bounds, [1.0, 2.0]);
    assert_eq!(p.bucket_counts, [1, 2, 1]);
    assert_eq!(p.count, 4);
    assert_eq!(p.sum, Some(7.5));
    assert_eq!((p.min, p.max), (None, None));
    assert_eq!(p.start_time_unix_nano, 900);
    assert_eq!(p.time_unix_nano, NOW);
    assert_eq!(attrs(&p.attributes), "l=a");
    // A NULL sum is NaN, and sent.
    assert!(h.data_points[1].sum.unwrap().is_nan());
    assert_eq!(req.encode_to_vec(), reqs[0].body);
}

#[test]
fn a_start_after_the_export_time_is_the_export_time() {
    let s = mixed();
    let mut cur = Cursor::start_after(None);
    let req = encoder(10, 1 << 20)
        .next_request(&s, &resource(), 400, &mut cur)
        .unwrap();
    let req = decode(&req.body);
    for m in first_metrics(&req) {
        match m.data.as_ref().unwrap() {
            Data::Sum(sum) => {
                assert!(
                    sum.data_points
                        .iter()
                        .all(|p| p.start_time_unix_nano == 400)
                );
                assert!(sum.data_points.iter().all(|p| p.time_unix_nano == 400));
            }
            Data::Gauge(g) => assert!(g.data_points.iter().all(|p| p.time_unix_nano == 400)),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn points_of_one_metric_share_a_metric_in_order_of_appearance() {
    // Two databases: the entries give c, g, c, g.
    let c = built(QUERY);
    let d = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(100);
    for db in ["a", "b"] {
        let r = run(
            &c,
            &["l", "m", "c", "g"],
            &[vec![
                Value::Text(db),
                Value::Text(""),
                Value::Float(1.0),
                Value::Float(2.0),
            ]],
        );
        s.hold_and_apply(key("q", db), Arc::clone(&d), 1, r);
    }
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    let names: Vec<&str> = first_metrics(&req)
        .iter()
        .map(|m| m.name.as_str())
        .collect();
    assert_eq!(names, ["cnpg_q_c", "cnpg_q_g"]);
    assert_eq!(
        point_ids(&req),
        [
            "cnpg_q_c|l=a,m=",
            "cnpg_q_c|l=b,m=",
            "cnpg_q_g|l=a,m=",
            "cnpg_q_g|l=b,m="
        ]
    );
}

#[test]
fn an_empty_snapshot_gives_no_request() {
    let s = Snapshot::new(10);
    let mut cur = Cursor::start_after(None);
    assert!(
        encoder(10, 100)
            .next_request(&s, &resource(), NOW, &mut cur)
            .is_none()
    );
}

// --- limits ----------------------------------------------------------------

#[test]
fn two_thousand_and_one_points_give_two_requests() {
    let s = counters(&["a"], 2001, 10);
    let mut cur = Cursor::start_after(None);
    let reqs = all(&encoder(2000, 1 << 24), &s, &resource(), &mut cur);
    let n: Vec<usize> = reqs.iter().map(|r| r.points).collect();
    assert_eq!(n, [2000, 1]);
    assert_eq!(decode(&reqs[0].body).resource_metrics.len(), 1);
    // The second request is complete, with its own resource and scope.
    let last = decode(&reqs[1].body);
    assert_eq!(point_ids(&last), ["cnpg_q_c|l=a002000"]);
    assert!(last.resource_metrics[0].resource.is_some());
    assert!(last.resource_metrics[0].scope_metrics[0].scope.is_some());
}

#[test]
fn exactly_the_maximum_gives_one_request() {
    let s = counters(&["a"], 2000, 10);
    let mut cur = Cursor::start_after(None);
    let reqs = all(&encoder(2000, 1 << 24), &s, &resource(), &mut cur);
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].points, 2000);
}

#[test]
fn a_maximum_of_zero_counts_as_one() {
    let s = counters(&["a"], 3, 10);
    let reqs = all(
        &encoder(0, 0),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    // No point fits in zero bytes, as none fits in one.
    assert!(reqs.iter().all(|r| r.points == 0));
    assert_eq!(reqs.iter().map(|r| r.dropped).sum::<usize>(), 3);
    let reqs = all(
        &encoder(0, 1 << 20),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    assert_eq!(reqs.iter().map(|r| r.points).collect::<Vec<_>>(), [1, 1, 1]);
}

#[test]
fn a_request_never_exceeds_the_byte_limit_and_the_limit_is_exact() {
    let s = counters(&["a", "b"], 50, 10);
    let r = resource();
    let one = all(
        &encoder(1000, 1 << 24),
        &s,
        &r,
        &mut Cursor::start_after(None),
    );
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].points, 100);
    let size = one[0].body.len();
    // The limit equal to the whole request: one request.
    let same = all(&encoder(1000, size), &s, &r, &mut Cursor::start_after(None));
    assert_eq!(same.len(), 1);
    // One byte less: the last point moves to the next request.
    let less = all(
        &encoder(1000, size - 1),
        &s,
        &r,
        &mut Cursor::start_after(None),
    );
    let n: Vec<usize> = less.iter().map(|r| r.points).collect();
    assert_eq!(n, [99, 1]);
    for limit in [size / 2, size / 3, size / 7, 300, 200] {
        let reqs = all(
            &encoder(1000, limit),
            &s,
            &r,
            &mut Cursor::start_after(None),
        );
        assert!(reqs.iter().all(|q| q.body.len() <= limit), "{limit}");
        assert_eq!(reqs.iter().map(|q| q.points).sum::<usize>(), 100, "{limit}");
        assert_eq!(reqs.iter().map(|q| q.dropped).sum::<usize>(), 0);
        for q in &reqs {
            assert_eq!(decode(&q.body).encode_to_vec(), q.body);
            assert_eq!(point_ids(&decode(&q.body)).len(), q.points);
        }
    }
}

#[test]
fn a_point_above_the_byte_limit_is_dropped_and_counted() {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let big = "x".repeat(5_000);
    let rows = [
        vec![Value::Text("a"), Value::Float(1.0)],
        vec![Value::Text(&big), Value::Float(2.0)],
        vec![Value::Text("c"), Value::Float(3.0)],
    ];
    let r = run(&c, &["l", "c"], &rows);
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "a"), d, 1, r);
    let reqs = all(
        &encoder(100, 1_000),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let ids: Vec<String> = reqs
        .iter()
        .flat_map(|q| point_ids(&decode(&q.body)))
        .collect();
    assert_eq!(ids, ["cnpg_q_c|l=a", "cnpg_q_c|l=c"]);
    assert_eq!(reqs.iter().map(|q| q.dropped).sum::<usize>(), 1);
    assert!(reqs.iter().all(|q| q.body.len() <= 1_000));
    // The same snapshot with room for it sends all three.
    let reqs = all(
        &encoder(100, 1 << 20),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    assert_eq!(reqs.iter().map(|q| q.points).sum::<usize>(), 3);
}

#[test]
fn a_dropped_point_at_the_end_of_the_export_is_reported() {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let big = "x".repeat(5_000);
    let r = run(
        &c,
        &["l", "c"],
        &[vec![Value::Text(&big), Value::Float(2.0)]],
    );
    let mut s = Snapshot::new(100);
    s.hold_and_apply(key("q", "a"), d, 1, r);
    let reqs = all(
        &encoder(100, 1_000),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    assert_eq!(reqs.len(), 1);
    assert_eq!((reqs[0].points, reqs[0].dropped), (0, 1));
    assert!(reqs[0].body.is_empty());
}

// --- the cursor --------------------------------------------------------------

fn ids_of(reqs: &[EncodedRequest]) -> Vec<String> {
    reqs.iter()
        .flat_map(|q| point_ids(&decode(&q.body)))
        .collect()
}

/// A snapshot with one counter per database, labelled by it.
fn per_database(names: &[&str]) -> (Snapshot, Compiled, Arc<QueryDef>) {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(1000);
    for n in names {
        put(&mut s, &c, &d, n, &[n]);
    }
    (s, c, d)
}

fn put(s: &mut Snapshot, c: &Compiled, d: &Arc<QueryDef>, db: &str, labels: &[&str]) {
    let rows: Vec<Vec<Value<'_>>> = labels
        .iter()
        .map(|l| vec![Value::Text(l), Value::Float(1.0)])
        .collect();
    let r = run(c, &["l", "c"], &rows);
    s.hold_and_apply(key("q", db), Arc::clone(d), 10, r);
}

/// The place of the series of `db` in [`per_database`].
fn position(db: &str) -> Position {
    let (s, ..) = per_database(&[db]);
    s.iter().next().unwrap().position()
}

fn one_point(e: &Encoder, s: &Snapshot, cur: &mut Cursor) -> Option<String> {
    let q = e.next_request(s, &resource(), NOW, cur)?;
    let mut ids = point_ids(&decode(&q.body));
    assert_eq!(ids.len(), 1);
    ids.pop()
}

#[test]
fn an_export_visits_every_series_once_from_the_start() {
    let (s, ..) = per_database(&["a", "b", "c", "d"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    let mut got = Vec::new();
    while let Some(id) = one_point(&e, &s, &mut cur) {
        got.push(id);
    }
    assert_eq!(
        got,
        [
            "cnpg_q_c|l=a",
            "cnpg_q_c|l=b",
            "cnpg_q_c|l=c",
            "cnpg_q_c|l=d"
        ]
    );
    assert!(e.next_request(&s, &resource(), NOW, &mut cur).is_none());
}

#[test]
fn an_export_resumes_after_a_position_and_wraps() {
    let (s, ..) = per_database(&["a", "b", "c", "d"]);
    let e = encoder(1, 1 << 20);
    let from = position("b");
    let mut cur = Cursor::start_after(Some(from.clone()));
    assert_eq!(cur.position(), Some(from));
    let mut got = Vec::new();
    while let Some(id) = one_point(&e, &s, &mut cur) {
        got.push(id);
    }
    assert_eq!(
        got,
        [
            "cnpg_q_c|l=c",
            "cnpg_q_c|l=d",
            "cnpg_q_c|l=a",
            "cnpg_q_c|l=b"
        ]
    );
}

#[test]
fn the_position_is_where_the_last_request_ended() {
    let (s, ..) = per_database(&["a", "b", "c", "d"]);
    let e = encoder(2, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(cur.position(), None);
    e.next_request(&s, &resource(), NOW, &mut cur).unwrap();
    assert_eq!(cur.position(), Some(position("b")));
    // A new export from there sends the rest first, and all four.
    let mut next = Cursor::start_after(cur.position());
    let ids = ids_of(&all(&e, &s, &resource(), &mut next));
    assert_eq!(
        ids,
        [
            "cnpg_q_c|l=c",
            "cnpg_q_c|l=d",
            "cnpg_q_c|l=a",
            "cnpg_q_c|l=b"
        ]
    );
}

#[test]
fn entries_added_or_removed_between_requests() {
    let (mut s, c, d) = per_database(&["a", "b", "c", "d"]);
    let e = encoder(1, 1 << 20);
    let from = position("b");
    let mut cur = Cursor::start_after(Some(from));
    let mut got = vec![one_point(&e, &s, &mut cur).unwrap()];
    assert_eq!(got[0], "cnpg_q_c|l=c");
    // After the cursor: one gone, one new. Before it: one new, one gone.
    s.retain(&|k, _| &*k.database != "d" && &*k.database != "a");
    put(&mut s, &c, &d, "c2", &["c2"]);
    put(&mut s, &c, &d, "a2", &["a2"]);
    while let Some(id) = one_point(&e, &s, &mut cur) {
        got.push(id);
    }
    // c once, the new one after it, then the wrap: the new one before b, b.
    assert_eq!(
        got,
        [
            "cnpg_q_c|l=c",
            "cnpg_q_c|l=c2",
            "cnpg_q_c|l=a2",
            "cnpg_q_c|l=b"
        ]
    );
}

#[test]
fn the_entry_at_the_cursor_is_removed() {
    let (mut s, ..) = per_database(&["a", "b", "c", "d"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=b");
    s.retain(&|k, _| &*k.database != "b");
    let mut got = Vec::new();
    while let Some(id) = one_point(&e, &s, &mut cur) {
        got.push(id);
    }
    assert_eq!(got, ["cnpg_q_c|l=c", "cnpg_q_c|l=d"]);
}

#[test]
fn new_values_between_requests_repeat_and_skip_nothing() {
    let (mut s, c, d) = per_database(&["a", "b", "c"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    let mut got = vec![one_point(&e, &s, &mut cur).unwrap()];
    for db in ["a", "b", "c"] {
        put(&mut s, &c, &d, db, &[db]);
    }
    while let Some(id) = one_point(&e, &s, &mut cur) {
        got.push(id);
    }
    assert_eq!(got, ["cnpg_q_c|l=a", "cnpg_q_c|l=b", "cnpg_q_c|l=c"]);
}

#[test]
fn an_entry_that_changes_its_series_is_followed_by_identity() {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let e = encoder(2, 1 << 20);
    // (before, after, what the rest of the export sends)
    let cases: [(&[&str], &[&str], &[&str]); 6] = [
        // Gone before the position: nothing is missed.
        (&["0", "1", "2", "3"], &["1", "2", "3"], &["2", "3"]),
        (&["0", "1", "2", "3"], &["2", "3"], &["2", "3"]),
        // New before the position: nothing is sent twice.
        (
            &["1", "2", "3", "4"],
            &["0", "1", "2", "3", "4"],
            &["3", "4"],
        ),
        // New after the position is sent.
        (&["0", "1", "3"], &["0", "1", "2", "3"], &["2", "3"]),
        // Another set: those that come after the position.
        (&["b", "c", "d"], &["a", "bb", "cc", "x"], &["cc", "x"]),
        (&["b", "c", "d"], &["a"], &[]),
    ];
    for (old, new, want) in cases {
        let mut s = Snapshot::new(1000);
        put(&mut s, &c, &d, "a", old);
        let mut cur = Cursor::start_after(None);
        e.next_request(&s, &resource(), NOW, &mut cur).unwrap();
        put(&mut s, &c, &d, "a", new);
        let rest = ids_of(&all(&e, &s, &resource(), &mut cur));
        let want: Vec<String> = want.iter().map(|l| format!("cnpg_q_c|l={l}")).collect();
        assert_eq!(rest, want, "{old:?} {new:?}");
    }
}

/// A linear congruential generator: the same runs every time.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).unwrap() % n
    }
}

/// Replaces the series of an entry by a random set. The labels are those of
/// the database, so that no two entries share a series.
fn shuffle(s: &mut Snapshot, c: &Compiled, d: &Arc<QueryDef>, db: &str, rng: &mut Lcg) {
    let labels: Vec<String> = (0..12)
        .filter(|_| rng.below(4) != 0)
        .map(|i| format!("{db}{i:02}"))
        .collect();
    let rows: Vec<Vec<Value<'_>>> = labels
        .iter()
        .map(|l| {
            let m = if rng.below(2) == 0 { "x" } else { "" };
            vec![
                Value::Text(l),
                Value::Text(m),
                Value::Float(1.0),
                Value::Float(1.0),
            ]
        })
        .collect();
    let r = run(c, &["l", "m", "c", "g"], &rows);
    s.hold_and_apply(key("q", db), Arc::clone(d), 10, r);
}

#[test]
fn a_series_that_stays_is_sent_exactly_once_whatever_the_others_do() {
    const DATABASES: [&str; 5] = ["a", "b", "c", "d", "e"];
    let c = built(QUERY);
    let d = Arc::new(QueryDef::new(&c));
    let mut rng = Lcg(3);
    let mut from = None;
    let (mut stayed_all, mut sent_all, mut cut) = (0, 0, 0);
    for round in 0..200 {
        let mut s = Snapshot::new(10_000);
        for db in DATABASES {
            shuffle(&mut s, &c, &d, db, &mut rng);
        }
        let ids = |s: &Snapshot| -> BTreeSet<String> {
            let mut cursor = Cursor::start_after(None);
            ids_of(&all(&encoder(1000, 1 << 20), s, &resource(), &mut cursor))
                .into_iter()
                .collect()
        };
        let mut stayed = ids(&s);
        let mut sent: Vec<String> = Vec::new();
        let mut cursor = Cursor::start_after(from.take());
        let e = encoder(1 + rng.below(9), 1 << 20);
        let cut_after = rng.below(60);
        let mut requests = 0;
        while let Some(q) = e.next_request(&s, &resource(), NOW, &mut cursor) {
            sent.extend(point_ids(&decode(&q.body)));
            requests += 1;
            for _ in 0..rng.below(8).saturating_sub(6) {
                let db = DATABASES[rng.below(DATABASES.len())];
                match rng.below(6) {
                    0 => s.retain(&|k, _| &*k.database != db),
                    1 => {
                        s.fail(&key("q", db), &d.fingerprint);
                    }
                    _ => shuffle(&mut s, &c, &d, db, &mut rng),
                }
                let now = ids(&s);
                stayed.retain(|id| now.contains(id));
            }
            assert!(requests < 1000, "the export does not end");
            if round % 2 == 0 && requests > cut_after {
                // Cut short: the next export starts here.
                cut += 1;
                break;
            }
        }
        from = cursor.position();
        let once: BTreeSet<&String> = sent.iter().collect();
        assert_eq!(
            once.len(),
            sent.len(),
            "round {round}: a series is sent twice"
        );
        if cursor.is_done() {
            for id in &stayed {
                assert!(once.contains(id), "round {round}: {id} is missed");
            }
            stayed_all += stayed.len();
            sent_all += sent.len();
        }
    }
    // The run reached what it is for.
    assert!(stayed_all > 1000, "{stayed_all}");
    assert!(sent_all > 5000, "{sent_all}");
    assert!(cut > 20, "{cut}");
}

#[test]
fn a_snapshot_that_changes_every_request_ends_without_repeats() {
    let (mut s, c, d) = per_database(&["a", "b", "c", "d", "e", "f"]);
    let e = encoder(1, 1 << 20);
    let from = position("c");
    let mut cur = Cursor::start_after(Some(from));
    let mut seen = BTreeSet::new();
    let mut n = 0;
    while let Some(id) = one_point(&e, &s, &mut cur) {
        assert!(seen.insert(id), "a series is sent twice");
        n += 1;
        // Churn: a new entry appears and an old one is replaced.
        put(&mut s, &c, &d, &format!("z{n}"), &[&format!("z{n}")]);
        put(&mut s, &c, &d, "b", &["b"]);
        assert!(n < 100, "the export does not end");
    }
    for l in ["a", "b", "c", "d", "e", "f"] {
        assert!(seen.contains(&format!("cnpg_q_c|l={l}")), "{l}");
    }
}

#[test]
fn the_remaining_points_are_counted_without_encoding() {
    let (mut s, c, d) = per_database(&["a", "b", "c", "d"]);
    for from in [None, Some(position("b")), Some(position("d"))] {
        let mut cur = Cursor::start_after(from);
        let e = encoder(1, 1 << 20);
        for left in (1..=4).rev() {
            assert_eq!(cur.remaining_points(&s), left);
            one_point(&e, &s, &mut cur).unwrap();
        }
        assert_eq!(cur.remaining_points(&s), 0);
        assert!(one_point(&e, &s, &mut cur).is_none());
        assert_eq!(cur.remaining_points(&s), 0);
    }
    // Duplicates and entries that are not exported are no points.
    let mut cur = Cursor::start_after(None);
    put(&mut s, &c, &d, "e", &["a", "e"]);
    assert_eq!(cur.remaining_points(&s), 5);
    s.fail(&key("q", "b"), &d.fingerprint);
    assert_eq!(cur.remaining_points(&s), 4);
    // Nothing is left of a finished export, also when series are added.
    all(&encoder(100, 1 << 20), &s, &resource(), &mut cur);
    put(&mut s, &c, &d, "f", &["f"]);
    assert_eq!(cur.remaining_points(&s), 0);
}

// --- the winners of an export ------------------------------------------------

/// The rest of the export, which has to be as long as it said.
fn rest(e: &Encoder, s: &Snapshot, cur: &mut Cursor) -> Vec<String> {
    let said = cur.remaining_points(s);
    let ids = ids_of(&all(e, s, &resource(), cur));
    assert_eq!(ids.len(), said);
    ids
}

fn fail(s: &mut Snapshot, d: &QueryDef, db: &str) {
    s.fail(&key("q", db), &d.fingerprint);
}

#[test]
fn a_winner_that_stops_after_it_was_sent_is_not_replaced_in_the_export() {
    let (mut s, c, d) = per_database(&[]);
    let e = encoder(1, 1 << 20);
    put(&mut s, &c, &d, "a", &["x"]);
    put(&mut s, &c, &d, "b", &["x", "y"]);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=x");
    fail(&mut s, &d, "a");
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_q_c|l=y"]);
    // The next export has the new winner.
    let next = rest(&e, &s, &mut Cursor::start_after(None));
    assert_eq!(next, ["cnpg_q_c|l=x", "cnpg_q_c|l=y"]);
}

#[test]
fn a_winner_stays_one_when_an_earlier_entry_appears() {
    let e = encoder(1, 1 << 20);
    // Behind the export, and before the winner but ahead of the export.
    for (early, start) in [("a", "b"), ("c", "b")] {
        let (mut s, c, d) = per_database(&[]);
        put(&mut s, &c, &d, start, &["w"]);
        put(&mut s, &c, &d, "d", &["x"]);
        let mut cur = Cursor::start_after(None);
        assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=w");
        put(&mut s, &c, &d, early, &["x"]);
        let q = e.next_request(&s, &resource(), NOW, &mut cur).unwrap();
        assert_eq!(point_ids(&decode(&q.body)), ["cnpg_q_c|l=x"], "{early}");
        assert_eq!(cur.position(), {
            let (other, ..) = per_database(&["d"]);
            let mut p = other.iter().next().unwrap().position();
            p.labels = s
                .iter()
                .find(|x| &*x.key.database == early)
                .unwrap()
                .position()
                .labels;
            Some(p)
        });
        assert!(rest(&e, &s, &mut cur).is_empty(), "{early}");
    }
}

#[test]
fn an_entry_that_is_added_does_not_repeat_what_was_sent() {
    let (mut s, c, d) = per_database(&["a", "b"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
    put(&mut s, &c, &d, "c", &["a", "n"]);
    fail(&mut s, &d, "a");
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_q_c|l=b", "cnpg_q_c|l=n"]);
}

#[test]
fn two_entries_that_are_added_do_not_send_the_same_series() {
    for max_points in [1, 2] {
        let (mut s, c, d) = per_database(&["a", "b", "z"]);
        let mut cur = Cursor::start_after(None);
        let one = encoder(1, 1 << 20);
        assert_eq!(one_point(&one, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
        put(&mut s, &c, &d, "c", &["n"]);
        put(&mut s, &c, &d, "e", &["n", "o"]);
        let e = encoder(max_points, 1 << 20);
        let mut got = Vec::new();
        while !got.contains(&"cnpg_q_c|l=n".to_owned()) {
            let q = e.next_request(&s, &resource(), NOW, &mut cur).unwrap();
            got.extend(point_ids(&decode(&q.body)));
        }
        assert_eq!(got, ["cnpg_q_c|l=b", "cnpg_q_c|l=n"]);
        // Its winner goes: that of "e" is not sent in its place.
        fail(&mut s, &d, "c");
        assert_eq!(rest(&one, &s, &mut cur), ["cnpg_q_c|l=o", "cnpg_q_c|l=z"]);
    }
}

#[test]
fn two_entries_that_are_added_do_not_send_the_same_series_in_one_request() {
    let (mut s, c, d) = per_database(&["a", "z"]);
    let mut cur = Cursor::start_after(None);
    let one = encoder(1, 1 << 20);
    assert_eq!(one_point(&one, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
    put(&mut s, &c, &d, "c", &["n"]);
    put(&mut s, &c, &d, "e", &["n"]);
    let e = encoder(100, 1 << 20);
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_q_c|l=n", "cnpg_q_c|l=z"]);
}

/// The definition `name`, of which each series has these labels and one value
/// of `kind`.
fn labelled(name: &str, labels: &[&str], kind: &str) -> (Compiled, Arc<QueryDef>) {
    let labels: String = labels
        .iter()
        .map(|l| format!("  - {l}: {{usage: LABEL}}\n"))
        .collect();
    let c = built(&format!(
        "{name}:\n  query: q\n  metrics:\n{labels}  - c: {{usage: {kind}}}\n"
    ));
    let d = Arc::new(QueryDef::new(&c));
    (c, d)
}

/// One series in the entry of `db`, with the columns of `labelled`.
fn put_one(s: &mut Snapshot, def: &(Compiled, Arc<QueryDef>), db: &str, labels: &[(&str, &str)]) {
    let names: Vec<&str> = labels.iter().map(|l| l.0).chain(["c"]).collect();
    let row = labels
        .iter()
        .map(|l| Value::Text(l.1))
        .chain([Value::Float(1.0)])
        .collect();
    let r = run(&def.0, &names, &[row]);
    s.hold_and_apply(key("q", db), Arc::clone(&def.1), 10, r);
}

#[test]
fn every_name_keeps_its_kind_during_an_export() {
    let o = labelled("o", &["l"], "COUNTER");
    let counter = labelled("q", &["l"], "COUNTER");
    let gauge = labelled("q", &["l"], "GAUGE");
    let mut s = Snapshot::new(100);
    put_one(&mut s, &o, "a", &[("l", "1")]);
    put_one(&mut s, &counter, "b", &[("l", "x")]);
    put_one(&mut s, &gauge, "c", &[("l", "y")]);
    put_one(&mut s, &o, "z", &[("l", "2")]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_o_c|l=1");
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=x");
    // The kind of the second name is kept as well.
    fail(&mut s, &counter.1, "b");
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_o_c|l=2"]);
}

#[test]
fn a_histogram_is_a_kind_of_its_own() {
    let histogram =
        built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: HISTOGRAM}\n");
    let hd = Arc::new(QueryDef::new(&histogram));
    let o = labelled("o", &["l"], "COUNTER");
    for kind in ["GAUGE", "COUNTER"] {
        let rival = labelled("q", &["l"], kind);
        let mut s = Snapshot::new(100);
        put_one(&mut s, &o, "a", &[("l", "1")]);
        let r = run(
            &histogram,
            &["l", "c", "c_bucket", "c_sum", "c_count"],
            &[vec![
                Value::Text("x"),
                Value::Text("{1}"),
                Value::Text("{2}"),
                Value::Float(1.0),
                Value::Int(2),
            ]],
        );
        s.hold_and_apply(key("q", "b"), Arc::clone(&hd), 10, r);
        put_one(&mut s, &rival, "c", &[("l", "y")]);
        put_one(&mut s, &o, "z", &[("l", "2")]);
        let e = encoder(1, 1 << 20);
        let mut cur = Cursor::start_after(None);
        assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_o_c|l=1");
        assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=x");
        fail(&mut s, &hd, "b");
        assert_eq!(rest(&e, &s, &mut cur), ["cnpg_o_c|l=2"], "{kind}");
    }
}

#[test]
fn attributes_in_another_order_are_the_same_series() {
    let ab = labelled("q", &["a", "b"], "COUNTER");
    let ba = labelled("q", &["b", "a"], "COUNTER");
    let o = labelled("o", &["l"], "COUNTER");
    let mut s = Snapshot::new(100);
    put_one(&mut s, &ab, "a", &[("a", "1"), ("b", "2")]);
    put_one(&mut s, &ba, "b", &[("b", "2"), ("a", "1")]);
    put_one(&mut s, &o, "z", &[("l", "x")]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|a=1,b=2");
    fail(&mut s, &ab.1, "a");
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_o_c|l=x"]);
}

/// The hashes of a name and of its series without labels must differ.
#[test]
fn a_series_without_labels_that_is_added_does_not_stand_for_its_name() {
    let plain = labelled("q", &[], "COUNTER");
    let with = labelled("q", &["l"], "COUNTER");
    let o = labelled("o", &["l"], "COUNTER");
    let mut s = Snapshot::new(100);
    put_one(&mut s, &o, "a", &[("l", "1")]);
    put_one(&mut s, &o, "z", &[("l", "2")]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_o_c|l=1");
    put_one(&mut s, &plain, "b", &[]);
    put_one(&mut s, &with, "c", &[("l", "x")]);
    assert_eq!(
        rest(&e, &s, &mut cur),
        ["cnpg_q_c|", "cnpg_q_c|l=x", "cnpg_o_c|l=2"]
    );
}

#[test]
fn what_is_added_and_remembered_is_limited() {
    let c = built(COUNTER);
    let d = Arc::new(QueryDef::new(&c));
    let mut s = Snapshot::new(3);
    put(&mut s, &c, &d, "a", &["a1", "a2"]);
    put(&mut s, &c, &d, "z", &["z"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a1");
    put(&mut s, &c, &d, "a", &["a2"]);
    put(&mut s, &c, &d, "b", &["b0"]);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a2");
    for b in ["b0", "b1", "b2"] {
        put(&mut s, &c, &d, "b", &[b]);
        let sent = one_point(&e, &s, &mut cur).unwrap();
        assert_eq!(sent, format!("cnpg_q_c|l={b}"));
    }
    // A fourth is more than the snapshot may hold.
    put(&mut s, &c, &d, "b", &["b3"]);
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_q_c|l=z"]);
}

#[test]
fn a_name_keeps_its_kind_during_an_export() {
    let gauge = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: GAUGE}\n");
    let g = Arc::new(QueryDef::new(&gauge));
    let e = encoder(1, 1 << 20);
    // The counter was sent, then goes.
    let (mut s, c, d) = per_database(&["a"]);
    put(&mut s, &gauge, &g, "b", &["b"]);
    let mut cur = Cursor::start_after(None);
    put(&mut s, &c, &d, "a", &["a", "a2"]);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
    fail(&mut s, &d, "a");
    assert!(rest(&e, &s, &mut cur).is_empty());
    assert_eq!(
        rest(&e, &s, &mut Cursor::start_after(None)),
        ["cnpg_q_c|l=b"]
    );
    // A gauge of the name that is added, before and after the counter.
    for db in ["0", "z"] {
        let (mut s, c, d) = per_database(&["a"]);
        put(&mut s, &c, &d, "b", &["b"]);
        let mut cur = Cursor::start_after(None);
        assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=a");
        put(&mut s, &gauge, &g, db, &["g"]);
        fail(&mut s, &d, "a");
        assert_eq!(rest(&e, &s, &mut cur), ["cnpg_q_c|l=b"], "{db}");
    }
}

#[test]
fn a_name_that_is_added_keeps_its_kind_too() {
    let of = |kind: &str| {
        let c = built(&format!(
            "q:\n  query: q\n  metrics:\n  - l: {{usage: LABEL}}\n  - c: {{usage: {kind}}}\n"
        ));
        let d = Arc::new(QueryDef::new(&c));
        (c, d)
    };
    let ((counter, cd), (gauge, gd)) = (of("COUNTER"), of("GAUGE"));
    let other =
        built("other:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n");
    let od = Arc::new(QueryDef::new(&other));
    let mut s = Snapshot::new(100);
    put(&mut s, &other, &od, "a", &["1", "2"]);
    put(&mut s, &other, &od, "z", &["9"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_other_c|l=1");
    put(&mut s, &counter, &cd, "b", &["b"]);
    put(&mut s, &gauge, &gd, "c", &["c"]);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_other_c|l=2");
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=b");
    fail(&mut s, &cd, "b");
    assert_eq!(rest(&e, &s, &mut cur), ["cnpg_other_c|l=9"]);
}

#[test]
fn a_definition_that_numbers_its_metrics_anew_repeats_nothing() {
    let def = |columns: &str| {
        let c = built(&format!(
            "q:\n  query: q\n  metrics:\n  - l: {{usage: LABEL}}\n{columns}"
        ));
        let d = Arc::new(QueryDef::new(&c));
        (c, d)
    };
    let (c1, d1) = def("  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n");
    let (c2, d2) = def("  - g: {usage: GAUGE}\n  - c: {usage: COUNTER}\n");
    let mut s = Snapshot::new(100);
    let apply = |s: &mut Snapshot, c: &Compiled, d: &Arc<QueryDef>, n: &[&str]| {
        let r = run(
            c,
            n,
            &[vec![Value::Text("x"), Value::Float(1.0), Value::Float(1.0)]],
        );
        s.hold_and_apply(key("q", "a"), Arc::clone(d), 10, r);
    };
    apply(&mut s, &c1, &d1, &["l", "c", "g"]);
    let e = encoder(1, 1 << 20);
    let mut cur = Cursor::start_after(None);
    assert_eq!(one_point(&e, &s, &mut cur).unwrap(), "cnpg_q_c|l=x");
    apply(&mut s, &c2, &d2, &["l", "g", "c"]);
    assert!(!rest(&e, &s, &mut cur).contains(&"cnpg_q_c|l=x".to_owned()));
}

#[test]
fn no_attributes_come_twice_in_an_export_whatever_changes() {
    const DATABASES: [&str; 5] = ["a", "b", "c", "d", "e"];
    let kinds = ["COUNTER", "GAUGE"].map(|kind| {
        let c = built(&format!(
            "q:\n  query: q\n  metrics:\n  - l: {{usage: LABEL}}\n  - c: {{usage: {kind}}}\n"
        ));
        let d = Arc::new(QueryDef::new(&c));
        (c, d)
    });
    let mut rng = Lcg(11);
    // Every database has the same labels, so nearly every series is repeated.
    let change = |s: &mut Snapshot, rng: &mut Lcg, db: &str| {
        let (c, d) = &kinds[usize::from(rng.below(6) == 0)];
        match rng.below(5) {
            0 => s.retain(&|k, _| &*k.database != db),
            1 => fail(s, d, db),
            _ => {
                let labels: Vec<String> = (0..10)
                    .filter(|_| rng.below(3) != 0)
                    .map(|i| i.to_string())
                    .collect();
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                put(s, c, d, db, &labels);
            }
        }
    };
    let (mut sent_all, mut kept_all, mut from) = (0, 0, None);
    for round in 0..500 {
        let mut s = Snapshot::new(10_000);
        for db in DATABASES {
            change(&mut s, &mut rng, db);
        }
        let winners = |s: &Snapshot| -> BTreeSet<(Position, bool)> {
            s.iter()
                .map(|x| {
                    (
                        x.position(),
                        x.metric.kind == argus_core::definition::Kind::Gauge,
                    )
                })
                .collect()
        };
        let mut kept = winners(&s);
        let e = encoder(1 + rng.below(4), 1 << 20);
        let mut cur = Cursor::start_after(from.take());
        let mut sent: Vec<String> = Vec::new();
        let mut kinds_sent = BTreeSet::new();
        while let Some(q) = e.next_request(&s, &resource(), NOW, &mut cur) {
            let request = decode(&q.body);
            sent.extend(point_ids(&request));
            for m in &request.resource_metrics[0].scope_metrics[0].metrics {
                kinds_sent.insert(matches!(
                    m.data,
                    Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(
                        _
                    ))
                ));
            }
            for _ in 0..rng.below(3) {
                let db = DATABASES[rng.below(5)];
                change(&mut s, &mut rng, db);
                let now = winners(&s);
                kept.retain(|p| now.contains(p));
            }
        }
        let once: BTreeSet<&String> = sent.iter().collect();
        assert_eq!(once.len(), sent.len(), "round {round}: {sent:?}");
        assert!(
            kinds_sent.len() <= 1,
            "round {round}: a name with two kinds"
        );
        assert!(cur.is_done());
        // What won from the beginning to the end is sent.
        for (p, _) in &kept {
            let l = p.labels.iter().next().unwrap();
            assert!(
                once.contains(&format!("cnpg_q_c|l={l}")),
                "round {round}: {l}"
            );
        }
        kept_all += kept.len();
        sent_all += sent.len();
        from = cur.position();
    }
    assert!(kept_all > 500, "{kept_all}");
    assert!(sent_all > 2000, "{sent_all}");
}

// --- the resource ----------------------------------------------------------

/// The attributes of the resource, as an export sends them.
fn attributes_of(r: &Resource) -> Vec<(String, String)> {
    let s = counters(&["db"], 1, NOW);
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        r,
        &mut Cursor::start_after(None),
    );
    let req = decode(&reqs[0].body);
    req.resource_metrics[0]
        .resource
        .as_ref()
        .unwrap()
        .attributes
        .iter()
        .map(|kv| (kv.key.clone(), text(&kv.value)))
        .collect()
}

fn get(r: &Resource, k: &str) -> Option<String> {
    attributes_of(r)
        .into_iter()
        .find(|(key, _)| key == k)
        .map(|(_, v)| v)
}

fn names(r: &Resource) -> Vec<String> {
    attributes_of(r).into_iter().map(|(k, _)| k).collect()
}

fn pair(k: &str, v: &str) -> (String, String) {
    (k.to_owned(), v.to_owned())
}

#[test]
fn the_resource_of_nothing_is_the_default_service() {
    let r = Resource::new(&ResourceInput::default());
    assert_eq!(
        attributes_of(&r),
        [
            pair("service.name", "postgresql"),
            pair("db.system.name", "postgresql")
        ]
    );
}

#[test]
fn service_name_follows_its_precedence() {
    let mut i = ResourceInput {
        service_name: "guc".into(),
        otel_service_name: "env".into(),
        cluster_name_env: "cnpg".into(),
        cluster_name_setting: "setting".into(),
        ..ResourceInput::default()
    };
    let name = |i: &ResourceInput| get(&Resource::new(i), "service.name").unwrap().to_owned();
    assert_eq!(name(&i), "guc");
    i.service_name.clear();
    assert_eq!(name(&i), "env");
    i.otel_service_name.clear();
    assert_eq!(name(&i), "cnpg");
    i.cluster_name_env.clear();
    assert_eq!(name(&i), "setting");
    i.cluster_name_setting.clear();
    assert_eq!(name(&i), "postgresql");
}

#[test]
fn the_resource_on_cnpg() {
    let i = ResourceInput {
        cluster_name_env: "pg".into(),
        namespace: "db".into(),
        pod_name: "pg-1".into(),
        pod_uid: "uid-1".into(),
        node_name: "node-1".into(),
        host_name: "pg-1".into(),
        port: 5432,
        ..ResourceInput::default()
    };
    let r = Resource::new(&i);
    assert_eq!(
        attributes_of(&r),
        [
            pair("service.name", "pg"),
            pair("service.namespace", "db"),
            pair("service.instance.id", "db.pg-1.postgres"),
            pair("k8s.namespace.name", "db"),
            pair("k8s.pod.name", "pg-1"),
            pair("k8s.pod.uid", "uid-1"),
            pair("k8s.node.name", "node-1"),
            pair("k8s.container.name", "postgres"),
            pair("host.name", "pg-1"),
            pair("db.system.name", "postgresql"),
        ]
    );
}

#[test]
fn the_resource_of_a_self_managed_server() {
    let i = ResourceInput {
        host_name: "db1".into(),
        port: 5433,
        cluster_name_setting: "main".into(),
        ..ResourceInput::default()
    };
    let r = Resource::new(&i);
    assert_eq!(
        attributes_of(&r),
        [
            pair("service.name", "main"),
            pair("service.instance.id", "db1:5433"),
            pair("host.name", "db1"),
            pair("db.system.name", "postgresql"),
        ]
    );
    assert_eq!(get(&r, "k8s.container.name").as_deref(), None);
}

#[test]
fn a_k8s_attribute_is_left_out_when_empty() {
    let i = ResourceInput {
        namespace: "db".into(),
        host_name: "h".into(),
        port: 1,
        ..ResourceInput::default()
    };
    let r = Resource::new(&i);
    assert_eq!(get(&r, "service.namespace").as_deref(), Some("db"));
    assert_eq!(get(&r, "k8s.namespace.name").as_deref(), Some("db"));
    assert_eq!(get(&r, "k8s.pod.name").as_deref(), None);
    assert_eq!(get(&r, "service.instance.id").as_deref(), Some("h:1"));
}

#[test]
fn extra_attributes_are_added_and_cannot_override_the_table() {
    let i = ResourceInput {
        namespace: "db".into(),
        extra_guc: vec![
            pair("team", "a"),
            pair("service.name", "evil"),
            pair("k8s.pod.uid", "evil"),
            pair("host.name", "evil"),
            pair("k8s.container.name", "evil"),
        ],
        extra_env: vec![
            pair("team", "b"),
            pair("env", "prod"),
            pair("db.system.name", "evil"),
            pair("service.namespace", "evil"),
        ],
        ..ResourceInput::default()
    };
    let r = Resource::new(&i);
    assert_eq!(get(&r, "service.name").as_deref(), Some("postgresql"));
    assert_eq!(get(&r, "service.namespace").as_deref(), Some("db"));
    assert_eq!(get(&r, "db.system.name").as_deref(), Some("postgresql"));
    for absent in ["k8s.pod.uid", "host.name", "k8s.container.name"] {
        assert_eq!(get(&r, absent), None, "{absent}");
    }
    // The GUC wins over the environment, and the extras follow the table.
    assert_eq!(get(&r, "team").as_deref(), Some("a"));
    assert_eq!(get(&r, "env").as_deref(), Some("prod"));
    let n = names(&r);
    assert_eq!(&n[n.len() - 2..], ["team", "env"]);
}

#[test]
fn many_extra_attributes_take_linear_time() {
    let time = |n: usize| {
        let extra_guc: Vec<(String, String)> =
            (0..n).map(|i| pair(&format!("key{i}"), "v")).collect();
        let input = ResourceInput {
            extra_env: extra_guc.clone(),
            extra_guc,
            ..ResourceInput::default()
        };
        let runs = (0..3).map(|_| {
            let started = common::thread_cpu();
            let r = Resource::new(&input);
            let took = common::thread_cpu() - started;
            // Each key once, after the two of the table.
            assert_eq!(attributes_of(&r).len(), n + 2);
            took
        });
        runs.min().unwrap()
    };
    let (few, many) = (time(500), time(5000));
    assert!(many < few * 25, "500 attributes {few:?}, 5000 {many:?}");
}

#[test]
fn empty_strings_count_as_not_set() {
    let i = ResourceInput {
        service_name: String::new(),
        otel_service_name: String::new(),
        namespace: String::new(),
        pod_name: String::new(),
        ..ResourceInput::default()
    };
    assert_eq!(attributes_of(&Resource::new(&i)).len(), 2);
}

#[test]
fn the_resource_is_stable() {
    let i = ResourceInput {
        extra_guc: vec![pair("b", "1"), pair("a", "2")],
        ..ResourceInput::default()
    };
    assert_eq!(
        attributes_of(&Resource::new(&i)),
        attributes_of(&Resource::new(&i))
    );
    assert_eq!(&names(&Resource::new(&i))[2..], ["b", "a"]);
}

#[test]
fn parse_attributes() {
    assert_eq!(parse_resource_attributes("").unwrap(), []);
    assert_eq!(parse_resource_attributes("  ").unwrap(), []);
    assert_eq!(
        parse_resource_attributes("a=1,b=two").unwrap(),
        [pair("a", "1"), pair("b", "two")]
    );
    assert_eq!(
        parse_resource_attributes(" a = 1 , b= x y ").unwrap(),
        [pair("a", "1"), pair("b", "x y")]
    );
    assert_eq!(
        parse_resource_attributes("a=%2C%3D%20%C3%A9,b=").unwrap(),
        [pair("a", ",= \u{e9}"), pair("b", "")]
    );
    assert_eq!(
        parse_resource_attributes("a=b=c").unwrap(),
        [pair("a", "b=c")]
    );
    // A two-byte character cut by the chunks of the check.
    let long = format!("a=x{}", "%C3%A9".repeat(40));
    for good in [
        "",
        "  ",
        "a=1,b=two",
        " a = 1 , b= x y ",
        "a=%2C%3D%20%C3%A9,b=",
        "a=b=c",
        &long,
    ] {
        assert!(parse_resource_attributes(good).is_ok(), "{good:?}");
        assert!(resource_attributes_valid(good), "{good:?}");
    }
}

#[test]
fn an_invalid_element_refuses_the_list() {
    for bad in [
        "a", "a=1,b", "=1", " =1", "a=%", "a=%4", "a=%zz", "a=%ff", "a=1,,b=2", "a=1,", ",",
    ] {
        assert!(parse_resource_attributes(bad).is_err(), "{bad:?}");
        assert!(!resource_attributes_valid(bad), "{bad:?}");
    }
    let cut = format!("a={}%C3", "x".repeat(70));
    assert!(parse_resource_attributes(&cut).is_err());
    assert!(!resource_attributes_valid(&cut));
    let e = parse_resource_attributes("a=1,b").unwrap_err();
    assert!(!e.to_string().is_empty());
}

// --- halving ---------------------------------------------------------------

fn halves(r: Halves) -> (Vec<u8>, Vec<u8>) {
    match r {
        Halves::Two(a, b) => (a, b),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_request_of_one_point_or_none_cannot_be_halved() {
    let s = counters(&["a"], 1, 10);
    let reqs = all(
        &encoder(10, 1 << 20),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    assert!(matches!(halve_metrics(&reqs[0].body), Halves::Single));
    assert!(matches!(halve_metrics(&[]), Halves::Single));
    let empty = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics::default()],
    };
    assert!(matches!(
        halve_metrics(&empty.encode_to_vec()),
        Halves::Single
    ));
    assert!(matches!(halve_logs(&[]), Halves::Single));
}

#[test]
fn a_body_that_does_not_decode_is_told_apart() {
    assert!(matches!(
        halve_metrics(&[0xff, 0xff, 0xff]),
        Halves::Undecodable
    ));
    assert!(matches!(
        halve_logs(&[0x0a, 0x05, 0x01]),
        Halves::Undecodable
    ));
}

#[test]
fn halves_of_an_encoded_export_hold_every_point_once() {
    let s = mixed();
    let reqs = all(
        &encoder(2000, 1 << 24),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let whole = decode(&reqs[0].body);
    let (a, b) = halves(halve_metrics(&reqs[0].body));
    let (a, b) = (decode(&a), decode(&b));
    let (pa, pb) = (point_ids(&a), point_ids(&b));
    assert_eq!((pa.len(), pb.len()), (2, 2));
    let joined: Vec<String> = pa.into_iter().chain(pb).collect();
    assert_eq!(joined, point_ids(&whole));
    // Resource, scope and metric metadata stay.
    for half in [&a, &b] {
        let rm = &half.resource_metrics[0];
        assert_eq!(rm.resource, whole.resource_metrics[0].resource);
        assert_eq!(
            rm.scope_metrics[0].scope,
            whole.resource_metrics[0].scope_metrics[0].scope
        );
    }
    let sum_a = first_metrics(&a)
        .iter()
        .find(|m| m.name == "cnpg_q_c")
        .unwrap();
    assert_eq!(sum_a.description, "a counter");
    assert!(
        matches!(&sum_a.data, Some(Data::Sum(s)) if s.is_monotonic && s.aggregation_temporality == 2)
    );
}

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.to_owned())),
        }),
        key_strindex: 0,
    }
}

fn number_point(l: &str) -> NumberDataPoint {
    NumberDataPoint {
        attributes: vec![kv("l", l)],
        time_unix_nano: 1,
        value: Some(number_data_point::Value::AsInt(1)),
        ..NumberDataPoint::default()
    }
}

fn histogram_point(l: &str) -> HistogramDataPoint {
    HistogramDataPoint {
        attributes: vec![kv("l", l)],
        count: 1,
        sum: Some(1.0),
        bucket_counts: vec![1],
        ..HistogramDataPoint::default()
    }
}

/// Two resources, two scopes, every kind of data and an empty metric.
fn handmade() -> ExportMetricsServiceRequest {
    let sum = |names: &[&str]| Metric {
        name: "s".into(),
        description: "sum".into(),
        unit: "1".into(),
        data: Some(Data::Sum(Sum {
            data_points: names.iter().map(|n| number_point(n)).collect(),
            aggregation_temporality: 1,
            is_monotonic: false,
        })),
        ..Metric::default()
    };
    let scope = |ms: Vec<Metric>, n: &str| ScopeMetrics {
        scope: Some(
            opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                name: n.into(),
                ..Default::default()
            },
        ),
        metrics: ms,
        schema_url: "u".into(),
    };
    let gauge = Metric {
        name: "g".into(),
        data: Some(Data::Gauge(Gauge {
            data_points: ["g1", "g2", "g3"].iter().map(|n| number_point(n)).collect(),
        })),
        ..Metric::default()
    };
    let hist = Metric {
        name: "h".into(),
        data: Some(Data::Histogram(Histogram {
            data_points: ["h1", "h2"].iter().map(|n| histogram_point(n)).collect(),
            aggregation_temporality: 2,
        })),
        ..Metric::default()
    };
    let empty = Metric {
        name: "empty".into(),
        ..Metric::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![
            ResourceMetrics {
                resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                    attributes: vec![kv("r", "1")],
                    ..Default::default()
                }),
                scope_metrics: vec![
                    scope(vec![sum(&["s1", "s2"]), gauge, empty], "one"),
                    scope(vec![hist], "two"),
                ],
                schema_url: "r".into(),
            },
            ResourceMetrics {
                resource: None,
                scope_metrics: vec![scope(vec![sum(&["s3"])], "three")],
                schema_url: String::new(),
            },
        ],
    }
}

#[test]
fn every_kind_of_point_is_halved_without_loss_down_to_one() {
    let whole = handmade();
    let expected = point_ids(&whole);
    assert_eq!(expected.len(), 8);
    let mut out = Vec::new();
    let mut stack = vec![whole.encode_to_vec()];
    // The caller's recursion: the first half before the second.
    while let Some(body) = stack.pop() {
        match halve_metrics(&body) {
            Halves::Two(a, b) => {
                let (da, db) = (decode(&a), decode(&b));
                assert!(!point_ids(&da).is_empty() && !point_ids(&db).is_empty());
                stack.push(b);
                stack.push(a);
            }
            Halves::Single => out.extend(point_ids(&decode(&body))),
            Halves::Undecodable => panic!("undecodable"),
        }
    }
    assert_eq!(out, expected);
}

#[test]
fn halving_keeps_metadata_of_every_level() {
    let (a, b) = halves(halve_metrics(&handmade().encode_to_vec()));
    let (a, b) = (decode(&a), decode(&b));
    // Four points each: s1 s2 g1 g2 | g3 h1 h2 s3.
    assert_eq!(point_ids(&a).len(), 4);
    let m = &a.resource_metrics[0].scope_metrics[0].metrics;
    assert_eq!(m[0].description, "sum");
    assert_eq!(m[0].unit, "1");
    assert!(
        matches!(&m[0].data, Some(Data::Sum(s)) if !s.is_monotonic && s.aggregation_temporality == 1)
    );
    assert_eq!(a.resource_metrics[0].schema_url, "r");
    assert_eq!(a.resource_metrics[0].scope_metrics[0].schema_url, "u");
    // The gauge is split across the halves, and the empty metric is gone.
    let names_b: Vec<&str> = b.resource_metrics[0].scope_metrics[0]
        .metrics
        .iter()
        .map(|m| m.name.as_str())
        .collect();
    assert_eq!(names_b, ["g"]);
    assert_eq!(b.resource_metrics.len(), 2);
    assert_eq!(b.resource_metrics[1].resource, None);
}

#[test]
fn an_odd_number_of_points_gives_the_smaller_half_first() {
    let s = counters(&["a"], 5, 10);
    let reqs = all(
        &encoder(10, 1 << 20),
        &s,
        &resource(),
        &mut Cursor::start_after(None),
    );
    let (a, b) = halves(halve_metrics(&reqs[0].body));
    assert_eq!(point_ids(&decode(&a)).len(), 2);
    assert_eq!(point_ids(&decode(&b)).len(), 3);
}

fn record(n: u32) -> LogRecord {
    LogRecord {
        time_unix_nano: u64::from(n),
        body: Some(AnyValue {
            value: Some(any_value::Value::StringValue(format!("r{n}"))),
        }),
        attributes: vec![kv("n", &n.to_string())],
        ..LogRecord::default()
    }
}

fn bodies(req: &ExportLogsServiceRequest) -> Vec<u64> {
    req.resource_logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .flat_map(|s| &s.log_records)
        .map(|r| r.time_unix_nano)
        .collect()
}

#[test]
fn logs_are_halved_without_loss() {
    let req = ExportLogsServiceRequest {
        resource_logs: vec![
            ResourceLogs {
                resource: None,
                scope_logs: vec![
                    ScopeLogs {
                        scope: None,
                        log_records: vec![record(1), record(2), record(3)],
                        schema_url: "s".into(),
                    },
                    ScopeLogs {
                        scope: None,
                        log_records: vec![record(4)],
                        schema_url: String::new(),
                    },
                ],
                schema_url: "r".into(),
            },
            ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![record(5)],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            },
        ],
    };
    let (a, b) = halves(halve_logs(&req.encode_to_vec()));
    let (a, b) = (
        ExportLogsServiceRequest::decode(a.as_slice()).unwrap(),
        ExportLogsServiceRequest::decode(b.as_slice()).unwrap(),
    );
    assert_eq!(bodies(&a), [1, 2]);
    assert_eq!(bodies(&b), [3, 4, 5]);
    assert_eq!(a.resource_logs[0].schema_url, "r");
    assert_eq!(a.resource_logs[0].scope_logs[0].schema_url, "s");
    assert_eq!(a.resource_logs[0].scope_logs[0].log_records[0], record(1));
    let one = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![record(1)],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    assert!(matches!(halve_logs(&one.encode_to_vec()), Halves::Single));
}
