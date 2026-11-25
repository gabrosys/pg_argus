//! Tests of labels and scalar values (design sections 6.2, 6.3 and 4.3)
//! against the samples of CNPG's `computeMetrics`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::BTreeMap;

use argus_core::convert::{ResultPlan, RowError, SampleError, labels, number};
use argus_core::definition::{CompileOptions, Compiled, Kind, Role, compile, parse_file};
use argus_core::value::Value;
use serde_json::Value as Json;

const SAMPLES: &str = include_str!("fixtures/samples.json");

fn options() -> CompileOptions {
    CompileOptions {
        prefix: "cnpg".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    }
}

fn built(yaml: &str) -> Compiled {
    let file = parse_file(yaml.as_bytes()).unwrap();
    let (key, q) = file.queries.into_iter().next().unwrap();
    compile(&key, &q, &options()).unwrap()
}

fn column<'a>(c: &'a Compiled, name: &str) -> &'a argus_core::definition::CompiledColumn {
    c.columns.iter().find(|m| &*m.name == name).unwrap()
}

fn label_values(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
) -> Result<Vec<String>, RowError> {
    labels(c, columns, row, 1024).map(|l| l.iter().map(str::to_owned).collect())
}

const TWO_LABELS: &str = "q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n";

#[test]
fn labels_follow_names() {
    let c = built(TWO_LABELS);
    let row = [Value::Text("B-val"), Value::Text("A-val"), Value::Int(1)];
    let got = labels(&c, &["b", "a", "v"], &row, 1024).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got.get(0), Some("A-val"));
    assert_eq!(got.get(1), Some("B-val"));
    assert_eq!(got.get(2), None);
    assert_eq!(got.iter().collect::<Vec<_>>(), ["A-val", "B-val"]);
}

#[test]
fn no_labels_gives_an_empty_set() {
    let c = built("q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n");
    let got = labels(&c, &["v"], &[Value::Int(1)], 1024).unwrap();
    assert!(got.is_empty());
    assert_eq!(got.iter().count(), 0);
}

#[test]
fn label_length_limit_counts_bytes() {
    let c = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    let ok = "x".repeat(1024);
    let long = "x".repeat(1025);
    let row = |v| [v, Value::Int(1)];
    assert!(labels(&c, &["l", "v"], &row(Value::Text(&ok)), 1024).is_ok());
    assert_eq!(
        labels(&c, &["l", "v"], &row(Value::Text(&long)), 1024).unwrap_err(),
        RowError::LabelTooLong
    );
    assert!(labels(&c, &["l", "v"], &row(Value::Bytes(ok.as_bytes())), 1024).is_ok());
    assert_eq!(
        labels(&c, &["l", "v"], &row(Value::Bytes(long.as_bytes())), 1024).unwrap_err(),
        RowError::LabelTooLong
    );
    // Two bytes per character: 513 characters are 1026 bytes.
    let wide = "é".repeat(513);
    assert_eq!(
        labels(&c, &["l", "v"], &row(Value::Text(&wide)), 1024).unwrap_err(),
        RowError::LabelTooLong
    );
    assert_eq!(
        labels(&c, &["l", "v"], &row(Value::Int(12345)), 4).unwrap_err(),
        RowError::LabelTooLong
    );
    assert!(labels(&c, &["l", "v"], &row(Value::Int(1234)), 4).is_ok());
}

#[test]
fn label_text_by_kind() {
    let c = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    let text = |v| label_values(&c, &["l", "v"], &[v, Value::Int(0)]).unwrap();
    assert_eq!(text(Value::Null), [""]);
    assert_eq!(text(Value::Int(-42)), ["-42"]);
    assert_eq!(text(Value::Int(i64::MIN)), ["-9223372036854775808"]);
    assert_eq!(text(Value::Float(1_000_000.0)), ["1e+06"]);
    assert_eq!(text(Value::Float(0.5)), ["0.5"]);
    assert_eq!(text(Value::Float(f64::NAN)), ["NaN"]);
    assert_eq!(text(Value::Float(f64::NEG_INFINITY)), ["-Inf"]);
    assert_eq!(text(Value::Bool(true)), ["true"]);
    assert_eq!(text(Value::Bool(false)), ["false"]);
    assert_eq!(text(Value::UnixSeconds(-5)), ["-5"]);
    assert_eq!(text(Value::Text("é")), ["é"]);
    assert_eq!(text(Value::Bytes("é".as_bytes())), ["é"]);
    assert_eq!(text(Value::Text("")), [""]);
}

#[test]
fn label_bytes_that_are_not_utf8_drop_the_row() {
    let c = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    assert_eq!(
        label_values(&c, &["l", "v"], &[Value::Bytes(&[0xff]), Value::Int(1)]).unwrap_err(),
        RowError::Label
    );
}

#[test]
fn missing_label_column() {
    let c = built(TWO_LABELS);
    let row = [Value::Text("x"), Value::Int(1)];
    assert_eq!(
        label_values(&c, &["a", "v"], &row).unwrap_err(),
        RowError::MissingLabel
    );
}

#[test]
fn repeated_label_column_is_a_label_error() {
    let c = built(TWO_LABELS);
    let row = [Value::Text("x"), Value::Text("y"), Value::Int(1)];
    assert_eq!(
        label_values(&c, &["a", "a", "v"], &row).unwrap_err(),
        RowError::Label
    );
    // Also when another label is missing: the repeat is the reported reason.
    assert_eq!(
        label_values(&c, &["b", "b", "v"], &row).unwrap_err(),
        RowError::Label
    );
}

#[test]
fn a_label_name_taken_over_by_a_value_column_is_missing() {
    let c = built("q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - a: {usage: GAUGE}\n");
    assert_eq!(c.labels, ["a"]);
    assert_eq!(
        label_values(&c, &["a"], &[Value::Int(1)]).unwrap_err(),
        RowError::MissingLabel
    );
    let c = built(
        "q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - a: {usage: DISCARD}\n  - v: {usage: GAUGE}\n",
    );
    assert_eq!(
        label_values(&c, &["a", "v"], &[Value::Int(1), Value::Int(1)]).unwrap_err(),
        RowError::MissingLabel
    );
}

#[test]
fn shadowed_and_repeated_columns() {
    // `a` is taken over by a gauge and `b` is repeated: the repeat is
    // reported, whatever the order of the labels.
    let c = built(
        "q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - a: {usage: GAUGE}\n",
    );
    let row = [Value::Int(1), Value::Text("x"), Value::Text("y")];
    assert_eq!(
        label_values(&c, &["a", "b", "b"], &row).unwrap_err(),
        RowError::Label
    );
    // `a` is both shadowed and repeated: the shadow makes it missing.
    assert_eq!(
        label_values(&c, &["a", "a", "b"], &row).unwrap_err(),
        RowError::MissingLabel
    );
}

#[test]
fn nul_in_a_label_is_kept() {
    let c = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    let row = [Value::Text("a\0b"), Value::Int(1)];
    assert_eq!(label_values(&c, &["l", "v"], &row).unwrap(), ["a\0b"]);
    let row = [Value::Bytes(b"\0"), Value::Int(1)];
    assert_eq!(label_values(&c, &["l", "v"], &row).unwrap(), ["\0"]);
}

#[test]
fn a_huge_value_is_refused() {
    let c = built("q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    let big = "x".repeat(16 << 20);
    let plan = ResultPlan::new(&c, &["l", "v"]);
    assert_eq!(
        plan.labels(&[Value::Text(&big), Value::Int(1)], 1024)
            .unwrap_err(),
        RowError::LabelTooLong
    );
}

#[test]
fn a_plan_serves_many_rows_and_resolves_columns() {
    let c = built(TWO_LABELS);
    let plan = ResultPlan::new(&c, &["b", "z", "a", "v", "v"]);
    fn row<'a>(b: &'a str, a: &'a str) -> [Value<'a>; 5] {
        [
            Value::Text(b),
            Value::Null,
            Value::Text(a),
            Value::Int(1),
            Value::Int(2),
        ]
    }
    for i in 0..3 {
        let (b, a) = (format!("b{i}"), format!("a{i}"));
        let got = plan.labels(&row(&b, &a), 1024).unwrap();
        assert_eq!(got.iter().collect::<Vec<_>>(), [a.as_str(), b.as_str()]);
    }
    assert_eq!(plan.column(0).unwrap().role, Role::Label);
    assert!(plan.column(1).is_none());
    assert_eq!(plan.column(3).unwrap().name.as_ref(), "v");
    assert_eq!(plan.column(4).unwrap().name.as_ref(), "v");
    assert!(plan.column(5).is_none());
    // The verdict on the result is the same for every row.
    let bad = ResultPlan::new(&c, &["a", "v"]);
    assert_eq!(
        bad.labels(&[Value::Null, Value::Null], 1024).unwrap_err(),
        RowError::MissingLabel
    );
    // A row shorter than the result.
    assert_eq!(
        plan.labels(&[Value::Text("x")], 1024).unwrap_err(),
        RowError::MissingLabel
    );
}

#[test]
fn a_label_set_hashes() {
    let c = built(TWO_LABELS);
    let row = [Value::Text("B"), Value::Text("A"), Value::Int(1)];
    let one = labels(&c, &["b", "a", "v"], &row, 1024).unwrap();
    let two = labels(&c, &["b", "a", "v"], &row, 1024).unwrap();
    let set: std::collections::HashSet<_> = [one, two].into_iter().collect();
    assert_eq!(set.len(), 1);
}

#[test]
fn a_repeated_value_column_is_not_a_label_problem() {
    let c = built("q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - v: {usage: GAUGE}\n");
    let row = [Value::Text("x"), Value::Int(1), Value::Int(2)];
    assert_eq!(label_values(&c, &["a", "v", "v"], &row).unwrap(), ["x"]);
}

#[test]
fn a_short_row_has_no_label() {
    let c = built(TWO_LABELS);
    assert_eq!(
        label_values(&c, &["a", "b", "v"], &[Value::Text("x")]).unwrap_err(),
        RowError::MissingLabel
    );
}

const ALL_USAGES: &str = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n  - m: {usage: MAPPEDMETRIC, metric_mapping: {x: 1.5, '': 7}}\n  - d: {usage: DURATION}\n  - z: {usage: DISCARD}\n";

#[test]
fn counter_and_gauge_convert_as_cnpg() {
    let c = built(ALL_USAGES);
    for name in ["c", "g"] {
        let m = column(&c, name);
        let n = |v| number(m, &v);
        assert_eq!(n(Value::Int(-3)), Ok(-3.0));
        assert_eq!(n(Value::Float(2.5)), Ok(2.5));
        assert_eq!(n(Value::Bool(true)), Ok(1.0));
        assert_eq!(n(Value::Bool(false)), Ok(0.0));
        assert_eq!(n(Value::UnixSeconds(1_700_000_000)), Ok(1_700_000_000.0));
        assert_eq!(n(Value::Text("1e3")), Ok(1000.0));
        assert_eq!(n(Value::Text("0x1p-2")), Ok(0.25));
        assert_eq!(n(Value::Bytes(b"12")), Ok(12.0));
        assert_eq!(n(Value::Text("abc")), Err(SampleError::Conversion));
        assert_eq!(n(Value::Text("")), Err(SampleError::Conversion));
        assert_eq!(n(Value::Bytes(b"abc")), Err(SampleError::Conversion));
        assert_eq!(n(Value::Bytes(&[0xff])), Err(SampleError::Conversion));
        let null = n(Value::Null).unwrap();
        assert!(null.is_nan());
        assert_eq!(null.to_bits(), 0x7ff8_0000_0000_0001);
    }
}

#[test]
fn mapped_metric_takes_text_only() {
    let c = built(ALL_USAGES);
    let m = column(&c, "m");
    assert_eq!(number(m, &Value::Text("x")), Ok(1.5));
    assert_eq!(number(m, &Value::Text("")), Ok(7.0));
    assert_eq!(number(m, &Value::Text("y")), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Bytes(b"x")), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Int(1)), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Null), Err(SampleError::Conversion));
}

#[test]
fn duration_takes_text_or_bytes() {
    let c = built(ALL_USAGES);
    let m = column(&c, "d");
    assert_eq!(number(m, &Value::Text("1h2m3.5s")), Ok(3_723_500.0));
    assert_eq!(number(m, &Value::Bytes(b"1500us")), Ok(1.0));
    assert_eq!(number(m, &Value::Text("0")), Ok(0.0));
    assert_eq!(number(m, &Value::Text("-1")), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Text("1")), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Text("abc")), Err(SampleError::Conversion));
    assert_eq!(
        number(m, &Value::Bytes(&[0xff])),
        Err(SampleError::Conversion)
    );
    assert_eq!(number(m, &Value::Int(5)), Err(SampleError::Conversion));
    assert_eq!(number(m, &Value::Null), Err(SampleError::Conversion));
}

#[test]
fn columns_without_a_number_give_no_sample() {
    let c = built(ALL_USAGES);
    for name in ["l", "z"] {
        assert_eq!(
            number(column(&c, name), &Value::Int(1)),
            Err(SampleError::Conversion)
        );
    }
}

// --- the samples of CNPG -------------------------------------------------

/// A value of `samples.json`, owning its text.
enum Owned {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Unix(i64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Owned {
    fn as_value(&self) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Int(i) => Value::Int(*i),
            Self::Float(f) => Value::Float(*f),
            Self::Bool(b) => Value::Bool(*b),
            Self::Unix(s) => Value::UnixSeconds(*s),
            Self::Text(s) => Value::Text(s),
            Self::Bytes(b) => Value::Bytes(b),
        }
    }
}

fn base64(text: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let (mut acc, mut bits) = (0_u32, 0);
    for b in text.bytes().filter(|b| *b != b'=') {
        let d = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("not base64: {text}"),
        };
        acc = (acc << 6) | u32::from(d);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(u8::try_from((acc >> bits) & 0xff).unwrap());
        }
    }
    out
}

/// The bytes of a string of `samples.json`: text, or `{"base64": ...}`.
fn raw(v: &Json) -> Vec<u8> {
    match v.as_str() {
        Some(s) => s.as_bytes().to_vec(),
        None => base64(v["base64"].as_str().unwrap()),
    }
}

fn bits(hex: &Json) -> f64 {
    f64::from_bits(u64::from_str_radix(hex.as_str().unwrap(), 16).unwrap())
}

/// A Go `string` that is not UTF-8 reaches the converters as bytes: the host
/// checks the encoding before it makes a `Value::Text`.
fn owned(v: &Json) -> Owned {
    if v.is_null() {
        return Owned::Null;
    }
    let (tag, inner) = v.as_object().unwrap().iter().next().unwrap();
    match tag.as_str() {
        "int64" => Owned::Int(inner.as_i64().unwrap()),
        "float64" => Owned::Float(bits(inner)),
        "bool" => Owned::Bool(inner.as_bool().unwrap()),
        "time" => Owned::Unix(inner[0].as_i64().unwrap()),
        "string" => match String::from_utf8(raw(inner)) {
            Ok(s) => Owned::Text(s),
            Err(e) => Owned::Bytes(e.into_bytes()),
        },
        "bytes" => Owned::Bytes(raw(inner)),
        other => panic!("unknown Go type {other}"),
    }
}

/// One exported sample: the metric, its instrument, its labels sorted by
/// name, and the bits of its value.
type Series = (String, &'static str, Vec<(String, String)>, u64);

fn expected(sample: &Json) -> Vec<Series> {
    let mut out = Vec::new();
    for m in sample["metrics"].as_array().unwrap() {
        let kind = match m["type"].as_str().unwrap() {
            "counter" => "counter",
            "gauge" => "gauge",
            _ => continue,
        };
        let mut l: Vec<(String, String)> = m["labels"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    String::from_utf8(raw(&p[0])).unwrap(),
                    String::from_utf8(raw(&p[1])).unwrap(),
                )
            })
            .collect();
        l.sort();
        out.push((
            m["name"].as_str().unwrap().to_owned(),
            kind,
            l,
            bits(&m["value"]).to_bits(),
        ));
    }
    out.sort();
    out
}

/// What the converters make of the rows: the series of the value columns,
/// and the reasons why rows and samples were dropped.
fn replay(c: &Compiled, sample: &Json, drops: &mut Drops) -> Vec<Series> {
    let names: Vec<&str> = sample["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_str().unwrap())
        .collect();
    let plan = ResultPlan::new(c, &names);
    let mut out = Vec::new();
    for row in sample["rows"].as_array().unwrap() {
        let cells: Vec<Owned> = row.as_array().unwrap().iter().map(owned).collect();
        let values: Vec<Value<'_>> = cells.iter().map(Owned::as_value).collect();
        // CNPG has no limit; the limit has its own tests.
        let set = match plan.labels(&values, usize::MAX) {
            Ok(set) => set,
            Err(e) => {
                drops.rows.push(e);
                continue;
            }
        };
        let mut pairs: Vec<(String, String)> = c
            .labels
            .iter()
            .zip(set.iter())
            .map(|(n, v)| (n.clone(), v.to_owned()))
            .collect();
        assert_eq!(pairs.len(), c.labels.len());
        pairs.sort();
        for (i, value) in values.iter().enumerate() {
            let Some(m) = plan.column(i) else { continue };
            let Role::Value(n) = m.role else { continue };
            let def = &c.metrics[n as usize];
            let kind = match def.kind {
                Kind::Counter => "counter",
                Kind::Gauge => "gauge",
                Kind::Histogram => panic!("a histogram has no value column"),
            };
            match number(m, value) {
                Ok(f) => out.push((def.name.clone(), kind, pairs.clone(), f.to_bits())),
                Err(e) => drops.samples.push(e),
            }
        }
    }
    out.sort();
    out
}

#[derive(Default)]
struct Drops {
    rows: Vec<RowError>,
    samples: Vec<SampleError>,
}

/// How a sample may differ from CNPG, and why.
#[derive(Clone, Copy)]
enum Why {
    /// CNPG pairs the label values with the names by position, and the
    /// result lists the label columns in another order than the mapping, so
    /// each label gets another column's value. Design 6.3 pairs by name. The
    /// series match once the values of a series are compared as a set.
    Swapped,
    /// The result repeats a label column. CNPG's label count still matches
    /// by position and it exports the row; design 6.3 drops it (`label`).
    RepeatedColumn,
    /// `metrics_mapping` is read here (design 6.2) and not by CNPG.
    MetricsMappingKey,
}

const EXCEPTIONS: &[(&str, Why)] = &[
    ("label/order_differs", Why::Swapped),
    ("label/order_differs_three", Why::Swapped),
    ("label/repeated_column", Why::RepeatedColumn),
    ("usage/mapped_metrics_mapping", Why::MetricsMappingKey),
];

/// Series with the label values of each compared as a sorted set.
type Unpaired = (String, &'static str, Vec<String>, Vec<String>, u64);

fn unpaired(series: &[Series]) -> Vec<Unpaired> {
    let mut out: Vec<_> = series
        .iter()
        .map(|(n, k, l, v)| {
            let names = l.iter().map(|p| p.0.clone()).collect();
            let mut values: Vec<String> = l.iter().map(|p| p.1.clone()).collect();
            values.sort();
            (n.clone(), *k, names, values, *v)
        })
        .collect();
    out.sort();
    out
}

/// Whether `got` differs from `want` only as `why` says.
fn explained(why: Why, got: &[Series], want: &[Series], drops: &Drops) -> bool {
    match why {
        Why::Swapped => unpaired(got) == unpaired(want),
        Why::RepeatedColumn => {
            let pairs = |a: &str, b: &str| {
                vec![
                    ("a".to_owned(), a.to_owned()),
                    ("b".to_owned(), b.to_owned()),
                ]
            };
            let one = (
                "cnpg_q_v".to_owned(),
                "gauge",
                pairs("x", "y"),
                1.0_f64.to_bits(),
            );
            got.is_empty() && drops.rows == [RowError::Label] && want == [one]
        }
        Why::MetricsMappingKey => {
            let one = (
                "cnpg_q_m".to_owned(),
                "gauge",
                Vec::new(),
                1.0_f64.to_bits(),
            );
            want.is_empty() && got == [one]
        }
    }
}

/// `(compared, skipped, predicate did not let the query run, rows)`.
/// Skipped: a refused file, an error of the run, a query that is disabled or
/// has another number of columns than the result.
const COUNTS: (usize, usize, usize, usize) = (526, 69, 19, 3774);

/// Whether CNPG runs the query: there is no predicate, or its first row has a
/// true value (`sql.NullBool`, which converts as `driver.Bool`). A predicate
/// that fails is an error of the run, and the sample is skipped before.
fn query_runs(predicate: &Json) -> bool {
    if predicate.is_null() {
        return true;
    }
    let rows = predicate["rows"].as_array().unwrap();
    if predicate["columns"].as_array().unwrap().len() != 1 {
        return false;
    }
    let Some(first) = rows.first() else {
        return false;
    };
    match owned(&first[0]) {
        Owned::Bool(b) => b,
        Owned::Int(i) => i == 1,
        Owned::Text(t) => argus_core::gotext::parse_bool(&t) == Some(true),
        Owned::Bytes(b) => {
            std::str::from_utf8(&b)
                .ok()
                .and_then(argus_core::gotext::parse_bool)
                == Some(true)
        }
        _ => false,
    }
}

#[test]
fn every_scalar_sample_matches_cnpg() {
    let samples: Json = serde_json::from_str(SAMPLES).unwrap();
    let (mut compared, mut skipped, mut no_run, mut rows) = (0, 0, 0, 0);
    let mut problems = Vec::new();
    let mut seen_exceptions = BTreeMap::new();
    for sample in samples.as_array().unwrap() {
        let name = sample["name"].as_str().unwrap();
        let (Some(yaml), true, true) = (
            sample["yaml"].as_str(),
            sample["decode_errors"].is_null(),
            sample["error"].is_null(),
        ) else {
            skipped += 1;
            continue;
        };
        if !query_runs(&sample["predicate"]) {
            no_run += 1;
            continue;
        }
        let Ok(file) = parse_file(yaml.as_bytes()) else {
            skipped += 1;
            continue;
        };
        let Some((key, q)) = file.queries.into_iter().next() else {
            skipped += 1;
            continue;
        };
        let Ok(c) = compile(&key, &q, &options()) else {
            skipped += 1;
            continue;
        };
        if sample["columns"].as_array().unwrap().len() != c.expected_columns {
            skipped += 1;
            continue;
        }
        let mut drops = Drops::default();
        let got = replay(&c, sample, &mut drops);
        let want = expected(sample);
        compared += 1;
        rows += sample["rows"].as_array().unwrap().len();
        if got == want {
            continue;
        }
        match EXCEPTIONS.iter().find(|(n, _)| *n == name) {
            Some((n, why)) if explained(*why, &got, &want, &drops) => {
                seen_exceptions.insert(*n, ());
            }
            _ => problems.push(format!("{name}:\n  got  {got:?}\n  want {want:?}")),
        }
    }
    assert!(
        problems.is_empty(),
        "{} problems:\n{}",
        problems.len(),
        problems.join("\n")
    );
    let unseen: Vec<_> = EXCEPTIONS
        .iter()
        .filter(|(n, _)| !seen_exceptions.contains_key(n))
        .map(|(n, _)| *n)
        .collect();
    assert!(unseen.is_empty(), "exceptions not needed: {unseen:?}");
    eprintln!("compared {compared}, skipped {skipped}, predicate {no_run}, rows {rows}");
    assert_eq!((compared, skipped, no_run, rows), COUNTS);
}
