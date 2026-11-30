//! Tests of labels and scalar values (design sections 6.2, 6.3 and 4.3).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use argus_core::convert::{LabelSet, ResultPlan, RowError, SampleError, number};
use argus_core::definition::{Compiled, Role};
use argus_core::value::Value;

mod common;

use common::built;

/// The labels of a row, as the plan of its columns gives them.
fn labels(
    c: &Compiled,
    columns: &[&str],
    row: &[Value<'_>],
    max_len: usize,
) -> Result<LabelSet, RowError> {
    ResultPlan::new(c, columns).labels(row, max_len)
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

#[test]
fn a_label_set_is_made_of_strings() {
    let set = LabelSet::new(["a", "", "è"]);
    assert_eq!(set.iter().collect::<Vec<_>>(), ["a", "", "è"]);
    assert_eq!((set.len(), set.is_empty()), (3, false));
    assert!(LabelSet::new(Vec::<String>::new()).is_empty());
    // As a row gives it, and told apart by where the values end.
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: LABEL}\n  - g: {usage: GAUGE}\n",
    );
    let row = [Value::Text("ab"), Value::Text("c"), Value::Int(1)];
    let of_row = labels(&c, &["l", "m", "g"], &row, 10).unwrap();
    assert_eq!(of_row, LabelSet::new(["ab", "c"]));
    assert_ne!(of_row, LabelSet::new(["a", "bc"]));
    assert!(of_row > LabelSet::new(["a", "bc"]));
    assert!(of_row < LabelSet::new(["ab", "c", ""]));
}
