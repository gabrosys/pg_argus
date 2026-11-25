//! Tests of array text and histograms (design section 6.3), and of every
//! histogram sample of CNPG's `computeMetrics`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use argus_core::convert::array::{ArrayError, parse_array};
use argus_core::convert::histogram::{
    HistogramValue, MAX_BOUNDS, histogram, row_histograms, row_histograms_why,
};
use argus_core::convert::{SampleError, labels};
use argus_core::definition::{CompileOptions, Compiled, Kind, compile, parse_file};
use argus_core::value::Value;
use serde_json::Value as Json;

const SAMPLES: &str = include_str!("fixtures/samples.json");

// --- array text ----------------------------------------------------------

fn elements(src: &str) -> Result<Vec<Option<String>>, ArrayError> {
    parse_array(src, 1 << 20).map(|v| v.into_iter().map(|e| e.map(Cow::into_owned)).collect())
}

fn some(items: &[&str]) -> Result<Vec<Option<String>>, ArrayError> {
    Ok(items.iter().map(|s| Some((*s).to_owned())).collect())
}

#[test]
fn arrays_split_into_elements() {
    assert_eq!(elements("{}"), some(&[]));
    assert_eq!(elements("{{}}"), some(&[]));
    assert_eq!(elements("{{{}}}"), some(&[]));
    assert_eq!(elements("{1,2}"), some(&["1", "2"]));
    assert_eq!(elements("{1}"), some(&["1"]));
    // Unquoted text runs to the next comma or brace, blanks included.
    assert_eq!(elements("{ a ,b c}"), some(&[" a ", "b c"]));
    assert_eq!(elements("{a\"b,c\\d}"), some(&["a\"b", "c\\d"]));
    // A quoted element has escapes and may hold delimiters.
    assert_eq!(
        elements(r#"{"a b","c\"d","e\\f","g,h","{i}"}"#),
        some(&["a b", "c\"d", "e\\f", "g,h", "{i}"])
    );
    assert_eq!(elements(r#"{"\é","日本"}"#), some(&["é", "日本"]));
    assert_eq!(elements(r#"{""}"#), some(&[""]));
    assert_eq!(elements(r#"{"",""}"#), some(&["", ""]));
    // Only the bare word NULL is a NULL.
    assert_eq!(
        elements(r#"{NULL,"NULL",null,Null}"#),
        Ok(vec![
            None,
            Some("NULL".to_owned()),
            Some("null".to_owned()),
            Some("Null".to_owned())
        ])
    );
}

#[test]
fn arrays_without_escapes_borrow() {
    let got = parse_array(r#"{a,"b",c\d}"#, 8).unwrap();
    assert!(matches!(got[0], Some(Cow::Borrowed("a"))));
    assert!(matches!(got[1], Some(Cow::Borrowed("b"))));
    assert!(matches!(got[2], Some(Cow::Borrowed("c\\d"))));
    let got = parse_array(r#"{"b\"c"}"#, 8).unwrap();
    assert!(matches!(got[0], Some(Cow::Owned(_))));
}

#[test]
fn malformed_arrays_are_refused() {
    for src in [
        "",
        " ",
        "1",
        "{",
        "}",
        "{1,2",
        "1,2}",
        "{1,}",
        "{,1}",
        "{,}",
        "{1,,2}",
        "{1,{2}}",
        " {1}",
        "{1} ",
        "{1}x",
        "{}}",
        "{{}",
        "{{},{}}",
        "{\"1}",
        "{\"1\"x}",
        "{\"1\"\"2\"}",
        "{1}\0",
        "[0:1]={1,2}",
        "[1:1]={}",
        "(1,2)",
    ] {
        assert!(elements(src).is_err(), "{src:?} was accepted");
    }
}

#[test]
fn arrays_of_several_dimensions_are_refused() {
    for src in ["{{1}}", "{{1},{2}}", "{{1,2},{3,4}}", "{{{1}}}"] {
        assert_eq!(
            elements(src),
            Err(ArrayError::MultiDimensional),
            "{src:?} was accepted"
        );
    }
}

#[test]
fn arrays_over_the_limit_are_refused() {
    assert_eq!(parse_array("{1,2,3}", 3).unwrap().len(), 3);
    assert_eq!(
        parse_array("{1,2,3,4}", 3),
        Err(ArrayError::TooManyElements)
    );
    assert_eq!(parse_array("{}", 0).unwrap().len(), 0);
    assert_eq!(parse_array("{1}", 0), Err(ArrayError::TooManyElements));
}

// --- histograms ----------------------------------------------------------

fn text(s: &str) -> Value<'_> {
    Value::Text(s)
}

fn build(bounds: &str, counts: &str, count: i64) -> Result<HistogramValue, SampleError> {
    histogram(
        text(bounds),
        text(counts),
        Value::Float(1.5),
        Value::Int(count),
    )
}

fn parts(h: &HistogramValue) -> (Vec<f64>, Vec<u64>, u64) {
    (h.bounds.to_vec(), h.buckets.to_vec(), h.count)
}

#[test]
fn cumulative_counts_become_buckets() {
    let h = build("{1,2}", "{1,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 2], 7));
    assert_eq!(h.sum, 1.5);
    assert_eq!(h.buckets.len(), h.bounds.len() + 1);
}

#[test]
fn a_count_below_the_buckets_is_raised() {
    // The overflow bucket is 0 and the buckets sum to 5.
    let h = build("{1,2}", "{1,5}", 3).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 0], 5));
    let h = build("{1,2}", "{1,5}", 5).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 0], 5));
    let h = build("{1,2}", "{1,5}", 0).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 0], 5));
}

#[test]
fn a_negative_count_is_refused() {
    assert_eq!(build("{1,2}", "{1,5}", -1), Err(SampleError::Conversion));
}

#[test]
fn empty_arrays_leave_the_overflow_bucket() {
    let h = build("{}", "{}", 3).unwrap();
    assert_eq!(parts(&h), (vec![], vec![3], 3));
    let h = build("{{}}", "{{}}", 3).unwrap();
    assert_eq!(parts(&h), (vec![], vec![3], 3));
    // Counts without a bound are ignored.
    let h = build("{}", "{1,5}", 3).unwrap();
    assert_eq!(parts(&h), (vec![], vec![3], 3));
    // Bounds without a count are ignored.
    let h = build("{1,2}", "{}", 3).unwrap();
    assert_eq!(parts(&h), (vec![], vec![3], 3));
}

#[test]
fn arrays_that_cannot_be_read_drop_the_histogram() {
    for (bounds, counts) in [
        ("{1,NULL}", "{1,5}"),
        ("{NULL}", "{1}"),
        ("{{1}}", "{1}"),
        ("{{1,2}}", "{1,5}"),
        ("{NaN}", "{1}"),
        ("{1,NaN}", "{1,5}"),
        ("{1,NaN,3}", "{1,5}"),
        ("{a}", "{1}"),
        ("{1,2", "{1,5}"),
        ("", "{1,5}"),
        ("[0:1]={1,2}", "{1,5}"),
        ("{1,2}", "{1,NULL}"),
        ("{1,2}", "{{1,5}}"),
        ("{1,2}", "{1.5,5}"),
        ("{1,2}", "{0x1,5}"),
        ("{1,2}", "{1_0,5}"),
        ("{1,2}", "{9223372036854775808,5}"),
        ("{1,2}", "{-9223372036854775809,5}"),
        ("{1,2}", "{1,5"),
        // An element beyond the bounds still has to be a number.
        ("{1}", "{1,x}"),
        ("{1}", "{1,NULL}"),
    ] {
        assert_eq!(
            build(bounds, counts, 7),
            Err(SampleError::Conversion),
            "{bounds} {counts}"
        );
    }
    for v in [
        Value::Null,
        Value::Int(1),
        Value::Float(1.0),
        Value::Bool(true),
        Value::UnixSeconds(1),
        Value::Bytes(&[0xff]),
    ] {
        assert_eq!(
            histogram(v, text("{1}"), Value::Float(1.0), Value::Int(1)),
            Err(SampleError::Conversion)
        );
        assert_eq!(
            histogram(text("{1}"), v, Value::Float(1.0), Value::Int(1)),
            Err(SampleError::Conversion)
        );
    }
}

#[test]
fn arrays_may_come_as_bytes() {
    let h = histogram(
        Value::Bytes(b"{1,2}"),
        Value::Bytes(b"{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
    )
    .unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 2], 7));
}

#[test]
fn elements_follow_the_go_readers() {
    // Quoted numbers, signs and Go's float forms.
    let h = build(r#"{"1",0x1p1,1e3}"#, "{+1,02,5}", 9).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0, 1000.0], vec![1, 1, 3, 4], 9));
    // `{ 1 }` has a blank in its element, which Go refuses.
    assert!(build("{ 1 }", "{1}", 1).is_err());
}

#[test]
fn an_infinite_bound_is_removed() {
    let h = build("{1,+Inf}", "{1,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0], vec![1, 6], 7));
    let h = build("{1,Infinity}", "{1,5}", 3).unwrap();
    assert_eq!(parts(&h), (vec![1.0], vec![1, 2], 3));
    let h = build("{Infinity}", "{5}", 5).unwrap();
    assert_eq!(parts(&h), (vec![], vec![5], 5));
    let h = build("{Infinity,Infinity}", "{4,5}", 5).unwrap();
    assert_eq!(parts(&h), (vec![], vec![5], 5));
    // The other infinity is a bound like any other.
    let h = build("{-Inf,1}", "{1,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![f64::NEG_INFINITY, 1.0], vec![1, 4, 2], 7));
}

#[test]
fn a_repeated_bound_keeps_its_last_count() {
    let h = build("{1,1}", "{1,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0], vec![5, 2], 7));
    let h = build("{1,2,1}", "{1,5,3}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![3, 2, 2], 7));
    let h = build("{1,1.0,1e0}", "{1,5,6}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0], vec![6, 1], 7));
}

#[test]
fn zero_and_negative_zero_are_one_bound() {
    let h = build("{0,-0}", "{1,5}", 7).unwrap();
    assert_eq!(h.bounds.len(), 1);
    assert!(h.bounds[0].is_sign_negative());
    let h = build("{-0,0}", "{1,5}", 7).unwrap();
    assert_eq!(h.bounds.len(), 1);
    assert!(h.bounds[0].is_sign_positive());
}

#[test]
fn unordered_bounds_come_out_sorted() {
    let h = build("{2,1}", "{5,1}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 4, 2], 7));
    let h = build("{3,1,2}", "{9,1,5}", 9).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0, 3.0], vec![1, 4, 4, 0], 9));
    assert!(h.bounds.windows(2).all(|w| w[0] < w[1]));
}

#[test]
fn negative_bucket_counts_become_zero() {
    let h = build("{1,2}", "{-1,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![0, 5, 2], 7));
    let h = build("{1,2}", "{1,-5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![1, 0, 7], 8));
    let h = build("{1,2}", "{-1,-5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![0, 0, 7], 7));
    let h = build("{1,2}", "{-9223372036854775808,5}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![0, 5, 2], 7));
}

#[test]
fn a_count_that_falls_is_a_zero_bucket() {
    // Cumulative counts 5 then 1: the second bucket is 0, and the overflow
    // bucket counts from the last cumulative count.
    let h = build("{1,2}", "{5,1}", 7).unwrap();
    assert_eq!(parts(&h), (vec![1.0, 2.0], vec![5, 0, 6], 11));
}

#[test]
fn bucket_sums_beyond_a_u64_are_refused() {
    let big = i64::MAX.to_string();
    let counts = format!("{{{big},0,{big},0,{big},0}}");
    assert_eq!(
        build("{1,2,3,4,5,6}", &counts, 0),
        Err(SampleError::Conversion)
    );
}

#[test]
fn the_sum_converts_as_a_gauge() {
    let sum = |v| histogram(text("{1}"), text("{1}"), v, Value::Int(1)).map(|h| h.sum);
    assert_eq!(sum(Value::Float(2.5)), Ok(2.5));
    assert_eq!(sum(Value::Int(-3)), Ok(-3.0));
    assert_eq!(sum(Value::Bool(true)), Ok(1.0));
    assert_eq!(sum(Value::Text("1e3")), Ok(1000.0));
    assert_eq!(sum(Value::Bytes(b"0x1p-2")), Ok(0.25));
    assert_eq!(sum(Value::UnixSeconds(5)), Ok(5.0));
    assert_eq!(sum(Value::Text("x")), Err(SampleError::Conversion));
    assert_eq!(sum(Value::Text("")), Err(SampleError::Conversion));
    assert_eq!(sum(Value::Bytes(&[0xff])), Err(SampleError::Conversion));
    let null = sum(Value::Null).unwrap();
    assert!(null.is_nan());
    assert_eq!(null.to_bits(), 0x7ff8_0000_0000_0001);
}

#[test]
fn the_count_converts_as_cnpg_does() {
    let n = |v| histogram(text("{}"), text("{}"), Value::Float(0.0), v).map(|h| h.count);
    assert_eq!(n(Value::Null), Ok(0));
    assert_eq!(n(Value::Int(0)), Ok(0));
    assert_eq!(n(Value::Int(i64::MAX)), Ok(u64::MAX >> 1));
    assert_eq!(n(Value::Int(-1)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Int(i64::MIN)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Bool(true)), Ok(1));
    assert_eq!(n(Value::Bool(false)), Ok(0));
    assert_eq!(n(Value::UnixSeconds(1_700_000_000)), Ok(1_700_000_000));
    assert_eq!(n(Value::UnixSeconds(-1)), Err(SampleError::Conversion));
    // A float is cut off first, then refused below zero.
    assert_eq!(n(Value::Float(3.9)), Ok(3));
    assert_eq!(n(Value::Float(-0.5)), Ok(0));
    assert_eq!(n(Value::Float(-0.0)), Ok(0));
    assert_eq!(n(Value::Float(-1.0)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Float(-1.5)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Float(1e19)), Ok(10_000_000_000_000_000_000));
    assert_eq!(
        n(Value::Float(1.844_674_407_370_955e19)),
        Ok(18_446_744_073_709_549_568)
    );
    assert_eq!(
        n(Value::Float(18_446_744_073_709_551_616.0)),
        Err(SampleError::Conversion)
    );
    assert_eq!(n(Value::Float(1e300)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Float(f64::NAN)), Err(SampleError::Conversion));
    assert_eq!(n(Value::Float(f64::INFINITY)), Err(SampleError::Conversion));
    assert_eq!(
        n(Value::Float(f64::NEG_INFINITY)),
        Err(SampleError::Conversion)
    );
    // Text goes through ParseUint.
    assert_eq!(n(Value::Text("7")), Ok(7));
    assert_eq!(n(Value::Bytes(b"18446744073709551615")), Ok(u64::MAX));
    for bad in [
        "",
        " 1",
        "1 ",
        "-1",
        "+1",
        "1.5",
        "1e3",
        "18446744073709551616",
        "x",
    ] {
        assert_eq!(n(Value::Text(bad)), Err(SampleError::Conversion), "{bad:?}");
    }
    assert_eq!(n(Value::Bytes(&[0xff])), Err(SampleError::Conversion));
}

#[test]
fn bounds_up_to_the_limit_are_kept() {
    assert_eq!(MAX_BOUNDS, 512);
    let list = |n: usize| {
        let items: Vec<String> = (1..=n).map(|i| i.to_string()).collect();
        format!("{{{}}}", items.join(","))
    };
    let h = build(&list(512), &list(512), 512).unwrap();
    assert_eq!(h.bounds.len(), 512);
    assert_eq!(h.buckets.len(), 513);
    assert_eq!(
        build(&list(513), &list(513), 513),
        Err(SampleError::Conversion)
    );
    // The limit counts the elements, before repeated bounds merge.
    let repeated = format!("{{{}1}}", "1,".repeat(512));
    assert_eq!(build(&repeated, "{1}", 1), Err(SampleError::Conversion));
    let repeated = format!("{{{}1}}", "1,".repeat(511));
    assert!(build(&repeated, "{1}", 1).is_ok());
    // An infinite bound counts too.
    let with_inf = format!("{{{}Infinity}}", "1,".repeat(512));
    assert_eq!(build(&with_inf, "{1}", 1), Err(SampleError::Conversion));
}

/// The text of an array with about `size` bytes of elements `item`.
fn huge(item: &str, size: usize) -> String {
    let mut s = String::with_capacity(size + 2);
    s.push('{');
    while s.len() < size {
        s.push_str(item);
        s.push(',');
    }
    s.push_str(item);
    s.push('}');
    s
}

/// Runs `f` and fails when it takes a second.
fn quickly<T>(what: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let out = f();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{what} took {:?}",
        started.elapsed()
    );
    out
}

fn build_text(bounds: &str, counts: &str) -> Result<HistogramValue, SampleError> {
    histogram(text(bounds), text(counts), Value::Float(0.0), Value::Int(1))
}

#[test]
fn a_huge_bounds_array_is_refused_quickly() {
    // 16 MB, 8 million elements: the 513th element ends the scan.
    for item in ["1", "\"1\"", "NULL", "\"a\\\\b\"", "x"] {
        let big = huge(item, 16 << 20);
        assert_eq!(
            quickly(item, || build_text(&big, "{1}")),
            Err(SampleError::Conversion)
        );
    }
    let big = huge("1", 16 << 20);
    assert_eq!(
        quickly("parse_array_max", || parse_array(&big, MAX_BOUNDS)),
        Err(ArrayError::TooManyElements)
    );
}

#[test]
fn a_huge_counts_array_is_read_in_bounded_memory_and_time() {
    // Beyond the bounds the counts are read and not kept.
    let counts = huge("1", 16 << 20);
    let h = quickly("counts", || build_text("{1,2}", &counts)).unwrap();
    assert_eq!(h.bounds.len(), 2);
    let mut bad = counts.clone();
    bad.truncate(bad.len() - 1);
    bad.push_str(",x}");
    assert!(quickly("bad counts", || build_text("{1,2}", &bad)).is_err());
}

#[test]
fn a_huge_element_is_refused_quickly() {
    let digits = "1".repeat(16 << 20);
    let escaped = "\\1".repeat(8 << 20);
    for src in [
        format!("{{{digits}}}"),
        format!("{{\"{digits}\"}}"),
        format!("{{\"{escaped}\"}}"),
    ] {
        assert!(quickly("element", || build_text(&src, "{1}")).is_err());
    }
}

// --- the columns of a row ------------------------------------------------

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

const ONE: &str = "q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n";

fn row_of(c: &Compiled, names: &[&str], row: &[Value<'_>]) -> Vec<(u32, Option<Vec<u64>>)> {
    row_histograms(c, names, row)
        .into_iter()
        .map(|(n, r)| (n, r.ok().map(|h| h.buckets.to_vec())))
        .collect()
}

#[test]
fn a_row_gives_its_histograms_by_column_name() {
    let c = built(ONE);
    assert_eq!(c.metrics[0].kind, Kind::Histogram);
    let row = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Int(9),
    ];
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    assert_eq!(row_of(&c, &names, &row), [(0, Some(vec![1, 4, 2]))]);
    // The order of the columns does not matter.
    let row = [
        Value::Int(7),
        Value::Float(1.5),
        Value::Text("{1,5}"),
        Value::Text("{1,2}"),
        Value::Int(9),
    ];
    let names = ["h_count", "h_sum", "h_bucket", "h", "g"];
    assert_eq!(row_of(&c, &names, &row), [(0, Some(vec![1, 4, 2]))]);
}

#[test]
fn two_histograms_in_one_row() {
    let c =
        built("q:\n  query: q\n  metrics:\n  - a: {usage: HISTOGRAM}\n  - b: {usage: HISTOGRAM}\n");
    let row = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Text("{3}"),
        Value::Text("{4}"),
        Value::Float(2.5),
        Value::Int(5),
    ];
    let names = [
        "a", "a_bucket", "a_sum", "a_count", "b", "b_bucket", "b_sum", "b_count",
    ];
    assert_eq!(
        row_of(&c, &names, &row),
        [(0, Some(vec![1, 4, 2])), (1, Some(vec![4, 1]))]
    );
}

#[test]
fn a_missing_column_drops_the_histogram() {
    let c = built(ONE);
    let all = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Int(9),
    ];
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    // CNPG makes a histogram from the bounds column: without it there is
    // none to drop. A missing counts, sum or count column drops it.
    let mut n = names.to_vec();
    n[0] = "x";
    assert_eq!(row_of(&c, &n, &all), []);
    assert!(row_histograms_why(&c, &n, &all).is_empty());
    for (missing, reason) in [
        (1, "missing_buckets"),
        (2, "missing_sum"),
        (3, "missing_count"),
    ] {
        let mut n = names.to_vec();
        n[missing] = "x";
        assert_eq!(
            row_of(&c, &n, &all),
            [(0, None)],
            "without {}",
            names[missing]
        );
        assert_eq!(
            row_histograms_why(&c, &n, &all)[0].1.as_ref().unwrap_err(),
            &reason
        );
    }
    // A row shorter than the columns.
    assert_eq!(row_of(&c, &names, &all[..3]), [(0, None)]);
}

#[test]
fn the_reason_of_a_drop_is_named() {
    let c = built(ONE);
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    let why = |bounds: &str, counts: &str, sum: Value<'_>, count: Value<'_>| {
        let row = [text(bounds), text(counts), sum, count, Value::Int(9)];
        row_histograms_why(&c, &names, &row).remove(0).1.err()
    };
    let (f, i) = (Value::Float(1.5), Value::Int(7));
    assert_eq!(why("{1,2}", "{1,5}", f, i), None);
    let big = format!("{{{}1}}", "1,".repeat(512));
    assert_eq!(why(&big, "{1}", f, i), Some("too_many_bounds"));
    assert_eq!(why("{1,NaN}", "{1,5}", f, i), Some("nan_bound"));
    assert_eq!(why("{1,NULL}", "{1,5}", f, i), Some("bounds"));
    assert_eq!(why("{a}", "{1,5}", f, i), Some("bounds"));
    assert_eq!(why("{{1}}", "{1}", f, i), Some("bounds"));
    assert_eq!(why("{1}", "{1,x}", f, i), Some("counts"));
    assert_eq!(why("{1}", "{1}", Value::Text("x"), i), Some("sum"));
    assert_eq!(why("{1}", "{1}", f, Value::Text("x")), Some("count"));
    assert_eq!(why("{1}", "{1}", f, Value::Int(-1)), Some("count_range"));
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(-1.0)),
        Some("count_range")
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(f64::NAN)),
        Some("count_range")
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(1e20)),
        Some("count_range")
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::UnixSeconds(-1)),
        Some("count_range")
    );
    let g = i64::MAX.to_string();
    let counts = format!("{{{g},0,{g},0,{g},0}}");
    assert_eq!(
        why("{1,2,3,4,5,6}", &counts, f, Value::Int(0)),
        Some("bucket_overflow")
    );
}

#[test]
fn a_null_sum_and_a_null_count_do_not_drop_it() {
    let c = built(ONE);
    let row = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Null,
        Value::Null,
        Value::Int(9),
    ];
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    let got = row_histograms(&c, &names, &row);
    let h = got[0].1.as_ref().unwrap();
    assert!(h.sum.is_nan());
    assert_eq!((h.count, &*h.buckets), (5, &[1, 4, 0][..]));
}

#[test]
fn the_first_of_a_repeated_column_stays() {
    let c = built(ONE);
    let names = ["h", "h_bucket", "h_sum", "h_count", "h"];
    let row = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Text("{3,4}"),
    ];
    let got = row_histograms(&c, &names, &row);
    assert_eq!(got.len(), 1);
    assert_eq!(&*got[0].1.as_ref().unwrap().bounds, &[1.0, 2.0]);
    // Also a part that comes twice, and one that is bad the second time.
    let names = ["h", "h_bucket", "h_sum", "h_count", "h_sum", "h_bucket"];
    let row = [
        Value::Text("{1,2}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Text("x"),
        Value::Text("x"),
    ];
    let got = row_histograms(&c, &names, &row);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1.as_ref().unwrap().sum, 1.5);
}

#[test]
fn a_bad_histogram_keeps_the_gauge_of_its_row() {
    // The histogram is its own result: nothing here drops the gauge.
    let c = built(ONE);
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    let row = [
        Value::Text("{a}"),
        Value::Text("{1,5}"),
        Value::Float(1.5),
        Value::Int(7),
        Value::Int(9),
    ];
    assert_eq!(row_of(&c, &names, &row), [(0, None)]);
    let g = c.column("g").unwrap();
    assert_eq!(argus_core::convert::number(g, &row[4]), Ok(9.0));
}

// --- the samples of CNPG -------------------------------------------------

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

fn raw(v: &Json) -> Vec<u8> {
    match v.as_str() {
        Some(s) => s.as_bytes().to_vec(),
        None => base64(v["base64"].as_str().unwrap()),
    }
}

fn bits(hex: &Json) -> f64 {
    f64::from_bits(u64::from_str_radix(hex.as_str().unwrap(), 16).unwrap())
}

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

/// A histogram in a form that compares and sorts: the bits of the bounds,
/// the buckets, the bits of the sum and the count.
type Shape = (Vec<u64>, Vec<u64>, u64, u64);

fn shape(h: &HistogramValue) -> Shape {
    (
        h.bounds.iter().map(|b| b.to_bits()).collect(),
        h.buckets.to_vec(),
        h.sum.to_bits(),
        h.count,
    )
}

/// A histogram of CNPG, as per-bucket counts.
struct Want {
    shape: Shape,
    has_nan_bound: bool,
    buckets: usize,
}

/// CNPG's cumulative counts as design section 6.3 converts them: no
/// `+Inf` entry, differences, an overflow bucket, the count raised to the
/// sum of the buckets.
fn from_cnpg(metric: &Json) -> Want {
    let sum_bits = bits(&metric["sum"]).to_bits();
    let count = metric["count"].as_u64().unwrap();
    let entries: Vec<(f64, u64)> = metric["buckets"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|p| (bits(&p[0]), p[1].as_u64().unwrap()))
        .collect();
    let has_nan_bound = entries.iter().any(|e| e.0.is_nan());
    let kept: Vec<(f64, u64)> = entries
        .iter()
        .copied()
        .filter(|e| !e.0.is_nan() && e.0 != f64::INFINITY)
        .collect();
    let mut buckets = Vec::new();
    let mut last = 0_u64;
    for (_, cumulative) in &kept {
        buckets.push(cumulative.saturating_sub(last));
        last = *cumulative;
    }
    buckets.push(count.saturating_sub(last));
    let total: u64 = buckets.iter().sum();
    Want {
        shape: (
            kept.iter().map(|e| e.0.to_bits()).collect(),
            buckets,
            sum_bits,
            count.max(total),
        ),
        has_nan_bound,
        buckets: entries.len(),
    }
}

/// Where pg_argus differs from CNPG for a histogram, and why.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Why {
    /// CNPG exports a NaN bound; design 6.3 drops the histogram.
    NanBound,
    /// CNPG reads any number of bounds; design 6.3 stops at 512 elements.
    TooManyBounds,
    /// CNPG converts the count with Go's `uint64()`, which wraps a negative
    /// number and gives an arbitrary one beyond 2^64; design 6.3 drops the
    /// histogram.
    CountOutOfRange,
    /// CNPG reads a missing `_sum` or `_count` column as 0; design 6.3 drops
    /// the histogram.
    MissingPart,
    /// CNPG keeps the last of a repeated column (and exports it twice);
    /// design 6.3 keeps the first.
    RepeatedColumn,
}

/// The number of series that each difference explains: a difference that
/// vanishes (a count of 0) fails the test.
const DIFFERENCES: &[(Why, usize)] = &[
    (Why::NanBound, 7),
    (Why::TooManyBounds, 2),
    (Why::CountOutOfRange, 18),
    (Why::MissingPart, 2),
    (Why::RepeatedColumn, 1),
];

type Key = (String, Vec<(String, String)>);

/// What a row gave for one metric, and the index of the row.
type Given<'a> = (&'a Result<HistogramValue, &'static str>, usize);

struct Replay {
    got: Vec<(Key, Result<HistogramValue, &'static str>, usize)>,
    rows: Vec<Vec<Owned>>,
    names: Vec<String>,
}

fn replay(c: &Compiled, sample: &Json) -> Replay {
    let names: Vec<String> = sample["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_str().unwrap().to_owned())
        .collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut rows = Vec::new();
    let mut got = Vec::new();
    for (i, row) in sample["rows"].as_array().unwrap().iter().enumerate() {
        let cells: Vec<Owned> = row.as_array().unwrap().iter().map(owned).collect();
        let values: Vec<Value<'_>> = cells.iter().map(Owned::as_value).collect();
        if let Ok(set) = labels(c, &refs, &values, usize::MAX) {
            let mut pairs: Vec<(String, String)> = c
                .labels
                .iter()
                .zip(set.iter())
                .map(|(n, v)| (n.clone(), v.to_owned()))
                .collect();
            pairs.sort();
            for (n, result) in row_histograms_why(c, &refs, &values) {
                got.push((
                    (c.metrics[n as usize].name.clone(), pairs.clone()),
                    result,
                    i,
                ));
            }
        }
        rows.push(cells);
    }
    Replay { got, rows, names }
}

fn wanted(sample: &Json) -> BTreeMap<Key, Vec<Want>> {
    let mut out: BTreeMap<Key, Vec<Want>> = BTreeMap::new();
    for m in sample["metrics"].as_array().unwrap() {
        if m["type"].as_str() != Some("histogram") {
            continue;
        }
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
        out.entry((m["name"].as_str().unwrap().to_owned(), l))
            .or_default()
            .push(from_cnpg(m));
    }
    out
}

/// Whether Go's `uint64()` of this cell is not the count that design 6.3
/// reads.
fn count_differs(cell: &Owned) -> bool {
    match cell {
        Owned::Int(i) | Owned::Unix(i) => *i < 0,
        Owned::Float(f) => !(f.trunc() >= 0.0 && *f < 18_446_744_073_709_551_616.0),
        _ => false,
    }
}

#[test]
fn every_histogram_sample_matches_cnpg() {
    let samples: Json = serde_json::from_str(SAMPLES).unwrap();
    let (mut compared, mut skipped, mut series, mut dropped_both) = (0, 0, 0, 0);
    let mut problems = Vec::new();
    let mut seen: BTreeMap<Why, usize> = BTreeMap::new();
    for sample in samples.as_array().unwrap() {
        let name = sample["name"].as_str().unwrap();
        let (Some(yaml), true, true, true) = (
            sample["yaml"].as_str(),
            sample["decode_errors"].is_null(),
            sample["error"].is_null(),
            sample["predicate"].is_null(),
        ) else {
            skipped += 1;
            continue;
        };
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
        if sample["columns"].as_array().unwrap().len() != c.expected_columns
            || !c.metrics.iter().any(|m| m.kind == Kind::Histogram)
        {
            skipped += 1;
            continue;
        }
        compared += 1;
        let r = replay(&c, sample);
        let mut want = wanted(sample);
        let mut by_key: BTreeMap<Key, Vec<Given<'_>>> = BTreeMap::new();
        for (k, res, row) in &r.got {
            by_key.entry(k.clone()).or_default().push((res, *row));
        }
        for k in want.keys() {
            by_key.entry(k.clone()).or_default();
        }
        for (k, results) in by_key {
            let wants = want.remove(&k).unwrap_or_default();
            let mut ok: Vec<Shape> = results
                .iter()
                .filter_map(|(res, _)| res.as_ref().ok().map(shape))
                .collect();
            let failed = results.len() - ok.len();
            let mut expected: Vec<&Want> = wants.iter().collect();
            ok.sort();
            expected.sort_by(|a, b| a.shape.cmp(&b.shape));
            series += ok.len();
            if ok.len() == expected.len() && ok.iter().zip(&expected).all(|(a, b)| *a == b.shape) {
                dropped_both += failed;
                continue;
            }
            // One row: it may differ for a stated reason.
            // Each difference has the reason that pg_argus reports for the
            // drop, and the CNPG side that explains it.
            let why = match (results.as_slice(), expected.as_slice()) {
                ([(Err(reason), row)], [w]) if ok.is_empty() => {
                    let cells = &r.rows[*row];
                    let count_cell = r
                        .names
                        .iter()
                        .position(|n| n.ends_with("_count"))
                        .map(|i| &cells[i]);
                    match *reason {
                        "nan_bound" if w.has_nan_bound => Some(Why::NanBound),
                        "too_many_bounds" if name.starts_with("histogram/length_513") => {
                            Some(Why::TooManyBounds)
                        }
                        "count_range" if count_cell.is_some_and(count_differs) => {
                            Some(Why::CountOutOfRange)
                        }
                        "missing_sum" if name == "histogram_columns/no_sum_column" => {
                            Some(Why::MissingPart)
                        }
                        "missing_count" if name == "histogram_columns/no_count_column" => {
                            Some(Why::MissingPart)
                        }
                        _ => None,
                    }
                }
                ([(Ok(h), row)], [a, b])
                    if name == "histogram_columns/repeated_bounds"
                        && a.shape == b.shape
                        && shape(h) != a.shape =>
                {
                    // The bounds are those of the first column `h`.
                    let first = r.names.iter().position(|n| n == "h").unwrap();
                    let Owned::Text(t) = &r.rows[*row][first] else {
                        panic!("the first bounds are not text");
                    };
                    assert_eq!(t, "{1,2}");
                    assert_eq!(&*h.bounds, &[1.0, 2.0]);
                    Some(Why::RepeatedColumn)
                }
                _ => None,
            };
            match why {
                Some(why) => *seen.entry(why).or_default() += 1,
                None => problems.push(format!(
                    "{name} {k:?}:\n  got {ok:?} and {failed} dropped\n  want {:?}",
                    expected
                        .iter()
                        .map(|w| (&w.shape, w.buckets))
                        .collect::<Vec<_>>()
                )),
            }
        }
    }
    assert!(
        problems.is_empty(),
        "{} problems:\n{}",
        problems.len(),
        problems.join("\n")
    );
    for (why, n) in DIFFERENCES {
        assert_eq!(seen.get(why).copied().unwrap_or(0), *n, "{why:?}");
    }
    eprintln!(
        "compared {compared}, skipped {skipped}, series {series}, dropped by both {dropped_both}, differences {seen:?}"
    );
}
