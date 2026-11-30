//! Tests of array text and histograms (design section 6.3).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::borrow::Cow;
use std::time::{Duration, Instant};

use argus_core::convert::SampleError;
use argus_core::convert::array::{ArrayError, parse_array};
use argus_core::convert::histogram::{HistogramPlan, HistogramValue, MAX_BOUNDS};
use argus_core::definition::{Compiled, Kind};
use argus_core::value::Value;

mod common;

use common::{built, within};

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

/// The histograms of a row, in the order of the plan.
fn row_histograms(
    c: &Compiled,
    names: &[&str],
    row: &[Value<'_>],
) -> Vec<(u32, Result<HistogramValue, SampleError>)> {
    HistogramPlan::new(c, names)
        .iter()
        .map(|h| (h.metric(), h.value(row)))
        .collect()
}

/// The histogram of the four cells of one histogram column.
fn histogram(
    bounds: Value<'_>,
    counts: Value<'_>,
    sum: Value<'_>,
    count: Value<'_>,
) -> Result<HistogramValue, SampleError> {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    let names = ["h", "h_bucket", "h_sum", "h_count"];
    row_histograms(&c, &names, &[bounds, counts, sum, count])
        .remove(0)
        .1
}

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
fn a_missing_sum_or_count_column_drops_the_histogram() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    let row = [text("{1}"), text("{1}"), Value::Float(1.0)];
    for names in [["h", "h_bucket", "h_count"], ["h", "h_bucket", "h_sum"]] {
        let got = row_histograms(&c, &names, &row).remove(0).1;
        assert_eq!(got, Err(SampleError::Conversion), "{names:?}");
    }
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
        started.elapsed() < within(Duration::from_secs(1)),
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
    for missing in [1, 2, 3] {
        let mut n = names.to_vec();
        n[missing] = "x";
        assert_eq!(
            row_of(&c, &n, &all),
            [(0, None)],
            "without {}",
            names[missing]
        );
    }
    // A row shorter than the columns.
    assert_eq!(row_of(&c, &names, &all[..3]), [(0, None)]);
}

#[test]
fn a_drop_is_a_conversion_error() {
    let c = built(ONE);
    let names = ["h", "h_bucket", "h_sum", "h_count", "g"];
    let why = |bounds: &str, counts: &str, sum: Value<'_>, count: Value<'_>| {
        let row = [text(bounds), text(counts), sum, count, Value::Int(9)];
        row_histograms(&c, &names, &row).remove(0).1.err()
    };
    let (f, i) = (Value::Float(1.5), Value::Int(7));
    assert_eq!(why("{1,2}", "{1,5}", f, i), None);
    let big = format!("{{{}1}}", "1,".repeat(512));
    assert_eq!(why(&big, "{1}", f, i), Some(SampleError::Conversion));
    assert_eq!(why("{1,NaN}", "{1,5}", f, i), Some(SampleError::Conversion));
    assert_eq!(
        why("{1,NULL}", "{1,5}", f, i),
        Some(SampleError::Conversion)
    );
    assert_eq!(why("{a}", "{1,5}", f, i), Some(SampleError::Conversion));
    assert_eq!(why("{{1}}", "{1}", f, i), Some(SampleError::Conversion));
    assert_eq!(why("{1}", "{1,x}", f, i), Some(SampleError::Conversion));
    assert_eq!(
        why("{1}", "{1}", Value::Text("x"), i),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Text("x")),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Int(-1)),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(-1.0)),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(f64::NAN)),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::Float(1e20)),
        Some(SampleError::Conversion)
    );
    assert_eq!(
        why("{1}", "{1}", f, Value::UnixSeconds(-1)),
        Some(SampleError::Conversion)
    );
    let g = i64::MAX.to_string();
    let counts = format!("{{{g},0,{g},0,{g},0}}");
    assert_eq!(
        why("{1,2,3,4,5,6}", &counts, f, Value::Int(0)),
        Some(SampleError::Conversion)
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

// --- check and conversion -----------------------------------------------

/// Without the value, a row gives the same histograms and drops.
fn checks_like_it_converts(c: &Compiled, names: &[&str], row: &[Value<'_>]) {
    let plan = HistogramPlan::new(c, names);
    let checked: Vec<_> = plan.iter().map(|h| (h.metric(), h.check(row))).collect();
    let converted: Vec<_> = plan
        .iter()
        .map(|h| (h.metric(), h.value(row).map(|_| ())))
        .collect();
    assert_eq!(checked, converted, "{row:?}");
}

#[test]
fn a_check_says_what_a_conversion_would() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    let names = ["h", "h_bucket", "h_sum", "h_count"];
    let max = i64::MAX;
    // Sums around 2^64: the cumulative counts fall and rise again.
    let twice = format!("{{{max},0,{max}}}");
    let thrice = format!("{{{max},0,{max},0,{max}}}");
    let edge = format!("{{{max},0,{max},0,2}}");
    let below = format!("{{{max},0,{max},0,1}}");
    let counts = [
        "{1,2,3,4,5}",
        "{5,4,3,2,1}",
        "{}",
        "{-1,-2,-3}",
        &twice,
        &thrice,
        &edge,
        &below,
        "{1,x}",
        "{1",
    ];
    let bounds = [
        "{1,2,3,4,5}",
        "{5,4,3,2,1}",
        "{1,1,1,1,1}",
        "{1,2,3,4,Infinity}",
        "{}",
        "{1,NaN}",
        "{1,",
    ];
    let totals = [
        Value::Null,
        Value::Int(0),
        Value::Int(max),
        Value::Int(-1),
        Value::Text("18446744073709551615"),
        Value::Text("x"),
        Value::Float(f64::NAN),
    ];
    for b in bounds {
        for n in counts {
            for total in totals {
                for sum in [Value::Float(1.0), Value::Text("x")] {
                    let row = [Value::Text(b), Value::Text(n), sum, total];
                    checks_like_it_converts(&c, &names, &row);
                }
            }
        }
    }
    // Parts that the result or the row lacks.
    for n in 0..=4 {
        checks_like_it_converts(&c, &names[..n], &histogram_cells()[..n]);
        checks_like_it_converts(&c, &names, &histogram_cells()[..n]);
    }
}

fn histogram_cells() -> [Value<'static>; 4] {
    [
        Value::Text("{1,2}"),
        Value::Text("{1,2}"),
        Value::Float(1.0),
        Value::Int(2),
    ]
}
