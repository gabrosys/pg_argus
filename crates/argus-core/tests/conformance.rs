//! The series of a run against the metrics recorded for the same query and
//! result (design sections 6.2, 6.3 and 6.9): same
//! names, descriptions, instruments, labels and values by bits, histograms as
//! design 6.3 converts them.
//!
//! Where pg_argus differs on purpose, the sample is listed in [`EXCEPTIONS`]
//! with the reason and the number of series that differ. A listed difference
//! that goes away fails the test, and so does one that is not listed.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

mod common;

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use argus_core::definition::{Compiled, Kind, compile, parse_file};
use argus_core::result::{Limits, RunBuilder, RunResult, SampleValue};
use argus_core::value::Value;
use common::{
    Owned, Shape, bits, cnpg_labels, count_differs, from_cnpg, options, owned, query_runs, raw,
    samples, server_allows, shape,
};
use serde_json::Value as Json;

/// A sample in a form that compares: the bits of a number, or a histogram.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Val {
    Number(u64),
    Histogram(Shape),
}

/// One series: the metric, its instrument, its labels sorted by name, and
/// its value.
type Item = (String, &'static str, Vec<(String, String)>, Val);

/// A recorded metric, with what the exceptions need to know about it.
struct Cnpg {
    item: Item,
    /// A histogram with a NaN bound.
    nan_bound: bool,
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Counter => "counter",
        Kind::Gauge => "gauge",
        Kind::Histogram => "histogram",
    }
}

/// What the recording exported, in its order.
fn expected(sample: &Json) -> Vec<Cnpg> {
    sample["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            let (kind, val, nan_bound) = match m["type"].as_str().unwrap() {
                "counter" => ("counter", number(m), false),
                "gauge" => ("gauge", number(m), false),
                "histogram" => {
                    let w = from_cnpg(m);
                    ("histogram", Val::Histogram(w.shape), w.has_nan_bound)
                }
                other => panic!("unknown metric type {other}"),
            };
            Cnpg {
                item: (
                    m["name"].as_str().unwrap().to_owned(),
                    kind,
                    cnpg_labels(m),
                    val,
                ),
                nan_bound,
            }
        })
        .collect()
}

fn number(m: &Json) -> Val {
    Val::Number(bits(&m["value"]).to_bits())
}

/// What the builder gave, sorted.
fn items(c: &Compiled, r: &RunResult) -> Vec<Item> {
    let mut out: Vec<Item> = r
        .series
        .iter()
        .map(|s| {
            let def = &c.metrics[s.metric as usize];
            let mut l: Vec<(String, String)> = c
                .labels
                .iter()
                .zip(s.labels.iter())
                .map(|(n, v)| (n.clone(), v.to_owned()))
                .collect();
            assert_eq!(l.len(), c.labels.len());
            l.sort();
            let val = match &s.value {
                SampleValue::Number(f) => Val::Number(f.to_bits()),
                SampleValue::Histogram(h) => Val::Histogram(shape(h)),
            };
            (def.name.clone(), kind_name(def.kind), l, val)
        })
        .collect();
    out.sort();
    out
}

fn names(sample: &Json) -> Vec<&str> {
    sample["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_str().unwrap())
        .collect()
}

fn cells(sample: &Json) -> Vec<Vec<Owned>> {
    sample["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row.as_array().unwrap().iter().map(owned).collect())
        .collect()
}

/// Runs the rows of the sample with no limit.
fn run(c: &Compiled, sample: &Json, rows: &[Vec<Owned>]) -> RunResult {
    let mut b = RunBuilder::new(
        c,
        Limits {
            max_series: usize::MAX,
            max_label_len: usize::MAX,
        },
    );
    b.columns(&names(sample)).unwrap();
    for cells in rows {
        let values: Vec<Value<'_>> = cells.iter().map(Owned::as_value).collect();
        assert_eq!(b.row(&values), ControlFlow::Continue(()));
    }
    b.finish()
}

/// How pg_argus differs from the recording on purpose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Why {
    /// A series that repeats: the recording exports each row, design 6.3 keeps the
    /// first and counts the others as `duplicate`.
    Duplicate,
    /// A result with its label columns in another order than the mapping:
    /// the recording pairs by position, design 6.3 by name.
    LabelsByName,
    /// A result that repeats a label column: the recording exports the row, design 6.3
    /// drops it (`label`).
    RepeatedLabelColumn,
    /// `metrics_mapping`, a key that the recording does not read (design 6.2).
    MetricsMappingKey,
    /// A histogram bound that is NaN: the recording exports it, design 6.3 drops the
    /// histogram.
    NanBound,
    /// More than 512 elements in the bounds: design 6.3 drops the histogram.
    TooManyBounds,
    /// A count that is no `u64`: design 6.3
    /// drops the histogram.
    CountOutOfRange,
    /// A `_sum` or `_count` column that the result lacks: the recording reads 0,
    /// design 6.3 drops the histogram.
    MissingPart,
    /// A repeated histogram column: the recording keeps the last, design 6.3 the
    /// first.
    RepeatedColumn,
}

impl Why {
    /// The section of the design that states the difference.
    fn section(self) -> &'static str {
        match self {
            Self::MetricsMappingKey => "6.2",
            _ => "6.3",
        }
    }
}

/// Every sample that differs: its name, why, and the series that differ. For
/// a duplicate, a series that the recording exports and pg_argus does not;
/// for a histogram drop, a histogram that only the recording exports; otherwise a series
/// that is another or that exists on one side only.
const EXCEPTIONS: &[(&str, Why, usize)] = &[
    ("columns/duplicate_series", Why::Duplicate, 1),
    ("columns/duplicate_series_null_and_empty", Why::Duplicate, 1),
    ("columns/repeated_in_result", Why::Duplicate, 1),
    ("histogram/bounds", Why::NanBound, 4),
    ("histogram/count_float64", Why::CountOutOfRange, 8),
    ("histogram/count_float64_limits", Why::CountOutOfRange, 1),
    ("histogram/count_int64", Why::CountOutOfRange, 2),
    ("histogram/count_time", Why::CountOutOfRange, 5),
    ("histogram/length_513", Why::TooManyBounds, 1),
    ("histogram/length_513_repeated", Why::TooManyBounds, 1),
    ("histogram/pairs", Why::NanBound, 3),
    ("histogram/pairs", Why::CountOutOfRange, 2),
    ("histogram_columns/duplicate_series", Why::Duplicate, 1),
    ("histogram_columns/no_count_column", Why::MissingPart, 1),
    ("histogram_columns/no_sum_column", Why::MissingPart, 1),
    ("histogram_columns/repeated_bounds", Why::Duplicate, 1),
    ("histogram_columns/repeated_bounds", Why::RepeatedColumn, 1),
    ("label/order_differs", Why::LabelsByName, 1),
    ("label/order_differs_three", Why::LabelsByName, 1),
    ("label/repeated_column", Why::RepeatedLabelColumn, 1),
    ("recorded/types-18/bytea/label", Why::Duplicate, 1),
    ("recorded/types-18/text/label", Why::Duplicate, 1),
    ("recorded/types-18/varbit/label", Why::Duplicate, 1),
    ("recorded/types-18/varchar/label", Why::Duplicate, 1),
    ("recorded/types-19/bytea/label", Why::Duplicate, 1),
    ("recorded/types-19/text/label", Why::Duplicate, 1),
    ("recorded/types-19/varbit/label", Why::Duplicate, 1),
    ("recorded/types-19/varchar/label", Why::Duplicate, 1),
    ("type/LABEL/time", Why::Duplicate, 2),
    ("usage/mapped_metrics_mapping", Why::MetricsMappingKey, 1),
];

/// Every sample that the recording exports metrics of and pg_argus refuses, with the
/// section of the design that states it.
const REFUSED: &[(&str, &str)] = &[
    // `!!binary` text that is not UTF-8.
    ("name/description_invalid_utf8", "5"),
];

/// A series with the label values compared as a sorted set.
type Unpaired = (String, &'static str, Vec<String>, Vec<String>, Val);

fn unpaired(items: &[Item]) -> Vec<Unpaired> {
    let mut out: Vec<_> = items
        .iter()
        .map(|(n, k, l, v)| {
            let names = l.iter().map(|p| p.0.clone()).collect();
            let mut values: Vec<String> = l.iter().map(|p| p.1.clone()).collect();
            values.sort();
            (n.clone(), *k, names, values, v.clone())
        })
        .collect();
    out.sort();
    out
}

/// `a` without the elements of `b`, one for one.
fn without(a: &[Item], b: &[Item]) -> Vec<Item> {
    let mut rest = b.to_vec();
    let mut out = Vec::new();
    for item in a {
        match rest.iter().position(|x| x == item) {
            Some(i) => {
                rest.swap_remove(i);
            }
            None => out.push(item.clone()),
        }
    }
    out
}

/// The differences of one sample, by reason, or why it cannot be explained.
fn differences(
    name: &str,
    c: &Compiled,
    sample: &Json,
    rows: &[Vec<Owned>],
    r: &RunResult,
    want: Vec<Cnpg>,
) -> Result<BTreeMap<Why, usize>, String> {
    let got = items(c, r);
    let mut all: Vec<Item> = want.iter().map(|w| w.item.clone()).collect();
    all.sort();
    // Two columns that give the same metric name are two series here, told
    // apart by their metric; the exporter merges them (design 6.3).
    if got == all && r.dropped.duplicate == 0 {
        return Ok(BTreeMap::new());
    }
    let mut found: BTreeMap<Why, usize> = BTreeMap::new();
    // Duplicates: the recording exports every row; the first stays here.
    let mut seen = Vec::new();
    let mut kept: Vec<Cnpg> = Vec::new();
    for w in want {
        let key = (w.item.0.clone(), w.item.2.clone());
        if seen.contains(&key) {
            *found.entry(Why::Duplicate).or_default() += 1;
        } else {
            seen.push(key);
            kept.push(w);
        }
    }
    let dups = found.get(&Why::Duplicate).copied().unwrap_or(0);
    if u64::try_from(dups).unwrap() != r.dropped.duplicate {
        return Err(format!(
            "{name}: CNPG repeats {dups} series, the run counted {} duplicates",
            r.dropped.duplicate
        ));
    }
    let mut want_items: Vec<Item> = kept.iter().map(|w| w.item.clone()).collect();
    want_items.sort();
    if got == want_items {
        return Ok(found);
    }
    let by_name_only = |why| found.clone().into_iter().chain([(why, 1)]).collect();
    // Differences of a whole sample.
    if name == "label/order_differs" || name == "label/order_differs_three" {
        return if unpaired(&got) == unpaired(&want_items) && r.dropped.label == 0 {
            Ok(by_name_only(Why::LabelsByName))
        } else {
            Err(format!("{name}: not a swap of label values"))
        };
    }
    if name == "label/repeated_column" {
        return if got.is_empty() && want_items.len() == 1 && r.dropped.label == 1 {
            Ok(by_name_only(Why::RepeatedLabelColumn))
        } else {
            Err(format!("{name}: not a dropped row"))
        };
    }
    if name == "usage/mapped_metrics_mapping" {
        return if want_items.is_empty() && got.len() == 1 {
            Ok(by_name_only(Why::MetricsMappingKey))
        } else {
            Err(format!("{name}: not a mapping that only pg_argus reads"))
        };
    }
    let only_got = without(&got, &want_items);
    let only_want = without(&want_items, &got);
    if name == "histogram_columns/repeated_bounds" {
        let first = names(sample).iter().position(|n| *n == "h").unwrap();
        let Owned::Text(t) = &rows[0][first] else {
            return Err(format!("{name}: the first bounds are not text"));
        };
        return if t == "{1,2}" && only_got.len() == 1 && only_want.len() == 1 {
            Ok(found
                .into_iter()
                .chain([(Why::RepeatedColumn, 1)])
                .collect())
        } else {
            Err(format!("{name}: not the first bounds"))
        };
    }
    // The rest: histograms that only the recording exports.
    if !only_got.is_empty() {
        return Err(format!("{name}: only pg_argus has {only_got:?}"));
    }
    let lacks_part = {
        let n = names(sample);
        !n.iter().any(|c| c.ends_with("_sum")) || !n.iter().any(|c| c.ends_with("_count"))
    };
    let count_column = names(sample).iter().position(|n| n.ends_with("_count"));
    let mut wrapped_rows = count_column
        .map(|i| rows.iter().filter(|r| count_differs(&r[i])).count())
        .unwrap_or(0);
    for item in only_want {
        let w = kept.iter().find(|w| w.item == item).unwrap();
        let why = if item.1 != "histogram" {
            return Err(format!("{name}: only CNPG has {item:?}"));
        } else if w.nan_bound {
            Why::NanBound
        } else if name.starts_with("histogram/length_513") {
            Why::TooManyBounds
        } else if lacks_part {
            Why::MissingPart
        } else if wrapped_rows > 0 {
            wrapped_rows -= 1;
            Why::CountOutOfRange
        } else {
            return Err(format!("{name}: only CNPG has {item:?}"));
        };
        *found.entry(why).or_default() += 1;
    }
    Ok(found)
}

/// How the samples were taken in.
#[derive(Debug, Default, PartialEq, Eq)]
struct Counts {
    /// The recording could not decode the file.
    decode_errors: usize,
    /// The recorded run failed.
    cnpg_errors: usize,
    /// pg_argus refuses the file, or disables the query.
    refused: usize,
    /// `runonserver` excludes the server that the sample was recorded on.
    server_not_run: usize,
    /// The predicate gave no row or false.
    predicate_not_run: usize,
    /// The result has another number of columns than the query defines.
    column_mismatches: usize,
    /// Compared with the recording.
    compared: usize,
    /// Rows of the compared samples.
    rows: usize,
    /// Series of the compared samples that pg_argus gives.
    series: usize,
}

const COUNTS: Counts = Counts {
    decode_errors: 6,
    cnpg_errors: 35,
    refused: 20,
    server_not_run: 2,
    predicate_not_run: 19,
    column_mismatches: 8,
    compared: 526,
    rows: 3774,
    series: 3286,
};

#[test]
fn every_sample_matches_cnpg() {
    let samples = samples();
    let mut counts = Counts::default();
    let mut problems = Vec::new();
    let mut observed: Vec<(String, Why, usize)> = Vec::new();
    let mut refused: Vec<&str> = Vec::new();
    for sample in samples.as_array().unwrap() {
        let name = sample["name"].as_str().unwrap();
        let yaml = sample["yaml"].as_str().unwrap();
        if !sample["decode_errors"].is_null() {
            counts.decode_errors += 1;
            continue;
        }
        if !sample["error"].is_null() {
            counts.cnpg_errors += 1;
            continue;
        }
        let compiled = parse_file(yaml.as_bytes()).ok().and_then(|file| {
            let (key, q) = file.queries.into_iter().next()?;
            compile(&key, &q, &options()).ok()
        });
        let Some(c) = compiled else {
            counts.refused += 1;
            if !sample["metrics"].as_array().unwrap().is_empty() {
                refused.push(name);
            }
            continue;
        };
        for m in sample["metrics"].as_array().unwrap() {
            if let Some(help) = m.get("help").filter(|h| !h.is_null()) {
                let help = String::from_utf8(raw(help)).unwrap();
                let metric = m["name"].as_str().unwrap();
                if !c
                    .metrics
                    .iter()
                    .any(|d| d.name == metric && *d.description == *help)
                {
                    problems.push(format!("{name}: {metric} has another description"));
                }
            }
        }
        if !server_allows(&c, sample) {
            counts.server_not_run += 1;
            continue;
        }
        if !query_runs(&sample["predicate"]) {
            counts.predicate_not_run += 1;
            continue;
        }
        let columns = names(sample);
        if columns.len() != c.expected_columns {
            counts.column_mismatches += 1;
            // The run fails and exports nothing; the recording exports nothing
            // either.
            let mut b = RunBuilder::new(
                &c,
                Limits {
                    max_series: usize::MAX,
                    max_label_len: usize::MAX,
                },
            );
            let e = b.columns(&columns).unwrap_err();
            assert_eq!((e.expected, e.actual), (c.expected_columns, columns.len()));
            assert!(b.row(&[]).is_break(), "{name}");
            assert!(b.finish().series.is_empty(), "{name}");
            assert!(sample["metrics"].as_array().unwrap().is_empty(), "{name}");
            continue;
        }
        let rows = cells(sample);
        let r = run(&c, sample, &rows);
        counts.compared += 1;
        counts.rows += rows.len();
        counts.series += r.series.len();
        match differences(name, &c, sample, &rows, &r, expected(sample)) {
            Ok(found) => {
                for (why, n) in found {
                    if why != Why::Duplicate || n > 0 {
                        observed.push((name.to_owned(), why, n));
                    }
                }
            }
            Err(e) => problems.push(e),
        }
    }
    assert!(
        problems.is_empty(),
        "{} problems:\n{}",
        problems.len(),
        problems.join("\n")
    );
    eprintln!("{counts:?}");
    let listed: Vec<&str> = REFUSED.iter().map(|(name, _)| *name).collect();
    assert_eq!(refused, listed, "refused, with metrics in CNPG");
    let listed: Vec<(String, Why, usize)> = EXCEPTIONS
        .iter()
        .map(|(n, w, k)| ((*n).to_owned(), *w, *k))
        .collect();
    let sections: Vec<String> = observed
        .iter()
        .map(|(n, w, k)| format!("{n}: {w:?} ({k}), design {}", w.section()))
        .collect();
    assert_eq!(
        observed,
        listed,
        "differences found:\n{}",
        sections.join("\n")
    );
    assert_eq!(counts, COUNTS);
}
