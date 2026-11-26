//! Tests of the query definitions (design sections 5, 6.1 and 6.2) against
//! CNPG's `ParseQueries`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

mod common;

use argus_core::definition::{
    Column, Query, QueryFile, Usage, Warning, WarningKind, merge, parse_file,
};
use argus_core::yaml::events;
use common::{
    DEPTH, NODES, READER_REFUSES, group_refusal, input, on_small_stack, reader_group, within,
    yaml_documents,
};

/// How pg_argus differs from CNPG on a document.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Difference {
    /// CNPG accepts it; pg_argus refuses it with this error.
    Refused(&'static str),
    /// The queries are equal but for the mappings of columns.
    Mapping,
    /// CNPG refuses it; pg_argus accepts it, with so many queries.
    Accepted(usize),
}

/// The documents that CNPG accepts and pg_argus refuses, besides those of
/// [`READER_REFUSES`], with the error and where the specification states it.
const REFUSED: &[(&str, &str, &str)] = &[
    (
        "edge/alias_nodes_110000",
        "line 4: document has more than 100000 nodes",
        NODES,
    ),
    (
        "edge/alias_self_root",
        "line 2: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/alias_self_unknown",
        "line 2: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/bomb",
        "line 7: document has more than 100000 nodes",
        NODES,
    ),
    (
        "edge/deep_alias_chain",
        "line 105: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_alias_chain_300",
        "line 256: collections are nested deeper than 255 levels",
        DEPTH,
    ),
];

/// The other differences, with where the specification states them.
const OTHER: &[(&str, Difference, &str)] = &[
    (
        "edge/alias_ratio_above_99",
        Difference::Accepted(241),
        "section 5: CNPG refuses a file whose aliases make up more than 99 % of its nodes",
    ),
    (
        "edge/mapping_metrics_mapping",
        Difference::Mapping,
        "section 6.2: metrics_mapping is read",
    ),
];

fn known() -> BTreeMap<&'static str, Difference> {
    let refused = READER_REFUSES
        .iter()
        .chain(REFUSED)
        .map(|&(name, error, _)| (name, Difference::Refused(error)));
    let other = OTHER
        .iter()
        .map(|&(name, difference, _)| (name, difference));
    let known: BTreeMap<_, _> = refused.chain(other).collect();
    assert_eq!(
        known.len(),
        READER_REFUSES.len() + REFUSED.len() + OTHER.len(),
        "repeated document"
    );
    known
}

struct Document {
    name: String,
    input: Vec<u8>,
    /// What CNPG reads, or its errors.
    result: Result<serde_json::Value, Vec<String>>,
}

fn documents() -> Vec<Document> {
    yaml_documents()
        .iter()
        .map(|row| Document {
            name: row["name"].as_str().unwrap().to_owned(),
            input: input(row),
            result: match &row["decode_errors"] {
                serde_json::Value::Null => Ok(row["queries"].clone()),
                errors => Err(errors
                    .as_array()
                    .unwrap()
                    .iter()
                    // An error can have text that is not UTF-8.
                    .map(|e| e.as_str().unwrap_or("not UTF-8").to_owned())
                    .collect()),
            },
        })
        .collect()
}

fn text(value: &serde_json::Value) -> Arc<str> {
    value
        .as_str()
        .unwrap_or_else(|| panic!("not a text: {value}"))
        .into()
}

fn list(value: &serde_json::Value) -> &[serde_json::Value] {
    value.as_array().unwrap()
}

fn go_column(value: &serde_json::Value) -> Column {
    Column {
        name: text(&value["column"]),
        usage: match value["usage"].as_str().unwrap() {
            "LABEL" => Some(Usage::Label),
            "COUNTER" => Some(Usage::Counter),
            "GAUGE" => Some(Usage::Gauge),
            "HISTOGRAM" => Some(Usage::Histogram),
            "MAPPEDMETRIC" => Some(Usage::MappedMetric),
            "DURATION" => Some(Usage::Duration),
            "DISCARD" => Some(Usage::Discard),
            _ => None,
        },
        description: text(&value["description"]),
        mapping: list(&value["metric_mapping"])
            .iter()
            .map(|pair| {
                let bits = u64::from_str_radix(pair[1].as_str().unwrap(), 16).unwrap();
                (text(&pair[0]), f64::from_bits(bits))
            })
            .collect(),
        rename: text(&value["name"]),
    }
}

/// CNPG's queries. The columns of an element of `metrics` are sorted.
fn go_queries(value: &serde_json::Value) -> BTreeMap<String, Query> {
    list(value)
        .iter()
        .map(|q| {
            let flag = |key: &str| q[key].as_bool().unwrap();
            let query = Query {
                name: text(&q["name"]),
                sql: text(&q["query"]),
                predicate: text(&q["predicate_query"]),
                primary: flag("primary") || flag("master"),
                run_on_server: text(&q["runonserver"]),
                target_databases: list(&q["target_databases"]).iter().map(text).collect(),
                columns: list(&q["metrics"])
                    .iter()
                    .flat_map(list)
                    .map(go_column)
                    .collect(),
            };
            (q["key"].as_str().unwrap().to_owned(), query)
        })
        .collect()
}

/// Sorts the columns of each element of `metrics` by name, as in the fixture.
fn sort_columns(queries: &mut BTreeMap<String, Query>, go: &serde_json::Value) {
    for q in list(go) {
        let Some(query) = queries.get_mut(q["key"].as_str().unwrap()) else {
            continue;
        };
        let mut start = 0;
        for element in list(&q["metrics"]) {
            let end = start + list(element).len();
            if let Some(columns) = query.columns.get_mut(start..end) {
                columns.sort_by(|a, b| a.name.cmp(&b.name));
            }
            start = end;
        }
    }
}

/// The queries as text. It tells -0 from 0, and takes one NaN for another.
fn describe(queries: &BTreeMap<String, Query>) -> String {
    format!("{queries:#?}")
}

fn without_mappings(queries: &BTreeMap<String, Query>) -> BTreeMap<String, Query> {
    let mut queries = queries.clone();
    for column in queries.values_mut().flat_map(|q| &mut q.columns) {
        column.mapping.clear();
    }
    queries
}

/// How `ours` differs from what CNPG reads, or `same`.
fn compare(d: &Document, ours: &Result<QueryFile, String>) -> String {
    match (&d.result, ours) {
        (Err(_), Err(_)) => "same".to_owned(),
        (Err(_), Ok(file)) => format!("{:?}", Difference::Accepted(file.queries.len())),
        (Ok(_), Err(e)) => format!("Refused({e:?})"),
        (Ok(value), Ok(file)) => {
            let go = go_queries(value);
            let mut queries = file.queries.clone();
            sort_columns(&mut queries, value);
            let (a, b) = (describe(&go), describe(&queries));
            if a == b {
                "same".to_owned()
            } else if describe(&without_mappings(&go)) == describe(&without_mappings(&queries)) {
                "Mapping".to_owned()
            } else {
                format!("CNPG {a}\nours {b}")
            }
        }
    }
}

#[test]
fn definitions_match_go() {
    let documents = documents();
    assert_eq!(documents.len(), 3868, "fixture size changed");
    let known = known();
    let (mut accepted, mut refused, mut differing, mut cache_seconds, mut groups) = (0, 0, 0, 0, 0);
    let mut report = String::new();
    for d in &documents {
        match d.result {
            Ok(_) => accepted += 1,
            Err(_) => refused += 1,
        }
        let ours = parse_file(&d.input).map_err(|e| e.to_string());
        let found = compare(d, &ours);
        let expected = match known.get(&*d.name) {
            Some(difference) => format!("{difference:?}"),
            None if refused_for_cache_seconds(d) && events(&d.input).is_ok() => {
                cache_seconds += 1;
                let without = parse_file(&without_cache_seconds(d)).unwrap();
                format!("{:?}", Difference::Accepted(without.queries.len()))
            }
            None => match reader_group(&d.name) {
                Some((error, _)) => {
                    if let Some(wrong) =
                        group_refusal(error, ours.as_ref().map(|_| ()).map_err(Clone::clone))
                    {
                        writeln!(report, "{}: {wrong}", d.name).unwrap();
                    }
                    groups += usize::from(found != "same");
                    if d.result.is_ok() {
                        found.clone()
                    } else {
                        "same".to_owned()
                    }
                }
                None => "same".to_owned(),
            },
        };
        if found != "same" {
            differing += 1;
        }
        if found != expected {
            writeln!(report, "{}: expected {expected}, found {found}", d.name).unwrap();
        }
    }
    for name in known.keys() {
        if !documents.iter().any(|d| d.name == *name) {
            writeln!(report, "{name}: no such document").unwrap();
        }
    }
    assert!(report.is_empty(), "{report}");
    assert_eq!(accepted, 1612, "documents that CNPG accepts");
    assert_eq!(refused, 2256, "documents that CNPG refuses");
    assert_eq!(
        differing,
        known.len() + cache_seconds + groups,
        "differences"
    );
    assert_eq!(
        cache_seconds, CACHE_SECONDS_COUNT,
        "refused for cache_seconds only"
    );
}

/// The documents that CNPG refuses for `cache_seconds` only.
const CACHE_SECONDS_COUNT: usize = 46;

/// Whether CNPG refuses the document for `cache_seconds` only: a value there,
/// or errors that each are a value that is not a `uint64`. Section 6.1 states
/// that the key is ignored, so pg_argus reads the file as it is without the
/// key, once the YAML reader takes it (section 5).
fn refused_for_cache_seconds(d: &Document) -> bool {
    d.result.as_ref().is_err_and(|errors| {
        d.name.starts_with("scalar/cache_seconds/")
            || d.name.starts_with("edge/cache_seconds_value_")
            || errors.iter().all(|e| e.ends_with(" into uint64"))
    })
}

/// The input of `d` without `cache_seconds`.
fn without_cache_seconds(d: &Document) -> Vec<u8> {
    // These two have the key in a flow mapping, not on a line of its own.
    match &*d.name {
        "edge/cache_seconds_bad_merge" => return b"x: &x {}\na:\n  <<: *x\n".to_vec(),
        "edge/cache_seconds_bad_two" => return b"a: {}\nb: {}\n".to_vec(),
        _ => {}
    }
    let lines: Vec<&[u8]> = d
        .input
        .split(|&b| b == b'\n')
        .filter(|line| !line.trim_ascii_start().starts_with(b"cache_seconds"))
        .collect();
    lines.join(&b'\n')
}

/// The files that CNPG refuses for `cache_seconds` only read as the same
/// files without the key. The stripped text is itself a fixture where CNPG's
/// recorded result is the reference; where it is not, the reference is
/// pg_argus's own reading of the stripped text. The file that CNPG refuses for
/// its aliases has no such key: its queries all have to equal the one that the
/// aliases stand for.
#[test]
fn accepted_files_read_as_without_cache_seconds() {
    let documents = documents();
    let (mut recorded, mut own) = (0, 0);
    for d in documents.iter().filter(|d| refused_for_cache_seconds(d)) {
        let name = &d.name;
        if events(&d.input).is_err() {
            continue;
        }
        let ours = parse_file(&d.input).unwrap_or_else(|e| panic!("{name}: {e}"));
        let stripped = without_cache_seconds(d);
        let reference = match documents.iter().find(|s| s.input == stripped) {
            Some(Document {
                result: Ok(value), ..
            }) => {
                recorded += 1;
                let go = go_queries(value);
                let mut theirs = ours.queries.clone();
                sort_columns(&mut theirs, value);
                assert_eq!(describe(&go), describe(&theirs), "{name}");
                continue;
            }
            _ => {
                own += 1;
                parse_file(&stripped).unwrap_or_else(|e| panic!("{name}: {e}"))
            }
        };
        assert_eq!(
            describe(&reference.queries),
            describe(&ours.queries),
            "{name}"
        );
    }
    // The ones without a fixture: `edge/cache_seconds_bad_merge`,
    // `edge/cache_seconds_bad_two`, `edge/cache_seconds_bad_only` and the 11
    // of `edge/cache_seconds_value_*` that CNPG refuses.
    assert_eq!(
        (recorded, own),
        (32, 14),
        "references of the stripped texts"
    );
    let d = documents
        .iter()
        .find(|d| d.name == "edge/alias_ratio_above_99")
        .unwrap();
    let ours = parse_file(&d.input).unwrap();
    assert_eq!(ours.queries.len(), 241);
    let aliased = &ours.queries["x"];
    assert!(ours.queries.values().all(|q| q == aliased));
}

/// A warning for each column without a usage, and for each `metrics_mapping`
/// that cannot be read.
#[test]
fn warnings_of_the_fixtures() {
    let (mut warnings, mut unmapped) = (0, 0);
    for d in documents() {
        let Ok(file) = parse_file(&d.input) else {
            continue;
        };
        warnings += file.warnings.len();
        unmapped += file
            .queries
            .values()
            .flat_map(|q| &q.columns)
            .filter(|c| c.usage.is_none())
            .count();
        let lines = d.input.split(|&b| b == b'\n').count();
        for w in &file.warnings {
            assert!(
                file.queries[w.query()]
                    .columns
                    .iter()
                    .any(|c| &*c.name == w.column()),
                "{}: {w}",
                d.name
            );
            assert!((1..=lines).contains(&usize::try_from(w.line()).unwrap()));
        }
    }
    assert_eq!((warnings, unmapped), (347, 345));
}

fn file(input: &str) -> QueryFile {
    parse_file(input.as_bytes()).unwrap_or_else(|e| panic!("{input:?}: {e}"))
}

fn query(input: &str, key: &str) -> Query {
    file(input).queries.remove(key).expect(key)
}

/// The columns of query `q`, with `body` as the value of `metrics`.
fn columns(body: &str) -> Vec<Column> {
    query(&format!("q:\n  metrics: {body}\n"), "q").columns
}

fn column_names(body: &str) -> Vec<String> {
    columns(body).iter().map(|c| c.name.to_string()).collect()
}

/// The mapping of column `c`, with `body` as its definition.
fn mapping(body: &str) -> Vec<(String, f64)> {
    let column = columns(&format!("[c: {body}]")).remove(0);
    column
        .mapping
        .iter()
        .map(|(text, &value)| (text.to_string(), value))
        .collect()
}

fn pairs(pairs: &[(&str, f64)]) -> Vec<(String, f64)> {
    pairs.iter().map(|&(t, v)| (t.to_owned(), v)).collect()
}

fn error_text(input: &str) -> String {
    match parse_file(input.as_bytes()) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("{input:?} must be refused"),
    }
}

fn warnings(input: &str) -> Vec<String> {
    file(input).warnings.iter().map(|w| w.to_string()).collect()
}

fn warning_line(input: &str) -> u32 {
    file(input).warnings[0].line()
}

#[test]
fn every_key_is_read() {
    let q = query(
        "a:\n  query: SELECT 1\n  predicate_query: SELECT true\n  master: true\n  \
         runonserver: '>=17'\n  target_databases: [x, 'y*']\n  name: b\n  cache_seconds: 30\n  \
         metrics:\n  - c: {usage: MAPPEDMETRIC, description: d, name: e, pg_version: '<10', \
         metric_mapping: {up: 1}}\n",
        "a",
    );
    assert_eq!(
        q,
        Query {
            name: "b".into(),
            sql: "SELECT 1".into(),
            predicate: "SELECT true".into(),
            primary: true,
            run_on_server: ">=17".into(),
            target_databases: vec!["x".into(), "y*".into()],
            columns: vec![Column {
                name: "c".into(),
                usage: Some(Usage::MappedMetric),
                description: "d".into(),
                mapping: BTreeMap::from([("up".into(), 1.0)]),
                rename: "e".into(),
            }],
        }
    );
    for (input, primary) in [
        ("{}", false),
        ("{primary: true}", true),
        ("{master: true, primary: false}", true),
        ("{master: false, primary: true}", true),
        ("{master: false, primary: false}", false),
    ] {
        assert_eq!(query(&format!("a: {input}"), "a").primary, primary);
    }
}

#[test]
fn a_file_without_queries() {
    for input in [
        "", "\n", "# x\n", "---\n", "~\n", "{}\n", "null", "<<", "--- ~",
    ] {
        assert_eq!(file(input), QueryFile::default(), "{input:?}");
    }
    for (input, found) in [
        ("[]", "a list"),
        ("foo", "\"foo\""),
        ("\"\"", "\"\""),
        ("1", "\"1\""),
        ("!!map x", "\"x\" with the tag \"!!map\""),
    ] {
        assert_eq!(
            error_text(input),
            format!("line 1: expected a mapping, found {found}")
        );
    }
    assert_eq!(query("a:\n", "a"), Query::default());
}

/// `unstated`: section 6.3 states this difference for the values of a result,
/// and nothing states it for the numbers of a file. Go reads a number of more
/// than 800 digits before the point as a power of ten too small.
#[test]
fn a_number_of_more_than_800_digits_is_read_correctly() {
    let number = format!("531768413308089196798{}e-637", "0".repeat(808));
    let value = mapping(&format!("{{metric_mapping: {{k: {number}}}}}"))[0].1;
    assert_eq!(value, 5.317_684_133_080_892e191);
    assert_ne!(value.to_bits(), 0x61b7_a3cd_b9a7_75e7, "Go's value");
}

/// The text of `edge/text_*` and `edge/usage_*` is compared with Go; these
/// are the errors of pg_argus.
#[test]
fn text_is_taken_as_written() {
    for (text, message) in [
        ("[]", "expected text for \"name\", found a list"),
        ("{}", "expected text for \"name\", found a mapping"),
        ("!!int x", "\"x\" is not valid for the tag \"!!int\""),
        ("!!bool yes", "\"yes\" is not valid for the tag \"!!bool\""),
        ("!!null x", "\"x\" is not valid for the tag \"!!null\""),
        (
            "!!timestamp x",
            "\"x\" is not valid for the tag \"!!timestamp\"",
        ),
        ("!!binary aGk", "!!binary text is not valid base64"),
    ] {
        assert_eq!(
            error_text(&format!("a:\n  name: {text}\n")),
            format!("line 2: {message}")
        );
    }
}

#[test]
fn both_keys_of_the_mapping_are_read() {
    let one = pairs(&[("x", 1.0)]);
    assert_eq!(mapping("{metric_mapping: {x: 1}}"), one);
    assert_eq!(mapping("{metrics_mapping: {x: 1}}"), one);
    for body in [
        "{metric_mapping: {x: 1}, metrics_mapping: {x: 2, y: 3}}",
        "{metrics_mapping: {x: 2, y: 3}, metric_mapping: {x: 1}}",
        // CNPG does not know the second one, so it can be there twice.
        "{description: &m metrics_mapping, metrics_mapping: {x: 2}, *m : {x: 1}}",
        // What loses is not read.
        "{metrics_mapping: foo, metric_mapping: {x: 1}}",
        // An empty one is none.
        "{metric_mapping: ~, metrics_mapping: {x: 1}}",
        "{metric_mapping: <<, metrics_mapping: {x: 1}}",
        "{<<: {metrics_mapping: {x: 1}}, usage: GAUGE}",
    ] {
        assert_eq!(mapping(body), one, "{body}");
    }
    assert!(mapping("{metric_mapping: {}, metrics_mapping: {x: 1}}").is_empty());
    assert!(mapping("{metrics_mapping: ~}").is_empty());
    for body in [
        "{metric_mapping: foo}",
        "{metric_mapping: [x]}",
        "{metric_mapping: {x: y}}",
        "{metric_mapping: {x: 1, x: 1}}",
        "{metric_mapping: {[x]: 1}}",
    ] {
        error_text(&format!("q: {{metrics: [c: {body}]}}"));
    }
    // Null keys are ignored, with whatever they have.
    assert_eq!(
        mapping("{metric_mapping: {yes: 1, 2: 2, ~: foo, 1.50: 4, \"\": 5, true: ~}}"),
        pairs(&[
            ("", 5.0),
            ("1.50", 4.0),
            ("2", 2.0),
            ("true", 0.0),
            ("yes", 1.0)
        ])
    );
}

#[test]
fn a_metrics_mapping_that_cannot_be_read_is_ignored() {
    for (body, message) in [
        (
            "foo",
            "expected a mapping for \"metrics_mapping\", found \"foo\"",
        ),
        ("{x: 1, y: z}", "expected a number for \"y\", found \"z\""),
        ("{x: 1, x: 1}", "mapping key \"x\" is already on line 3"),
        ("{x: !!int y}", "\"y\" is not valid for the tag \"!!int\""),
    ] {
        let input =
            format!("a:\n  metrics:\n  - c: {{usage: MAPPEDMETRIC, metrics_mapping: {body}}}\n");
        let file = file(&input);
        let column = &file.queries["a"].columns[0];
        assert_eq!(column.usage, Some(Usage::MappedMetric));
        assert!(column.mapping.is_empty());
        assert_eq!(
            warnings(&input),
            [format!(
                "line 3: query \"a\", column \"c\": metrics_mapping is ignored: {message}"
            )]
        );
    }
}

#[test]
fn columns_keep_the_order_of_the_file() {
    assert_eq!(
        column_names("[{z: , a: , m: }, {b: }]"),
        ["z", "a", "m", "b"]
    );
    // A column of another element is not the same entry.
    assert_eq!(column_names("[{c: }, {c: }]"), ["c", "c"]);
    // Null elements and merge keys are empty.
    assert_eq!(column_names("[~, {c: }, {}, <<, {d: <<, e: }]"), ["c", "e"]);
    assert_eq!(
        column_names("[{<<: {x: , c: }, z: , c: }]"),
        ["z", "c", "x"]
    );
    assert_eq!(column_names("~"), [""; 0]);
    // A key that repeats through an alias replaces the entry.
    let repeated = columns("[{&c c: {usage: GAUGE}, d: , *c : {usage: LABEL}}]");
    let names: Vec<_> = repeated.iter().map(|c| (&*c.name, c.usage)).collect();
    assert_eq!(names, [("c", Some(Usage::Label)), ("d", None)]);
    for body in [
        "c",
        "{c: }",
        "[c]",
        "[[c]]",
        "[{c: [GAUGE]}]",
        "[{c: GAUGE}]",
    ] {
        error_text(&format!("q:\n  metrics: {body}\n"));
    }
}

#[test]
fn a_usage_that_is_unknown_gives_a_warning() {
    let input = "a:\n  metrics:\n  - c: {usage: FOO}\n  - d: {usage: GAUGE}\n";
    let file = file(input);
    let usages: Vec<_> = file.queries["a"].columns.iter().map(|c| c.usage).collect();
    assert_eq!(usages, [None, Some(Usage::Gauge)]);
    assert_eq!(file.warnings.len(), 1);
    let warning = &file.warnings[0];
    assert_eq!(
        (warning.query(), warning.column(), warning.line()),
        ("a", "c", 3)
    );
    assert_eq!(
        warning.to_string(),
        "line 3: query \"a\", column \"c\": usage \"FOO\" is unknown, column is not mapped"
    );
    for (usage, found) in [
        ("LABEL", Some(Usage::Label)),
        ("COUNTER", Some(Usage::Counter)),
        ("GAUGE", Some(Usage::Gauge)),
        ("HISTOGRAM", Some(Usage::Histogram)),
        ("MAPPEDMETRIC", Some(Usage::MappedMetric)),
        ("DURATION", Some(Usage::Duration)),
        ("DISCARD", Some(Usage::Discard)),
        ("gauge", None),
        ("' GAUGE'", None),
        ("1", None),
    ] {
        let input = format!("a: {{metrics: [c: {{usage: {usage}}}]}}");
        assert_eq!(query(&input, "a").columns[0].usage, found, "{usage}");
        assert_eq!(warnings(&input).len(), usize::from(found.is_none()));
    }
    for body in ["", "~", "{}", "{usage: ~}", "{usage: \"\"}", "{usage: <<}"] {
        assert_eq!(
            warnings(&format!("a: {{metrics: [{{c: {body}}}]}}")),
            ["line 1: query \"a\", column \"c\": column has no usage and is not mapped"],
            "{body}"
        );
    }
    // The line is that of the usage, or of the column.
    for (input, line) in [
        ("a:\n  metrics:\n  - c:\n      usage: x\n", 4),
        ("a:\n  metrics:\n  - c:\n      name: x\n", 3),
        ("a:\n  name: &x x\n  metrics:\n  - c:\n      usage: *x\n", 5),
    ] {
        assert_eq!(warning_line(input), line, "{input:?}");
    }
    // The text of the file is cut and escaped.
    let long = "x".repeat(50);
    assert_eq!(
        warnings(&format!("\"a\\0\": {{metrics: [c: {{usage: {long}}}]}}")),
        [format!(
            "line 1: query \"a\\u{{0}}\", column \"c\": usage \"{}...\" is unknown, column is not \
             mapped",
            "x".repeat(40)
        )]
    );
}

/// The order of errors that the documentation of the module states.
#[test]
fn the_keys_of_a_mapping_are_read_before_its_values() {
    for (input, line) in [
        // A bad value of an earlier key, and then a key that is repeated, is
        // not text, or is in a mapping that is merged.
        ("a:\n  query: [x]\n  name: n\n  name: n\n", 4),
        ("a:\n  query: [x]\n  ? [k]\n  : v\n", 3),
        ("a:\n  query: [x]\n  <<:\n    ? [k]\n    : v\n", 4),
        ("a:\n  query: [x]\n  <<:\n    name: n\n    name: n\n", 5),
        // Of values, the first; what is below a value is part of it.
        ("a:\n  query: [x]\n  name: [y]\n", 2),
        ("a:\n  query: [x]\nb:\n  name: n\n  name: n\n", 2),
    ] {
        let e = parse_file(input.as_bytes()).unwrap_err();
        assert_eq!(e.line(), Some(line), "{input:?}: {e}");
    }
}

#[test]
fn repeated_keys_are_compared_as_go_does() {
    for (input, message) in [
        (
            "a: {}\nb: {}\na: {}\n",
            "line 3: mapping key \"a\" is already on line 1",
        ),
        (
            "a:\n  query: x\n  query: x\n",
            "line 3: mapping key \"query\" is already on line 2",
        ),
        (
            "a: {query: x, 'query': x}",
            "line 1: mapping key \"query\" is already on line 1",
        ),
        (
            "1: {}\n\"1\": {}\n",
            "line 2: mapping key \"1\" is already on line 1",
        ),
        (
            "a: {}\n!!str a: {}\n",
            "line 2: mapping key \"a\" is already on line 1",
        ),
        (
            "~: {}\n~: {}\n",
            "line 2: mapping key \"~\" is already on line 1",
        ),
        (
            "&x a: {}\n*x : {}\n*x : {}\n",
            "line 3: mapping key \"*x\" is already on line 2",
        ),
        (
            "<<: {}\n\"<<\": {}\n",
            "line 2: mapping key \"<<\" is already on line 1",
        ),
        (
            "<<: {}\n<<: {}\n",
            "line 2: mapping key \"<<\" is already on line 1",
        ),
        (
            "a: {<<: {query: x, query: x}}",
            "line 1: mapping key \"query\" is already on line 1",
        ),
        (
            "a: {<<: [{query: x}, {<<: {name: x, name: x}}], query: y, name: y}",
            "line 1: mapping key \"name\" is already on line 1",
        ),
        // Collections have no text, so two of a kind are the same key.
        (
            "? [a]\n: 1\n? [b]\n: 2\n",
            "line 3: mapping key \"[...]\" is already on line 1",
        ),
        (
            "? {a: b}\n: 1\n? {}\n: 2\n",
            "line 3: mapping key \"{...}\" is already on line 1",
        ),
        // One alone is no key either.
        (
            "? [a]\n: 1\n? {a: b}\n: 2\n",
            "line 1: expected text, found a list",
        ),
        // A field through an alias.
        (
            "a:\n  name: &q query\n  query: x\n  *q : y\n",
            "line 4: mapping key \"query\" is already on line 3",
        ),
    ] {
        assert_eq!(error_text(input), message, "{input:?}");
    }
    for (input, keys) in [
        ("~: {}\nnull: {}\n", &[][..]),
        ("true: {}\nTrue: {}\n", &["True", "true"]),
        ("1: {}\n0x1: {}\n", &["0x1", "1"]),
        ("a: {}\nA: {}\n", &["A", "a"]),
        // An alias is compared by its name.
        ("a: {name: &a b}\n*a : {}\n", &["a", "b"]),
        ("n: {name: &x n}\n*x : {query: r}\n", &["n"]),
        ("hi: {}\n!!binary aGk=: {}\n", &["hi"]),
    ] {
        let file = file(input);
        assert_eq!(file.queries.keys().collect::<Vec<_>>(), keys, "{input:?}");
    }
    // The later value replaces the earlier one, also when it is null, unless
    // it is a merge key.
    let sql = |input: &str| query(input, "n").sql.to_string();
    assert_eq!(sql("n: {name: &x n, query: q}\n*x : {query: r}\n"), "r");
    assert_eq!(sql("n: {name: &x n, query: q}\n*x : ~\n"), "");
    assert_eq!(sql("n: {name: &x n, query: q}\n*x : <<\n"), "q");
    assert_eq!(
        mapping("{metric_mapping: {&x x: 1, &y y: 1, &z z: 1, *x : 2, *y : ~, *z : <<}}"),
        pairs(&[("x", 2.0), ("y", 0.0), ("z", 1.0)])
    );
}

#[test]
fn merge_keys_have_the_precedence_of_go() {
    let name = |input: &str| {
        let q = query(input, "a");
        (q.name.to_string(), q.sql.to_string())
    };
    let pair = |name: &str, sql: &str| (name.to_owned(), sql.to_owned());
    for (input, expected) in [
        ("a: {<<: {name: x, query: y}, name: n}", pair("n", "y")),
        ("a: {name: n, <<: {name: x, query: y}}", pair("n", "y")),
        // The first of a list wins.
        ("a: {<<: [{name: x}, {name: y, query: z}]}", pair("x", "z")),
        // What a source merges comes after what it states, and before the next
        // source.
        (
            "a: {<<: [{<<: {name: x, query: x}, query: s}, {name: y}]}",
            pair("x", "s"),
        ),
        (
            "x: &x {query: q, name: n}\ny: &y {<<: *x, query: r}\na: {<<: *y}",
            pair("n", "r"),
        ),
        ("a: {<<: [], name: n}", pair("n", "")),
        ("a: {<<: {}, name: n}", pair("n", "")),
        // A null that the mapping states is stated.
        ("a: {<<: {name: x}, name: ~}", pair("", "")),
        ("a: {!!merge <<: {name: x}}", pair("x", "")),
        ("a: {!!merge foo: {name: x}}", pair("x", "")),
        ("a: {!!merge 'foo': {name: x}}", pair("x", "")),
        // Of two merge keys with different texts the last one counts.
        (
            "a: {<<: {name: x, query: x}, !!merge foo: {name: y}}",
            pair("y", ""),
        ),
        ("a: {<<: 1, !!merge foo: {name: y}}", pair("y", "")),
        // Not merge keys.
        ("a: {\"<<\": {name: x}}", pair("", "")),
        ("a: {!!str <<: {name: x}}", pair("", "")),
        ("a: {! <<: {name: x}}", pair("", "")),
        ("x: {name: &m <<}\na: {*m : {name: x}}", pair("", "")),
        ("x: {name: &m '<<'}\na: {*m : {name: x}}", pair("", "")),
        // A source can be there twice.
        (
            "x: &x {name: x}\na: {<<: [*x, *x], query: q}",
            pair("x", "q"),
        ),
        // Keys are compared as text.
        ("<<: {1: {name: x}}\na: {}\n!!str 1: {}", pair("", "")),
        ("a: {<<: {!!binary bmFtZQ==: x}, query: q}", pair("x", "q")),
        ("a: {<<: {!!binary bmFtZQ==: x}, name: n}", pair("n", "")),
        // An overridden value is not read.
        (
            "a: {<<: {primary: foo, name: x}, primary: true}",
            pair("x", ""),
        ),
        // A null key of a source is ignored.
        ("a: {<<: {~: foo, name: x}}", pair("x", "")),
        ("<<: [{a: {name: x}}, {a: {name: y}}]", pair("x", "")),
        ("<<: {a: {name: x}}\na: {query: q}", pair("", "q")),
    ] {
        assert_eq!(name(input), expected, "{input:?}");
    }
    assert_eq!(
        mapping("{metric_mapping: {<<: {1: 1, x: 3}, 1: 2}}"),
        pairs(&[("1", 2.0), ("x", 3.0)])
    );
    // Within one mapping a repeat stays.
    assert_eq!(
        mapping("{metric_mapping: {<<: {&x x: 1, *x : 2}, &y y: 3, *y : 4}}"),
        pairs(&[("x", 2.0), ("y", 4.0)])
    );
    for value in [
        "", "~", "1", "x", "[1]", "[~]", "[[{}]]", "*s", "*l", "[*l]",
    ] {
        let input = format!("s: {{name: &s x, target_databases: &l [x]}}\na:\n  <<: {value}\n");
        assert_eq!(
            error_text(&input),
            "line 3: merge key needs a mapping or a list of mappings"
        );
    }
    assert!(parse_file(b"a: {foo: {<<: 1}}").is_ok());
    for input in [
        "a: {<<: {[x]: 1}}",
        "a: {<<: {!!int x: 1}}",
        "a: {<<: {name: {}}}",
        "a: {<<: {<<: 1}}",
    ] {
        error_text(input);
    }
}

#[test]
fn names_that_postgresql_cannot_hold_are_accepted() {
    let input = "\"a\\0\":\n  name: \"\\0\"\n  target_databases: [\"\\x01\\uFFFE\"]\n  metrics:\n  \
                 - \"c\\0\": {usage: GAUGE, name: \"\\x7f\"}\n";
    let q = query(input, "a\0");
    assert_eq!(&*q.name, "\0");
    assert_eq!(&*q.target_databases[0], "\u{1}\u{fffe}");
    assert_eq!(
        (&*q.columns[0].name, &*q.columns[0].rename),
        ("c\0", "\u{7f}")
    );
    // Messages have none of these characters.
    assert_eq!(
        error_text("a: {primary: \"x\\0\\x01\\n\"}"),
        "line 1: expected a boolean for \"primary\", found \"x\\u{0}\\u{1}\\n\""
    );
}

#[test]
fn error_messages_follow_the_style_guide() {
    for (input, line, message) in [
        (
            "a: {\n primary: 1}",
            2,
            "expected a boolean for \"primary\", found \"1\"",
        ),
        (
            "a: {\n primary: []}",
            2,
            "expected a boolean for \"primary\", found a list",
        ),
        (
            "a: {\n primary: !foo yes}",
            2,
            "expected a boolean for \"primary\", found \"yes\" with the tag \"!foo\"",
        ),
        ("a:\n  1", 2, "expected a mapping for \"a\", found \"1\""),
        (
            "a: {metrics: {}}",
            1,
            "expected a list for \"metrics\", found a mapping",
        ),
        (
            "a: {name: &x {}}\nb: {name: *x}",
            1,
            "expected text for \"name\", found a mapping",
        ),
        (
            "a: {target_databases: [[]]}",
            1,
            "expected text for \"target_databases\", found a list",
        ),
        (
            "a: {metrics: [x]}",
            1,
            "expected a mapping for \"metrics\", found \"x\"",
        ),
        (
            "a: {metrics: [c: 1]}",
            1,
            "expected a mapping for \"c\", found \"1\"",
        ),
        (
            "a: {metrics: [c: {metric_mapping: {x: y}}]}",
            1,
            "expected a number for \"x\", found \"y\"",
        ),
        ("a: [", 1, "bracket is not closed"),
    ] {
        let e = parse_file(input.as_bytes()).unwrap_err();
        assert_eq!(e.line(), Some(line), "{input:?}");
        assert_eq!(e.to_string(), format!("line {line}: {message}"));
        let _: &dyn std::error::Error = &e;
    }
    assert_eq!(parse_file(b"\xff\xfe").unwrap_err().line(), None);
    let mut seen = 0;
    for d in documents() {
        let Err(e) = parse_file(&d.input) else {
            continue;
        };
        seen += 1;
        let text = e.to_string();
        assert!(!text.ends_with(['.', '\n']), "{}: {text}", d.name);
        assert!(!text.chars().any(char::is_control), "{}: {text}", d.name);
        assert!(text.len() < 300, "{}: {text}", d.name);
        match e.line() {
            Some(line) => assert!(text.starts_with(&format!("line {line}: "))),
            None => assert_eq!(text, "UTF-16 is not supported", "{}", d.name),
        }
    }
    assert_eq!(seen, 2282);
    let long = "é".repeat(100);
    assert_eq!(
        error_text(&format!("a: {{primary: {long}}}")),
        format!(
            "line 1: expected a boolean for \"primary\", found \"{}...\"",
            "é".repeat(40)
        )
    );
}

#[test]
fn files_are_merged_in_order() {
    let files = vec![
        file("a: {name: 1}\nb: {name: 1}\nc: {metrics: [d: ]}"),
        file("b: {name: 2}\nd: {name: 2}"),
        file("d: {name: 3}\nb: {}"),
    ];
    let merged = merge(files);
    let names: Vec<_> = merged
        .queries
        .iter()
        .map(|(key, q)| (key.as_str(), &*q.name))
        .collect();
    assert_eq!(names, [("a", "1"), ("b", ""), ("c", ""), ("d", "3")]);
    assert_eq!(merged.overridden, ["b", "d"]);
    let none = merge(Vec::new());
    assert!(none.queries.is_empty() && none.overridden.is_empty());
}

/// What aliases stand for is shared, not copied.
#[test]
fn aliased_text_is_shared() {
    let q = query(
        "a: {query: &q text, name: *q, target_databases: [*q, *q], metrics: [c: &c {description: \
         d, metric_mapping: {k: 1}}, d: *c]}",
        "a",
    );
    assert!(Arc::ptr_eq(&q.sql, &q.name));
    assert!(q.target_databases.iter().all(|d| Arc::ptr_eq(d, &q.sql)));
    assert!(Arc::ptr_eq(
        &q.columns[0].description,
        &q.columns[1].description
    ));
    let key = |i: usize| q.columns[i].mapping.keys().next().unwrap();
    assert!(Arc::ptr_eq(key(0), key(1)));
}

#[test]
fn nested_merges_need_little_stack() {
    on_small_stack(|| {
        // The root, the query and 253 sources.
        let input = format!("a: {}{{name: x}}{}", "{<<: ".repeat(252), "}".repeat(252));
        assert_eq!(&*query(&input, "a").name, "x");
        let input = format!("a: {}{{<<: 1}}{}", "{<<: ".repeat(252), "}".repeat(252));
        error_text(&input);
    });
}

/// The inputs that would be slow if keys were compared pairwise, or if merged
/// entries were copied on each level.
#[test]
fn large_files_are_read_fast() {
    let numbers = |n: usize| (0..n).map(|i| format!("{i:x}: ,"));
    let keys: String = numbers(49_700).collect();
    let nested: String = "{<<: ".repeat(250) + "{" + &keys + "}" + &"}".repeat(250);
    // Each mapping of the chain merges all before it.
    let mut chain = String::from("x0: &x0 {k0: 1}\n");
    for i in 1..=200 {
        writeln!(chain, "x{i}: &x{i} {{<<: *x{}, k{i}: 1}}", i - 1).unwrap();
    }
    let aliases: String = (0..24_000).map(|i| format!("  - &a{i:x}\n")).collect();
    let alias_keys: String = (0..24_000).map(|i| format!("*a{i:x} : ,")).collect();
    for (what, input, queries) in [
        ("keys", format!("{{{keys}}}"), 49_700),
        ("nested merges", nested, 49_700),
        ("merge chain", chain, 201),
        (
            "mapping",
            format!("a: {{metrics: [c: {{metric_mapping: {{{keys}}}}}]}}"),
            1,
        ),
        ("columns", format!("a: {{metrics: [{{{keys}}}]}}"), 1),
        (
            "alias keys",
            format!("a:\n  foo:\n{aliases}  metrics: [c: {{metric_mapping: {{{alias_keys}}}}}]\n"),
            1,
        ),
        (
            "long aliased keys",
            format!(
                "a: {{name: &x {}, metrics: [{}]}}",
                "x".repeat(160_000),
                "{*x : },".repeat(100)
            ),
            1,
        ),
    ] {
        assert!(input.len() <= 1 << 20, "{what}: {}", input.len());
        let start = Instant::now();
        let file = file(&input);
        let elapsed = start.elapsed();
        assert_eq!(file.queries.len(), queries, "{what}");
        assert!(
            elapsed < within(Duration::from_secs(5)),
            "{what}: {elapsed:?}"
        );
    }
}

#[test]
fn every_input_is_read_or_refused() {
    // Cut anywhere, a document is an error or a file.
    let mut read = 0;
    for d in documents() {
        if d.input.len() > 300 || !d.name.starts_with("edge/") {
            continue;
        }
        for end in 0..d.input.len() {
            read += usize::from(parse_file(&d.input[..end]).is_ok());
        }
    }
    assert!(read > 1000, "{read}");
}

/// The error is the first of the file, as Go decodes the keys in file order.
#[test]
fn the_first_error_is_the_first_in_the_file() {
    for (input, line) in [
        ("q1:\n  metrics: 'a: b'\n  primary: >\n    N\n", 2),
        ("q1:\n  primary: x\n  metrics: 'a: b'\n", 2),
        ("q1:\n  name: []\n  query: []\n", 2),
        ("q1:\n  query: []\n  name: []\n", 2),
        (
            "q1:\n  metrics:\n  - c:\n      name: []\n      usage: []\n  primary: maybe\n",
            4,
        ),
        (
            "q1:\n  metrics:\n  - c:\n      usage: []\n      name: []\n  primary: maybe\n",
            4,
        ),
    ] {
        let e = parse_file(input.as_bytes()).unwrap_err();
        assert_eq!(e.line(), Some(line), "{input:?}: {e}");
    }
}

#[test]
fn a_warning_has_a_kind() {
    let kinds = |input: &str| -> Vec<WarningKind> {
        file(input).warnings.iter().map(Warning::kind).collect()
    };
    assert_eq!(
        kinds("a: {metrics: [{c: , d: {usage: FOO}, e: {usage: \"\"}}]}"),
        [
            WarningKind::MissingUsage,
            WarningKind::UnknownUsage,
            WarningKind::MissingUsage
        ]
    );
    assert_eq!(
        kinds("a: {metrics: [c: {usage: GAUGE, metrics_mapping: x}]}"),
        [WarningKind::IgnoredMapping]
    );
    assert!(kinds("a: {metrics: [c: {usage: GAUGE}]}").is_empty());
}

/// A mapping with `.nan` is not equal to itself, as `f64` is not: two files
/// are compared by the fingerprint of their compiled queries.
#[test]
fn a_nan_in_a_mapping_makes_a_query_unequal_to_itself() {
    let q = query(
        "a: {metrics: [c: {usage: MAPPEDMETRIC, metric_mapping: {x: .nan}}]}",
        "a",
    );
    assert_ne!(q, q.clone());
    assert_eq!(describe(&BTreeMap::from([("a".to_owned(), q.clone())])), {
        describe(&BTreeMap::from([("a".to_owned(), q)]))
    });
}
