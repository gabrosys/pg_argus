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
use common::within;

const YAML: &str = include_str!("fixtures/yaml.json");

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

const CONTROL: &str = "section 5: a control character anywhere in the file is refused";
const UTF8: &str = "section 5: invalid UTF-8 anywhere in the file is refused";
const UTF16: &str = "section 5: UTF-16 is refused";
const BINARY: &str = "section 5: !!binary text that is not UTF-8 is refused";
const DEPTH: &str = "section 5: nesting is limited to 255 levels";
const NODES: &str = "section 5: a document may have 100 000 nodes, with those of its aliases";
const VERSION: &str = "section 5: %YAML other than 1.1 before a later document is refused";
const KEY: &str = "section 5: an implicit key of more than 1024 characters is refused";
const SEPARATOR: &str = "appendix D: U+2028 and U+2029 are refused";
const MARK: &str = "appendix D: a byte order mark outside quoted and block text is refused";
const NEXT_DOCUMENT: &str = "appendix D: the start of the document after the first";

/// The documents that CNPG accepts and pg_argus refuses, with the error and
/// where the specification states it.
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
        "edge/bom_in_plain",
        "line 1: byte order mark is not at the start of the file",
        MARK,
    ),
    (
        "edge/bom_inside",
        "line 2: byte order mark is not at the start of the file",
        MARK,
    ),
    (
        "edge/bomb",
        "line 7: document has more than 100000 nodes",
        NODES,
    ),
    (
        "edge/control_2028",
        "line 1: line separator U+2028 is not allowed",
        SEPARATOR,
    ),
    (
        "edge/control_2028_break",
        "line 1: line separator U+2028 is not allowed",
        SEPARATOR,
    ),
    (
        "edge/control_2028_literal",
        "line 3: line separator U+2028 is not allowed",
        SEPARATOR,
    ),
    (
        "edge/control_2028_quoted",
        "line 1: line separator U+2028 is not allowed",
        SEPARATOR,
    ),
    (
        "edge/control_2029",
        "line 1: paragraph separator U+2029 is not allowed",
        SEPARATOR,
    ),
    (
        "edge/control_7f",
        "line 1: control character U+007F is not allowed",
        CONTROL,
    ),
    (
        "edge/control_80",
        "line 1: control character U+0080 is not allowed",
        CONTROL,
    ),
    (
        "edge/control_85",
        "line 1: control character U+0085 is not allowed",
        CONTROL,
    ),
    (
        "edge/control_85_break",
        "line 1: control character U+0085 is not allowed",
        CONTROL,
    ),
    (
        "edge/control_85_quoted",
        "line 1: control character U+0085 is not allowed",
        CONTROL,
    ),
    (
        "edge/control_9f",
        "line 1: control character U+009F is not allowed",
        CONTROL,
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
    (
        "edge/deep_block_256",
        "line 256: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_block_300",
        "line 256: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_flow_map_1000",
        "line 1: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_flow_map_256",
        "line 1: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_unknown_1000",
        "line 1: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/deep_unknown_254",
        "line 1: collections are nested deeper than 255 levels",
        DEPTH,
    ),
    (
        "edge/key_1025",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_1025_multibyte",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_1200",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_binary_invalid_utf8",
        "line 1: !!binary text is not valid UTF-8",
        BINARY,
    ),
    ("edge/key_flow_1200", "line 1: expected \",\" or \"}\"", KEY),
    (
        "edge/key_nested_1200",
        "line 4: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_quoted_1023",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_quoted_1200",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_single_1200",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/key_spaces_1200",
        "line 1: mapping value is not allowed here",
        KEY,
    ),
    (
        "edge/multi_second_control_across_blocks_offset_1024",
        "line 5: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_block_100_lines",
        "line 103: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_far_document_offset_2048",
        "line 5: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_flow_80k",
        "line 20004: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_offset_512",
        "line 4: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_second_token_long",
        "line 4: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_control_sequence_100_lines",
        "line 104: control character U+0001 is not allowed",
        CONTROL,
    ),
    (
        "edge/multi_second_directive_12",
        "line 3: %YAML directive is not 1.1",
        VERSION,
    ),
    (
        "edge/multi_second_invalid_utf8_across_blocks_offset_1024",
        "line 5: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_block_100_lines",
        "line 103: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_far_document_offset_2048",
        "line 5: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_flow_8k",
        "line 2004: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_offset_512",
        "line 4: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_sequence_100_lines",
        "line 104: invalid UTF-8",
        UTF8,
    ),
    (
        "edge/trailing_after_end_bad",
        "line 3: bracket does not match the open one",
        NEXT_DOCUMENT,
    ),
    ("edge/utf16_be", "UTF-16 is not supported", UTF16),
    ("edge/utf16_bom_only", "UTF-16 is not supported", UTF16),
    ("edge/utf16_le", "UTF-16 is not supported", UTF16),
    (
        r#"scalar/column/!!binary "/w==""#,
        "line 3: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/column_name/!!binary "/w==""#,
        "line 4: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/description/!!binary "/w==""#,
        "line 4: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/mapping_key/!!binary "/w==""#,
        "line 5: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/name/!!binary "/w==""#,
        "line 2: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/pg_version/!!binary "/w==""#,
        "line 4: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/predicate_query/!!binary "/w==""#,
        "line 2: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/query/!!binary "/w==""#,
        "line 2: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/query_key/!!binary "/w==""#,
        "line 1: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/runonserver/!!binary "/w==""#,
        "line 2: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/target_databases_element/!!binary "/w==""#,
        "line 3: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/unknown/!!binary "/w==""#,
        "line 2: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/unknown_key/!!binary "/w==""#,
        "line 3: !!binary text is not valid UTF-8",
        BINARY,
    ),
    (
        r#"scalar/usage/!!binary "/w==""#,
        "line 4: !!binary text is not valid UTF-8",
        BINARY,
    ),
];

/// The documents that CNPG refuses for `cache_seconds` only, with the queries
/// that pg_argus reads. Section 6.1 states that the key is ignored.
const CACHE_SECONDS: &[(&str, usize)] = &[
    ("edge/cache_seconds_bad_merge", 2),
    ("edge/cache_seconds_bad_only", 1),
    ("edge/cache_seconds_bad_two", 2),
    ("scalar/cache_seconds/! 12", 1),
    ("scalar/cache_seconds/! true", 1),
    ("scalar/cache_seconds/! x", 1),
    (r#"scalar/cache_seconds/!!binary "AA==""#, 1),
    ("scalar/cache_seconds/!!binary '*'", 1),
    ("scalar/cache_seconds/!!binary aGk", 1),
    ("scalar/cache_seconds/!!binary aGk=", 1),
    (r#"scalar/cache_seconds/!!bool "true""#, 1),
    (r#"scalar/cache_seconds/!!bool "yes""#, 1),
    ("scalar/cache_seconds/!!bool 1", 1),
    ("scalar/cache_seconds/!!bool true", 1),
    ("scalar/cache_seconds/!!bool x", 1),
    ("scalar/cache_seconds/!!bool yes", 1),
    (r#"scalar/cache_seconds/!!float "1.5""#, 1),
    ("scalar/cache_seconds/!!float 1.5", 1),
    ("scalar/cache_seconds/!!float x", 1),
    ("scalar/cache_seconds/!!foo x", 1),
    ("scalar/cache_seconds/!!int 1.0", 1),
    ("scalar/cache_seconds/!!int x", 1),
    ("scalar/cache_seconds/!!int {}", 1),
    ("scalar/cache_seconds/!!map {}", 1),
    ("scalar/cache_seconds/!!null x", 1),
    ("scalar/cache_seconds/!!seq []", 1),
    ("scalar/cache_seconds/!!str", 1),
    (r#"scalar/cache_seconds/!!str "x""#, 1),
    (r#"scalar/cache_seconds/!!str "yes""#, 1),
    ("scalar/cache_seconds/!!str &x 1", 1),
    ("scalar/cache_seconds/!!str 12", 1),
    ("scalar/cache_seconds/!!str 2001-01-01", 1),
    ("scalar/cache_seconds/!!str []", 1),
    ("scalar/cache_seconds/!!str true", 1),
    ("scalar/cache_seconds/!!str yes", 1),
    ("scalar/cache_seconds/!!str ~", 1),
    ("scalar/cache_seconds/!!timestamp 2001-01-01", 1),
    ("scalar/cache_seconds/!!timestamp x", 1),
    ("scalar/cache_seconds/!<!foo> x", 1),
    ("scalar/cache_seconds/!<tag:yaml.org,2002:str> 12", 1),
    ("scalar/cache_seconds/!foo", 1),
    ("scalar/cache_seconds/!foo 12", 1),
    ("scalar/cache_seconds/!foo bar", 1),
    ("scalar/cache_seconds/!foo true", 1),
    (r#"scalar/cache_seconds/"""#, 1),
    (r#"scalar/cache_seconds/".inf""#, 1),
    (r#"scalar/cache_seconds/".nan""#, 1),
    (r#"scalar/cache_seconds/"0""#, 1),
    (r#"scalar/cache_seconds/"1""#, 1),
    (r#"scalar/cache_seconds/"1.5""#, 1),
    (r#"scalar/cache_seconds/"2001-01-01""#, 1),
    (r#"scalar/cache_seconds/"30""#, 1),
    (r#"scalar/cache_seconds/"<<""#, 1),
    (r#"scalar/cache_seconds/"N""#, 1),
    (r#"scalar/cache_seconds/"NO""#, 1),
    (r#"scalar/cache_seconds/"ON""#, 1),
    (r#"scalar/cache_seconds/"True""#, 1),
    (r#"scalar/cache_seconds/"YES""#, 1),
    (r#"scalar/cache_seconds/"\/""#, 1),
    (r#"scalar/cache_seconds/"\0""#, 1),
    (r#"scalar/cache_seconds/"\U0001F600""#, 1),
    (r#"scalar/cache_seconds/"\x01""#, 1),
    (r#"scalar/cache_seconds/"\xff""#, 1),
    (r#"scalar/cache_seconds/"a\tb\x41\u00e9""#, 1),
    (r#"scalar/cache_seconds/"false""#, 1),
    (r#"scalar/cache_seconds/"n""#, 1),
    (r#"scalar/cache_seconds/"no""#, 1),
    (r#"scalar/cache_seconds/"null""#, 1),
    (r#"scalar/cache_seconds/"off""#, 1),
    (r#"scalar/cache_seconds/"on""#, 1),
    (r#"scalar/cache_seconds/"t""#, 1),
    (r#"scalar/cache_seconds/"true""#, 1),
    (r#"scalar/cache_seconds/"y""#, 1),
    (r#"scalar/cache_seconds/"yEs""#, 1),
    (r#"scalar/cache_seconds/"yes""#, 1),
    (r#"scalar/cache_seconds/"~""#, 1),
    ("scalar/cache_seconds/&x !!str 1", 1),
    ("scalar/cache_seconds/&x true", 1),
    ("scalar/cache_seconds/''", 1),
    ("scalar/cache_seconds/'1e3'", 1),
    ("scalar/cache_seconds/'Y'", 1),
    ("scalar/cache_seconds/'Yes'", 1),
    ("scalar/cache_seconds/'a''b'", 1),
    ("scalar/cache_seconds/'true'", 1),
    ("scalar/cache_seconds/+.inf", 1),
    ("scalar/cache_seconds/+.nan", 1),
    ("scalar/cache_seconds/+1.5", 1),
    ("scalar/cache_seconds/+Inf", 1),
    ("scalar/cache_seconds/--", 1),
    ("scalar/cache_seconds/---x", 1),
    ("scalar/cache_seconds/-.5", 1),
    ("scalar/cache_seconds/-.inf", 1),
    ("scalar/cache_seconds/-0b1", 1),
    ("scalar/cache_seconds/-0o17", 1),
    ("scalar/cache_seconds/-0x10", 1),
    ("scalar/cache_seconds/-1", 1),
    ("scalar/cache_seconds/-1.5", 1),
    ("scalar/cache_seconds/-1e400", 1),
    ("scalar/cache_seconds/-9223372036854775808", 1),
    ("scalar/cache_seconds/-9223372036854775809", 1),
    ("scalar/cache_seconds/-inf", 1),
    ("scalar/cache_seconds/.", 1),
    ("scalar/cache_seconds/.5", 1),
    ("scalar/cache_seconds/.INF", 1),
    ("scalar/cache_seconds/.Inf", 1),
    ("scalar/cache_seconds/.NAN", 1),
    ("scalar/cache_seconds/.NaN", 1),
    ("scalar/cache_seconds/.iNf", 1),
    ("scalar/cache_seconds/.inf", 1),
    ("scalar/cache_seconds/.nAn", 1),
    ("scalar/cache_seconds/.nan", 1),
    ("scalar/cache_seconds/0.1", 1),
    ("scalar/cache_seconds/00.5", 1),
    ("scalar/cache_seconds/0b2", 1),
    ("scalar/cache_seconds/0o18", 1),
    ("scalar/cache_seconds/0x", 1),
    ("scalar/cache_seconds/0x1.8", 1),
    ("scalar/cache_seconds/0x1p-2", 1),
    ("scalar/cache_seconds/1 2", 1),
    ("scalar/cache_seconds/1,5", 1),
    ("scalar/cache_seconds/1.2.3", 1),
    ("scalar/cache_seconds/1.50", 1),
    ("scalar/cache_seconds/1.5_0", 1),
    ("scalar/cache_seconds/123456789012345678901234567890", 1),
    ("scalar/cache_seconds/12:30:45", 1),
    ("scalar/cache_seconds/18446744073709551616", 1),
    ("scalar/cache_seconds/190:20:30.15", 1),
    ("scalar/cache_seconds/1:30", 1),
    ("scalar/cache_seconds/1_0.5", 1),
    ("scalar/cache_seconds/1e", 1),
    ("scalar/cache_seconds/1e-3", 1),
    ("scalar/cache_seconds/1e20", 1),
    ("scalar/cache_seconds/1e21", 1),
    ("scalar/cache_seconds/1e400", 1),
    ("scalar/cache_seconds/2001-01-01", 1),
    ("scalar/cache_seconds/2001-01-01 00:00:00", 1),
    ("scalar/cache_seconds/2001-01-01T00:00:00Z", 1),
    ("scalar/cache_seconds/2001-01-01t00:00:00.5+02:00", 1),
    ("scalar/cache_seconds/2001-1-1", 1),
    ("scalar/cache_seconds/2001-12-14 21:59:43.10 -5", 1),
    ("scalar/cache_seconds/2001-13-01", 1),
    ("scalar/cache_seconds/30s", 1),
    ("scalar/cache_seconds/:x", 1),
    ("scalar/cache_seconds/=", 1),
    ("scalar/cache_seconds/?x", 1),
    ("scalar/cache_seconds/FALSE", 1),
    ("scalar/cache_seconds/False", 1),
    ("scalar/cache_seconds/Inf", 1),
    ("scalar/cache_seconds/Infinity", 1),
    ("scalar/cache_seconds/N", 1),
    ("scalar/cache_seconds/NO", 1),
    ("scalar/cache_seconds/NaN", 1),
    ("scalar/cache_seconds/No", 1),
    ("scalar/cache_seconds/OFF", 1),
    ("scalar/cache_seconds/ON", 1),
    ("scalar/cache_seconds/Off", 1),
    ("scalar/cache_seconds/On", 1),
    ("scalar/cache_seconds/TRUE", 1),
    ("scalar/cache_seconds/True", 1),
    ("scalar/cache_seconds/Y", 1),
    ("scalar/cache_seconds/YES", 1),
    ("scalar/cache_seconds/Yes", 1),
    ("scalar/cache_seconds/[1]", 1),
    ("scalar/cache_seconds/[[]]", 1),
    ("scalar/cache_seconds/[]", 1),
    ("scalar/cache_seconds/[a, b]", 1),
    (r#"scalar/cache_seconds/[yes, 1.50, "x"]"#, 1),
    ("scalar/cache_seconds/[~]", 1),
    ("scalar/cache_seconds/_1", 1),
    ("scalar/cache_seconds/a #b", 1),
    ("scalar/cache_seconds/a#b", 1),
    ("scalar/cache_seconds/a:b", 1),
    ("scalar/cache_seconds/e3", 1),
    ("scalar/cache_seconds/f", 1),
    ("scalar/cache_seconds/false", 1),
    ("scalar/cache_seconds/inf", 1),
    ("scalar/cache_seconds/infinity", 1),
    ("scalar/cache_seconds/n", 1),
    ("scalar/cache_seconds/nUll", 1),
    ("scalar/cache_seconds/nan", 1),
    ("scalar/cache_seconds/no", 1),
    ("scalar/cache_seconds/off", 1),
    ("scalar/cache_seconds/on", 1),
    ("scalar/cache_seconds/t", 1),
    ("scalar/cache_seconds/tRue", 1),
    ("scalar/cache_seconds/true", 1),
    ("scalar/cache_seconds/y", 1),
    ("scalar/cache_seconds/yEs", 1),
    ("scalar/cache_seconds/yes", 1),
    ("scalar/cache_seconds/{? a}", 1),
    ("scalar/cache_seconds/{a: 1}", 1),
    ("scalar/cache_seconds/{}", 1),
    ("scalar/cache_seconds/é", 1),
    ("scalar/cache_seconds/日本", 1),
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
    let refused = REFUSED
        .iter()
        .map(|&(name, error, _)| (name, Difference::Refused(error)));
    let accepted = CACHE_SECONDS
        .iter()
        .map(|&(name, queries)| (name, Difference::Accepted(queries)));
    let other = OTHER
        .iter()
        .map(|&(name, difference, _)| (name, difference));
    let known: BTreeMap<_, _> = refused.chain(accepted).chain(other).collect();
    assert_eq!(
        known.len(),
        REFUSED.len() + CACHE_SECONDS.len() + OTHER.len(),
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

fn base64(text: &str) -> Vec<u8> {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let (mut bits, mut count) = (0_u32, 0);
    for c in text.bytes().filter(|&c| c != b'=') {
        let value = ALPHABET.iter().position(|&a| a == c).expect("base64");
        bits = (bits << 6) | u32::try_from(value).unwrap();
        count += 6;
        if count >= 8 {
            count -= 8;
            out.push(u8::try_from((bits >> count) & 0xff).unwrap());
        }
    }
    out
}

fn documents() -> Vec<Document> {
    let rows: serde_json::Value = serde_json::from_str(YAML).unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| Document {
            name: row["name"].as_str().unwrap().to_owned(),
            input: base64(row["input"].as_str().unwrap()),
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
    assert_eq!(documents.len(), 3774, "fixture size changed");
    let known = known();
    let (mut accepted, mut refused, mut differing) = (0, 0, 0);
    let mut report = String::new();
    for d in &documents {
        match d.result {
            Ok(_) => accepted += 1,
            Err(_) => refused += 1,
        }
        let ours = parse_file(&d.input).map_err(|e| e.to_string());
        let found = compare(d, &ours);
        let expected = known
            .get(&*d.name)
            .map_or("same".to_owned(), |difference| format!("{difference:?}"));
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
    assert_eq!(accepted, 2044, "documents that CNPG accepts");
    assert_eq!(refused, 1730, "documents that CNPG refuses");
    assert_eq!(differing, known.len(), "differences");
    assert_eq!(REFUSED.len(), 67);
    assert_eq!(CACHE_SECONDS.len(), 194);
}

/// Only `cache_seconds` makes pg_argus accept a file that CNPG refuses.
#[test]
fn accepted_files_are_wrong_in_cache_seconds_only() {
    let mut accepted = 0;
    for d in documents() {
        let Err(errors) = &d.result else { continue };
        if d.name == "edge/alias_ratio_above_99" {
            continue;
        }
        // The reader refuses this one in any place.
        if d.name == r#"scalar/cache_seconds/!!binary "/w==""# {
            continue;
        }
        let bad_number = errors.iter().all(|e| e.ends_with(" into uint64"));
        let in_place = d.name.starts_with("scalar/cache_seconds/");
        let ours = parse_file(&d.input);
        if bad_number {
            assert!(ours.is_ok(), "{}: {:?}", d.name, ours.unwrap_err());
        }
        if ours.is_ok() {
            accepted += 1;
            assert!(bad_number || in_place, "{}: {errors:?}", d.name);
        }
    }
    assert_eq!(accepted, CACHE_SECONDS.len());
}

/// `input` without the lines of `cache_seconds`.
fn without_cache_seconds(input: &[u8]) -> Vec<u8> {
    let lines: Vec<&[u8]> = input
        .split(|&b| b == b'\n')
        .filter(|line| !line.trim_ascii_start().starts_with(b"cache_seconds"))
        .collect();
    lines.join(&b'\n')
}

/// The files that CNPG refuses and pg_argus accepts read as the same files
/// without their `cache_seconds` lines. The stripped text is itself a fixture
/// where CNPG's recorded result is the reference; where it is not, the
/// reference is pg_argus's own reading of the stripped text. The file that
/// CNPG refuses for its aliases has no such line: its queries all have to
/// equal the one that the aliases stand for.
#[test]
fn accepted_files_read_as_without_cache_seconds() {
    let documents = documents();
    let (mut recorded, mut own) = (0, 0);
    for &(name, queries) in CACHE_SECONDS {
        let d = documents.iter().find(|d| d.name == name).expect(name);
        let ours = parse_file(&d.input).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(ours.queries.len(), queries, "{name}");
        // These two have the key in a flow mapping, not on a line of its own.
        let stripped = match name {
            "edge/cache_seconds_bad_merge" => b"x: &x {}\na:\n  <<: *x\n".to_vec(),
            "edge/cache_seconds_bad_two" => b"a: {}\nb: {}\n".to_vec(),
            _ => without_cache_seconds(&d.input),
        };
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
    // `edge/cache_seconds_bad_two` and `edge/cache_seconds_bad_only`.
    assert_eq!(
        (recorded, own),
        (191, 3),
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
    assert_eq!((warnings, unmapped), (476, 474));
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

#[test]
fn booleans_are_those_of_go() {
    for text in [
        "true",
        "True",
        "TRUE",
        "y",
        "Y",
        "yes",
        "Yes",
        "YES",
        "on",
        "On",
        "ON",
        "\"yes\"",
        "'on'",
        "\"y\"",
        "!!str yes",
        "!!bool true",
        "!!bool \"true\"",
        "! \"yes\"",
    ] {
        assert!(
            query(&format!("a: {{primary: {text}}}"), "a").primary,
            "{text}"
        );
    }
    for text in [
        "false",
        "False",
        "FALSE",
        "n",
        "N",
        "no",
        "No",
        "NO",
        "off",
        "Off",
        "OFF",
        "\"no\"",
        "~",
        "",
        "null",
        "<<",
        "!!merge x",
    ] {
        assert!(
            !query(&format!("a: {{primary: {text}}}"), "a").primary,
            "{text}"
        );
    }
    for text in [
        "\"true\"",
        "'false'",
        "!!str true",
        "1",
        "0",
        "yEs",
        "t",
        "1.0",
        "[]",
        "{}",
        "foo",
        "!foo yes",
        "! yes",
        "!!binary eWVz",
        "!!bool yes",
        "!!bool \"yes\"",
        "2001-01-01",
    ] {
        error_text(&format!("a: {{primary: {text}}}"));
    }
}

#[test]
fn numbers_are_those_of_go() {
    let value = |text: &str| mapping(&format!("{{metric_mapping: {{k: {text}}}}}"));
    for (text, number) in [
        ("1", 1.0),
        ("+1", 1.0),
        ("-1", -1.0),
        ("0x1F", 31.0),
        ("0X1f", 31.0),
        ("-0x10", -16.0),
        ("0o17", 15.0),
        ("017", 15.0),
        ("0b101", 5.0),
        // Not octal, so a float.
        ("018", 18.0),
        ("00.5", 0.5),
        ("1_000", 1000.0),
        ("1__0", 10.0),
        ("1_", 1.0),
        ("0x_1_0", 16.0),
        ("1_0.5", 10.5),
        (".5", 0.5),
        (".5_0", 0.5),
        ("-._5", -0.5),
        ("5.", 5.0),
        ("+.5", 0.5),
        ("1e3", 1000.0),
        ("1E+3", 1000.0),
        ("1e-400", 0.0),
        ("-0", -0.0),
        ("-0.0", -0.0),
        ("-00", 0.0),
        ("-0x0", 0.0),
        ("-0.00", -0.0),
        ("9223372036854775807", 9_223_372_036_854_775_807.0),
        ("18446744073709551615", 18_446_744_073_709_551_615.0),
        ("18446744073709551616", 18_446_744_073_709_551_616.0),
        ("-9223372036854775808", -9_223_372_036_854_775_808.0),
        ("-9223372036854775809", -9_223_372_036_854_775_809.0),
        ("+18446744073709551615", 18_446_744_073_709_551_615.0),
        ("0xFFFFFFFFFFFFFFFF", 18_446_744_073_709_551_615.0),
        (".inf", f64::INFINITY),
        ("+.INF", f64::INFINITY),
        ("-.Inf", f64::NEG_INFINITY),
        ("!!float 1", 1.0),
        ("!!float 0x10", 16.0),
        ("!!float \"1.5\"", 1.5),
        ("!!int \"1\"", 1.0),
        ("~", 0.0),
        ("", 0.0),
        ("!!null ~", 0.0),
    ] {
        let found = value(text);
        assert_eq!(found.len(), 1, "{text}");
        assert_eq!(found[0].1.to_bits(), number.to_bits(), "{text}");
    }
    for text in [".nan", ".NaN", ".NAN"] {
        assert!(value(text)[0].1.is_nan(), "{text}");
    }
    // A merge key as a value is nothing, and the entry is left out.
    assert!(value("<<").is_empty());
    for text in [
        "\"1\"",
        "'1.5'",
        "!!str 1",
        "true",
        "x",
        "1e400",
        "-1e400",
        ".iNf",
        ".nAn",
        "+.nan",
        "inf",
        "NaN",
        "0x",
        "0o18",
        "0b2",
        "0x1p-2",
        "0x1.8",
        "0xFFFFFFFFFFFFFFFFF",
        "-0xFFFFFFFFFFFFFFFF",
        ".",
        "-",
        "+",
        "--1",
        "++1",
        "1e",
        "1e+",
        ".e1",
        "1.2.3",
        "1:30",
        "._5",
        ".5_",
        "_1",
        "1 2",
        "2001-01-01",
        "!!int 1.0",
        "!!int x",
        "!!float x",
        "!!int ~",
        "!!float \"\"",
        "!!null 1",
        "!!timestamp 1",
        "!foo 1",
        "! 1",
        "!!binary MQ==",
        "[1]",
        "{a: 1}",
        "\u{661}",
    ] {
        error_text(&format!(
            "q:\n  metrics: [c: {{metric_mapping: {{k: {text}}}}}]\n"
        ));
    }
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

#[test]
fn text_is_taken_as_written() {
    let name = |text: &str| {
        query(&format!("a:\n  name: {text}\n"), "a")
            .name
            .to_string()
    };
    for (text, expected) in [
        ("1", "1"),
        ("0x1F", "0x1F"),
        ("1.50", "1.50"),
        (".inf", ".inf"),
        ("true", "true"),
        ("yes", "yes"),
        ("2001-01-01", "2001-01-01"),
        ("<<", "<<"),
        ("!!merge x", "x"),
        ("!foo x", "x"),
        ("! 1", "1"),
        ("!!seq x", "x"),
        ("\"~\"", "~"),
        ("!!str ~", "~"),
        ("!!str", ""),
        ("~", ""),
        ("!!null \"\"", ""),
        ("!!binary aGk=", "hi"),
        ("!!binary \"aG\\nk=\"", "hi"),
        ("!!binary AA==", "\0"),
        ("\"a\\0b\"", "a\0b"),
        ("!!timestamp 2001-01-01", "2001-01-01"),
        ("!!bool true", "true"),
    ] {
        assert_eq!(name(text), expected, "{text}");
    }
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
    // A usage is a type of its own, which takes no unknown tag and no merge key.
    assert_eq!(
        columns("[c: {usage: !!str GAUGE}]")[0].usage,
        Some(Usage::Gauge)
    );
    assert_eq!(
        columns("[c: {usage: !!binary R0FVR0U=}]")[0].usage,
        Some(Usage::Gauge)
    );
    assert_eq!(columns("[c: {usage: !!merge GAUGE}]")[0].usage, None);
    for text in ["!foo GAUGE", "! GAUGE", "!!seq GAUGE", "[GAUGE]"] {
        error_text(&format!("q: {{metrics: [c: {{usage: {text}}}]}}"));
    }
    // `pg_version` is ignored, but it is text.
    assert_eq!(columns("[c: {pg_version: '<10'}]").len(), 1);
    error_text("q: {metrics: [c: {pg_version: []}]}");
}

#[test]
fn explicit_timestamps_are_those_of_go() {
    for (text, valid) in [
        ("2001-01-01", true),
        ("2001-1-1", true),
        ("2000-02-29", true),
        ("2001-02-29", false),
        ("1900-02-29", false),
        ("0000-02-29", true),
        ("2001-04-31", false),
        ("2001-04-30", true),
        ("2001-12-31", true),
        ("2001-13-01", false),
        ("2001-00-01", false),
        ("2001-01-00", false),
        ("2001-012-1", false),
        ("201-01-01", false),
        ("20010-01-01", false),
        ("2001-01-01 ", false),
        ("2001-01-01T00:00:00Z", true),
        ("2001-01-01t0:0:0Z", true),
        ("2001-01-01T00:00:00z", false),
        ("2001-01-01T00:00:00", false),
        ("2001-01-01T00:00Z", false),
        ("2001-01-01T24:00:00Z", false),
        ("2001-01-01T23:60:00Z", false),
        ("2001-01-01T23:59:60Z", false),
        ("2001-01-01T23:59:59.123456789123Z", true),
        ("2001-01-01T23:59:59,5Z", true),
        ("2001-01-01T23:59:59.Z", false),
        ("2001-01-01T23:59:59+02:00", true),
        ("2001-01-01T23:59:59-24:60", true),
        ("2001-01-01T23:59:59+25:00", false),
        ("2001-01-01T23:59:59+00:61", false),
        ("2001-01-01T23:59:59+0200", false),
        ("2001-01-01T23:59:59+2:00", false),
        ("2001-01-01T23:59:59+02:00x", false),
        ("2001-01-01 23:59:59", true),
        ("2001-01-01   3:9:9.5", true),
        ("2001-01-01 23:59:59Z", false),
        ("2001-01-01 23:59:59.", false),
        ("2001-01-01 23:59:59 ", false),
        ("2001-01-01 23:59:59.x", false),
        ("2001-12-14 21:59:43.10 -5", false),
        ("2001-01-01 23:59", false),
        ("2001-01-01T 23:59:59Z", false),
        ("2001-01-01é", false),
        ("x", false),
        ("2001", false),
        ("", false),
    ] {
        let input = format!("a: {{name: !!timestamp '{text}'}}");
        assert_eq!(parse_file(input.as_bytes()).is_ok(), valid, "{text}");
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

#[test]
fn target_databases_are_a_list_of_text() {
    let databases = |body: &str| -> Vec<String> {
        let q = query(&format!("a:\n  target_databases: {body}\n"), "a");
        q.target_databases.iter().map(|d| d.to_string()).collect()
    };
    assert_eq!(
        databases("[1, true, ~, 1.50, \"x\", yes, <<]"),
        ["1", "true", "1.50", "x", "yes", "<<"]
    );
    for body in ["", "~", "[]", "[~]", "<<"] {
        assert!(databases(body).is_empty(), "{body}");
    }
    for body in ["x", "\"*\"", "{x: y}", "[[x]]", "[{}]"] {
        error_text(&format!("a:\n  target_databases: {body}\n"));
    }
}

#[test]
fn cache_seconds_is_not_read() {
    for value in [
        "30",
        "30s",
        "-1",
        "~",
        "",
        "x",
        "true",
        "1.5",
        "[1]",
        "{a: 1, a: 2}",
        "!!int x",
        "!!binary '*'",
        "{<<: 1}",
        "!foo x",
    ] {
        let q = query(&format!("a:\n  cache_seconds: {value}\n  name: n\n"), "a");
        assert_eq!(&*q.name, "n", "{value}");
    }
    // It is still a key, which is there once.
    error_text("a: {cache_seconds: 1, cache_seconds: 1}");
    error_text("a: {name: &c cache_seconds, cache_seconds: 1, *c : 1}");
    // No other error hides behind it.
    error_text("a: {cache_seconds: 30s, primary: 1}");
}

#[test]
fn unknown_keys_are_ignored() {
    let input = "a:\n  foo: {x: 1, x: 2}\n  bar: !!int x\n  Query: q\n  baz: {<<: 1}\n  name: n\n  \
                 metrics: [c: {foo: [[]], usage: GAUGE}]\n";
    let q = query(input, "a");
    assert_eq!((&*q.name, &*q.sql, q.columns.len()), ("n", "", 1));
    assert!(warnings(input).is_empty());
    // The key itself is read.
    for input in [
        "a: {foo: 1, foo: 2}",
        "a: {!!int foo: 1}",
        "a: {!!binary '*': 1}",
        "a: {[foo]: 1}",
        "a: {? {foo: bar} : 1}",
    ] {
        error_text(input);
    }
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
    assert_eq!(seen, 1602);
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

/// Runs `f` on a thread with a 2 MiB stack.
fn on_small_stack(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap();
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
