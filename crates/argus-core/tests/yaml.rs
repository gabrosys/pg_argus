//! Tests of the YAML reader (design section 5) against Go's `yaml.Node` tree.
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
use std::time::Duration;

mod common;

use argus_core::yaml::{Event, Node, events, parse};
use common::within;
use rustix::time::{ClockId, clock_gettime};

const YAML: &str = include_str!("fixtures/yaml.json");

/// How the reader differs from Go on a document.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Difference {
    /// Go reads it; the reader refuses it with this error.
    Refused(&'static str),
    /// The trees are equal but for the lines of nodes that the document
    /// leaves out.
    Lines,
}
use Difference::{Lines, Refused};

const CONTROL: &str = "section 5: a control character anywhere in the file is refused";
const UTF8: &str = "section 5: invalid UTF-8 anywhere in the file is refused";
const UTF16: &str = "section 5: UTF-16 is refused";
const BINARY: &str = "section 5: !!binary text that is not UTF-8 is refused";
const DEPTH: &str = "section 5: nesting is limited to 255 levels";
const VERSION: &str = "section 5: %YAML other than 1.1 before a later document is refused";
const KEY: &str = "section 5: an implicit key of more than 1024 characters is refused";
const BLOCK_SCALAR: &str =
    "section 5: a block scalar with a blank line and then an indented # line is refused";
const TAB: &str = "section 5: a tab as indentation inside a flow collection is refused";
const SEPARATOR: &str = "appendix D: U+2028 and U+2029 are refused";
const MARK: &str = "appendix D: a byte order mark outside quoted and block text is refused";
const ABSENT: &str = "appendix D: the line number of a left-out node";
const NEXT_DOCUMENT: &str = "appendix D: the start of the document after the first";

/// The documents whose tree is not Go's, with what differs and where the
/// specification states it.
const KNOWN_DIFFERENCES: &[(&str, Difference, &str)] = &[
    (
        "edge/bom_in_plain",
        Refused("line 1: byte order mark is not at the start of the file"),
        MARK,
    ),
    (
        "edge/bom_inside",
        Refused("line 2: byte order mark is not at the start of the file"),
        MARK,
    ),
    (
        "edge/control_2028",
        Refused("line 1: line separator U+2028 is not allowed"),
        SEPARATOR,
    ),
    (
        "edge/control_2028_break",
        Refused("line 1: line separator U+2028 is not allowed"),
        SEPARATOR,
    ),
    (
        "edge/control_2028_literal",
        Refused("line 3: line separator U+2028 is not allowed"),
        SEPARATOR,
    ),
    (
        "edge/control_2028_quoted",
        Refused("line 1: line separator U+2028 is not allowed"),
        SEPARATOR,
    ),
    (
        "edge/control_2029",
        Refused("line 1: paragraph separator U+2029 is not allowed"),
        SEPARATOR,
    ),
    (
        "edge/control_7f",
        Refused("line 1: control character U+007F is not allowed"),
        CONTROL,
    ),
    (
        "edge/control_80",
        Refused("line 1: control character U+0080 is not allowed"),
        CONTROL,
    ),
    (
        "edge/control_85",
        Refused("line 1: control character U+0085 is not allowed"),
        CONTROL,
    ),
    (
        "edge/control_85_break",
        Refused("line 1: control character U+0085 is not allowed"),
        CONTROL,
    ),
    (
        "edge/control_85_quoted",
        Refused("line 1: control character U+0085 is not allowed"),
        CONTROL,
    ),
    (
        "edge/control_9f",
        Refused("line 1: control character U+009F is not allowed"),
        CONTROL,
    ),
    (
        "edge/deep_block_256",
        Refused("line 256: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_block_300",
        Refused("line 256: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_block_and_flow",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_dashes_1000",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_dashes_256",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_flow_map_1000",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_flow_map_256",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_flow_sequence_1000",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_flow_sequence_255",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_flow_sequence_256",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_questions_1000",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_unknown_1000",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/deep_unknown_254",
        Refused("line 1: collections are nested deeper than 255 levels"),
        DEPTH,
    ),
    (
        "edge/key_1025",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_1025_multibyte",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_1200",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_binary_invalid_utf8",
        Refused("line 1: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        "edge/key_flow_1200",
        Refused("line 1: expected \",\" or \"}\""),
        KEY,
    ),
    (
        "edge/key_flow_collection_1200",
        Refused("line 1: expected \",\" or \"}\""),
        KEY,
    ),
    (
        "edge/key_nested_1200",
        Refused("line 4: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_quoted_1023",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_quoted_1200",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_single_1200",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    (
        "edge/key_spaces_1200",
        Refused("line 1: mapping value is not allowed here"),
        KEY,
    ),
    ("edge/multi_first_empty", Lines, ABSENT),
    (
        "edge/multi_second_control_across_blocks_offset_1024",
        Refused("line 5: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_block_100_lines",
        Refused("line 103: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_far_document_offset_2048",
        Refused("line 5: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_flow_80k",
        Refused("line 20004: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_offset_512",
        Refused("line 4: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_second_token_long",
        Refused("line 4: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_control_sequence_100_lines",
        Refused("line 104: control character U+0001 is not allowed"),
        CONTROL,
    ),
    (
        "edge/multi_second_directive_12",
        Refused("line 3: %YAML directive is not 1.1"),
        VERSION,
    ),
    (
        "edge/multi_second_invalid_utf8_across_blocks_offset_1024",
        Refused("line 5: invalid UTF-8"),
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_block_100_lines",
        Refused("line 103: invalid UTF-8"),
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_far_document_offset_2048",
        Refused("line 5: invalid UTF-8"),
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_flow_8k",
        Refused("line 2004: invalid UTF-8"),
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_offset_512",
        Refused("line 4: invalid UTF-8"),
        UTF8,
    ),
    (
        "edge/multi_second_invalid_utf8_sequence_100_lines",
        Refused("line 104: invalid UTF-8"),
        UTF8,
    ),
    ("edge/only_start", Lines, ABSENT),
    ("edge/start_and_end", Lines, ABSENT),
    ("edge/start_comment", Lines, ABSENT),
    (
        "edge/trailing_after_end_bad",
        Refused("line 3: bracket does not match the open one"),
        NEXT_DOCUMENT,
    ),
    ("edge/utf16_be", Refused("UTF-16 is not supported"), UTF16),
    (
        "edge/utf16_bom_only",
        Refused("UTF-16 is not supported"),
        UTF16,
    ),
    ("edge/utf16_le", Refused("UTF-16 is not supported"), UTF16),
    ("scalar/column/", Lines, ABSENT),
    ("scalar/mapping_key/", Lines, ABSENT),
    ("scalar/query_key/", Lines, ABSENT),
    ("scalar/unknown_key/", Lines, ABSENT),
    (
        "suite/565N",
        Refused("line 1: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    ("suite/6XDY", Lines, ABSENT),
    ("suite/C2DT", Lines, ABSENT),
    ("suite/MUS6/02", Lines, ABSENT),
    ("suite/MUS6/03", Lines, ABSENT),
    ("suite/MUS6/04", Lines, ABSENT),
    ("suite/PW8X", Lines, ABSENT),
    (
        "suite/S98Z",
        Refused("line 5: invalid indentation of a block scalar"),
        BLOCK_SCALAR,
    ),
    (
        "suite/Y79Y/003",
        Refused("line 2: tab is not allowed here"),
        TAB,
    ),
    (
        r#"scalar/cache_seconds/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/column/!!binary "/w==""#,
        Refused("line 3: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/column_name/!!binary "/w==""#,
        Refused("line 4: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/columns/!!binary "/w==""#,
        Refused("line 3: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/description/!!binary "/w==""#,
        Refused("line 4: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/mapping/!!binary "/w==""#,
        Refused("line 4: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/mapping_key/!!binary "/w==""#,
        Refused("line 5: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/mapping_value/!!binary "/w==""#,
        Refused("line 5: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/master/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/metrics/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/metrics_element/!!binary "/w==""#,
        Refused("line 3: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/name/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/pg_version/!!binary "/w==""#,
        Refused("line 4: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/predicate_query/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/primary/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/query/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/query_key/!!binary "/w==""#,
        Refused("line 1: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/query_value/!!binary "/w==""#,
        Refused("line 1: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/root/!!binary "/w==""#,
        Refused("line 1: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/runonserver/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/target_databases/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/target_databases_element/!!binary "/w==""#,
        Refused("line 3: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/unknown/!!binary "/w==""#,
        Refused("line 2: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/unknown_key/!!binary "/w==""#,
        Refused("line 3: !!binary text is not valid UTF-8"),
        BINARY,
    ),
    (
        r#"scalar/usage/!!binary "/w==""#,
        Refused("line 4: !!binary text is not valid UTF-8"),
        BINARY,
    ),
];

struct Document {
    name: String,
    input: Vec<u8>,
    /// Go's tree, one line per event; `None` when Go reports an error.
    tree: Option<Vec<String>>,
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
            tree: row["tree"]
                .as_array()
                .map(|events| events.iter().map(go_line).collect()),
        })
        .collect()
}

/// One event of Go's tree. A tag Go resolves from the text is left out: the
/// reader keeps only the tags of the document. `!` is a tag of the document
/// that Go does not count as explicit.
fn go_line(event: &serde_json::Value) -> String {
    let text = |key: &str| event[key].as_str();
    let tag =
        text("tag").filter(|&tag| tag == "!" || event["explicit_tag"].as_bool() == Some(true));
    describe(
        text("event").unwrap(),
        event["line"].as_u64().unwrap_or(0),
        tag,
        text("anchor"),
        text("value"),
        event["plain"].as_bool() == Some(true),
    )
}

fn our_line(event: &Event) -> String {
    match event {
        Event::Scalar {
            value,
            plain,
            tag,
            anchor,
            line,
        } => describe(
            "scalar",
            u64::from(*line),
            tag.as_deref(),
            anchor.as_deref(),
            Some(value),
            *plain,
        ),
        Event::SeqStart { tag, anchor, line } => describe(
            "+seq",
            u64::from(*line),
            tag.as_deref(),
            anchor.as_deref(),
            None,
            false,
        ),
        Event::MapStart { tag, anchor, line } => describe(
            "+map",
            u64::from(*line),
            tag.as_deref(),
            anchor.as_deref(),
            None,
            false,
        ),
        Event::SeqEnd => describe("-seq", 0, None, None, None, false),
        Event::MapEnd => describe("-map", 0, None, None, None, false),
        Event::Alias { alias, .. } => describe(
            "alias",
            u64::from(alias.line),
            None,
            None,
            Some(&alias.name),
            false,
        ),
    }
}

fn describe(
    event: &str,
    line: u64,
    tag: Option<&str>,
    anchor: Option<&str>,
    value: Option<&str>,
    plain: bool,
) -> String {
    format!("{event} line={line} tag={tag:?} anchor={anchor:?} value={value:?} plain={plain}")
}

/// Our events without the lines of the nodes that the document leaves out: a
/// plain, empty scalar without properties. The same line without them.
fn without_absent_lines(tree: &[String]) -> Vec<String> {
    let absent = " tag=None anchor=None value=Some(\"\") plain=true";
    tree.iter()
        .map(|line| {
            if line.starts_with("scalar ") && line.ends_with(absent) {
                "scalar".to_owned()
            } else {
                line.clone()
            }
        })
        .collect()
}

/// Checks that each alias names the last anchor before it with its name.
fn check_targets(name: &str, events: &[Event]) {
    let mut last: BTreeMap<&str, usize> = BTreeMap::new();
    for (i, event) in events.iter().enumerate() {
        match event {
            Event::Scalar { anchor, .. }
            | Event::SeqStart { anchor, .. }
            | Event::MapStart { anchor, .. } => {
                if let Some(anchor) = anchor {
                    last.insert(anchor, i);
                }
            }
            Event::Alias { alias, target } => {
                assert_eq!(last.get(&*alias.name), Some(target), "{name}: {alias:?}");
            }
            Event::SeqEnd | Event::MapEnd => {}
        }
    }
}

#[test]
fn tree_matches_go() {
    let documents = documents();
    assert_eq!(documents.len(), 3774, "fixture size changed");
    let known: BTreeMap<&str, Difference> = KNOWN_DIFFERENCES
        .iter()
        .map(|&(name, difference, _)| (name, difference))
        .collect();
    assert_eq!(known.len(), KNOWN_DIFFERENCES.len(), "repeated document");

    let (mut go_errors, mut go_empty) = (0, 0);
    let mut report = String::new();
    let mut differing = 0;
    for d in &documents {
        match &d.tree {
            None => go_errors += 1,
            Some(tree) if tree.is_empty() => go_empty += 1,
            Some(_) => {}
        }
        let ours = events(&d.input);
        if let Ok(events) = &ours {
            check_targets(&d.name, events);
        }
        let ours = ours.map(|events| events.iter().map(our_line).collect::<Vec<_>>());
        let found = match (&d.tree, &ours) {
            (None, Err(_)) => "same".to_owned(),
            (None, Ok(_)) => "Go refuses it".to_owned(),
            (Some(_), Err(e)) => format!("Refused({:?})", e.to_string()),
            (Some(go), Ok(ours)) if go == ours => "same".to_owned(),
            (Some(go), Ok(ours)) if without_absent_lines(go) == without_absent_lines(ours) => {
                "Lines".to_owned()
            }
            (Some(go), Ok(ours)) => {
                let at = go.iter().zip(ours).take_while(|(a, b)| a == b).count();
                format!("event {at}: Go {:?}, ours {:?}", go.get(at), ours.get(at))
            }
        };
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
    assert_eq!(go_errors, 324, "documents that Go refuses");
    assert_eq!(go_empty, 14, "empty documents");
    assert_eq!(differing, 97, "differences");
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

fn error_text(input: &[u8]) -> String {
    match parse(input) {
        Err(e) => e.to_string(),
        Ok(_) => panic!(
            "{:?} must be refused",
            String::from_utf8_lossy(&input[..input.len().min(80)])
        ),
    }
}

fn scalar(node: &Node) -> &str {
    match node {
        Node::Scalar { value, .. } => value,
        _ => panic!("not a scalar: {node:?}"),
    }
}

fn items(node: &Node) -> &[Node] {
    match node {
        Node::Seq { items, .. } => items,
        _ => panic!("not a sequence: {node:?}"),
    }
}

fn entries(node: &Node) -> &[(Node, Node)] {
    match node {
        Node::Map { entries, .. } => entries,
        _ => panic!("not a mapping: {node:?}"),
    }
}

/// The name and the line of the alias that stands for `node`.
fn alias(node: &Node) -> Option<(&str, u32)> {
    node.alias().map(|alias| (&*alias.name, alias.line))
}

fn root(input: &str) -> Node {
    parse(input.as_bytes())
        .unwrap_or_else(|e| panic!("{input:?}: {e}"))
        .unwrap()
}

#[test]
fn directives() {
    for input in [
        "%YAML 1.1\n---\na: b\n",
        "%YAML 1.01\n---\na: b\n",
        "%TAG !e! tag:example.com,2000:\n---\na: !e!x b\n",
        "# %FOO\n---\na: b\n",
        "a: |\n  %FOO\n",
        "a\n%FOO\n",
        "---\n|\n%FOO\n",
        "\"a\n%FOO\"\n",
        // Directives after `...` that no document follows.
        "a: b\n...\n%YAML 1.1\n",
        "a: b\n...\n%YAML 1.1",
        "a: b\n...\n%TAG ! x\n",
        "a: b\n... # x\n# y\n%TAG ! x\n%YAML 1.1 # z\n\n",
        "a: b\n...\n%TAG ! x\n%TAG !b! y\n%FOO\n",
        // The `%YAML` directive of a third document is not read.
        "a: b\n---\n...\n%YAML 1.2\n---\nc: d\n",
    ] {
        assert!(parse(input.as_bytes()).is_ok(), "{input:?}");
    }
    for input in [
        "%YAML 1.2\n---\na: b\n",
        "%YAML 1.0\n---\na: b\n",
        "%YAML 2.0\n---\na: b\n",
        "%YAML 1.1\n%YAML 1.1\n---\na: b\n",
        "%FOO\n---\na: b\n",
        "%FOO bar\n---\na: b\n",
        "%yaml 1.1\n---\na: b\n",
        "%YAML1.1\n---\na: b\n",
        "% YAML 1.1\n---\na: b\n",
        "# x\r%FOO\r---\ra: b\r",
        "\u{feff}%FOO\n---\na: b\n",
        "a: b\n...\n%YAML 1.2\n---\nc: d\n",
        "a: b\n...\n%FOO\n---\nc: d\n",
        "a: b\n... # x\n# y\n\n%FOO\n---\nc: d\n",
        "a: b\n---\n...\n%FOO\n---\nc: d\n",
        "a: b\n%FOO\n---\nc: d\n",
        "a: b\n%YAML 1.1\n---\nc: d\n",
        "a: b\n...\n%YAML 1.2\n",
        "a: b\n...\n%FOO\n",
        "a: b\n...\n%TAG ! x\nfoo\n",
        "a: b\n...\n%TAG ! x\n%FOO\n",
        "a: b\n%YAML 1.1\n",
        "%YAML 1.1\n",
    ] {
        error_text(input.as_bytes());
    }
    assert_eq!(
        error_text(b"# x\n%YAML 1.2\n# %YAML\n---\na: b\n"),
        "line 2: %YAML directive is not 1.1"
    );
    assert_eq!(
        error_text(b"a: b\n...\n%FOO\n---\na: b\n"),
        "line 3: unknown directive"
    );
}

#[test]
fn only_the_first_document_is_read() {
    let first = root("a: b\n");
    for input in [
        "a: b\n---\nc: d\n",
        "a: b\n---\n",
        "a: b\n...\n",
        "a: b\n...\n...\n",
        "a: b\n...\nc: d\n",
        "a: b\n...\n# c\n%YAML 1.1\n---\nc: d\n",
        // Beyond the start of the second document nothing is read: the rule
        // on directives covers the prefixes of the first two documents.
        "a: b\n---\nc: d\n  e: [\n",
        "a: b\n---\nc: *nope\n",
        "a: b\n---\n? &é c\n",
        "a: b\n---\nc: &é d\n",
        "a: b\n---\n- &é d\n",
        "a: b\n...\n---\n&a &é c: d\n",
        "a: b\n...\n---\n? &é c\n",
        "a: b\n--- [a, &é c: d]\n",
        "a: b\n--- [? &é c]\n",
        "a: b\n--- [: &é c]\n",
        "a: b\n--- [[&é c]: d]\n",
        "a: b\n---\n[[&é c]]: d\n",
        "a: b\n...\n---\n[&é c]: d\n",
        "a: b\n...\n---\n{&é c: d}\n",
        "a: b\n---\nc: d\n...\n%FOO\n---\ne: f\n",
    ] {
        assert_eq!(root(input), first, "{input:?}");
    }
    for input in [
        "{a: b}\nc: d\n",
        "{a: b} {c: d}\n",
        "'a'\nb\n",
        "a: b\n... c: d\n",
        "a: b\n---\n@x\n",
        "a: b\n---\n\"\\ud83d\\ude00\"\n",
        "a: b\n---\n\"x\" \"\\uD83D\"\n",
        "a: b\n---\n\"\\ud83d\\ude00\": c\n",
        "a: b\n---\n...\n\"\\ud83d\\ude00\": c\n",
        "a: b\n...\n---\n\"\\ud83d\\ude00\": c\n",
        "a: b\n--- [\"\\ud83d\\ude00\": c]\n",
    ] {
        error_text(input.as_bytes());
    }
    for input in ["", "\n", "# x\n", "\u{feff}", "...\n"] {
        assert_eq!(parse(input.as_bytes()), Ok(None), "{input:?}");
    }
    assert!(scalar(&root("---\n")).is_empty());
}

#[test]
fn encodings_and_control_characters() {
    let good = root("a: b\n");
    assert_eq!(root("\u{feff}a: b\n"), good);
    for input in [
        &b"a: \xff\n"[..],
        b"# \xc3\n",
        b"a: b\n---\nc: \xff\n",
        b"a: \xed\xa0\x80\n",
        b"\xff\xfea\0:\0 \0b\0",
        b"\xfe\xff\0a\0:\0 \0b",
        b"\xff\xfe",
        b"a\0:\0 \0b\0",
        b"a: b\0",
        b"a: \x01\n",
        b"# \x1b\n",
        b"a: \"\x07\"\n",
        b"a: b\n---\nc: d\n\x01",
        b"a: \x7f\n",
        "a: \u{80}\n".as_bytes(),
        "a: \u{85}\n".as_bytes(),
        "a: \u{9f}\n".as_bytes(),
        "a: \u{fffe}\n".as_bytes(),
        "a: \u{ffff}\n".as_bytes(),
        "a: \u{2028}\n".as_bytes(),
        "a: |\n  x\u{2029}\n".as_bytes(),
        "# \u{2028}\n".as_bytes(),
        "a: b\n---\nc: d\n---\n\u{2029}".as_bytes(),
    ] {
        error_text(input);
    }
    // Beyond the part of a later document that is read.
    let mut far = b"a: b\n---\nc: d\n".to_vec();
    far.extend(std::iter::repeat_n(b"e\n", 5_000).flatten());
    assert!(parse(&far).is_ok());
    far.push(1);
    error_text(&far);

    assert_eq!(error_text(b"a: b\nc: \xff\n"), "line 2: invalid UTF-8");
    assert_eq!(
        error_text(b"a: b\r\n\x01"),
        "line 2: control character U+0001 is not allowed"
    );
    assert_eq!(error_text(b"\xff\xfe"), "UTF-16 is not supported");
    for (c, what) in [
        ('\u{85}', "control character U+0085"),
        ('\u{fffe}', "noncharacter U+FFFE"),
        ('\u{ffff}', "noncharacter U+FFFF"),
        ('\u{2028}', "line separator U+2028"),
        ('\u{2029}', "paragraph separator U+2029"),
    ] {
        assert_eq!(
            error_text(format!("a: b\n# {c}\n").as_bytes()),
            format!("line 2: {what} is not allowed")
        );
    }
    // An escape is not a character of the file.
    assert_eq!(
        scalar(&root("\"\\0\\x01\\u2028\\uFFFE\"")),
        "\0\u{1}\u{2028}\u{fffe}"
    );
    assert_eq!(root("!a%00 b").tag(), Some("!a\0"));
}

#[test]
fn binary_text_is_utf8() {
    assert_eq!(scalar(&root("!!binary aGk=")), "aGk=");
    // Invalid base64 is for the decoder: it matters only where it is read.
    assert_eq!(scalar(&root("!!binary aGk")), "aGk");
    for input in [
        "!!binary \"/w==\"",
        "!<tag:yaml.org,2002:binary> /w==",
        "a: !!binary |\n  /\n  w=\n  =\n",
        "{!!binary /w==: a}",
        "%TAG !y! tag:yaml.org,2002:\n---\n!y!binary /w==\n",
    ] {
        assert_eq!(
            error_text(input.as_bytes()).split(": ").last(),
            Some("!!binary text is not valid UTF-8"),
            "{input:?}"
        );
    }
}

fn nested_flow(depth: usize) -> String {
    format!("{}{}", "[".repeat(depth), "]".repeat(depth))
}

fn nested_block(depth: usize, inner: &str) -> String {
    let mut out = String::new();
    for i in 0..depth {
        writeln!(out, "{}k:", " ".repeat(i)).unwrap();
    }
    write!(out, "{}{inner}", " ".repeat(depth)).unwrap();
    out
}

#[test]
fn nesting_is_limited_to_255() {
    for (input, ok) in [
        (nested_flow(255), true),
        (nested_flow(256), false),
        (nested_block(255, "x"), true),
        (nested_block(256, "x"), false),
        (format!("{}x", "- ".repeat(255)), true),
        (format!("{}x", "- ".repeat(256)), false),
        (format!("{}x", "? ".repeat(255)), true),
        (format!("{}x", "? ".repeat(256)), false),
        // Block and flow count together.
        (nested_block(200, &nested_flow(55)), true),
        (nested_block(200, &nested_flow(56)), false),
        (nested_block(200, &nested_flow(250)), false),
        // A sequence and the mapping of its single pair are two levels.
        (format!("{}x{}", "[a: ".repeat(127), "]".repeat(127)), true),
        (format!("{}x{}", "[a: ".repeat(128), "]".repeat(128)), false),
        // Aliases count where they stand.
        (format!("- &a {}\n- [*a]\n", nested_flow(253)), true),
        (format!("- &a {}\n- [*a]\n", nested_flow(254)), false),
        (format!("- &a {}\n- {{*a : x}}\n", nested_flow(253)), true),
        (format!("- &a {}\n- {{*a : x}}\n", nested_flow(254)), false),
    ] {
        let result = parse(input.as_bytes());
        assert_eq!(result.is_ok(), ok, "{input:?}: {result:?}");
        if let Err(e) = result {
            assert!(
                e.to_string().contains("nested deeper than 255 levels"),
                "{e}"
            );
        }
    }
}

#[test]
fn alias_chain_is_limited_after_expansion() {
    let chain = |n: usize| {
        let mut out = String::from("l0: &l0 x\n");
        for i in 1..=n {
            writeln!(out, "l{i}: &l{i} [*l{}]", i - 1).unwrap();
        }
        out
    };
    assert!(parse(chain(254).as_bytes()).is_ok());
    assert!(error_text(chain(255).as_bytes()).contains("nested deeper than 255 levels"));
    // An anchor that contains itself never ends.
    for input in ["&a [*a]", "&a {*a : x}", "a: &a\n  b: &b\n  - *a\n  - *b\n"] {
        error_text(input.as_bytes());
    }
}

#[test]
fn anchor_names_are_those_of_go() {
    let error = "invalid anchor or alias name";
    for input in [
        // Go: the name ends before the colons, which stay for what follows.
        "&a: x",
        "&a: x\n",
        "? &a: x\n",
        "a: &b: c\n",
        "- &a: [x]\n",
        "- &a:b: x\n",
        "- &a:: x\n",
        "- &a:\n",
        "[&a:, b]",
        "- &a:é x\n",
        "- &a::é x\n",
        "- &a:b:é x\n",
        // Go: an error.
        "- &: x\n",
        "- &:: x\n",
        "- &é x\n",
        "- &:é x\n",
        "- &aé x\n",
        "- &a\u{a0}b x\n",
        "- &a😀\n",
        "é: &a x\nb: &é y\n",
        "a: b\n---\n&é c\n",
        "a: b\n---\n*aé\n",
        "a: b\n---\n&: c\n",
        "a: b\n---\n&:é c\n",
        "[&a[]]",
        "{a: &b{}}",
        "a: b\n---\n[&a[]]\n",
        "a: b\n---\n*a{}\n",
        "a: b\n---\n&a[]\n",
        "a: b\n---\n&a\u{feff} c\n",
        // Go scans an implicit key before it knows that it is one.
        "a: b\n---\n&aé c: d\n",
        "a: b\n---\n*aé : d\n",
        "a: b\n---\n&a\u{feff}: d\n",
        "a: b\n---\n!t &é c: d\n",
        "a: b\n---\n[&é c]: d\n",
        "a: b\n--- {&é c: d}\n",
        "a: b\n--- [&é c: d]\n",
        "a: b\n...\n---\n&é c: d\n",
    ] {
        let text = error_text(input.as_bytes());
        assert!(text.ends_with(error), "{input:?}: {text}");
    }
    // Go: an alias key or an error. No anchor has the name of these aliases.
    for input in [
        "x: &a k\n*a: v\n",
        "x: &a k\ny: {*a:, b}\n",
        "- &a x\n- *a:\n",
        "- &a x\n- *a:é\n",
        "- &a x\n- [*a:é]\n",
        "- &a x\n- *aé\n",
    ] {
        error_text(input.as_bytes());
    }
    // Go's names have any ASCII character that is printable, but no flow
    // indicator, and a colon where a name character follows.
    let graphic: Vec<char> = ('!'..='~').filter(|c| !",[]{}".contains(*c)).collect();
    assert_eq!(graphic.len(), 89);
    for c in graphic {
        for name in [format!("{c}x"), format!("x{c}y"), format!("x:{c}y")] {
            let tree = root(&format!("- &{name} v\n- *{name}\n"));
            assert_eq!(alias(&items(&tree)[1]), Some((&*name, 2)), "{name}");
        }
        let last = format!("x{c}");
        let input = format!("- &{last} v\n- *{last}\n");
        assert_eq!(parse(input.as_bytes()).is_ok(), c != ':', "{last}");
    }
    for input in [
        "- &:a x\n- *:a\n",
        "x: &a k\n*a : v\n",
        "- &a::b x\n- *a::b\n",
    ] {
        assert!(parse(input.as_bytes()).is_ok(), "{input:?}");
    }
    // Go reads the names `x` here, in the tokens after the first document.
    for input in ["a: b\n---\n&x: c\n", "a: b\n---\n&x:é c\n"] {
        assert_eq!(root(input), root("a: b\n"), "{input:?}");
    }
}

#[test]
fn a_colon_after_a_property_in_a_flow_collection_is_refused() {
    let error =
        "line 1: plain scalar after an anchor or tag starts with \":\" in a flow collection";
    for input in [
        // Go: a mapping, whose key is the empty node with the property.
        "[!!str :x]",
        "[!foo :x]",
        "[! :x]",
        "[!<!x> :y]",
        "[&a :x]",
        "[!!str &a :x]",
        "[&a !!str :x]",
        "[!!str ::1/128]",
        "[!!str :x y]",
        "{!!str :x}",
        "{? !!str :x}",
        "a: [!!str :x]",
        "{a: [!!str :x]}",
        "[{a: b}, [c], !!str :x]",
        // Go: an error.
        "{b: !!str :x}",
        "{b: &a :x}",
        "{!!str :x: y}",
        "{&a :x: y}",
        "{? !!str :x : y}",
        "[a: !!str :x]",
        "[!!str\n:x]",
        "[!!str # c\n :x]",
    ] {
        assert_eq!(
            error_text(input.as_bytes()).replace("line 2", "line 1"),
            error,
            "{input:?}"
        );
    }
    // Go reads these as the reader does.
    for (input, text) in [
        ("[:x]", ":x"),
        ("[a, :x]", "a"),
        ("[!!str a:x]", "a:x"),
        ("[!!str \":x\"]", ":x"),
        ("[!!str ':x']", ":x"),
        ("[!!str a, :x]", "a"),
        ("- !!str :x", ":x"),
        ("- &a :x", ":x"),
        ("- [a]\n- !!str :x", ":x"),
        ("- {a: b}\n- !!str :x", ":x"),
        ("- [[a], {b: c}]\n- !!str :x", ":x"),
    ] {
        let tree = root(input);
        let found = items(&tree)
            .iter()
            .any(|node| matches!(node, Node::Scalar { value, .. } if **value == *text));
        assert!(found, "{input:?}: {tree:?}");
    }
    for input in [
        "{:x}",
        "{a: :x}",
        "{a: b, :x: c}",
        "!!str :x",
        "a: !!str :x",
        "!!str :x: y",
        "a: [b]\nc: !!str :x",
        // The property belongs to an empty key, as for Go.
        "[!!str : x]",
        "[!!str :, a]",
        "{!!str : x}",
    ] {
        assert!(parse(input.as_bytes()).is_ok(), "{input:?}");
    }
}

#[test]
fn a_comment_inside_plain_text_is_refused() {
    for (input, line) in [
        ("a: x\n\t# c\n  y", 2),
        ("a: x\n\t#\n  y", 2),
        ("a: x\n\t \t# c\n  y", 2),
        ("a: x\n\n\t# c\n\n  y", 3),
        ("a: x\n\t# c\n\t# d\n  y", 2),
        ("a: x\n  y\n\t# c\n  z", 3),
        ("a: x\n\t# - y\n  - z", 2),
        ("a: x\r\t# c\r  y", 2),
        ("a: x\r\n\t# c\r\n  y", 2),
        ("- x\n\t# c\n  y", 2),
        ("a:\n- x\n\t# c\n  y", 3),
        ("a:\n  b: x\n \t# c\n     y", 3),
        ("? x\n\t# c\n  y\n: z", 2),
        ("a: &b !t x\n\t# c\n  y", 2),
        ("a: [x\n\t# c\n  y]", 2),
        ("a: [x\n\t# c\n :y]", 2),
        ("a: {x: y\n\t# c\n z}", 2),
        ("a: {x y\n\t# c\n  z: w}", 2),
        // The parser refuses these itself.
        ("a: x # c\n  y", 1),
        ("a: x\t# c\n  y", 1),
    ] {
        let text = error_text(input.as_bytes());
        assert_eq!(
            text,
            format!("line {line}: comment inside a scalar"),
            "{input:?}"
        );
    }
    // The text ends before the comment, and more text cannot follow.
    for input in [
        "a: x\n  # c\n  y",
        "a: x\n \t# c\n  y",
        "a: x\n# c\n  y",
        "a: x\n\t# c\n  # d\n  y",
        "a: [x # c\n  y]",
        "x\n\t# c\n y",
    ] {
        error_text(input.as_bytes());
    }
    // A comment after the text, and a `#` that is text.
    for (input, text) in [
        ("a: x\n\t# c\n", "x"),
        ("a: x\n\t# c", "x"),
        ("a: x\n\t# c\nb: y", "x"),
        ("a: x\n\t# c\n...\n", "x"),
        ("a: x\n  y\n\t# c\n\t# d\n\nb: z", "x y"),
        ("a:\n\t# c\n  x", "x"),
        ("a: !t\n\t# c\n  x", "x"),
        ("a: x#c\n  y#d\n  -#z", "x#c y#d -#z"),
        ("a: x\n\t\n  y#", "x\ny#"),
        ("a: \"x\n\t# c\n  y\"", "x # c y"),
        ("a: 'x\n  # c\n  y'", "x # c y"),
        ("a: |\n  x\n  \t# c\n  y", "x\n\t# c\ny"),
        ("a: >\n  x\n  # c\n  y", "x # c y"),
    ] {
        assert_eq!(scalar(&entries(&root(input))[0].1), text, "{input:?}");
    }
    for input in [
        "a: [x\n\t# c\n ]",
        "a: [x\n\t# c\n , y]",
        "a: {x\n\t# c\n : y}",
        "a:\n- x\n\t# c\n- y",
    ] {
        let tree = root(input);
        assert_eq!(entries(&tree).len(), 1, "{input:?}");
    }
}

#[test]
fn a_byte_order_mark_is_at_the_start_or_in_quoted_or_block_text() {
    for input in [
        // Go: the text "\u{feff}", which is no query file.
        "\u{feff}\u{feff}\u{feff}",
        "\n\u{feff}",
        "# c\n\u{feff}",
        "\u{feff}\n\u{feff}",
        "...\n\u{feff}",
        // Go: the key "\u{feff}a", or "\u{feff}c".
        "\n\u{feff}a: b",
        "\u{feff}\u{feff}\u{feff}a: b",
        " \u{feff}a: b",
        "---\n\u{feff}a: b",
        "a: b\n\u{feff}c: d",
        "{\u{feff}a: b}",
        "a\u{feff}: b",
        // Go: a part of plain text.
        "a: x\u{feff}y",
        "a: \u{feff}b",
        "a: x\n  \u{feff}y",
        "[a\u{feff}]",
        "- \u{feff}\n- a",
        "a:\u{feff} b",
        "---\u{feff}\na",
        // Go: ignored, or not read.
        "# c\u{feff}\na: b",
        "a: b\n# \u{feff}",
        "a: # \u{feff}\n  b",
        "a: | # \u{feff}\n  b",
        "a: \"b\" # \u{feff}\nc: d",
        "a: | # \u{feff}",
        "a: | # \u{feff}\n",
        "a: |+ # \u{feff}\n\n",
        "a: | # \u{feff}\n# c\nb: c",
        "a: |\n  x\u{feff}\n# \u{feff}\n",
        "a: |\n  x\u{feff}\n\n # \u{feff}\nb: c\n",
        "a: \"x\u{feff}\" # \u{feff}\n",
        "a: b\n... #\u{feff}\n",
        "a: b\n...\n\u{feff}",
        "a: b\n...\n\u{feff}c: d",
        "a: b\n...\n\u{feff}---\nc: d",
        "a: b\n...\n%TAG ! x\n# \u{feff}\n",
        "%YAML 1.1 #\u{feff}\n---\na",
        // Go: an error.
        "a: &x\u{feff} y",
        "a: b\n\u{feff}",
        "{a: b}\n\u{feff}",
        "%YAML 1.1\n\u{feff}---\na",
        "a: |\u{feff}\n  x",
    ] {
        error_text(input.as_bytes());
    }
    assert_eq!(
        error_text("a: b\nc: 'd'\n\u{feff}e: f\n".as_bytes()),
        "line 3: byte order mark is not at the start of the file"
    );
    // Go reads these as the reader does.
    for (input, value) in [
        ("\u{feff}a: b", "b"),
        ("\u{feff}\u{feff}a: b", "b"),
        ("\u{feff}---\na: b", "b"),
        ("\u{feff}%YAML 1.1\n---\na: b", "b"),
        ("a: \"x\u{feff}\"", "x\u{feff}"),
        ("a: \"x\n  \u{feff}y\"", "x \u{feff}y"),
        ("a: '\u{feff}'", "\u{feff}"),
        ("a: |\n  x\u{feff}\n", "x\u{feff}\n"),
        ("a: |\n  \u{feff}x\n", "\u{feff}x\n"),
        ("a: |\n\n  \u{feff}x\n", "\n\u{feff}x\n"),
        ("a: >\n  x\n  \u{feff}y\n", "x \u{feff}y\n"),
        ("a: \"\\uFEFF\"", "\u{feff}"),
        // Beyond the start of the second document nothing is read.
        ("a: b\n---\nc: \"\u{feff}\"", "b"),
        ("a: b\n---\n- c\n- d\n- \u{feff}", "b"),
    ] {
        assert_eq!(scalar(&entries(&root(input))[0].1), value, "{input:?}");
    }
    let key = root("\"\u{feff}a\": b");
    assert_eq!(scalar(&entries(&key)[0].0), "\u{feff}a");
    for input in ["\u{feff}", "\u{feff}\u{feff}", "\u{feff}# c\n"] {
        assert_eq!(parse(input.as_bytes()), Ok(None), "{input:?}");
    }
}

#[test]
fn a_document_has_at_most_100_000_nodes() {
    let flat = |n: usize| format!("[{}]", vec!["x"; n].join(","));
    assert_eq!(items(&root(&flat(99_999))).len(), 99_999);
    assert_eq!(
        error_text(flat(100_000).as_bytes()),
        "line 1: document has more than 100000 nodes"
    );
    // The events are limited as well, where each alias is a node: the limit
    // holds before the tree is built.
    let aliases = |n: usize| format!("[&a x,{}]", vec!["*a"; n].join(","));
    for (input, ok) in [
        (flat(99_999), true),
        (flat(100_000), false),
        (aliases(99_998), true),
        (aliases(99_999), false),
    ] {
        assert_eq!(events(input.as_bytes()).is_ok(), ok);
    }
    // Nodes that the document leaves out count as well.
    for (unit, nodes) in [("{},", 1), ("? ,", 3), (":,", 3), ("a: ,", 3)] {
        let count = (100_000 - 1) / nodes;
        assert!(parse(format!("[{}]", unit.repeat(count)).as_bytes()).is_ok());
        error_text(format!("[{}]", unit.repeat(count + 1)).as_bytes());
    }
    // Written and expanded: the anchor has 100 nodes, and the sequences 3.
    let document = |aliases: usize, written: usize| {
        format!(
            "- &a [{}]\n- [{}]\n- [{}]\n",
            ["x"; 99].join(","),
            vec!["*a"; aliases].join(","),
            vec!["x"; written].join(",")
        )
    };
    let tree = root(&document(900, 9_897));
    assert_eq!(items(&items(&tree)[1]).len(), 900);
    for (aliases, written) in [(900, 9_898), (901, 9_798), (1_000, 0), (20_000, 0)] {
        assert!(
            error_text(document(aliases, written).as_bytes())
                .ends_with("document has more than 100000 nodes")
        );
    }
    assert!(parse(document(901, 9_797).as_bytes()).is_ok());
    // An error in an expansion has the line of the alias.
    assert!(error_text(document(1_000, 0).as_bytes()).starts_with("line 2: "));
}

#[test]
fn tags_have_at_most_1_mib() {
    const LIMIT: usize = 1 << 20;
    let one = |n: usize| format!("!{} x", "a".repeat(n - 1));
    assert!(parse(one(LIMIT).as_bytes()).is_ok());
    assert_eq!(
        error_text(one(LIMIT + 1).as_bytes()),
        "line 1: tags have more than 1048576 bytes"
    );
    // The length is that of the resolved tag.
    let prefix = "t".repeat(1_000);
    let many = |tag: &str, n: usize| format!("%TAG ! {prefix}\n---\n[{}]", vec![tag; n].join(","));
    for tag in ["!a x", "!a []", "!a {}", "!a"] {
        assert!(parse(many(tag, LIMIT / 1_001).as_bytes()).is_ok(), "{tag}");
        error_text(many(tag, LIMIT / 1_001 + 1).as_bytes());
    }
    let core = "tag:yaml.org,2002:str".len();
    let short = |n: usize| format!("[{}]", vec!["!!str x"; n].join(","));
    assert!(parse(short(LIMIT / core).as_bytes()).is_ok());
    error_text(short(LIMIT / core + 1).as_bytes());
    // Each alias shares the tag of its anchor.
    let shared = format!(
        "- &a {} \n- [{}]\n",
        one(LIMIT),
        vec!["*a"; 1_000].join(",")
    );
    assert!(parse(shared.as_bytes()).is_ok());
}

#[test]
fn aliases_expand_to_at_most_16_mib_of_text() {
    let text = "x".repeat(1 << 20);
    let document = |n: usize| format!("- &a {text}\n- [{}]\n", vec!["*a"; n].join(","));
    assert!(parse(document(16).as_bytes()).is_ok());
    assert_eq!(
        error_text(document(17).as_bytes()),
        "line 2: aliases expand to more than 16777216 bytes of text"
    );
    // The limit is on the whole document, at any depth.
    let nested = format!("- &a {text}\n- &b [*a, *a, *a]\n- [*b, *b, *b, *b, *b]\n");
    // An error in an expansion has the line of the outermost alias.
    assert!(error_text(nested.as_bytes()).starts_with("line 3: "));
}

#[test]
fn alias_bomb_fails_fast() {
    let mut bombs = vec![];
    for d in documents() {
        if d.name == "edge/bomb" || d.name == "edge/bomb_root" {
            bombs.push(d.input);
        }
    }
    assert_eq!(bombs.len(), 2);
    for bomb in bombs {
        let error = error_text(&bomb);
        assert!(time(&bomb) < within(Duration::from_millis(100)), "{error}");
        assert!(error.contains("more than 100000 nodes"), "{error}");
    }
}

#[test]
fn expanded_aliases_share_their_text() {
    let input = format!(
        "- &a !<tag:{}> {}\n- [{}]\n",
        "t".repeat(10_000),
        "x".repeat(10_000),
        ["*a"; 1_000].join(",")
    );
    let tree = root(&input);
    let (
        Node::Scalar {
            value: a, tag: ta, ..
        },
        Node::Scalar {
            value: b, tag: tb, ..
        },
    ) = (&items(&tree)[0], &items(&items(&tree)[1])[999])
    else {
        panic!("not scalars");
    };
    assert!(Arc::ptr_eq(a, b));
    assert!(Arc::ptr_eq(ta.as_ref().unwrap(), tb.as_ref().unwrap()));
}

#[test]
fn aliases_stand_for_their_anchor() {
    let tree = root("- &a x\n- *a\n- &a [y]\n- *a\n- {<<: *a, *a : z}\n");
    let items_ = items(&tree);
    assert_eq!(scalar(&items_[1]), "x");
    assert_eq!(scalar(&items(&items_[3])[0]), "y");
    let map = entries(&items_[4]);
    assert_eq!(scalar(&map[0].0), "<<");
    assert_eq!(scalar(&items(&map[1].0)[0]), "y");
    // The line is that of the anchor; the alias has its own.
    let marks: Vec<(u32, Option<(&str, u32)>)> =
        items_.iter().map(|n| (n.line(), alias(n))).collect();
    assert_eq!(
        marks,
        [
            (1, None),
            (1, Some(("a", 2))),
            (3, None),
            (3, Some(("a", 4))),
            (5, None)
        ]
    );
    assert_eq!(alias(&map[0].1), Some(("a", 5)));
    assert_eq!(alias(&map[1].0), Some(("a", 5)));
    // Only the node itself, not what it contains.
    assert_eq!(alias(&items(&items_[3])[0]), None);
    // An alias inside an anchor keeps its own place wherever it is expanded.
    let nested = root("- &a x\n- &b [*a]\n- *b\n");
    let last = &items(&nested)[2];
    assert_eq!(alias(last), Some(("b", 3)));
    assert_eq!(alias(&items(last)[0]), Some(("a", 2)));

    error_text(b"- *a\n- &a x\n");
    error_text(b"- &a x\n- &b *a\n");
}

/// The repeated keys of a mapping as Go finds them (`checkMappingKeys`): two
/// keys of the same kind with the same value, where the value of an alias is
/// its name. Each is the name of the key with the lines of the second and the
/// first.
fn repeated_keys(map: &Node) -> Vec<(String, u32, u32)> {
    let keys: Vec<(bool, &str, u32)> = entries(map)
        .iter()
        .map(|(key, _)| match alias(key) {
            Some((name, line)) => (true, name, line),
            None => (false, scalar(key), key.line()),
        })
        .collect();
    let mut out = vec![];
    for (i, first) in keys.iter().enumerate() {
        for second in &keys[i + 1..] {
            if (first.0, first.1) == (second.0, second.1) {
                out.push((second.1.to_owned(), second.2, first.2));
            }
        }
    }
    out
}

#[test]
fn alias_keys_can_be_compared_as_go_does() {
    // The errors are those of go.yaml.in/yaml/v4 4.0.0, "line 3: mapping key
    // "a" already defined at line 2" for the second.
    for (input, repeated) in [
        // Two anchors with the same text: accepted, the last wins.
        ("x: {p: &a k, q: &b k}\n*a : 1\n*b : 2\n", vec![]),
        ("x: {p: &a k}\n*a : 1\n*a : 2\n", vec![("a", 3, 2)]),
        // The anchor is another one the second time, the name is not.
        (
            "x: {p: &a k}\n*a : 1\ny: {p: &a l}\n*a : 2\n",
            vec![("a", 4, 2)],
        ),
        // Null keys are ignored, but not those.
        ("x: {p: &a ~}\n*a : 1\n*a : 2\n", vec![("a", 3, 2)]),
        // A key and an alias of the same text are two kinds.
        ("x: {p: &a k}\n*a : 1\nk: 2\n", vec![]),
    ] {
        let repeated: Vec<(String, u32, u32)> = repeated
            .into_iter()
            .map(|(name, second, first)| (name.to_owned(), second, first))
            .collect();
        assert_eq!(repeated_keys(&root(input)), repeated, "{input:?}");
    }
    let tree = root("x: {p: &a k, q: &b k}\n*a : 1\n*b : 2\n");
    let texts: Vec<&str> = entries(&tree).iter().map(|(key, _)| scalar(key)).collect();
    assert_eq!(texts, ["x", "k", "k"]);
}

#[test]
fn plain_tag_and_line_are_kept() {
    let tree = root(
        "a: b\n'<<': \"~\"\n<<: ~\n? |\n  x\n: !!str\n!foo c: !<tag:yaml.org,2002:int> 1\nd: !\n  - !!seq []\n",
    );
    let map = entries(&tree);
    let show = |node: &Node| match node {
        Node::Scalar {
            value,
            plain,
            tag,
            line,
            ..
        } => format!("{value:?} {plain} {tag:?} {line}"),
        Node::Seq {
            items, tag, line, ..
        } => {
            format!("seq {} {tag:?} {line}", items.len())
        }
        Node::Map {
            entries, tag, line, ..
        } => {
            format!("map {} {tag:?} {line}", entries.len())
        }
    };
    let shown: Vec<(String, String)> = map.iter().map(|(k, v)| (show(k), show(v))).collect();
    let expected = [
        ("\"a\" true None 1", "\"b\" true None 1"),
        ("\"<<\" false None 2", "\"~\" false None 2"),
        ("\"<<\" true None 3", "\"~\" true None 3"),
        ("\"x\\n\" false None 4", "\"\" true Some(\"!!str\") 6"),
        (
            "\"c\" true Some(\"!foo\") 7",
            "\"1\" true Some(\"!!int\") 7",
        ),
        ("\"d\" true None 8", "seq 1 Some(\"!\") 8"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()));
    assert_eq!(shown, expected);
}

#[test]
fn empty_scalar_differs_from_a_tilde() {
    for (input, value) in [
        ("a:", ""),
        ("a: ~", "~"),
        ("a: !!str", ""),
        ("a: !!str ~", "~"),
        ("a: &x", ""),
        ("a: &x ~", "~"),
        ("{a}", ""),
        ("{a: }", ""),
        ("{a: ~}", "~"),
        ("? a", ""),
        ("a: ~ # c", "~"),
    ] {
        assert_eq!(scalar(&entries(&root(input))[0].1), value, "{input:?}");
    }
    for (input, value) in [("-", ""), ("- ~", "~"), ("- # c\n- x", "")] {
        assert_eq!(scalar(&items(&root(input))[0]), value, "{input:?}");
    }
    for (input, value) in [
        (": x", ""),
        ("? \n: x", ""),
        ("~: x", "~"),
        ("? ~\n: x", "~"),
    ] {
        assert_eq!(scalar(&entries(&root(input))[0].0), value, "{input:?}");
    }
}

#[test]
fn deepest_tree_needs_little_stack() {
    let inputs = [
        nested_flow(255),
        format!("{}x{}", "{a: ".repeat(255), "}".repeat(255)),
        format!("{}x{}", "{? ".repeat(255), "}".repeat(255)),
        nested_block(255, "x"),
        format!("{}x", "- ".repeat(255)),
        format!("{}x", "? ".repeat(255)),
        format!("- &a {}\n- [*a]\n", nested_flow(253)),
    ];
    on_small_stack(move || {
        for input in inputs {
            let tree = root(&input);
            let copy = tree.clone();
            assert!(tree == copy);
            assert!(!format!("{tree:?}").is_empty());
            assert!(!format!("{tree:#?}").is_empty());
            drop(tree);
            drop(copy);
        }
    });
}

#[test]
fn nesting_never_overflows_the_stack() {
    let inputs: Vec<String> = ["[", "{", "- ", "? ", "[a: ", "{? ", "&a [", "!a {"]
        .iter()
        .map(|unit| unit.repeat((10 << 20) / unit.len()))
        .collect();
    on_small_stack(move || {
        for input in inputs {
            assert!(error_text(input.as_bytes()).contains("nested deeper than 255 levels"));
        }
    });
}

/// The processor time of this thread, which other processes do not add to.
fn thread_cpu() -> Duration {
    let t = clock_gettime(ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(t.tv_sec).unwrap(),
        u32::try_from(t.tv_nsec).unwrap(),
    )
}

/// The processor time of `parse`, best of three runs.
fn time(input: &[u8]) -> Duration {
    (0..3)
        .map(|_| {
            let start = thread_cpu();
            let _ = parse(input);
            thread_cpu() - start
        })
        .min()
        .unwrap()
}

#[test]
fn time_is_linear() {
    const SIZE: usize = 1 << 16;
    let units = [
        "a",
        "a ",
        "a: b\n",
        "- a\n",
        "\n",
        "#\n",
        "'",
        "\"",
        "\\",
        ":",
        "*a",
        "&a ",
        "!a ",
        "|",
        "]",
        "\t",
        "a:\n- ",
        "? a\n",
        "...\n",
        "\u{feff}",
        "é",
        "~\n",
        "- - a\n",
        "[],",
        "{a,b},",
        "%TAG ! !\n",
        "- |\n a\n",
        "\r\n",
        "\\n",
        "- &a x\n- *a\n",
    ];
    type Frame = fn(String) -> String;
    let frames: [Frame; 5] = [
        |text| format!("[{text}]"),
        |text| format!("\"{text}\""),
        |text| format!("|\n {text}"),
        |text| format!("a: b\n---\n{text}"),
        |text| text,
    ];
    for unit in units {
        for frame in frames {
            let sized = |size: usize| frame(unit.repeat(size / unit.len())).into_bytes();
            let (small, large) = (time(&sized(SIZE)), time(&sized(4 * SIZE)));
            assert!(
                large < within(Duration::from_secs(5)),
                "{unit:?}: {large:?}"
            );
            // Four times the size takes four times the time, and sixteen times
            // when it grows with the square. Short times are mostly noise. Both
            // are processor time, so that this holds on a machine under load.
            assert!(
                large < Duration::from_millis(50) || large < small * 10,
                "{unit:?}: {small:?}, then {large:?}"
            );
        }
    }
}

#[test]
fn every_document_parses_or_fails_as_its_events() {
    // Documents whose events are accepted and whose tree is too large.
    let mut too_large = vec![];
    let (mut none, mut some) = (0, 0);
    for d in documents() {
        match (events(&d.input), parse(&d.input)) {
            (Err(a), Err(b)) => assert_eq!(a, b, "{}", d.name),
            (Ok(e), Ok(None)) => {
                assert!(e.is_empty(), "{}", d.name);
                none += 1;
            }
            (Ok(e), Ok(Some(_))) => {
                assert!(!e.is_empty(), "{}", d.name);
                some += 1;
            }
            (Ok(_), Err(_)) => too_large.push(d.name),
            (Err(e), Ok(_)) => panic!("{}: {e}", d.name),
        }
    }
    assert_eq!(
        too_large,
        [
            "edge/alias_nodes_110000",
            "edge/alias_self",
            "edge/alias_self_root",
            "edge/alias_self_unknown",
            "edge/bomb",
            "edge/bomb_root",
            "edge/deep_alias_chain",
            "edge/deep_alias_chain_300",
            "edge/merge_self",
        ]
    );
    assert_eq!((none, some), (13, 3345));
}

#[test]
fn error_messages_follow_the_style_guide() {
    for (input, message) in [
        ("a: [,", "expected a value"),
        ("a: 'b", "quoted scalar is not closed"),
        ("-\t- a", "tab is not allowed here"),
        ("\t- a", "block collection is indented with a tab"),
        ("a: *b", "alias refers to an undefined anchor"),
        ("!x!y z", "tag handle is not declared"),
        ("[[]", "bracket is not closed"),
        ("a: b: c", "mapping value is not allowed here"),
        ("@", "unexpected character \"@\""),
        ("{a: b]", "bracket does not match the open one"),
    ] {
        let e = parse(input.as_bytes()).unwrap_err();
        assert_eq!(e.line(), Some(1), "{input:?}");
        assert_eq!(e.to_string(), format!("line 1: {message}"));
        let _: &dyn std::error::Error = &e;
    }
    // Every error of the fixtures has a text of its own.
    let mut errors = 0;
    for d in documents() {
        let Err(e) = events(&d.input) else { continue };
        errors += 1;
        let text = e.to_string();
        let message = match e.line() {
            Some(line) => text.strip_prefix(&format!("line {line}: ")).expect(&text),
            None => &text,
        };
        assert_ne!(message, "invalid syntax", "{}", d.name);
        assert!(!message.ends_with(['.', '\n']), "{}: {text}", d.name);
        // Quotation marks are double, but for a character that is quoted.
        assert!(
            message.starts_with("unexpected character ") || !message.contains(['`', '\'']),
            "{}: {text}",
            d.name
        );
        assert!(
            message.starts_with(|c: char| c.is_lowercase() || matches!(c, '%' | '!'))
                || message.starts_with("UTF-16"),
            "{}: {text}",
            d.name
        );
    }
    assert_eq!(errors, 407);
}
