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
use std::time::{Duration, Instant};

use argus_core::yaml::{Event, Node, events, parse};

const YAML: &str = include_str!("fixtures/yaml.json");

const CONTROL: &str = "section 5: a control character anywhere in the file is refused";
const UTF8: &str = "section 5: invalid UTF-8 anywhere in the file is refused";
const UTF16: &str = "section 5: UTF-16 is refused";
const BINARY: &str = "section 5: !!binary text that is not UTF-8 is refused";
const DEPTH: &str = "section 5: nesting is limited to 255 levels";
const VERSION: &str = "section 5: %YAML other than 1.1 before a later document is refused";
const KEY: &str = "section 5: an implicit key of more than 1024 characters is refused";
const ANCHOR: &str = "section 5: anchor names that Go refuses are accepted";
const BLOCK_SCALAR: &str =
    "section 5: a block scalar with a blank line and then an indented # line is refused";
const TAB: &str = "section 5: a tab as indentation inside a flow collection is refused";
const ABSENT: &str = "unstated: the line of a node that the document leaves out";
const SEPARATOR: &str = "unstated: U+2028 and U+2029 are line breaks for Go alone";
const NEXT_DOCUMENT: &str = "unstated: an error in the first tokens of the next document";

/// The documents whose tree is not Go's, with the reason. A reason refers to
/// section 5 of the specification; one that starts with `unstated` is a
/// difference section 5 does not state.
const KNOWN_DIFFERENCES: &[(&str, &str)] = &[
    ("edge/alias_name_unicode", ANCHOR),
    ("edge/control_2028_break", SEPARATOR),
    ("edge/control_2028_literal", SEPARATOR),
    ("edge/control_7f", CONTROL),
    ("edge/control_80", CONTROL),
    ("edge/control_85", CONTROL),
    ("edge/control_85_break", CONTROL),
    ("edge/control_85_quoted", CONTROL),
    ("edge/control_9f", CONTROL),
    ("edge/deep_block_256", DEPTH),
    ("edge/deep_block_300", DEPTH),
    ("edge/deep_block_and_flow", DEPTH),
    ("edge/deep_dashes_1000", DEPTH),
    ("edge/deep_dashes_256", DEPTH),
    ("edge/deep_flow_map_1000", DEPTH),
    ("edge/deep_flow_map_256", DEPTH),
    ("edge/deep_flow_sequence_1000", DEPTH),
    ("edge/deep_flow_sequence_255", DEPTH),
    ("edge/deep_flow_sequence_256", DEPTH),
    ("edge/deep_questions_1000", DEPTH),
    ("edge/deep_unknown_1000", DEPTH),
    ("edge/deep_unknown_254", DEPTH),
    ("edge/key_1025", KEY),
    ("edge/key_1025_multibyte", KEY),
    ("edge/key_1200", KEY),
    ("edge/key_binary_invalid_utf8", BINARY),
    ("edge/key_flow_1200", KEY),
    ("edge/key_flow_collection_1200", KEY),
    ("edge/key_nested_1200", KEY),
    ("edge/key_quoted_1023", KEY),
    ("edge/key_quoted_1200", KEY),
    ("edge/key_single_1200", KEY),
    ("edge/key_spaces_1200", KEY),
    ("edge/multi_first_empty", ABSENT),
    (
        "edge/multi_second_control_across_blocks_offset_1024",
        CONTROL,
    ),
    ("edge/multi_second_control_block_100_lines", CONTROL),
    (
        "edge/multi_second_control_far_document_offset_2048",
        CONTROL,
    ),
    ("edge/multi_second_control_flow_80k", CONTROL),
    ("edge/multi_second_control_offset_512", CONTROL),
    ("edge/multi_second_control_second_token_long", CONTROL),
    ("edge/multi_second_control_sequence_100_lines", CONTROL),
    ("edge/multi_second_directive_12", VERSION),
    (
        "edge/multi_second_invalid_utf8_across_blocks_offset_1024",
        UTF8,
    ),
    ("edge/multi_second_invalid_utf8_block_100_lines", UTF8),
    (
        "edge/multi_second_invalid_utf8_far_document_offset_2048",
        UTF8,
    ),
    ("edge/multi_second_invalid_utf8_flow_8k", UTF8),
    ("edge/multi_second_invalid_utf8_offset_512", UTF8),
    ("edge/multi_second_invalid_utf8_sequence_100_lines", UTF8),
    ("edge/only_start", ABSENT),
    ("edge/start_and_end", ABSENT),
    ("edge/start_comment", ABSENT),
    ("edge/trailing_after_end_bad", NEXT_DOCUMENT),
    ("edge/utf16_be", UTF16),
    ("edge/utf16_bom_only", UTF16),
    ("edge/utf16_le", UTF16),
    (r#"scalar/cache_seconds/!!binary "/w==""#, BINARY),
    ("scalar/column/", ABSENT),
    (r#"scalar/column/!!binary "/w==""#, BINARY),
    (r#"scalar/column_name/!!binary "/w==""#, BINARY),
    (r#"scalar/columns/!!binary "/w==""#, BINARY),
    (r#"scalar/description/!!binary "/w==""#, BINARY),
    (r#"scalar/mapping/!!binary "/w==""#, BINARY),
    ("scalar/mapping_key/", ABSENT),
    (r#"scalar/mapping_key/!!binary "/w==""#, BINARY),
    (r#"scalar/mapping_value/!!binary "/w==""#, BINARY),
    (r#"scalar/master/!!binary "/w==""#, BINARY),
    (r#"scalar/metrics/!!binary "/w==""#, BINARY),
    (r#"scalar/metrics_element/!!binary "/w==""#, BINARY),
    (r#"scalar/name/!!binary "/w==""#, BINARY),
    (r#"scalar/pg_version/!!binary "/w==""#, BINARY),
    (r#"scalar/predicate_query/!!binary "/w==""#, BINARY),
    (r#"scalar/primary/!!binary "/w==""#, BINARY),
    (r#"scalar/query/!!binary "/w==""#, BINARY),
    ("scalar/query_key/", ABSENT),
    (r#"scalar/query_key/!!binary "/w==""#, BINARY),
    (r#"scalar/query_value/!!binary "/w==""#, BINARY),
    (r#"scalar/root/!!binary "/w==""#, BINARY),
    (r#"scalar/runonserver/!!binary "/w==""#, BINARY),
    (r#"scalar/target_databases/!!binary "/w==""#, BINARY),
    (r#"scalar/target_databases_element/!!binary "/w==""#, BINARY),
    (r#"scalar/unknown/!!binary "/w==""#, BINARY),
    ("scalar/unknown_key/", ABSENT),
    (r#"scalar/unknown_key/!!binary "/w==""#, BINARY),
    (r#"scalar/usage/!!binary "/w==""#, BINARY),
    ("suite/2SXE", ANCHOR),
    ("suite/565N", BINARY),
    ("suite/6XDY", ABSENT),
    ("suite/6ZKB", VERSION),
    ("suite/8XYN", ANCHOR),
    ("suite/9DXL", VERSION),
    ("suite/C2DT", ABSENT),
    ("suite/MUS6/02", ABSENT),
    ("suite/MUS6/03", ABSENT),
    ("suite/MUS6/04", ABSENT),
    ("suite/PW8X", ABSENT),
    ("suite/S98Z", BLOCK_SCALAR),
    ("suite/W5VH", ANCHOR),
    ("suite/Y79Y/003", TAB),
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
        Event::Alias { name, line, .. } => {
            describe("alias", u64::from(*line), None, None, Some(name), false)
        }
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

#[test]
fn tree_matches_go() {
    let documents = documents();
    assert_eq!(documents.len(), 3774, "fixture size changed");
    let known: BTreeMap<&str, &str> = KNOWN_DIFFERENCES.iter().copied().collect();
    assert_eq!(known.len(), KNOWN_DIFFERENCES.len(), "repeated document");

    let (mut go_errors, mut go_empty) = (0, 0);
    let mut differing: BTreeMap<&str, String> = BTreeMap::new();
    for d in &documents {
        match &d.tree {
            None => go_errors += 1,
            Some(tree) if tree.is_empty() => go_empty += 1,
            Some(_) => {}
        }
        let ours = events(&d.input);
        match (&d.tree, &ours) {
            (None, Err(_)) => {}
            (None, Ok(_)) => {
                differing.insert(&d.name, "Go reports an error".to_owned());
            }
            (Some(_), Err(e)) => {
                differing.insert(&d.name, format!("error: {e}"));
            }
            (Some(go), Ok(ours)) => {
                let ours: Vec<String> = ours.iter().map(our_line).collect();
                if *go != ours {
                    let at = go.iter().zip(&ours).take_while(|(a, b)| a == b).count();
                    differing.insert(
                        &d.name,
                        format!("event {at}: Go {:?}, ours {:?}", go.get(at), ours.get(at)),
                    );
                }
            }
        }
    }
    assert_eq!(go_errors, 324, "documents that Go refuses");
    assert_eq!(go_empty, 14, "empty documents");

    let mut report = String::new();
    for (name, what) in &differing {
        if !known.contains_key(name) {
            writeln!(report, "not listed: {name}: {what}").unwrap();
        }
    }
    for name in known.keys() {
        if !differing.contains_key(name) {
            writeln!(report, "no longer differs: {name}").unwrap();
        }
    }
    assert!(report.is_empty(), "{} differ\n{report}", differing.len());
    let unstated = known.values().filter(|r| r.starts_with("unstated")).count();
    assert_eq!((differing.len(), unstated), (98, 17), "differences");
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
        Ok(tree) => panic!(
            "{:?} must be refused, got {tree:?}",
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
        "a: b\n---\n...\n%YAML 1.2\n---\nc: d\n",
        "a: b\n%FOO\n---\nc: d\n",
        "a: b\n%YAML 1.1\n---\nc: d\n",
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
        // Errors beyond the start of the second document are not read.
        "a: b\n---\nc: d\n  e: [\n",
        "a: b\n---\nc: *nope\n",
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
    // An escape is not a control character of the file.
    assert_eq!(scalar(&root("\"\\x01\"")), "\u{1}");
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
fn aliases_expand_to_100_000_nodes() {
    // An anchor of 100 nodes, 1000 times.
    let anchor = format!("&a [{}]", ["x"; 99].join(","));
    let document = |aliases: usize| format!("- {anchor}\n- [{}]\n", vec!["*a"; aliases].join(","));
    let tree = root(&document(1000));
    assert_eq!(items(&items(&tree)[1]).len(), 1000);
    let error = error_text(document(1001).as_bytes());
    assert_eq!(error, "line 2: aliases expand to more than 100000 nodes");
    // The limit is on the whole document, not on one alias.
    let split = format!(
        "- {anchor}\n- [{}]\n- [{}]\n",
        ["*a"; 500].join(","),
        ["*a"; 501].join(",")
    );
    assert!(error_text(split.as_bytes()).contains("100000 nodes"));
    // Nodes that no alias makes do not count.
    let wide = format!("[{}]", ["x"; 150_000].join(","));
    assert_eq!(items(&root(&wide)).len(), 150_000);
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
        let start = Instant::now();
        let error = error_text(&bomb);
        assert!(start.elapsed() < Duration::from_millis(100), "{error}");
        assert!(error.contains("100000 nodes"), "{error}");
    }
}

#[test]
fn expanded_aliases_share_their_text() {
    // 10 000 copies of 20 kB would be 200 MB; the limits allow far more.
    let input = format!(
        "- &a !<tag:{}> {}\n- [{}]\n",
        "t".repeat(10_000),
        "x".repeat(10_000),
        ["*a"; 10_000].join(",")
    );
    let tree = root(&input);
    let (
        Node::Scalar {
            value: a, tag: ta, ..
        },
        Node::Scalar {
            value: b, tag: tb, ..
        },
    ) = (&items(&tree)[0], &items(&items(&tree)[1])[9_999])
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
    // The line is that of the anchor, and the node states that it is an alias.
    let marks: Vec<(u32, bool)> = items_.iter().map(|n| (n.line(), n.is_alias())).collect();
    assert_eq!(
        marks,
        [(1, false), (1, true), (3, false), (3, true), (5, false)]
    );
    // Only the node itself, not what it contains.
    assert!(!items(&items_[3])[0].is_alias());

    error_text(b"- *a\n- &a x\n");
    error_text(b"- &a x\n- &b *a\n");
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

#[test]
fn time_is_linear() {
    const SIZE: usize = 1 << 18;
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
        "\\ud83d",
    ];
    for unit in units {
        let text = unit.repeat(SIZE / unit.len());
        for input in [
            format!("[{text}]"),
            format!("\"{text}\""),
            format!("|\n {text}"),
            format!("a: b\n---\n{text}"),
            text,
        ] {
            let start = Instant::now();
            let _ = parse(input.as_bytes());
            let elapsed = start.elapsed();
            assert!(elapsed < Duration::from_secs(1), "{unit:?}: {elapsed:?}");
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
    assert_eq!((none, some), (13, 3354));
}

#[test]
fn error_messages_follow_the_style_guide() {
    for input in [
        "a: [,", "a: 'b", "\t- a", "a: *b", "!x!y z", "[[]", "a: b: c",
    ] {
        let e = parse(input.as_bytes()).unwrap_err();
        assert_eq!(e.line(), Some(1), "{input:?}");
        let text = e.to_string();
        let message = text.strip_prefix("line 1: ").expect(&text);
        assert!(!message.ends_with(['.', '\n']), "{text}");
        assert!(
            !message.starts_with(|c: char| c.is_uppercase()),
            "{input:?}: {text}"
        );
        let _: &dyn std::error::Error = &e;
    }
}
