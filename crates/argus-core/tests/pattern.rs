//! Tests of the pattern matcher (design section 6.6) against `path.Match`.
//!
//! Integration tests use only the public API and read the generated fixtures
//! of `tests/fixtures`. The crate denies `unwrap`, `expect`, `panic` and
//! indexing in library code; a test that fails by panicking needs them, so
//! each test file opens with these allows.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::time::{Duration, Instant};

mod common;

use argus_core::pattern::{Pattern, is_pattern};
use common::within;

const PATHMATCH: &str = include_str!("fixtures/pathmatch.json");

#[test]
fn matches_go_path_match() {
    let rows: serde_json::Value = serde_json::from_str(PATHMATCH).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 6753, "fixture size changed");
    let (mut bad, mut matched_rows) = (0, 0);
    for row in rows {
        let pattern = row["pattern"].as_str().unwrap();
        let name = row["name"].as_str().unwrap();
        let matched = row["matched"].as_bool().unwrap();
        let bad_pattern = row["bad_pattern"].as_bool().unwrap();
        let compiled = Pattern::new(pattern);
        if bad_pattern {
            bad += 1;
            assert!(compiled.is_err(), "pattern {pattern:?} must be refused");
        } else {
            let compiled = compiled
                .unwrap_or_else(|e| panic!("pattern {pattern:?} must be accepted, got {e}"));
            assert_eq!(
                compiled.matches(name),
                matched,
                "pattern {pattern:?} name {name:?}"
            );
            if matched {
                matched_rows += 1;
            }
        }
    }
    // A malformed pattern has one row: Go reports it for every name.
    assert_eq!(bad, 33, "bad patterns");
    assert_eq!(matched_rows, 696, "matched rows");
}

#[test]
fn is_pattern_follows_the_specification() {
    for s in ["*", "a?", "[a]", "x\\*"] {
        assert!(is_pattern(s), "{s:?}");
    }
    for s in ["", "plain", "a]b", "a-b_c", "a\\b"] {
        assert!(!is_pattern(s), "{s:?}");
    }
}

#[test]
fn no_exponential_time() {
    let pattern = Pattern::new(&"*a".repeat(50)).unwrap();
    let name = "a".repeat(10_000);
    let start = Instant::now();
    assert!(pattern.matches(&name));
    assert!(!pattern.matches(&format!("{name}b")));
    assert!(start.elapsed() < within(Duration::from_secs(1)));
}

#[test]
fn star_and_question_mark_stop_at_slash() {
    let star = Pattern::new("a*c").unwrap();
    assert!(star.matches("abbc"));
    assert!(!star.matches("ab/c"));
    assert!(!Pattern::new("a?c").unwrap().matches("a/c"));
    assert!(Pattern::new("a[/]c").unwrap().matches("a/c"));
}

#[test]
fn multibyte_characters_count_once() {
    assert!(Pattern::new("?").unwrap().matches("é"));
    assert!(Pattern::new("[à-é]").unwrap().matches("ä"));
    assert!(!Pattern::new("?").unwrap().matches("éé"));
}

#[test]
fn error_message_follows_the_style_guide() {
    let e = Pattern::new("[a").unwrap_err();
    let text = e.to_string();
    assert!(text.starts_with(|c: char| c.is_lowercase()), "{text}");
    assert!(!text.ends_with('.'), "{text}");
    let _: &dyn std::error::Error = &e;
}
