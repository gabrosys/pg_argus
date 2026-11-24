//! Tests of the version ranges (design section 6.1) against
//! `github.com/Masterminds/semver/v3`.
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

use argus_core::version::{Constraint, ConstraintError, PgVersion};

const SEMVER: &str = include_str!("fixtures/semver.json");

fn v(major: u64, minor: u64, patch: u64) -> PgVersion {
    PgVersion {
        major,
        minor,
        patch,
    }
}

fn parse_version(s: &str) -> PgVersion {
    let mut parts = s.split('.').map(|p| p.parse::<u64>().unwrap());
    let version = v(
        parts.next().unwrap(),
        parts.next().unwrap(),
        parts.next().unwrap(),
    );
    assert!(parts.next().is_none(), "{s}");
    version
}

#[test]
fn from_num_splits_server_version_num() {
    assert_eq!(PgVersion::from_num(180_007), v(18, 0, 7));
    assert_eq!(PgVersion::from_num(160_016), v(16, 0, 16));
    assert_eq!(PgVersion::from_num(190_000), v(19, 0, 0));
    assert_eq!(PgVersion::from_num(0), v(0, 0, 0));
    assert_eq!(PgVersion::from_num(u32::MAX), v(429_496, 72, 95));
    assert_eq!(PgVersion::from_num(180_007).to_string(), "18.0.7");
}

#[test]
fn matches_masterminds_semver() {
    let rows: serde_json::Value = serde_json::from_str(SEMVER).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 754, "fixture size changed");
    let (mut parsed, mut refused, mut checks) = (0, 0, 0);
    for row in rows {
        let text = row["constraint"].as_str().unwrap();
        let ok = row["ok"].as_bool().unwrap();
        let expected = row["check"].as_object().unwrap();
        let constraint = Constraint::parse(text);
        if !ok {
            refused += 1;
            assert!(expected.is_empty(), "{text:?}");
            assert!(constraint.is_err(), "constraint {text:?} must be refused");
            continue;
        }
        parsed += 1;
        let constraint =
            constraint.unwrap_or_else(|e| panic!("constraint {text:?} must be accepted, got {e}"));
        assert!(!expected.is_empty(), "{text:?}");
        for (version, want) in expected {
            checks += 1;
            assert_eq!(
                constraint.check(&parse_version(version)),
                want.as_bool().unwrap(),
                "constraint {text:?} version {version}"
            );
        }
    }
    assert_eq!(parsed, 655, "rows that parse");
    assert_eq!(refused, 99, "rows that do not parse");
    assert_eq!(checks, 655 * 6, "checks run");
}

#[test]
fn length_limit_is_512_bytes() {
    let at_limit = format!("{}1", " ".repeat(511));
    assert_eq!(at_limit.len(), 512);
    assert!(Constraint::parse(&at_limit).is_ok());
    let over = format!("{}1", " ".repeat(512));
    assert_eq!(over.len(), 513);
    assert_eq!(Constraint::parse(&over), Err(ConstraintError::TooLong));
}

#[test]
fn or_groups_are_limited_to_32() {
    let groups = |n: usize| vec!["17"; n].join("||");
    assert!(Constraint::parse(&groups(32)).is_ok());
    assert_eq!(
        Constraint::parse(&groups(33)),
        Err(ConstraintError::TooManyGroups)
    );
}

#[test]
fn number_overflow_is_an_error() {
    assert!(Constraint::parse(">=18446744073709551615").is_ok());
    assert!(Constraint::parse(">=18446744073709551616").is_err());
    assert!(Constraint::parse("1.18446744073709551616").is_err());
    assert!(Constraint::parse("1.1.18446744073709551616").is_err());
}

#[test]
fn whitespace_is_that_of_go() {
    // Go's \s has no vertical tab.
    assert!(Constraint::parse("\x0b>=17").is_err());
    assert!(Constraint::parse(">=17\x0b").is_err());
    assert!(Constraint::parse("\t>=17\n").is_ok());
}

#[test]
fn prerelease_of_the_constraint_compares_as_in_go() {
    let at = |s: &str, version: PgVersion| Constraint::parse(s).unwrap().check(&version);
    // A release is above every prerelease of the same numbers.
    assert!(at(">17.0.0-rc1", v(17, 0, 0)));
    assert!(!at("<17.0.0-rc1", v(17, 0, 0)));
    assert!(at("!=17.0.x-rc1", v(17, 0, 0)));
    assert!(!at("!=17.0.x", v(17, 0, 3)));
    assert!(at("!=17.0.0-rc.1", v(17, 0, 0)));
    assert!(!at("=17.0.0-rc1", v(17, 0, 0)));
}

#[test]
fn adversarial_input_takes_bounded_time() {
    let start = Instant::now();
    let cases = [
        "1".repeat(512),
        "x".repeat(512),
        "1 - ".repeat(128),
        ">=1,".repeat(128),
        ">= 1 ".repeat(85),
        "-a".repeat(256),
        format!("1.1.1-{}", "a.".repeat(250)),
        "1 - 2 ".repeat(85),
        " ".repeat(512),
        "||".repeat(256),
        "=".repeat(512),
        format!("{}!", "1.".repeat(255)),
        format!("{}a", ">=1,".repeat(127)),
    ];
    for case in &cases {
        assert!(case.len() <= 512, "{}", case.len());
        let _ = Constraint::parse(case);
    }
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "took {:?}",
        start.elapsed()
    );
}

#[test]
fn error_message_follows_the_style_guide() {
    for e in [
        Constraint::parse("").unwrap_err(),
        Constraint::parse(&"1".repeat(513)).unwrap_err(),
        Constraint::parse(&vec!["1"; 33].join("||")).unwrap_err(),
    ] {
        let text = e.to_string();
        assert!(text.starts_with(|c: char| c.is_lowercase()), "{text}");
        assert!(!text.ends_with('.'), "{text}");
        let _: &dyn std::error::Error = &e;
    }
}
