//! Tests of Go's number and text rules (design sections 6.1 and 6.3) against
//! `strconv`, `time.ParseDuration`, `fmt` and `database/sql/driver`.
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

use argus_core::gotext::{format_float, parse_bool, parse_duration_ms, parse_float, parse_uint};
use serde_json::Value;

const GOTEXT: &str = include_str!("fixtures/gotext.json");

fn rows_of(func: &str) -> Vec<Value> {
    let rows: Value = serde_json::from_str(GOTEXT).unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .filter(|r| r["func"] == func)
        .cloned()
        .collect()
}

fn bits(hex: &str) -> u64 {
    u64::from_str_radix(hex, 16).unwrap()
}

/// Compares floats by bits; any NaN equals any NaN.
fn same_float(got: f64, want: u64) -> bool {
    let want = f64::from_bits(want);
    if want.is_nan() {
        got.is_nan()
    } else {
        got.to_bits() == want.to_bits()
    }
}

/// The input text of a row, or `None` for text that is not valid UTF-8
/// (written as `{"base64": ...}`), which a `&str` cannot hold.
fn text(input: &Value) -> Option<&str> {
    input.as_str()
}

#[test]
fn parse_float_matches_go() {
    let rows = rows_of("parse_float");
    assert_eq!(rows.len(), 193);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_float(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            let want = bits(row["out"].as_str().unwrap());
            let got = got.unwrap_or_else(|| panic!("{s:?} must parse"));
            assert!(
                same_float(got, want),
                "{s:?}: got {:016x}, want {want:016x}",
                got.to_bits()
            );
        } else {
            refused += 1;
            assert!(got.is_none(), "{s:?} must be refused, got {got:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (105, 86, 2));
}

#[test]
fn parse_uint_matches_go() {
    let rows = rows_of("parse_uint");
    assert_eq!(rows.len(), 193);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_uint(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            assert_eq!(got, Some(row["out"].as_u64().unwrap()), "{s:?}");
        } else {
            refused += 1;
            assert_eq!(got, None, "{s:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (12, 179, 2));
}

#[test]
fn format_float_matches_go() {
    let rows = rows_of("format_float");
    assert_eq!(rows.len(), 672);
    for row in &rows {
        let v = f64::from_bits(bits(row["in"].as_str().unwrap()));
        assert!(row["ok"].as_bool().unwrap());
        assert_eq!(format_float(v), row["out"].as_str().unwrap());
    }
}

#[test]
fn format_float_named_cases() {
    assert_eq!(format_float(1_000_000.0), "1e+06");
    assert_eq!(format_float(100_000.0), "100000");
    assert_eq!(format_float(0.0001), "0.0001");
    assert_eq!(format_float(0.00001), "1e-05");
    assert_eq!(format_float(f64::NAN), "NaN");
    assert_eq!(format_float(f64::INFINITY), "+Inf");
    assert_eq!(format_float(f64::NEG_INFINITY), "-Inf");
    assert_eq!(format_float(-0.0), "-0");
    assert_eq!(format_float(5e-324), "5e-324");
    assert_eq!(format_float(f64::MAX), "1.7976931348623157e+308");
}

#[test]
fn parse_duration_matches_go() {
    let rows = rows_of("parse_duration");
    assert_eq!(rows.len(), 117);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_duration_ms(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            let want = bits(row["out"]["milliseconds"].as_str().unwrap());
            let got = got.unwrap_or_else(|| panic!("{s:?} must parse"));
            assert!(
                same_float(got, want),
                "{s:?}: got {:016x}, want {want:016x}",
                got.to_bits()
            );
        } else {
            refused += 1;
            assert_eq!(got, None, "{s:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (56, 59, 2));
}

#[test]
fn parse_bool_matches_driver_bool() {
    let rows = rows_of("driver_bool");
    assert_eq!(rows.len(), 54);
    let (mut tested, mut by_caller, mut skipped) = (0, 0, 0);
    for row in &rows {
        let input = &row["in"];
        let value = input["string"].as_str().or_else(|| input["bytes"].as_str());
        let Some(s) = value else {
            // Booleans, integers, floats and times belong to the caller;
            // invalid UTF-8 cannot be a `&str`.
            if input["string"].is_object() || input["bytes"].is_object() {
                skipped += 1;
                assert!(!row["ok"].as_bool().unwrap());
            } else {
                by_caller += 1;
            }
            continue;
        };
        tested += 1;
        let want = row["ok"]
            .as_bool()
            .unwrap()
            .then(|| row["out"].as_bool().unwrap());
        assert_eq!(parse_bool(s), want, "{s:?}");
    }
    assert_eq!((tested, by_caller, skipped), (39, 13, 2));
}

/// A decimal number with more than 800 digits before the point, which Go's
/// slow path reads wrong (it caps the decimal point at 800 digits): ours is
/// the correctly rounded value, as `float(s)` in Python and exact decimal
/// arithmetic give. Go (1.27.4) gives 0x61b7a3cdb9a775e7.
#[test]
fn parse_float_beyond_800_digits_is_correctly_rounded_unlike_go() {
    let s = format!("531768413308089196798{}e-637", "0".repeat(808));
    assert!(s.find('e').is_some_and(|e| e > 800));
    let got = parse_float(&s).unwrap();
    assert_eq!(got.to_bits(), 0x67bd_d673_360e_8a5f);
    // It is the nearest to the decimal value, the one std's own parser gives.
    assert_eq!(got, s.parse::<f64>().unwrap());
    assert!(f64::from_bits(0x61b7_a3cd_b9a7_75e7) < got / 5.0);
}
