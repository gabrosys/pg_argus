//! Array text from the server (design section 6.3): the array parser and the
//! histogram built from it.
//!
//! The input is cut at NUL bytes into the bounds, the counts and a third
//! text. Properties: `parse_array` holds at most `max` elements, and a
//! histogram that is accepted follows the OTLP rules: one more bucket than
//! bounds, bounds strictly increasing, never NaN or +Inf, at most
//! `MAX_BOUNDS` of them, and a count equal to the sum of the buckets.
#![no_main]

use argus_core::convert::array::parse_array;
use argus_core::convert::histogram::{HistogramValue, MAX_BOUNDS, histogram};
use argus_core::value::Value;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut parts = data.split(|b| *b == 0).map(String::from_utf8_lossy);
    let bounds = parts.next().unwrap_or_default();
    let counts = parts.next().unwrap_or_default();
    let third = parts.next().unwrap_or_default();

    for max in [0, 1, 4, 512] {
        if let Ok(v) = parse_array(&bounds, max) {
            assert!(v.len() <= max);
        }
    }

    // The sum and the count as text, and as numbers made from the bytes.
    let mut raw = [0u8; 8];
    for (d, s) in raw.iter_mut().zip(third.bytes()) {
        *d = s;
    }
    let cases = [
        (Value::Text(&third), Value::Text(&third)),
        (
            Value::Float(f64::from_le_bytes(raw)),
            Value::Int(i64::from_le_bytes(raw)),
        ),
        (Value::Null, Value::Null),
    ];
    for (sum, count) in cases {
        if let Ok(h) = histogram(Value::Text(&bounds), Value::Text(&counts), sum, count) {
            check(&h);
        }
    }
});

fn check(h: &HistogramValue) {
    assert!(h.bounds.len() <= MAX_BOUNDS);
    assert_eq!(h.buckets.len(), h.bounds.len() + 1);
    assert!(h.bounds.iter().all(|b| !b.is_nan() && *b != f64::INFINITY));
    assert!(h.bounds.windows(2).all(|w| w[0] < w[1]));
    let total: u128 = h.buckets.iter().map(|b| u128::from(*b)).sum();
    assert_eq!(total, u128::from(h.count));
}
