//! A `runonserver` range (design section 5): parse it and test it against
//! versions.
//!
//! Properties: parsing and checking are deterministic, and a range of more
//! than 512 bytes is refused.
#![no_main]

use argus_core::version::{Constraint, PgVersion};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Up to a NUL: the range. After it: the bytes of one more version.
    let (text, rest) = match data.iter().position(|b| *b == 0) {
        Some(i) => (&data[..i], &data[i + 1..]),
        None => (data, &[][..]),
    };
    let Ok(text) = std::str::from_utf8(text) else {
        return;
    };
    let c = Constraint::parse(text);
    if text.len() > 512 {
        assert!(c.is_err());
    }
    let Ok(c) = c else {
        return;
    };
    let mut versions = vec![
        PgVersion::from_num(0),
        PgVersion::from_num(110_000),
        PgVersion::from_num(170_012),
        PgVersion::from_num(180_007),
        PgVersion::from_num(u32::MAX),
    ];
    if let Some(w) = rest.get(..12) {
        let n = |i: usize| u64::from(u32::from_le_bytes([w[i], w[i + 1], w[i + 2], w[i + 3]]));
        versions.push(PgVersion {
            major: n(0),
            minor: n(4),
            patch: n(8),
        });
    }
    let again = Constraint::parse(text).expect("a range that parsed parses again");
    for v in &versions {
        assert_eq!(c.check(v), again.check(v));
    }
});
