//! A metric file: parse it, then compile each query with a few settings
//! (design sections 5 and 6.5).
//!
//! Properties: parsing is deterministic, and compiling the same query twice
//! gives the same fingerprint, whatever the settings are.
#![no_main]

use argus_core::definition::{CompileOptions, Compiled, compile, parse_file};
use argus_core::pattern::Pattern;
use libfuzzer_sys::fuzz_target;

/// CI cuts inputs at 64 KiB with `-max_len`; a local run may go to 1 MiB.
const MAX_INPUT: usize = 1 << 20;

fn options() -> Vec<CompileOptions> {
    let mut out = vec![
        CompileOptions {
            prefix: "cnpg".to_owned(),
            exclude_metrics: Vec::new(),
            max_labels: 32,
        },
        CompileOptions {
            prefix: "x".to_owned(),
            exclude_metrics: Vec::new(),
            max_labels: 1,
        },
        CompileOptions {
            prefix: String::new(),
            exclude_metrics: Vec::new(),
            max_labels: 0,
        },
    ];
    if let Ok(p) = Pattern::new("*_total") {
        out.push(CompileOptions {
            prefix: "cnpg".to_owned(),
            exclude_metrics: vec![p],
            max_labels: 32,
        });
    }
    out
}

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_INPUT {
        return;
    }
    let Ok(file) = parse_file(data) else {
        return;
    };
    // Same input, same file. `Debug` stands in for `==`, which a `.nan` in a
    // mapping breaks.
    let again = parse_file(data).expect("a file that parsed parses again");
    assert_eq!(format!("{file:?}"), format!("{again:?}"));

    for o in options() {
        for (key, q) in &file.queries {
            let first = compile(key, q, &o);
            let second = compile(key, q, &o);
            match (first, second) {
                (Ok(a), Ok(b)) => same(&a, &b),
                (Err(a), Err(b)) => assert_eq!(a, b),
                _ => panic!("compiling twice gave different outcomes"),
            }
        }
    }
});

fn same(a: &Compiled, b: &Compiled) {
    assert_eq!(a.fingerprint, b.fingerprint);
    assert_eq!(a.namespace, b.namespace);
    assert_eq!(a.expected_columns, b.expected_columns);
    assert_eq!(a.labels, b.labels);
    assert_eq!(a.metrics, b.metrics);
}
