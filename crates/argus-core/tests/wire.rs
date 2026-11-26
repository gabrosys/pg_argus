//! Tests of the messages between the launcher and a collector (design
//! section 3.3).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::sync::Arc;
use std::time::Duration;

use argus_core::convert::LabelSet;
use argus_core::convert::histogram::HistogramValue;
use argus_core::definition::{CompileOptions, Compiled, compile, parse_file};
use argus_core::result::{Dropped, RunResult, SampleValue, Series};
use argus_core::wire::{
    self, JobDef, JobResult, Message, Outcome, RunDef, RunLimits, SkipReason, WireError,
};

const QUERIES: &str = r#"
plain:
  query: "SELECT 'a' AS l, 1 AS v"
  metrics:
    - l: {usage: LABEL}
    - v: {usage: GAUGE, description: "a value"}
mapped:
  query: "SELECT 'x' AS m, '1s' AS d, 2 AS c, 0 AS skip"
  predicate_query: "SELECT true"
  metrics:
    - m: {usage: MAPPEDMETRIC, metric_mapping: {x: 1.5, y: -2}}
    - d: {usage: DURATION}
    - c: {usage: COUNTER, name: renamed}
    - skip: {usage: DISCARD}
hist:
  query: "SELECT 'a' AS l, '{1,2}'::float8[] AS h, '{1,2}'::int8[] AS h_bucket, 3 AS h_sum, 2 AS h_count"
  metrics:
    - l: {usage: LABEL}
    - h: {usage: HISTOGRAM}
"#;

fn compiled() -> Vec<(String, Compiled)> {
    let o = CompileOptions {
        prefix: "argus".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    };
    let file = parse_file(QUERIES.as_bytes()).unwrap();
    file.queries
        .iter()
        .map(|(k, q)| (k.clone(), compile(k, q, &o).unwrap()))
        .collect()
}

fn text(rng: &mut fastrand::Rng) -> String {
    let len = rng.usize(0..12);
    (0..len)
        .map(|_| {
            rng.choice(['a', 'é', '\u{FFFD}', '0', ' ', '\u{1F600}'])
                .unwrap()
        })
        .collect()
}

fn run_def(rng: &mut fastrand::Rng, queries: &[(String, Compiled)]) -> RunDef {
    let jobs = (0..rng.usize(0..4))
        .map(|_| {
            let (key, c) = &queries[rng.usize(..queries.len())];
            JobDef {
                name: key.clone(),
                sql: text(rng),
                predicate: text(rng),
                reads_settings: rng.bool(),
                query: c.clone(),
            }
        })
        .collect();
    RunDef {
        database: text(rng),
        role: text(rng),
        application_name: text(rng),
        limits: RunLimits {
            query_timeout: Duration::from_micros(rng.u64(..)),
            lock_timeout: Duration::from_millis(rng.u64(0..10_000)),
            run_budget: Duration::from_secs(4),
            max_rows: rng.u64(..),
            max_bytes: rng.u64(..),
            max_series: rng.u64(..),
            max_label_len: rng.u64(..),
        },
        jobs,
    }
}

fn number(rng: &mut fastrand::Rng, nan: bool) -> f64 {
    match rng.u8(0..4) {
        0 if nan => f64::NAN,
        1 => f64::INFINITY,
        2 => -0.0,
        _ => rng.f64() * 1e6 - 5e5,
    }
}

fn message(rng: &mut fastrand::Rng, nan: bool) -> Message {
    if rng.u8(0..3) == 0 {
        return Message::End { job: rng.u32(..) };
    }
    let series = (0..rng.usize(0..5))
        .map(|_| {
            let value = if rng.bool() {
                SampleValue::Number(number(rng, nan))
            } else {
                let bounds: Vec<f64> = (0..rng.usize(0..4)).map(|_| number(rng, false)).collect();
                let buckets: Vec<u64> = (0..=bounds.len()).map(|_| rng.u64(..)).collect();
                SampleValue::Histogram(Box::new(HistogramValue {
                    bounds: bounds.into_boxed_slice(),
                    buckets: buckets.into_boxed_slice(),
                    sum: number(rng, nan),
                    count: rng.u64(..),
                }))
            };
            let labels: Vec<String> = (0..rng.usize(0..3)).map(|_| text(rng)).collect();
            Series {
                metric: rng.u32(0..8),
                labels: Arc::new(LabelSet::new(labels)),
                value,
            }
        })
        .collect();
    let outcome = match rng.u8(0..7) {
        0 => Outcome::Ok,
        1 => Outcome::Error {
            sqlstate: rng.i32(..),
        },
        2 => Outcome::Timeout {
            sqlstate: rng.i32(..),
        },
        3 => Outcome::Capped,
        4 => Outcome::Denied,
        5 => Outcome::Skipped(SkipReason::RunBudget),
        _ => Outcome::Skipped(SkipReason::Superuser),
    };
    Message::Result(JobResult {
        job: rng.u32(..),
        outcome,
        rows: rng.u64(..),
        duration: Duration::from_micros(rng.u64(..)),
        text_replaced: rng.u64(..),
        result: RunResult {
            series,
            dropped: Dropped {
                label: rng.u64(..),
                label_too_long: rng.u64(..),
                conversion: rng.u64(..),
                duplicate: rng.u64(..),
            },
            capped_series: rng.bool().then(|| rng.u64(..)),
        },
    })
}

/// Truncations, another version and changed bytes: an `Err` or a value,
/// never a panic.
fn assert_refused<T: std::fmt::Debug>(
    rng: &mut fastrand::Rng,
    bytes: &[u8],
    decode: fn(&[u8]) -> Result<T, WireError>,
) {
    let cut = rng.usize(..bytes.len());
    assert!(decode(&bytes[..cut]).is_err(), "cut at {cut} of {bytes:?}");
    let mut other = bytes.to_vec();
    let version = wire::VERSION + rng.u32(1..);
    other[..4].copy_from_slice(&version.to_le_bytes());
    assert_eq!(decode(&other).unwrap_err(), WireError::Version(version));
    let mut changed = bytes.to_vec();
    if changed.len() > 8 {
        let at = rng.usize(8..changed.len());
        changed[at] = rng.u8(..);
        let _ = decode(&changed);
    }
    let noise: Vec<u8> = (0..rng.usize(0..64)).map(|_| rng.u8(..)).collect();
    let _ = decode(&noise);
}

/// Design 3.3 (T3.1).
#[test]
fn jobs_and_results_round_trip() {
    let queries = compiled();
    let mut rng = fastrand::Rng::with_seed(0x3a3e_0001);
    for _ in 0..10_000 {
        let run = run_def(&mut rng, &queries);
        let bytes = wire::encode_run(&run);
        assert_eq!(wire::decode_run(&bytes).unwrap(), run);
        assert_refused(&mut rng, &bytes, wire::decode_run);

        let plain = message(&mut rng, false);
        let bytes = wire::encode_message(&plain);
        assert_eq!(wire::decode_message(&bytes).unwrap(), plain);
        assert_refused(&mut rng, &bytes, wire::decode_message);

        // NaN is unequal to itself: the bytes say what was decoded.
        let with_nan = message(&mut rng, true);
        let bytes = wire::encode_message(&with_nan);
        let decoded = wire::decode_message(&bytes).unwrap();
        assert_eq!(wire::encode_message(&decoded), bytes);
    }
}
