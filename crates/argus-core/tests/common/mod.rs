//! What the integration tests share: the samples of CNPG's `computeMetrics`
//! and how to read them.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "each test binary uses some of these helpers, and a test reports a failure by panicking"
)]

use std::sync::Arc;
use std::time::Duration;

use argus_core::convert::histogram::HistogramValue;
use argus_core::definition::{CompileOptions, Compiled, compile, parse_file};
use argus_core::result::RunResult;
use argus_core::snapshot::{Applied, EntryKey, QueryDef, Snapshot};
use argus_core::value::Value;
use argus_core::version::PgVersion;
use rustix::time::{ClockId, clock_gettime};
use serde_json::Value as Json;

/// The processor time of this thread, which other processes do not add to.
pub fn thread_cpu() -> Duration {
    let t = clock_gettime(ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(t.tv_sec).unwrap(),
        u32::try_from(t.tv_nsec).unwrap(),
    )
}

/// An upper limit on how long something may take. It is enforced only when
/// `ARGUS_TEST_TIMING` is 1, as in the CI job "timing", and multiplied by the
/// time factor once, so `limit` itself is not [`scaled`]. Otherwise it is out
/// of reach, and the tests check behaviour only. It is for an assertion about
/// a time that was measured, never for a wait: see [`scaled`].
pub fn within(limit: Duration) -> Duration {
    if timing_enforced() {
        scaled(limit)
    } else {
        limit.saturating_add(NEVER)
    }
}

/// Whether the time limits of the tests are enforced.
pub fn timing_enforced() -> bool {
    std::env::var_os("ARGUS_TEST_TIMING").is_some_and(|v| v == "1")
}

/// Added to a limit that is not enforced: long enough never to be reached, and
/// short enough to be added to.
const NEVER: Duration = Duration::from_secs(24 * 3600);

/// A timeout or delay of a test, multiplied by the integer in
/// `ARGUS_TEST_TIME_FACTOR` (1 when it is unset or not a positive integer),
/// so that slow machines reach the state a test waits for. It is a limit of
/// its own in every mode, so that a wait ends.
pub fn scaled(limit: Duration) -> Duration {
    let factor = std::env::var("ARGUS_TEST_TIME_FACTOR")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|f| *f > 0)
        .unwrap_or(1);
    limit.saturating_mul(factor)
}

const SAMPLES: &str = include_str!("../fixtures/samples.json");

/// The samples: each has the query, the result that the database gave, and
/// the metrics that CNPG made of it.
pub fn samples() -> Json {
    serde_json::from_str(SAMPLES).unwrap()
}

pub fn options() -> CompileOptions {
    CompileOptions {
        prefix: "cnpg".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    }
}

/// The query of a sample, compiled, when CNPG ran it without error and
/// pg_argus reads and compiles it.
pub fn compiled(sample: &Json) -> Option<Compiled> {
    let yaml = sample["yaml"].as_str()?;
    if !sample["decode_errors"].is_null() || !sample["error"].is_null() {
        return None;
    }
    let file = parse_file(yaml.as_bytes()).ok()?;
    let (key, q) = file.queries.into_iter().next()?;
    compile(&key, &q, &options()).ok()
}

pub fn built(yaml: &str) -> Compiled {
    let file = parse_file(yaml.as_bytes()).unwrap();
    let (key, q) = file.queries.into_iter().next().unwrap();
    compile(&key, &q, &options()).unwrap()
}

/// A value of `samples.json`, owning its text.
pub enum Owned {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Unix(i64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Owned {
    pub fn as_value(&self) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Int(i) => Value::Int(*i),
            Self::Float(f) => Value::Float(*f),
            Self::Bool(b) => Value::Bool(*b),
            Self::Unix(s) => Value::UnixSeconds(*s),
            Self::Text(s) => Value::Text(s),
            Self::Bytes(b) => Value::Bytes(b),
        }
    }
}

pub fn base64(text: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let (mut acc, mut bits) = (0_u32, 0);
    for b in text.bytes().filter(|b| *b != b'=') {
        let d = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("not base64: {text}"),
        };
        acc = (acc << 6) | u32::from(d);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(u8::try_from((acc >> bits) & 0xff).unwrap());
        }
    }
    out
}

/// The bytes of a string of `samples.json`: text, or `{"base64": ...}`.
pub fn raw(v: &Json) -> Vec<u8> {
    match v.as_str() {
        Some(s) => s.as_bytes().to_vec(),
        None => base64(v["base64"].as_str().unwrap()),
    }
}

pub fn bits(hex: &Json) -> f64 {
    f64::from_bits(u64::from_str_radix(hex.as_str().unwrap(), 16).unwrap())
}

/// A Go `string` that is not UTF-8 reaches the converters as bytes: the host
/// checks the encoding before it makes a `Value::Text`.
pub fn owned(v: &Json) -> Owned {
    if v.is_null() {
        return Owned::Null;
    }
    let (tag, inner) = v.as_object().unwrap().iter().next().unwrap();
    match tag.as_str() {
        "int64" => Owned::Int(inner.as_i64().unwrap()),
        "float64" => Owned::Float(bits(inner)),
        "bool" => Owned::Bool(inner.as_bool().unwrap()),
        "time" => Owned::Unix(inner[0].as_i64().unwrap()),
        "string" => match String::from_utf8(raw(inner)) {
            Ok(s) => Owned::Text(s),
            Err(e) => Owned::Bytes(e.into_bytes()),
        },
        "bytes" => Owned::Bytes(raw(inner)),
        other => panic!("unknown Go type {other}"),
    }
}

/// The labels of a metric of CNPG, sorted by name.
pub fn cnpg_labels(metric: &Json) -> Vec<(String, String)> {
    let mut l: Vec<(String, String)> = metric["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                String::from_utf8(raw(&p[0])).unwrap(),
                String::from_utf8(raw(&p[1])).unwrap(),
            )
        })
        .collect();
    l.sort();
    l
}

/// Whether `runonserver` lets the query run on the server that the sample was
/// recorded on. A sample with no server runs. CNPG asks an excluded query
/// nothing, not even its predicate, so such a sample has no result set.
pub fn server_allows(c: &Compiled, sample: &Json) -> bool {
    let num = &sample["server_version_num"];
    if num.is_null() {
        return true;
    }
    let version = PgVersion::from_num(u32::try_from(num.as_u64().unwrap()).unwrap());
    let range = c.run_on_server.as_ref().unwrap();
    let allowed = range.check(&version);
    if !allowed {
        for key in ["columns", "rows", "metrics"] {
            assert!(sample[key].as_array().unwrap().is_empty(), "{sample}");
        }
        assert!(sample["predicate"].is_null(), "{sample}");
    }
    allowed
}

/// Whether CNPG runs the query: there is no predicate, or its first row has a
/// true value (`sql.NullBool`, which converts as `driver.Bool`). A predicate
/// that fails is an error of the run, and the sample is skipped before.
pub fn query_runs(predicate: &Json) -> bool {
    if predicate.is_null() {
        return true;
    }
    let rows = predicate["rows"].as_array().unwrap();
    if predicate["columns"].as_array().unwrap().len() != 1 {
        return false;
    }
    let Some(first) = rows.first() else {
        return false;
    };
    match owned(&first[0]) {
        Owned::Bool(b) => b,
        Owned::Int(i) => i == 1,
        Owned::Text(t) => argus_core::gotext::parse_bool(&t) == Some(true),
        Owned::Bytes(b) => {
            std::str::from_utf8(&b)
                .ok()
                .and_then(argus_core::gotext::parse_bool)
                == Some(true)
        }
        _ => false,
    }
}

/// A histogram in a form that compares and sorts: the bits of the bounds,
/// the buckets, the bits of the sum and the count.
pub type Shape = (Vec<u64>, Vec<u64>, u64, u64);

pub fn shape(h: &HistogramValue) -> Shape {
    (
        h.bounds.iter().map(|b| b.to_bits()).collect(),
        h.buckets.to_vec(),
        h.sum.to_bits(),
        h.count,
    )
}

/// A histogram of CNPG, as per-bucket counts.
pub struct Want {
    pub shape: Shape,
    pub has_nan_bound: bool,
    pub buckets: usize,
}

/// CNPG's cumulative counts as design section 6.3 converts them: no
/// `+Inf` entry, differences, an overflow bucket, the count raised to the
/// sum of the buckets.
pub fn from_cnpg(metric: &Json) -> Want {
    let sum_bits = bits(&metric["sum"]).to_bits();
    let count = metric["count"].as_u64().unwrap();
    let entries: Vec<(f64, u64)> = metric["buckets"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|p| (bits(&p[0]), p[1].as_u64().unwrap()))
        .collect();
    let has_nan_bound = entries.iter().any(|e| e.0.is_nan());
    let kept: Vec<(f64, u64)> = entries
        .iter()
        .copied()
        .filter(|e| !e.0.is_nan() && e.0 != f64::INFINITY)
        .collect();
    let mut buckets = Vec::new();
    let mut last = 0_u64;
    for (_, cumulative) in &kept {
        buckets.push(cumulative.saturating_sub(last));
        last = *cumulative;
    }
    buckets.push(count.saturating_sub(last));
    let total: u64 = buckets.iter().sum();
    Want {
        shape: (
            kept.iter().map(|e| e.0.to_bits()).collect(),
            buckets,
            sum_bits,
            count.max(total),
        ),
        has_nan_bound,
        buckets: entries.len(),
    }
}

/// Whether Go's `uint64()` of this cell is not the count that design 6.3
/// reads.
pub fn count_differs(cell: &Owned) -> bool {
    match cell {
        Owned::Int(i) | Owned::Unix(i) => *i < 0,
        Owned::Float(f) => !(f.trunc() >= 0.0 && *f < 18_446_744_073_709_551_616.0),
        _ => false,
    }
}

/// Runs of a snapshot whose planning is up to date.
pub trait Planned {
    /// Tells the entry to hold `def`, then gives it a result of `def`.
    fn hold_and_apply(
        &mut self,
        key: EntryKey,
        def: Arc<QueryDef>,
        observed_unix_nanos: u64,
        result: RunResult,
    ) -> Applied;
}

impl Planned for Snapshot {
    fn hold_and_apply(
        &mut self,
        key: EntryKey,
        def: Arc<QueryDef>,
        observed_unix_nanos: u64,
        result: RunResult,
    ) -> Applied {
        let fingerprint = def.fingerprint;
        self.hold(key.clone(), def);
        self.apply(&key, &fingerprint, observed_unix_nanos, result)
    }
}
