//! The messages between the launcher and a collector (design section 3.3):
//! the jobs of a run, which the segment holds, and the results, which the
//! queue carries.
//!
//! A message starts with the format version and the length of its body, so a
//! message of another version or a truncated one is refused. The body is
//! protobuf: decoding allocates no more than the input holds and never
//! panics.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::convert::LabelSet;
use crate::convert::histogram::HistogramValue;
use crate::definition::{Compiled, CompiledColumn, Kind, MetricDef, Role, Usage};
use crate::result::{Dropped, RunResult, SampleValue, Series};

/// The format version of every message and of the segment.
pub const VERSION: u32 = 1;

/// The version and the length of the body, each a little-endian `u32`.
const FRAME: usize = 8;

/// What a collector needs to run: everything comes from the segment, so a
/// collector reads no configuration (design section 3.3).
#[derive(Debug, Clone, PartialEq)]
pub struct RunDef {
    /// The database to connect to.
    pub database: String,
    /// The role to connect as.
    pub role: String,
    /// `pg_argus.application_name`.
    pub application_name: String,
    /// The settings the run started with.
    pub limits: RunLimits,
    /// The jobs, in the order to run them.
    pub jobs: Vec<JobDef>,
}

/// The settings of section 4.3 that a run uses, as the launcher read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimits {
    /// `pg_argus.query_timeout`.
    pub query_timeout: Duration,
    /// `pg_argus.lock_timeout`.
    pub lock_timeout: Duration,
    /// `pg_argus.collector_run_budget`.
    pub run_budget: Duration,
    /// `pg_argus.max_rows_per_query`.
    pub max_rows: u64,
    /// `pg_argus.max_bytes_per_query`.
    pub max_bytes: u64,
    /// `pg_argus.max_series_per_query`.
    pub max_series: u64,
    /// `pg_argus.max_label_value_length`, in bytes.
    pub max_label_len: u64,
}

/// A job: one query in the run's database.
#[derive(Debug, Clone, PartialEq)]
pub struct JobDef {
    /// The query's key, which the collector reports as its activity.
    pub name: String,
    /// The SQL text.
    pub sql: String,
    /// `predicate_query`; empty for none.
    pub predicate: String,
    /// Whether the query reads the settings views (design section 6.8,
    /// step 2).
    pub reads_settings: bool,
    /// The compiled query. A decoded one has no `run_on_server`: planning
    /// used it already.
    pub query: Compiled,
}

/// How a job ended (design section 6.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Committed; a false predicate too.
    Ok,
    /// An SQL error, packed as PostgreSQL packs a SQLSTATE; 0, which is no
    /// error code, for a column mismatch.
    Error {
        /// The packed SQLSTATE.
        sqlstate: i32,
    },
    /// SQLSTATE 57014 or 55P03, packed.
    Timeout {
        /// The packed SQLSTATE.
        sqlstate: i32,
    },
    /// Past a limit: nothing is exported.
    Capped,
    /// SQLSTATE 42501.
    Denied,
    /// Not run.
    Skipped(SkipReason),
}

/// Why a collector did not run a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    /// `pg_argus.collector_run_budget` had passed.
    RunBudget,
    /// The session role is a superuser.
    Superuser,
}

/// The result of one job.
#[derive(Debug, Clone, PartialEq)]
pub struct JobResult {
    /// The index of the job in [`RunDef::jobs`].
    pub job: u32,
    /// How it ended.
    pub outcome: Outcome,
    /// The rows read.
    pub rows: u64,
    /// From its start to its commit or abort.
    pub duration: Duration,
    /// Text values whose invalid UTF-8 was replaced.
    pub text_replaced: u64,
    /// The series, empty unless the outcome is `ok`, and the drops.
    pub result: RunResult,
}

/// A message of the queue.
#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    /// The result of a job.
    Result(JobResult),
    /// The job is complete: a job without one ends as `error`.
    End {
        /// The index of the job.
        job: u32,
    },
}

/// Why a message cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    /// Shorter or longer than its frame says.
    Frame,
    /// Another format version.
    Version(u32),
    /// The body is no valid message.
    Body,
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frame => f.write_str("message is truncated"),
            Self::Version(v) => write!(f, "message has format version {v}, not {VERSION}"),
            Self::Body => f.write_str("message body is invalid"),
        }
    }
}

impl Error for WireError {}

/// Encodes the jobs of a run.
#[must_use]
pub fn encode_run(run: &RunDef) -> Vec<u8> {
    frame(&pb::Run::from(run))
}

/// Decodes the jobs of a run.
///
/// # Errors
///
/// Returns why the input is not a run of this version.
pub fn decode_run(input: &[u8]) -> Result<RunDef, WireError> {
    RunDef::try_from(unframe::<pb::Run>(input)?)
}

/// Encodes a message of the queue.
#[must_use]
pub fn encode_message(message: &Message) -> Vec<u8> {
    frame(&pb::Envelope::from(message))
}

/// Decodes a message of the queue.
///
/// # Errors
///
/// Returns why the input is not a message of this version.
pub fn decode_message(input: &[u8]) -> Result<Message, WireError> {
    Message::try_from(unframe::<pb::Envelope>(input)?)
}

fn frame(body: &impl prost::Message) -> Vec<u8> {
    let len = body.encoded_len();
    let mut out = Vec::with_capacity(len.saturating_add(FRAME));
    out.extend_from_slice(&VERSION.to_le_bytes());
    // A body of 4 GiB or more gets a length that decoding refuses.
    out.extend_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_le_bytes());
    body.encode_raw(&mut out);
    out
}

fn unframe<M: prost::Message + Default>(input: &[u8]) -> Result<M, WireError> {
    let (head, body) = input.split_at_checked(FRAME).ok_or(WireError::Frame)?;
    let (version, len) = head.split_at(4);
    let word = |b: &[u8]| {
        b.try_into()
            .map(u32::from_le_bytes)
            .map_err(|_| WireError::Frame)
    };
    let version = word(version)?;
    if version != VERSION {
        return Err(WireError::Version(version));
    }
    if usize::try_from(word(len)?).ok() != Some(body.len()) {
        return Err(WireError::Frame);
    }
    M::decode(body).map_err(|_| WireError::Body)
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

impl From<&RunDef> for pb::Run {
    fn from(r: &RunDef) -> Self {
        let l = &r.limits;
        Self {
            database: r.database.clone(),
            role: r.role.clone(),
            application_name: r.application_name.clone(),
            limits: Some(pb::Limits {
                query_timeout_us: micros(l.query_timeout),
                lock_timeout_us: micros(l.lock_timeout),
                run_budget_us: micros(l.run_budget),
                max_rows: l.max_rows,
                max_bytes: l.max_bytes,
                max_series: l.max_series,
                max_label_len: l.max_label_len,
            }),
            jobs: r.jobs.iter().map(pb::Job::from).collect(),
        }
    }
}

impl TryFrom<pb::Run> for RunDef {
    type Error = WireError;

    fn try_from(r: pb::Run) -> Result<Self, WireError> {
        let l = r.limits.ok_or(WireError::Body)?;
        Ok(Self {
            database: r.database,
            role: r.role,
            application_name: r.application_name,
            limits: RunLimits {
                query_timeout: Duration::from_micros(l.query_timeout_us),
                lock_timeout: Duration::from_micros(l.lock_timeout_us),
                run_budget: Duration::from_micros(l.run_budget_us),
                max_rows: l.max_rows,
                max_bytes: l.max_bytes,
                max_series: l.max_series,
                max_label_len: l.max_label_len,
            },
            jobs: r
                .jobs
                .into_iter()
                .map(JobDef::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl From<&JobDef> for pb::Job {
    fn from(j: &JobDef) -> Self {
        let c = &j.query;
        Self {
            name: j.name.clone(),
            sql: j.sql.clone(),
            predicate: j.predicate.clone(),
            reads_settings: j.reads_settings,
            namespace: c.namespace.clone(),
            columns: c.columns.iter().map(pb::Column::from).collect(),
            labels: c.labels.clone(),
            metrics: c
                .metrics
                .iter()
                .map(|m| pb::Metric {
                    name: m.name.clone(),
                    kind: kind_code(m.kind),
                    description: m.description.to_string(),
                })
                .collect(),
            fingerprint: c.fingerprint.to_vec(),
        }
    }
}

impl TryFrom<pb::Job> for JobDef {
    type Error = WireError;

    fn try_from(j: pb::Job) -> Result<Self, WireError> {
        let metrics: Vec<MetricDef> = j
            .metrics
            .into_iter()
            .map(|m| {
                Ok(MetricDef {
                    name: m.name,
                    kind: kind_of(m.kind)?,
                    description: Arc::from(m.description),
                })
            })
            .collect::<Result<_, WireError>>()?;
        let columns = j
            .columns
            .into_iter()
            .map(|c| column_of(c, metrics.len()))
            .collect::<Result<_, _>>()?;
        let fingerprint = j.fingerprint.try_into().map_err(|_| WireError::Body)?;
        Ok(Self {
            name: j.name,
            sql: j.sql,
            predicate: j.predicate,
            reads_settings: j.reads_settings,
            query: Compiled::from_parts(j.namespace, columns, j.labels, metrics, fingerprint),
        })
    }
}

const USAGES: [Usage; 7] = [
    Usage::Label,
    Usage::Counter,
    Usage::Gauge,
    Usage::Histogram,
    Usage::MappedMetric,
    Usage::Duration,
    Usage::Discard,
];

const KINDS: [Kind; 3] = [Kind::Counter, Kind::Gauge, Kind::Histogram];

fn code<T: PartialEq>(all: &[T], value: &T) -> u32 {
    (0_u32..)
        .zip(all)
        .find(|(_, v)| *v == value)
        .map_or(u32::MAX, |(i, _)| i)
}

fn nth<T: Copy>(all: &[T], code: u32) -> Result<T, WireError> {
    usize::try_from(code)
        .ok()
        .and_then(|i| all.get(i).copied())
        .ok_or(WireError::Body)
}

fn kind_code(k: Kind) -> u32 {
    code(&KINDS, &k)
}

fn kind_of(code: u32) -> Result<Kind, WireError> {
    nth(&KINDS, code)
}

impl From<&CompiledColumn> for pb::Column {
    fn from(c: &CompiledColumn) -> Self {
        let (role, metric) = match c.role {
            Role::Label => (0, 0),
            Role::Value(m) => (1, m),
            Role::HistogramBounds(m) => (2, m),
            Role::HistogramBuckets(m) => (3, m),
            Role::HistogramSum(m) => (4, m),
            Role::HistogramCount(m) => (5, m),
            Role::Discard => (6, 0),
        };
        Self {
            name: c.name.to_string(),
            usage: code(&USAGES, &c.usage),
            role,
            metric,
            mapping: c.mapping.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
        }
    }
}

fn column_of(c: pb::Column, metrics: usize) -> Result<CompiledColumn, WireError> {
    // RunBuilder indexes its metrics by these.
    if usize::try_from(c.metric).map_or(true, |m| m >= metrics) && !matches!(c.role, 0 | 6) {
        return Err(WireError::Body);
    }
    let m = c.metric;
    let role = match c.role {
        0 => Role::Label,
        1 => Role::Value(m),
        2 => Role::HistogramBounds(m),
        3 => Role::HistogramBuckets(m),
        4 => Role::HistogramSum(m),
        5 => Role::HistogramCount(m),
        6 => Role::Discard,
        _ => return Err(WireError::Body),
    };
    Ok(CompiledColumn {
        name: Arc::from(c.name),
        usage: nth(&USAGES, c.usage)?,
        role,
        mapping: c
            .mapping
            .into_iter()
            .map(|(k, v)| (Arc::from(k), v))
            .collect::<BTreeMap<_, _>>(),
    })
}

impl From<&Message> for pb::Envelope {
    fn from(m: &Message) -> Self {
        let body = match m {
            Message::End { job } => pb::Body::End(*job),
            Message::Result(r) => pb::Body::Result(pb::JobResult::from(r)),
        };
        Self { body: Some(body) }
    }
}

impl TryFrom<pb::Envelope> for Message {
    type Error = WireError;

    fn try_from(e: pb::Envelope) -> Result<Self, WireError> {
        match e.body.ok_or(WireError::Body)? {
            pb::Body::End(job) => Ok(Self::End { job }),
            pb::Body::Result(r) => Ok(Self::Result(JobResult::try_from(r)?)),
        }
    }
}

fn outcome_code(o: Outcome) -> (u32, i32) {
    match o {
        Outcome::Ok => (0, 0),
        Outcome::Error { sqlstate } => (1, sqlstate),
        Outcome::Timeout { sqlstate } => (2, sqlstate),
        Outcome::Capped => (3, 0),
        Outcome::Denied => (4, 0),
        Outcome::Skipped(SkipReason::RunBudget) => (5, 0),
        Outcome::Skipped(SkipReason::Superuser) => (6, 0),
    }
}

fn outcome_of(code: u32, sqlstate: i32) -> Result<Outcome, WireError> {
    Ok(match code {
        0 => Outcome::Ok,
        1 => Outcome::Error { sqlstate },
        2 => Outcome::Timeout { sqlstate },
        3 => Outcome::Capped,
        4 => Outcome::Denied,
        5 => Outcome::Skipped(SkipReason::RunBudget),
        6 => Outcome::Skipped(SkipReason::Superuser),
        _ => return Err(WireError::Body),
    })
}

impl From<&JobResult> for pb::JobResult {
    fn from(r: &JobResult) -> Self {
        let (outcome, sqlstate) = outcome_code(r.outcome);
        let d = &r.result.dropped;
        Self {
            job: r.job,
            outcome,
            sqlstate,
            rows: r.rows,
            duration_us: micros(r.duration),
            text_replaced: r.text_replaced,
            series: r.result.series.iter().map(pb::Series::from).collect(),
            dropped_label: d.label,
            dropped_label_too_long: d.label_too_long,
            dropped_conversion: d.conversion,
            dropped_duplicate: d.duplicate,
            capped_series: r.result.capped_series,
        }
    }
}

impl TryFrom<pb::JobResult> for JobResult {
    type Error = WireError;

    fn try_from(r: pb::JobResult) -> Result<Self, WireError> {
        Ok(Self {
            job: r.job,
            outcome: outcome_of(r.outcome, r.sqlstate)?,
            rows: r.rows,
            duration: Duration::from_micros(r.duration_us),
            text_replaced: r.text_replaced,
            result: RunResult {
                series: r
                    .series
                    .into_iter()
                    .map(Series::try_from)
                    .collect::<Result<_, _>>()?,
                dropped: Dropped {
                    label: r.dropped_label,
                    label_too_long: r.dropped_label_too_long,
                    conversion: r.dropped_conversion,
                    duplicate: r.dropped_duplicate,
                },
                capped_series: r.capped_series,
            },
        })
    }
}

impl From<&Series> for pb::Series {
    fn from(s: &Series) -> Self {
        let value = match &s.value {
            SampleValue::Number(n) => pb::Value::Number(*n),
            SampleValue::Histogram(h) => pb::Value::Histogram(pb::Histogram {
                bounds: h.bounds.to_vec(),
                buckets: h.buckets.to_vec(),
                sum: h.sum,
                count: h.count,
            }),
        };
        Self {
            metric: s.metric,
            labels: s.labels.iter().map(str::to_owned).collect(),
            value: Some(value),
        }
    }
}

impl TryFrom<pb::Series> for Series {
    type Error = WireError;

    fn try_from(s: pb::Series) -> Result<Self, WireError> {
        let value = match s.value.ok_or(WireError::Body)? {
            pb::Value::Number(n) => SampleValue::Number(n),
            pb::Value::Histogram(h) => {
                // The exporter pairs each bound with a bucket and adds the
                // overflow bucket.
                if h.buckets.len() != h.bounds.len().saturating_add(1) {
                    return Err(WireError::Body);
                }
                SampleValue::Histogram(Box::new(HistogramValue {
                    bounds: h.bounds.into_boxed_slice(),
                    buckets: h.buckets.into_boxed_slice(),
                    sum: h.sum,
                    count: h.count,
                }))
            }
        };
        Ok(Self {
            metric: s.metric,
            labels: Arc::new(LabelSet::new(s.labels)),
            value,
        })
    }
}

/// The protobuf form; it stays private so that only validated values leave
/// this module.
mod pb {
    use std::collections::BTreeMap;

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Run {
        #[prost(string, tag = "1")]
        pub(super) database: String,
        #[prost(string, tag = "2")]
        pub(super) role: String,
        #[prost(string, tag = "3")]
        pub(super) application_name: String,
        #[prost(message, optional, tag = "4")]
        pub(super) limits: Option<Limits>,
        #[prost(message, repeated, tag = "5")]
        pub(super) jobs: Vec<Job>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Limits {
        #[prost(uint64, tag = "1")]
        pub(super) query_timeout_us: u64,
        #[prost(uint64, tag = "2")]
        pub(super) lock_timeout_us: u64,
        #[prost(uint64, tag = "3")]
        pub(super) run_budget_us: u64,
        #[prost(uint64, tag = "4")]
        pub(super) max_rows: u64,
        #[prost(uint64, tag = "5")]
        pub(super) max_bytes: u64,
        #[prost(uint64, tag = "6")]
        pub(super) max_series: u64,
        #[prost(uint64, tag = "7")]
        pub(super) max_label_len: u64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Job {
        #[prost(string, tag = "1")]
        pub(super) name: String,
        #[prost(string, tag = "2")]
        pub(super) sql: String,
        #[prost(string, tag = "3")]
        pub(super) predicate: String,
        #[prost(bool, tag = "4")]
        pub(super) reads_settings: bool,
        #[prost(string, tag = "5")]
        pub(super) namespace: String,
        #[prost(message, repeated, tag = "6")]
        pub(super) columns: Vec<Column>,
        #[prost(string, repeated, tag = "7")]
        pub(super) labels: Vec<String>,
        #[prost(message, repeated, tag = "8")]
        pub(super) metrics: Vec<Metric>,
        #[prost(bytes = "vec", tag = "9")]
        pub(super) fingerprint: Vec<u8>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Column {
        #[prost(string, tag = "1")]
        pub(super) name: String,
        #[prost(uint32, tag = "2")]
        pub(super) usage: u32,
        #[prost(uint32, tag = "3")]
        pub(super) role: u32,
        #[prost(uint32, tag = "4")]
        pub(super) metric: u32,
        #[prost(btree_map = "string, double", tag = "5")]
        pub(super) mapping: BTreeMap<String, f64>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Metric {
        #[prost(string, tag = "1")]
        pub(super) name: String,
        #[prost(uint32, tag = "2")]
        pub(super) kind: u32,
        #[prost(string, tag = "3")]
        pub(super) description: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Envelope {
        #[prost(oneof = "Body", tags = "1, 2")]
        pub(super) body: Option<Body>,
    }

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(super) enum Body {
        #[prost(message, tag = "1")]
        Result(JobResult),
        #[prost(uint32, tag = "2")]
        End(u32),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct JobResult {
        #[prost(uint32, tag = "1")]
        pub(super) job: u32,
        #[prost(uint32, tag = "2")]
        pub(super) outcome: u32,
        #[prost(int32, tag = "3")]
        pub(super) sqlstate: i32,
        #[prost(uint64, tag = "4")]
        pub(super) rows: u64,
        #[prost(uint64, tag = "5")]
        pub(super) duration_us: u64,
        #[prost(uint64, tag = "6")]
        pub(super) text_replaced: u64,
        #[prost(message, repeated, tag = "7")]
        pub(super) series: Vec<Series>,
        #[prost(uint64, tag = "8")]
        pub(super) dropped_label: u64,
        #[prost(uint64, tag = "9")]
        pub(super) dropped_label_too_long: u64,
        #[prost(uint64, tag = "10")]
        pub(super) dropped_conversion: u64,
        #[prost(uint64, tag = "11")]
        pub(super) dropped_duplicate: u64,
        #[prost(uint64, optional, tag = "12")]
        pub(super) capped_series: Option<u64>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Series {
        #[prost(uint32, tag = "1")]
        pub(super) metric: u32,
        #[prost(string, repeated, tag = "2")]
        pub(super) labels: Vec<String>,
        #[prost(oneof = "Value", tags = "3, 4")]
        pub(super) value: Option<Value>,
    }

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(super) enum Value {
        #[prost(double, tag = "3")]
        Number(f64),
        #[prost(message, tag = "4")]
        Histogram(Histogram),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub(super) struct Histogram {
        #[prost(double, repeated, tag = "1")]
        pub(super) bounds: Vec<f64>,
        #[prost(uint64, repeated, tag = "2")]
        pub(super) buckets: Vec<u64>,
        #[prost(double, tag = "3")]
        pub(super) sum: f64,
        #[prost(uint64, tag = "4")]
        pub(super) count: u64,
    }
}
