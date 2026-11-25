//! Metric requests (design sections 6.3, 6.4, 9.2, 9.3 and 9.5).
//!
//! # Memory
//!
//! A request is built in two passes over the series that it takes. The first
//! one only measures: it picks the points that fit and adds up the size of
//! each metric. The second allocates the body once, at its final size, and
//! writes every point into the place of its metric. Besides the body, a call
//! holds one record per metric of the request and one data point at a time.
//! Between its requests an export keeps its winners, see [`Cursor`].

use std::collections::HashMap;
use std::mem;

use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    HistogramDataPoint, NumberDataPoint, number_data_point,
};
use prost::Message;

use super::resource::Resource;
use super::winners::Winners;
use crate::definition::Kind;
use crate::snapshot::{Exported, Labels, Position, SampleRef, Snapshot};

/// The name of the instrumentation scope (design section 9.5).
const SCOPE_NAME: &str = "pg_argus";

/// Tags of the messages, as `field << 3 | 2` (length-delimited).
const REQUEST_RESOURCE_METRICS: u8 = 0x0a;
const RESOURCE_METRICS_RESOURCE: u8 = 0x0a;
const RESOURCE_METRICS_SCOPE: u8 = 0x12;
const SCOPE_METRICS_SCOPE: u8 = 0x0a;
const SCOPE_METRICS_METRIC: u8 = 0x12;
const METRIC_NAME: u8 = 0x0a;
const METRIC_DESCRIPTION: u8 = 0x12;
const GAUGE: u8 = 0x2a;
const SUM: u8 = 0x3a;
const HISTOGRAM: u8 = 0x4a;
/// `data_points`, the first field of `Gauge`, `Sum` and `Histogram`.
const DATA_POINTS: u8 = 0x0a;
/// `aggregation_temporality` = cumulative, and `is_monotonic` = true.
const CUMULATIVE: [u8; 2] = [0x10, 0x02];
const MONOTONIC: [u8; 2] = [0x18, 0x01];

/// How requests are made: the limits of section 9.2, of which 0 counts as 1,
/// and the scope of section 9.5.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Encoder {
    /// `pg_argus.otlp_max_points_per_request`.
    pub max_points: usize,
    /// `pg_argus.otlp_max_request_bytes`: the size of the encoded request,
    /// uncompressed, with its resource and scope.
    pub max_bytes: usize,
    /// The version of the instrumentation scope: that of the library that
    /// makes the requests, not of this crate.
    pub version: &'static str,
}

/// A request that [`Encoder::next_request`] built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRequest {
    /// The `ExportMetricsServiceRequest`, at most [`Encoder::max_bytes`]
    /// long. Empty when `points` is 0.
    pub body: Vec<u8>,
    /// The points in the body.
    pub points: usize,
    /// The points that this call left out for good: those whose request
    /// alone would be above [`Encoder::max_bytes`] (design section 9.2), and
    /// series whose kind does not fit their value, which the snapshot never
    /// gives. They are passed over, not part of a later request.
    ///
    /// A call that finds nothing but such points at the end of an export
    /// gives a request with `points` 0 and an empty body, which is not to be
    /// sent.
    pub dropped: usize,
}

/// Where an export of the snapshot is (design section 9.3).
///
/// An export visits every exported series of the snapshot once. It starts
/// after a position (the end of the previous export, when that was partial),
/// goes to the end of the order of the snapshot, then wraps to its beginning
/// and stops at the position it started after, which it includes.
///
/// The cursor holds no reference to the snapshot, and the snapshot may
/// change between two requests. What comes next is decided by the identity of
/// the last series that was taken, see [`Position`]. A series that is
/// exported from the beginning to the end of the export is sent once,
/// whatever happens to the others. One that is removed is not sent, and one
/// that is added is sent when the export has not passed its place. No place
/// of the order comes twice, so the export ends.
///
/// Of several entries that have a series of the same name and attributes, or
/// a name with several instrument kinds, the first wins (design section 6.3).
/// The winners are those of the snapshot at the first request of the export,
/// until the export ends, so no name and attributes come twice and no name
/// has two kinds. A winner that stops being exported before it is sent is not
/// replaced: its name and attributes are missing from this export, and the
/// next one has the new winner. A series that is added and wins only over
/// what is gone by then waits for the next export too.
///
/// For that, an export of more than one request keeps 12 bytes per series and
/// per metric name. For each series that was added and sent it keeps 20 to 39
/// bytes, and as much again for a metric name that was added with it (a table
/// entry of 16 bytes and one control byte, in a table that is at most 7/8 full
/// and doubles). There are at most [`Snapshot::query_series_limit`] of these
/// entries, names included, and those of one request. A series above that
/// waits for the next export.
#[derive(Debug, Clone)]
pub struct Cursor {
    place: Place,
    done: bool,
    /// Unset until the first request, and for an export of one request.
    winners: Option<Winners>,
}

/// The part of the order that an export has to visit.
#[derive(Debug, Clone)]
struct Place {
    start: Option<Position>,
    last: Option<Position>,
}

impl Cursor {
    /// An export that starts after `position`, or at the beginning of the
    /// snapshot for `None`.
    #[must_use]
    pub const fn start_after(position: Option<Position>) -> Self {
        Self {
            place: Place {
                start: position,
                last: None,
            },
            done: false,
            winners: None,
        }
    }

    /// Where the last request ended: the last series that it took or dropped.
    /// Before the first request it is the position the export started after.
    /// Store it to start the next export after it when this one was cut short.
    #[must_use]
    pub fn position(&self) -> Option<Position> {
        let Place { start, last } = &self.place;
        last.as_ref().or(start.as_ref()).cloned()
    }

    /// Whether every series was taken.
    #[must_use]
    pub const fn is_done(&self) -> bool {
        self.done
    }

    /// The points that the export still has to send, which are unsent when it
    /// stops here (design sections 9.3 and 10.1). Nothing is encoded, so
    /// points that [`EncodedRequest::dropped`] would count are among them.
    #[must_use]
    pub fn remaining_points(&self, snapshot: &Snapshot) -> usize {
        if self.done {
            return 0;
        }
        self.place
            .remaining(self.winners_against(snapshot), snapshot)
            .count()
    }

    /// Moves past `last` after a request, with what it `added`.
    fn took(
        &mut self,
        last: Option<Exported<'_>>,
        added: Vec<(u64, u32)>,
        exhausted: bool,
        snapshot: &Snapshot,
    ) {
        if let Some(last) = last {
            self.place.last = Some(last.position());
        }
        self.done = exhausted;
        if exhausted {
            self.winners = None;
        } else {
            self.winners
                .get_or_insert_with(|| Winners::new(snapshot))
                .add(added);
        }
    }

    /// The winners, when those of `snapshot` can be others.
    fn winners_against(&self, snapshot: &Snapshot) -> Option<&Winners> {
        self.winners.as_ref().filter(|w| !w.are_of(snapshot))
    }
}

impl Place {
    /// The series that the export still has to send, with those winners
    /// instead of the ones of the snapshot.
    fn remaining<'s: 'w, 'w>(
        &self,
        winners: Option<&'w Winners>,
        snapshot: &'s Snapshot,
    ) -> impl Iterator<Item = Exported<'s>> + use<'s, 'w> {
        self.every(snapshot).filter_map(move |(item, dropped)| {
            let send = winners.map_or(!dropped, |w| w.admit(&item, dropped));
            send.then_some(item)
        })
    }

    /// The series that the export still has to visit.
    fn every<'a>(
        &self,
        snapshot: &'a Snapshot,
    ) -> Box<dyn Iterator<Item = (Exported<'a>, bool)> + 'a> {
        match (&self.last, &self.start) {
            (None, None) => Box::new(snapshot.every(None)),
            (None, Some(start)) => Box::new(
                snapshot
                    .every(Some(start))
                    .chain(Self::before(snapshot, start.clone())),
            ),
            (Some(last), None) => Box::new(snapshot.every(Some(last))),
            (Some(last), Some(start)) if last > start => Box::new(
                snapshot
                    .every(Some(last))
                    .chain(Self::before(snapshot, start.clone())),
            ),
            (Some(last), Some(start)) => {
                let start = start.clone();
                Box::new(
                    snapshot
                        .every(Some(last))
                        .take_while(move |(e, _)| !e.is_after(&start)),
                )
            }
        }
    }

    /// The series up to `start`, from the beginning.
    fn before(snapshot: &Snapshot, start: Position) -> impl Iterator<Item = (Exported<'_>, bool)> {
        snapshot
            .every(None)
            .take_while(move |(e, _)| !e.is_after(&start))
    }
}

/// How a series is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Instrument {
    Sum,
    Gauge,
    Histogram,
}

impl Instrument {
    const fn of(item: &Exported<'_>) -> Option<Self> {
        match (item.metric.kind, item.value) {
            (Kind::Counter, SampleRef::Number(_)) => Some(Self::Sum),
            (Kind::Gauge, SampleRef::Number(_)) => Some(Self::Gauge),
            (Kind::Histogram, SampleRef::Histogram(_)) => Some(Self::Histogram),
            _ => None,
        }
    }

    /// The tag of the data field of `Metric`.
    const fn tag(self) -> u8 {
        match self {
            Self::Sum => SUM,
            Self::Gauge => GAUGE,
            Self::Histogram => HISTOGRAM,
        }
    }

    /// What follows the points in `Sum`, `Gauge` or `Histogram`.
    const fn trailer(self) -> &'static [&'static [u8]] {
        match self {
            Self::Sum => &[&CUMULATIVE, &MONOTONIC],
            Self::Histogram => &[&CUMULATIVE],
            Self::Gauge => &[],
        }
    }

    fn trailer_len(self) -> usize {
        self.trailer()
            .iter()
            .fold(0, |n, part| n.saturating_add(part.len()))
    }
}

/// A data point of either shape.
enum Point {
    Number(NumberDataPoint),
    Histogram(HistogramDataPoint),
}

impl Point {
    fn len(&self) -> usize {
        match self {
            Self::Number(p) => p.encoded_len(),
            Self::Histogram(p) => p.encoded_len(),
        }
    }

    fn encode(&self, out: &mut Out<'_>) {
        let result = match self {
            Self::Number(p) => p.encode(&mut out.rest),
            Self::Histogram(p) => p.encode(&mut out.rest),
        };
        out.failed |= result.is_err();
    }
}

fn attributes(labels: Labels<'_>) -> Vec<KeyValue> {
    labels
        .iter()
        .map(|(name, value)| KeyValue {
            key: name.to_owned(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_owned())),
            }),
            key_strindex: 0,
        })
        .collect()
}

/// A series, ready to be written.
struct Prepared<'a> {
    instrument: Instrument,
    name: &'a str,
    description: &'a str,
    point: Point,
    /// The size of the point with its tag and length.
    field: usize,
}

impl<'a> Prepared<'a> {
    /// `None` for a series whose kind does not fit its value.
    fn new(item: &Exported<'a>, export_unix_nanos: u64) -> Option<Self> {
        let instrument = Instrument::of(item)?;
        // A start after the export time is a clock that went back.
        let start = item
            .start_unix_nanos
            .map_or(0, |start| start.min(export_unix_nanos));
        let point = match item.value {
            SampleRef::Number(value) => Point::Number(NumberDataPoint {
                attributes: attributes(item.labels),
                start_time_unix_nano: if instrument == Instrument::Gauge {
                    0
                } else {
                    start
                },
                time_unix_nano: export_unix_nanos,
                value: Some(number_data_point::Value::AsDouble(value)),
                ..NumberDataPoint::default()
            }),
            SampleRef::Histogram(h) => Point::Histogram(HistogramDataPoint {
                attributes: attributes(item.labels),
                start_time_unix_nano: start,
                time_unix_nano: export_unix_nanos,
                count: h.count,
                sum: Some(h.sum),
                bucket_counts: h.buckets.to_vec(),
                explicit_bounds: h.bounds.to_vec(),
                ..HistogramDataPoint::default()
            }),
        };
        let field = field_len(point.len());
        Some(Self {
            instrument,
            name: item.metric.name.as_str(),
            description: &item.metric.description,
            point,
            field,
        })
    }

    /// The size of a metric of this series, without the tag and length of
    /// the metric itself.
    fn header_len(&self) -> usize {
        str_field_len(self.name).saturating_add(str_field_len(self.description))
    }
}

/// The metric of a request.
struct Group<'a> {
    name: &'a str,
    description: &'a str,
    instrument: Instrument,
    header: usize,
    /// The points, with tags and lengths.
    points: usize,
}

impl Group<'_> {
    /// The size of the metric with `points` bytes of points, with its tag and
    /// length.
    fn field(&self, points: usize) -> usize {
        metric_field(self.header, self.instrument, points)
    }
}

fn metric_field(header: usize, instrument: Instrument, points: usize) -> usize {
    let data = points.saturating_add(instrument.trailer_len());
    field_len(header.saturating_add(field_len(data)))
}

/// What does not depend on the points.
struct Fixed {
    resource: usize,
    scope: Vec<u8>,
}

impl Fixed {
    fn new(resource: &Resource, version: &str) -> Self {
        Self {
            resource: field_len(resource.encoded().len()),
            scope: InstrumentationScope {
                name: SCOPE_NAME.to_owned(),
                version: version.to_owned(),
                ..InstrumentationScope::default()
            }
            .encode_to_vec(),
        }
    }

    /// The size of a request whose metrics take `metrics` bytes.
    fn total(&self, metrics: usize) -> usize {
        let scope = field_len(self.scope.len()).saturating_add(metrics);
        field_len(self.resource.saturating_add(field_len(scope)))
    }
}

/// The points that a request takes, by metric.
struct Plan<'a> {
    groups: Vec<Group<'a>>,
    index: HashMap<(&'a str, Instrument), usize>,
    /// The size of all metrics, with their tags and lengths.
    metrics: usize,
    points: usize,
}

impl<'a> Plan<'a> {
    fn new() -> Self {
        Self {
            groups: Vec::new(),
            index: HashMap::new(),
            metrics: 0,
            points: 0,
        }
    }

    /// The size of the request with one more point of `p`.
    fn total_with(&self, fixed: &Fixed, p: &Prepared<'a>) -> usize {
        let metrics = match self
            .index
            .get(&(p.name, p.instrument))
            .and_then(|i| self.groups.get(*i))
        {
            Some(g) => self
                .metrics
                .saturating_sub(g.field(g.points))
                .saturating_add(g.field(g.points.saturating_add(p.field))),
            None => {
                self.metrics
                    .saturating_add(metric_field(p.header_len(), p.instrument, p.field))
            }
        };
        fixed.total(metrics)
    }

    fn add(&mut self, p: &Prepared<'a>) {
        let at = match self.index.get(&(p.name, p.instrument)) {
            Some(at) => *at,
            None => {
                let at = self.groups.len();
                self.index.insert((p.name, p.instrument), at);
                self.groups.push(Group {
                    name: p.name,
                    description: p.description,
                    instrument: p.instrument,
                    header: p.header_len(),
                    points: 0,
                });
                // The metric is in the request from its first point.
                let empty = metric_field(p.header_len(), p.instrument, 0);
                self.metrics = self.metrics.saturating_add(empty);
                at
            }
        };
        let Some(g) = self.groups.get_mut(at) else {
            return;
        };
        let before = g.field(g.points);
        g.points = g.points.saturating_add(p.field);
        self.metrics = self
            .metrics
            .saturating_sub(before)
            .saturating_add(g.field(g.points));
        self.points = self.points.saturating_add(1);
    }
}

impl Encoder {
    /// The next request of the export that `cursor` follows, at most
    /// `max_points` points and `max_bytes` bytes long; `None` when the export
    /// is complete. Every point carries `export_unix_nanos` as its time.
    ///
    /// Points go in the order of the snapshot. A metric (a name and an
    /// instrument) is one `Metric` of the request, in order of first
    /// appearance, with all its points of the request. A series that does not
    /// fit in the request ends it and is the first of the next. Of a series
    /// whose request alone would be too large, see
    /// [`EncodedRequest::dropped`].
    ///
    /// The snapshot is borrowed for the call only. The cursor moves past the
    /// series that were taken.
    pub fn next_request(
        &self,
        snapshot: &Snapshot,
        resource: &Resource,
        export_unix_nanos: u64,
        cursor: &mut Cursor,
    ) -> Option<EncodedRequest> {
        if cursor.done {
            return None;
        }
        let max_points = self.max_points.max(1);
        let max_bytes = self.max_bytes.max(1);
        let fixed = Fixed::new(resource, self.version);
        let place = cursor.place.clone();
        let winners = cursor.winners_against(snapshot);
        // First pass: which series, and how large.
        let mut plan = Plan::new();
        let (mut consumed, mut dropped) = (0_usize, 0_usize);
        let mut last = None;
        let mut exhausted = true;
        let mut added = Vec::new();
        for item in place.remaining(winners, snapshot) {
            if plan.points >= max_points {
                exhausted = false;
                break;
            }
            match Prepared::new(&item, export_unix_nanos) {
                None => dropped = dropped.saturating_add(1),
                Some(p) => {
                    let alone = fixed.total(metric_field(p.header_len(), p.instrument, p.field));
                    if alone > max_bytes {
                        dropped = dropped.saturating_add(1);
                    } else if plan.total_with(&fixed, &p) > max_bytes {
                        exhausted = false;
                        break;
                    } else {
                        plan.add(&p);
                    }
                }
            }
            added.extend(winners.into_iter().flat_map(|w| w.unknown(&item)));
            consumed = consumed.saturating_add(1);
            last = Some(item);
        }
        let body = (plan.points > 0).then(|| {
            write(
                place.remaining(winners, snapshot).take(consumed),
                &Layout {
                    fixed: &fixed,
                    resource,
                    plan: &plan,
                    max_bytes,
                    export_unix_nanos,
                },
            )
        });
        let request = match body {
            Some(Some(body)) => Some(EncodedRequest {
                body,
                points: plan.points,
                dropped,
            }),
            // The sizes of the first pass did not hold. Not reachable, as
            // both passes use the same sizes; nothing wrong is sent.
            Some(None) => Some(EncodedRequest {
                body: Vec::new(),
                points: 0,
                dropped: dropped.saturating_add(plan.points),
            }),
            None => (dropped > 0).then(|| EncodedRequest {
                body: Vec::new(),
                points: 0,
                dropped,
            }),
        };
        cursor.took(last, added, exhausted, snapshot);
        request
    }
}

/// What the second pass needs of the first.
struct Layout<'a, 'p> {
    fixed: &'a Fixed,
    resource: &'a Resource,
    plan: &'a Plan<'p>,
    max_bytes: usize,
    export_unix_nanos: u64,
}

/// The body of the request. `None` when it did not fit its size.
fn write<'a>(
    items: impl Iterator<Item = Exported<'a>>,
    layout: &Layout<'_, '_>,
) -> Option<Vec<u8>> {
    let Layout {
        fixed,
        resource,
        plan,
        max_bytes,
        export_unix_nanos,
    } = *layout;
    let total = fixed.total(plan.metrics);
    let mut body = vec![0_u8; total];
    let mut out = Out::new(&mut body);
    let scope = field_len(fixed.scope.len());
    // The envelope: request, resource metrics, resource, scope metrics, scope.
    let scope_metrics = scope.saturating_add(plan.metrics);
    let resource_metrics = fixed.resource.saturating_add(field_len(scope_metrics));
    out.tagged(REQUEST_RESOURCE_METRICS, resource_metrics);
    out.tagged(RESOURCE_METRICS_RESOURCE, resource.encoded().len());
    out.put(resource.encoded());
    out.tagged(RESOURCE_METRICS_SCOPE, scope_metrics);
    out.tagged(SCOPE_METRICS_SCOPE, fixed.scope.len());
    out.put(&fixed.scope);
    // The metrics, each with the place of its points.
    let mut regions: Vec<Out<'_>> = Vec::with_capacity(plan.groups.len());
    for g in &plan.groups {
        let data = g.points.saturating_add(g.instrument.trailer_len());
        let metric = g.header.saturating_add(field_len(data));
        out.tagged(SCOPE_METRICS_METRIC, metric);
        if !g.name.is_empty() {
            out.tagged(METRIC_NAME, g.name.len());
            out.put(g.name.as_bytes());
        }
        if !g.description.is_empty() {
            out.tagged(METRIC_DESCRIPTION, g.description.len());
            out.put(g.description.as_bytes());
        }
        out.tagged(g.instrument.tag(), data);
        regions.push(Out::new(out.take(g.points)));
        for part in g.instrument.trailer() {
            out.put(part);
        }
    }
    for item in items {
        let Some(p) = Prepared::new(&item, export_unix_nanos) else {
            continue;
        };
        if fixed.total(metric_field(p.header_len(), p.instrument, p.field)) > max_bytes {
            continue;
        }
        let at = *plan.index.get(&(p.name, p.instrument))?;
        let region = regions.get_mut(at)?;
        region.tagged(DATA_POINTS, p.point.len());
        p.point.encode(region);
    }
    let complete = regions.iter().all(|r| r.rest.is_empty() && !r.failed);
    let failed = out.failed || !out.rest.is_empty() || !complete;
    (!failed).then_some(body)
}

/// A writer into a buffer of the size that was computed.
struct Out<'a> {
    rest: &'a mut [u8],
    failed: bool,
}

impl<'a> Out<'a> {
    const fn new(buf: &'a mut [u8]) -> Self {
        Self {
            rest: buf,
            failed: false,
        }
    }

    fn put(&mut self, bytes: &[u8]) {
        let dst = self.take(bytes.len());
        if dst.len() == bytes.len() {
            dst.copy_from_slice(bytes);
        }
    }

    /// The next `n` bytes. When there are not as many, an empty slice and
    /// `failed`.
    fn take(&mut self, n: usize) -> &'a mut [u8] {
        let rest = mem::take(&mut self.rest);
        if n > rest.len() {
            self.failed = true;
            self.rest = rest;
            return &mut [];
        }
        let (head, tail) = rest.split_at_mut(n);
        self.rest = tail;
        head
    }

    /// A tag and the length of what follows.
    fn tagged(&mut self, tag: u8, len: usize) {
        self.put(&[tag]);
        let (bytes, n) = varint(len);
        self.put(bytes.get(..n).unwrap_or_default());
    }
}

/// A varint of up to 10 bytes, and its length.
fn varint(n: usize) -> ([u8; 10], usize) {
    let mut n = u64::try_from(n).unwrap_or(u64::MAX);
    let mut bytes = [0_u8; 10];
    let mut len = 0_usize;
    for slot in &mut bytes {
        let low = u8::try_from(n & 0x7f).unwrap_or(0);
        n >>= 7;
        len = len.saturating_add(1);
        if n == 0 {
            *slot = low;
            break;
        }
        *slot = low | 0x80;
    }
    (bytes, len)
}

/// The size of a field with `len` bytes of content, tag and length included.
/// The tags of this module take one byte.
fn field_len(len: usize) -> usize {
    1_usize.saturating_add(varint(len).1).saturating_add(len)
}

/// The size of a string field, 0 for an empty string.
fn str_field_len(s: &str) -> usize {
    if s.is_empty() { 0 } else { field_len(s.len()) }
}
