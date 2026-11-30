//! The state the receiver keeps: one entry per series, the times of the
//! exports seen, and the counts of what the checks found.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, HistogramDataPoint, Metric, NumberDataPoint, metric::Data,
    number_data_point::Value,
};

/// The identity of a series: metric name, resource attributes and point
/// attributes. Attributes are sorted by key; a value that is not a string
/// is kept in its `Debug` form.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Series {
    /// The metric name.
    pub name: String,
    /// The attributes of the resource.
    pub resource: Vec<(String, String)>,
    /// The attributes of the data point.
    pub attributes: Vec<(String, String)>,
}

impl Series {
    /// The value of the point attribute `key`.
    pub fn attribute(&self, key: &str) -> Option<&str> {
        find(&self.attributes, key)
    }

    /// The value of the resource attribute `key`.
    pub fn resource_attribute(&self, key: &str) -> Option<&str> {
        find(&self.resource, key)
    }
}

fn find<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

/// What the checks found so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Metric requests observed, including those that did not decode.
    pub requests: u64,
    /// Data points observed.
    pub points: u64,
    /// Distinct exports (data point times) observed.
    pub exports: u64,
    /// Distinct series observed.
    pub series: u64,
    /// Exports that a series missed between two that it appeared in.
    pub gaps: u64,
    /// Points of a cumulative monotonic sum or histogram whose value (count)
    /// is lower than the last one with the same start time.
    pub decreases: u64,
    /// Points of series that `Tracker::expect_gone` said should be gone.
    pub vanished: u64,
    /// OTLP schema violations, one per offending metric, point or attribute,
    /// plus one per request that does not decode.
    pub schema_errors: u64,
}

/// A predicate on series.
type Group = Box<dyn Fn(&Series) -> bool + Send>;

/// The state of one series.
#[derive(Debug, Clone, Copy)]
struct State {
    /// The export of the last point.
    export: u64,
    /// The time of the last point.
    time: u64,
    /// The start time of the last cumulative point.
    start: u64,
    /// The last value (histogram count) that is not NaN, of a cumulative
    /// monotonic sum or histogram.
    value: Option<f64>,
}

/// Per-series state and the checks of design section 13.3. It holds no
/// request: `observe` reads one and keeps only what each series needs.
///
/// An export is identified by the time of its points: every data point of an
/// export carries the export time (design section 9.5), so all requests of
/// one export share it. Exports are numbered from 1 in the order in which
/// their time first appears. A point older than the last point of its series
/// (a late retry) is counted in `points` and checked against the schema, and
/// does not change the series.
#[derive(Default)]
pub struct Tracker {
    series: HashMap<Series, State>,
    /// Export number of each export time.
    exports: HashMap<u64, u64>,
    /// The latest export time seen.
    latest: u64,
    /// The number of the last export before the latest restart.
    restarted_after: u64,
    /// The gaps of each series that has one.
    gapped: HashMap<Series, u64>,
    /// Export number and group: the run of that group ended in that export.
    ended: Vec<(u64, Group)>,
    /// Latest export time when the group was declared gone, and the group.
    gone: Vec<(u64, Group)>,
    stats: Stats,
}

impl std::fmt::Debug for Tracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tracker")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl Tracker {
    /// What the checks found so far.
    pub fn stats(&self) -> Stats {
        Stats {
            series: u64::try_from(self.series.len()).unwrap_or(u64::MAX),
            exports: u64::try_from(self.exports.len()).unwrap_or(u64::MAX),
            ..self.stats
        }
    }

    /// The number of the export whose points carry `time_unix_nano`.
    pub fn export_number(&self, time_unix_nano: u64) -> Option<u64> {
        self.exports.get(&time_unix_nano).copied()
    }

    /// The run of the series matching `group` ended in export `export`
    /// (design section 6.9: a failed run stops exporting its series), so
    /// their absence from that export is no gap.
    pub fn run_ended(&mut self, export: u64, group: impl Fn(&Series) -> bool + Send + 'static) {
        self.ended.push((export, Box::new(group)));
    }

    /// The series matching `group` should be gone: each of their points with
    /// a time after the latest export seen now counts in `vanished`.
    pub fn expect_gone(&mut self, group: impl Fn(&Series) -> bool + Send + 'static) {
        self.gone.push((self.latest, Box::new(group)));
    }

    /// The series matching `group` should be gone from the exports after
    /// `time_unix_nano`: each of their points with a later time counts in
    /// `vanished`. The time can lie ahead, for a series that a server drops
    /// only at a later round.
    pub fn expect_gone_after(
        &mut self,
        time_unix_nano: u64,
        group: impl Fn(&Series) -> bool + Send + 'static,
    ) {
        self.gone.push((time_unix_nano, Box::new(group)));
    }

    /// Each series with a gap and its gaps, by name and attributes.
    pub fn gapped(&self) -> Vec<(Series, u64)> {
        let mut gapped: Vec<(Series, u64)> = self
            .gapped
            .iter()
            .map(|(series, gaps)| (series.clone(), *gaps))
            .collect();
        gapped.sort_by(|a, b| {
            (&a.0.name, &a.0.resource, &a.0.attributes).cmp(&(
                &b.0.name,
                &b.0.resource,
                &b.0.attributes,
            ))
        });
        gapped
    }

    /// The server restarted: its series start again, so a series that it
    /// exports again only some exports later missed none of the exports
    /// since its last point before the restart. Every count stays.
    pub fn restart(&mut self) {
        self.restarted_after = u64::try_from(self.exports.len()).unwrap_or(u64::MAX);
    }

    /// Counts a request that did not decode.
    pub fn undecodable(&mut self) {
        self.stats.requests = self.stats.requests.saturating_add(1);
        self.stats.schema_errors = self.stats.schema_errors.saturating_add(1);
    }

    /// Checks `request` and updates the state of its series.
    pub fn observe(&mut self, request: &ExportMetricsServiceRequest) {
        self.stats.requests = self.stats.requests.saturating_add(1);
        for resource_metrics in &request.resource_metrics {
            let resource = resource_metrics
                .resource
                .as_ref()
                .map(|r| self.pairs(&r.attributes))
                .unwrap_or_default();
            for scope in &resource_metrics.scope_metrics {
                for metric in &scope.metrics {
                    self.metric(metric, &resource);
                }
            }
        }
    }

    fn error(&mut self) {
        self.stats.schema_errors = self.stats.schema_errors.saturating_add(1);
    }

    /// Sorted attributes; an empty key is a schema error.
    fn pairs(&mut self, attributes: &[KeyValue]) -> Vec<(String, String)> {
        let mut pairs: Vec<(String, String)> = attributes
            .iter()
            .map(|kv| (kv.key.clone(), render(kv.value.as_ref())))
            .collect();
        let empty = pairs.iter().filter(|(k, _)| k.is_empty()).count();
        for _ in 0..empty {
            self.error();
        }
        pairs.sort();
        pairs
    }

    fn metric(&mut self, metric: &Metric, resource: &[(String, String)]) {
        if metric.name.is_empty() {
            self.error();
        }
        match &metric.data {
            None => self.error(),
            Some(Data::Gauge(gauge)) => {
                for point in &gauge.data_points {
                    self.number(point);
                    self.point(
                        metric,
                        resource,
                        &point.attributes,
                        point.time_unix_nano,
                        None,
                    );
                }
            }
            Some(Data::Sum(sum)) => {
                let cumulative = self.temporality(sum.aggregation_temporality);
                for point in &sum.data_points {
                    let value = self.number(point);
                    let counter = (cumulative && sum.is_monotonic).then_some(Counter {
                        start: point.start_time_unix_nano,
                        value,
                    });
                    if cumulative {
                        self.start(point.start_time_unix_nano, point.time_unix_nano);
                    }
                    self.point(
                        metric,
                        resource,
                        &point.attributes,
                        point.time_unix_nano,
                        counter,
                    );
                }
            }
            Some(Data::Histogram(histogram)) => {
                let cumulative = self.temporality(histogram.aggregation_temporality);
                for point in &histogram.data_points {
                    self.histogram(point);
                    // A count above 2^53 loses precision: still enough to
                    // see a decrease.
                    let count = point.count as f64;
                    let counter = cumulative.then_some(Counter {
                        start: point.start_time_unix_nano,
                        value: count,
                    });
                    if cumulative {
                        self.start(point.start_time_unix_nano, point.time_unix_nano);
                    }
                    self.point(
                        metric,
                        resource,
                        &point.attributes,
                        point.time_unix_nano,
                        counter,
                    );
                }
            }
            Some(Data::ExponentialHistogram(histogram)) => {
                for point in &histogram.data_points {
                    self.point(
                        metric,
                        resource,
                        &point.attributes,
                        point.time_unix_nano,
                        None,
                    );
                }
            }
            Some(Data::Summary(summary)) => {
                for point in &summary.data_points {
                    self.point(
                        metric,
                        resource,
                        &point.attributes,
                        point.time_unix_nano,
                        None,
                    );
                }
            }
        }
    }

    /// Whether the temporality is cumulative; unspecified is a schema error.
    fn temporality(&mut self, temporality: i32) -> bool {
        if temporality == AggregationTemporality::Unspecified as i32 {
            self.error();
        }
        temporality == AggregationTemporality::Cumulative as i32
    }

    /// A cumulative point whose start time is after its time is a schema error.
    fn start(&mut self, start: u64, time: u64) {
        if start > time {
            self.error();
        }
    }

    /// The value of a number point; one without a value is a schema error.
    fn number(&mut self, point: &NumberDataPoint) -> f64 {
        match point.value {
            Some(Value::AsDouble(v)) => v,
            Some(Value::AsInt(v)) => v as f64,
            None => {
                self.error();
                f64::NAN
            }
        }
    }

    /// Buckets: one more than the bounds, bounds increasing, count equal to
    /// their sum.
    fn histogram(&mut self, point: &HistogramDataPoint) {
        if point.bucket_counts.is_empty() {
            return;
        }
        if point.bucket_counts.len() != point.explicit_bounds.len().saturating_add(1) {
            self.error();
        }
        if point.explicit_bounds.windows(2).any(|w| match w {
            [a, b] => a >= b || a.is_nan() || b.is_nan(),
            _ => false,
        }) {
            self.error();
        }
        let total = point
            .bucket_counts
            .iter()
            .try_fold(0_u64, |sum, &count| sum.checked_add(count));
        if total != Some(point.count) {
            self.error();
        }
    }

    fn point(
        &mut self,
        metric: &Metric,
        resource: &[(String, String)],
        attributes: &[KeyValue],
        time: u64,
        counter: Option<Counter>,
    ) {
        self.stats.points = self.stats.points.saturating_add(1);
        if time == 0 {
            self.error();
        }
        let series = Series {
            name: metric.name.clone(),
            resource: resource.to_vec(),
            attributes: self.pairs(attributes),
        };
        let export = self.export(time);
        let vanished = self
            .gone
            .iter()
            .filter(|(after, group)| time > *after && group(&series))
            .count();
        self.stats.vanished = self
            .stats
            .vanished
            .saturating_add(u64::try_from(vanished).unwrap_or(u64::MAX));
        let Some(state) = self.series.get(&series).copied() else {
            let value = counter.and_then(|c| (!c.value.is_nan()).then_some(c.value));
            let start = counter.map_or(0, |c| c.start);
            self.series.insert(
                series,
                State {
                    export,
                    time,
                    start,
                    value,
                },
            );
            return;
        };
        if time < state.time {
            return;
        }
        let missed = if state.export <= self.restarted_after && export > self.restarted_after {
            0
        } else {
            self.missed(&series, state.export, export)
        };
        self.stats.gaps = self.stats.gaps.saturating_add(missed);
        if missed > 0 {
            let gaps = self.gapped.entry(series.clone()).or_insert(0);
            *gaps = gaps.saturating_add(missed);
        }
        let mut next = State {
            export: export.max(state.export),
            time,
            ..state
        };
        if let Some(c) = counter {
            if c.start != state.start {
                next.start = c.start;
                next.value = None;
            } else if next.value.is_some_and(|last| c.value < last) {
                self.stats.decreases = self.stats.decreases.saturating_add(1);
            }
            if !c.value.is_nan() {
                next.value = Some(c.value);
            }
        }
        self.series.insert(series, next);
    }

    /// The number of the export of `time`, numbering a new one.
    fn export(&mut self, time: u64) -> u64 {
        self.latest = self.latest.max(time);
        let next = u64::try_from(self.exports.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        *self.exports.entry(time).or_insert(next)
    }

    /// The exports strictly between `last` and `now` that `series` missed,
    /// without those where its run ended.
    fn missed(&self, series: &Series, last: u64, now: u64) -> u64 {
        let excused: HashSet<u64> = self
            .ended
            .iter()
            .filter(|(export, group)| *export > last && *export < now && group(series))
            .map(|(export, _)| *export)
            .collect();
        let between = now.saturating_sub(last).saturating_sub(1);
        between.saturating_sub(u64::try_from(excused.len()).unwrap_or(u64::MAX))
    }
}

/// The cumulative part of a point: its start time and value (count).
#[derive(Debug, Clone, Copy)]
struct Counter {
    start: u64,
    value: f64,
}

/// A string value as is, any other value in its `Debug` form.
fn render(value: Option<&AnyValue>) -> String {
    match value.and_then(|v| v.value.as_ref()) {
        Some(any_value::Value::StringValue(s)) => s.clone(),
        other => {
            let mut out = String::new();
            let _ = write!(out, "{other:?}");
            out
        }
    }
}
