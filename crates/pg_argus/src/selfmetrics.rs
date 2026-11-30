//! The series of the self-metrics (design section 10.1) and of the launcher's
//! built-ins (section 6.10), from the launcher's counters and the shared ones.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering::Relaxed;

use argus_core::convert::histogram::HistogramValue;
use argus_core::export::ERROR_TYPES;
use argus_core::result::{Dropped, SampleValue};
use argus_core::selfmetrics::Point;
use argus_core::settings::Export;

use crate::shmem::{self, COUNTERS, Counters, DurationKey, Exporter};

/// What the launcher counts of one job.
#[derive(Debug, Default, Clone)]
pub(crate) struct JobStats {
    pub(crate) runs: BTreeMap<&'static str, u64>,
    pub(crate) skips: BTreeMap<&'static str, u64>,
    pub(crate) last_duration: Option<f64>,
    pub(crate) last_success: Option<f64>,
    pub(crate) capped: Option<u64>,
    pub(crate) dropped: Dropped,
}

/// The most series that [`self_points`] gives a job (design section 6.9):
/// runs by 5 outcomes, skips by 6 reasons, duration, success time, capped
/// series and drops by 4 reasons.
pub(crate) const SERIES_PER_JOB: u64 = 5 + 6 + 1 + 1 + 1 + 4;

/// The planning rounds, for the built-ins.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Rounds {
    pub(crate) total: u64,
    pub(crate) failed: u64,
    pub(crate) last_ok: bool,
    pub(crate) last_seconds: f64,
}

/// Where the exporters send, for the `otel.sdk.*` attributes.
#[derive(Debug, Default, Clone)]
pub(crate) struct Endpoints {
    pub(crate) cluster: String,
    metrics: Option<(String, String)>,
    logs: Option<(String, String)>,
}

impl Endpoints {
    pub(crate) fn of(export: &Export) -> Endpoints {
        let place = |t: &Option<argus_core::settings::Target>| {
            t.as_ref()
                .map(|t| (t.endpoint.host().to_owned(), t.endpoint.port().to_string()))
        };
        let r = &export.resource;
        let cluster = if r.cluster_name_env.is_empty() {
            r.cluster_name_setting.clone()
        } else {
            r.cluster_name_env.clone()
        };
        Endpoints {
            cluster,
            metrics: place(&export.metrics),
            logs: place(&export.logs),
        }
    }
}

/// Everything else that the self-metrics read.
#[derive(Debug, Default)]
pub(crate) struct Inputs<'a> {
    pub(crate) jobs: Option<&'a BTreeMap<(String, String), JobStats>>,
    pub(crate) intervals: Vec<(String, f64)>,
    pub(crate) series: usize,
    pub(crate) loads: Option<&'a BTreeMap<(String, &'static str), u64>>,
    pub(crate) duplicates: u64,
    pub(crate) generation: u64,
    pub(crate) hash: String,
    pub(crate) checks: Vec<(&'static str, bool)>,
    pub(crate) exports: [(&'static str, u64); 4],
    pub(crate) dropped_points: u64,
    pub(crate) last_export_success: Option<f64>,
    pub(crate) starts: [(&'static str, u64); 3],
    pub(crate) deadlines: [(&'static str, u64); 2],
    pub(crate) exits: [(&'static str, u64); 2],
    pub(crate) text_replaced: u64,
}

fn n(v: u64) -> f64 {
    // Counters stay far below 2^53.
    #[expect(clippy::cast_precision_loss, reason = "a sample is a float")]
    let f = v as f64;
    f
}

pub(crate) fn self_points(i: &Inputs<'_>, endpoints: &Endpoints) -> Vec<Point> {
    let mut p = Vec::new();
    for (check, failed) in &i.checks {
        p.push(Point::new(
            "argus_self_check",
            &[check],
            n(u64::from(*failed)),
        ));
    }
    for ((q, db), s) in i.jobs.into_iter().flatten() {
        for (outcome, count) in &s.runs {
            p.push(Point::new(
                "argus_self_query_runs_total",
                &[q, db, outcome],
                n(*count),
            ));
        }
        for (reason, count) in &s.skips {
            p.push(Point::new(
                "argus_self_query_skips_total",
                &[q, db, reason],
                n(*count),
            ));
        }
        if let Some(d) = s.last_duration {
            p.push(Point::new(
                "argus_self_query_last_duration_seconds",
                &[q, db],
                d,
            ));
        }
        if let Some(t) = s.last_success {
            p.push(Point::new(
                "argus_self_query_last_success_timestamp_seconds",
                &[q, db],
                t,
            ));
        }
        if let Some(c) = s.capped {
            p.push(Point::new("argus_self_query_capped_series", &[q, db], n(c)));
        }
        let d = &s.dropped;
        for (reason, count) in [
            ("conversion", d.conversion),
            ("label", d.label),
            ("label_too_long", d.label_too_long),
            ("duplicate", d.duplicate),
        ] {
            if count > 0 {
                p.push(Point::new(
                    "argus_self_query_dropped_series_total",
                    &[q, db, reason],
                    n(count),
                ));
            }
        }
    }
    for (q, interval) in &i.intervals {
        p.push(Point::new(
            "argus_self_query_interval_seconds",
            &[q],
            *interval,
        ));
    }
    let series = u64::try_from(i.series).unwrap_or(u64::MAX);
    p.push(Point::new("argus_self_series", &[], n(series)));
    for ((source, outcome), count) in i.loads.into_iter().flatten() {
        p.push(Point::new(
            "argus_self_config_loads_total",
            &[source, outcome],
            n(*count),
        ));
    }
    p.push(Point::new(
        "argus_self_config_duplicate_queries_total",
        &["pg_argus.metrics_files"],
        n(i.duplicates),
    ));
    p.push(Point::new(
        "argus_self_config_info",
        &[&i.generation.to_string(), &i.hash],
        1.0,
    ));
    for (outcome, count) in i.exports {
        p.push(Point::new("argus_self_exports_total", &[outcome], n(count)));
    }
    p.push(Point::new(
        "argus_self_export_dropped_points_total",
        &[],
        n(i.dropped_points),
    ));
    if let Some(t) = i.last_export_success {
        p.push(Point::new(
            "argus_self_last_export_success_timestamp_seconds",
            &[],
            t,
        ));
    }
    for (id, list) in [
        ("argus_self_collector_starts_total", &i.starts[..]),
        ("argus_self_collector_deadlines_total", &i.deadlines[..]),
        ("argus_self_collector_exits_total", &i.exits[..]),
    ] {
        for (label, count) in list {
            p.push(Point::new(id, &[label], n(*count)));
        }
    }
    p.push(Point::new(
        "argus_self_text_replaced_total",
        &["metrics"],
        n(i.text_replaced),
    ));
    otel_points(&mut p, endpoints);
    p
}

fn otel_points(p: &mut Vec<Point>, endpoints: &Endpoints) {
    let c = COUNTERS.get();
    for (exporter, place, kind, name, id, error_id) in [
        (
            Exporter::Metrics,
            &endpoints.metrics,
            "otlp_http_metric_exporter",
            "pg_argus_metrics_exporter",
            "otel.sdk.exporter.metric_data_point.exported",
            "otel.sdk.exporter.metric_data_point.exported:error",
        ),
        (
            Exporter::Logs,
            &endpoints.logs,
            "otlp_http_log_exporter",
            "pg_argus_logs_exporter",
            "otel.sdk.exporter.log.exported",
            "otel.sdk.exporter.log.exported:error",
        ),
    ] {
        let Some((address, port)) = place else {
            continue;
        };
        let base = [kind, name, address.as_str(), port.as_str()];
        let exported = Counters::get(&c.exported, exporter);
        p.push(Point::new(id, &base, n(exported)));
        let refused = Counters::get(&c.not_exported, exporter);
        p.push(Point::new(
            error_id,
            &["rejected", kind, name, address, port],
            n(refused),
        ));
        let [metrics, logs] = &c.durations;
        let series = match exporter {
            Exporter::Metrics => metrics,
            Exporter::Logs => logs,
        };
        for d in series {
            let Some(key) = DurationKey::decode(d.key.load(Relaxed)) else {
                continue;
            };
            if d.count.load(Relaxed) == 0 {
                continue;
            }
            let error = key
                .error
                .map(|e| ERROR_TYPES.get(usize::from(e)).copied().unwrap_or("_OTHER"));
            let status = (key.status != 0).then(|| key.status.to_string());
            let mut values: Vec<String> = error.iter().map(|e| (*e).to_owned()).collect();
            values.extend(base.iter().map(|v| (*v).to_owned()));
            values.extend(status.clone());
            let id = match (error, status) {
                (None, _) => "otel.sdk.exporter.operation.duration",
                (Some(_), Some(_)) => "otel.sdk.exporter.operation.duration:error",
                (Some(_), None) => "otel.sdk.exporter.operation.duration:error_no_status",
            };
            p.push(histogram(id, values, d));
        }
    }
}

fn histogram(id: &'static str, values: Vec<String>, d: &shmem::Durations) -> Point {
    let buckets: Box<[u64]> = d.buckets.iter().map(|b| b.load(Relaxed)).collect();
    let count = buckets.iter().fold(0_u64, |s, b| s.saturating_add(*b));
    Point {
        id,
        values,
        value: SampleValue::Histogram(Box::new(HistogramValue {
            bounds: Box::new(shmem::DURATION_BOUNDS),
            buckets,
            sum: n(d.sum_nanos.load(Relaxed)) / 1e9,
            count,
        })),
    }
}

/// The launcher's built-ins; none while the role is a superuser (6.9).
pub(crate) struct Builtins<'a> {
    pub(crate) rounds: Rounds,
    pub(crate) version: Option<(u64, u64)>,
    pub(crate) cluster: &'a str,
    pub(crate) last_error: bool,
}

pub(crate) fn builtin_points(b: &Builtins<'_>) -> Vec<Point> {
    let r = b.rounds;
    let mut p = vec![
        Point::new("collector_up", &[b.cluster], n(u64::from(r.last_ok))),
        Point::new("collector_collections_total", &[], n(r.total)),
        Point::new(
            "collector_collection_errors_total",
            &["Collect.up"],
            n(r.failed),
        ),
        Point::new(
            "collector_last_collection_error",
            &[],
            n(u64::from(!r.last_ok)),
        ),
        Point::new(
            "collector_collection_duration_seconds",
            &["Collect.up"],
            r.last_seconds,
        ),
        Point::new("last_error", &[], n(u64::from(b.last_error))),
    ];
    if let Some((major, patch)) = b.version {
        let (full, value) = argus_core::selfmetrics::version_value(major, patch);
        p.push(Point::new(
            "collector_postgres_version",
            &[&full, b.cluster],
            value,
        ));
    }
    p
}
