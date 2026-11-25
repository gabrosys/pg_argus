//! Halving a body that the endpoint refused (design section 9.3).
//!
//! On 400 or 413 the caller splits the request in two and sends each half,
//! and again for a half that is refused, until one point or record remains.
//! The functions here make one step. They decode the body, so one call takes
//! several times the size of the body in memory; it is the path of a refused
//! request, never of a normal export.

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Histogram, Metric, ResourceMetrics, ScopeMetrics, Sum, metric::Data,
};
use prost::Message;

/// What halving a body gave.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "the halves are what the caller sends"]
pub enum Halves {
    /// Two bodies: the first has the first half of the points or records,
    /// and the second the rest, which is the larger one for an odd number.
    /// Both hold at least one. Resource, scope and metric metadata are kept
    /// in each, and no point or record is lost or duplicated. A metric or
    /// scope that has no point or record is left out.
    Two(Vec<u8>, Vec<u8>),
    /// The body has no more than one point or record: it cannot be split,
    /// and the caller drops it, counted.
    Single,
    /// The body is no valid request. Nothing was split.
    Undecodable,
}

/// Halves an encoded `ExportMetricsServiceRequest` by data points.
pub fn halve_metrics(body: &[u8]) -> Halves {
    let Ok(request) = ExportMetricsServiceRequest::decode(body) else {
        return Halves::Undecodable;
    };
    let total: usize = request
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .map(points)
        .fold(0, usize::saturating_add);
    if total < 2 {
        return Halves::Single;
    }
    let mut quota = total / 2;
    let (mut first, mut second) = (Vec::new(), Vec::new());
    for resource in request.resource_metrics {
        let (mut a_scopes, mut b_scopes) = (Vec::new(), Vec::new());
        for scope in resource.scope_metrics {
            let (mut a_metrics, mut b_metrics) = (Vec::new(), Vec::new());
            for metric in scope.metrics {
                let (a, b) = split_metric(metric, &mut quota);
                a_metrics.extend(a);
                b_metrics.extend(b);
            }
            let parts = (scope.scope, scope.schema_url);
            a_scopes.extend(keep(a_metrics, |metrics| ScopeMetrics {
                scope: parts.0.clone(),
                metrics,
                schema_url: parts.1.clone(),
            }));
            b_scopes.extend(keep(b_metrics, |metrics| ScopeMetrics {
                scope: parts.0.clone(),
                metrics,
                schema_url: parts.1.clone(),
            }));
        }
        let parts = (resource.resource, resource.schema_url);
        first.extend(keep(a_scopes, |scope_metrics| ResourceMetrics {
            resource: parts.0.clone(),
            scope_metrics,
            schema_url: parts.1.clone(),
        }));
        second.extend(keep(b_scopes, |scope_metrics| ResourceMetrics {
            resource: parts.0.clone(),
            scope_metrics,
            schema_url: parts.1.clone(),
        }));
    }
    Halves::Two(
        ExportMetricsServiceRequest {
            resource_metrics: first,
        }
        .encode_to_vec(),
        ExportMetricsServiceRequest {
            resource_metrics: second,
        }
        .encode_to_vec(),
    )
}

/// Halves an encoded `ExportLogsServiceRequest` by log records.
pub fn halve_logs(body: &[u8]) -> Halves {
    let Ok(request) = ExportLogsServiceRequest::decode(body) else {
        return Halves::Undecodable;
    };
    let total: usize = request
        .resource_logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .map(|s| s.log_records.len())
        .fold(0, usize::saturating_add);
    if total < 2 {
        return Halves::Single;
    }
    let mut quota = total / 2;
    let (mut first, mut second) = (Vec::new(), Vec::new());
    for resource in request.resource_logs {
        let (mut a_scopes, mut b_scopes) = (Vec::new(), Vec::new());
        for scope in resource.scope_logs {
            let (a, b) = cut(scope.log_records, &mut quota);
            let parts = (scope.scope, scope.schema_url);
            a_scopes.extend(keep(a, |log_records| ScopeLogs {
                scope: parts.0.clone(),
                log_records,
                schema_url: parts.1.clone(),
            }));
            b_scopes.extend(keep(b, |log_records| ScopeLogs {
                scope: parts.0.clone(),
                log_records,
                schema_url: parts.1.clone(),
            }));
        }
        let parts = (resource.resource, resource.schema_url);
        first.extend(keep(a_scopes, |scope_logs| ResourceLogs {
            resource: parts.0.clone(),
            scope_logs,
            schema_url: parts.1.clone(),
        }));
        second.extend(keep(b_scopes, |scope_logs| ResourceLogs {
            resource: parts.0.clone(),
            scope_logs,
            schema_url: parts.1.clone(),
        }));
    }
    Halves::Two(
        ExportLogsServiceRequest {
            resource_logs: first,
        }
        .encode_to_vec(),
        ExportLogsServiceRequest {
            resource_logs: second,
        }
        .encode_to_vec(),
    )
}

/// `make(items)`, unless there are no items.
fn keep<T, U>(items: Vec<T>, make: impl FnOnce(Vec<T>) -> U) -> Option<U> {
    (!items.is_empty()).then(|| make(items))
}

/// The first `quota` items, and the rest. `quota` goes down by what was
/// taken.
fn cut<T>(mut items: Vec<T>, quota: &mut usize) -> (Vec<T>, Vec<T>) {
    let n = (*quota).min(items.len());
    let rest = items.split_off(n);
    *quota = quota.saturating_sub(n);
    (items, rest)
}

fn points(metric: &Metric) -> usize {
    match &metric.data {
        Some(Data::Gauge(d)) => d.data_points.len(),
        Some(Data::Sum(d)) => d.data_points.len(),
        Some(Data::Histogram(d)) => d.data_points.len(),
        Some(Data::ExponentialHistogram(d)) => d.data_points.len(),
        Some(Data::Summary(d)) => d.data_points.len(),
        None => 0,
    }
}

/// The metric cut in two at the quota: each part keeps the name,
/// description, unit and metadata, and what the instrument has besides its
/// points. A part without points is `None`.
fn split_metric(metric: Metric, quota: &mut usize) -> (Option<Metric>, Option<Metric>) {
    let Metric {
        name,
        description,
        unit,
        metadata,
        data,
    } = metric;
    let make = |data: Data| Metric {
        name: name.clone(),
        description: description.clone(),
        unit: unit.clone(),
        metadata: metadata.clone(),
        data: Some(data),
    };
    let parts = match data {
        None => return (None, None),
        Some(Data::Gauge(d)) => {
            let (a, b) = cut(d.data_points, quota);
            (
                keep(a, |data_points| Data::Gauge(Gauge { data_points })),
                keep(b, |data_points| Data::Gauge(Gauge { data_points })),
            )
        }
        Some(Data::Sum(d)) => {
            let (a, b) = cut(d.data_points, quota);
            let sum = |data_points| {
                Data::Sum(Sum {
                    data_points,
                    aggregation_temporality: d.aggregation_temporality,
                    is_monotonic: d.is_monotonic,
                })
            };
            (keep(a, sum), keep(b, sum))
        }
        Some(Data::Histogram(d)) => {
            let (a, b) = cut(d.data_points, quota);
            let histogram = |data_points| {
                Data::Histogram(Histogram {
                    data_points,
                    aggregation_temporality: d.aggregation_temporality,
                })
            };
            (keep(a, histogram), keep(b, histogram))
        }
        Some(Data::ExponentialHistogram(d)) => {
            let (a, b) = cut(d.data_points, quota);
            let histogram = |data_points| {
                Data::ExponentialHistogram(
                    opentelemetry_proto::tonic::metrics::v1::ExponentialHistogram {
                        data_points,
                        aggregation_temporality: d.aggregation_temporality,
                    },
                )
            };
            (keep(a, histogram), keep(b, histogram))
        }
        Some(Data::Summary(d)) => {
            let (a, b) = cut(d.data_points, quota);
            (
                keep(a, |data_points| {
                    Data::Summary(opentelemetry_proto::tonic::metrics::v1::Summary { data_points })
                }),
                keep(b, |data_points| {
                    Data::Summary(opentelemetry_proto::tonic::metrics::v1::Summary { data_points })
                }),
            )
        }
    };
    (parts.0.map(make), parts.1.map(make))
}
