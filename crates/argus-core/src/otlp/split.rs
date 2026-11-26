//! Halving a body that the endpoint refused (design section 9.3).
//!
//! On 400 or 413 the caller splits the request in two and sends each half,
//! and again for a half that is refused, until one point or record remains.
//! It does the same before the first post with a body above its byte limit
//! (section 9.2). A step decodes the body with `prost`, moves the first half
//! of the points or records into one request and the rest into another, and
//! encodes each. Unknown fields and the order of fields are not kept, which
//! changes nothing for the bodies of pg_argus' own encoders. On the heap a
//! step takes the decoded request and the two halves, each in one allocation
//! of its exact length. A step is not interrupted.

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    ExponentialHistogram, Gauge, Histogram, Metric, ResourceMetrics, ScopeMetrics, Sum, Summary,
    metric::Data,
};
use prost::Message;

/// What halving a body gave.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "the halves are what the caller sends"]
pub enum Halves {
    /// Two bodies: the first has the first half of the points or records,
    /// and the second the rest, which is the larger one for an odd number.
    /// Both hold at least one, in the order of the body. Each half keeps the
    /// resource, scope and metric metadata of its items; a resource, scope or
    /// metric without one of its items is left out.
    Two(Vec<u8>, Vec<u8>),
    /// The body has no more than one point or record: it cannot be split,
    /// and the caller drops it, counted.
    Single,
    /// The body does not decode. Nothing was split.
    Undecodable,
}

/// Halves an encoded `ExportMetricsServiceRequest` by data points.
pub fn halve_metrics(body: &[u8]) -> Halves {
    let Ok(request) = ExportMetricsServiceRequest::decode(body) else {
        return Halves::Undecodable;
    };
    let total = request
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
    let mut halves = [Vec::new(), Vec::new()];
    for resource in request.resource_metrics {
        let mut scopes = [Vec::new(), Vec::new()];
        for scope in resource.scope_metrics {
            let mut metrics = [Vec::new(), Vec::new()];
            for metric in scope.metrics {
                for (to, part) in metrics.iter_mut().zip(split_metric(metric, &mut quota)) {
                    to.extend(part);
                }
            }
            let make = |metrics| ScopeMetrics {
                scope: scope.scope.clone(),
                metrics,
                schema_url: scope.schema_url.clone(),
            };
            for (to, metrics) in scopes.iter_mut().zip(metrics) {
                to.extend(keep(metrics, make));
            }
        }
        let make = |scope_metrics| ResourceMetrics {
            resource: resource.resource.clone(),
            scope_metrics,
            schema_url: resource.schema_url.clone(),
        };
        for (to, scopes) in halves.iter_mut().zip(scopes) {
            to.extend(keep(scopes, make));
        }
    }
    let [first, second] = halves
        .map(|resource_metrics| ExportMetricsServiceRequest { resource_metrics }.encode_to_vec());
    Halves::Two(first, second)
}

/// Halves an encoded `ExportLogsServiceRequest` by log records.
pub fn halve_logs(body: &[u8]) -> Halves {
    let Ok(request) = ExportLogsServiceRequest::decode(body) else {
        return Halves::Undecodable;
    };
    let total = request
        .resource_logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .map(|s| s.log_records.len())
        .fold(0, usize::saturating_add);
    if total < 2 {
        return Halves::Single;
    }
    let mut quota = total / 2;
    let mut halves = [Vec::new(), Vec::new()];
    for resource in request.resource_logs {
        let mut scopes = [Vec::new(), Vec::new()];
        for scope in resource.scope_logs {
            let make = |log_records| ScopeLogs {
                scope: scope.scope.clone(),
                log_records,
                schema_url: scope.schema_url.clone(),
            };
            for (to, records) in scopes.iter_mut().zip(cut(scope.log_records, &mut quota)) {
                to.extend(keep(records, make));
            }
        }
        let make = |scope_logs| ResourceLogs {
            resource: resource.resource.clone(),
            scope_logs,
            schema_url: resource.schema_url.clone(),
        };
        for (to, scopes) in halves.iter_mut().zip(scopes) {
            to.extend(keep(scopes, make));
        }
    }
    let [first, second] =
        halves.map(|resource_logs| ExportLogsServiceRequest { resource_logs }.encode_to_vec());
    Halves::Two(first, second)
}

/// `make(items)`, unless there are no items.
fn keep<T, U>(items: Vec<T>, make: impl FnOnce(Vec<T>) -> U) -> Option<U> {
    (!items.is_empty()).then(|| make(items))
}

/// The first `quota` items, and the rest. `quota` goes down by what was
/// taken.
fn cut<T>(mut items: Vec<T>, quota: &mut usize) -> [Vec<T>; 2] {
    let n = (*quota).min(items.len());
    let rest = items.split_off(n);
    *quota = quota.saturating_sub(n);
    [items, rest]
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
fn split_metric(metric: Metric, quota: &mut usize) -> [Option<Metric>; 2] {
    let Metric {
        name,
        description,
        unit,
        metadata,
        data,
    } = metric;
    let parts = match data {
        None => [None, None],
        Some(Data::Gauge(d)) => cut(d.data_points, quota).map(|data_points| {
            keep(data_points, |data_points| {
                Data::Gauge(Gauge { data_points })
            })
        }),
        Some(Data::Sum(d)) => cut(d.data_points, quota).map(|data_points| {
            keep(data_points, |data_points| {
                Data::Sum(Sum {
                    data_points,
                    aggregation_temporality: d.aggregation_temporality,
                    is_monotonic: d.is_monotonic,
                })
            })
        }),
        Some(Data::Histogram(d)) => cut(d.data_points, quota).map(|data_points| {
            keep(data_points, |data_points| {
                Data::Histogram(Histogram {
                    data_points,
                    aggregation_temporality: d.aggregation_temporality,
                })
            })
        }),
        Some(Data::ExponentialHistogram(d)) => cut(d.data_points, quota).map(|data_points| {
            keep(data_points, |data_points| {
                Data::ExponentialHistogram(ExponentialHistogram {
                    data_points,
                    aggregation_temporality: d.aggregation_temporality,
                })
            })
        }),
        Some(Data::Summary(d)) => cut(d.data_points, quota).map(|data_points| {
            keep(data_points, |data_points| {
                Data::Summary(Summary { data_points })
            })
        }),
    };
    parts.map(|data| {
        data.map(|data| Metric {
            name: name.clone(),
            description: description.clone(),
            unit: unit.clone(),
            metadata: metadata.clone(),
            data: Some(data),
        })
    })
}
