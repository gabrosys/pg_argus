//! The export settings of design section 4.6 and the resource of section 9.6,
//! resolved from the settings and the environment.

use std::path::PathBuf;
use std::time::Duration;

use crate::http::client::Compression;
use crate::http::endpoint::{Endpoint, Signal};
use crate::http::tls::{TlsSettings, TlsVersion};
use crate::otlp::{ResourceInput, parse_resource_attributes};

/// The settings of section 4.6 as the server has them. An empty string counts
/// as not set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Gucs {
    /// `pg_argus.otlp_endpoint`.
    pub endpoint: String,
    /// `pg_argus.otlp_metrics_endpoint`.
    pub metrics_endpoint: String,
    /// `pg_argus.otlp_logs_endpoint`.
    pub logs_endpoint: String,
    /// `pg_argus.otlp_headers_file`.
    pub headers_file: String,
    /// `pg_argus.otlp_compression`; `None` when it is not set, since its
    /// default is a valid value.
    pub compression: Option<Compression>,
    /// `pg_argus.otlp_timeout`; zero is not set.
    pub otlp_timeout: Duration,
    /// `pg_argus.otlp_ca_file`.
    pub ca_file: String,
    /// `pg_argus.otlp_client_cert_file`.
    pub client_cert_file: String,
    /// `pg_argus.otlp_client_key_file`.
    pub client_key_file: String,
    /// `pg_argus.otlp_tls_server_name`.
    pub tls_server_name: String,
    /// `pg_argus.otlp_tls_min_version`.
    pub tls_min_version: TlsVersion,
    /// `pg_argus.otlp_max_points_per_request`.
    pub max_points: usize,
    /// `pg_argus.otlp_max_request_bytes`.
    pub max_request_bytes: usize,
    /// `pg_argus.export_interval`.
    pub export_interval: Duration,
    /// `pg_argus.service_name`.
    pub service_name: String,
    /// `pg_argus.resource_attributes`.
    pub resource_attributes: String,
    /// The `cluster_name` setting.
    pub cluster_name: String,
    /// The host name of the server.
    pub host_name: String,
    /// The port of the server.
    pub port: u16,
}

/// Where a signal's endpoint came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A setting.
    Guc,
    /// The environment.
    Env,
}

/// The headers of a signal: read at every export (section 4.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderSource {
    /// No header.
    None,
    /// `pg_argus.otlp_headers_file`.
    File(PathBuf),
    /// `OTEL_EXPORTER_OTLP_HEADERS`.
    Value(String),
}

/// Where and how one signal is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The full URL.
    pub endpoint: Endpoint,
    /// Where it came from.
    pub source: Source,
    /// The headers.
    pub headers: HeaderSource,
    /// The TLS settings.
    pub tls: TlsSettings,
}

/// The resolved settings of an export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Export {
    /// `None`: metric export is off.
    pub metrics: Option<Target>,
    /// `None`: log export is off.
    pub logs: Option<Target>,
    /// The compression of the requests.
    pub compression: Compression,
    /// The limit of one attempt.
    pub otlp_timeout: Duration,
    /// Points per metric request.
    pub max_points: usize,
    /// Uncompressed bytes per request.
    pub max_request_bytes: usize,
    /// What the resource is made of.
    pub resource: ResourceInput,
    /// What to log as a warning: settings that were ignored.
    pub warnings: Vec<String>,
}

const MAX_DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolves the settings with `env`, which gives a variable of the server's
/// environment; an empty variable counts as not set.
pub fn resolve(gucs: &Gucs, env: &dyn Fn(&str) -> Option<String>) -> Export {
    let var = |name: &str| env(name).filter(|value| !value.is_empty());
    let mut warnings = Vec::new();
    // Where an operator runs the instance pod (these three variables are set),
    // the endpoint variables configure the operator's own export.
    let cnpg = ["POD_NAME", "NAMESPACE", "CLUSTER_NAME"]
        .iter()
        .all(|name| var(name).is_some());
    let disabled = var("OTEL_SDK_DISABLED").is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    let env_allowed = !cnpg && !disabled;
    let tls = |source: Source| {
        let path = |guc: &str, name: &str| {
            Some(guc.to_owned())
                .filter(|g| !g.is_empty())
                .or_else(|| (source == Source::Env).then(|| var(name)).flatten())
                .map(PathBuf::from)
        };
        TlsSettings {
            ca_file: path(&gucs.ca_file, "OTEL_EXPORTER_OTLP_CERTIFICATE"),
            client_cert: path(
                &gucs.client_cert_file,
                "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
            ),
            client_key: path(&gucs.client_key_file, "OTEL_EXPORTER_OTLP_CLIENT_KEY"),
            server_name: Some(gucs.tls_server_name.clone()).filter(|s| !s.is_empty()),
            min_version: gucs.tls_min_version,
        }
    };
    let mut target = |signal: Signal, guc_full: &str, upper: &str| -> Option<Target> {
        let env_full = format!("OTEL_EXPORTER_OTLP_{upper}_ENDPOINT");
        let (url, full, source) = if !guc_full.is_empty() {
            (guc_full.to_owned(), true, Source::Guc)
        } else if !gucs.endpoint.is_empty() {
            (gucs.endpoint.clone(), false, Source::Guc)
        } else if !env_allowed {
            return None;
        } else {
            let (url, full) = match var(&env_full) {
                Some(url) => (url, true),
                None => (var("OTEL_EXPORTER_OTLP_ENDPOINT")?, false),
            };
            let protocol = var(&format!("OTEL_EXPORTER_OTLP_{upper}_PROTOCOL"))
                .or_else(|| var("OTEL_EXPORTER_OTLP_PROTOCOL"));
            if let Some(protocol) = protocol.filter(|p| p.trim() != "http/protobuf") {
                warnings.push(format!(
                    "the {} endpoint of the environment is ignored: the protocol is \"{protocol}\", not \"http/protobuf\"",
                    upper.to_ascii_lowercase()
                ));
                return None;
            }
            (url, full, Source::Env)
        };
        let endpoint = if full {
            Endpoint::full(&url)
        } else {
            Endpoint::base(&url, signal)
        };
        let endpoint = match endpoint {
            Ok(endpoint) => endpoint,
            Err(e) => {
                warnings.push(format!(
                    "the {} endpoint is invalid: {e}",
                    upper.to_ascii_lowercase()
                ));
                return None;
            }
        };
        let headers = if !gucs.headers_file.is_empty() {
            HeaderSource::File(PathBuf::from(&gucs.headers_file))
        } else if source == Source::Env
            && let Some(value) = var("OTEL_EXPORTER_OTLP_HEADERS")
        {
            HeaderSource::Value(value)
        } else {
            HeaderSource::None
        };
        Some(Target {
            endpoint,
            source,
            headers,
            tls: tls(source),
        })
    };
    let metrics = target(Signal::Metrics, &gucs.metrics_endpoint, "METRICS");
    let logs = target(Signal::Logs, &gucs.logs_endpoint, "LOGS");

    let otlp_timeout = if gucs.otlp_timeout.is_zero() {
        let default =
            MAX_DEFAULT_TIMEOUT.min(gucs.export_interval.checked_div(2).unwrap_or_default());
        match var("OTEL_EXPORTER_OTLP_TIMEOUT").map(|v| v.trim().parse::<u64>()) {
            None => default,
            Some(Ok(ms)) if ms > 0 => Duration::from_millis(ms),
            Some(_) => {
                warnings.push("OTEL_EXPORTER_OTLP_TIMEOUT is not a number of milliseconds above 0: it is ignored".to_owned());
                default
            }
        }
    } else {
        gucs.otlp_timeout
    };
    let compression = gucs.compression.unwrap_or_else(|| {
        match var("OTEL_EXPORTER_OTLP_COMPRESSION").as_deref().map(str::trim) {
            None | Some("gzip") => Compression::Gzip,
            Some("none") => Compression::None,
            Some(other) => {
                warnings.push(format!(
                    "OTEL_EXPORTER_OTLP_COMPRESSION \"{other}\" is neither \"gzip\" nor \"none\": gzip is used"
                ));
                Compression::Gzip
            }
        }
    });

    let mut attributes = |list: &str, what: &str| match parse_resource_attributes(list) {
        Ok(pairs) => pairs,
        Err(e) => {
            warnings.push(format!("{what} is ignored: {e}"));
            Vec::new()
        }
    };
    let extra_guc = attributes(&gucs.resource_attributes, "pg_argus.resource_attributes");
    let extra_env = attributes(
        &var("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default(),
        "OTEL_RESOURCE_ATTRIBUTES",
    );
    let text = |name: &str| var(name).unwrap_or_default();
    let resource = ResourceInput {
        service_name: gucs.service_name.clone(),
        otel_service_name: text("OTEL_SERVICE_NAME"),
        cluster_name_env: text("CLUSTER_NAME"),
        cluster_name_setting: gucs.cluster_name.clone(),
        namespace: text("NAMESPACE"),
        pod_name: text("POD_NAME"),
        pod_uid: text("POD_UID"),
        node_name: text("NODE_NAME"),
        host_name: gucs.host_name.clone(),
        port: gucs.port,
        extra_guc,
        extra_env,
    };
    Export {
        metrics,
        logs,
        compression,
        otlp_timeout,
        max_points: gucs.max_points,
        max_request_bytes: gucs.max_request_bytes,
        resource,
        warnings,
    }
}
