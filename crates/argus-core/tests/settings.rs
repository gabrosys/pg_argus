//! Resolution of the export settings (design section 4.6).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "a test reports a failure by panicking"
)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use argus_core::http::endpoint::Endpoint;
use argus_core::settings::{Export, Gucs, HeaderSource, Source, resolve};

fn gucs() -> Gucs {
    Gucs {
        max_points: 2000,
        max_request_bytes: 16 << 20,
        export_interval: Duration::from_secs(30),
        ..Gucs::default()
    }
}

fn with(gucs: &Gucs, env: &[(&str, &str)]) -> Export {
    let env: HashMap<String, String> = env
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    resolve(gucs, &|name| env.get(name).cloned())
}

fn url(export: &Export) -> Option<String> {
    export
        .metrics
        .as_ref()
        .map(|t| t.endpoint.as_uri().to_string())
}

const ENV_BASE: (&str, &str) = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:4318");
const CNPG: [(&str, &str); 3] = [
    ("POD_NAME", "p-1"),
    ("NAMESPACE", "ns"),
    ("CLUSTER_NAME", "p"),
];

#[test]
fn endpoint_precedence() {
    // Default: off.
    assert_eq!(url(&with(&gucs(), &[])), None);

    // The environment: base, then the signal's full URL over it.
    let env = with(&gucs(), &[ENV_BASE]);
    assert_eq!(url(&env).as_deref(), Some("http://env:4318/v1/metrics"));
    assert_eq!(env.metrics.as_ref().unwrap().source, Source::Env);
    let signal = with(
        &gucs(),
        &[
            ENV_BASE,
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://m:1/x"),
        ],
    );
    assert_eq!(url(&signal).as_deref(), Some("http://m:1/x"));
    assert_eq!(
        signal
            .logs
            .as_ref()
            .map(|t| t.endpoint.as_uri().to_string()),
        Some("http://env:4318/v1/logs".to_owned())
    );

    // A setting over the environment, per signal.
    let mut g = gucs();
    g.endpoint = "http://guc:4318".to_owned();
    let both = with(
        &g,
        &[
            ENV_BASE,
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://m:1/x"),
        ],
    );
    assert_eq!(url(&both).as_deref(), Some("http://guc:4318/v1/metrics"));
    assert_eq!(both.metrics.as_ref().unwrap().source, Source::Guc);
    g.metrics_endpoint = "http://gm:2/y".to_owned();
    assert_eq!(
        url(&with(&g, &[ENV_BASE])).as_deref(),
        Some("http://gm:2/y")
    );
    assert_eq!(
        with(&g, &[ENV_BASE]).logs.unwrap().endpoint,
        Endpoint::full("http://guc:4318/v1/logs").unwrap()
    );

    // With the pod variables: the endpoint variables are ignored, a setting
    // still counts.
    let mut cnpg = CNPG.to_vec();
    cnpg.push(ENV_BASE);
    assert_eq!(url(&with(&gucs(), &cnpg)), None);
    assert!(with(&gucs(), &cnpg).logs.is_none());
    assert_eq!(url(&with(&g, &cnpg)).as_deref(), Some("http://gm:2/y"));
    assert_eq!(
        url(&with(
            &gucs(),
            &CNPG[..2]
                .iter()
                .copied()
                .chain([ENV_BASE])
                .collect::<Vec<_>>()
        ))
        .as_deref(),
        Some("http://env:4318/v1/metrics")
    );

    // OTEL_SDK_DISABLED without a setting: off; with one: on.
    let disabled = [ENV_BASE, ("OTEL_SDK_DISABLED", "true")];
    assert_eq!(url(&with(&gucs(), &disabled)), None);
    assert_eq!(url(&with(&g, &disabled)).as_deref(), Some("http://gm:2/y"));

    // Another protocol: the environment's endpoint is ignored, with a warning.
    let grpc = with(
        &gucs(),
        &[ENV_BASE, ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")],
    );
    assert_eq!(url(&grpc), None);
    assert!(
        grpc.warnings.iter().any(
            |w| w.contains("metrics endpoint of the environment is ignored") && w.contains("grpc")
        ),
        "{:?}",
        grpc.warnings
    );
    let explicit = with(
        &gucs(),
        &[ENV_BASE, ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")],
    );
    assert_eq!(
        url(&explicit).as_deref(),
        Some("http://env:4318/v1/metrics")
    );
    assert!(explicit.warnings.is_empty());

    // Headers and CA of the environment only with an endpoint of the environment.
    let secrets = [
        ENV_BASE,
        ("OTEL_EXPORTER_OTLP_HEADERS", "a=b"),
        ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/ca.pem"),
    ];
    let from_env = with(&gucs(), &secrets).metrics.unwrap();
    assert_eq!(from_env.headers, HeaderSource::Value("a=b".to_owned()));
    assert_eq!(from_env.tls.ca_file, Some(PathBuf::from("/ca.pem")));
    let from_guc = with(&g, &secrets).metrics.unwrap();
    assert_eq!(from_guc.headers, HeaderSource::None);
    assert_eq!(from_guc.tls.ca_file, None);
    let mut files = g.clone();
    files.headers_file = "/h".to_owned();
    files.ca_file = "/guc-ca.pem".to_owned();
    let from_files = with(&files, &secrets).metrics.unwrap();
    assert_eq!(from_files.headers, HeaderSource::File(PathBuf::from("/h")));
    assert_eq!(from_files.tls.ca_file, Some(PathBuf::from("/guc-ca.pem")));

    // otlp_timeout unset: the lower of 10 s and half the export interval.
    assert_eq!(with(&gucs(), &[]).otlp_timeout, Duration::from_secs(10));
    let mut short = gucs();
    short.export_interval = Duration::from_secs(2);
    assert_eq!(with(&short, &[]).otlp_timeout, Duration::from_secs(1));
    short.otlp_timeout = Duration::from_millis(1500);
    assert_eq!(with(&short, &[]).otlp_timeout, Duration::from_millis(1500));
}
