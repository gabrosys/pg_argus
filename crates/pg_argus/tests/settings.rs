//! The settings of design section 4 (4.1, 4.2, 4.3 and 4.6).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    reason = "a test reports a failure by panicking"
)]

mod harness;

use harness::{Options, SIGHUP, Server, append, wait_log};

const COUNT: &str = "1|2147483647";
const BYTES: &str = "1024|1073741824";
const SECONDS: &str = "1|86400";
const MILLIS: &str = "1|3600000";

/// name, vartype, unit, boot_val, min_val|max_val, enumvals; the context is sighup for all.
const SETTINGS: &[(&str, &str, &str, &str, &str, &str)] = &[
    // 4.1
    ("enabled", "bool", "", "on", "|", ""),
    ("role", "string", "", "argus_monitor", "|", ""),
    ("default_database", "string", "", "postgres", "|", ""),
    ("max_collectors", "integer", "", "2", "1|64", ""),
    ("collector_run_budget", "integer", "ms", "4000", MILLIS, ""),
    ("application_name", "string", "", "pg_argus", "|", ""),
    ("plan_interval", "integer", "s", "30", SECONDS, ""),
    // 4.2
    ("metrics_files", "string", "", "", "|", ""),
    ("builtin_metrics", "bool", "", "on", "|", ""),
    ("metric_prefix", "string", "", "argus", "|", ""),
    ("default_interval", "integer", "s", "30", SECONDS, ""),
    ("query_intervals", "string", "", "", "|", ""),
    ("exclude_queries", "string", "", "", "|", ""),
    ("exclude_metrics", "string", "", "", "|", ""),
    ("exclude_databases", "string", "", "", "|", ""),
    ("export_interval", "integer", "s", "30", SECONDS, ""),
    // 4.3
    ("query_timeout", "integer", "ms", "10000", MILLIS, ""),
    ("lock_timeout", "integer", "ms", "1000", MILLIS, ""),
    ("max_rows_per_query", "integer", "", "10000", COUNT, ""),
    ("max_bytes_per_query", "integer", "B", "16777216", BYTES, ""),
    ("max_series_per_query", "integer", "", "10000", COUNT, ""),
    ("max_series_total", "integer", "", "50000", COUNT, ""),
    ("max_snapshot_bytes", "integer", "B", "33554432", BYTES, ""),
    ("max_databases", "integer", "", "50", COUNT, ""),
    ("max_label_value_length", "integer", "B", "1024", BYTES, ""),
    ("max_labels_per_series", "integer", "", "32", COUNT, ""),
    // 4.6
    ("otlp_endpoint", "string", "", "", "|", ""),
    ("otlp_metrics_endpoint", "string", "", "", "|", ""),
    ("otlp_logs_endpoint", "string", "", "", "|", ""),
    ("otlp_headers_file", "string", "", "", "|", ""),
    ("otlp_compression", "enum", "", "gzip", "|", "gzip,none"),
    ("otlp_timeout", "integer", "ms", "0", "0|3600000", ""),
    ("otlp_ca_file", "string", "", "", "|", ""),
    ("otlp_client_cert_file", "string", "", "", "|", ""),
    ("otlp_client_key_file", "string", "", "", "|", ""),
    ("otlp_tls_server_name", "string", "", "", "|", ""),
    ("otlp_tls_min_version", "enum", "", "1.2", "|", "1.2,1.3"),
    (
        "otlp_max_points_per_request",
        "integer",
        "",
        "2000",
        COUNT,
        "",
    ),
    (
        "otlp_max_request_bytes",
        "integer",
        "B",
        "16777216",
        BYTES,
        "",
    ),
    ("service_name", "string", "", "", "|", ""),
    ("resource_attributes", "string", "", "", "|", ""),
];

const FILES: &str = "/etc/argus/a.yaml, /etc/argus/*.metrics.yaml";

#[test]
fn every_setting_is_defined_before_the_prefix_is_reserved() {
    let server = Server::start(&Options::conf(&[&format!(
        "pg_argus.metrics_files = '{FILES}'"
    )]));
    let names: Vec<String> = SETTINGS
        .iter()
        .map(|s| format!("'pg_argus.{}'", s.0))
        .collect();
    let found = server
        .psql(&format!(
            "SELECT name, vartype, coalesce(unit, ''), coalesce(boot_val, ''),
                    coalesce(min_val, '') || '|' || coalesce(max_val, ''),
                    coalesce(array_to_string(enumvals, ','), ''), context
             FROM pg_settings WHERE name IN ({}) ORDER BY name",
            names.join(", ")
        ))
        .unwrap();
    let mut expected: Vec<String> = SETTINGS
        .iter()
        .map(|(name, kind, unit, boot, range, values)| {
            format!("pg_argus.{name}|{kind}|{unit}|{boot}|{range}|{values}|sighup")
        })
        .collect();
    expected.sort();
    assert_eq!(found.lines().collect::<Vec<_>>(), expected);
    assert_eq!(
        server.psql("SHOW pg_argus.metrics_files").as_deref(),
        Ok(FILES)
    );
    let log = server.log();
    assert!(
        !log.contains("invalid configuration parameter name"),
        "{log}"
    );
    server.assert_no_crash_restart();
}

#[test]
fn no_setting_is_userset() {
    let server = Server::start(&Options::default());
    let mut script = String::from("\\set ON_ERROR_STOP off\n");
    for (name, ..) in SETTINGS {
        script.push_str(&format!(
            "SET pg_argus.{name} TO DEFAULT;\n\\echo {name} :LAST_ERROR_SQLSTATE\n"
        ));
    }
    let found = server.psql(&script).unwrap();
    let expected: Vec<String> = SETTINGS.iter().map(|s| format!("{} 55P02", s.0)).collect();
    assert_eq!(found.lines().collect::<Vec<_>>(), expected);
    server.assert_no_crash_restart();
}

#[test]
fn a_malformed_list_is_refused_and_the_server_lives() {
    let mut server = Server::start(&Options::conf(&["pg_argus.exclude_metrics = 'a*'"]));
    let refused = server
        .psql("\\set VERBOSITY verbose\nALTER SYSTEM SET pg_argus.exclude_metrics = '[a';")
        .expect_err("a malformed pattern");
    assert!(
        refused.lines().any(|line| line.ends_with(
            "ERROR:  22023: invalid value for parameter \"pg_argus.exclude_metrics\": \"[a\""
        )),
        "{refused}"
    );
    append(
        &server.data().join("postgresql.conf"),
        "pg_argus.exclude_metrics = '[b'\n",
    );
    server.kill_postmaster(SIGHUP);
    wait_log(
        &server,
        "invalid value for parameter \"pg_argus.exclude_metrics\": \"[b\"",
    );
    // A new session reads the file after the postmaster's reload.
    assert_eq!(
        server.psql("SHOW pg_argus.exclude_metrics").as_deref(),
        Ok("a*")
    );
    assert!(server.postmaster_alive());
    server.assert_no_crash_restart();
}

/// An invalid element refuses its whole list (design section 9.6).
#[test]
fn an_invalid_resource_attribute_refuses_the_list() {
    let server = Server::start(&Options::conf(&[
        "pg_argus.resource_attributes = 'team=db'",
    ]));
    for value in ["a=1,b", "=1"] {
        let refused = server
            .psql(&format!(
                "\\set VERBOSITY verbose\nALTER SYSTEM SET pg_argus.resource_attributes = '{value}';"
            ))
            .expect_err(value);
        let want = format!(
            "ERROR:  22023: invalid value for parameter \"pg_argus.resource_attributes\": \"{value}\""
        );
        assert!(
            refused.lines().any(|line| line.ends_with(&want)),
            "{refused}"
        );
    }
    let auto = std::fs::read_to_string(server.data().join("postgresql.auto.conf")).unwrap();
    assert!(!auto.contains("pg_argus.resource_attributes"), "{auto}");
    assert_eq!(
        server.psql("SHOW pg_argus.resource_attributes").as_deref(),
        Ok("team=db")
    );
    assert!(server.postmaster_alive());
    server.assert_no_crash_restart();
}

#[test]
fn a_role_starting_with_pg_is_refused() {
    let server = Server::start(&Options::conf(&["pg_argus.role = 'collector'"]));
    let refused = server
        .psql("\\set VERBOSITY verbose\nALTER SYSTEM SET pg_argus.role = 'pg_monitor';")
        .expect_err("a reserved role name");
    assert!(
        refused.lines().any(|line| line.ends_with(
            "ERROR:  22023: invalid value for parameter \"pg_argus.role\": \"pg_monitor\""
        )),
        "{refused}"
    );
    let auto = std::fs::read_to_string(server.data().join("postgresql.auto.conf")).unwrap();
    assert!(!auto.contains("pg_argus.role"), "{auto}");
    assert_eq!(
        server.psql("SHOW pg_argus.role").as_deref(),
        Ok("collector")
    );
    assert!(server.postmaster_alive());
    server.assert_no_crash_restart();
}
