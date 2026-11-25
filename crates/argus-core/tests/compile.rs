//! Tests of compiled queries and of the fingerprint (design sections 6.1 to
//! 6.3 and 6.5) against the samples of CNPG's `computeMetrics`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::BTreeSet;

use argus_core::definition::{
    CompileOptions, Compiled, Disabled, Kind, Query, Role, Usage, compile, parse_file,
};
use argus_core::pattern::Pattern;

const SAMPLES: &str = include_str!("fixtures/samples.json");

fn options() -> CompileOptions {
    CompileOptions {
        prefix: "argus".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    }
}

/// The only query of `yaml` and its key.
fn query(yaml: &str) -> (String, Query) {
    let file = parse_file(yaml.as_bytes()).unwrap();
    assert_eq!(file.queries.len(), 1, "one query in {yaml}");
    file.queries.into_iter().next().unwrap()
}

fn build(yaml: &str) -> Result<Compiled, Disabled> {
    let (key, q) = query(yaml);
    compile(&key, &q, &options())
}

fn built(yaml: &str) -> Compiled {
    build(yaml).unwrap()
}

fn names(c: &Compiled) -> Vec<&str> {
    c.metrics.iter().map(|m| m.name.as_str()).collect()
}

const REPLICATION_LAG: &str = r#"
pg_replication:
  query: "SELECT 1 AS lag, true AS in_recovery"
  metrics:
    - lag:
        usage: "GAUGE"
        description: "Replication lag behind primary in seconds"
    - in_recovery:
        usage: "GAUGE"
        description: "Whether the instance is in recovery"
"#;

#[test]
fn page_example() {
    let c = built(REPLICATION_LAG);
    assert_eq!(c.namespace, "argus_pg_replication");
    assert_eq!(
        names(&c),
        [
            "argus_pg_replication_lag",
            "argus_pg_replication_in_recovery"
        ]
    );
    assert_eq!(c.metrics[0].kind, Kind::Gauge);
    assert_eq!(
        &*c.metrics[0].description,
        "Replication lag behind primary in seconds"
    );
    assert_eq!(c.expected_columns, 2);
    assert!(c.labels.is_empty());
    assert!(c.run_on_server.is_none());
}

#[test]
fn prefix_is_the_first_component() {
    let (key, q) = query(REPLICATION_LAG);
    let o = CompileOptions {
        prefix: "cnpg".to_owned(),
        ..options()
    };
    let c = compile(&key, &q, &o).unwrap();
    assert_eq!(c.metrics[0].name, "cnpg_pg_replication_lag");
}

#[test]
fn name_overrides_at_both_levels() {
    let c = built(
        "q:\n  query: q\n  name: r\n  metrics:\n  - v: {usage: GAUGE, name: w}\n  - x: {usage: COUNTER}\n",
    );
    assert_eq!(c.namespace, "argus_r");
    assert_eq!(names(&c), ["argus_r_w", "argus_r_x"]);
    assert_eq!(c.metrics[1].kind, Kind::Counter);
}

#[test]
fn empty_name_keeps_the_key() {
    let c = built("q:\n  query: q\n  name: ''\n  metrics:\n  - v: {usage: GAUGE, name: ''}\n");
    assert_eq!(names(&c), ["argus_q_v"]);
}

#[test]
fn duration_adds_milliseconds() {
    let c = built("q:\n  query: q\n  metrics:\n  - d: {usage: DURATION, name: w}\n");
    assert_eq!(names(&c), ["argus_q_w_milliseconds"]);
    assert_eq!(c.metrics[0].kind, Kind::Gauge);
}

#[test]
fn kinds_by_usage() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n  - m: {usage: MAPPEDMETRIC, metric_mapping: {x: 1.5}}\n  - d: {usage: DURATION}\n  - z: {usage: DISCARD}\n  - h: {usage: HISTOGRAM}\n",
    );
    let kinds: Vec<Kind> = c.metrics.iter().map(|m| m.kind).collect();
    assert_eq!(
        kinds,
        [
            Kind::Counter,
            Kind::Gauge,
            Kind::Gauge,
            Kind::Gauge,
            Kind::Histogram
        ]
    );
    assert_eq!(c.labels, ["l"]);
    // l, c, g, m, d, z and the four names of h.
    assert_eq!(c.expected_columns, 10);
    let roles: Vec<&Role> = c.columns.iter().map(|c| &c.role).collect();
    assert_eq!(roles[0], &Role::Label);
    assert_eq!(roles[1], &Role::Value(0));
    assert_eq!(roles[5], &Role::Discard);
    assert_eq!(c.columns[3].mapping.get("x"), Some(&1.5));
    assert_eq!(c.columns[3].usage, Usage::MappedMetric);
}

#[test]
fn histogram_occupies_four_names() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM, name: w}\n");
    assert_eq!(names(&c), ["argus_q_w"]);
    assert_eq!(c.expected_columns, 4);
    let columns: Vec<&str> = c.columns.iter().map(|c| &*c.name).collect();
    assert_eq!(columns, ["h", "h_bucket", "h_sum", "h_count"]);
}

#[test]
fn repeated_column_counts_once_and_the_last_wins() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - w: {usage: GAUGE}\n  - v: {usage: COUNTER, name: x}\n",
    );
    assert_eq!(c.expected_columns, 2);
    assert_eq!(names(&c), ["argus_q_w", "argus_q_x"]);
    assert_eq!(c.metrics[1].kind, Kind::Counter);
}

#[test]
fn sum_declared_before_histogram_is_replaced_by_it() {
    let c =
        built("q:\n  query: q\n  metrics:\n  - h_sum: {usage: GAUGE}\n  - h: {usage: HISTOGRAM}\n");
    assert_eq!(c.expected_columns, 4);
    assert_eq!(names(&c), ["argus_q_h"]);
}

#[test]
fn sum_declared_after_histogram_replaces_its_part() {
    let c =
        built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n  - h_sum: {usage: GAUGE}\n");
    assert_eq!(c.expected_columns, 4);
    assert_eq!(names(&c), ["argus_q_h", "argus_q_h_sum"]);
}

#[test]
fn histogram_replaced_by_a_gauge_leaves_its_other_names() {
    let c = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n  - h: {usage: GAUGE}\n");
    assert_eq!(c.expected_columns, 4);
    assert_eq!(names(&c), ["argus_q_h"]);
    assert_eq!(c.metrics[0].kind, Kind::Gauge);
    let discarded = c.columns.iter().filter(|c| c.role == Role::Discard).count();
    assert_eq!(discarded, 3);
}

#[test]
fn pg_version_does_not_unmap_a_column() {
    let c = built("q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE, pg_version: '<10'}\n");
    assert_eq!(names(&c), ["argus_q_v"]);
    assert_eq!(c.expected_columns, 1);
}

#[test]
fn unknown_usage_is_not_counted_and_does_not_replace() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - x: {usage: gauge}\n  - v: {usage: nope}\n  - y: {}\n",
    );
    assert_eq!(c.expected_columns, 1);
    assert_eq!(names(&c), ["argus_q_v"]);
}

#[test]
fn excluded_metric_still_counts() {
    let (key, q) =
        query("q:\n  query: q\n  metrics:\n  - a: {usage: GAUGE}\n  - b: {usage: GAUGE}\n");
    let plain = compile(&key, &q, &options()).unwrap();
    let o = CompileOptions {
        exclude_metrics: vec![Pattern::new("argus_q_b").unwrap()],
        ..options()
    };
    let c = compile(&key, &q, &o).unwrap();
    assert_eq!(names(&c), ["argus_q_a"]);
    assert_eq!(c.expected_columns, 2);
    assert_eq!(c.columns[1].role, Role::Discard);
    assert_ne!(c.fingerprint, plain.fingerprint);
}

#[test]
fn excluded_histogram_discards_its_four_names() {
    let (key, q) =
        query("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n");
    let o = CompileOptions {
        exclude_metrics: vec![Pattern::new("*_h").unwrap()],
        ..options()
    };
    let c = compile(&key, &q, &o).unwrap();
    assert_eq!(names(&c), ["argus_q_g"]);
    assert_eq!(c.expected_columns, 5);
}

#[test]
fn all_value_columns_excluded() {
    let (key, q) = query("q:\n  query: q\n  metrics:\n  - a: {usage: GAUGE}\n");
    let o = CompileOptions {
        exclude_metrics: vec![Pattern::new("argus_*").unwrap()],
        ..options()
    };
    assert_eq!(compile(&key, &q, &o), Err(Disabled::NoValueColumns));
}

#[test]
fn reserved_namespace() {
    for yaml in [
        "self_x:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n",
        "self:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n",
    ] {
        assert_eq!(build(yaml), Err(Disabled::ReservedNamespace), "{yaml}");
    }
    // Another prefix is a namespace of its own.
    let (key, q) = query("self_x:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n");
    let o = CompileOptions {
        prefix: "cnpg".to_owned(),
        ..options()
    };
    assert!(compile(&key, &q, &o).is_ok());
}

#[test]
fn empty_query() {
    assert_eq!(
        build("q:\n  metrics:\n  - v: {usage: GAUGE}\n"),
        Err(Disabled::EmptyQuery)
    );
}

#[test]
fn no_value_column() {
    for yaml in [
        "q:\n  query: q\n",
        "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - z: {usage: DISCARD}\n",
        "q:\n  query: q\n  metrics:\n  - z: {usage: FOO}\n",
    ] {
        assert_eq!(build(yaml), Err(Disabled::NoValueColumns), "{yaml}");
    }
}

#[test]
fn label_count() {
    let mut yaml = String::from("q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n");
    for i in 0..32 {
        yaml.push_str(&format!("  - l{i}: {{usage: LABEL}}\n"));
    }
    let c = built(&yaml);
    assert_eq!(c.labels.len(), 32);
    assert_eq!(c.expected_columns, 33);
    yaml.push_str("  - l32: {usage: LABEL}\n");
    assert_eq!(build(&yaml), Err(Disabled::TooManyLabels));
}

#[test]
fn invalid_labels() {
    for yaml in [
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - a: {usage: LABEL}\n  - a: {usage: LABEL}\n",
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - __x: {usage: LABEL}\n",
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - '': {usage: LABEL}\n",
    ] {
        assert_eq!(build(yaml), Err(Disabled::InvalidLabels), "{yaml}");
    }
}

#[test]
fn other_label_names_are_allowed() {
    let c = built(
        "q:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n  - 'l-1': {usage: LABEL}\n  - _x: {usage: LABEL}\n  - 'é x': {usage: LABEL}\n",
    );
    assert_eq!(c.labels, ["l-1", "_x", "é x"]);
}

#[test]
fn a_label_name_may_also_be_a_value_name() {
    // CNPG lists every LABEL definition; the column then maps to the later one.
    let c = built("q:\n  query: q\n  metrics:\n  - a: {usage: LABEL}\n  - a: {usage: GAUGE}\n");
    assert_eq!(c.labels, ["a"]);
    assert_eq!(names(&c), ["argus_q_a"]);
}

#[test]
fn run_on_server() {
    let c = built("q:\n  query: q\n  runonserver: '>=17.0.0'\n  metrics:\n  - v: {usage: GAUGE}\n");
    let range = c.run_on_server.unwrap();
    assert!(range.check(&argus_core::version::PgVersion::from_num(180_007)));
    assert!(!range.check(&argus_core::version::PgVersion::from_num(160_001)));
    assert_eq!(
        build("q:\n  query: q\n  runonserver: 'foo'\n  metrics:\n  - v: {usage: GAUGE}\n"),
        Err(Disabled::InvalidRange)
    );
}

#[test]
fn reasons_are_checked_in_order() {
    // Every reason at once, then one fewer each time.
    let mut q = Query {
        run_on_server: "foo".into(),
        ..Query::default()
    };
    let o = options();
    assert_eq!(compile("self_x", &q, &o), Err(Disabled::EmptyQuery));
    q.sql = "q".into();
    assert_eq!(compile("self_x", &q, &o), Err(Disabled::InvalidRange));
    q.run_on_server = "".into();
    let label = |name: &str| argus_core::definition::Column {
        name: name.into(),
        usage: Some(Usage::Label),
        ..Default::default()
    };
    q.columns = (0..33).map(|i| label(&format!("__{i}"))).collect();
    assert_eq!(compile("self_x", &q, &o), Err(Disabled::TooManyLabels));
    q.columns.truncate(2);
    assert_eq!(compile("self_x", &q, &o), Err(Disabled::InvalidLabels));
    q.columns = vec![label("a")];
    assert_eq!(compile("self_x", &q, &o), Err(Disabled::ReservedNamespace));
    assert_eq!(compile("x", &q, &o), Err(Disabled::NoValueColumns));
}

#[test]
fn disabled_has_a_message() {
    assert_eq!(Disabled::EmptyQuery.to_string(), "query text is empty");
}

// CNPG's samples.

fn sorted_labels(value: &serde_json::Value) -> Vec<String> {
    let mut v: Vec<String> = value
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p[0].as_str().map_or_else(|| "?".to_owned(), str::to_owned))
        .collect();
    v.sort();
    v
}

#[test]
fn matches_the_samples_of_cnpg() {
    let samples: serde_json::Value = serde_json::from_str(SAMPLES).unwrap();
    let mut compared = 0;
    let mut problems = Vec::new();
    for sample in samples.as_array().unwrap() {
        let name = sample["name"].as_str().unwrap();
        let (Some(yaml), true) = (sample["yaml"].as_str(), sample["decode_errors"].is_null())
        else {
            continue;
        };
        let metrics = sample["metrics"].as_array().unwrap();
        let Ok(file) = parse_file(yaml.as_bytes()) else {
            continue;
        };
        let Some((key, q)) = file.queries.into_iter().next() else {
            continue;
        };
        let o = CompileOptions {
            prefix: "cnpg".to_owned(),
            ..options()
        };
        let c = match compile(&key, &q, &o) {
            Ok(c) => c,
            Err(e) => {
                if !metrics.is_empty() {
                    problems.push(format!("{name}: disabled with {e:?}, CNPG has metrics"));
                }
                continue;
            }
        };
        let columns = sample["columns"].as_array().unwrap().len();
        if sample["error"].is_null() && !metrics.is_empty() && c.expected_columns != columns {
            problems.push(format!(
                "{name}: expects {} columns, CNPG ran with {columns}",
                c.expected_columns
            ));
        }
        let mut seen = BTreeSet::new();
        for m in metrics {
            let metric = m["name"].as_str().unwrap();
            let Some(def) = c.metrics.iter().find(|d| d.name == metric) else {
                problems.push(format!("{name}: no metric {metric}"));
                continue;
            };
            let kind = match def.kind {
                Kind::Counter => "counter",
                Kind::Gauge => "gauge",
                Kind::Histogram => "histogram",
            };
            if m["type"] != kind {
                // Two kinds under one name: another definition has it.
                if !c
                    .metrics
                    .iter()
                    .any(|d| d.name == metric && m["type"] == kind_text(d.kind))
                {
                    problems.push(format!("{name}: {metric} is {kind}, CNPG {}", m["type"]));
                }
            }
            if seen.insert(metric) {
                let want = sorted_labels(&m["labels"]);
                let mut have = c.labels.clone();
                have.sort();
                if want != have {
                    problems.push(format!("{name}: {metric} labels {have:?}, CNPG {want:?}"));
                }
            }
            let help = m["help"].as_str();
            if help.is_some()
                && !c
                    .metrics
                    .iter()
                    .any(|d| d.name == metric && Some(&*d.description) == help)
            {
                problems.push(format!("{name}: {metric} has another description"));
            }
            compared += 1;
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    assert!(compared > 500, "only {compared} metrics compared");
}

fn kind_text(kind: Kind) -> &'static str {
    match kind {
        Kind::Counter => "counter",
        Kind::Gauge => "gauge",
        Kind::Histogram => "histogram",
    }
}

// Fingerprint.

const BASE: &str = "q:\n  query: SELECT 1\n  predicate_query: SELECT true\n  primary: true\n  metrics:\n  - l: {usage: LABEL}\n  - m: {usage: MAPPEDMETRIC, description: d, name: n, metric_mapping: {a: 1, b: 2}}\n  - g: {usage: GAUGE}\n";

#[test]
fn golden_fingerprint() {
    let c = built(BASE);
    assert_eq!(hex(&c.fingerprint), GOLDEN);
}

const GOLDEN: &str = "08a9001ab7dafb17a1e4ddb36dd2755fd9d14f37d265a83c8bfdb1df5b9be3e4";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn every_field_changes_the_fingerprint() {
    let base = built(BASE).fingerprint;
    let variants = [
        ("key", BASE.replacen("q:", "p:", 1)),
        ("name", BASE.replacen("q:\n", "q:\n  name: r\n", 1)),
        ("sql", BASE.replace("SELECT 1", "SELECT 2")),
        ("predicate", BASE.replace("SELECT true", "SELECT false")),
        ("primary", BASE.replace("primary: true", "primary: false")),
        ("column name", BASE.replace("g:", "h:")),
        (
            "usage",
            BASE.replace("g: {usage: GAUGE}", "g: {usage: COUNTER}"),
        ),
        ("rename", BASE.replace("name: n", "name: o")),
        (
            "description",
            BASE.replace("description: d", "description: e"),
        ),
        ("mapping key", BASE.replace("a: 1", "c: 1")),
        ("mapping value", BASE.replace("a: 1", "a: 3")),
        (
            "column order",
            BASE.replace("  - l: {usage: LABEL}\n", "").replace(
                "  - g: {usage: GAUGE}\n",
                "  - g: {usage: GAUGE}\n  - l: {usage: LABEL}\n",
            ),
        ),
        (
            "column removed",
            BASE.replace("  - g: {usage: GAUGE}\n", ""),
        ),
    ];
    let mut all = BTreeSet::from([base]);
    for (what, yaml) in variants {
        let f = built(&yaml).fingerprint;
        assert!(all.insert(f), "{what} does not change the fingerprint");
    }
}

#[test]
fn mapping_bits_matter() {
    let a = built(&BASE.replace("a: 1", "a: 0.0")).fingerprint;
    let b = built(&BASE.replace("a: 1", "a: -0.0")).fingerprint;
    assert_ne!(a, b);
}

#[test]
fn what_is_not_part_of_the_fingerprint() {
    let base = built(BASE).fingerprint;
    for (what, yaml) in [
        (
            "target databases",
            BASE.replace(
                "  primary: true\n",
                "  primary: true\n  target_databases: [a, b]\n",
            ),
        ),
        (
            "runonserver",
            BASE.replace(
                "  primary: true\n",
                "  primary: true\n  runonserver: '>=12.0.0'\n",
            ),
        ),
        (
            "cache seconds",
            BASE.replace(
                "  primary: true\n",
                "  primary: true\n  cache_seconds: 30\n",
            ),
        ),
        (
            "pg_version",
            BASE.replace("g: {usage: GAUGE}", "g: {usage: GAUGE, pg_version: '<10'}"),
        ),
        (
            "mapping order",
            BASE.replace("{a: 1, b: 2}", "{b: 2, a: 1}"),
        ),
        ("master", BASE.replace("primary: true", "master: true")),
        (
            "unmapped column",
            BASE.replace("  - g:", "  - z: {usage: nope}\n  - g:"),
        ),
    ] {
        assert_eq!(built(&yaml).fingerprint, base, "{what}");
    }
}

#[test]
fn splits_that_concatenate_alike_differ() {
    let split = |sql: &str, predicate: &str| {
        let (key, mut q) = query(BASE);
        q.sql = sql.into();
        q.predicate = predicate.into();
        compile(&key, &q, &options()).unwrap().fingerprint
    };
    assert_ne!(split("ab", "c"), split("a", "bc"));
    assert_ne!(split("abc", "d"), split("abcd", ""));
    let description = |name: &str, d: &str| {
        let (key, mut q) = query(BASE);
        q.columns[2].rename = name.into();
        q.columns[2].description = d.into();
        compile(&key, &q, &options()).unwrap().fingerprint
    };
    assert_ne!(description("ab", "c"), description("a", "bc"));
}

#[test]
fn prefix_changes_the_fingerprint() {
    let (key, q) = query(BASE);
    let o = CompileOptions {
        prefix: "cnpg".to_owned(),
        ..options()
    };
    assert_ne!(
        compile(&key, &q, &o).unwrap().fingerprint,
        compile(&key, &q, &options()).unwrap().fingerprint
    );
}

#[test]
fn labels_are_part_of_the_fingerprint() {
    let fp = |columns: &str| built(&format!("q:\n  query: q\n  metrics:\n{columns}")).fingerprint;
    let l = "  - l: {usage: LABEL}\n";
    let g = "  - g: {usage: GAUGE}\n";
    let lg = "  - l: {usage: GAUGE}\n";
    assert_ne!(
        fp("  - a: {usage: LABEL}
  - a: {usage: GAUGE}
"),
        fp("  - a: {usage: GAUGE}\n")
    );
    assert_ne!(fp(&format!("{l}{g}{lg}")), fp(&format!("{g}{lg}")));
    // Another order of the labels gives other series.
    let ab = "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n";
    let ba = "  - b: {usage: LABEL}\n  - a: {usage: LABEL}\n";
    assert_ne!(fp(&format!("{g}{ab}")), fp(&format!("{g}{ba}")));
}

#[test]
fn a_mapping_counts_only_for_mappedmetric() {
    let base = built(BASE).fingerprint;
    let stray = BASE.replace(
        "g: {usage: GAUGE}",
        "g: {usage: GAUGE, metric_mapping: {x: 1}}",
    );
    assert_eq!(built(&stray).fingerprint, base);
}

#[test]
fn lookup_by_column_name() {
    let c = built(BASE);
    assert_eq!(c.column("m").unwrap().usage, Usage::MappedMetric);
    assert!(c.column("zz").is_none());
    let h = built("q:\n  query: q\n  metrics:\n  - h: {usage: HISTOGRAM}\n");
    assert_eq!(h.column("h_sum").unwrap().role, Role::HistogramSum(0));
}

#[test]
fn shadowed_definitions_are_part_of_the_fingerprint() {
    let fp = |columns: &str| built(&format!("q:\n  query: q\n  metrics:\n{columns}")).fingerprint;
    let h = "  - h: {usage: HISTOGRAM}\n";
    let hg = "  - h: {usage: GAUGE}\n";
    // The three other names of the histogram stay, as discarded columns.
    assert_ne!(fp(&format!("{h}{hg}")), fp(hg));
    let sum = "  - h_sum: {usage: GAUGE}\n";
    let orders = [
        format!("{h}{sum}"),
        format!("{sum}{h}"),
        format!("{h}{sum}{h}"),
        format!("{sum}{h}{sum}"),
        sum.to_owned(),
        h.to_owned(),
    ];
    let all: BTreeSet<_> = orders.iter().map(|o| fp(o)).collect();
    assert_eq!(all.len(), orders.len());
}

#[test]
fn descriptions_of_labels_and_discards_count() {
    let fp = |extra: &str| {
        built(&format!(
            "q:\n  query: q\n  metrics:\n  - g: {{usage: GAUGE}}\n  - l: {{usage: LABEL{extra}}}\n  - z: {{usage: DISCARD{extra}}}\n"
        ))
        .fingerprint
    };
    assert_ne!(fp(""), fp(", description: d"));
    assert_ne!(fp(""), fp(", name: n"));
}

/// Random queries: two with the same fingerprint compile to the same thing.
/// `ARGUS_FINGERPRINT_QUERIES` sets how many (default 100 000).
#[test]
fn equal_fingerprints_compile_alike() {
    use std::collections::HashMap;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    use argus_core::definition::Column;

    let count: u64 = std::env::var("ARGUS_FINGERPRINT_QUERIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |n: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(state >> 33).unwrap() % n
    };
    let names = ["h", "h_sum", "h_bucket", "h_count", "a", "b"];
    let usages = [
        None,
        Some(Usage::Label),
        Some(Usage::Counter),
        Some(Usage::Gauge),
        Some(Usage::Histogram),
        Some(Usage::MappedMetric),
        Some(Usage::Duration),
        Some(Usage::Discard),
    ];
    let patterns = [
        "*_h",
        "*_a",
        "*_h_sum",
        "*_r",
        "*_b_milliseconds",
        "*_h_count",
    ];
    let mut seen: HashMap<[u8; 32], (u64, String)> = HashMap::new();
    for _ in 0..count {
        let columns = (0..=next(6))
            .map(|_| Column {
                name: names[next(names.len())].into(),
                usage: usages[next(usages.len())],
                description: ["", "d"][next(2)].into(),
                rename: ["", "r"][next(2)].into(),
                mapping: if next(2) == 0 {
                    Default::default()
                } else {
                    [("x".into(), 1.0)].into()
                },
            })
            .collect();
        let q = Query {
            sql: "q".into(),
            columns,
            ..Query::default()
        };
        let o = CompileOptions {
            exclude_metrics: (0..next(3))
                .map(|_| Pattern::new(patterns[next(patterns.len())]).unwrap())
                .collect(),
            ..options()
        };
        let Ok(c) = compile("k", &q, &o) else {
            continue;
        };
        let output = format!(
            "{:?}",
            (
                &c.namespace,
                &c.columns,
                c.expected_columns,
                &c.labels,
                &c.metrics
            )
        );
        let mut hasher = DefaultHasher::new();
        output.hash(&mut hasher);
        let digest = hasher.finish();
        if let Some((other, text)) = seen.insert(c.fingerprint, (digest, output.clone())) {
            assert_eq!(other, digest, "same fingerprint:\n{text}\n{output}\n{q:?}");
        }
    }
}
