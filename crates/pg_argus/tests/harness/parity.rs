//! The series comparison of the parity test (design 1.1, 1.2): CNPG's scrapes
//! and the pg_argus points, keyed by name and labels.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::panic,
    clippy::float_cmp,
    reason = "each test binary uses a part of it, and a test reports a failure by panicking"
)]

use std::collections::{BTreeMap, BTreeSet};

use crate::points::{Kind as Instrument, Point};
use crate::prom;

/// A metric name and its label pairs, sorted by key.
pub type Key = (String, Vec<(String, String)>);

#[derive(Debug, Clone, Copy)]
pub struct Seen {
    pub kind: Instrument,
    pub value: f64,
}

pub type Series = BTreeMap<Key, Seen>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// Settings, counts of objects, start times, built-ins.
    Exact,
    /// Counters and growing values, A <= pg_argus <= B.
    Between,
    /// Sizes, lags and ages.
    Present,
}

pub fn label<'a>(labels: &'a [(String, String)], key: &str) -> &'a str {
    labels.iter().find(|(k, _)| k == key).map_or("", |(_, v)| v)
}

/// Series that differ by design or by timing (design 1.2).
pub fn excluded((name, labels): &Key) -> bool {
    const NAMES: &[&str] = &[
        // Cluster-derived (1.2), the deprecated backup timestamps included.
        "cnpg_collector_replica_mode",
        "cnpg_collector_fencing_on",
        "cnpg_collector_nodes_used",
        "cnpg_collector_manual_switchover_required",
        "cnpg_collector_replicas_diverged",
        "cnpg_collector_first_recoverability_point",
        "cnpg_collector_last_available_backup_timestamp",
        "cnpg_collector_last_failed_backup_timestamp",
        // Exporter process (1.2) and the query errors of the scrape.
        "cnpg_cache_hits",
        "cnpg_cache_miss",
        "cnpg_last_update_timestamp",
        "cnpg_errors_total",
        // The `collector` label values differ from CNPG's.
        "cnpg_collector_collection_errors_total",
        // CNPG counts its scrapes,
        // pg_argus its planning rounds.
        "cnpg_collector_collections_total",
    ];
    // CNPG's own series are `cnpg_*` and `go_*`. A CNPG-I plugin names its
    // series freely (`fq_name` in cnpg-i's metrics.proto), so every other name is
    // a plugin's; on the pg_argus side, its self-metrics. A pg_argus series that
    // lost its prefix still fails: its `cnpg_*` series is missing.
    NAMES.contains(&name.as_str())
        || !name.starts_with("cnpg_")
        || (name == "cnpg_collector_sync_replicas" && label(labels, "value") != "observed")
        || (name == "cnpg_collector_pg_wal"
            && matches!(label(labels, "value"), "volume_size" | "volume_max"))
        || (name == "cnpg_collector_collection_duration_seconds"
            && label(labels, "collector") == "Collect.cnpg")
        || (name.starts_with("cnpg_backends_")
            && name != "cnpg_backends_waiting_total"
            && matches!(
                label(labels, "usename"),
                "cnpg_metrics_exporter" | "argus_monitor" | "postgres"
            ))
}

/// The tier of a gauge, from the parity rule applied to the default queries, the
/// built-ins and the page examples; `None` for a gauge nobody classified.
pub fn gauge_tier((name, labels): &Key) -> Option<Tier> {
    use Tier::{Between, Exact, Present};
    let name = name.strip_prefix("cnpg_")?;
    Some(match name {
        "collector_pg_wal" if label(labels, "value") == "size" => Present,
        "collector_up"
        | "collector_postgres_version"
        | "collector_last_collection_error"
        | "last_error"
        | "collector_pg_wal"
        | "collector_pg_wal_archive_status"
        | "collector_sync_replicas"
        | "backends_total"
        | "backends_waiting_total"
        | "pg_postmaster_start_time"
        | "pg_replication_in_recovery"
        | "pg_replication_is_wal_receiver_up"
        | "pg_replication_streaming_replicas"
        | "pg_replication_slots_active"
        | "pg_stat_archiver_stats_reset_time"
        | "pg_stat_bgwriter_stats_reset_time"
        | "pg_stat_checkpointer_stats_reset_time"
        | "pg_settings_setting"
        | "pg_extensions_update_available"
        | "some_query_rows" => Exact,
        "collector_wal_records"
        | "collector_wal_fpi"
        | "collector_wal_bytes"
        | "collector_wal_buffers_full"
        | "pg_stat_archiver_last_archived_time"
        | "pg_stat_archiver_last_failed_time"
        | "pg_stat_archiver_last_archived_wal_start_lsn"
        | "pg_stat_archiver_last_failed_wal_start_lsn" => Between,
        "collector_lo_pages"
        | "collector_collection_duration_seconds"
        | "backends_max_tx_duration_seconds"
        | "pg_database_size_bytes"
        | "pg_database_xid_age"
        | "pg_database_mxid_age"
        | "pg_replication_lag"
        | "pg_replication_slots_pg_wal_lsn_diff"
        | "pg_stat_archiver_seconds_since_last_archival"
        | "pg_stat_archiver_seconds_since_last_failure"
        | "pg_stat_replication_sent_diff_bytes"
        | "pg_stat_replication_write_diff_bytes"
        | "pg_stat_replication_flush_diff_bytes"
        | "pg_stat_replication_replay_diff_bytes"
        | "pg_stat_replication_write_lag_seconds"
        | "pg_stat_replication_flush_lag_seconds"
        | "pg_stat_replication_replay_lag_seconds" => Present,
        _ => return None,
    })
}

pub fn key(name: &str, labels: &[(String, String)]) -> Key {
    let mut labels = labels.to_vec();
    labels.sort();
    (name.to_owned(), labels)
}

pub fn from_scrape(text: &str) -> Series {
    let scrape = prom::parse(text).unwrap();
    let mut out = Series::new();
    for s in scrape.samples {
        let kind = match scrape.types.get(&s.name).map(String::as_str) {
            Some("counter") => Instrument::Counter,
            Some("gauge") => Instrument::Gauge,
            _ => Instrument::Other,
        };
        let k = key(&s.name, &s.labels);
        assert!(
            out.insert(
                k.clone(),
                Seen {
                    kind,
                    value: s.value
                }
            )
            .is_none(),
            "{k:?} twice in one scrape"
        );
    }
    out
}

/// The last point of each series observed after `after` that arrived before
/// `before` (nanoseconds since the epoch). A series twice in one request or under
/// two kinds is an error.
pub fn from_points(all: &[Point], after: u64, before: u64) -> Result<Series, String> {
    let mut out = Series::new();
    let mut times: BTreeMap<Key, u64> = BTreeMap::new();
    let mut sent: BTreeSet<(u64, Key)> = BTreeSet::new();
    for p in all.iter().filter(|p| p.time > after && p.arrived < before) {
        let k = key(&p.name, &p.attributes);
        if !sent.insert((p.request, k.clone())) {
            return Err(format!("{k:?} twice in request {}", p.request));
        }
        if let Some(seen) = out.get(&k)
            && seen.kind != p.kind
        {
            return Err(format!("{k:?} as {:?} and as {:?}", seen.kind, p.kind));
        }
        if times.get(&k).is_none_or(|t| *t <= p.time) {
            times.insert(k.clone(), p.time);
            out.insert(
                k,
                Seen {
                    kind: p.kind,
                    value: p.value,
                },
            );
        }
    }
    Ok(out)
}

pub fn same(x: f64, y: f64) -> bool {
    x == y || (x.is_nan() && y.is_nan())
}

/// Series set, types and values on one round; the failures, one line each.
pub fn compare(a: &Series, argus: &Series, b: &Series) -> Vec<String> {
    let keep = |s: &Series| -> Series {
        s.iter()
            .filter(|(k, _)| !excluded(k))
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    };
    let (a, argus, b) = (keep(a), keep(argus), keep(b));
    let mut failures = Vec::new();
    let keys = |s: &Series| s.keys().cloned().collect::<BTreeSet<Key>>();
    let (ka, kp, kb) = (keys(&a), keys(&argus), keys(&b));
    for (what, x, y) in [("A", &ka, &kp), ("B", &kb, &kp)] {
        for k in x.difference(y) {
            failures.push(format!("T3.1 in {what}, not in pg_argus: {k:?}"));
        }
        for k in y.difference(x) {
            failures.push(format!("T3.1 in pg_argus, not in {what}: {k:?}"));
        }
    }
    for (k, p) in &argus {
        let (Some(sa), Some(sb)) = (a.get(k), b.get(k)) else {
            continue;
        };
        if sa.kind != p.kind || sb.kind != p.kind || p.kind == Instrument::Other {
            failures.push(format!(
                "T3.1 type of {k:?}: A {:?}, pg_argus {:?}, B {:?}",
                sa.kind, p.kind, sb.kind
            ));
            continue;
        }
        let tier = if p.kind == Instrument::Counter {
            Some(Tier::Between)
        } else {
            gauge_tier(k)
        };
        let (va, v, vb) = (sa.value, p.value, sb.value);
        let ok = match tier {
            Some(Tier::Exact) => same(va, v) && same(v, vb),
            Some(Tier::Between) => {
                (va <= v && v <= vb) || (va.is_nan() && v.is_nan() && vb.is_nan())
            }
            Some(Tier::Present) => true,
            None => {
                failures.push(format!("T3.2 no tier for {k:?}"));
                continue;
            }
        };
        if !ok {
            failures.push(format!("T3.2 {tier:?} {k:?}: A {va}, pg_argus {v}, B {vb}"));
        }
    }
    failures
}

/// A statistics reset between A and B: a reset time moved or a counter fell.
pub fn reset(a: &Series, b: &Series) -> bool {
    a.iter().any(|(k, sa)| {
        b.get(k).is_some_and(|sb| {
            (k.0.ends_with("stats_reset_time") && !same(sa.value, sb.value))
                || (sa.kind == Instrument::Counter && sb.value < sa.value)
        })
    }) || a
        .keys()
        .any(|k| k.1.iter().any(|(l, _)| l == "stats_reset") && !b.contains_key(k))
}
