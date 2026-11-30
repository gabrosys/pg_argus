//! The `postgresql.conf` of the two arms (design section 13.3): without
//! pg_argus, `shared_preload_libraries` does not name it, and every other
//! setting is the same.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use crate::report::Arm;
use crate::tier::{Limits, Share, Tier};

/// Sessions of the harness itself, besides the application load: the setup
/// and check sessions, the `pg_stat_activity` samplers, the transaction ID
/// snapshots and the sessions of a fault (the holders of the worker slots,
/// of a lock, the DDL of the churn).
const HARNESS_SESSIONS: u32 = 12;

/// `max_connections` for `tier`: its clients, plus once more each client that
/// reconnects for every transaction (its old backend can still hold its slot
/// while the next one starts), plus [`HARNESS_SESSIONS`]. The collectors are
/// background workers, which take `max_worker_processes` slots, not
/// `max_connections` ones (`InitializeMaxBackends` of `postinit.c`). The load
/// and the harness connect as the bootstrap superuser, so the
/// `superuser_reserved_connections` slots are theirs too.
pub fn max_connections(tier: &Tier) -> u32 {
    tier.clients
        .saturating_add(reconnecting(tier.clients, tier.reconnecting_share))
        .saturating_add(HARNESS_SESSIONS)
}

/// The clients that reconnect for every transaction, rounded up; 0 for a
/// share with denominator 0, which `Tier::load` refuses.
pub(crate) fn reconnecting(clients: u32, share: Share) -> u32 {
    if share.denominator == 0 {
        return 0;
    }
    clients
        .saturating_mul(share.numerator)
        .div_ceil(share.denominator)
}

/// What the configuration of both arms holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The directory of `pg_argus.so` in the package.
    pub library_dir: PathBuf,
    /// The server's TCP port on 127.0.0.1.
    pub port: u16,
    /// `max_connections`, from [`max_connections`].
    pub max_connections: u32,
    /// `pg_argus.metrics_files`: the query file.
    pub metrics_file: PathBuf,
    /// A second query file, of the positive controls of the measurements;
    /// never in a comparison run.
    pub control_file: Option<PathBuf>,
    /// `pg_argus.otlp_endpoint`: the receiver's base URL.
    pub otlp_endpoint: String,
    /// `pg_argus.default_interval` and `pg_argus.export_interval`, the tier's
    /// interval.
    pub interval_s: u32,
    /// The pg_argus limits that the tier raises.
    pub limits: Limits,
    /// `pg_argus.metric_prefix`, which names the query metrics and the
    /// built-ins (design section 5).
    pub metric_prefix: String,
}

/// `pg_argus.metric_prefix` that the harness writes: its default.
pub const METRIC_PREFIX: &str = "argus";

/// `pg_argus.role`, its default: the role that the harness creates.
pub const ROLE: &str = "argus_monitor";

/// A value as a quoted string of `postgresql.conf`.
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// A path that pg_argus takes as one file of a list: no `,`, which splits
/// the list, and no pattern character.
pub fn check_list_path(path: &Path) -> Result<&str, String> {
    let text = path
        .to_str()
        .ok_or_else(|| format!("{}: not UTF-8", path.display()))?;
    if text.contains([',', '*', '?', '[']) {
        return Err(format!(
            "{text}: a path in pg_argus.metrics_files cannot hold ',', '*', '?' or '['"
        ));
    }
    Ok(text)
}

/// `pg_argus.metrics_files`: the query file, then the control file.
fn metrics_files(settings: &Settings) -> String {
    let mut files = settings.metrics_file.display().to_string();
    if let Some(control) = &settings.control_file {
        files.push(',');
        files.push_str(&control.display().to_string());
    }
    files
}

/// The lines that the harness adds to initdb's `postgresql.conf` for `arm`.
pub fn lines(arm: Arm, settings: &Settings) -> String {
    let preload = match arm {
        Arm::Without => "",
        Arm::With => "pg_argus",
    };
    let library_dir = format!("{}:$libdir", settings.library_dir.display());
    let mut conf = String::new();
    // Writing to a String cannot fail.
    let _ = write!(
        conf,
        "\
# The stress harness (design section 13.3). The arms differ only in the first line.
shared_preload_libraries = {preload}
dynamic_library_path = {library_dir}
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = ''
max_connections = {max_connections}
autovacuum = off
log_destination = stderr
logging_collector = off
log_line_prefix = '%m %b [%p] '
pg_argus.role = {role}
pg_argus.metrics_files = {metrics_file}
pg_argus.otlp_endpoint = {endpoint}
pg_argus.default_interval = '{interval}s'
pg_argus.export_interval = '{interval}s'
pg_argus.metric_prefix = {prefix}
",
        preload = quote(preload),
        library_dir = quote(&library_dir),
        port = settings.port,
        max_connections = settings.max_connections,
        role = quote(ROLE),
        metrics_file = quote(&metrics_files(settings)),
        endpoint = quote(&settings.otlp_endpoint),
        interval = settings.interval_s,
        prefix = quote(&settings.metric_prefix),
    );
    let limits = &settings.limits;
    for (name, value, unit) in [
        ("max_series_total", limits.max_series_total, ""),
        ("max_databases", limits.max_databases, ""),
        ("max_collectors", limits.max_collectors, ""),
        ("max_rows_per_query", limits.max_rows_per_query, ""),
        ("max_series_per_query", limits.max_series_per_query, ""),
        ("max_snapshot_bytes", limits.max_snapshot_bytes, "B"),
    ] {
        if let Some(value) = value {
            let _ = writeln!(conf, "pg_argus.{name} = '{value}{unit}'");
        }
    }
    conf
}

/// The `postgresql.conf` of `arm`: initdb's file `base`, then [`lines`].
pub fn postgresql_conf(base: &str, arm: Arm, settings: &Settings) -> String {
    let mut conf = base.to_owned();
    if !conf.is_empty() && !conf.ends_with('\n') {
        conf.push('\n');
    }
    conf.push_str(&lines(arm, settings));
    conf
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        reason = "a test reports a failure by panicking"
    )]

    use super::*;
    use crate::tier::{self, TierName};

    fn settings() -> Settings {
        Settings {
            library_dir: PathBuf::from("/pkg/lib"),
            port: 5433,
            max_connections: 30,
            metrics_file: PathBuf::from("/data/stress/queries.yaml"),
            control_file: None,
            otlp_endpoint: "http://127.0.0.1:4318".to_owned(),
            interval_s: 30,
            limits: Limits {
                max_series_total: Some(100_000),
                max_snapshot_bytes: Some(64 << 20),
                ..Limits::default()
            },
            metric_prefix: METRIC_PREFIX.to_owned(),
        }
    }

    #[test]
    fn arms_differ_only_in_preload() {
        let base = "# initdb\nshared_buffers = 128MB\n";
        let without = postgresql_conf(base, Arm::Without, &settings());
        let with = postgresql_conf(base, Arm::With, &settings());
        let without: Vec<&str> = without.lines().collect();
        let with: Vec<&str> = with.lines().collect();
        assert_eq!(without.len(), with.len());
        let differing: Vec<(&str, &str)> = without
            .iter()
            .zip(&with)
            .filter(|(a, b)| a != b)
            .map(|(a, b)| (*a, *b))
            .collect();
        assert_eq!(
            differing,
            [(
                "shared_preload_libraries = ''",
                "shared_preload_libraries = 'pg_argus'"
            )]
        );
        // The pg_argus settings are in both arms, with autovacuum off.
        for conf in [&without, &with] {
            assert!(conf.contains(&"autovacuum = off"), "{conf:?}");
            assert!(
                conf.contains(&"pg_argus.role = 'argus_monitor'"),
                "{conf:?}"
            );
            assert!(
                conf.contains(&"pg_argus.metrics_files = '/data/stress/queries.yaml'"),
                "{conf:?}"
            );
            assert!(
                conf.contains(&"pg_argus.otlp_endpoint = 'http://127.0.0.1:4318'"),
                "{conf:?}"
            );
            assert!(
                conf.contains(&"pg_argus.export_interval = '30s'"),
                "{conf:?}"
            );
            assert!(
                conf.contains(&"pg_argus.metric_prefix = 'argus'"),
                "{conf:?}"
            );
            assert!(
                conf.contains(&"pg_argus.max_snapshot_bytes = '67108864B'"),
                "{conf:?}"
            );
            assert!(
                !conf.iter().any(|line| line.starts_with("fsync")),
                "{conf:?}"
            );
        }
    }

    #[test]
    fn control_file_listed() {
        let mut with_control = settings();
        with_control.control_file = Some(PathBuf::from("/data/stress/controls.yaml"));
        let conf = lines(Arm::With, &with_control);
        assert!(
            conf.lines().any(|line| line
                == "pg_argus.metrics_files = '/data/stress/queries.yaml,/data/stress/controls.yaml'"),
            "{conf}"
        );
    }

    #[test]
    fn connections_of_tiers() {
        let root = crate::workspace_root().unwrap();
        let load = |name| tier::Tier::load(&tier::path(&root, name)).unwrap();
        // 20 clients, 5 of them reconnecting, 12 harness sessions.
        assert_eq!(max_connections(&load(TierName::Xs)), 37);
        // 200 clients, 50 of them reconnecting.
        assert_eq!(max_connections(&load(TierName::S)), 262);
        let third = Share {
            numerator: 1,
            denominator: 3,
        };
        assert_eq!(reconnecting(10, third), 4);
        assert_eq!(reconnecting(9, third), 3);
    }

    #[test]
    fn list_path_refused() {
        assert_eq!(check_list_path(Path::new("/a/b.yaml")), Ok("/a/b.yaml"));
        for bad in ["/a,b/q.yaml", "/a*/q.yaml", "/a/q?.yaml", "/[a]/q.yaml"] {
            assert!(check_list_path(Path::new(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn quotes_doubled() {
        assert_eq!(quote("it's"), "'it''s'");
    }
}
