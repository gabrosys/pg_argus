//! Settings (design section 4). A check or assign hook also runs in the
//! postmaster, where an error or a failed allocation ends the server: it must
//! not allocate or raise.
#![expect(unsafe_code, reason = "calls PostgreSQL")]

mod check;

use std::ffi::{CStr, CString, c_char, c_void};
use std::time::Duration;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting, PostgresGucEnum};
use pgrx::pg_sys;

type Text = GucSetting<Option<CString>>;
type Int = GucSetting<i32>;
type Flag = GucSetting<bool>;

/// `pg_argus.otlp_compression`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PostgresGucEnum)]
pub(crate) enum Compression {
    #[name = c"gzip"]
    Gzip,
    #[name = c"none"]
    None,
}

/// `pg_argus.otlp_tls_min_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PostgresGucEnum)]
pub(crate) enum TlsVersion {
    #[name = c"1.2"]
    Tls12,
    #[name = c"1.3"]
    Tls13,
}

// 4.1
pub(crate) static ENABLED: Flag = Flag::new(true);
pub(crate) static ROLE: Text = Text::new(Some(c"argus_monitor"));
pub(crate) static DEFAULT_DATABASE: Text = Text::new(Some(c"postgres"));
pub(crate) static MAX_COLLECTORS: Int = Int::new(2);
pub(crate) static COLLECTOR_RUN_BUDGET: Int = Int::new(4000);
pub(crate) static APPLICATION_NAME: Text = Text::new(Some(c"pg_argus"));
pub(crate) static PLAN_INTERVAL: Int = Int::new(30);
// 4.2
pub(crate) static METRICS_FILES: Text = Text::new(Some(c""));
pub(crate) static BUILTIN_METRICS: Flag = Flag::new(true);
pub(crate) static METRIC_PREFIX: Text = Text::new(Some(c"argus"));
pub(crate) static DEFAULT_INTERVAL: Int = Int::new(30);
pub(crate) static QUERY_INTERVALS: Text = Text::new(Some(c""));
pub(crate) static EXCLUDE_QUERIES: Text = Text::new(Some(c""));
pub(crate) static EXCLUDE_METRICS: Text = Text::new(Some(c""));
pub(crate) static EXCLUDE_DATABASES: Text = Text::new(Some(c""));
pub(crate) static EXPORT_INTERVAL: Int = Int::new(30);
// 4.3
pub(crate) static QUERY_TIMEOUT: Int = Int::new(10_000);
pub(crate) static LOCK_TIMEOUT: Int = Int::new(1000);
pub(crate) static MAX_ROWS_PER_QUERY: Int = Int::new(10_000);
pub(crate) static MAX_BYTES_PER_QUERY: Int = Int::new(16 << 20);
pub(crate) static MAX_SERIES_PER_QUERY: Int = Int::new(10_000);
pub(crate) static MAX_SERIES_TOTAL: Int = Int::new(50_000);
pub(crate) static MAX_SNAPSHOT_BYTES: Int = Int::new(32 << 20);
pub(crate) static MAX_DATABASES: Int = Int::new(50);
pub(crate) static MAX_LABEL_VALUE_LENGTH: Int = Int::new(1024);
pub(crate) static MAX_LABELS_PER_SERIES: Int = Int::new(32);
// 4.6
pub(crate) static OTLP_ENDPOINT: Text = Text::new(Some(c""));
pub(crate) static OTLP_METRICS_ENDPOINT: Text = Text::new(Some(c""));
pub(crate) static OTLP_LOGS_ENDPOINT: Text = Text::new(Some(c""));
pub(crate) static OTLP_HEADERS_FILE: Text = Text::new(Some(c""));
pub(crate) static OTLP_COMPRESSION: GucSetting<Compression> =
    GucSetting::<Compression>::new(Compression::Gzip);
/// 0 is the lower of 10 s and half of `export_interval`.
pub(crate) static OTLP_TIMEOUT: Int = Int::new(0);
pub(crate) static OTLP_CA_FILE: Text = Text::new(Some(c""));
pub(crate) static OTLP_CLIENT_CERT_FILE: Text = Text::new(Some(c""));
pub(crate) static OTLP_CLIENT_KEY_FILE: Text = Text::new(Some(c""));
pub(crate) static OTLP_TLS_SERVER_NAME: Text = Text::new(Some(c""));
pub(crate) static OTLP_TLS_MIN_VERSION: GucSetting<TlsVersion> =
    GucSetting::<TlsVersion>::new(TlsVersion::Tls12);
pub(crate) static OTLP_MAX_POINTS_PER_REQUEST: Int = Int::new(2000);
pub(crate) static OTLP_MAX_REQUEST_BYTES: Int = Int::new(16 << 20);
pub(crate) static SERVICE_NAME: Text = Text::new(Some(c""));
pub(crate) static RESOURCE_ATTRIBUTES: Text = Text::new(Some(c""));

// The ranges of the settings.
const SECONDS: (i32, i32) = check::INTERVAL_SECONDS;
const MILLIS: (i32, i32) = (1, 3_600_000);
const COUNT: (i32, i32) = (1, i32::MAX);
const BYTES: (i32, i32) = (1 << 10, 1 << 30);

/// Every setting is defined before the prefix is reserved, which drops the
/// placeholders of the names not defined by then.
pub(crate) fn register() {
    let plain = GucFlags::empty();
    let (s, ms, bytes) = (GucFlags::UNIT_S, GucFlags::UNIT_MS, GucFlags::UNIT_BYTE);

    GucRegistry::define_bool_guc(
        c"pg_argus.enabled",
        c"Enables planning and export.",
        c"The workers stay registered when this is off.",
        &ENABLED,
        GucContext::Sighup,
        plain,
    );
    define_checked(
        c"pg_argus.role",
        c"Role that collectors run as.",
        &ROLE,
        Some(check_role),
    );
    define_text(
        c"pg_argus.default_database",
        c"Database of the queries without target_databases.",
        &DEFAULT_DATABASE,
    );
    define_int(
        c"pg_argus.max_collectors",
        c"Collectors running at the same time.",
        &MAX_COLLECTORS,
        (1, 64),
        plain,
    );
    define_int(
        c"pg_argus.collector_run_budget",
        c"Time after which a collector starts no new job.",
        &COLLECTOR_RUN_BUDGET,
        MILLIS,
        ms,
    );
    define_text(
        c"pg_argus.application_name",
        c"application_name of the collector sessions.",
        &APPLICATION_NAME,
    );
    define_int(
        c"pg_argus.plan_interval",
        c"How often the launcher plans.",
        &PLAN_INTERVAL,
        SECONDS,
        s,
    );

    define_checked(
        c"pg_argus.metrics_files",
        c"Query files, comma separated.",
        &METRICS_FILES,
        Some(check_files),
    );
    define_flag(
        c"pg_argus.builtin_metrics",
        c"Adds the built-in metrics.",
        &BUILTIN_METRICS,
    );
    define_text(
        c"pg_argus.metric_prefix",
        c"First component of the metric names.",
        &METRIC_PREFIX,
    );
    define_int(
        c"pg_argus.default_interval",
        c"Run interval of a query that no rule matches.",
        &DEFAULT_INTERVAL,
        SECONDS,
        s,
    );
    define_checked(
        c"pg_argus.query_intervals",
        c"pattern=interval rules, first match wins.",
        &QUERY_INTERVALS,
        Some(check_intervals),
    );
    define_checked(
        c"pg_argus.exclude_queries",
        c"Query-name patterns never run.",
        &EXCLUDE_QUERIES,
        Some(check_patterns),
    );
    define_checked(
        c"pg_argus.exclude_metrics",
        c"Metric-name patterns never exported.",
        &EXCLUDE_METRICS,
        Some(check_patterns),
    );
    define_checked(
        c"pg_argus.exclude_databases",
        c"Database-name patterns never targeted.",
        &EXCLUDE_DATABASES,
        Some(check_patterns),
    );
    define_int(
        c"pg_argus.export_interval",
        c"Metric export period.",
        &EXPORT_INTERVAL,
        SECONDS,
        s,
    );

    define_int(
        c"pg_argus.query_timeout",
        c"Statement timeout per query.",
        &QUERY_TIMEOUT,
        MILLIS,
        ms,
    );
    define_int(
        c"pg_argus.lock_timeout",
        c"lock_timeout per query transaction.",
        &LOCK_TIMEOUT,
        MILLIS,
        ms,
    );
    define_int(
        c"pg_argus.max_rows_per_query",
        c"Rows read per run.",
        &MAX_ROWS_PER_QUERY,
        COUNT,
        plain,
    );
    define_int(
        c"pg_argus.max_bytes_per_query",
        c"Bytes of result data read per run.",
        &MAX_BYTES_PER_QUERY,
        BYTES,
        bytes,
    );
    define_int(
        c"pg_argus.max_series_per_query",
        c"Series per query and database.",
        &MAX_SERIES_PER_QUERY,
        COUNT,
        plain,
    );
    define_int(
        c"pg_argus.max_series_total",
        c"Series held across all queries.",
        &MAX_SERIES_TOTAL,
        COUNT,
        plain,
    );
    define_int(
        c"pg_argus.max_snapshot_bytes",
        c"Bytes of series data held across all queries.",
        &MAX_SNAPSHOT_BYTES,
        BYTES,
        bytes,
    );
    define_int(
        c"pg_argus.max_databases",
        c"Databases a query may target.",
        &MAX_DATABASES,
        COUNT,
        plain,
    );
    define_int(
        c"pg_argus.max_label_value_length",
        c"Longest label value.",
        &MAX_LABEL_VALUE_LENGTH,
        BYTES,
        bytes,
    );
    define_int(
        c"pg_argus.max_labels_per_series",
        c"Most label columns of a query.",
        &MAX_LABELS_PER_SERIES,
        COUNT,
        plain,
    );

    define_text(
        c"pg_argus.otlp_endpoint",
        c"Base URL of the OTLP endpoint.",
        &OTLP_ENDPOINT,
    );
    define_text(
        c"pg_argus.otlp_metrics_endpoint",
        c"Full metrics URL.",
        &OTLP_METRICS_ENDPOINT,
    );
    define_text(
        c"pg_argus.otlp_logs_endpoint",
        c"Full logs URL.",
        &OTLP_LOGS_ENDPOINT,
    );
    define_text(
        c"pg_argus.otlp_headers_file",
        c"File of key=value header pairs.",
        &OTLP_HEADERS_FILE,
    );
    GucRegistry::define_enum_guc(
        c"pg_argus.otlp_compression",
        c"Compression of the requests.",
        c"",
        &OTLP_COMPRESSION,
        GucContext::Sighup,
        plain,
    );
    define_int(
        c"pg_argus.otlp_timeout",
        c"Timeout per attempt; 0 is the lower of 10 s and half the export interval.",
        &OTLP_TIMEOUT,
        (0, MILLIS.1),
        ms,
    );
    define_text(c"pg_argus.otlp_ca_file", c"Extra CA bundle.", &OTLP_CA_FILE);
    define_text(
        c"pg_argus.otlp_client_cert_file",
        c"Client certificate.",
        &OTLP_CLIENT_CERT_FILE,
    );
    define_text(
        c"pg_argus.otlp_client_key_file",
        c"Key of the client certificate.",
        &OTLP_CLIENT_KEY_FILE,
    );
    define_text(
        c"pg_argus.otlp_tls_server_name",
        c"Name checked in the server certificate.",
        &OTLP_TLS_SERVER_NAME,
    );
    GucRegistry::define_enum_guc(
        c"pg_argus.otlp_tls_min_version",
        c"Lowest TLS version.",
        c"",
        &OTLP_TLS_MIN_VERSION,
        GucContext::Sighup,
        plain,
    );
    define_int(
        c"pg_argus.otlp_max_points_per_request",
        c"Points per metrics request.",
        &OTLP_MAX_POINTS_PER_REQUEST,
        COUNT,
        plain,
    );
    define_int(
        c"pg_argus.otlp_max_request_bytes",
        c"Uncompressed bytes per request.",
        &OTLP_MAX_REQUEST_BYTES,
        BYTES,
        bytes,
    );
    define_text(
        c"pg_argus.service_name",
        c"service.name of the resource.",
        &SERVICE_NAME,
    );
    define_checked(
        c"pg_argus.resource_attributes",
        c"Extra resource attributes, key=value comma separated.",
        &RESOURCE_ATTRIBUTES,
        Some(check_resource_attributes),
    );

    crate::hooks::register_gucs();
    crate::hooks::exporter::register_gucs();

    // SAFETY: called from _PG_init, in the only thread of the process, with a
    // static NUL-terminated string. An ERROR becomes a panic in pgrx's
    // wrapper, which the guard of _PG_init turns back into an ERROR.
    unsafe { pg_sys::MarkGUCPrefixReserved(c"pg_argus".as_ptr()) };
}

fn define_flag(name: &'static CStr, about: &'static CStr, setting: &'static Flag) {
    let (context, flags) = (GucContext::Sighup, GucFlags::empty());
    GucRegistry::define_bool_guc(name, about, c"", setting, context, flags);
}

fn define_text(name: &'static CStr, about: &'static CStr, setting: &'static Text) {
    let (context, flags) = (GucContext::Sighup, GucFlags::empty());
    GucRegistry::define_string_guc(name, about, c"", setting, context, flags);
}

fn define_int(
    name: &'static CStr,
    about: &'static CStr,
    setting: &'static Int,
    (min, max): (i32, i32),
    unit: GucFlags,
) {
    let context = GucContext::Sighup;
    GucRegistry::define_int_guc(name, about, c"", setting, min, max, context, unit);
}

fn define_checked(
    name: &'static CStr,
    about: &'static CStr,
    setting: &'static Text,
    check: pg_sys::GucStringCheckHook,
) {
    // SAFETY: called from _PG_init. The hooks have the signature of
    // GucStringCheckHook, cannot panic, allocate nothing and never raise.
    unsafe {
        GucRegistry::define_string_guc_with_hooks(
            name,
            about,
            c"",
            setting,
            GucContext::Sighup,
            GucFlags::empty(),
            check,
            None,
            None,
        );
    }
}

/// The value a string check hook is given; `None` when it is not UTF-8.
///
/// # Safety
///
/// `newval` is the argument of a string check hook.
unsafe fn new_value<'a>(newval: *mut *mut c_char) -> Option<&'a str> {
    // SAFETY: PostgreSQL passes a pointer to the candidate value, which is
    // NULL or a NUL-terminated string that outlives the hook.
    unsafe {
        let value = *newval.as_ref()?;
        if value.is_null() {
            return Some("");
        }
        CStr::from_ptr(value).to_str().ok()
    }
}

/// A role name that PostgreSQL reserves (`IsReservedName`) is refused.
unsafe extern "C-unwind" fn check_role(
    newval: *mut *mut c_char,
    _extra: *mut *mut c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    // SAFETY: PostgreSQL passes a pointer to the candidate value, which is
    // NULL or a NUL-terminated string that outlives the hook.
    unsafe {
        newval.as_ref().is_some_and(|value| {
            value.is_null() || !CStr::from_ptr(*value).to_bytes().starts_with(b"pg_")
        })
    }
}

unsafe extern "C-unwind" fn check_patterns(
    newval: *mut *mut c_char,
    _extra: *mut *mut c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    // SAFETY: called by PostgreSQL as a string check hook.
    unsafe { new_value(newval) }.is_some_and(check::patterns)
}

unsafe extern "C-unwind" fn check_files(
    newval: *mut *mut c_char,
    _extra: *mut *mut c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    // SAFETY: called by PostgreSQL as a string check hook.
    unsafe { new_value(newval) }.is_some_and(check::files)
}

unsafe extern "C-unwind" fn check_intervals(
    newval: *mut *mut c_char,
    _extra: *mut *mut c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    // SAFETY: called by PostgreSQL as a string check hook.
    unsafe { new_value(newval) }.is_some_and(check::intervals)
}

/// An invalid element refuses the whole list (design section 9.6).
unsafe extern "C-unwind" fn check_resource_attributes(
    newval: *mut *mut c_char,
    _extra: *mut *mut c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    // SAFETY: called by PostgreSQL as a string check hook.
    unsafe { new_value(newval) }.is_some_and(argus_core::otlp::resource_attributes_valid)
}

// Accessors for the workers. Reading a string allocates: no hook calls them.

/// A string setting; empty when unset.
pub(crate) fn text(setting: &Text) -> CString {
    setting.get().unwrap_or_default()
}

/// The elements of a list setting, which its check hook keeps UTF-8.
pub(crate) fn list_of(setting: &Text) -> Vec<String> {
    check::elements(&text(setting).to_string_lossy())
        .map(str::to_owned)
        .collect()
}

/// `pg_argus.query_intervals` as (pattern, interval), in order.
pub(crate) fn query_intervals() -> Vec<(String, Duration)> {
    check::elements(&text(&QUERY_INTERVALS).to_string_lossy())
        .filter_map(|rule| {
            let (pattern, interval) = rule.rsplit_once('=')?;
            let seconds = u64::try_from(check::seconds(interval)?).ok()?;
            Some((
                pattern.trim_end_matches([' ', '\t']).to_owned(),
                Duration::from_secs(seconds),
            ))
        })
        .collect()
}

/// An interval setting in seconds.
pub(crate) fn seconds(setting: &Int) -> Duration {
    Duration::from_secs(u64::try_from(setting.get()).unwrap_or(0))
}

/// An interval setting in milliseconds.
pub(crate) fn millis(setting: &Int) -> Duration {
    Duration::from_millis(u64::try_from(setting.get()).unwrap_or(0))
}

/// A count or byte setting, at least 1 by its range.
pub(crate) fn count(setting: &Int) -> u32 {
    u32::try_from(setting.get()).unwrap_or(1)
}
