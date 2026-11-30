//! `argus.status()` (design section 10.3): what the shared block says now.

use argus_core::clock::Mono;
use pgrx::datum::TimestampWithTimeZone;
use pgrx::prelude::*;

use crate::shmem;

/// Microseconds from 1970 to 2000, the epoch of PostgreSQL.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

fn timestamp(unix_nanos: u64) -> Option<TimestampWithTimeZone> {
    if unix_nanos == 0 {
        return None;
    }
    let micros = i64::try_from(unix_nanos / 1000).ok()?;
    TimestampWithTimeZone::try_from(micros.saturating_sub(PG_EPOCH_MICROS)).ok()
}

fn state(pid: i32, busy: bool) -> &'static str {
    match (pid, busy) {
        (0, _) => "stopped",
        (_, true) => "exporting",
        (_, false) => "idle",
    }
}

#[expect(
    clippy::type_complexity,
    reason = "pgrx takes the column names from the signature"
)]
#[pg_extern(volatile, parallel_safe)]
fn status() -> TableIterator<
    'static,
    (
        name!(launcher_pid, Option<i32>),
        name!(launcher_state, &'static str),
        name!(metrics_exporter_pid, Option<i32>),
        name!(metrics_exporter_state, &'static str),
        name!(logs_exporter_pid, Option<i32>),
        name!(logs_exporter_state, &'static str),
        name!(configuration_generation, i64),
        name!(last_plan, Option<TimestampWithTimeZone>),
        name!(last_plan_age_seconds, Option<f64>),
        name!(last_plan_outcome, Option<&'static str>),
        name!(metrics_last_export, Option<TimestampWithTimeZone>),
        name!(metrics_last_export_outcome, Option<&'static str>),
        name!(logs_last_export, Option<TimestampWithTimeZone>),
        name!(logs_last_export_outcome, Option<&'static str>),
        name!(last_error, Option<String>),
        name!(last_error_time, Option<TimestampWithTimeZone>),
    ),
> {
    let p = shmem::processes();
    let s = shmem::status();
    let pid = |pid: i32| (pid != 0).then_some(pid);
    let planned = s.plan_mono_nanos != 0;
    let age = planned.then(|| {
        Mono::now()
            .saturating_since(Mono::from_nanos(s.plan_mono_nanos))
            .as_secs_f64()
    });
    let [metrics_pid, logs_pid] = p.exporter_pids;
    let [metrics_busy, logs_busy] = p.exporter_busy;
    let [metrics_at, logs_at] = s.export_unix_nanos;
    let [metrics_outcome, logs_outcome] = s.export_outcome;
    let row = (
        pid(p.launcher_pid),
        if p.launcher_pid == 0 {
            "stopped"
        } else {
            "running"
        },
        pid(metrics_pid),
        state(metrics_pid, metrics_busy),
        pid(logs_pid),
        state(logs_pid, logs_busy),
        i64::try_from(p.generation).unwrap_or(i64::MAX),
        timestamp(s.plan_unix_nanos),
        age,
        planned.then_some(if s.plan_ok { "ok" } else { "error" }),
        timestamp(metrics_at),
        metrics_outcome.name(),
        timestamp(logs_at),
        logs_outcome.name(),
        s.error().map(str::to_owned),
        timestamp(s.error_unix_nanos),
    );
    TableIterator::once(row)
}
