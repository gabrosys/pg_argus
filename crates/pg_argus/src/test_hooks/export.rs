//! A test launcher that runs the export tick over a snapshot of synthetic
//! gauges; scaffolding, not the launcher of the extension.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use argus_core::clock::{Deadline, Mono};
use argus_core::definition::{CompileOptions, compile, parse_file};
use argus_core::result::{Limits, RunBuilder};
use argus_core::selfmetrics::{self as selfm, Table};
use argus_core::snapshot::{EntryKey, QueryDef, Snapshot};
use argus_core::value::Value;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value;
use opentelemetry_proto::tonic::metrics::v1::metric;
use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgAtomic, pg_shmem_init};
use prost::Message as _;

use crate::launcher::export::ExportState;
use crate::selfmetrics::{self, Endpoints, Inputs};
use crate::shmem::{self, Counters, Exporter};
use crate::wait::latch_wait;
use crate::{exporter, signals};

/// Requests whose deadline is recorded, by request ID from 1.
const RECORDED: usize = 16;

#[derive(Debug, Default)]
pub(crate) struct Control {
    series: AtomicU64,
    self_metrics: AtomicBool,
    ok: AtomicU64,
    partial: AtomicU64,
    error: AtomicU64,
    skipped: AtomicU64,
    dropped: AtomicU64,
    /// The ID of the request whose offer is refused once; 0 for none.
    refuse_offer: AtomicU64,
    /// One more than the gauge whose requests are refused at every offer; 0
    /// for none.
    refuse_series: AtomicU64,
    /// Deadline minus tick of each request, in nanoseconds.
    offsets: [AtomicU64; RECORDED],
}

// SAFETY: atomics only, which work across processes that map the same memory.
unsafe impl PGRXSharedMemory for Control {}

// SAFETY: no other structure of the server has this name.
static CONTROL: PgAtomic<Control> = unsafe { PgAtomic::new(c"pg_argus test export") };

pub(crate) fn init_shmem() {
    pg_shmem_init!(CONTROL);
}

#[pg_extern(sql = false)]
fn pg_argus_test_export_series(series: i64) -> bool {
    CONTROL
        .get()
        .series
        .store(u64::try_from(series).unwrap_or(0), SeqCst);
    true
}

/// Refuses the offer of request `id` of the test launcher, once.
#[pg_extern(sql = false)]
fn pg_argus_test_export_refuse_offer(id: i64) -> bool {
    CONTROL
        .get()
        .refuse_offer
        .store(u64::try_from(id).unwrap_or(0), SeqCst);
    true
}

/// Refuses the offer of every request that holds the gauge `series`, the
/// one with the label value `series` in six digits; a negative value refuses
/// none.
#[pg_extern(sql = false)]
fn pg_argus_test_export_refuse_series(series: i64) -> bool {
    let stored = u64::try_from(series).map_or(0, |n| n.saturating_add(1));
    CONTROL.get().refuse_series.store(stored, SeqCst);
    true
}

pub(crate) fn offer_refused(id: u64, body: &[u8]) -> bool {
    let c = CONTROL.get();
    let once = id != 0
        && c.refuse_offer
            .compare_exchange(id, 0, SeqCst, SeqCst)
            .is_ok();
    once || match c.refuse_series.load(SeqCst) {
        0 => false,
        n => holds(body, &format!("{:06}", n.saturating_sub(1))),
    }
}

/// Whether the request holds a point whose label `l` is `value`.
fn holds(body: &[u8], value: &str) -> bool {
    let Ok(request) = ExportMetricsServiceRequest::decode(body) else {
        return false;
    };
    request
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .filter_map(|m| match &m.data {
            Some(metric::Data::Gauge(gauge)) => Some(&gauge.data_points),
            _ => None,
        })
        .flatten()
        .flat_map(|p| &p.attributes)
        .any(|a| {
            a.key == "l"
                && matches!(
                    a.value.as_ref().and_then(|v| v.value.as_ref()),
                    Some(any_value::Value::StringValue(s)) if s == value
                )
        })
}

/// Adds the launcher's export self-metrics to the snapshot.
#[pg_extern(sql = false)]
fn pg_argus_test_export_self_metrics(on: bool) -> bool {
    CONTROL.get().self_metrics.store(on, SeqCst);
    true
}

#[pg_extern(sql = false)]
fn pg_argus_test_export_state() -> String {
    let c = CONTROL.get();
    let counters = shmem::COUNTERS.get();
    let get = |counter| Counters::get(counter, Exporter::Metrics);
    let values = [
        ("ok", c.ok.load(SeqCst)),
        ("partial", c.partial.load(SeqCst)),
        ("error", c.error.load(SeqCst)),
        ("skipped", c.skipped.load(SeqCst)),
        ("dropped", c.dropped.load(SeqCst)),
        ("exported", get(&counters.exported)),
        ("not_exported", get(&counters.not_exported)),
        ("undelivered", get(&counters.undelivered)),
    ];
    let mut text = String::new();
    for (name, value) in values {
        let _ = writeln!(text, "{name}={value}");
    }
    for (id, offset) in c.offsets.iter().enumerate() {
        let _ = writeln!(
            text,
            "offset_{}={}",
            id.saturating_add(1),
            offset.load(SeqCst)
        );
    }
    text
}

/// `n` gauges `g` with the label values `000000` to `n - 1`.
fn synthetic(n: u64) -> Snapshot {
    let yaml = "q:\n  query: q\n  metrics:\n  - l: {usage: LABEL}\n  - g: {usage: GAUGE}\n";
    let options = CompileOptions {
        prefix: "test".to_owned(),
        exclude_metrics: Vec::new(),
        max_labels: 32,
    };
    let mut snapshot = Snapshot::new(1_000_000);
    let file = parse_file(yaml.as_bytes()).ok();
    let Some((name, query)) = file.and_then(|f| f.queries.into_iter().next()) else {
        return snapshot;
    };
    let Ok(compiled) = compile(&name, &query, &options) else {
        return snapshot;
    };
    let mut run = RunBuilder::new(
        &compiled,
        Limits {
            max_series: 1_000_000,
            max_label_len: 1024,
        },
    );
    if run.columns(&["l", "g"]).is_err() {
        return snapshot;
    }
    for i in 0..n {
        let label = format!("{i:06}");
        let _ = run.row(&[Value::Text(&label), Value::Float(1.0)]);
    }
    let def = Arc::new(QueryDef::new(&compiled));
    // Before the self-metric entries, so that a request holds the gauges alone.
    let key = EntryKey::new("0q", "postgres");
    snapshot.hold(key.clone(), Arc::clone(&def));
    let _ = snapshot.apply(&key, &def.fingerprint, 1, run.finish());
    snapshot
}

/// The self-metrics of the export, as the launcher publishes them.
fn publish(snapshot: &mut Snapshot, table: &Table, state: &ExportState, endpoints: &Endpoints) {
    let c = state.counts();
    let inputs = Inputs {
        exports: [
            ("ok", c.ok),
            ("partial", c.partial),
            ("error", c.error),
            ("skipped", c.skipped),
        ],
        ..Inputs::default()
    };
    let points = selfmetrics::self_points(&inputs, endpoints)
        .into_iter()
        .filter(|p| p.id == "argus_self_exports_total" || p.id.starts_with("otel."))
        .collect();
    for b in table.build(points) {
        snapshot.hold(b.key.clone(), Arc::clone(&b.def));
        let _ = snapshot.apply(&b.key, &b.def.fingerprint, 1, b.result);
    }
}

fn record(state: &ExportState, epoch: u64) {
    let c = CONTROL.get();
    let counts = state.counts();
    c.ok.store(counts.ok, SeqCst);
    c.partial.store(counts.partial, SeqCst);
    c.error.store(counts.error, SeqCst);
    c.skipped.store(counts.skipped, SeqCst);
    c.dropped.store(counts.dropped_points, SeqCst);
    let slot = shmem::snapshot(Exporter::Metrics).slot;
    let (Some(key), Deadline::At(deadline), Some(tick)) =
        (slot.key(), slot.deadline(), state.tick())
    else {
        return;
    };
    let index = usize::try_from(key.id.saturating_sub(1)).unwrap_or(RECORDED);
    if key.epoch == epoch
        && let Some(cell) = c.offsets.get(index)
    {
        let offset = deadline.as_nanos().saturating_sub(tick.as_nanos());
        let _ = cell.compare_exchange(0, offset, SeqCst, SeqCst);
    }
}

#[unsafe(no_mangle)]
#[pg_guard]
pub extern "C-unwind" fn pg_argus_test_export_launcher_main(_arg: pg_sys::Datum) {
    // SAFETY: at the start of the worker, on its only thread, while signals
    // are still blocked; `die` has the signature of pqsigfunc.
    unsafe {
        pg_sys::pqsignal_be(signals::SIGTERM, Some(signals::die));
        pg_sys::BackgroundWorkerUnblockSignals();
    }
    let epoch = shmem::launcher_start();
    let mut snapshot = synthetic(CONTROL.get().series.load(SeqCst));
    let self_metrics = CONTROL.get().self_metrics.load(SeqCst);
    let table = Table::new(&selfm::self_descs(), "");
    let endpoints = Endpoints::of(&exporter::resolve());
    // The first tick at once, not one interval after the start: a test can then
    // give an export a deadline far longer than its work without waiting for it.
    let interval = crate::guc::seconds(&crate::guc::EXPORT_INTERVAL).max(Duration::from_secs(1));
    let now = Mono::now().as_nanos();
    let back = u64::try_from(interval.as_nanos()).unwrap_or(u64::MAX);
    let mut state = ExportState::new(epoch, Mono::from_nanos(now.saturating_sub(back)));
    loop {
        if self_metrics {
            publish(&mut snapshot, &table, &state, &endpoints);
        }
        let next = state.wake(&snapshot, Mono::now());
        record(&state, epoch);
        let timeout = next.map(|at| {
            at.saturating_since(Mono::now())
                .max(Duration::from_millis(1))
        });
        latch_wait(timeout, pg_sys::PG_WAIT_EXTENSION);
        pgrx::check_for_interrupts();
    }
}
