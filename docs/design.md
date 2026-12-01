# pg_argus design

pg_argus is a PostgreSQL extension written in Rust with pgrx. It runs inside the PostgreSQL server as background workers, collects telemetry with SQL, and pushes it to an OpenTelemetry endpoint over OTLP/HTTP. Version 1 produces three kinds of data:

- metrics defined by SQL queries in the CloudNativePG (CNPG) custom-query format;
- log records built from the rows of any SQL query (called events in this document);
- PostgreSQL server log records, read from the `jsonlog` destination, on servers that CNPG does not manage.

On CNPG, pg_argus is loaded as an image-volume extension. Elsewhere it is installed as a package on any PostgreSQL server whose packages and configuration you control.

## 1. Scope

### 1.1 Goals for v1

1. Run unmodified CNPG custom-query files and export the series that CNPG documents for the same input: same metric names (with `pg_argus.metric_prefix = 'cnpg'`), label sets, metric types and values (section 6). The parity target is the CNPG Monitoring page of 1.31.0-rc1, commit `1a61c1ac` (<https://cloudnative-pg.io/docs/devel/monitoring/>), and of 1.31.0 once it is released. Where this document states a rule, the document applies; where it is silent, the page applies; and where the page gives no detail, the exporter code of the same commit decides.
2. Export the rows of any configured SQL query as OTLP log records, either as a snapshot on every run or incrementally with a persisted cursor (section 7).
3. Ship PostgreSQL server logs from `jsonlog` files on servers not managed by CNPG (section 8).
4. Need no sidecar, no database password, no `pg_hba.conf` entry and no client connection slot.
5. Meet the safety requirements in section 2 on every supported platform.

### 1.2 Out of scope for v1

| Item | Reason or plan |
|---|---|
| Traces | Planned after v1. Needs executor hooks in every backend. |
| OTLP/gRPC | Planned after v1, behind a build feature. Measured no faster than OTLP/HTTP for this workload (appendix B.4), and it needs an async runtime with threads. |
| Capturing logs with `emit_log_hook` | Planned after v1, for trace correlation. Misses records written before the library loads and loses queued records on a crash restart. |
| Metrics derived from the CNPG `Cluster` object: `cnpg_collector_replica_mode`, `fencing_on`, `nodes_used`, `sync_replicas{value=min,max,expected}`, `manual_switchover_required`, `replicas_diverged`, `pg_wal{value=volume_size,volume_max}`, the deprecated backup timestamps | An extension cannot read the Kubernetes API. These belong in CNPG itself. |
| Exporter-process metrics on the CNPG Monitoring page: `go_*`, `cache_hits`, `cache_miss` (the page says `cache_misses`; the code exports `cache_miss`), `last_update_timestamp`, `cnpg_errors_total{errorUserQueries}`, and the metrics of CNPG-I plugins | They describe a Go process, a scrape cache, the errors of its scrapes and its plugins. pg_argus has none of them; section 10.1 lists its self-metrics. |
| Managed services that do not accept native extensions (Amazon RDS and Aurora, Google Cloud SQL and AlloyDB, Azure Database for PostgreSQL Flexible Server) | A customer cannot install a shared library. `shared_preload_libraries` takes only the provider's own libraries: RDS and Aurora list the values it accepts ([RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Appendix.PostgreSQL.CommonDBATasks.Parameters.html), [Aurora](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Appendix.PostgreSQL.CommonDBATasks.html)), Azure has an allowed list per version ([Azure](https://learn.microsoft.com/en-us/azure/postgresql/flexible-server/server-parameters-table-client-connection-defaults-shared-library-preloading)), and Cloud SQL and AlloyDB manage it through their own flags ([Cloud SQL](https://docs.cloud.google.com/sql/docs/postgres/replication/configure-logical-replication), [AlloyDB](https://docs.cloud.google.com/alloydb/docs/reference/extensions)). |
| A Prometheus scrape endpoint | OTLP push only. |
| PostgreSQL 15 and older | pgrx 0.20 supports PostgreSQL 15 to 19; 15 is not planned. |

### 1.3 Supported platforms

| Item | v1.0 | v1.x |
|---|---|---|
| PostgreSQL | 18, 19 | 16, 17 added |
| OS and CPU | Linux, amd64 and arm64 | same |
| Build | pgrx 0.20.x (tested with 0.20.1), Rust 1.99.1 or later | same |
| CNPG | Image-volume extension (`spec.postgresql.extensions`), which needs PostgreSQL 18 or later for `extension_control_path` | On 16 and 17, a custom operand image that contains the extension |

Rust 1.99.0 is excluded because on x86_64 it can miscompile `extern "C"` functions that return `bool`, which pgrx hands to PostgreSQL for GUC check hooks among others (rust-lang/rust#163911, pgrx 0.20.0 release notes).

## 2. Safety requirements

A crash in a pg_argus process restarts every backend of the server, and a pg_argus process that does not exit holds up a shutdown. The requirements below rule that out. Section 13 gives the test for each.

| ID | Requirement |
|---|---|
| S1 | No pg_argus process may exit by a signal, with an exit code other than 0 or 1, or without PostgreSQL's exit cleanup. The postmaster treats each of these as a crash and restarts every backend. |
| S2 | No process runs more than one thread. This covers the postmaster code in `_PG_init`, the launcher, the collectors and both exporters. HTTP and TLS run on the calling thread, and a name lookup runs in a child process (section 9.1). |
| S3 | pg_argus delays a shutdown by at most `pg_argus.shutdown_flush_timeout` (default 1 s) plus one second. Smart shutdown waits for client sessions without signalling background workers; once it signals them, the postmaster waits for every background worker to exit before the shutdown checkpoint. After SIGTERM the launcher, the collectors and the metrics exporter exit within one second. A collector acts on SIGTERM, and so on the deadlines of section 3.3, at its next interrupt check: PostgreSQL checks inside a running query, and the collector checks at least once per row it converts. The logs exporter makes one last send of server log records, bounded by `shutdown_flush_timeout`, then exits. A hung endpoint or a name server that does not answer does not change these bounds. Storage that does not answer does, for every pg_argus process: no interrupt check and no timeout ends a wait for an LWLock or for a disk read or write, log writes included, so the launcher, a collector or an exporter that writes a log line, also on its way out after SIGTERM, waits as long as the storage does (section 3.1). The start of a lookup process when the storage that holds its executable does not answer is one such wait (section 9.1). |
| S4 | No pg_argus process stays connected to a database between runs. The launcher and the exporters connect to no database, and a collector holds its database only while it runs. `DROP DATABASE`, `CREATE DATABASE ... TEMPLATE`, `ALTER DATABASE ... RENAME` and `ALTER DATABASE ... SET TABLESPACE` wait up to 5 s for other sessions and then fail. On PostgreSQL 19 and later these commands terminate a collector in that database within that wait, because collectors register with `BGWORKER_INTERRUPTIBLE`. On earlier versions, a collector run stops starting jobs after `pg_argus.collector_run_budget` (default 4 s), so a run outlasts that wait only when one query runs past the budget, bounded by `pg_argus.query_timeout`, and in any case by the deadlines of section 3.3, which act at the collector's next interrupt check (S3). Typical runs take tens of milliseconds (appendix B.2). The commands that wait for a ProcSignal barrier (section 3.1) wait for the launcher and the collectors until their next interrupt check; the exporters have no slot. |
| S5 | Memory is bounded by limits applied before allocation (section 6.9). Target: the launcher's private memory stays under 96 MiB with 50 000 series. |
| S6 | pg_argus installs no hook in client backends in v1, and its GUC check and assign hooks, which run in every backend at each reload, only check syntax: they read no file, allocate nothing beyond the value, make no Rust allocation and never raise an error. Monitoring queries run in read-only transactions with a statement timeout (10 s by default) and, except for queries that read the settings views (section 6.8), `lock_timeout` (1 s by default). Those timers compare wall-clock times, so the deadlines of section 3.3, on the monotonic clock, end a collector that outlasts them, also after the clock is set back. |
| S7 | Queries run as a configured non-superuser role, under `SECURITY_RESTRICTED_OPERATION`, so that a query cannot `SET ROLE` to another role. Planning refuses a role that is a superuser or has the privileges of one, and on PostgreSQL 16 and 17 also a role whose `pg_authid` row is stored partly out of line (section 3.2). A collector that finds a superuser session role runs nothing. |
| S8 | pg_argus works on a hot standby. Primary-only queries are skipped while the server is in recovery and start at the first round after a promotion. |

S1 is the hardest to keep, because an exit code of 0 or 1 still counts as a crash when the process skipped `proc_exit` and left its child slot unreleased. The code follows these rules:

- Rust panics become PostgreSQL `ERROR`s through `#[pg_guard]`. The crate builds with `panic = "unwind"`, and a `compile_error!` under `#[cfg(panic = "abort")]` stops any build that sets `abort`, whatever profile, flag or environment variable sets it.
- A process ends only by returning from its main function or through `proc_exit`, never with `std::process::exit`.
- The global allocator raises `FATAL`, which exits through `proc_exit`, instead of aborting when an allocation fails. Rust's default is to abort, which the postmaster sees as a crash. Allocation failure is therefore always fatal for the process; the byte limits of section 6.9 keep input-driven allocations too small to reach it. The allocator calls PostgreSQL's `errstart` and `errfinish` directly with `FATAL` and bypasses pgrx's error reporting: a Rust global allocator must not unwind, pgrx reports errors through a panic, and `FATAL` ends the process inside `errfinish` without a `longjmp`. In the postmaster that process is the server: a failed allocation there ends it, in `_PG_init` before it starts and in a GUC hook at a reload.
- GUC check and assign hooks make no Rust allocation and never raise an error; a check hook refuses a value by returning false. The postmaster runs them at a reload, where `FATAL` ends the server. In a worker, an assign hook that raises each time while the GUC level is undone raises again in the abort and once more in `proc_exit`; in a build with assertions that ends in SIGABRT (`pgstat.c:702`, 596 on 16, 593 on 17, 732 on 19).
- `Drop` implementations never call PostgreSQL logging. pgrx 0.20.1 can turn a report below `ERROR` into a panic, and a panic during unwinding aborts.

## 3. Architecture

### 3.1 Processes

| Process | Kind | Database connection | Lifetime | Job |
|---|---|---|---|---|
| `_PG_init` in the postmaster | library load (`shared_preload_libraries`) | none | server lifetime | Defines GUCs, requests shared memory, registers the static workers. Starts nothing else. |
| pg_argus launcher | static background worker, restart after 10 s | none (shared catalogs only) | server lifetime | Loads configuration, plans, starts collectors, keeps the metric snapshot and the event queue, encodes OTLP requests and hands them to the exporters. Does no network I/O. |
| pg_argus collector | dynamic background worker | one database, as `pg_argus.role` | one run | Runs the jobs it is given, converts rows to samples or log records, streams them to the launcher, exits. |
| pg_argus metrics exporter | static background worker, restart after 10 s | none | server lifetime | Sends metric requests built by the launcher. |
| pg_argus logs exporter | static background worker, registered only when `pg_argus.logs_exporter = on` | none | server lifetime | Sends event batches built by the launcher. With `pg_argus.server_logs = on`, also reads `jsonlog` files and sends server log records. |

All network I/O happens in the two exporters. Apart from a lock on a shared catalog, bounded by the timeout of a planning round (section 3.2), and the LWLock and disk waits named below, the launcher only waits on its latch and on shared-memory queues, so a slow or hung endpoint cannot delay planning, collector starts or the draining of collector results, and collectors never wait inside an open transaction for the network. Metrics and logs have separate exporters so that a slow logs endpoint cannot delay metric exports.

Every pg_argus worker registers with `BgWorkerStart_ConsistentState`, collectors included, so that it also starts on a hot standby. pgrx's `BackgroundWorkerBuilder::enable_spi_access()` silently sets the start time to `RecoveryFinished` (`bgworkers.rs:543-548`), so the start time must be set after that call.

The launcher and the collectors request a database connection (`BGWORKER_BACKEND_DATABASE_CONNECTION`) and run `InitPostgres`, the launcher with no database. The exporters request shared memory only and never run `InitPostgres`, which is where a background worker gets a ProcSignal slot (`postinit.c:752`). `DROP DATABASE`, `ALTER DATABASE ... SET TABLESPACE`, `DROP TABLESPACE` and their replay on a standby, and the replay of `CREATE DATABASE ... STRATEGY FILE_COPY`, wait without a timeout until every slot has absorbed a barrier (`procsignal.c:433-466`; `dbcommands.c:1876, 2127, 3377, 3444`; `tablespace.c:522, 1544`; on 19.0 `procsignal.c:435-468`, `dbcommands.c:1888, 2145, 3371, 3438`, `tablespace.c:528, 1556`), and a process absorbs one only at an interrupt check. On the primary `DROP TABLESPACE` waits only when files linger in the directory after its first attempt (`tablespace.c:499-522`, 505-528 on 19.0); its replay always waits. On PostgreSQL 19 with `wal_level = replica`, the creation of the first logical replication slot, which switches logical decoding on, waits for a barrier too, and so does its replay on a standby (19.0 `logicalctl.c:442`). `REPACK (CONCURRENTLY)` creates a temporary logical slot and waits in the same way when decoding was off (19.0 `repack_worker.c:252-254`). The startup process waits for one at the end of recovery when the server has a valid logical slot (19.0 `logicalctl.c:766`), so a launcher that does not check can hold up a promotion. Without a slot, an exporter cannot delay those commands whatever it is doing. In exchange it is missing from `pg_stat_activity`, and `pg_terminate_backend` refuses its PID; `argus.status()` reports its PID and state, and an administrator signals it with `kill`.

The launcher has a slot, so it calls `CHECK_FOR_INTERRUPTS()` after every latch wake and at least every 100 ms during long work, because the time between two checks is added to every barrier wait and to its exit after SIGTERM. Between wakes it does planning, draining queues and encoding one request, and only planning can wait for a lock, on a shared catalog, for at most 100 ms (section 3.2). No interrupt check and no timeout ends a wait for an LWLock or for a disk read or write, log writes included, so while the storage stalls the launcher absorbs no barrier, drains no queue and does not act on SIGTERM. Those waits have no bound in any pg_argus process (S3). Its database connection also makes SIGINT run `StatementCancelHandler` (`bgworker.c:753-758`), after which `pg_cancel_backend` would end the launcher with an `ERROR` at its next interrupt check, so the launcher sets SIGINT to `SIG_IGN`. It sets SIGTERM to `die`, the C function itself and not pgrx's wrapper, because on PostgreSQL 16 to 18 the default is `bgworker_die` (section 3.3) and because `die` also ends a lock wait. Both are set before `BackgroundWorkerUnblockSignals()`.

The launcher and the exporters exit with code 1 on SIGTERM. Exit code 0 would tell the postmaster to unregister them for good, so a `pg_terminate_backend` would stop pg_argus until the next server start; with code 1 they are restarted after 10 s, and the postmaster restarts nothing while the server shuts down. Collectors register with `BGW_NEVER_RESTART` and exit with code 0 when their run is done.

Background-worker slots needed: 2 for the launcher and the metrics exporter, 1 for the logs exporter when enabled, and up to `pg_argus.max_collectors` (default 2) for collectors. They count against `max_worker_processes` (PostgreSQL default 8, CNPG default 32), which parallel query, logical replication workers and other extensions also use. Raising it needs a restart, and a standby must use a value at least as high as its primary's.

The numbers follow one metric or event from its definition to the backend:

```
  metric and event files (YAML)           postgresql.conf (pg_argus.*)
               |  1. read when changed           |  SIGHUP
               +---------------+-----------------+
                               v
 +--------------------------------------------------------------------+
 | LAUNCHER     no database, no network                               |
 | plans jobs; keeps the metric snapshot and the event queue          |
 +---+--------------------^--------------------+-----------------+----+
     | 2. starts one      | 4. samples or      | 5. whole        | 5. event
     |    per database    |    log records     |    snapshot     |    batches
     |    that has jobs   |    (shm_mq)        |    (DSM)        |    (DSM)
     v                    |                    v                 v
 +------------------------+---+       +-----------------+  +-----------------+
 | COLLECTOR                  |       | METRICS         |  | LOGS            |
 | one database, as the       |       | EXPORTER        |  | EXPORTER        |
 | monitoring role; exits     |       | no database     |  | no database     |
 | when its jobs are done     |       |                 |  |                 |
 +-----------+----------------+       +--------+--------+  +---+-------^-----+
             | 3. SQL, read only               |               |       |
             v                                 |               |  jsonlog files
     databases of this server                  |               |  (server logs,
                                               |               |  not on CNPG)
                               6. POST /v1/metrics      6. POST /v1/logs
                                               v               v
                            +------------------------------------------+
                            | OpenTelemetry Collector, OTLP/HTTP       |
                            +------------------------------------------+
```

The two POST paths are fixed by OTLP/HTTP, which sends each signal to its own URL. Events and server logs are both log records, so they share `/v1/logs`. After each send the exporter reports the outcome to the launcher, which then frees the request and, for events, advances the cursor (section 3.4).

### 3.2 Launcher

The launcher connects to no database. PostgreSQL allows a background worker that is "not bound to any particular database", and such a worker can read shared catalogs. After connecting it sets `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` and, on PostgreSQL 17 and later, `transaction_timeout` to 0 with `PGC_S_OVERRIDE`, as the autovacuum launcher does (`autovacuum.c:530-534`; 602-605 on 16, 522-526 on 17, 574-578 on 19). PostgreSQL arms `transaction_timeout` in every transaction and ends the process with `FATAL` when it expires, so a small value in the server configuration would end the launcher during a catalog wait or a long round.

`has_privs_of_role` reads role membership through a cache that lives as long as the process. The callbacks that invalidate it are registered by `initialize_acl()`, which `InitPostgres` calls only after its early return for a process without a database (`postinit.c:1033, 1179`; 1040 and 1185 on 16, 1051 and 1197 on 17, 1057 and 1203 on 19). The launcher therefore calls `initialize_acl()` once at its start, under the timeout of a planning round because the call opens `pg_database`. A call that fails is repeated in the next round, and nothing is planned before one has succeeded. A `REVOKE` or a grant of a superuser role is then seen in the next round.

Each planning round the launcher:

1. expands the file patterns and reloads the configuration files whose size, modification time, status-change time (both with nanoseconds), inode, owner or mode changed, or whose directory changed owner or mode, and every file whose last load failed (section 6.5). On Kubernetes a projected ConfigMap is updated by swapping a symbolic link, which gives the file a new inode and modification time; the size stays the same when the new content has the same length;
2. reads the server version (`server_version_num`), the recovery state (`RecoveryInProgress()`) and the settings it reports (`wal_segment_size`, `track_io_timing`, `track_wal_io_timing`, `track_functions`) without SQL;
3. lists databases by scanning `pg_database` directly, the way the autovacuum launcher does, and keeps those with `datallowconn`, not `datistemplate`, not marked invalid, and with CONNECT privilege for `pg_argus.role`. Template databases stay out of pattern expansion, but a query can name one explicitly (section 6.6). `DROP DATABASE` marks the database invalid (`datconnlimit = -2`) before it removes the files, so an interrupted drop leaves it that way with `datallowconn` still true; `InitPostgres` refuses connections to it, and the autovacuum launcher skips it with the same test. The CONNECT check reads the row through the system cache, which expands out-of-line attributes (`catcache.c:2175-2195`; 2088-2108 on 16, 2177-2197 on 17, 2198-2218 on 19). A process without a database cannot open the TOAST table, and the attempt ends it with `FATAL` (`relcache.c:356`; 353 on 16, 355 on 17, 360 on 19). The launcher therefore makes no system cache lookup and detoasts nothing for a tuple that has external attributes (`HeapTupleHasExternal`), as a `pg_database` row with a very long `datacl` has. It keeps that database without the check, also when a query names it explicitly (section 6.6), and the collector's connection decides. Without CONNECT the connection ends in `FATAL`; a collector of such a database that exits before it marks itself connected (section 3.3) ends the jobs of its run as `denied`, and the database then gets one run per `pg_argus.plan_interval` until a collector connects there. The database is marked when its denied run ends, so a second run can start there before the first has ended. The condition is logged once when it starts and once when it clears (section 10.2);
4. checks that `pg_argus.role` exists, is not a superuser, does not have the privileges of any superuser role, and has the privileges of `pg_monitor`. `superuser_arg`, which `has_privs_of_role` calls first for the member (`acl.c:4985` on 16, 5158 on 17), reads the role through the system cache (`superuser.c:70` on 16 and 17). On PostgreSQL 16 and 17 `pg_authid` has a TOAST table (`pg_authid.h:58`), so a long `rolpassword` can be stored out of line, and that lookup would end the launcher with `FATAL` as in step 3; 18 and 19 have no TOAST table for it. On 16 and 17 the launcher therefore first reads the role's row with a heap scan of `pg_authid` and refuses a role whose tuple has external attributes, without calling `superuser_arg`. Planning then plans no job and logs the condition once;
5. resolves each query's target databases, version constraints and primary-only flag into jobs (query, database).

The launcher loop waits on its latch with a timeout equal to the next due event: a planning round, a scheduled collector start, an export tick, a collector message, an exporter result or a signal. After each wake it calls `CHECK_FOR_INTERRUPTS()`, which also absorbs ProcSignal barriers (section 3.1). Right before each `WaitLatch` it reads all its state and flags again: a wait inside PostgreSQL, for a lock for example, resets the latch (`proc.c:1491`, 1332 on 16, 1398 on 17, 1493 on 19) and would consume the wake. It handles SIGHUP by calling `ProcessConfigFile`, starting a new configuration generation and running a planning round at once, and SIGTERM by exiting with code 1. A `before_shmem_exit` callback terminates every collector the launcher started, with `TerminateBackgroundWorker`, so a launcher that ends by SIGTERM, `FATAL` or an `ERROR` leaves no collector running without the deadlines of section 3.3. It ignores SIGINT. It never loops on pgrx's `BackgroundWorker::worker_continue()`, which always returns true in pgrx 0.20.1 (`bgworkers.rs:190`).

The catalog reads of a planning round (steps 3 and 4) run in one transaction under a timeout of 100 ms that the launcher registers with `RegisterTimeout(USER_TIMEOUT)`. Its handler sets the cancel flags and the latch, as `StatementCancelHandler` does, without a signal to the process. A lock wait wakes on its latch and checks for interrupts (`proc.c:1489-1498`; 1330-1339 on 16, 1396-1405 on 17, 1491-1500 on 19), so a wait for a shared catalog or one of its indexes, as during `VACUUM FULL pg_database` or a `REINDEX` of an index of `pg_authid`, ends with an `ERROR` (SQLSTATE 57014). `lock_timeout` could not do this: its handler sends SIGINT, which the launcher ignores. After every round the launcher disables the timeout and then clears the cancel flag; after an `ERROR` it then aborts the transaction. A round that fails with an `ERROR` keeps the last plan, and the next round tries again. The condition is logged when it starts and when it clears (section 10.2).

While a round waits for a lock, barriers are absorbed and SIGTERM ends the wait, but the launcher plans and drains nothing, and exports, collector starts, the deadlines of section 3.3 and the rule of section 3.4 for a ready request without an exporter wait too. The timer bounds the whole of steps 3 and 4, lock waits and reads alike: a heap scan checks for interrupts once per page (`heapam.c:663` on 18.7, 727 on 19.0), so a round that slow storage holds past 100 ms also ends with 57014 at its next page, and the log line says only that the planning round timed out. A single LWLock or disk wait still has no bound (section 3.1). It uses PostgreSQL's timers, which compare wall-clock times, so a clock set back during the wait postpones it (section 3.3). The same holds for every new connection to the server: an ACCESS EXCLUSIVE lock on `pg_database`, even one still waiting in the queue, or a `REINDEX` of `pg_authid_rolname_index` blocks each new session, the callers of `argus.status()` included.

### 3.3 Collectors

For each scheduled run (section 6.7), the launcher creates a dynamic shared memory (DSM) segment. The segment holds a header, the serialized jobs (query definitions included, so a collector never reads configuration files) and a `shm_mq` for results. The launcher then registers a dynamic worker with the segment handle as its argument. On PostgreSQL 19 and later it adds `BGWORKER_INTERRUPTIBLE`, so that the database commands listed under S4 terminate the collector instead of failing. The jobs it had not finished end as `error`. A collector serves one database.

The collector:

1. attaches the segment and checks the format version;
2. connects with `BackgroundWorkerInitializeConnection(db, role, BGWORKER_BYPASS_ROLELOGINCHECK)` on PostgreSQL 17 and later, so the role can be `NOLOGIN`. On PostgreSQL 16 the flag does not exist and the role needs `LOGIN`. pgrx's `connect_worker_to_spi` passes no flags, so pg_argus calls the function through `pg_sys`;
3. sets `application_name` to `pg_argus.application_name` and reports its activity, so it shows in `pg_stat_activity` with `backend_type` set to the worker type;
4. marks itself connected in the segment header and sets the launcher's latch, then reports every job as `skipped` with reason `superuser` and runs nothing if the session role is a superuser; the launcher then re-plans, and planning refuses the role (section 6.8);
5. runs the jobs in the order given (section 6.8). Each job's result is buffered in the collector, within the job's byte budget, and sent to the launcher after the job's transaction has committed, followed by an end marker, so a transaction never waits on the queue. Once `pg_argus.collector_run_budget` has passed since it marked itself connected, the collector starts no further job; the jobs left are reported `skipped` with reason `run budget` and go first in the next run. The collector then exits with code 0.

Collectors keep PostgreSQL's own signal handling for a database-connected worker and do not install pgrx's. SIGINT keeps `StatementCancelHandler`, which `BackgroundWorkerMain` installs, so the statement timer can cancel a query. SIGTERM uses `die`, the handler of regular backends, so that a shutdown or a `DROP DATABASE ... WITH (FORCE)` interrupts a running query at its next interrupt check and the collector exits with code 1. On PostgreSQL 16 to 18 the default handler, `bgworker_die`, raises `FATAL` inside the signal handler, which is not safe while Rust code runs; on 19 `die` is already the default. A worker starts with all signals blocked and must unblock them itself, so the collector calls `pqsignal(SIGTERM, die)` and then `BackgroundWorkerUnblockSignals()` before it connects. Without that, SIGALRM would stay pending and no timer, statement or lock, would ever fire.

An `ERROR` in a job aborts that job's transaction and the collector moves on to the next job, except after an error in step 6 of section 6.8, which ends the collector. A `FATAL` (for example `transaction_timeout`, or the database being dropped between the check and the connection) ends the process with exit code 1, which the postmaster does not treat as a crash. The launcher registers collectors with `pg_sys::RegisterDynamicBackgroundWorker` (pgrx's `DynamicBackgroundWorker` keeps the handle private) and sets `bgw_notify_pid` to its own PID, so the postmaster sets the launcher's latch when a collector starts or exits. It passes the handle to `shm_mq_set_handle`, so a collector that dies before it attaches to the queue is noticed at once, and it checks `GetBackgroundWorkerPid` for `BGWH_STOPPED` when woken. It records `error` for the jobs that never sent an end marker and discards their partial results. Two deadlines, on the monotonic clock, bound a collector from outside, because PostgreSQL's own timers use the wall clock (section 3.4), and because the database lock that `InitPostgres` takes is covered by one of them only when the server configuration sets `lock_timeout` or, on PostgreSQL 17 and later, `transaction_timeout`. The wait then ends with the `ERROR` "canceling statement due to lock timeout" or the `FATAL` "terminating connection due to transaction timeout", both with exit code 1. A collector that has not marked itself connected 10 s after it started, or that still runs `collector_run_budget` + 2 × `query_timeout` + 10 s after it connected, is ended by the launcher with `TerminateBackgroundWorker`. Both deadlines use the values of `collector_run_budget` and `query_timeout` that the run started with, so a reload during the run does not move them. The launcher never uses `kill`: the PID of a worker that has ended may belong to another process, and a worker that has not started has none. The SIGTERM acts at the collector's next interrupt check, so the deadlines do too (S3). Its unfinished jobs end as `error`, and the exit is counted in `argus_self_collector_deadlines_total`.

The launcher reads collector queues without blocking, and it does no network I/O, so a collector waits on its queue only while the launcher is busy with planning or local work, or is receiving the result of another collector (section 6.9). Such a wait happens outside a transaction and has no target in section 13.4. The run deadline bounds it: a collector that still waits then is ended, and its unfinished jobs end as `error`.

### 3.4 Shared memory and hand-off to the exporters

pg_argus requests its fixed block at startup through `shmem_request_hook`: one structure under an LWLock, and atomics that are read without it. The block holds the PIDs and latches of the static workers, the configuration generation, status fields for `argus.status()`, counters that the exporters update and the launcher exports as self-metrics, and one hand-off slot per exporter. Multi-field updates take one LWLock from a named tranche.

For a hand-off, the launcher encodes one OTLP request (protobuf, not yet compressed) into a new DSM segment, writes the segment handle, the epoch, a request ID and the request's absolute deadline (0 for a request without one, as events are) into the exporter's slot, marks it ready and sets the exporter's latch. The exporter attaches, compresses and sends the request (section 9), writes the outcome into the slot (accepted, partially accepted with counts, rejected, or failed after retries), detaches and sets the launcher's latch. The launcher reads the outcome, frees the slot and destroys the segment. Each slot holds one request at a time:

- metrics: an export ends at its deadline (section 9.3), so the slot is normally free at the next tick. When it is still busy, that tick is skipped and counted (`argus_self_exports_total{outcome="skipped"}`);
- events: the launcher keeps later batches in its own queue, bounded by `pg_argus.event_max_pending_bytes`, and hands them over one at a time.

The exporter may send one request as several smaller ones and halves of them (sections 9.2 and 9.3). It adds up what they did and writes one outcome. A shutdown that ends a send makes the request failed. Otherwise it is accepted when the endpoint took every point or record and none was rejected, dropped or left unsent; partially accepted when the endpoint took some, with the number taken and the number it rejected (listed in `partial_success`, and for logs also the records refused alone or alone above the byte cap); rejected when it took none and nothing is left to send; and failed when it took none and some were left unsent. The slot has no count for the points that were dropped or left unsent at the deadline: they are counted in `argus_self_export_dropped_points_total`.

Either side can exit while a request is in the slot. These rules keep a restart from leaking a segment or applying a stale outcome:

- Each launcher start increments a launcher epoch in the fixed block. A request is named by the pair of epoch and request ID, in the slot and in its segment's header. A request ID is unique within its epoch only, so every change of the slot compares both, and the launcher never uses a pair twice. Outcomes of requests from an older epoch are discarded.
- The exporter marks the slot taken and records the epoch and request ID under the LWLock before it calls `dsm_attach`, and after attaching it checks both in the segment header. A header that differs ends the request as failed, and nothing is sent. The exporter writes an outcome only while the slot still holds that request.
- On every wake while the slot is not free, and not only at its start, the launcher discards a request of an older epoch that is ready or done, and frees the slot. No exporter has attached the segment of a ready request, so it went away with its creator. A taken request of an older epoch stays until the exporter writes its outcome or the request is marked failed under the rules below, and is then discarded as done.
- An exporter that cannot attach a ready segment, because the launcher that created it has exited, marks the request failed.
- The launcher marks a request failed when it is ready, its deadline has passed and no exporter PID is published, since nobody else would end it before the exporter restarts. It checks the state, the epoch, the request ID and the PID under the LWLock.
- An exporter that dies after the send and before the outcome leaves a request that is marked failed although the endpoint may have accepted it. The events of that request are sent again, so their delivery is at least once. A metric request is not sent again; the next export carries newer values.
- An exporter clears its PID from the fixed block in a `before_shmem_exit` callback. A new exporter that finds a request taken by its predecessor marks it failed. It looks once, in the same hold of the LWLock in which it publishes its PID: before that it has taken nothing, and afterwards a taken request is its own. The launcher also marks a taken request failed when it finds the exporter PID cleared. A crash of any process resets shared memory, so no slot survives one. The requests that the launcher and a new exporter mark failed are counted per exporter in the fixed block; these two counters are not exported as self-metrics. In one wake the launcher reads the exporter counters for the self-metrics before it reads the outcome in the slot, so a request handed over in that wake can carry self-metric values one request old. The postmaster restarts the exporter after 10 s.

All durations, waits, schedules, deadlines and ages that pg_argus measures itself (retry backoff, address cache and run budget among them) use `CLOCK_MONOTONIC`, which is the same for the postmaster and all its children, so a change of the system clock does not move them. PostgreSQL's own timers are the exception: the timeout of a planning round (section 3.2) and the statement, lock and transaction timeouts of a job (section 6.8) compare wall-clock times (`timeout.c:403` on 18 and 19), so a clock set back postpones them, and the deadlines of section 3.3 bound a collector on the monotonic clock in that case. Times sent to the endpoint and event windows use the system clock.

Segments are created with no resource owner, so a segment stays mapped until its process detaches it or exits (`dsm.c:508-513`), and it is destroyed when the last mapping goes away. No request outlives both processes. Collector data never passes through the fixed block, only through the per-run DSM segment.

### 3.5 Persistent state

Event cursors (owned by the launcher) and log-file positions (owned by the logs exporter) are written to files in `$PGDATA/pg_stat_tmp/pg_argus/`, by writing a temporary file, calling `fsync`, and renaming it over the old one. The state describes one instance: on a standby, the cursors and log positions are that standby's own. `pg_basebackup` copies the directory without its files, and `pg_rewind` deletes the files that the rewound server has there, so a former primary that CNPG rewinds after a failover starts with no event cursors and no log positions. A replica built from a volume snapshot, as CNPG can do, receives a copy. Each state file therefore records the system identifier from `pg_control` and an instance identity (`POD_NAME` when set, else the host name and port). A file whose identity does not match is discarded and counted, and the instance starts as if it had no state. Files there survive a restart, a crash restart and crash recovery (section 15, P9). A write that fails is logged and counted in `argus_self_state_write_errors_total`; the process keeps the state in memory and writes it again after the next export.

## 4. Configuration

All settings are GUCs in the `pg_argus` namespace, registered with `MarkGUCPrefixReserved("pg_argus")`. They live in `postgresql.conf` or are set with `ALTER SYSTEM`. On CNPG they go in `spec.postgresql.parameters`, which accepts names with one dot. Settings marked `sighup` apply after a configuration reload; `postmaster` settings need a restart. None has the `PGC_USERSET` or `PGC_SUSET` context, so no session can change one with `SET`, and a client cannot turn telemetry off for itself. A superuser can delegate changes with `GRANT ALTER SYSTEM ON PARAMETER`.

For the exporter, a GUC that is set wins over the matching standard `OTEL_*` environment variable, which wins over the default. The environment is the postmaster's. Headers, CA and client-certificate variables from the environment are used only for a signal whose endpoint also comes from the environment: an endpoint set with a GUC never receives a token or a CA meant for another endpoint.

### 4.1 General

| GUC | Type | Default | Context | Meaning |
|---|---|---|---|---|
| `pg_argus.enabled` | bool | `on` | sighup | Stops planning and export when off. Workers stay registered. |
| `pg_argus.role` | string | `argus_monitor` | sighup | Role that collectors run as. It cannot start with `pg_`, which PostgreSQL reserves for role names. |
| `pg_argus.default_database` | string | `postgres` | sighup | Database for queries without `target_databases` (section 6.6). |
| `pg_argus.max_collectors` | int | `2` | sighup | Collectors running at the same time. |
| `pg_argus.collector_run_budget` | interval | `4s` | sighup | Time after which a collector starts no new job (section 3.3). |
| `pg_argus.application_name` | string | `pg_argus` | sighup | `application_name` of collector sessions. |
| `pg_argus.plan_interval` | interval | `30s` | sighup | How often the launcher re-plans (section 3.2). |

### 4.2 Metrics

| GUC | Type | Default | Context | Meaning |
|---|---|---|---|---|
| `pg_argus.metrics_files` | string list | empty | sighup | CNPG query files, comma separated. The last path component may be a pattern with `*`, `?` or `[...]` (`/projected/*.metrics.yaml`), expanded in name order. Later files override earlier ones on duplicate query names. |
| `pg_argus.builtin_metrics` | bool | `on` | sighup | Adds the built-in metrics of section 6.10. |
| `pg_argus.metric_prefix` | string | `argus` | sighup | First component of the names of query metrics and built-in metrics. Self-metrics keep `argus_self_` (section 10.1). Set it to `cnpg` to produce the names of CNPG Monitoring, for existing dashboards and alerts. |
| `pg_argus.default_interval` | interval | `30s` | sighup | Run interval of a query that no rule below matches. |
| `pg_argus.query_intervals` | string list | empty | sighup | `pattern=interval` rules, first match wins, patterns as in section 6.6. Example: `pg_stat_user_*=300s, backends*=15s`. |
| `pg_argus.exclude_queries` | string list | empty | sighup | Query-name patterns never run. |
| `pg_argus.exclude_metrics` | string list | empty | sighup | Metric-name patterns never exported. The patterns of this and the other `exclude_*` settings follow section 6.6, and the check of a setting refuses a malformed one. |
| `pg_argus.exclude_databases` | string list | empty | sighup | Database-name patterns never targeted. |
| `pg_argus.export_interval` | interval | `30s` | sighup | Metric export period. |

The check of a list setting refuses a value that is not valid UTF-8 and an empty element, a trailing comma included. In `pg_argus.metrics_files`, a `*`, `?` or `[` in a directory component refuses the value. A `pg_argus.query_intervals` rule is split at its last `=`.

### 4.3 Limits

| GUC | Default | Meaning |
|---|---|---|
| `pg_argus.query_timeout` | `10s` | Statement timeout per query, at least 1 ms, so that every query has one (S6). `transaction_timeout` is set to twice this value as a backstop on PostgreSQL 17 and later. |
| `pg_argus.lock_timeout` | `1s` | `lock_timeout` per query transaction. |
| `pg_argus.max_rows_per_query` | `10000` | Rows read per run. More rows give outcome `capped`, and the run exports nothing. |
| `pg_argus.max_bytes_per_query` | `16MB` | Bytes of result data read per run, counted from the raw size of each value before it is detoasted or copied. More give outcome `capped`. |
| `pg_argus.max_series_per_query` | `10000` | Series per (query, database). More give outcome `capped`. |
| `pg_argus.max_series_total` | `50000` | Series held across all queries. A result that would exceed it is rejected and counted. |
| `pg_argus.max_snapshot_bytes` | `32MB` | Bytes of series data held across all queries: label values, sample values and histograms, as the snapshot stores them. A result that would push the total over it is `capped` (section 6.9). Self-metrics are not counted. |
| `pg_argus.max_databases` | `50` | Databases a single query may target after pattern expansion. |
| `pg_argus.max_label_value_length` | `1024` | Bytes, from 1 kB to 1 GB. Longer label values drop the row (`label_too_long`). |
| `pg_argus.max_labels_per_series` | `32` | Queries with more label columns are disabled. |

All limits are `sighup` integers or intervals. CNPG Monitoring has no such limits, so a query that it exports in full can be capped here. `max_bytes_per_query` exists because the collector's memory is the server's; 16 MB is far above a typical monitoring result.

### 4.4 Events

| GUC | Type | Default | Context | Meaning |
|---|---|---|---|---|
| `pg_argus.event_files` | string list | empty | sighup | Event query files (section 7), with the same patterns. They need `pg_argus.logs_exporter = on`; without it the launcher logs a warning and plans no event query. |
| `pg_argus.event_max_lookback` | interval | `5min` | sighup | Oldest window start of an incremental query when its cursor becomes active (section 7.3). |
| `pg_argus.event_max_window` | interval | `5min` | sighup | Longest window one incremental run reads; overridable per query. |
| `pg_argus.event_max_rows` | int | `10000` | sighup | Default rows per run, overridable per query. |
| `pg_argus.event_max_pending_bytes` | int (bytes) | `32MB` | sighup | Event data held in the launcher, in encoded OTLP bytes: records waiting for export plus the room reserved by running event jobs (section 7.3). |
| `pg_argus.event_max_bytes_per_run` | int (bytes) | `8MB` | sighup | Encoded OTLP bytes one event job may produce per run. A value above `event_max_pending_bytes` is lowered to that, with a warning. |
| `pg_argus.event_export_interval` | interval | `1s` | sighup | Longest wait before a partial event batch is handed to the logs exporter. A full batch is handed over as soon as the slot is free. |

### 4.5 Logs exporter and server logs

| GUC | Type | Default | Context | Meaning |
|---|---|---|---|---|
| `pg_argus.logs_exporter` | bool | `off` | postmaster | Registers the logs exporter, needed for events and server logs. |
| `pg_argus.server_logs` | bool | `off` | sighup | Makes the logs exporter read and send server logs (section 8). |
| `pg_argus.server_logs_max_lookback` | interval | `10min` | sighup | Oldest record sent when reading starts without a valid saved position (section 8.2). |
| `pg_argus.log_min_severity` | enum | `debug` | sighup | Lowest `error_severity` shipped, in `log_min_messages` order (section 8.4). The default ships everything the server writes. |
| `pg_argus.log_exclude_fields` | string list | empty | sighup | Record fields removed before export, for example `query,detail,internal_query`. |
| `pg_argus.log_batch_max_records` | int | `512` | sighup | Records per request, for events and server logs. |
| `pg_argus.log_batch_max_delay` | interval | `1s` | sighup | Longest wait before a partial batch is sent. |
| `pg_argus.otlp_blocked_retry` | interval | `60s` | sighup | Wait before a logs export blocked by a configuration error is tried again (section 9.3). |
| `pg_argus.shutdown_flush_timeout` | interval | `1s` | sighup | Longest last send of server log records after SIGTERM (S3). |

### 4.6 Export

| GUC | Environment fallback | Default | Meaning |
|---|---|---|---|
| `pg_argus.otlp_endpoint` | `OTEL_EXPORTER_OTLP_ENDPOINT` | empty (export off) | Base URL. `/v1/metrics` and `/v1/logs` are appended. |
| `pg_argus.otlp_metrics_endpoint` | `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | empty | Full metrics URL, used as is. |
| `pg_argus.otlp_logs_endpoint` | `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | empty | Full logs URL, used as is. |
| `pg_argus.otlp_headers_file` | `OTEL_EXPORTER_OTLP_HEADERS` (value, not file) | empty | File with `key=value` pairs, comma separated, percent-encoded values. Read at every export. |
| `pg_argus.otlp_compression` | `OTEL_EXPORTER_OTLP_COMPRESSION` | `gzip` | `gzip` or `none`. |
| `pg_argus.otlp_timeout` | `OTEL_EXPORTER_OTLP_TIMEOUT` | the lower of 10 s and half of `pg_argus.export_interval` | Per attempt, for all signals. |
| `pg_argus.otlp_ca_file` | `OTEL_EXPORTER_OTLP_CERTIFICATE` | system roots | Extra CA bundle. |
| `pg_argus.otlp_client_cert_file`, `pg_argus.otlp_client_key_file` | `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE`, `..._CLIENT_KEY` | empty | Client certificate. |
| `pg_argus.otlp_tls_server_name` | none | host of the URL | Name checked in the server certificate. |
| `pg_argus.otlp_tls_min_version` | none | `1.2` | `1.2` or `1.3`. |
| `pg_argus.otlp_max_points_per_request` | none | `2000` | Larger metric exports are split. |
| `pg_argus.otlp_max_request_bytes` | none | `16MB` | Uncompressed size cap per request. |
| `pg_argus.service_name` | `OTEL_SERVICE_NAME` | see section 9.6 | `service.name`. |
| `pg_argus.resource_attributes` | `OTEL_RESOURCE_ATTRIBUTES` | empty | Extra resource attributes, `key=value` comma separated. |

The headers file and `OTEL_EXPORTER_OTLP_HEADERS` follow the same rules. Blanks around a name and a value are trimmed, a repeated name sends every pair in order, and a list that is empty or holds only blanks gives no header. One bad element refuses the whole list: an empty element (a trailing comma included), one without `=`, an empty name or one that is not an HTTP token (RFC 9110, section 5.6.2), a bad percent escape, a value that is not UTF-8 or holds a control character once decoded, and a name that the client sets itself, in any case: `Content-Type`, `Content-Encoding`, `Content-Length`, `Host`, `Transfer-Encoding`, `Connection`, `User-Agent`, `Expect`, `Accept-Encoding`, `TE`, `Trailer`, `Upgrade`, `Keep-Alive` and `Proxy-Connection`. A user `Content-Length` or `Transfer-Encoding` would break the framing of the request, and a control character in a value would let it end the header line. The error names the element by its number and never shows a value.

`OTEL_SDK_DISABLED=true` makes pg_argus ignore the endpoint variables of the environment, so a signal is exported only when its endpoint is set with `pg_argus.otlp_endpoint` or the signal's endpoint GUC. When `OTEL_EXPORTER_OTLP_PROTOCOL`, or the signal's `..._METRICS_PROTOCOL` or `..._LOGS_PROTOCOL`, is set to anything other than `http/protobuf`, the endpoint from the environment is ignored for that signal and a warning is logged, so pg_argus never sends OTLP/HTTP to a gRPC port. A signal's `..._PROTOCOL` variable takes precedence over `OTEL_EXPORTER_OTLP_PROTOCOL`, as in the OpenTelemetry SDKs. The headers, compression, timeout, CA and client certificate are read only from the generic `OTEL_EXPORTER_OTLP_*` variables. On CNPG, recognised by `POD_NAME`, `NAMESPACE` and `CLUSTER_NAME` all being set, the endpoint variables are ignored: the postmaster inherits the pod's environment, where they configure CNPG's own log export, and export starts only when `pg_argus.otlp_endpoint` or a signal's endpoint GUC is set. An endpoint with user information, a query or a fragment is rejected, so credentials come only from the headers file or from `OTEL_EXPORTER_OTLP_HEADERS`.

## 5. Query file formats

pg_argus reads two kinds of YAML files: metric files in the CNPG format, unchanged, and event files in a pg_argus format that reuses the CNPG query keys. They are kept apart because every top-level key of a CNPG file is a query name, and CNPG would read an event query as a broken metric query.

Files are decoded as CNPG's Go decoder (`go.yaml.in/yaml/v4`) does, with unknown keys ignored: `yes`, `on` and `y` are booleans, also when quoted, while a quoted `"true"` is an error; numbers and booleans are accepted where text is expected, a key repeated in a mapping that is read is an error (a repeat inside an unknown key is not, and null keys are ignored), `!!binary` text is decoded, and only the first document of a stream is read. A `%YAML` directive other than 1.1, an unknown directive, or content after the first document that does not start a new one makes the file invalid, as in CNPG. pg_argus also refuses some files that CNPG accepts: UTF-16, invalid UTF-8 or a control character anywhere in the file (CNPG reads no further than the start of the second document), a `%YAML` directive other than 1.1 before the second document, an unknown directive before a later document that the reader reaches, a noncharacter such as U+FFFE, and `!!binary` text that is not UTF-8. Nesting is limited to 255 levels, block and flow together and after aliases are expanded, and a document may have 100 000 nodes in all, counting those that its aliases expand to, 16 MiB of text from aliases, and 1 MiB of tags in their resolved form. Beyond those limits, some files differ from CNPG (appendix D lists the rarer forms): pg_argus refuses an implicit key, plain or quoted, whose `:` comes after 1024 characters, a block scalar that opens with a blank line and continues with a `#` line indented more than its parent, and a tab as indentation inside a flow collection. CNPG refuses a file whose aliases make up more than 99 % of its nodes even below 100 000. Whoever can write a query file can run SQL as `pg_argus.role`, so files are checked before they are read. pg_argus resolves symbolic links (CNPG's projected files are reached through `..data` links), then refuses a file whose owner is neither the server's OS user nor root, or that the group or other users can write, and applies the same test to the directory that holds it. Parent directories are not tested: CNPG's `/projected` has mode 1777, while the directory that holds the files belongs to root with mode 0755 and the files have mode 0644. The checks use the open descriptors (`fstat` of the directory, then `openat` with `O_NOFOLLOW` and `O_NONBLOCK`, and `fstat` of the file), so the file read is the file checked. The type is tested on the open descriptor, so a device file under a query-file name is opened, with whatever effect opening it has, before it is refused. Anything but a regular file is refused, and so is a file larger than 1 MiB. The reader reads at most 1 MiB and one byte, so a file that grows after the `fstat` is refused too. The query files together, metric and event files, may hold 16 MiB: taken in the order the settings list them, metric files first, a file that would take the total of the files in use past 16 MiB is refused. The total is counted when each file is read, so a file in use that grows later can keep the total above 16 MiB until it is read again. A refused file is handled as one that cannot be read (section 6.5): it is logged, counted in `argus_self_config_loads_total{outcome="error"}`, and its last good version stays. The files named by the `pg_argus.otlp_*_file` settings, or by the variables that replace them, and those of `SSL_CERT_FILE` and `SSL_CERT_DIR`, with the rule of section 9.4 for directory entries, are read by the same reader: opened with `O_NONBLOCK`, and refused when they are not regular files or are larger than 1 MiB, so that a FIFO cannot hold up an exporter. The owner and mode tests are for query files only.

## 6. Metrics

### 6.1 Query keys

| Key | Meaning in pg_argus |
|---|---|
| `query` | SQL text. An empty query disables the entry. |
| `metrics` | List of single-entry maps, column name to column mapping (6.2). |
| `name` | Overrides the query key in metric names. |
| `primary`, `master` | Run only while the server is not in recovery. `master` is the deprecated alias. |
| `runonserver` | Semantic-version range (for example `>=17.0.0`) checked against the version CNPG builds from `server_version_num`: `n / 10000`, `(n / 100) % 100`, `n % 100`, so 18.7 (180007) is `18.0.7`. An invalid range disables the query. |
| `target_databases` | Databases to run in (6.6). Without it the query runs in the default database. |
| `predicate_query` | SQL whose first row's first column decides whether the query runs. Runs first, in the same transaction and database. The value is read as CNPG reads it, with Go's `driver.Bool` rules: a boolean, the integers 0 and 1, or the text forms `1`, `t`, `T`, `true`, `TRUE`, `True`, `0`, `f`, `F`, `false`, `FALSE`, `False`. False, NULL or no row skips the query with outcome `ok` and no samples; any other value is an `error`. A predicate that returns more than one column is an error in CNPG; pg_argus reads the first. |
| `cache_seconds` | Ignored, whatever its value. CNPG does not use it either, but refuses a file where it is not an unsigned integer. `pg_argus.query_intervals` sets the interval of a query. |

### 6.2 Column mappings

| Key | Meaning |
|---|---|
| `usage` | One of `LABEL`, `COUNTER`, `GAUGE`, `HISTOGRAM`, `MAPPEDMETRIC`, `DURATION`, `DISCARD`. Case sensitive. An unknown or missing usage leaves the column unmapped, with a warning. |
| `description` | Metric description. |
| `metric_mapping`, `metrics_mapping` | Text-to-number map for `MAPPEDMETRIC`. CNPG's code reads `metric_mapping` and its documentation names `metrics_mapping`; both are accepted, and `metric_mapping` wins when both are set. A `metrics_mapping` that cannot be read as a map of numbers is ignored with a warning, since CNPG does not read the key. Numbers are correctly rounded, as in section 6.3. |
| `pg_version` | Ignored, as in CNPG, which parses the key and never uses it: the column is mapped on every server. |
| `name` | Overrides the column name in the metric name. |

The result must have exactly as many columns as the mapping, as CNPG requires; otherwise the run fails with outcome `error`. CNPG logs a warning there and reports no error, so `<prefix>_last_error` is 1 in pg_argus and 0 in CNPG.

### 6.3 Names and instruments

A value column produces the metric `<prefix>_<name or key>_<name or column>`. `DURATION` adds `_milliseconds`. Label columns become attributes of every metric of the row, in YAML order (a name that is empty, repeated, not UTF-8 or starts with `__` gives the query no metric), and each label takes the value of the result column with its name. CNPG pairs them by position, so a result whose label columns come in another order than the mapping has its values swapped there. A query whose metric names start with `argus_self_` is disabled, because that namespace belongs to self-metrics.

| Usage | OTLP data | Value conversion (as CNPG) |
|---|---|---|
| `COUNTER` | Sum, monotonic, cumulative | Numbers as is; text parsed as float (correctly rounded, where Go is wrong by a power of ten beyond 800 digits); `timestamp` as Unix seconds; booleans 1 or 0; NULL becomes NaN. |
| `GAUGE` | Gauge | Same as `COUNTER`. |
| `HISTOGRAM` | Histogram, explicit bounds, cumulative | The column holds the bounds (`float8[]`), `<column>_bucket` the counts (`int8[]`), and `<column>_sum` and `<column>_count` the totals. The three extra columns count in the mapping, so the result must have them. A bound without a count is ignored, a repeated bound keeps its last count, negative bucket counts become 0. Empty arrays (`{}` and `{{}}`) give a histogram with the overflow bucket only. A NULL count is 0 and a NULL sum is NaN. A NULL, malformed or multi-dimensional array, a NaN anywhere in the bounds, bucket counts that add up to more than 2^64 - 1, a sum or count column that the result lacks, a sum or count that cannot be converted, a count that is NaN, infinite or above 2^64 - 1, a count below zero after its fraction is cut off, or more than 512 elements in the bounds array drops the histogram (`conversion`) and leaves the other metrics of the row. |
| `MAPPEDMETRIC` | Gauge | The text value looked up in the mapping. Unmapped text drops the sample (`conversion`). |
| `DURATION` | Gauge | Text in Go duration syntax (`1h2m3.5s`) converted to whole milliseconds. `-1` and unparsable text drop the sample. |
| `LABEL` | Attribute | Text as is; integers in decimal; floats in Go's `%v` format, which uses an exponent for large values (`1e+06`); `timestamp` as Unix seconds; booleans `true` or `false`; NULL as the empty string. |
| `DISCARD` | none | Ignored. |

Text values are converted from the database encoding to UTF-8 with PostgreSQL's conversion functions. In a `SQL_ASCII` database, where no conversion exists, invalid UTF-8 sequences are replaced with U+FFFD and counted. A row whose label value cannot be converted is dropped (`label`). Of a series that repeats within a run, the first row is kept and the others are dropped (`duplicate`), and the same holds for a value column that the result repeats. A repeated label column drops the row (`label`). When two (query, database) entries of the snapshot produce the same series, the first in (query, database) order is exported and the others are counted as `duplicate`. When a metric name appears with two instrument kinds, the points of the later kind are dropped the same way, except that the launcher's built-ins and self-metrics always keep their kind (section 6.10). The winners are fixed for the duration of an export: they are those of the snapshot when its first request was built. No series and no metric name with a second kind is sent in their place. A winner that stops being exported before it is sent is missing from that export, and the next one has the new winner. A series that appears during an export is added to it while the records of what was added, metric names included, stay below the share of `pg_argus.max_series_total` left to queries (section 6.9), with up to one request more; a series above that waits for the next export.

CNPG histogram counts are cumulative per upper bound, as in Prometheus, while OTLP wants one count per bucket plus an overflow bucket. pg_argus converts them: an explicit `+Inf` bound is removed, each bucket count is the difference between consecutive cumulative counts, and the overflow bucket is `<column>_count` minus the last cumulative count. Differences that would be negative are set to 0. OTLP requires the count to equal the sum of the buckets, so when `<column>_count` is lower than that sum, the sum is sent as the count.

`pg_argus.exclude_metrics` removes the matching value columns from a query's definition, which changes its fingerprint. An excluded column still counts in the column rule of section 6.2. A query whose value columns are all excluded is skipped.

### 6.4 Start times and resets

Gauges have no start time. The observation time of a sample is the start time of the run that produced it. For a counter or histogram series, the start time is the observation time of its first sample. When a new value is lower than the last one that is not NaN (the histogram count for histograms), the start time moves to the observation just before, whatever its value, which is the OpenTelemetry reset rule. A failed run stops exporting that query's series but keeps their start times. A series that a successful run does not produce loses its start time. A reload that changes a query's fingerprint starts its series fresh.

### 6.5 Reloading query files

A new, changed or removed query takes effect without a restart. The launcher finds changed files at each planning round, or at once after a SIGHUP. It reads a changed file when a second check one second later finds the same status, so that a file still being written is left for the next round. The launcher calls `fstat` before and after it reads the file. The status before the read must equal that of both checks, and the one after it must equal the one before; otherwise the launcher discards what it read and leaves the file for the next round. The recorded status is the one from before the read. Editors and scripts should write a new file and rename it over the old one.

The state of a file decides what happens to its queries:

| File | Effect |
|---|---|
| Parses | Its queries replace the previous version's |
| Does not parse, cannot be read, or fails the permission checks of section 5 | The last good version stays active |
| Listed by exact name but missing | The last good version stays active |
| Removed from the setting | Its queries are removed |
| No longer matched by a pattern | Its queries are removed once it is missing at two planning rounds at least 5 s apart |

The second and third cases are logged once, each attempt is counted in `argus_self_config_loads_total{outcome="error"}`, and a file in the second case is tried again at every round, so a repaired permission or a passing read error needs no further change to the file. A pattern whose directory cannot be read keeps the files it matched before. A file that is kept although it is missing loses to any file that exists, whatever their order, so a rename takes effect with the new name. A file reached both by an exact entry and by a pattern keeps the place of the first of them in the list, and that entry's rule for a missing file. The status has no device number, so a file replaced by one on another file system with the same inode, size, times, owner and mode is not seen as changed. A query of the kept file that loses in this way is not counted in `argus_self_config_duplicate_queries_total`. Files that a round reloads take effect with the first planning round that succeeds: a round that fails after step 1 of section 3.2 keeps the last plan, and its jobs keep the query versions of that plan. The last good version lives in the launcher's memory: after a launcher restart, a broken or missing file contributes no query until it is fixed. CNPG Monitoring drops the queries of a file that does not parse.

Each query has a fingerprint: SHA-256 over a canonical encoding (fixed field order, columns in YAML order, `metric_mapping` sorted by key, a tag and a length before every field) of its namespace, SQL, predicate, primary flag and column mappings, and for an event query all keys of the `event` block except `interval`. Other scheduling settings and target databases are not part of it. Each fingerprint also identifies a version of the query, and every job, window and queued batch carries the version it came from. The launcher compares fingerprints query by query:

| Query | Effect |
|---|---|
| Same fingerprint | Samples, start times and schedule are kept, and a run in progress counts. A query disabled by an error (sections 7.3 and 7.4) is enabled again when its file changes |
| New | Runs once right after the reload, then at its normal ticks |
| Changed | Its samples and start times are dropped at the reload, results of the older version that arrive later are discarded, and it runs once right after the reload, or as soon as the older version's run ends |
| Removed | Its samples are dropped, and results that arrive later are discarded |

Runs started by a reload go through the same `pg_argus.max_collectors` queue as the others, one collector per database. A query that parses but fails in SQL replaces the working version and ends as `error`: keeping the old SQL would hide the mistake. The rules hold for event files too. A changed event query keeps its cursor, which belongs to its name and database. Rows of the older version that still wait for export are discarded and their reserved room is released; a batch of it that is already with the exporter is left to finish, and its acceptance does not move the cursor. The new version's first run starts when that batch has ended, and reads the window again. A removed query's rows are discarded in the same way.

With the defaults, a new query on a self-managed server is exported within about 60 s of the file change, or about 30 s with a SIGHUP, plus the time its first run waits and takes. A lock on a shared catalog that outlasts the timeout of a planning round makes the rounds fail (section 3.2) and delays the query until the first round that succeeds. On CNPG the kubelet adds about a minute (section 11.2).

### 6.6 Placement

Without `target_databases`, a query runs in `pg_argus.default_database`. CNPG uses the application database from the `Cluster` bootstrap section (`recovery.database`, then `pg_basebackup.database`, then `initdb.database`, which defaults to `app`) and falls back to `postgres`. An extension cannot read the `Cluster`, and no environment variable in the CNPG instance pod carries that name, so on CNPG the setting must name the application database (section 11.2). pg_argus does not guess: picking "the only non-`postgres` database" would silently move metrics the day a second database is created.

`target_databases` entries are names or patterns. An entry containing `*`, `?` or `[` is a pattern, matched with the semantics of Go's `path.Match`, which CNPG uses: `*` matches any run of characters except `/`, `?` one character except `/`, `[...]` a class with `^` for negation, and `\` escapes. A malformed pattern matches no database, as in CNPG, and is not logged. Patterns match the databases from the planning round (section 3.2). An exact name is targeted even when the database is a template, as the CNPG page documents for `template1`, provided it is valid, allows connections and grants CONNECT. Databases whose names are not valid UTF-8 are never targeted, because OTLP strings must be UTF-8. Targets are taken in name order, excluded databases are skipped without counting, and a query runs in at most `pg_argus.max_databases` databases; planning creates no job for the others and logs them.

A query that reads cluster-wide relations (`pg_stat_activity`, `pg_stat_replication`, `pg_settings`, `pg_database`, `pg_replication_slots` and the other shared views) and targets more than one database gets a load warning: each database would report the same rows.

When the default database does not exist, does not allow connections, or the role lacks CONNECT on it, planning creates no job for it, logs the condition once, and starts no collector there. A database whose `datacl` is stored out of line is handled as in section 3.2, also when a query names it.

### 6.7 Scheduling

Each query's interval comes from the first matching `pg_argus.query_intervals` rule, else `pg_argus.default_interval`.

Runs are scheduled per database. Each database has a phase, `hash(database name) mod interval`, computed for every distinct interval among its jobs. At each tick the launcher starts one collector that runs every job of that database due at that moment; jobs due within one second of each other share the run. When one interval divides another (15 s and 30 s, 30 s and 300 s), the larger interval's ticks fall on the smaller one's, so such a database gets one collector start per tick of its shortest interval. Ticks are counted on the monotonic clock (section 3.4) from its zero. The phase depends only on the name, so a restart of the server keeps it while a reboot of the host shifts the ticks, and different databases spread over the interval. The first run of a new or changed query is outside this schedule (section 6.5).

At most `pg_argus.max_collectors` collectors run at once; further starts wait in arrival order. A job whose previous run has not finished, or whose run has waited for a slot longer than its interval, is skipped with outcome `skipped`. A job that waits for a slot and comes due again is skipped twice for that one stall: `in_progress` at its tick, and `no_slot` once its wait exceeds its interval.

### 6.8 Execution

Each job runs in its own read-only transaction:

1. call `SetCurrentStatementStartTimestamp()`, so that `now()` and `statement_timestamp()` are the job's start rather than the collector's, report the query's name with `pgstat_report_activity(STATE_RUNNING, ...)`, which takes `query_start` from that timestamp, start a transaction, set `transaction_read_only` for it, and open a GUC nesting level with `NewGUCNestLevel()`, so that step 6 leaves the transaction read-only up to its commit;
2. unless the query reads `pg_settings` or `pg_show_all_settings`, transaction-local settings: `lock_timeout`, `jit = off`, `max_parallel_workers_per_gather = 0`, and on PostgreSQL 17 and later `transaction_timeout` at twice the query timeout. PostgreSQL arms the transaction timer at transaction start whenever the server's `transaction_timeout` is not zero, and a later `SET LOCAL` does not re-arm a running timer, so the collector sets it to 0 first and then to twice the query timeout;
3. `search_path` pinned to `pg_catalog, public, pg_temp`, as CNPG does for custom queries, and the security context switched with `SetUserIdAndSecContext(role, SECURITY_RESTRICTED_OPERATION)`, which makes `SET ROLE`, `SET SESSION AUTHORIZATION` and `set_config('role', ...)` fail inside the job;
4. the predicate, if any;
5. the query, through an SPI cursor fetched in batches of 1 000 rows. The collector converts each batch and frees it before it fetches the next, and stops with outcome `capped` as soon as `max_rows_per_query`, `max_bytes_per_query` or `max_series_per_query` is passed. A label value whose raw size exceeds `max_label_value_length` is rejected before it is detoasted;
6. undo every setting changed since step 1 with `AtEOXact_GUC(false, level)`, restore the original security context, and commit. Then, outside the transaction, release the session-level advisory locks with `LockReleaseAll(USER_LOCKMETHOD, true)`, as `DISCARD ALL` does (`discard.c:74`, 75 on 19); the same call follows the abort of a failed job;
7. report `STATE_IDLE` with `pgstat_report_activity`, then send the buffered result and the end marker. The wait on the result queue therefore does not count as a running query. After a failed job the state is reported in the same way, before its end marker is sent.

The collector runs SPI (`SPI_prepare`, `SPI_cursor_open`, `SPI_cursor_fetch`) with `read_only` false. With `read_only` true, SPI refuses every utility statement (`spi.c:1759-1763`), so a CNPG query written as `SHOW` would fail although CNPG runs it. The transaction is read-only either way: writes and `nextval()` fail with "cannot execute ... in a read-only transaction", and statements that return no rows, such as `SET` and `RESET`, cannot be opened as a cursor. The collector's own calls assign no transaction ID. A query can still assign one on a primary, because a read-only transaction allows `txid_current()` and `pg_current_xact_id()`, which assign one when the transaction has none (`xid8funcs.c:342-344` on 18.7, 343-345 on 19.0), and `pg_notify()`, whose commit assigns one (`async.c:903` on 18.7, 1277 on 19.0). On a standby these calls fail with an `ERROR` (`async.c:572` on 18.7, 877 on 19.0), and the job ends as `error`. pgrx's `SpiClient` passes `read_only` true until the transaction has an XID (`pgrx/src/spi.rs:239-248`). Its `update` and `*_cursor_mut` methods assign one (`spi.rs:254-263`; `spi/client.rs:95, 166, 180`), which costs a commit record per job and fails on a hot standby with "cannot assign TransactionIds during recovery". A statement made with `prepare_mut` and run with `open_cursor` gets `read_only` false without an XID (`spi/query.rs:350-382`), but `SpiCursor` and `SpiClient` call PostgreSQL in `Drop` (`spi/cursor.rs:108-115`; `spi/client.rs:200-208`), and an `ERROR` there during unwinding aborts the process (S1). They also keep every batch until the SPI session ends. pg_argus therefore calls SPI through `pg_sys` only, as the prototype did, and frees each batch with `SPI_freetuptable`.

Step 6 is needed because a query can change a setting for the rest of the session with `set_config(name, value, false)`, and the next job of the run would inherit it. The restricted security context blocks only the role settings; the nesting level undoes the others. Neither it nor the commit releases a session-level advisory lock, which the next job would find held. A job whose error came from step 6 ends the collector with exit code 1, because what the abort then does depends on where step 6 failed. VACUUM, ANALYZE and `REFRESH MATERIALIZED VIEW` run user code with the same pattern: restricted security context, GUC nesting level, rollback of the level afterwards (`vacuum.c:2286-2324`).

The statement timeout is a timer, not the `statement_timeout` setting. PostgreSQL arms `statement_timeout` only for client protocol messages, so SPI in a background worker would run without one. The collector arms `STATEMENT_TIMEOUT` with `enable_timeout_after` around the predicate and the query, and disarms it afterwards. The timer raises a normal cancel `ERROR` (SQLSTATE 57014), which the collector catches. Because the timer is not a GUC, `pg_settings` still shows the server's `statement_timeout`. Queries that read the settings views skip step 2 for the same reason, so they report the server's values. A query reads them when its SQL contains `pg_settings` or `pg_show_all_settings`, in any case.

A job ends with one of these outcomes:

| Outcome | When |
|---|---|
| `ok` | Committed, samples sent. Also a false predicate. |
| `error` | SQL error, column mismatch, or collector exit before the end marker. |
| `timeout` | SQLSTATE 57014 or 55P03. |
| `capped` | More than `max_rows_per_query` rows, `max_bytes_per_query` bytes or `max_series_per_query` series. Nothing is exported for this run. |
| `denied` | SQLSTATE 42501, or a collector that exits before it connects to a database kept without the CONNECT check (section 3.2). |
| `skipped` | Previous run still in progress, no worker slot in time, `run budget`, `export pending` (events), or a superuser session role found by the collector. The reason is counted in `argus_self_query_skips_total`. Jobs that planning did not create (database unavailable, excluded, primary-only on a standby, `runonserver` not matching, past the self-metric share of section 6.9) have no run and no outcome. |

### 6.9 Snapshot and limits

The launcher keeps one snapshot entry per (query, database): the samples of the last successful run, their start-time state, and their share of `max_series_total`. The export reads the snapshot; it does not run queries.

| Run result | Effect on the entry |
|---|---|
| `ok` | Replaced atomically by the new samples. |
| `ok`, but the new samples would push the total over `max_series_total` or `max_snapshot_bytes` | Outcome becomes `capped`; the entry stops being exported. A result no larger than what the entry holds never pushes a total over, so a limit lowered below what is held is reached as the entries shrink. |
| `capped`, `error`, `timeout`, `denied` | The entry stops being exported. |
| `skipped` because no worker slot was free in time, or because the role is a superuser | The entry stops being exported. |
| `skipped` because the previous run is still going, or `run budget` | No change. |

An entry that stops being exported keeps its start times and its share of `max_series_total` until its next successful run, so a short failure does not reset counters. Entries of queries or databases that are no longer planned (removed, disabled, excluded, `runonserver` no longer matching, primary-only on a standby, database gone) are deleted at the next planning round.

Limits are checked before allocation. The collector reads at most one batch beyond `max_rows_per_query` and counts value sizes before it copies them. Past `max_series_per_query` it stops storing samples but keeps counting the series the remaining rows would produce, up to the row or byte cap, and reports that count as `argus_self_query_capped_series`. It remembers no series past the limit, so the count is an upper bound when those rows repeat a series. The launcher decodes and applies one result at a time, and the others wait in their queues. `shm_mq` copies a message that wraps its ring, or is larger than it, into a buffer of the receiving handle, sized to the next power of two and kept until the run ends, so each active run can also hold up to twice its largest message. Each job's result is one queue message, bounded only by `max_bytes_per_query` and `max_series_per_query`. It checks `max_series_total` before it copies a result into the snapshot. Self-metrics with `query` and `database` attributes count too: planning reserves room for them for each job, so they are never rejected. Planning takes jobs in query-name order, then database-name order, and stops adding jobs once the room reserved for their self-metrics reaches a quarter of `max_series_total`; the jobs left out have no run and are logged. The self-metrics of a job that is no longer planned are deleted at that round, like its snapshot entry.

When planning finds that `pg_argus.role` is a superuser, it plans no job, drops every snapshot entry except the self-metrics, reports `argus_self_check{check="superuser"}` as 1, stops reporting `<prefix>_collector_up`, and logs the condition once. Planning resumes when a later round finds the role acceptable.

### 6.10 Built-in metrics

With `pg_argus.builtin_metrics = on`, pg_argus adds the portable part of CNPG's `cnpg_collector_*` set. Names use `pg_argus.metric_prefix`. As in CNPG, all are gauges except `collections_total` and `collection_errors_total`, which are counters.

| Metric | Source | Runs in |
|---|---|---|
| `<prefix>_collector_up{cluster}` | 1 when the last planning round succeeded, else 0. Not reported while `pg_argus.role` is a superuser. `cluster` as below. | launcher |
| `<prefix>_collector_postgres_version{full, cluster}` | The value is the number `major.minor` (18.7 for 18.7), which CNPG computes as major plus patch; `full` is the same text; `cluster` comes from `CLUSTER_NAME`, else the `cluster_name` setting. As in CNPG, the value is the text `major.minor` parsed as a float, so 18.10 is reported as 18.1 while `full` stays `18.10`. | launcher |
| `<prefix>_collector_lo_pages{datname}` | `pg_largeobject` pages | every database (`*`) |
| `<prefix>_collector_pg_wal{value=count,size,min,max,keep,slots_max}` | `pg_ls_waldir()` files whose whole name matches `^[0-9A-F]{24}$`, and WAL settings | default database |
| `<prefix>_collector_pg_wal_archive_status{value=ready,done}` | `pg_ls_archive_statusdir()` | default database |
| `<prefix>_collector_wal_records`, `_wal_fpi`, `_wal_bytes`, `_wal_buffers_full` `{stats_reset}` | `pg_stat_wal`, server 14 or later | default database |
| `<prefix>_collector_wal_write`, `_wal_sync`, `_wal_write_time`, `_wal_sync_time` `{stats_reset}` | `pg_stat_wal`, servers 14 to 17 (these columns moved to `pg_stat_io` in 18) | default database |
| `<prefix>_collector_sync_replicas{value=observed}` | Standbys in `pg_stat_replication` with `sync_state` `sync` or `quorum`; -1 when that run fails | default database, primary only |
| `<prefix>_collector_collections_total`, `_collection_errors_total{collector}`, `_last_collection_error`, `_collection_duration_seconds{collector}` | the launcher's planning rounds | launcher |
| `<prefix>_last_error` | 1 when the last run of any planned metric query ended as `error`, `timeout` or `denied`, else 0 | launcher |

The SQL built-ins ship as an embedded CNPG-format file and go through the same engine as user queries. Their SQL reproduces the Go computations of the target commit. Before CNPG 1.31, `sync_replicas{value="observed"}` was the number in `synchronous_standby_names`, so on an older CNPG the two exporters report different values for it. A built-in computed by the launcher wins over a query series with the same name and attributes; the query series is counted as `duplicate`. pg_argus reports one `collector` value, `Collect.up`, in `collection_errors_total` and `collection_duration_seconds`, and `collections_total` counts the launcher's planning rounds, whereas CNPG counts the scrapes of its endpoint.

## 7. Events: query rows as log records

### 7.1 File format

```yaml
long_transactions:
  query: |
    SELECT pid, datname, usename, application_name, state,
           EXTRACT(EPOCH FROM pg_catalog.now() OPERATOR(pg_catalog.-) xact_start) AS xact_seconds
    FROM pg_catalog.pg_stat_activity
    WHERE xact_start < pg_catalog.now() OPERATOR(pg_catalog.-) interval '5 minutes'
  event:
    name: db.server.long_transaction
    interval: 60s

extension_samples:
  target_databases: [postgres]
  predicate_query: |
    SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'my_sampler')
  query: |
    SELECT sample_time, pid, dbname, wait_event_type, wait_event
    FROM my_sampler.history($1, $2)
  event:
    mode: incremental
    name: db.server.wait_sample
    timestamp_column: sample_time
    window_lag: 3s
    max_rows: 50000
```

`my_sampler` stands for any extension or table whose rows carry a timestamp; the query only has to return the rows of the window. The query-level keys `query`, `name`, `primary`, `master`, `runonserver`, `target_databases` and `predicate_query` mean what they mean in section 6.1. The `event` block is required:

| Key | Default | Meaning |
|---|---|---|
| `name` | required | OTLP `LogRecord.event_name`. |
| `mode` | `snapshot` | `snapshot` or `incremental`. |
| `interval` | `pg_argus.default_interval` | Run interval. |
| `timestamp_column` | run time (snapshot), required (incremental) | Column holding the record time, `timestamptz`. |
| `body_column` | none | Column whose text becomes the record body. |
| `severity` | `INFO` | Fixed severity: a PostgreSQL level name or an OTLP number from 1 to 24. |
| `severity_column` | none | Column holding a level name or number, overriding `severity`. |
| `window_lag` | `0s` | Incremental only: how far behind `now()` the window ends, for sources that write late. |
| `max_window` | `pg_argus.event_max_window` | Incremental only: longest window one run reads. |
| `max_rows` | `pg_argus.event_max_rows` | Rows per run, at most 100 000. The byte budget of a run is `pg_argus.event_max_bytes_per_run`, counted on the encoded log records. |
| `exclude_columns` | empty | Columns not exported. |

### 7.2 Snapshot mode

Every run exports every row. Records repeat across runs by design: each one is an observation at its run time. Use it for current-state data such as long transactions, blocked sessions or replication slots over a size.

A snapshot run that passes `max_rows` or `event_max_bytes_per_run` ends as `capped` and exports nothing, as a metric run does: part of a snapshot would look like the whole state.

### 7.3 Incremental mode

Incremental mode exports each row of an accumulating source once. The source can be a function or view of any extension, an audit table, or any other table with a timestamp.

- The query receives the window as `$1` (start) and `$2` (end), passed to SPI with type `timestamptz`. The window is `[cursor, min(statement_timestamp() - window_lag, cursor + max_window))`, so a backlog is read one bounded window per run. A window that is empty, because its end is not after its start, runs no SQL and is counted as `skipped` with reason `empty window`. Sources without window parameters filter with `WHERE ts >= $1 AND ts < $2`.
- Collectors encode event rows into OTLP log records themselves, so budgets count the bytes that will be queued. Before it starts a run that contains event jobs, the launcher reserves `pg_argus.event_max_bytes_per_run` per event job under `pg_argus.event_max_pending_bytes`, and it releases what the jobs did not use when the results arrive. A job whose previous window is still waiting for export is not started this tick (`skipped`, reason `export pending`). A job that cannot reserve its room waits for it: waiting jobs are served in turn by (query, database), scheduled runs before catch-up runs, and a job that has waited longer than its interval is skipped with the same reason. Concurrent collectors therefore never exceed the cap, and one query cannot keep the others out.
- The collector runs `SELECT * FROM (<query>) AS argus_q WHERE (<timestamp_column> >= $1 AND <timestamp_column> < $2) OR <timestamp_column> IS NULL ORDER BY <timestamp_column> NULLS LAST LIMIT <max_rows + 1>`, with schema-qualified operators and the column name quoted, after stripping trailing semicolons. A query that ignores the parameters therefore cannot move the cursor. Rows without a timestamp are not exported; they come last, so they cut nothing, and they are counted in `argus_self_event_rows_dropped_total{reason="null_timestamp"}`. A query that cannot be wrapped this way fails with outcome `error` and is disabled until its file changes.
- When more than `max_rows` rows come back, or the rows read pass the byte budget, the run keeps the rows up to the last complete timestamp group within both limits. It moves the window end to the timestamp of the first row it does not keep, so the next run starts with that group and repeats nothing. Samplers usually stamp a whole sampling round with one timestamp, which is why the cut falls between groups. If one group alone exceeds `max_rows` or the byte budget, the rows that fit are kept, the rest of the group is dropped, and the window end moves to the group's timestamp plus one microsecond, the resolution of `timestamptz`. Only these fixed per-run limits can drop rows; the room left in the export queue never does, because a job starts only with its full budget reserved. The number of dropped rows is unknown because of the `LIMIT`, so each such cut is counted once in `argus_self_event_group_overflows_total`.
- A run that leaves rows behind, because it stopped at `max_rows` or the byte budget or because `max_window` ended before the present, is due again as soon as the logs exporter has accepted its window. Without this, the default of 10 000 rows every 30 s would cap a query at about 333 rows per second. Catch-up runs wait in the same collector queue as other runs, and one (query, database) has at most one window in flight. When a catch-up run and the metric jobs of the same database are due together, they share one collector and the metric jobs go first; a run already in progress is not interrupted.
- The cursor is keyed by (query, database). It advances only after the logs exporter reports every record of the window as accepted or rejected (section 9.3), and the launcher persists it then (section 3.5). Delivery is at least once: a crash between the export and the cursor write sends one window again.
- A cursor is active while its (query, database) job is planned. It becomes active when the launcher starts, when a primary-only query becomes runnable after a promotion, when a reload adds the query or takes it off the exclude list, when its database reappears, and when `pg_argus.enabled` is switched back on. The state file records when each cursor was last active, written once per planning round. At activation, a missing cursor is set to `now() - pg_argus.event_max_lookback`. A stored cursor is kept when it was last active at most `event_max_lookback` ago, so a restart during a long outage loses nothing that the source still holds; after a longer gap a cursor older than the floor is raised to it. While the cursor stays active it is never raised to the floor, including during a long failing or blocked export.
- A clock that moves back would leave a cursor ahead of the rows that follow. At every wake, before it handles any result, the launcher compares the difference between `CLOCK_REALTIME` and `CLOCK_BOOTTIME` with its reference value. When it has fallen by more than 100 ms, the launcher moves every active cursor back by that amount and increments a clock epoch. A window collected under an older epoch does not move the cursor when it is accepted. Moving back repeats rows, and it is logged and counted in `argus_self_event_cursor_resets_total`. When the launcher starts, it has no reference, and a stored cursor ahead of `now()` is set to `now() - event_max_lookback`. Two bounds remain: rows stamped within 100 ms of a smaller step may be skipped, and rows stamped by a clock that was ahead, then set back, are read only when the clock reaches their time again.
- The floor bounds what an instance re-sends when it becomes primary again after a long time, for example a week of rows from a replicated audit table. The cost is a gap for data that accumulated while the query was inactive for longer than `event_max_lookback`.
- Cursors belong to the instance. A source that replicates, such as an audit table, should be read by a `primary` query; otherwise every instance exports the same rows. After a failover the new primary continues from its own cursor (raised to the lookback floor), so rows written between the old primary's last export and that point are sent twice or not at all, depending on which is later.
- Ring-buffer sources such as pg_wait_sampling and pgsentinel overwrite old rows. Rows overwritten before a run cannot be detected, so for them delivery is at most once.

### 7.4 Row to log record

| OTLP field | Value |
|---|---|
| `time_unix_nano` | `timestamp_column`, or the run time |
| `observed_time_unix_nano` | time the collector read the row |
| `event_name` | `event.name` |
| `severity_number`, `severity_text` | from `severity` or `severity_column` (table in 8.4) |
| `body` | `body_column` as a string, or empty |
| attributes | one per remaining column, plus `db.namespace` (database name) and `pg_argus.query` (query key) |

Column types map to attribute values as follows: integer types to int; `float4`, `float8` and `numeric` to double; `bool` to bool; date and time types to RFC 3339 strings; one-dimensional arrays to array values of the converted elements; all other types to their text output. NULL omits the attribute. Text is converted to UTF-8 as in section 6.3. Column names are known only when the query runs, so the first result's tuple descriptor is checked: a column named `db.namespace` or `pg_argus.query`, or a missing `timestamp_column`, `body_column` or `severity_column`, makes the run an `error` and disables the query until its file changes.

The volume can be large: a source that samples every second gives about one record per active session per second. Aggregating in SQL over the window (for example `GROUP BY wait_event_type, wait_event`) reduces it to a few records per interval.

## 8. Server logs

### 8.1 Where it applies

With `pg_argus.server_logs = on`, the logs exporter reads the `jsonlog` destination (PostgreSQL 15 and later), which needs `logging_collector = on` and `jsonlog` in `log_destination`. When `log_destination` lacks `jsonlog`, the logs exporter logs one warning, reports `argus_self_server_logs_ready 0` and waits for a reload.

On CNPG `pg_argus.server_logs` stays off. CNPG blocks `logging_collector`, `log_destination`, `log_directory` and `log_filename` in the `Cluster` spec, sets `log_destination = csvlog`, and reads the log through FIFOs in its instance manager. Starting with the release that contains CNPG pull request 11783 (merge commit `e9eec0d`), the instance manager exports those records over OTLP itself. Section 8.3 keeps pg_argus records in the same shape as CNPG's, so a collector pipeline handles both.

### 8.2 Reading

- `$PGDATA/current_logfiles` names only the file PostgreSQL writes now (line `jsonlog <path>`). To read files that rotated while the exporter was behind, the logs exporter lists the `jsonlog` files in `log_directory` (names produced by `log_filename` with the `.json` extension) and reads them in modification-time order, from the saved file onwards, up to the current one.
- The position records the path, device, inode, offset, a prefix length L (the lower of 4 KiB and the file size when the position is saved) and a hash of the file's first L bytes. It is saved after each accepted export (section 3.5). On start the exporter resumes from it when the file still exists with the same device and inode, is at least as long as the offset, and its first L bytes still have the same hash.
- Without a valid saved position (first start, a state file discarded for a wrong identity, or a missing or corrupt state file), reading starts at the beginning of the current file and skips records older than `pg_argus.server_logs_max_lookback`. That keeps the messages of the current server start and stops a clone made from a volume snapshot from re-sending its source's old logs under its own identity.
- With `log_truncate_on_rotation`, PostgreSQL reopens an older file name with mode `"w"`, which keeps the inode and empties the file. A file shorter than the saved offset, or whose first L bytes changed, is read again from the start, and the bytes lost are counted in `argus_self_log_skipped_bytes_total{reason="truncated"}`. A saved file that no longer exists is counted with reason `lost_position`, and reading continues with the oldest remaining file.
- `jsonlog` writes one JSON object per line, with newlines escaped, so a line is a record. Only complete lines are read. A line that does not parse is exported with its raw text as the body and counted.
- `jsonlog` writes text in the server encoding. Invalid UTF-8 is replaced with U+FFFD and counted.
- A timestamp is a local time in `log_timezone` followed by that zone's abbreviation, always in the form `YYYY-MM-DD HH:MM:SS.mmm ABBR` (`elog.c:2710-2717`). The logs exporter parses that form itself. A numeric abbreviation (`+05`, `-03`, `+0530`) and `UTC` or `GMT` give the offset directly. Otherwise the exporter takes the UTC offsets that `log_timezone` uses a day before, at and a day after the local time, turns each into a candidate instant, and keeps the candidates whose local time and abbreviation, computed by `pg_localtime` in `log_timezone`, equal the text. The abbreviation decides the repeated hour at the end of daylight saving time in most zones.
- Two candidates remain when a zone moves its clock back without changing the abbreviation, as Europe/Moscow did in October 2014 and Asia/Pyongyang in August 2015. Records in a file are in time order, apart from the small delays between concurrent writers, so the exporter takes the earliest candidate not earlier than the previous record it read, minus one second. That settles every record written while the file keeps receiving records through the shift. When there is no previous record, as for a file's first record, the exporter takes the later candidate, which is PostgreSQL's own rule for an ambiguous local time (`datetime.c:1722-1724`). When both candidates are later than the previous record, because nothing was written during the first pass through the shifted interval, the earliest is taken and may be wrong by the size of the shift. Both cases are counted in `argus_self_log_time_fallbacks_total{reason="ambiguous"}`.
- The exporter keeps the previous value of `log_timezone` after a reload. When the current zone matches neither the abbreviation nor the local time, it tries the previous one, because backends switch to a new `log_timezone` at different moments. A record that neither zone explains keeps an unset `time_unix_nano`, carries only its observed time, and is counted with reason `no_match`.
- The method reads no catalog, changes no setting and behaves the same on 16 to 19. `timestamptz` input is not used: it reads ambiguous abbreviations such as `IST` and `CST` from the server's abbreviation table unless the session time zone is set to `log_timezone`, which helps only from 18 on, and it has no record order to resolve a repeated hour with the same abbreviation (section 15, P7). Setting `log_timezone = 'UTC'` avoids the question.
- Records with `error_severity` below `pg_argus.log_min_severity` are skipped.
- While exports fail, the logs exporter stops advancing and retries (section 9.3). Unsent records stay in the files, and they are lost only when PostgreSQL truncates or the administrator removes a file before it is read.

### 8.3 Record shape

pg_argus follows the shape that CNPG's log export produces, as of the merge commit of pull request 11783 (`e9eec0d`, with `cloudnative-pg/machinery` v0.7.0 and the otelzap bridge v0.21.0). There, the instance manager logs each PostgreSQL record through a zap logger named `postgres` with the message `record` and the fields `logging_pod` and `record`. otelzap turns the logger name into the instrumentation scope, the message into the body, and the fields into attributes; `record` becomes a map of strings, without the empty fields.

pg_argus produces the same scope, attributes and map, with three differences. The body is the message text instead of the literal string `record`, so log views show it directly; the text is also in `record.message`. The severity follows section 8.4 instead of always `info`. The record time is PostgreSQL's `log_time`, while CNPG's is the moment its instance manager handled the line, a fraction of a millisecond later in the prototype. pg_argus also sets an attribute `logger` with the value `postgres`, for pipelines that filter on that name. Given the same server events, a CNPG build of `e9eec0d` and a `jsonlog` server mapped this way produced the same `record` keys and value formats for the records compared (section 15, P15).

| OTLP field | Value |
|---|---|
| `time_unix_nano` | `timestamp` |
| `observed_time_unix_nano` | read time |
| `severity_number`, `severity_text` | from `error_severity` (8.4) |
| `body` | `message` |
| instrumentation scope | `postgres` |
| attribute `logger` | `postgres` |
| attribute `logging_pod` | `POD_NAME`, when set |
| attribute `record` | map with CNPG's csvlog key names and string values (table below), without empty fields and without `pg_argus.log_exclude_fields` |

| `jsonlog` key | `record` key |
|---|---|
| `timestamp` | `log_time` |
| `user` | `user_name` |
| `dbname` | `database_name` |
| `pid` | `process_id` |
| `remote_host` and `remote_port` | `connection_from`: `host:port`, or the host alone when `jsonlog` has no port (`[local]` for Unix-socket connections) |
| `session_id` | `session_id` |
| `line_num` | `session_line_num` |
| `ps` | `command_tag` |
| `session_start` | `session_start_time` |
| `vxid` | `virtual_transaction_id` |
| `txid` | `transaction_id` |
| `error_severity` | `error_severity` |
| `state_code` | `sql_state_code`; `00000` when the key is absent, because `jsonlog` omits code 0 (`jsonlog.c:212`) and csvlog always writes it |
| `message`, `detail`, `hint`, `internal_query`, `context`, `application_name`, `backend_type`, `leader_pid`, `query_id` | same names |
| `internal_position` | `internal_query_pos` |
| `statement` | `query` |
| `cursor_position` | `query_pos` |
| `func_name`, `file_name`, `file_line_num` | `location` (`func_name, file_name:file_line_num`) |

### 8.4 Severity

CNPG exports every PostgreSQL record with severity text `info` and number 9, and leaves the real level in `record.error_severity`. pg_argus maps the level. `jsonlog` writes `DEBUG` for all five debug levels, so they cannot be told apart.

| `error_severity` | `severity_number` | OTLP range |
|---|---|---|
| DEBUG | 5 | DEBUG |
| INFO, LOG | 9 | INFO |
| NOTICE | 10 | INFO2 |
| WARNING | 13 | WARN |
| ERROR | 17 | ERROR |
| FATAL | 21 | FATAL |
| PANIC | 24 | FATAL4 |

`severity_text` carries the PostgreSQL level name unchanged, which is what the OTLP data model asks for: the severity as the source names it. Event severities given as level names use the same table.

`pg_argus.log_min_severity` compares levels in PostgreSQL's server-log order, the order of `log_min_messages`: `debug`, `info`, `notice`, `warning`, `error`, `log`, `fatal`, `panic`. LOG ranks above ERROR there, although its OTLP number is lower; the setting uses the PostgreSQL order so that `error` keeps LOG records, as `log_min_messages = error` does.

### 8.5 Sensitive data

Server logs contain statement text, statement parameters when pgaudit logs them, and error details, any of which can hold passwords or personal data. `pg_argus.log_exclude_fields` removes fields before export. Events exclude nothing by default; `exclude_columns` does the same per query.

## 9. Export

### 9.1 Transport

OTLP/HTTP with protobuf bodies: `POST <endpoint>/v1/metrics` and `POST <endpoint>/v1/logs`, `Content-Type: application/x-protobuf`, gzip unless configured otherwise. HTTP/1.1 with keep-alive; one request in flight per process.

Messages come from the `opentelemetry-proto` crate with `default-features = false` and the `gen-tonic-messages`, `metrics` and `logs` features, which produce prost types without tonic or tokio. The pinned version must contain `LogRecord.event_name`; 0.33.1 does. pg_argus builds the messages from its own snapshot and queues; it does not use the OpenTelemetry SDK. The Rust metrics SDK has no observable histogram, so it cannot carry CNPG histograms, and it assigns start times itself. The SDK readers and processors also start threads (S2). `opentelemetry-proto` 0.33.1 still depends on `opentelemetry_sdk` and turns on its `metrics` and `logs` features, so the SDK is linked in; pg_argus never calls it, and the S2 test of section 13.2 catches any thread it would start.

The HTTP client is `ureq` 3.x without its TLS features, with rustls and three replacements:

- A custom `Transport` (the ureq 3 extension point with `transmit_output` and `await_input`) on a non-blocking TCP socket. It waits with `WaitLatchOrSocket`, so a SIGTERM, which sets the latch, ends the transfer at once. Addresses are tried in turn within the time left, divided as ureq does. PostgreSQL installs its signal handlers with `SA_RESTART`, so a plain blocking read would not be interrupted.
- A custom `Resolver`. ureq's default resolver starts a thread whenever a timeout applies to name resolution (`src/unversioned/resolver.rs:113-147` in 3.5.2), and `getaddrinfo` on the calling thread cannot be interrupted. pg_argus looks names up in a child process that it can kill.
- A TLS `Connector` built on rustls. ureq's own offers every TLS version and takes the server name from the URL (`src/tls/rustls.rs`), so it cannot carry `otlp_tls_min_version` or `otlp_tls_server_name`, and it panics when a client key does not match its certificate. pg_argus reports such a key as a TLS error.

The client uses no proxy and ignores the proxy variables of the environment, which ureq would otherwise read, and follows no redirect. It reads at most 64 KiB of a response body; a longer one is not searched for `partial_success`, and the connection is closed.

For a lookup, the exporter starts `getent ahosts <host>` without a shell and reads its output through a pipe. It waits with `WaitLatchOrSocket` on the pipe, the latch and the postmaster. The limit is the lowest of the time left in the attempt, the time left to the export deadline and, when previous addresses exist, a quarter of `pg_argus.otlp_timeout`, so that a name server that does not answer leaves most of the attempt to a cached address. When the latch is set without a SIGTERM, for example by a reload, the exporter resets it and waits for the time that is left. On SIGTERM, at the limit, on output above 64 KiB or on a read error it sends SIGKILL to the child. End of file on the pipe does not mean that the child has exited, so the exporter reaps it with `WNOHANG`, waiting on the latch and the postmaster for 10 ms at a time until the limit. After SIGKILL it waits in the same way for at most 100 ms. The postmaster's death ends every one of these waits (`WL_EXIT_ON_PM_DEATH`). The lookup succeeds only when the child exits with 0. Status 2 means that the name was not found or that no name server answered, because glibc's `getent` returns it for every `getaddrinfo` error, `EAI_AGAIN` included (`nss/getent.c:362-363` in glibc 2.41); the logged error names both causes.

A child that still has not exited, for example in uninterruptible I/O, is left, so it cannot hold up a shutdown. The exporter tries to reap it before each later lookup, and while it is not reaped no lookup starts and each one counts as failed. The exporter clears the stored PID as soon as the child is reaped, so that the exit callback cannot signal a reused PID. When `waitpid` reports `ECHILD`, the child counts as reaped and the lookup as failed. `posix_spawn` suspends the exporter until the child has executed `getent`, so an exec on storage that does not answer can exceed every limit above. The lookup follows `nsswitch.conf`, `/etc/hosts` and `resolv.conf` as any program on the host does, and since each lookup is a new process, a changed `resolv.conf` applies at once.

- Addresses are cached by host for 60 seconds. When a lookup fails, the failure is remembered by host for 10 s and the previous addresses, if they are at most one hour old, are used without a new lookup. With no previous addresses the attempt fails as a connection error (section 9.3), and no lookup starts in those 10 s. No lookup starts after SIGTERM: the last send of the logs exporter uses the previous addresses under the same one-hour rule. An endpoint given as an IP address needs no lookup.
- When the postmaster is PID 1, as in the official PostgreSQL container image without an init process, or is a child subreaper, no lookup starts, and an endpoint with a host name fails with a logged error. An orphaned child would become the postmaster's own, and the postmaster treats an unknown child that ends with anything but 0 or 1 as a crash and restarts every backend (S1). `_PG_init` reads the subreaper flag of the postmaster with `prctl(PR_GET_CHILD_SUBREAPER)` (`include/uapi/linux/prctl.h:159` at v7.0) and stores it for the exporters.
- Linux gives orphans to the nearest ancestor that is a child subreaper, else to PID 1. A postmaster therefore also adopts them when a wrapper sets the subreaper flag and then executes `postgres`, directly or through a shell that executes it in turn, because the flag survives `execve`. It does not when a supervisor with the flag forks it, when the wrapper executes `pg_ctl start`, which forks it, or when a shell is PID 1 and the postmaster is its child. In those cases the flag of the postmaster is not set, and lookups run.
- The executable is `/usr/bin/getent`, else `/bin/getent`. Debian, Ubuntu, RHEL, Fedora and Alpine have it. Without it, an endpoint with a host name fails with a logged error; there is no fallback to an in-process lookup, because it could block a shutdown.
- A host name may contain only letters, digits, `-`, `.` and `_`, and may not start with `-`. Output above 64 KiB or without an address fails the lookup.
- The child starts with an empty environment apart from `LOCALDOMAIN` and `RES_OPTIONS`. When the server's environment has no `RES_OPTIONS`, the child gets `timeout:1 attempts:2`, which takes precedence over those options in `resolv.conf`: with glibc's default of 5 s per name server, a first server that does not answer would use up the limit. The child runs in the server's own working directory, with standard input and error on `/dev/null`. Rust's `Command` starts it with `posix_spawn`, so it has no mapping of PostgreSQL's shared memory, and it inherits no descriptor of the server. PostgreSQL's own are close-on-exec, apart from standard input, output and error, which the child gets replaced. A descriptor that the postmaster inherited from its starter may not be, so before each spawn the exporter calls `close_range(3, ~0, CLOSE_RANGE_CLOEXEC)`. Linux has the call from 5.9 and the flag from 5.11 (`fs/open.c:1318` at v5.9; `include/uapi/linux/close_range.h:9` and `fs/file.c:674-675` at v5.11), so the call fails with `ENOSYS` before 5.9, with `EINVAL` on 5.9 and 5.10, and with `EPERM` where seccomp forbids it. Whatever the error, it then sets the flag with `fcntl` on each descriptor in `/proc/self/fd`. When that directory cannot be read or one `fcntl` fails, no lookup starts: the lookup fails and is counted like any other, and the error is logged. No working directory, hook or other option that makes `Command` fork instead is used: setting a directory would do that on glibc older than 2.29. For the duration of the spawn the exporter lowers its soft `RLIMIT_CORE` to 0, which the child inherits, so a SIGQUIT from an immediate shutdown writes no core file of `getent`. Where `core_pattern` pipes to a program, the kernel ignores the limit and that program decides.
- Every PostgreSQL child process leads its own process group (`miscinit.c:141`), and the postmaster signals the group as well as the process (`postmaster.c:3444-3472`), so a shutdown also reaches the child directly. An `on_proc_exit` callback kills it when the exporter ends by `FATAL` or after the postmaster's death, and reaps it with `WNOHANG` for up to 100 ms. This bounded wait is the only one that does not watch the latch, because the process is already exiting. The child can outlive the exporter when the exporter is killed with SIGKILL, when the child is in uninterruptible I/O, or when it was created after the postmaster's signal to the group and before the exporter handled its own. It then holds nothing of the server and ends when its own lookup does.
- SIGCHLD has its default action in background workers (`bgworker.c:778`), so the exporter reaps the child itself.
- SELinux: the reference policy and Fedora's allow `postgresql_t` to run ordinary binaries (`corecmd_exec_bin`).

On PostgreSQL 16 to 19, with a name server that never answered, the exporter ended 3 to 4 ms after SIGTERM and the child with it (appendix B.8).

### 9.2 Requests and limits

Metric exports are split into requests of at most `pg_argus.otlp_max_points_per_request` points and `pg_argus.otlp_max_request_bytes` uncompressed bytes. The OpenTelemetry Collector's OTLP/HTTP receiver accepts 20 MiB by default, checked before and after decompression, so the 16 MB default leaves a margin. A single point above the byte cap is dropped and counted in `argus_self_export_dropped_points_total`. Log exports are split by `log_batch_max_records` and the same byte cap. A single event or server log record above the byte cap is not sent and counted as `rejected`, like one that the server refuses (section 9.3), and the window or position advances past it.

### 9.3 Retries and timeouts

Every attempt is bounded by `pg_argus.otlp_timeout` and by the time left to the export deadline. A `Retry-After` given as a date is converted to a wait when the response arrives, a `Retry-After` longer than one hour is treated as one hour. The wait is the larger of it and the backoff, which still grows, so a `Retry-After` of 0 or in the past never causes a retry without a wait. The backoff starts at 1 s, doubles up to 60 s, and is multiplied by a random factor from 0.5 to 1. Responses are handled per the OTLP specification, except for the last row in the logs column:

| Response | Metrics | Events and server logs |
|---|---|---|
| 2xx | Accepted. Points listed in `partial_success` are counted as rejected. A body that cannot be decoded counts as accepted. An answer that arrives before the whole request was sent is not accepted, even a 2xx: the request is retried. | Same. The window or file position advances. |
| 429, 502, 503, 504, connection error, timeout | Retried with exponential backoff and jitter, honouring `Retry-After`, until the deadline in the hand-off slot: the export tick plus 0.9 times the export interval, the same for every request of that export. Then dropped: the next export carries newer cumulative values. | Retried with the same backoff, from 1 s up to 60 s, without a deadline. The window or position does not advance. |
| 400, 413 | Not retried as such. The request is split in two and each half is sent, recursively, within the same deadline. A single point that is still refused is dropped and counted in `argus_self_export_dropped_points_total`. | Same splitting. A single record that is still refused is dropped and counted as `rejected`, and the rest go through. |
| A TLS error | Retried like a connection error, until the deadline. | The export is blocked, as for 401. |
| 401, 403, 404, 405 and every other status | Dropped and counted in `argus_self_export_dropped_points_total`. | The export is blocked. Nothing is dropped, the window or position stays, the condition is logged once, and the same data is sent again after `pg_argus.otlp_blocked_retry` or right after a reload. |

An answer that a server sends before it has read the request can be lost when the server closes the connection with that answer still unsent, as a server that keeps Nagle's algorithm on can do. The client then sees a reset, and the request is retried as after a connection error, also where the answer was a 413. A 2xx that a server sends before it has read the request is accepted when the kernel had already taken the whole request: the client cannot see what the server read.

The halving keeps every point of a request that pg_argus encoded. A body above `pg_argus.otlp_max_request_bytes` is split in the same way before it is sent. Before each such split the deadline, a shutdown and a reload are looked at, and the request ends as it does in a wait. A request that the server refused is not split once its deadline has passed or a shutdown is pending; it counts as not sent, except a single point or record, whose refusal stands unless a reload is pending: that one is kept and sent again after the reload. One split is not interrupted.

A metric export that reaches its deadline before its last request stops there. The next export starts with the first series that was not sent and wraps around, so a slow endpoint delays each series instead of always cutting the same ones. An export whose first request was not delivered is followed by one that starts after that request, so a request that always fails does not keep the other series from being sent. The unsent points are counted, and the export counts as `partial`.

The OTLP specification forbids retrying these responses. For logs, pg_argus re-sends the same data later as a new request, because these statuses usually mean a wrong token or URL, and dropping server logs until an operator notices would lose them. While the logs export is blocked, event runs stop once `pg_argus.event_max_pending_bytes` is reached, and server logs wait in their files.

On SIGTERM the metrics exporter stops at once; the next start exports the cumulative values again. The logs exporter drops any event batch it holds, because the launcher, which owns the event cursors, exits within one second and could not record the result; those events are read again after the restart. It then makes one last send of the server log records it has read, bounded by `pg_argus.shutdown_flush_timeout`, saves the position, and exits.

### 9.4 TLS

`https` URLs use rustls with the system roots (`SSL_CERT_FILE` or `SSL_CERT_DIR` in the server's environment replace them) plus `pg_argus.otlp_ca_file`, verify the server name, and support a client certificate. The CA file, the client certificate and its key are read at start and at a reload, by the reader of section 5. The same reader reads the file of `SSL_CERT_FILE` and the entries of the directories of `SSL_CERT_DIR`, with `O_NONBLOCK` and the 1 MiB limit. In a directory, an entry that is not a regular file once links are resolved, a dangling link included, is skipped, as `rustls-native-certs` 0.8.5 does, and is never opened. A file that is refused, by its type for `SSL_CERT_FILE` or by its size, is logged as a warning, and the certificates of the other files are kept. So is an entry that cannot be examined or opened, and a file that does not parse as PEM. A file reached through several names, as the hash links and the named links of `/etc/ssl/certs` are, is read once, by device and inode, and a certificate found in several files is kept once. pg_argus reads those itself because `rustls-native-certs` 0.8.5, which finds and reads the system roots when neither variable names a path, opens its files without `O_NONBLOCK` and without a size limit, and tests the type of a file only in a directory. A connection with unread bytes waiting is not reused. A TLS 1.3 session ticket that the server sends after its first answer is such bytes, so the next request to that endpoint opens a new connection with a full handshake. `http` is allowed and logged once as a warning, because records and headers then travel in clear text.

### 9.5 Temporality

Metrics are cumulative. Counter and histogram start times follow section 6.4. Every export carries the whole current snapshot unless its deadline cuts it (section 9.3), and every data point carries the export time as its timestamp. The instrumentation scope of metrics and events is `pg_argus` with the library version; server log records use `postgres` (section 8.3). NaN values are exported as they are, as CNPG does.

### 9.6 Resource attributes

| Attribute | Value |
|---|---|
| `service.name` | `pg_argus.service_name`, else `OTEL_SERVICE_NAME`, else `CLUSTER_NAME` (set by CNPG in the instance pod), else the `cluster_name` setting, else `postgresql` |
| `service.namespace` | `NAMESPACE` when set |
| `service.instance.id` | `<NAMESPACE>.<POD_NAME>.postgres` when `POD_NAME` is set (`<POD_NAME>.postgres` without `NAMESPACE`), else `<host name>:<port>` |
| `k8s.namespace.name`, `k8s.pod.name`, `k8s.pod.uid`, `k8s.node.name` | from `NAMESPACE`, `POD_NAME`, `POD_UID`, `NODE_NAME` when set |
| `k8s.container.name` | `postgres` when `POD_NAME` is set |
| `host.name` | host name |
| `db.system.name` | `postgresql` |

CNPG's instance pod sets `POD_NAME`, `NAMESPACE` and `CLUSTER_NAME` but not `POD_UID` or `NODE_NAME`. On CNPG those two come from the `Cluster`'s `env` with the downward API (section 11.2). Attributes from `pg_argus.resource_attributes` and `OTEL_RESOURCE_ATTRIBUTES` are added, but they cannot override the attributes in this table. An invalid element refuses its whole list, the first of a repeated key is kept, and the setting wins over the environment. The instance role (primary or standby) is not a resource attribute, because a promotion would change the identity of every series. It is exported as data, for example by CNPG's default `pg_replication` query (`in_recovery`).

## 10. Self-observability

### 10.1 Self-metrics

Self-metrics are exported with the other metrics. Their names start with `argus_self_` whatever `pg_argus.metric_prefix` is, so the same alerts work on every server.

| Metric | Attributes | Meaning |
|---|---|---|
| `argus_self_query_runs_total` | `query`, `database`, `outcome` | Runs by outcome (6.8). |
| `argus_self_query_skips_total` | `query`, `database`, `reason` | Skipped runs by reason: `in_progress`, `no_slot`, `run_budget`, `export_pending`, `empty_window`, `superuser`. |
| `argus_self_query_last_duration_seconds` | `query`, `database` | Last run duration. |
| `argus_self_query_last_success_timestamp_seconds` | `query`, `database` | Last `ok` run. |
| `argus_self_query_interval_seconds` | `query` | Effective interval. |
| `argus_self_query_capped_series` | `query`, `database` | Series a capped run would have produced. |
| `argus_self_query_dropped_series_total` | `query`, `database`, `reason` | `conversion`, `label`, `label_too_long`, `duplicate`. Duplicates between entries are added once per export. A result rejected by `max_series_total` is a `capped` run instead (section 6.9). |
| `argus_self_series` | | Series in the snapshot. |
| `argus_self_config_loads_total` | `source`, `outcome` | File loads. |
| `argus_self_config_duplicate_queries_total` | `source` | Duplicate query names. `source` is always `pg_argus.metrics_files`. |
| `argus_self_config_info` | `generation`, `hash` | Always 1. |
| `argus_self_check` | `check` | `pg_monitor`, `track_io_timing`, `track_wal_io_timing`, `track_functions`, `superuser`. |
| `argus_self_exports_total` | `outcome` | Metric export operations: `ok`, `partial`, `error`, `skipped`. |
| `argus_self_export_dropped_points_total` | | Points an export did not deliver: left unsent at its deadline, above the byte cap (section 9.2), refused alone, or dropped with a request (section 9.3). |
| `argus_self_last_export_success_timestamp_seconds` | | Last successful metric export. |
| `argus_self_event_exports_total`, `argus_self_log_exports_total` | `outcome` | The same for events and server logs. |
| `argus_self_collector_starts_total` | `outcome` | `started`, `no_slot`, `failed`. |
| `argus_self_collector_deadlines_total` | `phase` | Collectors terminated at a deadline: `connect`, `run` (section 3.3). |
| `argus_self_collector_exits_total` | `code` | Collector exits by code (0 or 1). |
| `argus_self_event_records_total` | `query`, `database`, `outcome` | `exported`, `rejected`. |
| `argus_self_event_group_overflows_total` | `query`, `database` | Timestamp groups larger than `max_rows` or the run's byte budget, cut (section 7.3). |
| `argus_self_event_cursor_resets_total` | `query`, `database` | Cursors moved back after a clock step (section 7.3). |
| `argus_self_event_rows_dropped_total` | `query`, `database`, `reason` | Event rows not exported: `null_timestamp` (section 7.3). |
| `argus_self_event_cursor_lag_seconds` | `query`, `database` | `now()` minus the cursor. |
| `argus_self_event_pending_bytes` | | Records waiting for export. |
| `argus_self_log_records_total` | `outcome` | `exported`, `filtered`, `unparsed`, `rejected`. |
| `argus_self_log_skipped_bytes_total` | `reason` | Log bytes never read: `lost_position`, `truncated`. |
| `argus_self_log_time_fallbacks_total` | `reason` | Server log timestamps read without a unique instant: `ambiguous`, `no_match` (section 8.2). |
| `argus_self_text_replaced_total` | `signal` | Values with invalid UTF-8 replaced. |
| `argus_self_state_write_errors_total` | `file` | State files that could not be written (section 3.5). |
| `argus_self_state_discarded_total` | `file` | State files discarded because their identity did not match (section 3.5). |
| `argus_self_server_logs_ready` | | 1 when `pg_argus.server_logs` is on and `jsonlog` is configured. |
| `argus_self_logs_export_blocked` | | 1 while the logs export is blocked by a configuration error (section 9.3). |
| `argus_self_log_lag_bytes` | | Bytes written but not yet exported. |
| `otel.sdk.exporter.metric_data_point.exported` | `error.type`, `otel.component.type`, `otel.component.name`, `server.address`, `server.port` | Points sent, as in the OpenTelemetry semantic conventions. |
| `otel.sdk.exporter.log.exported` | same | Log records sent. |
| `otel.sdk.exporter.operation.duration` | same, plus `http.response.status_code` | Export duration. |

### 10.2 Server log messages

pg_argus writes its own messages to the server log with the prefix `pg_argus:`. Repeated conditions (an endpoint down, a file that fails to parse, a missing role) are logged when they start and when they clear, not on every attempt. Warnings about the export settings, such as an endpoint of the environment ignored because of its protocol, are logged at start and again at each reload. A record or point that is dropped because it is alone above the byte cap is logged with that reason, in the same way.

### 10.3 SQL interface

The library works without `CREATE EXTENSION`. Running `CREATE EXTENSION pg_argus` in a database adds the schema `argus` with one function, `argus.status()`, which reads the shared-memory block: worker PIDs and states, configuration generation, last planning round, last export time and outcome per signal, and the last error. The states are `running` or `stopped` for the launcher, and `idle`, `exporting` or `stopped` for each exporter. The extension is not relocatable. The schema cannot be named `pg_argus`, because PostgreSQL rejects schema names starting with `pg_`.

## 11. Installation

### 11.1 Self-managed servers

1. Install the package for the server's major version (deb or rpm, built with cargo-pgrx 0.20 against the headers of the PostgreSQL packages it targets, never against the development servers that `cargo pgrx init` builds with assertions enabled).
2. Create the role:

   ```sql
   CREATE ROLE argus_monitor NOLOGIN IN ROLE pg_monitor;  -- LOGIN on PostgreSQL 16
   ```

3. Add to `postgresql.conf`:

   ```
   shared_preload_libraries = 'pg_argus'
   pg_argus.otlp_endpoint = 'https://collector.example.internal:4318'
   pg_argus.metrics_files = '/etc/pg_argus/queries.yaml'
   ```

4. Raise `max_worker_processes` by 2 + `pg_argus.max_collectors`, and by 1 more with the logs exporter, then restart the server.

A library that is loaded in any other way than through `shared_preload_libraries` refuses with the error `pg_argus must be loaded via "shared_preload_libraries"`. `CREATE EXTENSION pg_argus` loads the library and therefore fails with that error on a server that did not preload it.

In a container, run the server under an init process (`docker run --init`) when the endpoint has a host name (section 9.1).

For events, set `pg_argus.logs_exporter = on`. For server logs, also set `logging_collector = on`, add `jsonlog` to `log_destination`, and set `pg_argus.server_logs = on`.

### 11.2 CloudNativePG

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg
spec:
  instances: 3
  imageName: ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie
  storage:
    size: 1Gi
  bootstrap:
    initdb:
      database: app
  env:
    - name: POD_UID
      valueFrom:
        fieldRef:
          fieldPath: metadata.uid
    - name: NODE_NAME
      valueFrom:
        fieldRef:
          fieldPath: spec.nodeName
  managed:
    roles:
      - name: argus_monitor
        ensure: present
        login: false
        inRoles: [pg_monitor]
  postgresql:
    shared_preload_libraries: [pg_argus]
    extensions:
      - name: pg-argus
        image:
          reference: <registry>/pg_argus:1.0.0-pg18
    parameters:
      pg_argus.default_database: app
      pg_argus.metric_prefix: cnpg  # names of CNPG Monitoring
      pg_argus.role: argus_monitor
      pg_argus.metrics_files: /projected/argus/default.yaml,/projected/*.metrics.yaml
      pg_argus.otlp_endpoint: https://collector.observability.svc:4318
      pg_argus.otlp_headers_file: /projected/argus/headers
  projectedVolumeTemplate:
    sources:
      - configMap:
          name: cnpg-default-monitoring
          items: [{key: queries, path: argus/default.yaml}]
      - configMap:
          name: custom-queries  # every key ends in .metrics.yaml
      - secret:
          name: otlp-auth
          items: [{key: headers, path: argus/headers}]
```

- The extension image uses CNPG's default paths for image-volume extensions, `/share` for `extension_control_path` and `/lib` for `dynamic_library_path`, so the `Cluster` needs no path settings. In the prototype CNPG set `dynamic_library_path` to `$libdir:/extensions/<name>/lib`, and `shared_preload_libraries` loaded the library from there. The image is built from the operand image's PostgreSQL headers: `postgresql-server-dev-18` from PGDG for the CNPG images, pinned to the image's package version.
- `pg_argus.default_database` repeats `initdb.database`. CNPG could set it from the `Cluster` in a later CNPG release.
- The query files come from ConfigMaps mounted through `projectedVolumeTemplate` under `/projected`. The kubelet updates the mounted files about a minute after a ConfigMap change (55 and 65 s in the prototype) by swapping the `..data` link, and the launcher notices the new inode and modification time at its next planning round. A ConfigMap mounted without `items` projects all its keys, so a key added later appears in the running pods. Changing `projectedVolumeTemplate` itself, for example to add a ConfigMap or an item, makes CNPG roll the instances. `cnpg-default-monitoring` is the ConfigMap CNPG copies into the cluster's namespace.
- CNPG sets `max_worker_processes = 32` by default, so no change is needed.
- An `initdb` bootstrap makes CNPG revoke CONNECT from PUBLIC on `postgres` and `template1` (`initdb.go:461-482` at 1a61c1ac; `bootstrap.initdb.allowPublicConnectToPostgres` keeps `postgres` open) and on the application database (`metrics_exporter_role.go:68-86`), leaving it to the database owner and CNPG's exporter role, so an administrator runs `GRANT CONNECT ON DATABASE app, postgres, template1 TO argus_monitor` once (section 11.4); without it the queries that target those databases plan nothing there. CNPG creates the managed role after PostgreSQL starts, so the launcher's first rounds find no role and plan nothing until it exists (section 3.2, step 4).

### 11.3 Upgrades

A new version of the library needs a server restart, because it is preloaded. On CNPG that means a rolling update of the instances, and on other servers a restart in a maintenance window. Configuration names are stable within v1; a removed or renamed GUC is a major-version change. The SQL objects of section 10.3 follow the usual `ALTER EXTENSION pg_argus UPDATE` path. Their version, `default_version` in `pg_argus.control`, is separate from the release version: it changes only when those objects change, and each change ships `pg_argus--<old>--<new>.sql`, so a server updates from any earlier version. A release that leaves them unchanged needs no `ALTER EXTENSION`.

### 11.4 Running next to CNPG Monitoring

CNPG's instance manager keeps its own metrics endpoint. It runs its queries when the endpoint is scraped and caches the results for `metricsQueriesTTL` (30 s by default), so once nothing scrapes it, its queries stop and only pg_argus runs them.

| CNPG `spec.monitoring` | pg_argus |
|---|---|
| `customQueriesConfigMap`, `customQueriesSecret` | The same ConfigMaps or Secrets, mounted through `projectedVolumeTemplate` and listed in `pg_argus.metrics_files` |
| Default queries, unless `disableDefaultQueries` is set | The `cnpg-default-monitoring` ConfigMap, mounted and listed the same way |
| `metricsQueriesTTL` | `pg_argus.default_interval` and `pg_argus.query_intervals` |
| `cnpg.io/reload` label on the ConfigMap or Secret | Not needed: the kubelet updates the mounted file (section 11.2) |
| `tls`, `enablePodMonitor` and the relabelings | Not applicable: pg_argus pushes over OTLP and serves no endpoint |
| `cnpg_metrics_exporter` role | `pg_argus.role`, which needs the CONNECT grant of section 11.2 |

With `pg_argus.metric_prefix = 'cnpg'` both exporters produce the same names, and a backend that receives both stores every series twice under different resource attributes or job labels. Keep the default prefix while both are in use, or stop scraping CNPG's endpoint. The Cluster-derived metrics of section 1.2 come only from CNPG. Collectors appear in the `backends` query as sessions of `pg_argus.role` with application name `pg_argus.application_name`; the launcher, which reports no state, does not. The limits of section 4.3 can cap a query that CNPG exports in full.

`OTEL_EXPORTER_OTLP_*` endpoint variables in the `Cluster`'s `env` and `envFrom` turn on CNPG's own log export, from the release that contains pull request 11783, and pg_argus ignores them there (section 4.6). Use the `pg_argus` GUCs, with the headers in a projected Secret.

## 12. Security

- Collectors run as `pg_argus.role`, which needs `pg_monitor` and CONNECT on the target databases (PUBLIC has CONNECT by default). On PostgreSQL 17 and later it can be `NOLOGIN`, so it cannot be used to log in from outside. A superuser role is refused (S7).
- Background workers do not go through client authentication, so pg_argus needs no `pg_hba.conf` entry and no password.
- All transactions are read-only. Queries can still call functions with side effects that bypass read-only mode (for example `pg_terminate_backend` if the role holds `pg_signal_backend`). Whoever controls the query files controls what the role does, so the role must have only the privileges it needs.
- Query files writable by other users are refused (section 5).
- The headers file holds credentials. pg_argus reads it at each export and never logs its content. On a shared host it should be readable only by the server's OS user.
- All GUCs need `ALTER SYSTEM` rights or file access to change. A client cannot disable telemetry for its own session (section 4).
- Endpoint URLs with user information, a query or a fragment are rejected (section 4.6).

## 13. Verification

### 13.1 Tests

| Level | What | Tool |
|---|---|---|
| Unit | Parser, definitions, conversion, snapshot, start-time rule, OTLP encoding, pattern matching; from phase 4 also jsonlog and severity mapping | `cargo test` on the core crate, which has no pgrx dependency |
| Fuzz | Five targets: `query_file` (YAML parser and query compilation), `semver` (`runonserver` ranges), `pg_array` (array text and the histograms built from it), `getent_output` (the output of `getent ahosts`), and `headers` (headers, endpoint, resource attributes, `Retry-After` and the halving of a refused request); from phase 4 also the jsonlog line parser | `cargo fuzz` |
| Conformance | Fixtures produced by CNPG's own Go parser and collector, at the target commit, for the default queries, the examples on the page and recorded result sets: identical definitions and identical samples, apart from the differences stated in sections 5 and 6. Recorded results of the default queries cannot be generated again, so their checksums are committed and verified | `cargo test` against files generated with Go |
| Pattern semantics | Go `path.Match` cases, including `/`, classes, negation and escapes | `cargo test` against a table generated with Go |
| Integration | Guard settings, statement timer, transaction timer with a non-zero server `transaction_timeout`, caps, outcomes, superuser refusal, `SET ROLE` blocked inside a job, predicate, `runonserver` on minor versions, primary-only, standby start, promotion, every row of the two tables of section 6.5, a SIGHUP reload, a file written in two parts, collector SIGTERM during a query, DROP DATABASE during and between runs, an invalid database skipped, a `SHOW` query, a setting changed with `set_config` not reaching the next job, no XID assigned by the collector's own calls, and a query calling `txid_current()` or `pg_notify()` that assigns one on the primary and ends as `error` on a standby, `pg_cancel_backend` on the launcher ignored, `DROP TABLESPACE` with files that linger because a table in it was dropped since the last checkpoint (dropping an empty tablespace does not reach the barrier on the primary), a planning round during a lock on each shared catalog it reads, a small server `transaction_timeout`, a `REVOKE` and the grant of a superuser role seen in the next round, a database with an out-of-line `datacl` | `tests/*.rs` with the extension's own harness (`initdb`, `pg_ctl`, a standby), run by `cargo test -p pg_argus` on every supported major, with `PG_ARGUS_PG_CONFIG` naming the server's `pg_config` and, for the tests that load the packaged library, `PG_ARGUS_PACKAGE` naming the output of `cargo pgrx package`. `#[pg_test]` is not used, because it runs each test inside one transaction of one server that it cannot stop, restart or promote |
| End to end | Self-managed server and CNPG on kind, exporting to an OpenTelemetry Collector: with `metric_prefix = 'cnpg'`, series match CNPG's metrics endpoint for the default queries and the page's examples | CI |
| Failure injection | Endpoint down, slow, returning 429 or 400; DNS failure, also of the first name server only; postmaster as PID 1 and as a child subreaper; `getent` missing, failing, hanging, ignoring SIGTERM, closing its output early or flooding it; TLS failure; database dropped mid-run; role dropped; file deleted; disk full while writing state; launcher and exporters killed at random during hand-offs, with the `/dev/shm` segments counted | CI |

The connect deadline of section 3.3 is tested on a primary with a held database lock. A standby replays only `AccessExclusiveLock`s on relations (`lock.c:967-971` on 18.7, 997-1001 on 19.0), so nothing there can hold the database lock that `InitPostgres` waits for. On the standby that deadline is tested with a collector that a test build of the extension holds before it connects.

### 13.2 Acceptance targets

| Requirement | Target | How |
|---|---|---|
| S1 | No crash restart in any test of 13.1 | The postmaster log has no "terminating any other active server processes" line, no "terminated by signal" line, and no exit code other than 0 or 1 for any pg_argus process |
| S2 | One thread per pg_argus process | The server runs under `strace -f -e trace=clone,clone3` during exports, DNS failures and TLS errors, and no clone call has `CLONE_THREAD`. Sampling `/proc/<pid>/task` is not enough: it missed every thread of the prototype's positive control |
| S3 | Smart and fast shutdown time with pg_argus at most `shutdown_flush_timeout` plus 1 s above the time without it, also while the endpoint hangs or the name server does not answer | Timed `pg_ctl stop -m smart` and `-m fast`, with and without pg_argus, on storage that answers (S3); in each stop the time from the postmaster's shutdown request to the exit of the last pg_argus process, and for each pg_argus process the time from its receipt of SIGTERM to its exit, from the `%m` times of the log. The DNS case runs in a container whose only name server never answers, and no `getent` process is left |
| S4 | `DROP DATABASE` succeeds between runs, and during a run of normal length after waiting for it; with a deliberately slow query it succeeds on 19 and later, and on earlier versions it fails with 55006 as for any other session and succeeds at the next attempt after the run. It also succeeds while an exporter is in a hung request or a DNS lookup, and its replay on a standby is not held up by pg_argus. The same holds for `DROP TABLESPACE` with lingering files and its replay, and on 19 with `wal_level = replica` for the first logical slot, its replay, and the promotion of a standby that has a valid logical slot | Integration test |
| S5 | Launcher private memory under 96 MiB at 50 000 series | `/proc/<pid>/smaps`: private pages of anonymous mappings, without DSM segments |
| S6 | pgbench TPS with default queries every 30 s within 2 % of the TPS without pg_argus | Section 13.4, tier S |
| Load, stress and resilience | Sections 13.3 to 13.5 | Dedicated harness, outside the unit and integration suites |

### 13.3 Stress harness

The harness is the crate `crates/xtask`, run on Linux with `cargo xtask stress --tier <tier>` (a cargo alias in `.cargo/config.toml`). It builds the release package with `cargo pgrx package`, creates the server, the databases, the load and the OTLP receiver, injects faults, and writes one JSON report per run. Every figure in this section is a target.

Each tier is a file, `tools/stress/tiers/<tier>.toml`, so the tiers differ only in data: databases, tables, query set and interval, rate, clients, hot databases, share of reconnecting clients, pairs, pair length, warm-up, limits, and switches for the hostile run, the OpenTelemetry Collector run, churn, the interval search, the event load and the server log load. The event and server log loads of a tier run only from the phase that builds them (3 and 4), so in phase 2 every tier runs its metric work only.

| Tier | Databases × tables | Metric work | Series | Application load | Extra load |
|---|---|---|---|---|---|
| XS | 2 × 10 | CNPG default queries every 30 s | 500 | 100 TPS, 20 clients | 10 event rows/s, 10 server log records/s |
| S | 10 × 50 | CNPG default queries every 30 s | 5 000 | 1 000 TPS, then saturation | 100 event rows/s, 100 server log records/s |
| M | 100 × 200 | 50 queries every 15 s: 10 in every database, 40 cluster-wide | 400 000 | 1 000 TPS, then saturation | 1 000 event rows/s, 2 000 server log records/s |
| L | 500 × 50 | 10 queries in every database and 40 cluster-wide, every 30 s | 500 000 | 1 000 TPS, then saturation | 1 000 event rows/s, 10 000 server log records/s |
| XL | 1 000 × 20 | as L, then shorter intervals until runs are skipped | 400 000 | 1 000 TPS | database and table churn |

- Tier XS is for a development machine and the XS suite, which runs by hand. Its pass conditions are those of sections 13.4 and 13.5 that are not figures: no skipped tick, no XID, the longest query, delivery, and the rows of the faults. Its comparison is two pairs of one minute after 30 s of warm-up.
- The CNPG default queries are `config/manager/default-monitoring.yaml` of the cloudnative-pg checkout named by `CNPG_REPO`, at the target commit (`1a61c1ac`).
- The harness builds one server from `PG_ARGUS_PG_CONFIG`, with its data directory on a local disk given as an argument. Without pg_argus means that `shared_preload_libraries` does not name it; every other setting is the same in both arms.
- The application load is `pgbench` with `-R 1000`, spread over 20 hot databases (all 10 in tier S) with 200 clients. A quarter of the clients reconnect for every transaction, so that the postmaster forks sessions and collectors at the same time. Each hot database gets two `pgbench` processes: one with kept sessions, at three quarters of its clients and rate, and one with `-C` for the rest. Both write a log of every transaction, which gives the TPS and the p99 latency. Both arms use the same fixed `pgbench` seed. A saturation run has no rate limit. Tier S needs a machine that sustains this load: on four CPUs with an assertion-enabled server it reached 799 TPS. On a smaller machine tier S runs at saturation only, and its figures are indicative.
- Tiers M to XL raise `max_series_total`, `max_databases`, `max_collectors`, `max_rows_per_query`, `max_series_per_query` and `max_snapshot_bytes` to fit. Each is also run once with the default limits, where the expected result is capping that is counted and logged, with no other effect.
- The event source is a table that receives one row per transaction, in tier S one in every tenth transaction, with a sequence number. Log records carry one too. The receiver stores every sequence number, so that loss and duplicates are exact counts.
- The receiver is the crate `crates/otlp-receiver`, which the integration tests use too. It decodes every request, checks it against the OTLP schema, and keeps only state per series, without the decoded requests, to find gaps, counters that decrease without a new start time and series that should have disappeared, and can delay, refuse, cut or rate-limit responses. Tier M also runs once against the OpenTelemetry Collector.
- The runs of tiers S to L contain no hostile tables or queries. A separate hostile run of tier M adds tables under exclusive locks, 10 000-partition tables, values of 100 MB and queries that return a million rows. It uses the default limits, so a query over the 10 000-partition tables is expected to end as `capped`. It has no latency targets; its pass conditions are those of section 13.5.

- The figures of section 13.4 are taken as follows. Private memory is read from `/proc/<pid>/smaps` as for S5, as the peak of samples taken every second for the launcher and every 10 ms for each collector while it runs, since a tier XS collector lives 15 to 80 ms. The p99 collector run comes from `argus_self_query_last_duration_seconds` in every export, skipped ticks from `argus_self_query_skips_total`, the time to send one whole snapshot from the first and last request of an export at the receiver, and the longest query from `pg_stat_activity` sampled every 100 ms.
- CPU time comes from `sum_exec_runtime` in `/proc/<pid>/schedstat`, polled every 1 to 2 ms for each pg_argus process. The processes are the children of the postmaster listed in `/proc/<pid>/task/<pid>/children` whose process title names pg_argus. Each process adds half a polling period for the time it ran after its last sample. In an idle window without application load, the harness compares the sum with the change in the postmaster's `cutime` and `cstime` (fields 16 and 17 of `/proc/<pid>/stat`), which count every child it reaped, and reports the difference as the error of the CPU figures.
- The delay of a collector start is its start time from `/proc/<pid>/stat` minus its tick. The tick follows from section 6.7: the phase is `fnv1a(database name) mod interval` on `CLOCK_MONOTONIC`, and jobs due within one second share a run. The database is the one whose `base/<oid>/` the collector has open, from the links in `/proc/<pid>/fd`. Runs of a new or changed query are outside the schedule and are left out. Sampling `pg_stat_activity` every 100 ms is not enough: it saw 11 of 55 collectors.
- Transaction IDs used by pg_argus are the advance of `pg_snapshot_xmax(pg_current_snapshot())` over the run minus the transactions of the application load, failed ones included. Autovacuum is off in both arms, and the sessions of the harness assign no transaction ID. Sampling `backend_xid` is not enough: it caught none of 8 assigned IDs.
- On a development machine the harness runs the faults of section 13.5 marked for the XS suite that need neither root nor a container. The name server faults run when the harness runs in a container, where it replaces the container's `resolv.conf` with name servers of its own on the loopback interface. The memory cgroup and clock faults run on the dedicated machine only.

A run compares the server with and without pg_argus on the same machine, in alternating order, five pairs of five minutes after 60 s of warm-up (tier XS: two pairs of one minute after 30 s). The harness first runs the server without pg_argus against itself, and reports that difference as the noise. A tier with saturation pairs does this once at the rate limit and once at saturation, and each group of pairs is judged against the noise of its own load: at the rate limit the seed fixes the number of transactions, so the TPS noise there is close to 0. A result within the noise counts as no difference. A run whose noise in TPS exceeds 1 %, or whose noise in p99 latency exceeds the p99 target of its tier, is repeated at most three times and is then reported as noisy. CI keeps a baseline report per tier and fails on a regression of more than 10 % in any figure of section 13.4. A noisy run fails no nightly job and is reported with its noise. At a phase exit (sections 14 and 14 bis) every target of section 13.4 must be met by a run that is not noisy, so a noisy run there holds the exit until a repeat on a quiet machine is not noisy.

The report is `target/stress/<tier>-<UTC time>.json`. It holds the machine, the PostgreSQL and pg_argus versions, the commit, the tier and its seed, the figures of every pair, the noise, a verdict per target, every fault with its pass conditions and result, and whether the run is noisy.

### 13.4 Performance targets

| What | Tier S | Tier M | Tier L |
|---|---|---|---|
| TPS lost at saturation | 2 % | 3 % | 5 % |
| Increase of p99 transaction latency at 1 000 TPS | 2 % | 5 % | 10 % |
| CPU of all pg_argus processes, share of one core | 2 % | 25 % | 60 % |
| CPU of the collectors alone (B.2 and B.3 predict 12 % and 31 % for M and L) | 1 % | 15 % | 40 % |
| Launcher private memory (measured as for S5) | 96 MiB | 384 MiB | 448 MiB |
| Collector private memory | 64 MiB | 64 MiB | 64 MiB |
| p99 collector run | 100 ms | 100 ms | 200 ms |
| Delay of a collector start after its tick, p99 | 1 s | 3 s | 10 s |
| Metric ticks skipped | 0 | 0 | 0 |
| Time to send one whole snapshot | 1 s | 10 s | 15 s |
| Event delivery lag on top of the query's interval, p99 | 5 s | 10 s | 15 s |
| Server log delivery lag, p99 | 3 s | 5 s | 10 s |
| Longest query of pg_argus (age of `query_start` in `pg_stat_activity`, rows with `state = 'active'`) | `query_timeout` + 1 s | `query_timeout` + 1 s | `query_timeout` + 1 s |
| Transaction IDs used by pg_argus, with queries that call no function that assigns one (section 6.8) | 0 | 0 | 0 |

The launcher figure for tiers M and L follows from at most 720 bytes of resident memory per series (appendix B.7, measured on 2026-11-26 at commit c1443e8; 275 MiB for tier M, 343 MiB for tier L), plus room for the event queue. pg_argus writes no WAL of its own, but its reads can prune pages or set hint bits, as any read does, so WAL has no target. Tier XL has no target: it finds the load at which runs are skipped. Past that point the server must behave as in tier L, skips must be counted, no queue may grow without limit, and pg_argus must recover within two intervals after the load drops.

A soak test runs tier M for 24 hours and tier S for 7 days. After the first hour, the private memory of every process may grow by at most 1 MiB in 24 hours. The number of file descriptors, `/dev/shm` segments, child processes and zombies must stay constant.

### 13.5 Resilience

Each fault below is injected for two minutes while tier M runs, and five minutes are left for recovery; the XS suite uses one minute and two. Tier M has no standby, so the rows that need one, for replay and its barriers or for a promotion, run with a hot standby attached to the tier M server. In every case S2 to S8 hold, S1 holds for every exit that pg_argus causes, and the pass conditions of the row apply. Unless the fault itself stops the server, no transaction of the application load fails and its TPS stays at the rate limit: at least 99 % of the transactions of a run without the fault with the same seed, since the seed fixes the schedule of `pgbench -R`.

| Fault | Phase | XS suite | Pass conditions |
|---|---|---|---|
| Endpoint refuses connections, hangs, resets, answers 429 or 503, or is limited to 1 Mbit/s; one case lasts an hour | 2 | yes, without the hour case | Memory stays under its limit. Metrics resume within two export intervals. No event or log record is lost while its source still holds it |
| Responses delayed by 200 ms, and by 5 s on tier S instead of M | 2 | yes | Exports end at their deadline, unsent points are counted, two consecutive exports cover the snapshot, and collectors and planning keep their schedule |
| Name server dead, or answering only after 10 s; the first of two dead | 2 | yes | As for a hung endpoint, and with one server alive exports continue; no `getent` process is left |
| TLS certificate expired, token revoked (401), then repaired | 3 | yes | Logs and events resume without loss within `otlp_blocked_retry` |
| Random SIGTERM of any pg_argus process every second | 2 | yes | Every process is back within 11 s, no segment leaks, no event is lost |
| SIGKILL of any pg_argus process | 2 | yes | PostgreSQL restarts all backends, as it does for any killed backend; pg_argus resumes after it without loss of events |
| `pg_ctl stop -m fast` and `-m immediate`, and SIGKILL of every process of the server at once | 2 | yes | S3 holds for fast; after the start, cursors and log positions are valid or discarded and counted |
| Failover of a three-instance CNPG cluster under load, then `pg_rewind` of the old primary | 5 | no | Primary-only queries run on the new primary within one round; event duplicates and gaps stay within the rules of section 7.3 |
| Hot standby under heavy replay | 2 | no | Replay lag grows by at most 1 s; a collector query cancelled by a recovery conflict ends as `error`, and the next run succeeds |
| All background-worker slots taken by other extensions | 2 | yes | Runs are skipped and counted; normal within one interval after slots are free |
| `CREATE` and `DROP DATABASE` once per second; table, index and partition creation in hot databases | 2 | yes | No drop fails because of pg_argus on PostgreSQL 19, and on 16 to 18 only while one query outlasts the run budget; every run ends within the deadlines of section 3.3 |
| `DROP TABLESPACE` with lingering files, once per second, with a hot standby attached | 2 | no | Neither the command nor its replay is held up by pg_argus |
| Promotion of a hot standby, on PostgreSQL 19 also with `wal_level = replica` and a valid logical slot on the standby | 2 | no | The promotion is not held up by pg_argus; primary-only queries run within one round |
| `AccessExclusiveLock` on a table that a query reads | 2 | yes | The query ends as `timeout` after `lock_timeout`; the other queries of the run are unaffected |
| Queries that return a million rows or 100 MB values, sleep, fail, or call `set_config` | 2 | yes | `capped`, `timeout` or `error` for that query only; collector memory stays under its limit |
| A query file replaced every 5 s, half of the versions broken; the last version is valid and stays | 2 | yes | The last version takes effect within the time of section 6.5 after the last replacement; while the fault lasts, only complete and valid versions are active; no run uses a mix of two versions |
| Disk of `pg_stat_tmp` full or read-only | 3 | yes | Events and logs go on; the failed state writes are logged and counted; duplicates after a restart are limited to the unsaved windows |
| Memory cgroup at its limit | 2 | no | A failed allocation ends the one process with `FATAL`; no crash restart caused by pg_argus. The kernel's OOM killer counts as the SIGKILL case |
| System clock moved forward and back by an hour | 2 | no | No crash; schedules and counters recover within two intervals; events are repeated, and only the two bounds of section 7.3 may delay or skip rows |
| Log rotation every second, and `log_truncate_on_rotation` | 4 | yes | Only records that PostgreSQL truncated unread are lost, and they are counted |

The phase is the first phase of section 14 that builds what the fault acts on. The faults of phase 2 are the metric faults named for phases 2 and 6 in section 14 bis, and a pass condition about events or server logs applies from phase 3 or 4. The XS draw picks only among the faults marked for it whose phase is built. The others need a standby, a CNPG cluster, a memory cgroup or a change of the system clock, or last an hour, and run every night.

Delivery is checked record by record. Metrics are checked per export, on the series of snapshot entries, so without the self-metrics and the built-ins that the launcher computes (section 6.10). `argus_self_export_dropped_points_total` does not rise, and the series received never exceed that export's `argus_self_series`. They equal it while every entry is exported. Since the gauge also counts the entries that have stopped being exported (section 6.9), the series received may fall short of it only while one has stopped: its last counted run did not end `ok`, or a skip that stops it is newer than that run. The check names those entries. A series missing from an export counts as a gap only when that check fails (a series whose winner stopped during an export may be missing from that one, section 6.3), because the rows of a query can come and go with the data: CNPG's `backends` query returns a row only for a state that some session is in. Metrics are also checked for decreasing counters without a new start time and for series that should have disappeared.

| Suite | When |
|---|---|
| Tier XS, with two faults chosen at random among those marked for the XS suite, and the seed printed | By hand, on request |
| Tier S with the comparison, tier M and all faults whose phase is built | Every night, on every supported PostgreSQL major |
| Tier L and the 24-hour soak | Once after phase 4, before the first full release; then every week |
| Tier XL and the 7-day soak | Once after phase 4, before the first full release; then before every release |

Paired comparisons run on a dedicated machine; shared runners are used for functional checks only. The 24-hour soak runs on a self-hosted runner. The 7-day soak runs on the dedicated machine under a timer, and the release job checks its report, from the first full release on.

## 14. Delivery plan

| Phase | Content | Exit criteria |
|---|---|---|
| 0. Prototype (thrown away) | The questions of section 15 | Every item answered with a measurement or a test (section 15) |
| 1. Core crate | Pull-request and release pipelines; parser, definitions, conversion, snapshot, OTLP encoding, HTTP client, pattern matcher | Unit, fuzz and conformance tests pass in the pipeline |
| 2. Metrics in PostgreSQL 18 and 19 | Launcher, collectors, metrics exporter, built-ins, self-metrics, `argus.status()`; deb, rpm and OCI extension image | Every package installs and loads on 18 and 19, amd64; integration and end-to-end tests, which check S1 to S8 without load |
| 3. Events | Logs exporter, event files, both modes, cursor store | Integration tests for windows, caps and crash between export and cursor write; event load and faults of sections 13.4 and 13.5 pass |
| 4. Server logs | `jsonlog` reading in the logs exporter | End-to-end test on a self-managed server; rotation and restart tests; server log load and faults of sections 13.4 and 13.5 pass |
| 5. CNPG | CNPG example and verification of the OCI extension image | CNPG end-to-end test on kind; series parity with the target CNPG Monitoring page; the failover fault of section 13.5 without load passes |
| 6. PostgreSQL 16 and 17 | Build matrix, `LOGIN` role on 16, `pg_stat_wal` columns of 16 and 17 | Phase 2 tests on 16 and 17 |

Section 14 bis lists the exit criteria of phases 2, 5 and 6 that need more than a development machine.

The order of the phases is 1, 2, 5, 6, 3, 4. Phases 3 and 4 run their tests on PostgreSQL 16 to 19, and phase 4 also checks the log shape on CNPG. Tier XL and the 7-day soak run once, after phase 4 and before the first full release.

## 14 bis. Checks run later

These exit criteria of phases 2, 5 and 6 need an arm64 runner, the release pipeline, CI or the dedicated machine of section 13.5. A phase is complete when its row in section 14 and its rows here pass.

| Check | Phase | Runs on |
|---|---|---|
| Every package installs and loads on 18 and 19, arm64 | 2 | CI, arm64 runner |
| The deb, rpm and OCI extension image are published on release | 2 | Release pipeline |
| S1 to S8 targets met under load, S6 included | 2 | Dedicated machine |
| Tiers S and M of section 13.4 and the metric faults of section 13.5 pass; tier L and the 24-hour soak are not run in this phase | 2 | CI and the dedicated machine, as section 13.5 assigns them |
| The CNPG end-to-end test runs in CI (section 13.1) | 5 | CI |
| The failover fault of section 13.5 under tier M load, with its event conditions | 5 | Dedicated machine, after phase 3 |
| Stress tiers S and M and the metric faults on 16 and 17 | 6 | CI and the dedicated machine |

## 15. Prototype results

A throwaway pgrx extension tested the questions below on 2026-11-24: on PostgreSQL 16.16, 17.12, 18.7 and 19.0 built by cargo-pgrx 0.20.1 (assertions enabled), with Rust 1.99.1 on Linux 6.14, and for P3, P12 and P15 also on CNPG's `postgresql:18.7-minimal-trixie` image in kind, under an operator built from CNPG commit `e9eec0d`. Measurements are in appendix B.5 to B.8.

| ID | Question | Result | Effect on this design |
|---|---|---|---|
| P1 | Does a manually armed `STATEMENT_TIMEOUT` cancel an SPI query in a collector? | On 16 to 19, `pg_sleep(30)` with a 1 s timer failed with 57014 after 1 000 ms, the next job ran, and the collector exited with 0. `lock_timeout` as a job setting gave 55P03 after 1 000 ms. On 17 to 19, with a server `transaction_timeout` of 3 s, a 5 s job ended in FATAL unless the timer was reset to 0 first. | Confirms section 6.8 |
| P2 | Do the workers start on a hot standby, and is a promotion seen within one round? | On 16 to 19 the launcher and collectors ran on a streaming standby. The launcher saw the end of recovery at its next round, 3 to 160 ms after `pg_ctl promote` returned, with the same PID. | SPI must not assign an XID (P16) |
| P3 | What does one collector run cost per database? | On CNPG's build: 3.2 to 3.3 ms for a trivial job (6.3 ms at first contact with a database), 5.3 to 5.7 ms for CNPG's two all-database queries (7.1 ms), 13.2 to 13.4 ms for the 18 statements of CNPG's default set on PostgreSQL 18 without `pg_database`, against 10.3 ms for the same statements in a new client session and 4.3 ms in a kept one. | Appendix B.3 holds within 13 % |
| P4 | How fast is `shm_mq`, and what does the launcher see when a collector dies? | 20 to 24 million 128-byte samples per second one per message, 140 to 166 million in batches of 64. A sender that exited mid-run was seen 0.01 ms after its last message, without the end marker; one that exited before attaching, about 1 ms after registration. | None |
| P5 | Does HTTP export stay on one thread? | On 18, with the server under `strace -f`, 250 export attempts covering success, NXDOMAIN, refused connections, TLS success, an unknown CA, a name mismatch and hung endpoints made no `CLONE_THREAD` call. ureq's default resolver, as a control, made 13 in 3 s. | Thread test method (13.2) |
| P6 | Does SIGTERM during a hung request end an exporter within the S3 bound? | On 18 the metrics exporter exited 8 ms after SIGTERM and the logs exporter after 1.00 s with `shutdown_flush_timeout = 1s`; fast and smart shutdown took 0.10 s and 1.10 s. An in-process lookup against an unresponsive name server held the exporter for 10 s. With the lookup in a child process, on 16 to 19, the exporter and the child were gone 3 to 4 ms after SIGTERM. | Lookups in a child process (9.1) |
| P7 | Are `jsonlog` timestamps read back as the right instants? | The method of section 8.2 got 31 of 32 instants on 16 to 19, including `IST` in three zones, both readings of New York's repeated hour, Lord Howe's half-hour shift, and records every 10 or 20 minutes across the same-abbreviation shifts of Moscow 2014 and Pyongyang 2015. The miss is the designed fallback: the first record of a file inside such a shift. `timestamptz` input with the session time zone set to the zone got 25 on 18 and 19; on 16 and 17, without the abbreviation, 23. Malformed lines came back as errors. | Section 8.2 |
| P8 | Can a worker with no database check CONNECT and role membership? | 63 CONNECT checks and the `pg_monitor` and superuser checks for 8 roles equalled `has_database_privilege` and `pg_has_role` on 16 to 19, also after grants and roles changed. A database marked invalid (by setting `datconnlimit = -2`, the state an interrupted `DROP DATABASE` leaves) still had `datallowconn` true, and connecting to it ended in FATAL. | Invalid databases skipped (3.2) |
| P9 | Do files in `pg_stat_tmp/pg_argus` survive restarts, and what do the copy tools do with them? | They survived a fast restart, a crash restart and crash recovery on 16 to 19. `pg_basebackup` copied none of them, and `pg_rewind` deleted the target's. | Section 3.5 |
| P10 | How much memory does a series take? | The prototype: 91 to 325 bytes allocated (112 to 505 resident) per series at 50 000 series; encoding all of them took 25 to 37 ms and at most 2.6 MB more. The core crate: appendix B.7. | S5 holds |
| P11 | Can a `NOLOGIN` role run collectors? | Yes on 17 to 19 with `BGWORKER_BYPASS_ROLELOGINCHECK`; without the flag, and on 16, the connection ended in FATAL. | None |
| P12 | Does a CNPG image-volume extension load with `shared_preload_libraries`, and do ConfigMap updates reach the launcher? | The library loaded from `/extensions/<name>/lib`. Two ConfigMap changes reached the launcher after 65 s and 55 s, through a `..data` link swap that gave the file a new inode and modification time; in the second the size stayed the same. | Inode compared (3.2); headers of the operand image (11.2) |
| P13 | Does the DSM hand-off survive restarts without leaking segments? | Under 1 000 random SIGTERMs of the launcher, the exporter or both, on 16, 18 and 19, `/dev/shm` held 2 or 3 segments after the loop and none after stop, also after 5 crash restarts. About 145 requests per run found their segment already gone, and about 650 outcomes came from an earlier launcher. | Restart rules (3.4) |
| P14 | Do the collector signal handlers and the allocator end a worker cleanly? | On 16 to 19, `pg_cancel_backend` cancelled the query and the next job ran; `pg_terminate_backend` ended the collector with FATAL and exit code 1 in 10 ms; `DROP DATABASE ... WITH (FORCE)` took 0.12 s, and without `FORCE` it failed after 5.01 s; a failed 4 GiB Rust allocation ended the worker with FATAL and exit code 1. No crash restart. | Allocator detail (S1) |
| P15 | Do pg_argus server-log records match CNPG's? | For an error, a PL/pgSQL error with context, a warning with detail and hint, and a connection FATAL, the `record` keys and value formats were the same. CNPG adds `sql_state_code` `00000` to LOG records, and its record time is when the instance manager handled the line. | Section 8.3 |
| P16 | Does the restricted security context block role changes while the default queries still run? | `set_config('role', ...)` failed with 42501. Without the context, the role stayed changed for every later job of the run; without the GUC nesting level, a `work_mem` set by one job reached the next. All 14 CNPG default queries, their one predicate and the 6 built-ins gave the same status and columns with and without the context. | Section 6.8 steps 1 and 6, SPI mode |

The prototype did not cover these points:

- P3, P5 and P6 ran on PostgreSQL 18 only, P13 on 16, 18 and 19, and P12 and P15 on CNPG's 18.7 image only. The child-process lookup ran on 16 to 19 in a separate worker, not together with ureq. The phase 2 and phase 6 tests repeat all of them on every supported major.
- The prototype's exporters ran without `InitPostgres`, as section 3.1 specifies. In P8 a `DROP DATABASE` completed while the launcher ran, but the launcher's `CHECK_FOR_INTERRUPTS()` after every wake and its `SIG_IGN` for SIGINT were not prototyped.
- The launcher's path for an exporter that exits while it holds a request: in P13 the restarted exporter always marked the request first.
- The built-in SQL for `sync_replicas`: the prototype ran the older query that reads `synchronous_standby_names`. An explicit template database, `<prefix>_last_error` and the anchored WAL file pattern were not run either.
- The previous-zone retry and the `no_match` case of section 8.2, and a change of `log_timezone` while the exporter reads.
- `prepare_mut` with `open_cursor` in pgrx (section 6.8), read from the pgrx source only.
- `BGWORKER_INTERRUPTIBLE` on PostgreSQL 19, checked in the source only.
- Reloading query files (section 6.5). The prototype showed only that a ConfigMap change reaches the launcher; patterns and a ConfigMap mounted without `items` were not tried.
- The child-process lookup under SELinux in enforcing mode, checked in the policy sources only, and with systemd-resolved, nscd or sssd. On Alpine and Rocky Linux 9 only `getent` itself was tried, outside PostgreSQL.
- The comparison of appendix B.4 with Rust crates (see B.4).
- The stress, performance and resilience tests of sections 13.3 to 13.5, including the catch-up runs and the clock-step handling of section 7.3. No figure there has been measured.
- The collector deadlines of section 3.3, the `getent` reaping and the core limit of section 9.1, the resumed exports of section 9.3 and the last-active times of section 7.3.
- Event queries (section 7), the server-log reader apart from timestamps (section 8.2) and the retry rules (section 9.3) were not prototyped.

## 16. Alternatives considered

| Alternative | Why not |
|---|---|
| A standalone agent outside PostgreSQL | Reaches managed services and has no crash risk for the server, but needs a separate process, credentials and a `pg_hba.conf` entry on every server. Managed services are out of scope, so the extension's deployment model wins. |
| Collectors as client sessions over the local socket (what CNPG and pg_cron do) | Needs authentication setup. The sessions are client backends, so smart shutdown waits for them, and the launcher gets no SIGTERM until they close. Pooled sessions block `DROP DATABASE`. |
| One long-lived collector per database | Blocks `DROP DATABASE` permanently and holds a worker slot per database. |
| A launcher that also sends the exports | Simpler, but a hung endpoint would stop planning and the draining of collector queues for up to the retry deadline, and collectors would wait inside open transactions. |
| The OpenTelemetry Rust SDK | No observable histogram, SDK-chosen start times, and threads in its readers and processors. |
| OTLP/gRPC | Not faster for sequential exports (appendix B.4), 4 MiB default message limit, needs tokio and threads. |
| `getaddrinfo` in the exporter with glibc's resolver timeouts lowered | Shutdown waits about 1 s per name server, and longer with partial answers, TCP fallback, systemd-resolved, nscd or musl. It also depends on glibc's internal resolver state. |
| A DNS client in the exporter on a non-blocking UDP socket | Interruptible, but it bypasses `nsswitch.conf` and has to reimplement search lists, `ndots` and the TCP fallback. |
| `emit_log_hook` for server logs | Out of scope for v1 (section 1.2). |
| Translating CNPG files to the OpenTelemetry Collector's `sqlqueryreceiver` | No histograms, no database fan-out or patterns, no `predicate_query`, `runonserver`, `primary`, `MAPPEDMETRIC` or `DURATION`. |

## Appendix A. Upstream facts this design depends on

Versions: PostgreSQL `REL_18_STABLE` (facts not checked by the prototype were checked against 18.7); CNPG `main` at `b379692e`, whose monitoring page, default queries and metrics code are the same in the parity target, 1.31.0-rc1; pgrx v0.20.1; ureq 3.5.2; opentelemetry-proto 0.33.1; OpenTelemetry Collector `main` (release v0.166.0).

| Fact | Source |
|---|---|
| A background worker skips client authentication | `src/backend/utils/init/postinit.c:882-895` |
| An exit that skips `proc_exit` cleanup counts as a crash even with code 0 or 1 | `src/backend/postmaster/postmaster.c:2624-2631` |
| Exit code 0 unregisters a background worker; nothing restarts during shutdown | `postmaster.c:2664-2673, 4186-4192` |
| Signal handlers are installed with `SA_RESTART` | `src/port/pqsignal.c:141` |
| The default SIGTERM handler of a worker raises `FATAL` inside the handler | `src/backend/postmaster/bgworker.c:703-711` |
| `jsonlog` writes `DEBUG` for all debug levels | `src/backend/utils/error/elog.c:3739-3744` |
| Truncate-on-rotation reopens a file with mode `"w"`; `current_logfiles` lists only the current files | `src/backend/postmaster/syslogger.c:1318-1322, 1477` |
| A background worker can run with no database | `postinit.c:1020-1033` |
| CONNECT privilege is checked for workers; database and role connection limits are not | `postinit.c:372, 390-397`; `miscinit.c:873-876` |
| `BGWORKER_BYPASS_ROLELOGINCHECK` exists in 18, not in 16 | `src/include/postmaster/bgworker.h:157` |
| A worker starts with signals blocked and must call `BackgroundWorkerUnblockSignals` | `src/backend/utils/init/miscinit.c:150-155`; `bgworker.c:927` |
| The transaction timer is armed at transaction start when `transaction_timeout` is not zero and raises FATAL; the assign hook arms it only when no timer runs | `xact.c:2231-2232`; `postgres.c:3495-3504, 3610-3613` |
| `statement_timeout` is armed only on the client protocol path | `src/backend/tcop/postgres.c:2791-2818` |
| The `STATEMENT_TIMEOUT` handler is registered for workers, and SIGINT cancels the current action in database-connected workers | `postinit.c:758-761`; `bgworker.c:753-758` |
| Smart shutdown waits for client backends, then signals workers | `src/backend/postmaster/postmaster.c:2881-2918` |
| The postmaster forwards SIGHUP to all children | `postmaster.c:2004-2006` |
| `ConsistentState` workers start on a hot standby | `postmaster.c:4199-4200` |
| `DROP DATABASE` and related commands fail after 5 s if another process is connected | `src/backend/storage/ipc/procarray.c:3763-3823`; `src/backend/commands/dbcommands.c:1423, 1807, 1987, 2116` |
| The autovacuum launcher lists databases with a direct catalog scan | `src/backend/postmaster/autovacuum.c:1825-1828` |
| `pg_basebackup` copies `pg_stat_tmp` without its files; `pg_rewind` removes the target's files there | `src/backend/backup/basebackup.c:157-160`; `src/bin/pg_rewind/filemap.c:117-123, 715-723` |
| `DROP DATABASE` marks the database invalid (`datconnlimit = -2`) before removing it; connections to an invalid database are refused and autovacuum skips it | `src/include/catalog/pg_database.h:124`; `src/backend/commands/dbcommands.c:1838, 3238-3240`; `postinit.c:1090-1094`; `autovacuum.c:1838` |
| A background worker gets a ProcSignal slot only in `InitPostgres`; `DROP DATABASE` and related commands and their replay, and the replay of `CREATE DATABASE ... STRATEGY FILE_COPY`, wait for every slot to absorb a barrier, without a timeout | `postinit.c:752`; `src/backend/storage/ipc/procsignal.c:433-466`; `dbcommands.c:1876, 2127, 3377, 3444`; `src/backend/commands/tablespace.c:522, 1544` |
| `DROP TABLESPACE` waits for that barrier on the primary only when files linger after its first attempt; its replay always waits | `src/backend/commands/tablespace.c:499-522, 1544` |
| On PostgreSQL 19 with `wal_level = replica`, the first logical slot, also the temporary one of `REPACK (CONCURRENTLY)`, its replay, and the end of recovery of a server that has a valid logical slot wait for a barrier | 19.0 `src/backend/replication/logical/logicalctl.c:442, 766`; `src/backend/commands/repack_worker.c:252-254` |
| A process without a database never reaches `initialize_acl()`, so its role membership cache is not invalidated | `postinit.c:1033, 1179` |
| A system cache entry expands out-of-line attributes; a process without a database cannot open a TOAST table | `src/backend/utils/cache/catcache.c:2175-2195`; `src/backend/utils/cache/relcache.c:356` |
| `DISCARD ALL` releases session-level advisory locks with `LockReleaseAll(USER_LOCKMETHOD, true)` | `src/backend/commands/discard.c:74`; 19.0 line 75 |
| On PostgreSQL 19, `CREATE DATABASE ... TEMPLATE`, `DROP DATABASE`, `RENAME` and `SET TABLESPACE` send SIGTERM to `BGWORKER_INTERRUPTIBLE` workers connected to the database, every 100 ms for up to 5 s | 19.0 `src/include/postmaster/bgworker.h:62-67`; `procarray.c:3815-3823`; `bgworker.c:1419-1466`; `dbcommands.c:1416, 1802, 1988, 2117` |
| CNPG rolls the instances when `projectedVolumeTemplate` changes | `internal/controller/cluster_upgrade.go:536-565` |
| A segment created with no resource owner stays mapped until detached or until the process exits | `src/backend/storage/ipc/dsm.c:508-513` |
| Read-only SPI refuses statements that are not read-only, which includes every utility statement | `src/backend/executor/spi.c:1759-1763, 2672-2673` |
| pgrx passes `read_only` true to SPI until the transaction has an XID; `update` and the `*_cursor_mut` methods assign one; a `prepare_mut` statement runs with `read_only` false | `pgrx/src/spi.rs:239-263`; `spi/client.rs:33-40, 95, 166, 180`; `spi/query.rs:350-382` |
| PostgreSQL runs user code under `SECURITY_RESTRICTED_OPERATION` with a GUC nesting level that it rolls back afterwards | `src/backend/commands/vacuum.c:2286-2324`; `analyze.c:341-344, 850`; `matview.c:192-195, 370` |
| Server-log timestamps are `%Y-%m-%d %H:%M:%S` with milliseconds and `%Z`, in `log_timezone` | `elog.c:2710-2717` |
| An ambiguous local time resolves to the later instant at a fall-back transition | `src/backend/utils/adt/datetime.c:1722-1724` |
| `jsonlog` omits `state_code` for code 0 and `remote_port` when it is empty; csvlog always writes the state code | `jsonlog.c:163-168, 212-214`; `csvlog.c:166` |
| Every child of the postmaster leads its own process group, and the postmaster signals the group | `src/backend/utils/init/miscinit.c:141`; `src/backend/postmaster/postmaster.c:3444-3472` |
| Background workers have the default SIGCHLD action | `src/backend/postmaster/bgworker.c:778` |
| SELinux lets `postgresql_t` run ordinary binaries | `policy/modules/services/postgresql.te`: refpolicy `main` line 341, Fedora `rawhide` line 352 |
| Schema and role names starting with `pg_` are rejected | `src/backend/commands/schemacmds.c:106-110`; `src/backend/commands/user.c:351-356` |
| `jsonlog` keys | `src/backend/utils/error/jsonlog.c` |
| pgrx `enable_spi_access()` forces `RecoveryFinished`; `worker_continue()` always returns true; `connect_worker_to_spi` passes no flags | `pgrx/src/bgworkers.rs:543-548, 190, 195-209` |
| CNPG builds the server version as `n / 10000`, `(n / 100) % 100`, `n % 100` (18.7 is 18.0.7) | `pkg/management/postgres/utils/version.go:43-55` |
| CNPG picks the application database for default queries | `internal/management/controller/instance_controller.go:1050-1053`; `api/v1/cluster_funcs.go:604-623` |
| CNPG's exporter keeps no idle connections | `pkg/management/postgres/pool/pool.go:130-131` |
| CNPG treats an instance as primary when `standby.signal` is absent | `pkg/management/postgres/instance.go` `IsPrimary`, lines 1145-1163 |
| CNPG blocks the logging parameters and writes csvlog | `pkg/postgres/configuration.go:503-528, 563-566` |
| CNPG log record keys and line shape | `pkg/management/postgres/logpipe/loggingCollector.go:52-79`; `logpipe/writer.go:39-41` |
| CNPG exports logs over OTLP from merge commit `e9eec0d` (PR 11783); machinery maps JSON lines, otelzap maps the zap logger name to the scope, message to body, fields to attributes | `cloudnative-pg/machinery` v0.7.0 `pkg/log/otel.go`; `opentelemetry-go-contrib` `bridges/otelzap/v0.21.0` `core.go:218-266` |
| CNPG accepts dotted parameter names | `internal/webhook/v1/cluster_webhook.go:1257-1261` |
| CNPG sets `max_worker_processes = 32` | `pkg/postgres/configuration.go:571` |
| CNPG image-volume extension fields; projected volume at `/projected` | `api/v1/cluster_types.go:1817-1863`; `pkg/postgres/configuration.go:184` |
| CNPG instance pod environment (`POD_NAME`, `NAMESPACE`, `CLUSTER_NAME`, no `POD_UID` or `NODE_NAME`) | `pkg/specs/pods.go:141-181` |
| CNPG's declarative `Database` drops without `FORCE` | `internal/management/controller/database_controller_sql.go:233` |
| The target CNPG Monitoring page: query format, `target_databases` with an explicit template database, predefined metrics | `docs/src/monitoring.md` |
| An exact `target_databases` name bypasses the template filter, which applies to patterns only | `pkg/management/postgres/metrics/collector.go:251-289` |
| CNPG counts as WAL segments only files whose whole name is 24 hexadecimal digits | `pkg/management/postgres/webserver/metricserver/wal.go:147` |
| `sync_replicas{observed}` counts `sync` and `quorum` standbys on the primary and is -1 on failure; `replicas_diverged` comes from the `Cluster` status | `pkg/management/postgres/webserver/metricserver/pg_collector.go:546-586, 609-616, 642-655` |
| `cnpg_last_error` is set by user-query errors | `pkg/management/postgres/metrics/collector.go:357-361` |
| CNPG Monitoring runs queries on scrape and caches them for `metricsQueriesTTL`, 30 s by default; `cache_seconds` is not implemented | `pkg/management/postgres/webserver/metricserver/pg_collector.go:328-351`; `api/v1/cluster_types.go:2680-2686`; `docs/src/monitoring.md:872` |
| CNPG parses `pg_version` and never reads it; pairs label values by position; keeps the rest of a row whose histogram fails; returns no error on a column count mismatch | `pkg/management/postgres/metrics/parser.go:59-60`; `mappings.go:72-79`; `collector.go:476-482, 505-521, 547-558` |
| The postmaster treats an unknown child's exit status other than 0 or 1 as a crash | 18.7 `postmaster.c:2543-2547`; 19.0 `postmaster.c:2581-2585`; 17.12 `postmaster.c:2805-2807` |
| OTLP histograms: the count equals the sum of the bucket counts | `opentelemetry-proto` `src/proto/tonic/opentelemetry.proto.metrics.v1.rs:480` |
| `ureq` spawns a thread for DNS when a timeout applies; `Transport` is pluggable | `src/unversioned/resolver.rs:113-147`; `src/unversioned/transport/mod.rs:290-337` |
| `opentelemetry-proto` messages without tonic; `LogRecord.event_name` present; `opentelemetry_sdk` is a required dependency whose features `metrics` and `logs` enable | `opentelemetry-proto/Cargo.toml` features and `[dependencies.opentelemetry_sdk]`; `src/proto/tonic/opentelemetry.proto.logs.v1.rs:199` |
| Collector OTLP/HTTP default body limit 20 MiB; gRPC uses the gRPC default (4 MiB) | `config/confighttp/server.go:35, 216-227`; `config/configgrpc/configgrpc.go:486-487` |
| OTLP: same protobuf for HTTP and gRPC, unary gRPC calls, `http/protobuf` as the default transport, retry rules | opentelemetry.io/docs/specs/otlp and opentelemetry.io/docs/specs/otel/protocol/exporter |

## Appendix B. Measurements

Hardware: AMD Ryzen 7 5800X (8 cores, 16 threads), Linux 6.14, Docker 29.2.1. PostgreSQL 18.7 from `ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:13f5dc1b42c5d96233724be976740df031136ca013f98a56a2877a62b362b453`, local socket, trust authentication. `pgbench -n -c1`, each case 8 to 10 s, the stated number of runs.

### B.1 Session and worker start

| Case (3 runs) | Latency per transaction |
|---|---|
| Kept session, `SELECT 1` | 0.018 ms |
| New client session per transaction (`-C`), `SELECT 1` | 1.749, 1.753, 1.748 ms |
| Kept session, three `SET`s and `SELECT 1` | 0.062, 0.063, 0.063 ms |
| Same, with `debug_parallel_query = on` so each execution starts one dynamic background worker | 3.231, 3.232, 3.245 ms |
| 11 monitoring queries in one read-only transaction, kept session | 1.538, 1.542, 1.541 ms |
| Same, new session per transaction | 5.722, 5.732, 5.719 ms |

A new client session costs about 1.7 ms. A dynamic worker start, including parallel-query setup, costs about 3.2 ms. A cold session adds about 2.5 ms of catalog loading for typical monitoring queries.

### B.2 Query rounds over a database with 200 tables

The database has 200 tables, each with a primary key, one secondary index and 100 rows, analysed.

| One round in one database (2 runs) | Kept session | New session |
|---|---|---|
| 10 per-database queries (`pg_stat_user_tables`, `pg_statio_user_tables`, `pg_stat_user_indexes`, relation sizes, database size, frozen-xid age, functions, vacuum times, locks, per-schema counts) | 9.4, 10.3 ms | 16.3, 17.5 ms |
| 40 cluster-wide queries (20 distinct, each twice) | 4.6, 4.6 ms | 9.8, 9.4 ms |
| All 50 | 15.4, 13.9 ms | 26.0, 23.3 ms |

### B.3 Expected cost of 100 databases every 15 s

A collector run costs about the "new session" figure, minus 1.7 ms for the client connection, plus 3.2 ms for the worker start.

| Case | Work per 15 s | Share of one core |
|---|---|---|
| 40 cluster-wide queries once, 10 per-database queries in each of 100 databases (101 collector runs per round) | about 1.85 s | about 12 % |
| Same queries on kept sessions, for comparison | about 1.0 s | about 6.6 % |
| All 50 queries in all 100 databases | about 2.6 s | about 17.5 % |

With two collectors running at once, a round takes about 0.9 s of wall time. The 10 per-database queries produce about 4 000 series per database here, so 100 databases give about 400 000 series per round. That is eight times the default `max_series_total`. At this scale the number of series is the limit before CPU: per-table queries over many databases need aggregation in SQL or a longer interval.

### B.4 OTLP/HTTP and OTLP/gRPC

A Go exporter built on the OpenTelemetry Go SDK 1.47.0 sent one gauge with four string attributes per point, one request at a time, over loopback, to in-process receivers. Three runs of 2 s each.

| Points | Compression | OTLP/HTTP (ms per export) | OTLP/gRPC (ms per export) |
|---|---|---|---|
| 1 000 | gzip | 4.03, 4.09, 4.29 | 4.42, 4.32, 4.30 |
| 1 000 | none | 3.48, 3.39, 3.39 | 3.51, 3.62, 3.59 |
| 10 000 | gzip | 35.8, 34.1, 34.6 | 35.0, 37.8, 38.0 |
| 10 000 | none | 31.5, 29.4, 29.4 | 33.4, 32.2, 33.3 |
| 48 000 | gzip | 217.7, 207.8, 206.7 | rejected: message over 4 194 304 bytes after decompression |

OTLP/HTTP was as fast or up to 12 % faster; gRPC allocated about 20 % fewer bytes. Both pay one round trip per export when requests are sequential. The measurement is in Go. The prototype did not repeat it in Rust: B.7 measures encoding only and B.8 shutdown behaviour, and gRPC is out of scope for v1.

### B.5 Collector runs

CNPG's `postgresql:18.7-minimal-trixie` image in kind (Kubernetes 1.35.8) on the same host, 100 databases plus `postgres`. Times run from `RegisterDynamicBackgroundWorker` to the worker's exit, as the launcher sees them, two rounds over all 100 databases.

| Jobs in one run | Median | p95 |
|---|---|---|
| `SELECT 1` | 3.2 to 3.3 ms (6.3 ms at first contact with a database) | 3.5 to 4.2 ms |
| CNPG's all-database queries, `pg_extensions` and `lo_pages` | 5.3 to 5.7 ms (7.1 ms at first contact) | 5.8 to 12.3 ms |
| The 18 statements of CNPG's default set on PostgreSQL 18 without `pg_database`: 12 queries, one predicate, 5 built-ins | 13.2 to 13.4 ms | 15.9 to 25.9 ms |
| The same plus CNPG's `pg_database` query, which sizes all 101 databases | 71.9 ms | 73.4 to 73.7 ms |

The 18 statements in one transaction took 4.3 ms in a kept session and 10.3 ms in a new session (`pgbench`), so a collector run costs a new session plus about 3 ms. With CNPG's default queries, 100 databases take about 0.6 s of collector time per round: 100 runs of the two all-database queries and one run of the full set in the default database. That is about 4 % of one core at a 15 s interval.

### B.6 Result queue

A dynamic worker sends to a receiver that polls `shm_mq_receive` without blocking and waits on its latch, as the launcher does. PostgreSQL 16 to 19, pgrx development builds.

| Messages | Queue | Samples per second |
|---|---|---|
| One 128- or 256-byte sample per message | 256 KiB | 20.6 to 24.4 million |
| One 128-byte sample per message | 64 KiB | 19.7 to 21.1 million |
| 64 samples of 128 bytes per message | 256 KiB | 140 to 166 million, and one run at 46 million on 17 |

### B.7 Snapshot memory and encoding

The core crate, glibc malloc, `opentelemetry-proto` 0.33.1 and prost 0.14.6; 50 000 series encoded into 25 requests of 2 000 points (`cargo bench --bench snapshot_memory`, AMD Ryzen 7 5800X, Linux 7.0, release build; median of five exports, encoding only; measured on 2026-11-26 at commit c1443e8). Resident memory is after a second round of results. The second number is the highest one: after every series was replaced by another during an export.

| Shape | Allocated per series | Resident per series | Encoded per point | Export | Largest request | Extra memory during export |
|---|---|---|---|---|---|---|
| CNPG-like mix: table rows with 2 labels and 20 counters, backend rows with 4 labels, histograms with 15 bounds | 76 B | 144 B, 184 B | 101 B | 29 ms | 680 KB | 1.5 MB |
| Every series with its own 4 labels of about 32 bytes | 232 B | 603 B, 720 B | 230 B | 39 ms | 460 KB | 1.3 MB |

The second shape takes 29 MiB for 50 000 series, 34 MiB at the highest. An export of more than one request keeps 16 bytes per series for its winners (section 6.3). If every series is replaced by another during the export, it keeps at most 1.9 MB for the winners and the added series.

### B.8 Shutdown, DNS and hand-off

| Case | Result |
|---|---|
| SIGTERM to the metrics exporter during a request to an endpoint that never answers | Exit after 8 ms |
| The same for the logs exporter, `shutdown_flush_timeout = 1s` | Exit after 1.00 s, when the final send timed out |
| `pg_ctl stop -m fast` or `-m smart` during such a request | 0.10 s with the metrics exporter, 1.10 s with the logs exporter |
| In-process `getaddrinfo`, unresponsive name server, `listen_addresses = 'localhost'` | 10.0 s; SIGTERM waited 9.7 s |
| Child-process lookup of a name in `/etc/hosts`, about 1 900 in a row | Median 1.0 to 1.1 ms, p99 1.2 ms; one thread, constant descriptors, no zombie |
| The same against an unresponsive name server, SIGTERM to the exporter | Exporter gone after 3 to 4 ms, child gone |
| The same, `pg_ctl stop -m fast`, `smart`, `immediate` | 0.10 to 0.20 s, child gone |
| The same, `DROP DATABASE` meanwhile | 0.02 to 0.34 s |
| The same, postmaster killed with SIGKILL | Exporter gone after 3 to 5 ms, child gone |
| The same, exporter killed with SIGKILL | Connections accepted again after 0.08 to 0.11 s; the child outlives the exporter and maps no shared memory |
| `getent` replaced by one that ignores SIGTERM, 1 s deadline | Lookup failed after 1.00 s, child killed |
| Under `strace -f`, 46 lookups | No `CLONE_THREAD` call |
| 1 000 random SIGTERMs of the launcher, the exporter or both, 1 MB requests, restart delay 0 | 2 or 3 `PostgreSQL.*` segments in `/dev/shm` after the loop, none after stop |

The in-process case ran on PostgreSQL 18.7 (Ubuntu 25.04, glibc 2.41), the child-process cases on PGDG's 16.16, 17.12, 18.7 and 19.0 (Debian 13, glibc 2.41), in containers whose only name server, 10.255.255.1, never answered.

## Appendix C. Prior art

Surveyed 2026-11-23.

| Project | What it does | Relation to pg_argus |
|---|---|---|
| CNPG Monitoring | Custom SQL queries served as Prometheus metrics by the instance manager | Origin of the query format; its 1.31 documentation page is the parity target |
| CNPG log export (pull request 11783) | Instance manager exports PostgreSQL logs over OTLP | Covers server logs on CNPG |
| cbandy/pg_otel | pgrx, logs (`emit_log_hook`) and traces over OTLP/HTTP; no release | Same process and threading choices; no metrics |
| its-the-shrimp/pg_otel_exporter | pgrx, traces, logs, a fixed metric set | No custom queries |
| neteye-platform/pg-otel | pgrx, plan-node spans | Traces only |
| DataDog/pg_tracing | C, server-side spans, OTLP/JSON from a worker | Traces only; last release March 2025 |
| ClickHouse/pg_stat_ch | Per-query events as OTLP logs over gRPC | Events from executor hooks, not from SQL |
| OpenTelemetry Collector `postgresqlreceiver` | Fixed metrics, query samples as events, external | No user queries |
| OpenTelemetry Collector `sqlqueryreceiver` | User SQL to metrics and logs, external | Missing parts of the CNPG format (section 16) |
| prometheus-community postgres_exporter | Prometheus pull; its `queries.yaml` is the ancestor of the CNPG format | Prometheus only; the custom-query flag is deprecated |

## Appendix D. YAML differences from CNPG

pg_argus reads YAML 1.2 with `granit-parser` 2.2.0 and CNPG reads it with `go.yaml.in/yaml/v4` 4.0.0. Section 5 lists the limits and the differences in character and document handling. The remaining ones are rare forms:

| Form | CNPG | pg_argus |
|---|---|---|
| U+2028 or U+2029 anywhere | Line break | Refused |
| An anchor or alias name that ends in `:` | A mapping key or an alias key | Refused |
| A tab after an anchor, a tag, `?` or `:` at the start of a line, before its text | Refused | Read |
| A multi-line flow collection with a `:` or an entry's key at or below its key's indentation | Refused | Read |
| A `%TAG` directive without a blank before its prefix | Refused | Read |
| `{:{a: b}}` and `{:[a]}` | A null key | Refused |
| A comment directly after `:` in a flow collection | Refused | Read |
| An anchor that contains itself | Accepted where it is not read | Refused |
| The start of the document after the first | Read up to two tokens | Some errors there are refused where CNPG accepts them, and some accepted where CNPG refuses them |
| A directive after `...` with no document after it, such as `%YAML 1.2` at the end of the file | Accepted in some forms | Refused in some of them |
| A tag or an anchor followed by plain text that starts with `:` in a flow collection | A key, or an error | Refused, also where it would be text (`[!!str ::1/128]`) |
| A byte order mark after the first characters of the first document, outside quoted and block text | Text, or ignored | Refused |
| Tag characters such as `{`, `#` or `!` in a tag | Go's set | YAML 1.2's set |
| A `%TAG` directive longer than 1024 bytes | Accepted | Refused |
| A block scalar header or flow collection on its own line at its key's indentation | Accepted | Refused |
| A multi-line implicit key with `:` on the next line, or `:x` after an alias or comment, in a flow collection | Accepted | Refused |
| A line of blanks and a tab around a block scalar, indented less than it, also when a comment follows | Refused | Accepted |
| A block scalar at the root with a tab before its header or text | Mostly read | Refused |
| A first line that starts with a tab, before a scalar at the root | Refused | Read, then refused as it is not a mapping |
| A block scalar at the root whose text holds `---` or `...` lines | Part of the text | Document marks |
| A `\|+` scalar that ends the file on a line of blanks | One line feed more | One line feed fewer |
| Two byte order marks at the start | Loses a character of a later line | Reads the text |
| The line number of a left-out node in a message | As in Go | May differ |
