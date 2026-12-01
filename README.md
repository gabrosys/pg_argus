# pg_argus

> This extension was built with AI assistance. Its quality and production readiness are still under review.

A PostgreSQL extension that runs SQL queries on a schedule and pushes their results as OpenTelemetry metrics over OTLP/HTTP. It runs inside the server as background workers, which connect without a password, a `pg_hba.conf` entry or a client connection slot. Query files use the custom-query format of [design section 5](docs/design.md#5-query-file-formats).

pg_argus exports metrics today. Events (query rows as log records) and server logs are specified in the [design](docs/design.md) but not built yet.

## How it works

```
query files --> launcher --> collectors (one database each) --> launcher --> metrics exporter --> OTLP/HTTP --> your collector
```

- The launcher reads the query files, plans which query runs in which database, and starts a collector per database when its queries are due.
- A collector connects to one database as `pg_argus.role`, runs its queries in read-only transactions with a statement timeout and a lock timeout, converts the rows to samples, sends them to the launcher, and exits.
- The launcher keeps the latest series in shared memory and builds the OTLP requests. It does no network I/O.
- The metrics exporter sends the requests. A slow or unreachable endpoint never delays the queries.
- Built-in metrics (collector up, PostgreSQL version, WAL, archive status, large objects, sync replicas) and self-metrics (`argus_self_*`) are exported with the query metrics. `argus.status()` shows the state of the workers.

## Compatibility

- PostgreSQL 18 and 19.
- Linux, amd64 and arm64. Pull requests test amd64 only. Pushes to main and manual runs of `ci.yml` also test arm64; the arm64 extension jobs use PGDG packages without assertions.

## Install

On a self-managed server, create the role, then set in `postgresql.conf`:

```sql
CREATE ROLE argus_monitor NOLOGIN IN ROLE pg_monitor;
```

```
shared_preload_libraries = 'pg_argus'
pg_argus.otlp_endpoint = 'https://collector.example.internal:4318'
pg_argus.metrics_files = '/etc/pg_argus/queries.yaml'
```

Raise `max_worker_processes` by 2 + `pg_argus.max_collectors` (default 2) and restart the server. `CREATE EXTENSION pg_argus` is needed only for `argus.status()`.

## Documents

- [Design](docs/design.md): scope, safety requirements, architecture, settings, query formats, export, self-metrics, installation and tests.
- [Stress harness](docs/stress.md): how to run `cargo xtask stress` and the `stress` workflow, what each tier and fault checks, and the latest results.

## Development

- Core crate, no PostgreSQL needed: `cargo test --workspace --exclude pg_argus --features test-support`.
- Extension: `cargo pgrx init`, then `cargo test -p pg_argus --features pg18,test-hooks` (or `pg19`). Most tests start their own servers and need Linux.
- Packages: `tools/package/deb.sh MAJOR`, `tools/package/rpm.sh MAJOR` and `tools/package/oci.sh MAJOR OPERAND_IMAGE` build in containers.
- Stress harness: `cargo xtask stress --tier xs --data-dir <dir>` (Linux, see [docs/stress.md](docs/stress.md)), or the manual `stress` workflow (Actions, run by hand).
- Lint: `cargo fmt --all --check`, `cargo clippy --workspace --exclude pg_argus --all-targets --features test-support -- -D warnings` and `cargo clippy -p pg_argus --all-targets --features pg18,test-hooks -- -D warnings`.

## Releases

release-please opens a release PR with the next version of the repository, derived from Conventional Commits. Every crate and the extension share that version. Merging the PR tags the release `vX.Y.Z`, attaches the deb and rpm packages for PostgreSQL 18 and 19 on amd64 and arm64 to it, and pushes the extension image `ghcr.io/gabrosys/pg_argus:<version>-pg<major>` for both architectures. The extension's SQL version, `default_version` in `crates/pg_argus/pg_argus.control`, is separate and changes only when its SQL objects change (design 11.3).

## The name

Argus Panoptes was the hundred-eyed giant of Greek myth. Hera set him to watch Io because some of his eyes were always open. After Hermes killed him, she put his eyes in the peacock's tail. Pronounced "pee-gee AR-gus" (/ˈɑːr.ɡəs/).

## Demos

- [CNPG Integration](tools/cnpg-e2e/README.md): pg_argus as an image-volume extension of a CloudNativePG cluster on kind.

## License

Apache 2.0. See [LICENSE](LICENSE).
