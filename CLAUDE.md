# pg_argus

pgrx PostgreSQL extension. Spec: `docs/design.md`; read only the sections a task needs. If code must differ from it, stop and ask.

## Hard rules (a crash restarts every backend)
- No `abort`, `std::process::exit`, threads or tokio.
- Every wait watches the latch; no in-process `getaddrinfo`.
- Launcher: no network I/O. Exporters: no `InitPostgres`.
- SPI: `read_only = false`; never pgrx's `update` or `*_mut` cursors.

## Code and tests
- Logic that needs no PostgreSQL goes in the core crate (`cargo test`).
- CNPG fixtures are generated, never edited.
