# pg_argus

PostgreSQL extension in Rust (pgrx). `docs/design.md` is the specification: read only the sections a task touches.

- If code must differ from the specification, stop and propose the change. Do not invent behaviour it does not define.
- Treat section 15, "did not cover", as unproven. Targets in 13.4 are unmeasured.

## Inside PostgreSQL

A crash of one process restarts every backend.

- No `abort`, no `std::process::exit`, no threads, no tokio (S1, S2).
- Never wait without watching the latch; no in-process `getaddrinfo` (9.1).
- Launcher: no network I/O. Exporters: no `InitPostgres` (3.1).
- SPI: `read_only = false` in a read-only transaction; never pgrx's `update` or `*_mut` cursors (6.8).
- Every `unsafe` block has a `SAFETY:` comment.
- Verify PostgreSQL behaviour in the source of each supported major.

## Style

- Rust: `rustfmt` defaults, `clippy -D warnings`, [API guidelines](https://rust-lang.github.io/api-guidelines/checklist.html).
- Messages and GUCs: PostgreSQL [error style guide](https://www.postgresql.org/docs/18/error-style-guide.html) and [coding conventions](https://www.postgresql.org/docs/18/source.html).

## Tests

- Code that needs no PostgreSQL goes in the core crate, tested with `cargo test`.
- CNPG fixtures are generated, never edited.
