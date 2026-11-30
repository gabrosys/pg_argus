# pg_argus

pgrx PostgreSQL extension. Spec: `docs/design.md`; read only the sections a task needs. If code must differ from it, stop and ask.

## Hard rules (a crash restarts every backend)
- No `abort`, `std::process::exit`, threads or tokio.
- Every wait watches the latch; no in-process `getaddrinfo`.
- Launcher: no network I/O. Exporters: no `InitPostgres`.
- SPI: `read_only = false`; never pgrx's `update` or `*_mut` cursors.
- Every `unsafe` block has a `SAFETY:` comment.

## Code and tests
- The least code that meets the acceptance criteria. Use a maintained crate before writing your own.
- One test per criterion or fixed bug. Logic that needs no PostgreSQL goes in the core crate (`cargo test`).
- `rustfmt`, `clippy -D warnings`. CNPG fixtures are generated, never edited.

## Process: design, spike, plan, build, done
- Spike: answer every unknown before the plan.
- Plan: tasks with acceptance criteria that pass or fail, with exact expected results. Frozen once approved.
- Build: for each task, implement, run the tests of its criteria, commit.
- Done: full run and CI, one review, one fix round. Exit: every criterion passes and nothing is blocking.
- Blocking: fails a criterion or a hard rule, or the code contradicts `docs/design.md` (with or without a criterion). Anything else is a backlog line.
