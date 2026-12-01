# Stress harness

The stress harness is the crate `crates/xtask`. It builds the release package with `cargo pgrx package`, starts a PostgreSQL server with its databases, the application load and an OTLP receiver, injects faults, and writes one JSON report per run to `target/stress/<tier>-<UTC time>.json`. A run compares the server with and without pg_argus on the same machine, in alternating order, and first compares the server with itself to measure noise. Each tier is a file in `tools/stress/tiers/`, so tiers differ only in data. [Design section 13.3](design.md#133-stress-harness) has the method and [section 13.5](design.md#135-resilience) has the faults.

## Running

The harness runs on Linux. On other hosts, run it in the development container built from `tools/dev/Dockerfile`, which holds the Rust toolchain, cargo-pgrx, `strace`, `sudo` and PostgreSQL 18 and 19 built with assertions.

```
cargo xtask stress --tier <tier> --data-dir <dir> [options]
```

Options:

| Option | Meaning |
|---|---|
| `--tier <tier>` | Required. The tier, from `tools/stress/tiers/<tier>.toml`: `xs`, `s`, `m`, `l` or `xl`. |
| `--data-dir <dir>` | Required. Directory for the server's data, on a local disk. |
| `--seed <n>` | Seed of `pgbench` and of the faults drawn, an unsigned 64-bit integer. Random and printed when absent. |
| `--faults <selection>` | Faults to inject: `none` (the default), `pr` (two drawn from the seed among those the XS suite draws), `all`, or fault names separated by commas. |
| `--setup-only` | Build the environment, check that pg_argus exports, report, and stop the server. |
| `--load-only <arm>` | Build the environment and run one load of the tier's pair length in the arm `without` or `with` pg_argus, without warm-up, then check its TPS and failures. Conflicts with `--setup-only`. |
| `--check <name>,...` | Build the environment and run the named checks of the measurements with pg_argus, each printing its figures and PASS or FAIL. Names: `memory_peak`, `cpu_schedstat`, `children_discovery`, `cpu_calibration`, `start_delay`, `xid_count`, `longest_query`, `self_metrics`, `delivery`. Conflicts with `--setup-only` and `--load-only`. |
| `--saturation-only` | Run only the pairs at saturation, without the pairs at the rate limit, on a machine that cannot sustain the tier's rate. Conflicts with `--setup-only`, `--load-only` and `--check`. |
| `--fault-only` | Inject the faults of `--faults` without the comparison: start with pg_argus under `strace`, warm up, record the reference window, then run each fault and its recovery. Prints each result and writes no report. Conflicts with `--setup-only`, `--load-only`, `--check` and `--saturation-only`. |

Environment variables read by a run:

| Variable | Use |
|---|---|
| `PG_ARGUS_PG_CONFIG` | Required. The `pg_config` of the server to build against and start. |
| `CNPG_REPO` | Required when the tier's query set is `cnpg_default` (tiers XS and S). A checkout of cloudnative-pg that holds the commit named in `tools/cnpg-fixtures/commits.env`. |
| `PG_ARGUS_PACKAGE` | Optional. The directory the package is built into. Without it the harness uses `package/pg<major>` under the target directory. |
| `CARGO_TARGET_DIR` | Optional. The cargo target directory, used to place the package when `PG_ARGUS_PACKAGE` is not set. Defaults to `target` in the repository. |
| `CARGO` | Optional. The cargo program that builds the package. Defaults to `cargo`. |

The workflow also sets `PGRX_PG_CONFIG_PATH` to the same `pg_config` as `PG_ARGUS_PG_CONFIG`.

Example, tier XS on PostgreSQL 18:

```
PG_ARGUS_PG_CONFIG=/home/dev/.local/postgres/18/bin/pg_config \
CNPG_REPO=/cnpg \
cargo xtask stress --tier xs --data-dir /data --faults pr --seed 7
```

### The manual workflow

`.github/workflows/stress.yml` runs the harness in the development container on a GitHub runner. It starts only by hand: Actions, then `stress`, then Run workflow. A run produces one job per PostgreSQL major, each with the reports and logs uploaded as an artifact and the verdict lines in the job summary.

| Input | Values | Default |
|---|---|---|
| `tier` | `xs`, `s`, `m` | `xs` |
| `major` | `18`, `19`, `both` | `both` |
| `faults` | `none`, `pr`, `all`, or `NAME,NAME` | `pr` |
| `seed` | an unsigned integer, or empty for a random one that the run prints | empty |
| `mode` | `full` (comparison, then the faults), `fault-only`, `saturation-only` | `full` |

The job time limit is 60 minutes for tier XS and 350 minutes for the other tiers.

## Tiers

| Tier | Databases × tables | Query set | Interval | Series | Rate | Saturation | Clients | Hot databases | Pairs × length | Warm-up |
|---|---|---|---|---|---|---|---|---|---|---|
| XS | 2 × 10 | `cnpg_default` | 30 s | 500 | 100 TPS | no | 20 | 2 | 2 × 60 s | 30 s |
| S | 10 × 50 | `cnpg_default` | 30 s | 700 | 1 000 TPS | yes | 200 | 10 | 5 × 300 s | 60 s |
| M | 100 × 200 | generated: 10 per database, 40 cluster-wide | 15 s | 400 000 | 1 000 TPS | yes | 200 | 20 | 5 × 300 s | 60 s |
| L | 500 × 50 | generated: 10 per database, 40 cluster-wide | 30 s | 500 000 | 1 000 TPS | yes | 200 | 20 | 5 × 300 s | 60 s |
| XL | 1 000 × 20 | generated: 10 per database, 40 cluster-wide | 30 s | 400 000 | 1 000 TPS | no | 200 | 20 | 5 × 300 s | 60 s |

In every tier a quarter of the clients reconnect for every transaction.

Tiers XS and S are built. Tiers M, L and XL use a generated query set, which the harness does not build yet: `crates/xtask/src/env.rs` returns `EnvError::NotBuilt` for it, so a run of those tiers stops with an error. The workflow still lists `m` as a choice, and a run with it stops the same way. The event and server log loads of a tier run only when the phases that build them exist, so every tier runs its metric work only.

## Faults

`--faults` takes these names, and `all` runs them in this order. The pass conditions come from [section 13.5](design.md#135-resilience). The harness also checks S1, S2, S5 and S7 for every fault, and the TPS rule for every fault that does not stop the server.

| Fault | What it injects | What passes | Drawn by the XS suite |
|---|---|---|---|
| `endpoint` | The endpoint refuses connections, hangs, resets, answers 429 or 503, or is limited to 1 Mbit/s. | Each case is hit by a request, metrics resume within two export intervals, and delivery has no failed export afterwards. | yes |
| `delay` | Responses delayed by 200 ms (5 s on tier S). | Exports end by their deadline, unsent points are counted, two consecutive exports cover the snapshot, and no tick is skipped. | yes |
| `dns` | The name server is dead, answers only after 10 s, or the first of two is dead. | Metrics resume within two export intervals, with one server alive exports continue with no gap above 45 s, and no `getent` process is left. | yes, only when the harness runs in a container |
| `sigterm` | SIGTERM of a random pg_argus process every second. | Every launcher and exporter killed is replaced, each killed collector exits within 11 s and its database gets another within 41 s, and no DSM segment leaks. | yes |
| `sigkill` | SIGKILL of a pg_argus process. | PostgreSQL restarts every backend and is ready again, and pg_argus exports again within the fault and recovery time. | yes |
| `stop` | A fast stop, an immediate stop, and SIGKILL of every server process. | The last pg_argus process exits at most 2 s after a fast stop request, the server starts after each stop, and pg_argus exports again. | yes |
| `no_slots` | Every background-worker slot taken by parallel query workers. | Runs are skipped and counted while slots are full, and every database runs again once they are free. | yes |
| `churn` | Databases created and dropped every second, with DDL in hot databases. | No drop is held up by pg_argus, and the longest query and collector life stay within their deadlines. | yes |
| `lock` | `AccessExclusiveLock` on a table that a query reads. | The query ends as `timeout` after `lock_timeout`, and the other queries of the run are unaffected. | yes |
| `hostile_queries` | Queries that return a million rows or 100 MB values, sleep, fail or call `set_config`. | Each ends as `capped`, `timeout` or `error` for that query only, and collector memory stays under its limit. | yes |
| `query_file_swap` | The query file replaced every 5 s, half of the versions broken. | The last version takes effect within the time of section 6.5 after the last replacement, and no run uses a mix of two versions. | yes |

The XS suite injects each fault for one minute and leaves two minutes for recovery. `dns` replaces the container's `resolv.conf`, so the harness skips it outside a container; Docker marks a container with `/.dockerenv`.

## Latest results

All runs below use seed 7 unless stated, on 2026-11-30. Runs on shared runners and on a development machine are functional evidence only: they give no baseline. Paired comparisons run on a dedicated machine, and shared runners are used for functional checks only ([section 13.5](design.md#135-resilience)).

### Tier XS, local, PostgreSQL 18 and 19

Command: `cargo xtask stress --tier xs --faults none --seed 7`, in the development container, with assertion-enabled servers. Harness from the branch of pull request #9, merged as cdc4a9d. Both runs exit 0.

| Verdict | Limit | 18 | 19 |
|---|---|---|---|
| `skipped_ticks` | 0 | pass | pass |
| `longest_query` | 11 s | pass | pass |
| `xids` | 0 | pass | pass |
| `delivery` | 0 failed exports | pass (0 of 6) | pass (0 of 6) |
| Noise at the rate limit | TPS 1 %, p99 within the tier's p99 target | not noisy | not noisy |

The faults ran separately with `--tier xs --faults all --fault-only --seed 7` (harness from the same branch). All 11 faults pass on 18 and on 19, both runs exit 0, and no condition fails.

### GitHub Actions runs

| Run | Commit | What ran | Result |
|---|---|---|---|
| 46489329035 | branch of #9 | `--tier xs --faults pr --seed 7` on 18 and 19; drawn faults `lock` and `hostile_queries` | Every verdict passes on both majors, both faults pass, `noisy: false`. |
| 46494311974 | branch of #9 | `--tier xs --faults all --fault-only --seed 7` on 18 | All 11 faults pass. |
| 46533281261 | cdc4a9d | The manual workflow with `--tier xs --faults pr` and a random seed per major. 18: seed 11723405488073595427, drawn `sigterm` and `churn`. 19: seed 12995350427672433810, drawn `dns` and `churn`. | Every verdict passes on both majors, both faults pass on each, `noisy: false`. |

### Tier S, indicative, PostgreSQL 18

Run 46494438597 (branch of #9) ran `--tier s --saturation-only --seed 7` on a GitHub runner. The job failed: the harness ended with `failed: p99_latency_increase, collector_run_p99`.

- `collector_run_p99` failed: measured 0.253398 s against a limit of 0.1 s.
- `p99_latency_increase` was not measured, because the run is saturation-only and the target applies at the rate limit. The harness at that commit counted it as failed; since commit 5c1b450 a saturation-only run no longer does (`blocks` in `crates/xtask/src/compare.rs`).
- `event_lag_p99` and `server_log_lag_p99` were not measured, because the event and server log loads are not built yet.
- These verdicts passed: `tps_lost_at_saturation`, `cpu_all`, `cpu_collectors`, `launcher_memory`, `collector_memory`, `start_delay_p99`, `skipped_ticks`, `snapshot_send`, `longest_query`, `xids` and `delivery` (60 exports, 0 failed).
- `noisy: true`: the noise between two runs without pg_argus exceeded the limits in all four attempts.
- The run received 682 series.
