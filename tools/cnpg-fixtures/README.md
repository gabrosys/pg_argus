# CNPG fixtures

`generate.sh` writes `crates/argus-core/tests/fixtures/*.json` by running CNPG's own Go code, so that the Rust tests compare with CNPG and not with a description of it (`docs/design.md`, 13.1). The fixtures are never edited.

```sh
tools/cnpg-fixtures/generate.sh WORK_DIR [OUTPUT_DIR]
```

It needs git, the Go version of `commits.env` and an amd64 host: Go does not define conversions from float to integer out of range, and they differ between architectures. `WORK_DIR` receives a checkout of CNPG and one of the YAML test suite, in directories named after the commits of `commits.env`, and can be used again, also after an interrupted run. `OUTPUT_DIR` may hold only the generated files and the directory `recorded`, which must exist (see below): the script refuses any other file, and removes none. The Go files here are added to the CNPG build with an overlay. The checkouts are not modified, and every Go dependency comes from CNPG's `go.sum`.

| File | Content |
|---|---|
| `zz_fixture.go` | Overlaid into CNPG's package `metrics`: runs one query as the exporter does, and checks `runonserver` |
| `zz_instance.go` | Overlaid into CNPG's package `postgres`: sets the server version that `runonserver` is checked against |
| `main.go` | Writes the files. Two commands: `generate` and `record` |
| `record.go` | `record`: runs queries on a server through CNPG's pool and pgx, and writes `types-<major>.json` and `default-<major>.json` |
| `replay.go` | `generate`: reads the recorded files and gives each one more samples |
| `yaml.go` | `yaml.json`: the documents and the edge cases |
| `tables.go` | `semver.json`, `pathmatch.json`, `gotext.json` |
| `samples.go` | `samples.json`: the driver that replays rows, and the cases |
| `*_test.go` | The tests, see below |
| `lib.sh` | Shared by the scripts: Go environment, checkouts, overlay, servers |

## Recorded result sets

```sh
tools/cnpg-fixtures/record.sh types WORK_DIR [FIXTURES_DIR]   # CI: the type files again
tools/cnpg-fixtures/record.sh all WORK_DIR [FIXTURES_DIR]     # also the default queries and SHA256SUMS
tools/cnpg-fixtures/record.sh check [FIXTURES_DIR]            # the file set and the checksums; no docker
```

`record.sh` starts PostgreSQL 18 and 19 from the images of `commits.env` (digests), with `--network none` and no published port, copies in a static build of this program, runs it with `docker exec` over the local socket, copies the files out, and removes the containers that it started and nothing else. The server has `C.UTF-8`, UTC for `timezone` and `log_timezone`, `datestyle` `ISO, MDY`, and the program connects with `pool.NewDBConnection(..., ConnectionProfilePostgresql)` as CNPG does, as the superuser. A query goes through `database/sql` with the pgx driver, so the Go type of a value is the one that CNPG's `computeMetrics` gets.

| File | Content | Verified by |
|---|---|---|
| `recorded/types-<major>.json` | One query per type, with constant values and a NULL | `record.sh types` gives the same bytes: CI runs it and `git diff` |
| `recorded/default-<major>.json` | The default queries of CNPG on a plain server: times, PIDs and sizes | `recorded/SHA256SUMS` only |
| `recorded/SHA256SUMS` | The checksums of the two default files | `record.sh check` |

A stop between two renames leaves a mixed set, for example a new `types-18.json` beside an old `types-19.json`; `record.sh check` and CI catch it (a stray `.record.*` directory is an extra entry), and the next run replaces it. Nothing catches a commit that changes `recorded/default-*.json` and `SHA256SUMS` together: the check passes, so a change to either file needs review. The checksums only detect an edit that leaves them behind.

`record.sh check` fails for a file that is not one of the five, for a link, and for a checksum that does not match. A default query that fails on a plain server keeps its error, and gives no sample. A default query is run in the database `postgres`, whatever its `target_databases`, in a read-only transaction with `SET LOCAL search_path = pg_catalog, public, pg_temp` and `standard_conforming_strings` on, as CNPG's `createMonitoringTx` does; its predicate query shares that transaction (a failed predicate gives the query a new one). As in CNPG, nothing is run for a query whose `runonserver` excludes the server, not even its predicate query (`pg_stat_bgwriter` has `"<17.0.0"`): CNPG's `toBeChecked` decides. A query is not run either when its predicate query fails, returns no row, returns NULL or false (or not exactly one column, or a value `driver.Bool` refuses). In both cases its `result` has `"skipped": true` and no columns or rows, which differs from a query that ran and returned no rows, and the replay gives it no result set. The generator checks the marker first, for every record: it must equal "`runonserver` excludes the server, or the predicate failed or does not allow the query", a query that `runonserver` excludes has no predicate result, a skipped result has no column, OID, row or error, and neither a type file nor a predicate result may have the key; an unknown key in a recorded file is refused. A query that fails keeps the columns and OIDs of its description and the rows read before the error. A connection that ends, also by a FATAL error, stops the recording.

A record has `name` (the type, or the key of the query), `result` and `predicate` (the same shape, or `null`). A default query with `runonserver`, and no other record, also has `server_version_num`, which must be of the major of the file and the same in all its records. A result has `query`, `columns`, `oids` (from the description of the statement), `rows` and `error`. A value is typed as in the other files. A type that is not a Go driver value stops the recording. Timestamps keep their instant, not their zone; an infinite `date`, `timestamp` or `timestamptz` is the string `infinity` or `-infinity`.

The generator replays each type record twice (`recorded/types-<major>/<type>/gauge` and `/label`) and each default query that has a result or is skipped (`recorded/default-<major>/<key>`), through CNPG's code, into `samples.json`.

## Tests

```sh
tools/cnpg-fixtures/test.sh unit WORK_DIR   # gofmt, go vet, go test; no docker
tools/cnpg-fixtures/test.sh all WORK_DIR    # also the recorder on PostgreSQL 18 and 19
```

`go vet` and `go test` cannot work on a package that only an overlay has, so `test.sh` runs them in a private copy of the CNPG checkout. The tests read the recorded files of the repository and write none. `TestServer` needs a server and is skipped without `ARGUS_FIXTURE_DSN`; `all` runs it in the images of `record.sh`, and fails when it did not run there.

## Format

Every file is an array with one record per line, sorted, with unique keys.

- A text that is not valid UTF-8 is written as `{"base64": "..."}` instead of a string. This can happen wherever a string is expected.
- A float64 is a string with its IEEE 754 bits in hex, such as `"3ff0000000000000"`. NaN is compared as NaN: the payload is the one Go produces.
- A typed value is `null` or an object with one key, the Go type: `{"int64": 1}`, `{"float64": "3ff0000000000000"}`, `{"bool": true}`, `{"string": "x"}`, `{"bytes": "x"}`, `{"time": [unix_seconds, nanoseconds]}`.

### yaml.json

| Key | Value |
|---|---|
| `name` | `suite/<id>`, `default/queries`, `page/<block>`, `edge/<case>`, or `scalar/<place>/<scalar>` |
| `input` | The document in base64 |
| `tree` | Events of the first document, or `null` when Go reports an error. Empty when the stream is empty |
| `tree_error` | Go's error, or `null` |
| `queries` | The queries CNPG decodes, sorted by key, or `null` when the file is refused |
| `decode_errors` | CNPG's errors one by one, or `null` |

An event has `event` (`+map`, `-map`, `+seq`, `-seq`, `scalar`, `alias`), `line`, `tag` (as Go resolves it), `explicit_tag` (the document states the tag), `anchor`, `value` (of a scalar, or the name of an alias) and `plain`. Keys that are empty or false are left out. The tree is flat because JSON readers limit the nesting.

A query has `key`, `query`, `predicate_query`, `metrics`, `master`, `primary`, `cache_seconds`, `runonserver`, `target_databases` and `name`. `metrics` is the list of the file. Each element is a list of columns, sorted by name because CNPG reads it into a map. A column has `column`, `usage`, `description`, `metric_mapping` (pairs of text and float64, sorted), `pg_version` and `name`.

The `page` documents are all the YAML blocks of the CNPG Monitoring page, the data of its ConfigMaps (`page/<block>/<key>`), and the examples that write `some_query: |` without the `|` (`page/<block>/corrected`).

### semver.json

`constraint`, `ok` (it parses), and `check`: the result for each server version, empty when it does not parse.

### pathmatch.json

`pattern`, `name`, `matched`, and `bad_pattern` for `path.ErrBadPattern`. A malformed pattern has one row, with an empty name: the generator fails when `path.Match` does not report it for every name.

### gotext.json

`func`, `in`, `ok`, and `out`, which is `null` when `ok` is false.

| `func` | `in` | `out` |
|---|---|---|
| `parse_float` | text | float64 |
| `parse_uint` (base 10, 64 bits) | text | integer |
| `parse_duration` | text | `nanos`, and `milliseconds` as a float64, converted as for `DURATION` |
| `format_float` (`%v`) | float64 | text |
| `driver_bool` | typed value | boolean |

### samples.json

| Key | Value |
|---|---|
| `name` | `type/<usage>/<Go type>`, `recorded/<file>/<name>[/<usage>]`, `histogram/<column>_<Go type>`, `predicate/value/<typed value>`, `synthetic/<document>/<query>`, or a case |
| `yaml` | A file with one query. The metric prefix is `cnpg` |
| `columns`, `rows` | The result set, with typed values |
| `predicate` | The result set of the predicate query (`columns`, `rows`), or `null` when the query has none or was not asked |
| `server_version_num` | Only of a recorded query with `runonserver`: the version of the server. When `runonserver` excludes it, CNPG does not run the query: no columns, rows, predicate or metrics |
| `decode_errors` | CNPG's errors, or `null`. A refused file has no metrics |
| `error` | The error of the run, or `null` |
| `metrics` | What CNPG's `computeMetrics` returns, sorted by name and labels |

A metric has `name`, `help`, `type` (`counter`, `gauge`, `histogram`), `labels` (pairs sorted by name) and `value`, or for a histogram `count`, `sum` and `buckets` (pairs of bound and cumulative count, sorted by bound, NaN first). `buckets` is left out when it is empty. This is not what CNPG's metrics endpoint serves: the Prometheus registry checks the metrics of all queries together, and refuses repeated series and inconsistent types. Here a series that repeats within a run appears each time. Every sample is run several times, and the generator fails when the results differ, because CNPG reads maps in random order.

## Sources

The inputs under `suite/` come from the [YAML test suite](https://github.com/yaml/yaml-test-suite) (MIT), those under `default/` from [CloudNativePG](https://github.com/cloudnative-pg/cloudnative-pg) (`config/manager`, Apache-2.0), and those under `page/` from its `docs` folder (CC-BY-4.0, `docs/LICENSE` of the clone). The notices and licence texts are in `THIRD-PARTY-NOTICES` at the repository root.
