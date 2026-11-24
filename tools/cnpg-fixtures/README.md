# CNPG fixtures

`generate.sh` writes `crates/argus-core/tests/fixtures/*.json` by running CNPG's own Go code, so that the Rust tests compare with CNPG and not with a description of it (`docs/design.md`, 13.1). The fixtures are never edited.

```sh
tools/cnpg-fixtures/generate.sh WORK_DIR [OUTPUT_DIR]
```

It needs git, the Go version of `commits.env` and an amd64 host: Go does not define conversions from float to integer out of range, and they differ between architectures. `WORK_DIR` receives a checkout of CNPG and one of the YAML test suite, in directories named after the commits of `commits.env`, and can be used again, also after an interrupted run. `OUTPUT_DIR` may hold only the generated files and `recorded`: the script refuses any other file, and removes none. The Go files here are added to the CNPG build with an overlay. The checkouts are not modified, and every Go dependency comes from CNPG's `go.sum`.

| File | Content |
|---|---|
| `zz_fixture.go` | Overlaid into CNPG's package `metrics`: runs one query as the exporter does |
| `main.go` | Writes the files. The place for recorded result sets is marked in `run` |
| `yaml.go` | `yaml.json`: the documents and the edge cases |
| `tables.go` | `semver.json`, `pathmatch.json`, `gotext.json` |
| `samples.go` | `samples.json`: the driver that replays rows, and the cases |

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

`pattern`, `name`, `matched`, and `bad_pattern` for `path.ErrBadPattern`. With the Go version used, every malformed pattern here is reported for every name.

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
| `name` | `type/<usage>/<Go type>`, `histogram/<column>_<Go type>`, `predicate/value/<typed value>`, `synthetic/<document>/<query>`, or a case |
| `yaml` | A file with one query. The metric prefix is `cnpg` |
| `columns`, `rows` | The result set, with typed values |
| `predicate` | The result set of the predicate query (`columns`, `rows`), or `null` when the query has none |
| `decode_errors` | CNPG's errors, or `null`. A refused file has no metrics |
| `error` | The error of the run, or `null` |
| `metrics` | What CNPG's `computeMetrics` returns, sorted by name and labels |

A metric has `name`, `help`, `type` (`counter`, `gauge`, `histogram`), `labels` (pairs sorted by name) and `value`, or for a histogram `count`, `sum` and `buckets` (pairs of bound and cumulative count, sorted by bound, NaN first). `buckets` is left out when it is empty. This is not what CNPG's metrics endpoint serves: the Prometheus registry checks the metrics of all queries together, and refuses repeated series and inconsistent types. Here a series that repeats within a run appears each time. Every sample is run several times, and the generator fails when the results differ, because CNPG reads maps in random order.

## Sources

The inputs under `suite/` come from the [YAML test suite](https://github.com/yaml/yaml-test-suite) (MIT), those under `default/` and `page/` from [CloudNativePG](https://github.com/cloudnative-pg/cloudnative-pg) (Apache-2.0).
