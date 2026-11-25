package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
)

// recordedMajors are the majors of the recorded files.
var recordedMajors = []int{18, 19}

// storedResult and storedRecord are the records of the recorded files as they
// are read: every value is kept as JSON until it is given its Go type.
type storedResult struct {
	Query   json.RawMessage     `json:"query"`
	Columns []json.RawMessage   `json:"columns"`
	OIDs    []uint32            `json:"oids"`
	Rows    [][]json.RawMessage `json:"rows"`
	Error   json.RawMessage     `json:"error"`
	// A pointer, so that a file that has the key where it must not is seen.
	Skipped *bool `json:"skipped"`
}

type storedRecord struct {
	Name      json.RawMessage `json:"name"`
	Result    storedResult    `json:"result"`
	Predicate *storedResult   `json:"predicate"`
	// Raw, so that a file that has the key where it must not is seen.
	ServerVersion json.RawMessage `json:"server_version_num"`
}

// recordedSamples replays the recorded files, as samples. The type files give
// each type twice: as a gauge with the row number as a label, and as a label
// with the row number as a gauge. The default queries are replayed with the
// rows that the server returned, apart from those that failed.
func recordedSamples(dir string, documents []document) ([]sample, error) {
	var samples []sample
	for _, major := range recordedMajors {
		types, err := readRecorded(dir, fmt.Sprintf("types-%d.json", major))
		if err != nil {
			return nil, fmt.Errorf("read the types: %w", err)
		}
		for _, r := range types {
			name, err := stringOf(r.Name)
			if err != nil {
				return nil, fmt.Errorf("types-%d.json: the name of a type: %w", major, err)
			}
			if r.Result.Skipped != nil || r.Predicate != nil || r.ServerVersion != nil {
				return nil, fmt.Errorf(
					"types-%d.json: %s: the key skipped, a predicate or a server version where there is none", major, name)
			}
			if r.Result.Error != nil && string(r.Result.Error) != "null" {
				return nil, fmt.Errorf("types-%d.json: %s: the query failed", major, name)
			}
			set, err := r.Result.resultSet()
			if err != nil {
				return nil, fmt.Errorf("types-%d.json: %s: %w", major, name, err)
			}
			if len(set.columns) != 2 || len(set.rows) == 0 {
				return nil, fmt.Errorf("types-%d.json: %s: expected the columns n and v and some rows", major, name)
			}
			for _, usage := range []struct{ name, n, v string }{
				{"gauge", "LABEL", "GAUGE"},
				{"label", "GAUGE", "LABEL"},
			} {
				samples = append(samples, sample{
					name:    fmt.Sprintf("recorded/types-%d/%s/%s", major, name, usage.name),
					yaml:    "q:\n  query: q\n  metrics:\n  - n: {usage: " + usage.n + "}\n  - v: {usage: " + usage.v + "}\n",
					columns: set.columns,
					rows:    set.rows,
				})
			}
		}

		defaults, err := defaultSamples(dir, major, documents)
		if err != nil {
			return nil, fmt.Errorf("replay the default queries: %w", err)
		}
		samples = append(samples, defaults...)
	}
	return samples, nil
}

// defaultSamples replays default-<major>.json.
//
// The marker "skipped" is checked first, for every record: it has to agree
// with runonserver and the predicate result, and a skipped result has nothing
// else in it. A query that has no result because it failed gives no sample: its
// error stays in the file. A skipped query is replayed with the server version
// and the predicate result, if any, and no rows, as CNPG never runs it. Every
// query of the file has to be a default query of CNPG and the reverse.
func defaultSamples(dir string, major int, documents []document) ([]sample, error) {
	file := fmt.Sprintf("default-%d.json", major)
	records, err := readRecorded(dir, file)
	if err != nil {
		return nil, fmt.Errorf("read the result sets: %w", err)
	}
	var input []byte
	for _, d := range documents {
		if d.name == "default/queries" {
			input = d.input
		}
	}
	queries, err := metrics.ParseQueries(input)
	if err != nil {
		return nil, fmt.Errorf("%s: parse the queries of CNPG: %w", file, err)
	}
	sources, err := querySources(input)
	if err != nil {
		return nil, fmt.Errorf("%s: split the queries of CNPG: %w", file, err)
	}
	if len(records) != len(queries) {
		return nil, fmt.Errorf("%s has %d queries, CNPG has %d", file, len(records), len(queries))
	}

	var samples []sample
	server := 0
	for _, r := range records {
		key, err := stringOf(r.Name)
		if err != nil {
			return nil, fmt.Errorf("%s: the key of a query: %w", file, err)
		}
		q, ok := queries[key]
		if !ok {
			return nil, fmt.Errorf("%s: %q is not a default query", file, key)
		}
		version, err := storedVersion(r, q, major)
		if err != nil {
			return nil, fmt.Errorf("%s: %s: %w", file, key, err)
		}
		if version != 0 {
			// One server gave the whole file.
			if server != 0 && version != server {
				return nil, fmt.Errorf("%s: %s: server_version_num is %d, another record has %d", file, key, version, server)
			}
			server = version
		}
		if err := checkSkipped(key, r, q, version); err != nil {
			return nil, fmt.Errorf("%s: %s: %w", file, key, err)
		}
		skipped := r.Result.Skipped != nil && *r.Result.Skipped
		if (!skipped && failed(r.Result)) || (r.Predicate != nil && failed(*r.Predicate)) {
			continue
		}
		var set resultSet
		var predicate *resultSet
		if r.Predicate != nil {
			p, err := r.Predicate.resultSet()
			if err != nil {
				return nil, fmt.Errorf("%s: %s: %w", file, key, err)
			}
			predicate = &p
		}
		if !skipped {
			if set, err = r.Result.resultSet(); err != nil {
				return nil, fmt.Errorf("%s: %s: %w", file, key, err)
			}
		}
		s := sample{
			name:    fmt.Sprintf("recorded/default-%d/%s", major, key),
			yaml:    sources[key],
			columns: set.columns,
			rows:    set.rows,
			// A skipped query has no result set: CNPG never asks for it.
			predicate:     predicate,
			serverVersion: version,
		}
		samples = append(samples, s)
	}
	return samples, nil
}

// storedVersion is the server_version_num of a record, or 0: a query with
// runonserver has one, of the major of the file, and no other query has.
func storedVersion(r storedRecord, q metrics.UserQuery, major int) (int, error) {
	if (q.RunOnServer != "") != (r.ServerVersion != nil) {
		return 0, errors.New("server_version_num has to be there exactly for a query with runonserver")
	}
	if r.ServerVersion == nil {
		return 0, nil
	}
	version, err := strconv.Atoi(string(r.ServerVersion))
	if err != nil {
		return 0, fmt.Errorf("server_version_num: %w", err)
	}
	if version/10000 != major {
		return 0, fmt.Errorf("server_version_num is %d, expected major %d", version, major)
	}
	return version, nil
}

// checkSkipped requires that "skipped" is true exactly when CNPG would not run
// the query: its runonserver excludes the server, and then there is no
// predicate result either, or its predicate failed or does not allow it. A
// skipped result has no column, OID, row or error, and no other result has the
// key.
func checkSkipped(key string, r storedRecord, q metrics.UserQuery, version int) error {
	skipped := r.Result.Skipped != nil && *r.Result.Skipped
	if r.Predicate != nil && r.Predicate.Skipped != nil {
		return errors.New("the predicate result has the key skipped")
	}
	if r.Result.Skipped != nil && !skipped {
		return errors.New("skipped is false: the key is written only when true")
	}
	if skipped && (len(r.Result.Columns) != 0 || len(r.Result.OIDs) != 0 || len(r.Result.Rows) != 0 || failed(r.Result)) {
		return errors.New("a skipped result has columns, OIDs, rows or an error")
	}
	if version != 0 {
		runs, err := runsOnServer(key, q, version)
		if err != nil {
			return fmt.Errorf("server_version_num %d: %w", version, err)
		}
		if !runs {
			if !skipped {
				return errors.New("not skipped, but runonserver excludes the server")
			}
			if r.Predicate != nil {
				return errors.New("a predicate result, but runonserver excludes the server")
			}
			return nil
		}
	}
	if (q.PredicateQuery != "") != (r.Predicate != nil) {
		return errors.New("the predicate query does not match")
	}
	if r.Predicate == nil {
		if skipped {
			return errors.New("skipped, but neither runonserver nor a predicate excludes it")
		}
		return nil
	}
	p, err := r.Predicate.resultSet()
	if err != nil {
		return fmt.Errorf("the predicate result: %w", err)
	}
	allowed := predicateAllows(failed(*r.Predicate), len(p.columns), p.rows)
	if skipped == allowed {
		return fmt.Errorf("skipped is %t, but the predicate result allows the query: %t", skipped, allowed)
	}
	return nil
}

func failed(r storedResult) bool { return r.Error != nil && string(r.Error) != "null" }

func readRecorded(dir, name string) ([]storedRecord, error) {
	content, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	var records []storedRecord
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&records); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	// Unlike json.Unmarshal, the decoder leaves data after the array unread.
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s: data after the array", name)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("%s has no record", name)
	}
	return records, nil
}

func (r storedResult) resultSet() (resultSet, error) {
	set := resultSet{}
	for i, c := range r.Columns {
		name, err := stringOf(c)
		if err != nil {
			return set, fmt.Errorf("column %d: %w", i, err)
		}
		set.columns = append(set.columns, name)
	}
	if len(r.OIDs) != len(set.columns) {
		return set, errors.New("the columns and their OIDs differ in number")
	}
	for n, row := range r.Rows {
		if len(row) != len(set.columns) {
			return set, errors.New("a row and the columns differ in number")
		}
		values := make([]any, len(row))
		for i, raw := range row {
			v, err := untag(raw)
			if err != nil {
				return set, fmt.Errorf("row %d, column %d: %w", n, i, err)
			}
			values[i] = v
		}
		set.rows = append(set.rows, values)
	}
	return set, nil
}

// stringOf reads a text: a JSON string, or {"base64": ...}.
func stringOf(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var b struct {
		Base64 []byte `json:"base64"`
	}
	if err := json.Unmarshal(raw, &b); err != nil || b.Base64 == nil {
		return "", fmt.Errorf("%s is not a text", raw)
	}
	return string(b.Base64), nil
}

// untag is the inverse of tag.
func untag(raw json.RawMessage) (any, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	var typed map[string]json.RawMessage
	if err := json.Unmarshal(raw, &typed); err != nil || len(typed) != 1 {
		return nil, fmt.Errorf("%s is not a typed value", raw)
	}
	for kind, v := range typed {
		switch kind {
		case "int64":
			n, err := strconv.ParseInt(string(v), 10, 64)
			return n, wrap("int64", err)
		case "float64":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, fmt.Errorf("float64: %w", err)
			}
			b, err := strconv.ParseUint(s, 16, 64)
			return math.Float64frombits(b), wrap("float64", err)
		case "bool":
			var b bool
			err := json.Unmarshal(v, &b)
			return b, wrap("bool", err)
		case "string":
			s, err := stringOf(v)
			return s, wrap("string", err)
		case "bytes":
			s, err := stringOf(v)
			return []byte(s), wrap("bytes", err)
		case "time":
			var t []int64
			if err := json.Unmarshal(v, &t); err != nil || len(t) != 2 {
				return nil, fmt.Errorf("%s is not a time", v)
			}
			return time.Unix(t[0], t[1]).UTC(), nil
		}
		return nil, fmt.Errorf("unknown Go type %q", kind)
	}
	return nil, errors.New("unreachable")
}
