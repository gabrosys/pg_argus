package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Keys of the default queries that the cases change.
const (
	excludedKey  = "pg_stat_bgwriter"    // runonserver excludes 18 and 19
	includedKey  = "pg_stat_bgwriter_17" // runonserver includes them, no predicate
	predicateKey = "pg_stat_archiver"    // a predicate, no runonserver
	plainKey     = "backends"            // neither
)

type object = map[string]any

// recordedSet is the recorded directory, by file name.
type recordedSet map[string][]object

// environment is the value of a variable that test.sh sets.
func environment(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is not set: run the tests with test.sh", name)
	}
	return value
}

func readSet(t *testing.T) recordedSet {
	t.Helper()
	dir := environment(t, "ARGUS_FIXTURE_RECORDED")
	set := recordedSet{}
	for _, major := range recordedMajors {
		for _, kind := range []string{"types", "default"} {
			name := fmt.Sprintf("%s-%d.json", kind, major)
			content, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatalf("read the recorded files: %v", err)
			}
			decoder := json.NewDecoder(bytes.NewReader(content))
			decoder.UseNumber()
			var records []object
			if err := decoder.Decode(&records); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			set[name] = records
		}
	}
	return set
}

func (s recordedSet) write(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, records := range s {
		content, err := json.Marshal(records)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatalf("write the changed files: %v", err)
		}
	}
	return dir
}

func (s recordedSet) record(t *testing.T, name string) object {
	t.Helper()
	for _, r := range s["default-18.json"] {
		if r["name"] == name {
			return r
		}
	}
	t.Fatalf("default-18.json has no %s", name)
	return nil
}

func (s recordedSet) result(t *testing.T, name string) object {
	t.Helper()
	result, ok := s.record(t, name)["result"].(object)
	if !ok {
		t.Fatalf("%s has no result", name)
	}
	return result
}

func (s recordedSet) predicate(t *testing.T) object {
	t.Helper()
	predicate, ok := s.record(t, predicateKey)["predicate"].(object)
	if !ok {
		t.Fatalf("%s has no predicate result", predicateKey)
	}
	return predicate
}

// version is the server_version_num of the file, as it was recorded.
func (s recordedSet) version(t *testing.T) int {
	t.Helper()
	number, ok := s.record(t, includedKey)["server_version_num"].(json.Number)
	if !ok {
		t.Fatalf("%s has no server_version_num", includedKey)
	}
	version, err := number.Int64()
	if err != nil {
		t.Fatalf("server_version_num: %v", err)
	}
	return int(version)
}

// skip makes the result of a query that of a skipped one.
func (s recordedSet) skip(t *testing.T, name string) {
	t.Helper()
	result := s.result(t, name)
	result["columns"], result["oids"], result["rows"] = []any{}, []any{}, []any{}
	result["error"], result["skipped"] = nil, true
}

// refusePredicate makes the predicate result of predicateKey false.
func (s recordedSet) refusePredicate(t *testing.T) {
	t.Helper()
	s.predicate(t)["rows"] = []any{[]any{object{"bool": false}}}
}

// sampleOf replays the recorded files and returns the record of one query.
func sampleOf(t *testing.T, dir, name string) (sampleRecord, error) {
	t.Helper()
	documents, err := defaultQueries(environment(t, "ARGUS_FIXTURE_CNPG"))
	if err != nil {
		t.Fatalf("the default queries: %v", err)
	}
	samples, err := recordedSamples(dir, documents)
	if err != nil {
		return sampleRecord{}, err
	}
	for _, s := range samples {
		if s.name == "recorded/default-18/"+name {
			return s.record()
		}
	}
	return sampleRecord{}, fmt.Errorf("no sample of %s", name)
}

func TestReplayAcceptsASkippedQuery(t *testing.T) {
	t.Parallel()
	t.Run("excluded, skipped", func(t *testing.T) {
		t.Parallel()
		set := readSet(t)
		checkNotRun(t, set, excludedKey, set.version(t))
	})
	t.Run("predicate false, skipped", func(t *testing.T) {
		t.Parallel()
		set := readSet(t)
		set.refusePredicate(t)
		set.skip(t, predicateKey)
		checkNotRun(t, set, predicateKey, 0)
	})
}

// checkNotRun replays the files: the sample has the version, no rows and no
// metrics, and a predicate result only without a version.
func checkNotRun(t *testing.T, set recordedSet, key string, version int) {
	t.Helper()
	r, err := sampleOf(t, set.write(t), key)
	if err != nil {
		t.Fatalf("refused: %v", err)
	}
	if r.ServerVersion != version {
		t.Errorf("server_version_num is %d, expected %d", r.ServerVersion, version)
	}
	if len(r.Columns) != 0 || len(r.Rows) != 0 || len(r.Metrics) != 0 || r.Error != nil {
		t.Errorf("not empty: columns %v, rows %v, metrics %v, error %v", r.Columns, r.Rows, r.Metrics, r.Error)
	}
	if (r.Predicate == nil) != (version != 0) {
		t.Errorf("predicate result %v with version %d", r.Predicate, version)
	}
}

func TestReplayRefusesAWrongMarker(t *testing.T) {
	t.Parallel()
	const (
		notSkipped  = "default-18.json: pg_stat_bgwriter: not skipped, but runonserver excludes the server"
		notEmpty    = "default-18.json: pg_stat_bgwriter: a skipped result has columns, OIDs, rows or an error"
		needVersion = "server_version_num has to be there exactly for a query with runonserver"
		noReason    = "skipped, but neither runonserver nor a predicate excludes it"
		typeFile    = "the key skipped, a predicate or a server version where there is none"
	)
	// want is the error for the recorded version of the server.
	fixed := func(want string) func(int) string { return func(int) string { return want } }
	cases := []struct {
		name   string
		change func(t *testing.T, s recordedSet, version int)
		want   func(version int) string
	}{
		{"excluded, recorded with its error", func(t *testing.T, s recordedSet, _ int) {
			delete(s.result(t, excludedKey), "skipped")
			s.result(t, excludedKey)["error"] = "ERROR: x"
		}, fixed(notSkipped)},
		{"excluded, not skipped", func(t *testing.T, s recordedSet, _ int) {
			delete(s.result(t, excludedKey), "skipped")
		}, fixed(notSkipped)},
		{"excluded, skipped false", func(t *testing.T, s recordedSet, _ int) {
			s.result(t, excludedKey)["skipped"] = false
		}, fixed("default-18.json: pg_stat_bgwriter: skipped is false: the key is written only when true")},
		{"excluded, skipped with an error", func(t *testing.T, s recordedSet, _ int) {
			s.result(t, excludedKey)["error"] = "x"
		}, fixed(notEmpty)},
		{"excluded, skipped with a column", func(t *testing.T, s recordedSet, _ int) {
			s.result(t, excludedKey)["columns"] = []any{"a"}
			s.result(t, excludedKey)["oids"] = []any{20}
		}, fixed(notEmpty)},
		{"excluded, skipped with an OID", func(t *testing.T, s recordedSet, _ int) {
			s.result(t, excludedKey)["oids"] = []any{20}
		}, fixed(notEmpty)},
		{"excluded, skipped with a row", func(t *testing.T, s recordedSet, _ int) {
			s.result(t, excludedKey)["rows"] = []any{[]any{}}
		}, fixed(notEmpty)},
		{"excluded, skipped with a predicate", func(t *testing.T, s recordedSet, _ int) {
			s.record(t, excludedKey)["predicate"] = s.predicate(t)
		}, fixed("default-18.json: pg_stat_bgwriter: a predicate result, but runonserver excludes the server")},
		{"excluded, no version", func(t *testing.T, s recordedSet, _ int) {
			delete(s.record(t, excludedKey), "server_version_num")
		}, fixed("default-18.json: pg_stat_bgwriter: " + needVersion)},
		{"excluded, the version of another major", func(t *testing.T, s recordedSet, _ int) {
			s.record(t, excludedKey)["server_version_num"] = 160004
		}, fixed("default-18.json: pg_stat_bgwriter: server_version_num is 160004, expected major 18")},
		{"included, the version of another major", func(t *testing.T, s recordedSet, _ int) {
			s.record(t, includedKey)["server_version_num"] = 190000
		}, fixed("default-18.json: pg_stat_bgwriter_17: server_version_num is 190000, expected major 18")},
		{"the version null", func(t *testing.T, s recordedSet, _ int) {
			s.record(t, excludedKey)["server_version_num"] = nil
		}, fixed(`default-18.json: pg_stat_bgwriter: server_version_num: strconv.Atoi: parsing "null": invalid syntax`)},
		{"the versions of two records differ", func(t *testing.T, s recordedSet, version int) {
			s.record(t, includedKey)["server_version_num"] = version + 1
		}, func(version int) string {
			return fmt.Sprintf("default-18.json: pg_stat_bgwriter_17: server_version_num is %d, another record has %d",
				version+1, version)
		}},
		{"a version without runonserver", func(t *testing.T, s recordedSet, version int) {
			s.record(t, plainKey)["server_version_num"] = version
		}, fixed("default-18.json: backends: " + needVersion)},
		{"included, skipped", func(t *testing.T, s recordedSet, _ int) {
			s.skip(t, includedKey)
		}, fixed("default-18.json: pg_stat_bgwriter_17: " + noReason)},
		{"no runonserver and no predicate, skipped", func(t *testing.T, s recordedSet, _ int) {
			s.skip(t, plainKey)
		}, fixed("default-18.json: backends: " + noReason)},
		{"predicate false, not skipped", func(t *testing.T, s recordedSet, _ int) {
			s.refusePredicate(t)
		}, fixed("default-18.json: pg_stat_archiver: skipped is false, but the predicate result allows the query: false")},
		{"predicate missing", func(t *testing.T, s recordedSet, _ int) {
			s.record(t, predicateKey)["predicate"] = nil
		}, fixed("default-18.json: pg_stat_archiver: the predicate query does not match")},
		{"a type file with a version", func(_ *testing.T, s recordedSet, version int) {
			s["types-18.json"][0]["server_version_num"] = version
		}, fixed("types-18.json: bit: " + typeFile)},
		{"a type file with the marker", func(t *testing.T, s recordedSet, _ int) {
			result, ok := s["types-18.json"][0]["result"].(object)
			if !ok {
				t.Fatal("the first type has no result")
			}
			result["skipped"] = true
		}, fixed("types-18.json: bit: " + typeFile)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			set := readSet(t)
			version := set.version(t)
			c.change(t, set, version)
			_, err := sampleOf(t, set.write(t), excludedKey)
			want := c.want(version)
			if strings.HasPrefix(want, "default-") {
				want = "replay the default queries: " + want
			}
			if err == nil || err.Error() != want {
				t.Errorf("got the error\n%v\nexpected\n%s", err, want)
			}
		})
	}
}

func TestSampleOfAnExcludedQuery(t *testing.T) {
	t.Parallel()
	const query = "q:\n  query: q\n  runonserver: \"<17.0.0\"\n  predicate_query: p\n  metrics:\n  - v: {usage: GAUGE}\n"
	excluded := sample{name: "s", yaml: query, serverVersion: 180007}
	r, err := excluded.record()
	if err != nil {
		t.Fatalf("an empty sample is refused: %v", err)
	}
	if len(r.Metrics) != 0 || r.Error != nil || r.Predicate != nil {
		t.Errorf("not empty: %+v", r)
	}
	withRow, withPredicate := excluded, excluded
	withRow.columns, withRow.rows = []string{"v"}, [][]any{{int64(1)}}
	withPredicate.predicate = &resultSet{[]string{"p"}, [][]any{{true}}}
	for _, s := range []sample{withRow, withPredicate} {
		_, err := s.record()
		if err == nil || err.Error() != "a query that runonserver excludes has a result set" {
			t.Errorf("%+v gives %v", s, err)
		}
	}
}
