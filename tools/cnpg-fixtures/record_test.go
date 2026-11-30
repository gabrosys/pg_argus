package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/pool"
)

// byKey is the records of recordQueries or recordDefaults, by key.
func byKey(t *testing.T, records []record) map[string]recordedRecord {
	t.Helper()
	out := map[string]recordedRecord{}
	for _, r := range records {
		recorded, ok := r.(recordedRecord)
		if !ok {
			t.Fatalf("the record %s is %T", r.key(), r)
		}
		out[r.key()] = recorded
	}
	return out
}

// checkSkippedRecord requires a record of a query of which nothing was run.
func checkSkippedRecord(t *testing.T, r recordedRecord, query string, version int) {
	t.Helper()
	if !r.Result.Skipped || r.Result.Error != nil || r.Predicate != nil ||
		len(r.Result.Columns) != 0 || len(r.Result.OIDs) != 0 || len(r.Result.Rows) != 0 {
		t.Errorf("%s: not recorded as skipped: %+v", r.Name, r)
	}
	if string(r.Result.Query) != query || r.ServerVersion != version {
		t.Errorf("%s: query %q, version %d, expected %q, %d", r.Name, r.Result.Query, r.ServerVersion, query, version)
	}
}

// Without a connection: nothing at all may be run for an excluded query.
func TestRecordQueriesRunsNothingWhenExcluded(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, runOnServer, predicate string
		version                      int
	}{
		{"18, no predicate", "<17.0.0", "", 180007},
		{"19, no predicate", "<17.0.0", "", 190000},
		{"18, predicate", "<17.0.0", "SELECT true", 180007},
		{"19, predicate", "<17.0.0", "SELECT true", 190000},
		{"18, invalid range", "foo", "", 180007},
		{"19, invalid range", "foo", "SELECT true", 190000},
		{"18, patch level", "<18.0.7", "", 180007},
		{"18, later patch level", ">=18.0.8", "", 180007},
		{"19, patch level", "<19.0.0", "", 190000},
		{"19, later patch level", ">=19.0.1", "", 190000},
		{"19, patch level of 18", "<18.0.7", "", 190000},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			queries := map[string]metrics.UserQuery{
				"q": {Query: "SELECT 1", RunOnServer: c.runOnServer, PredicateQuery: c.predicate},
			}
			records, err := recordQueries(t.Context(), nil, queries, c.version)
			if err != nil {
				t.Fatal(err)
			}
			if len(records) != 1 {
				t.Fatalf("%d records, expected 1", len(records))
			}
			checkSkippedRecord(t, byKey(t, records)["q"], "SELECT 1", c.version)
		})
	}
}

func TestRunsOnServer(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		runOnServer string
		version     int
		want        bool
	}{
		{">=17.0.0", 180007, true},
		{">=17.0.0", 190000, true},
		{"<17.0.0", 180007, false},
		{"<17.0.0", 190000, false},
		{">=18.0.7", 180007, true},
		{">=18.0.7", 180006, false},
		{"<18.0.7", 180006, true},
		{"<18.0.7", 180007, false},
		{">=18.0.7", 190000, true},
		{">=19.0.0", 190000, true},
		{"<19.0.1", 190000, true},
		{"<19.0.0", 190000, false},
		{"foo", 180007, false},
		{"foo", 190000, false},
	} {
		t.Run(fmt.Sprintf("%s on %d", c.runOnServer, c.version), func(t *testing.T) {
			t.Parallel()
			got, err := runsOnServer("q", metrics.UserQuery{RunOnServer: c.runOnServer}, c.version)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got %t, expected %t", got, c.want)
			}
		})
	}
}

// configMap writes a ConfigMap as that of the default queries.
func configMap(t *testing.T, queries string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("kind: ConfigMap\ndata:\n  queries: |\n")
	for line := range strings.Lines(queries) {
		b.WriteString("    " + line)
	}
	path := filepath.Join(t.TempDir(), "monitoring.yaml")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// serverDSN skips the test without a server.
func serverDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("ARGUS_FIXTURE_DSN")
	if dsn == "" {
		t.Skip("needs a PostgreSQL server: ARGUS_FIXTURE_DSN is not set, \"test.sh all\" sets it")
	}
	return dsn
}

// TestServer records queries on a real server. A query that takes an advisory
// lock leaves it in the session, also after the rollback, which shows that it
// was run.
func TestServer(t *testing.T) {
	dsn := serverDSN(t)
	ctx := t.Context()
	db, err := pool.NewDBConnection(dsn, pool.ConnectionProfilePostgresql)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(conn.Close(), db.Close()); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	var version int
	if err := conn.QueryRowContext(ctx,
		"SELECT pg_catalog.current_setting('server_version_num')::int4").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("server_version_num %d", version)
	current := fmt.Sprintf("%d.%d.%d", version/10000, version/100%100, version%100)
	next := fmt.Sprintf("%d.%d.%d", version/10000, version/100%100, version%100+1)

	const (
		skipped = iota
		refused // by the predicate
		ran
		failing
	)
	const lock = "SELECT pg_catalog.pg_advisory_lock(%d) IS NOT NULL AS v"
	cases := []struct {
		key, query, runOnServer, predicate string
		want                               int
	}{
		{"excluded", fmt.Sprintf(lock, 1), "<17.0.0", "", skipped},
		{"excluded_predicate", fmt.Sprintf(lock, 2), "<17.0.0", fmt.Sprintf(lock, 3), skipped},
		{"predicate_false", fmt.Sprintf(lock, 4), ">=17.0.0", "SELECT false", refused},
		{"predicate_true", fmt.Sprintf(lock, 5), ">=17.0.0", fmt.Sprintf(lock, 6), ran},
		{"invalid_range", fmt.Sprintf(lock, 7), "foo", "", skipped},
		{"invalid_range_predicate", fmt.Sprintf(lock, 8), "foo", fmt.Sprintf(lock, 9), skipped},
		{"fails", "SELECT nosuch", "", "", failing},
		{"patch_excluded", fmt.Sprintf(lock, 10), "<" + current, "", skipped},
		{"patch_included", fmt.Sprintf(lock, 11), ">=" + current, "", ran},
		{"patch_next_excluded", fmt.Sprintf(lock, 12), ">=" + next, "", skipped},
		{"patch_next_included", fmt.Sprintf(lock, 13), "<" + next, "", ran},
		// As they are, on a server that is at least 18.0.7.
		{"patch_18_included", fmt.Sprintf(lock, 14), ">=18.0.7", "", ran},
		{"patch_18_excluded", fmt.Sprintf(lock, 15), "<18.0.7", "", skipped},
	}
	if version < 180007 {
		t.Fatalf("the cases need PostgreSQL 18.7 or later, the server is %d", version)
	}
	var b strings.Builder
	for _, c := range cases {
		fmt.Fprintf(&b, "%s:\n  query: %q\n", c.key, c.query)
		if c.runOnServer != "" {
			fmt.Fprintf(&b, "  runonserver: %q\n", c.runOnServer)
		}
		if c.predicate != "" {
			fmt.Fprintf(&b, "  predicate_query: %q\n", c.predicate)
		}
		b.WriteString("  metrics:\n  - v: {usage: GAUGE}\n")
	}
	list, err := recordDefaults(ctx, conn, configMap(t, b.String()), version)
	if err != nil {
		t.Fatal(err)
	}
	records := byKey(t, list)
	if len(records) != len(cases) {
		t.Errorf("%d records, expected %d", len(records), len(cases))
	}
	for _, c := range cases {
		t.Run(c.key, func(t *testing.T) {
			r, ok := records[c.key]
			if !ok {
				t.Fatal("not recorded")
			}
			if c.want == skipped {
				checkSkippedRecord(t, r, c.query, version)
				return
			}
			wantVersion := 0
			if c.runOnServer != "" {
				wantVersion = version
			}
			if r.ServerVersion != wantVersion {
				t.Errorf("version %d, expected %d", r.ServerVersion, wantVersion)
			}
			if (r.Predicate != nil) != (c.predicate != "") {
				t.Errorf("predicate result %+v, predicate query %q", r.Predicate, c.predicate)
			}
			if r.Result.Skipped != (c.want == refused) {
				t.Errorf("skipped is %t", r.Result.Skipped)
			}
			const noColumn = `ERROR: column "nosuch" does not exist (SQLSTATE 42703)`
			switch {
			case c.want == failing && (r.Result.Error == nil || string(*r.Result.Error) != noColumn):
				t.Errorf("the error is %v", r.Result.Error)
			case c.want != failing && r.Result.Error != nil:
				t.Errorf("the error is %q", *r.Result.Error)
			}
			wantRows := 0
			if c.want == ran {
				wantRows = 1
			}
			if len(r.Result.Rows) != wantRows || len(r.Result.Columns) != wantRows || len(r.Result.OIDs) != wantRows {
				t.Errorf("columns %v, OIDs %v, rows %v", r.Result.Columns, r.Result.OIDs, r.Result.Rows)
			}
		})
	}

	// The queries and predicates that were run, and no other.
	locks, err := recordRun(ctx, conn, conn,
		"SELECT objid::int8 FROM pg_catalog.pg_locks WHERE locktype = 'advisory' ORDER BY 1")
	if err != nil || locks.Error != nil {
		t.Fatalf("the locks: %v, %v", err, locks.Error)
	}
	var taken []int64
	for _, row := range locks.raw {
		id, ok := row[0].(int64)
		if !ok {
			t.Fatalf("a lock is %T", row[0])
		}
		taken = append(taken, id)
	}
	if want := []int64{5, 6, 11, 13, 14}; !slices.Equal(taken, want) {
		t.Errorf("run: %v, expected %v", taken, want)
	}
}
