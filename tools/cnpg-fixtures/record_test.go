package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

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

var (
	errBegin    = errors.New("no transaction")
	errExec     = errors.New("no statement")
	errRollback = errors.New("no rollback")
)

// faultyServer is a driver that is not pgx and fails where it is told to.
type faultyServer struct{ begin, exec, rollback, prepare, close error }

func (f faultyServer) Connect(context.Context) (driver.Conn, error) { return faultyConn{f}, nil }
func (f faultyServer) Driver() driver.Driver                        { return nil }

type faultyConn struct{ faultyServer }

func (c faultyConn) Prepare(string) (driver.Stmt, error) { return nil, c.prepare }
func (c faultyConn) Close() error                        { return c.close }
func (faultyConn) Begin() (driver.Tx, error)             { return nil, errors.New("not supported") }

func (c faultyConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if c.begin != nil {
		return nil, c.begin
	}
	return faultyTx{c.rollback}, nil
}

func (c faultyConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), c.exec
}

type faultyTx struct{ rollback error }

func (faultyTx) Commit() error     { return errors.New("not supported") }
func (t faultyTx) Rollback() error { return t.rollback }

func (f faultyServer) conn(t *testing.T) *sql.Conn {
	t.Helper()
	db := sql.OpenDB(f)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(conn.Close(), db.Close()); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return conn
}

// The error says what failed, for which query, and whether the rollback after
// it failed too.
func TestRecordQueriesErrors(t *testing.T) {
	t.Parallel()
	const firstStatement = "SET LOCAL search_path = pg_catalog, public, pg_temp"
	const wrongDriver = "the driver connection is main.faultyConn"
	for _, c := range []struct {
		name      string
		server    faultyServer
		predicate string
		want      []string
		wrapped   []error
	}{
		{"begin", faultyServer{begin: errBegin}, "", []string{"key: ", "begin"}, []error{errBegin}},
		{"statement", faultyServer{exec: errExec}, "", []string{"key: ", firstStatement}, []error{errExec}},
		{
			"statement, then rollback", faultyServer{exec: errExec, rollback: errRollback}, "",
			[]string{"key: ", firstStatement, "rollback: "}, []error{errExec, errRollback},
		},
		{"query", faultyServer{}, "", []string{"key: ", "query: ", wrongDriver}, nil},
		{
			"query, then rollback", faultyServer{rollback: errRollback}, "",
			[]string{"key: ", "query: ", wrongDriver, "rollback: "}, []error{errRollback},
		},
		{"predicate", faultyServer{}, "SELECT true", []string{"key: ", "predicate query: ", wrongDriver}, nil},
		{
			"predicate, then rollback", faultyServer{rollback: errRollback}, "SELECT true",
			[]string{"key: ", "predicate query: ", wrongDriver, "rollback: "}, []error{errRollback},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			queries := map[string]metrics.UserQuery{"key": {Query: "SELECT 1", PredicateQuery: c.predicate}}
			_, err := recordQueries(t.Context(), c.server.conn(t), queries, 180007)
			if err == nil {
				t.Fatal("no error")
			}
			for _, want := range c.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q is not in: %v", want, err)
				}
			}
			for _, want := range c.wrapped {
				if !errors.Is(err, want) {
					t.Errorf("%q is not wrapped in: %v", want, err)
				}
			}
		})
	}
}

// The step of the command is in its error.
func TestRecordCommandErrors(t *testing.T) {
	t.Parallel()
	dsn := "host=" + t.TempDir() + " user=x dbname=x"
	for _, c := range []struct {
		name string
		args []string
		want string
		// Says whether the cause is wrapped in the error.
		cause func(error) bool
	}{
		{"flags", []string{"-major", "x"}, "flags: ", func(err error) bool { return errors.Unwrap(err) != nil }},
		{
			"connection string", []string{"-major", "18", "-out", "x", "-dsn", "port=x"}, "connection string: ",
			func(err error) bool { return errors.As(err, new(*pgconn.ParseConfigError)) },
		},
		{
			"no server", []string{"-major", "18", "-out", "x", "-dsn", dsn}, "connect: ",
			func(err error) bool { return errors.Is(err, os.ErrNotExist) },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := recordCommand(c.args)
			if err == nil || !strings.HasPrefix(err.Error(), c.want) || !c.cause(err) {
				t.Errorf("got %v, expected a wrapped error that starts with %q", err, c.want)
			}
		})
	}
}

func TestRecordDefaultsErrors(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	_, err := recordDefaults(t.Context(), nil, missing, 180007)
	if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "default queries: ") {
		t.Errorf("a missing file gives %v", err)
	}
	_, err = recordDefaults(t.Context(), nil, configMap(t, "q: [\n"), 180007)
	if err == nil || !strings.HasPrefix(err.Error(), "parse the default queries: ") {
		t.Errorf("a file that does not parse gives %v", err)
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

// TestServerTerminated: the server ends the session while a query runs.
func TestServerTerminated(t *testing.T) {
	dsn := serverDSN(t)
	const terminate = "SELECT pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid()) AS v"
	for _, c := range []struct{ name, query, predicate string }{
		{"query", terminate, ""},
		{"predicate", "SELECT 1 AS v", terminate},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, err := pool.NewDBConnection(dsn, pool.ConnectionProfilePostgresql)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := db.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := errors.Join(conn.Close(), db.Close()); err != nil {
					t.Errorf("close: %v", err)
				}
			})
			queries := map[string]metrics.UserQuery{"key": {Query: c.query, PredicateQuery: c.predicate}}
			records, err := recordQueries(t.Context(), conn, queries, 180007)
			checkLost(t, records, err, "57P01")
		})
	}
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
