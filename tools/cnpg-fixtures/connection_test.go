package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
)

// What fakePostgres does with a query, beside answering with one row (1).
type fault int

const (
	none          fault = iota
	parseError          // an SQL error when it is described
	executeError        // an SQL error when it is run
	rowError            // an SQL error after the first row
	dropAtParse         // the connection ends
	dropAtExecute       //
	dropAfterRow        //
	fatal               // a FATAL error when it is run, then the connection ends
	parseFatal          // the same when it is described
)

// fakePostgres is a server in this process, for the real driver. It answers
// every query with one row and one column, apart from those in faults.
type fakePostgres struct {
	version string
	faults  map[string]fault
}

var errDropped = errors.New("dropped")

func (f fakePostgres) open(t *testing.T) *sql.DB {
	t.Helper()
	config, err := pgx.ParseConfig("host=127.0.0.1 user=x dbname=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			// The end of the connection is what some tests ask for.
			if err := errors.Join(f.serve(server), server.Close()); err != nil &&
				!errors.Is(err, errDropped) && !errors.Is(err, io.EOF) &&
				!errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("the fake server: %v", err)
			}
		}()
		return client, nil
	}
	return stdlib.OpenDB(*config)
}

func (f fakePostgres) conn(t *testing.T) *sql.Conn {
	t.Helper()
	db := f.open(t)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// A connection that was dropped is closed already.
		if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
			t.Errorf("close: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return conn
}

func (f fakePostgres) serve(conn net.Conn) error {
	b := pgproto3.NewBackend(conn, conn)
	if _, err := b.ReceiveStartupMessage(); err != nil {
		return err
	}
	status := byte('I')
	b.Send(&pgproto3.AuthenticationOk{})
	b.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	b.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	b.Send(&pgproto3.BackendKeyData{SecretKey: []byte{1, 2, 3, 4}})
	b.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	if err := b.Flush(); err != nil {
		return err
	}
	statements := map[string]string{}
	portal, skip := "", false
	fail := func(severity string) {
		code, message := "42703", "no such column"
		if severity == "FATAL" {
			code, message = "57P01", "terminating connection"
		}
		b.Send(&pgproto3.ErrorResponse{
			Severity: severity, SeverityUnlocalized: severity, Code: code, Message: message,
		})
		skip = true
		if status == 'T' {
			status = 'E'
		}
	}
	for {
		message, err := b.Receive()
		if err != nil {
			return err
		}
		if _, sync := message.(*pgproto3.Sync); skip && !sync {
			continue
		}
		switch m := message.(type) {
		case *pgproto3.Terminate:
			return nil
		case *pgproto3.Query:
			switch {
			case f.faults[m.String] != none:
				fail("ERROR")
				skip = false
			case strings.HasPrefix(m.String, "begin"):
				status = 'T'
			case m.String == "rollback":
				status = 'I'
			}
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SET")})
			b.Send(&pgproto3.ReadyForQuery{TxStatus: status})
			if err := b.Flush(); err != nil {
				return err
			}
		case *pgproto3.Parse:
			statements[m.Name] = m.Query
			switch f.faults[m.Query] {
			case parseError:
				fail("ERROR")
			case parseFatal:
				fail("FATAL")
				return errors.Join(b.Flush(), errDropped)
			case dropAtParse:
				return errDropped
			default:
				b.Send(&pgproto3.ParseComplete{})
			}
		case *pgproto3.Describe:
			if m.ObjectType == 'S' {
				b.Send(&pgproto3.ParameterDescription{})
			}
			b.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
				{Name: []byte("v"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1},
			}})
		case *pgproto3.Bind:
			portal = statements[m.PreparedStatement]
			b.Send(&pgproto3.BindComplete{})
		case *pgproto3.Close:
			b.Send(&pgproto3.CloseComplete{})
		case *pgproto3.Execute:
			value := "1"
			if portal == "SHOW server_version_num" {
				value = f.version
			}
			row := &pgproto3.DataRow{Values: [][]byte{[]byte(value)}}
			switch f.faults[portal] {
			case executeError:
				fail("ERROR")
			case fatal:
				fail("FATAL")
				return errors.Join(b.Flush(), errDropped)
			case dropAtExecute:
				return errors.Join(b.Flush(), errDropped)
			case rowError:
				b.Send(row)
				fail("ERROR")
			case dropAfterRow:
				b.Send(row)
				return errors.Join(b.Flush(), errDropped)
			default:
				b.Send(row)
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			}
		case *pgproto3.Sync:
			skip = false
			b.Send(&pgproto3.ReadyForQuery{TxStatus: status})
			if err := b.Flush(); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected %T", message)
		}
	}
}

// checkLost requires that the run stopped because the connection ended.
func checkLost(t *testing.T, records []record, err error, cause string) {
	t.Helper()
	if records != nil || err == nil {
		t.Fatalf("recorded: %+v, %v", records, err)
	}
	for _, want := range []string{"key: ", "the connection was lost", cause} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%q is not in: %v", want, err)
		}
	}
}

// A connection that ends is not the result of a query.
func TestRecordQueriesStopsWhenTheConnectionIsLost(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fault fault
		cause string
	}{
		"at the description":       {dropAtParse, "unexpected EOF"},
		"at the query":             {dropAtExecute, "unexpected EOF"},
		"after a row":              {dropAfterRow, "unexpected EOF"},
		"FATAL at the description": {parseFatal, "57P01"},
		"FATAL at the query":       {fatal, "57P01"},
	} {
		for _, step := range []string{"query", "predicate"} {
			t.Run(name+", "+step, func(t *testing.T) {
				t.Parallel()
				q := metrics.UserQuery{Query: "the query"}
				if step == "predicate" {
					q.PredicateQuery = "the predicate"
				}
				server := fakePostgres{faults: map[string]fault{"the " + step: c.fault}}
				records, err := recordQueries(t.Context(), server.conn(t), map[string]metrics.UserQuery{"key": q}, 180007)
				checkLost(t, records, err, c.cause)
			})
		}
	}
}

// Outside a transaction no rollback would notice it.
func TestRecordTypesStopsWhenTheConnectionIsLost(t *testing.T) {
	t.Parallel()
	last := typeCases[len(typeCases)-1]
	server := fakePostgres{faults: map[string]fault{typesQuery(last): dropAfterRow}}
	records, err := recordTypes(t.Context(), server.conn(t))
	if records != nil {
		t.Error("recorded")
	}
	checkError(t, err, last.name+": the connection was lost: ", io.ErrUnexpectedEOF)
}

// The connection ended before the query.
func TestRecordRunOnAClosedConnection(t *testing.T) {
	t.Parallel()
	conn := fakePostgres{}.conn(t)
	if err := conn.Raw(func(c any) error {
		pgxConn, ok := c.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("the driver connection is %T", c)
		}
		return pgxConn.Conn().Close(t.Context())
	}); err != nil {
		t.Fatal(err)
	}
	result, err := recordRun(t.Context(), conn, conn, "SELECT 1")
	if err == nil || result.Error != nil {
		t.Errorf("recorded as %+v, error %v", result, err)
	}
}

// Each sign of a lost connection alone.
func TestConnectionLost(t *testing.T) {
	t.Parallel()
	open := fakePostgres{}.conn(t)
	if err := connectionLost(open, errExec); err != nil {
		t.Errorf("an open connection: %v", err)
	}
	checkError(t, connectionLost(open, driver.ErrBadConn), "the connection was lost: ", driver.ErrBadConn)
	closed := fakePostgres{}.conn(t)
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	err := connectionLost(closed, errExec)
	checkError(t, err, "the connection was lost: ", errExec)
	checkError(t, err, "the session: ", sql.ErrConnDone)
}

// An SQL error is the result of the query, and the next query is run.
func TestRecordQueriesKeepsAnSQLError(t *testing.T) {
	t.Parallel()
	const sqlError = "ERROR: no such column (SQLSTATE 42703)"
	for name, c := range map[string]struct {
		fault         fault
		columns, rows int
	}{
		"at the description": {parseError, 0, 0},
		"at the query":       {executeError, 1, 0},
		"after a row":        {rowError, 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := fakePostgres{faults: map[string]fault{"a": c.fault, "p": c.fault}}
			list, err := recordQueries(t.Context(), server.conn(t), map[string]metrics.UserQuery{
				"a": {Query: "a"}, "b": {Query: "b", PredicateQuery: "p"}, "c": {Query: "c"},
			}, 180007)
			if err != nil {
				t.Fatal(err)
			}
			records := byKey(t, list)
			for _, r := range []*recordedResult{new(records["a"].Result), records["b"].Predicate} {
				if r == nil || r.Error == nil || string(*r.Error) != sqlError {
					t.Fatalf("recorded as %+v", r)
				}
				if len(r.Columns) != c.columns || len(r.OIDs) != c.columns || len(r.Rows) != c.rows {
					t.Errorf("columns %v, OIDs %v, rows %v", r.Columns, r.OIDs, r.Rows)
				}
			}
			if !records["b"].Result.Skipped {
				t.Error("run although its predicate failed")
			}
			if r := records["c"].Result; r.Error != nil || len(r.Rows) != 1 {
				t.Errorf("the next query: %+v", r)
			}
		})
	}
}

var errClose = errors.New("no close")

// checkError requires the step and the cause in an error.
func checkError(t *testing.T, err error, step string, cause error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), step) {
		t.Errorf("got %v, expected %q in it", err, step)
	}
	if cause != nil && !errors.Is(err, cause) {
		t.Errorf("%q is not wrapped in: %v", cause, err)
	}
}

func TestRecordFromClose(t *testing.T) {
	t.Parallel()
	t.Run("database", func(t *testing.T) {
		t.Parallel()
		db := sql.OpenDB(faultyServer{prepare: errExec, close: errClose})
		err := recordFrom(t.Context(), db, recordOptions{major: 18})
		checkError(t, err, "SHOW server_version_num: ", errExec)
		checkError(t, err, "close the database: ", errClose)
	})
	t.Run("connection", func(t *testing.T) {
		t.Parallel()
		// database/sql closes a connection on ErrBadConn.
		db := sql.OpenDB(faultyServer{prepare: driver.ErrBadConn})
		err := recordFrom(t.Context(), db, recordOptions{major: 18})
		checkError(t, err, "SHOW server_version_num: ", driver.ErrBadConn)
		checkError(t, err, "close the connection: ", sql.ErrConnDone)
	})
}

// wrongRows gives two columns where the description has one, and fails to
// close.
type wrongRows struct{}

func (wrongRows) Columns() []string         { return []string{"a", "b"} }
func (wrongRows) Close() error              { return errClose }
func (wrongRows) Next([]driver.Value) error { return nil }

func (c faultyConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if c.prepare != nil {
		return nil, c.prepare
	}
	return wrongRows{}, nil
}

func TestRecordRunCloseRows(t *testing.T) {
	t.Parallel()
	_, err := recordRun(t.Context(), fakePostgres{}.conn(t), faultyServer{}.conn(t), "SELECT 1")
	checkError(t, err, "close the rows: ", errClose)
}

func TestRecordFromErrors(t *testing.T) {
	t.Parallel()
	missing := t.TempDir() + "/missing.yaml"
	for name, c := range map[string]struct {
		faults map[string]fault
		step   string
		cause  string
	}{
		"version": {map[string]fault{"SHOW server_version_num": parseError}, "SHOW server_version_num: ", "42703"},
		"types":   {map[string]fault{typeSetup[0]: parseError}, "record the types: ", "42703"},
		"default": {nil, "record the default queries: ", "no such file"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := fakePostgres{version: "180007", faults: c.faults}.open(t)
			err := recordFrom(t.Context(), db, recordOptions{18, missing, true, t.TempDir()})
			if err == nil || !strings.HasPrefix(err.Error(), c.step) {
				t.Errorf("got %v, expected the prefix %q", err, c.step)
			}
			checkError(t, err, c.cause, nil)
		})
	}
}

// A version that CNPG cannot read.
func TestRunsOnServerErrors(t *testing.T) {
	t.Parallel()
	const step = "server_version_num -1: runonserver of q: "
	q := metrics.UserQuery{Query: "SELECT 1", RunOnServer: ">=17.0.0"}
	_, err := runsOnServer("q", q, -1)
	checkError(t, err, "runonserver of q: ", nil)
	_, err = recordQueries(t.Context(), nil, map[string]metrics.UserQuery{"q": q}, -1)
	checkError(t, err, step, nil)
	checkError(t, checkSkipped("q", storedRecord{}, q, -1), step, nil)
	_, err = sample{
		yaml: "q:\n  query: q\n  runonserver: \">=17.0.0\"\n  metrics:\n  - v: {usage: GAUGE}\n", serverVersion: -1,
	}.record()
	checkError(t, err, step, nil)
}
