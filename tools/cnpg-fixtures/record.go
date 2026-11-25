package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/pool"
)

// recordedResult is what one query returned: the names and type OIDs of its
// columns and its rows with the Go type of each value, as the driver gives
// them to database/sql. A query that failed has the error and no rows.
type recordedResult struct {
	Query   text     `json:"query"`
	Columns []text   `json:"columns"`
	OIDs    []uint32 `json:"oids"`
	Rows    [][]any  `json:"rows"`
	Error   *text    `json:"error"`
	// Skipped is set, and only then written, on the result of a query that was
	// not run because its runonserver excludes the server or its predicate
	// refused it. A query that ran and returned no row has none.
	Skipped bool `json:"skipped,omitempty"`
	// The driver values of the rows, before they are given their Go type.
	raw [][]any
}

// recordedRecord is one record of types-<major>.json or default-<major>.json.
type recordedRecord struct {
	Name   text           `json:"name"`
	Result recordedResult `json:"result"`
	// The result of the predicate query of a default query, or null.
	Predicate *recordedResult `json:"predicate"`
	// The server_version_num of the server, only of a query with runonserver.
	ServerVersion int `json:"server_version_num,omitempty"`
}

func (r recordedRecord) key() string { return string(r.Name) }

// recordCommand runs on the server's host, in the container: it connects as
// CNPG does and writes the result sets.
func recordCommand(args []string) error {
	flags := flag.NewFlagSet("record", flag.ContinueOnError)
	dsn := flags.String("dsn", "", "connection string of the server")
	major := flags.Int("major", 0, "major version of the server")
	monitoring := flags.String("monitoring", "", "ConfigMap of the default queries")
	defaults := flags.Bool("default", false, "also record the default queries")
	out := flags.String("out", "", "output directory")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("flags: %w", err)
	}
	if *major <= 0 || *dsn == "" || *out == "" {
		return errors.New("-dsn, -major and -out are required")
	}

	// The connection of CNPG's metrics: its profile sets the datestyle, the
	// search path and the encoding.
	db, err := pool.NewDBConnection(*dsn, pool.ConnectionProfilePostgresql)
	if err != nil {
		return fmt.Errorf("connection string: %w", err)
	}
	return recordFrom(context.Background(), db, recordOptions{*major, *monitoring, *defaults, *out})
}

// recordOptions are the flags of the command "record", apart from the server.
type recordOptions struct {
	major      int
	monitoring string
	defaults   bool
	out        string
}

// recordFrom writes the result sets of the server of db, and closes db.
func recordFrom(ctx context.Context, db *sql.DB, o recordOptions) (err error) {
	defer func() { err = errors.Join(err, wrap("close the database", db.Close())) }()
	// One session for all, so that the types created first are there.
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { err = errors.Join(err, wrap("close the connection", conn.Close())) }()

	var version string
	if err := conn.QueryRowContext(ctx, "SHOW server_version_num").Scan(&version); err != nil {
		return fmt.Errorf("SHOW server_version_num: %w", err)
	}
	serverVersion, err := strconv.Atoi(version)
	if err != nil {
		return fmt.Errorf("server_version_num: %w", err)
	}
	if serverVersion/10000 != o.major {
		return fmt.Errorf("the server is %s, expected major %d", version, o.major)
	}

	types, err := recordTypes(ctx, conn)
	if err != nil {
		return fmt.Errorf("record the types: %w", err)
	}
	files := []file{{fmt.Sprintf("types-%d.json", o.major), types}}
	if o.defaults {
		queries, err := recordDefaults(ctx, conn, o.monitoring, serverVersion)
		if err != nil {
			return fmt.Errorf("record the default queries: %w", err)
		}
		files = append(files, file{fmt.Sprintf("default-%d.json", o.major), queries})
	}
	for _, f := range files {
		if err := f.write(o.out); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
	}
	return nil
}

// wrap adds the step to an error, if there is one.
func wrap(step string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", step, err)
}

// queryer is what a connection and a transaction have in common.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// recordRun runs a query as the exporter does, through database/sql with the
// pgx driver, and keeps the driver values. The type OIDs come from the
// description of the statement, which database/sql does not show. A query that
// fails keeps the error, the columns that the description gave and the rows
// read before it. An error of this program, and a lost connection, are returned.
func recordRun(ctx context.Context, conn *sql.Conn, q queryer, query string) (result recordedResult, err error) {
	result = recordedResult{
		Query: text(query), Columns: []text{}, OIDs: []uint32{}, Rows: [][]any{},
	}
	fail := func(err error) (recordedResult, error) {
		if lost := connectionLost(conn, err); lost != nil {
			return result, lost
		}
		t := text(err.Error())
		result.Error = &t
		return result, nil
	}
	err = conn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("the driver connection is %T", driverConn)
		}
		description, err := c.Conn().Prepare(ctx, "", query)
		if err != nil {
			return fmt.Errorf("describe: %w", err)
		}
		for _, field := range description.Fields {
			result.Columns = append(result.Columns, text(field.Name))
			result.OIDs = append(result.OIDs, field.DataTypeOID)
		}
		return nil
	})
	// Only an error of the server is the result of the query. Its own text is
	// recorded: "describe" in it would change the bytes of the record, which
	// TestRecordQueriesKeepsAnSQLError and TestServer check.
	var sqlError *pgconn.PgError
	if errors.As(err, &sqlError) {
		return fail(sqlError)
	}
	if err != nil {
		if lost := connectionLost(conn, err); lost != nil {
			return result, lost
		}
		return result, fmt.Errorf("prepare the query: %w", err)
	}
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return fail(err)
	}
	// Closed already when every row was read, also if that ended in an error.
	defer func() { err = errors.Join(err, wrap("close the rows", rows.Close())) }()
	for rows.Next() {
		values := make([]any, len(result.Columns))
		pointers := make([]any, len(values))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return fail(err)
		}
		row := make([]any, len(values))
		for i, v := range values {
			// A driver value only: a type outside the list is a fault of this
			// program, not an error of the query.
			t, err := tag(v)
			if err != nil {
				return result, fmt.Errorf("column %q of %q: %w", result.Columns[i], query, err)
			}
			row[i] = t
		}
		result.Rows = append(result.Rows, row)
		result.raw = append(result.raw, values)
	}
	if err := rows.Err(); err != nil {
		return fail(err)
	}
	return result, nil
}

// connectionLost returns why the query has no result, if err is there because
// the connection ended, or nil. A FATAL error of the server is also one.
func connectionLost(conn *sql.Conn, err error) error {
	closed := errors.Is(err, driver.ErrBadConn)
	rawErr := conn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*stdlib.Conn)
		closed = closed || ok && c.Conn().IsClosed()
		return nil
	})
	if closed || rawErr != nil {
		return wrap("the connection was lost", errors.Join(err, wrap("the session", rawErr)))
	}
	return nil
}

// monitoringTx begins the transaction of CNPG's createMonitoringTx: read only,
// with the search path and standard_conforming_strings it sets.
func monitoringTx(ctx context.Context, conn *sql.Conn) (*sql.Tx, error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	for _, statement := range []string{
		"SET LOCAL search_path = pg_catalog, public, pg_temp",
		"SET standard_conforming_strings TO on",
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return nil, errors.Join(wrap(statement, err), rollback(tx))
		}
	}
	return tx, nil
}

// rollback ends the transaction.
func rollback(tx *sql.Tx) error { return wrap("rollback", tx.Rollback()) }

// predicateAllows says whether CNPG runs the query after its predicate query
// (UserQuery.isCollectable): the first row of the result is scanned into a
// sql.NullBool, so an error, no row, more or less than one column, a NULL, a
// value that driver.Bool refuses and false all skip it. columns is the number
// of columns, rows the driver values.
func predicateAllows(failed bool, columns int, rows [][]any) bool {
	if failed || len(rows) == 0 || columns != 1 || rows[0][0] == nil {
		return false
	}
	allowed, err := driver.Bool.ConvertValue(rows[0][0])
	return err == nil && allowed == true
}

// recordDefaults records the default queries of the file at path.
func recordDefaults(ctx context.Context, conn *sql.Conn, path string, serverVersion int) ([]record, error) {
	documents, err := defaultQueriesFile(path)
	if err != nil {
		return nil, fmt.Errorf("default queries: %w", err)
	}
	queries, err := metrics.ParseQueries(documents[0].input)
	if err != nil {
		return nil, fmt.Errorf("parse the default queries: %w", err)
	}
	records, err := recordQueries(ctx, conn, queries, serverVersion)
	if err != nil {
		return nil, fmt.Errorf("run the default queries: %w", err)
	}
	if len(records) == 0 {
		return nil, errors.New("no default queries")
	}
	return records, nil
}

// recordQueries runs every query, and its predicate query when it has one, in
// the database postgres of a plain server, in a monitoring transaction. A
// query that fails there, for example because it needs an object that CNPG
// creates, keeps its error. As in CNPG, nothing is run, the predicate query
// included, when runonserver excludes the server, and the query is not run when
// its predicate fails or does not allow it; its result then has skipped set.
func recordQueries(
	ctx context.Context, conn *sql.Conn, queries map[string]metrics.UserQuery, serverVersion int,
) ([]record, error) {
	var records []record
	for _, key := range sortedKeys(queries) {
		q := queries[key]
		r := recordedRecord{Name: text(key)}
		if q.RunOnServer != "" {
			r.ServerVersion = serverVersion
			runs, err := runsOnServer(key, q, serverVersion)
			if err != nil {
				return nil, fmt.Errorf("server_version_num %d: %w", serverVersion, err)
			}
			if !runs {
				r.Result = skippedResult(q)
				records = append(records, r)
				continue
			}
		}
		tx, err := monitoringTx(ctx, conn)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		skipped := false
		if q.PredicateQuery != "" {
			p, err := recordRun(ctx, conn, tx, q.PredicateQuery)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", key, errors.Join(wrap("predicate query", err), rollback(tx)))
			}
			r.Predicate = &p
			skipped = !predicateAllows(p.Error != nil, len(p.Columns), p.raw)
		}
		if skipped {
			r.Result = skippedResult(q)
		} else if r.Result, err = recordRun(ctx, conn, tx, q.Query); err != nil {
			return nil, fmt.Errorf("%s: %w", key, errors.Join(wrap("query", err), rollback(tx)))
		}
		// Rolling back a read-only transaction is the same as committing it,
		// and a transaction that failed cannot commit.
		if err := rollback(tx); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		records = append(records, r)
	}
	return records, nil
}

// skippedResult is the result of a query that CNPG does not run.
func skippedResult(q metrics.UserQuery) recordedResult {
	return recordedResult{
		Query: text(q.Query), Columns: []text{}, OIDs: []uint32{}, Rows: [][]any{}, Skipped: true,
	}
}

// typeSetup creates the types that the cases use. The OIDs of an enum, a
// composite and their arrays depend on the order of creation, which is fixed
// here. A domain is reported by the server as its base type.
var typeSetup = []string{
	"CREATE TYPE public.argus_mood AS ENUM ('sad', 'ok', 'happy')",
	"CREATE TYPE public.argus_pair AS (a int4, b text, c float8[])",
	"CREATE DOMAIN public.argus_positive AS int4 CHECK (VALUE > 0)",
}

// typeCase is one type with the constant expressions that are recorded. A
// NULL of the type is added to each.
type typeCase struct {
	name  string
	exprs []string
}

// typeCases cover every type that pgx's stdlib converts by its OID (bool,
// bytea, int2, int4, int8, float4, float8, oid, xid, cid, json, jsonb, xml,
// date, timestamp, timestamptz) and the types that it returns as text.
var typeCases = []typeCase{
	{"bool", []string{"true", "false"}},
	{"bytea", []string{`'\x00ff'::bytea`, `''::bytea`, `'\xdeadbeef'::bytea`, `convert_to('é', 'UTF8')`}},
	{"int2", []string{"0::int2", "1::int2", "-1::int2", "32767::int2", `'-32768'::int2`}},
	{"int4", []string{"0", "1", "-1", "2147483647", "-2147483648"}},
	{"int8", []string{
		"0::int8", "-1::int8", "9007199254740993::int8", "9223372036854775807::int8", "(-9223372036854775807 - 1)::int8",
	}},
	{"float4", []string{
		"0::float4", "'-0'::float4", "1.5::float4", "0.1::float4", "'NaN'::float4", "'Infinity'::float4",
		"'-Infinity'::float4", "3.4028235e38::float4", "1e-45::float4",
	}},
	{"float8", []string{
		"0::float8", "'-0'::float8", "1.5::float8", "0.1::float8", "'NaN'::float8", "'Infinity'::float8",
		"'-Infinity'::float8", "1.7976931348623157e308::float8", "5e-324::float8", "9007199254740993::float8",
	}},
	{"numeric", []string{
		"0::numeric", "1.50::numeric", "-1.5::numeric", "'NaN'::numeric", "'Infinity'::numeric",
		"'-Infinity'::numeric", "12345678901234567890.123456789::numeric", "1e100::numeric", "0.000001::numeric",
		"'-0.0'::numeric",
	}},
	{"text", []string{`'abc'`, `''`, `'é 日本 😀'`, `E'a\nb'`, `'a"b\'`, `' padded '`}},
	{"varchar", []string{`'abc'::varchar(5)`, `''::varchar`}},
	{"bpchar", []string{`'ab'::char(5)`, `'abcde'::char(5)`}},
	{"name", []string{`'abc'::name`, `'pg_catalog'::name`}},
	{"char", []string{`'a'::"char"`, `'é'::"char"`, `'0'::"char"`}},
	{"money", []string{`'12.34'::money`, `'-0.01'::money`, `'92233720368547758.07'::money`}},
	{"date", []string{
		"'2026-11-24'::date", "'epoch'::date", "'infinity'::date", "'-infinity'::date", "'4713-01-01 BC'::date",
		"'5874897-12-31'::date",
	}},
	{"time", []string{"'12:34:56.789012'::time", "'00:00:00'::time", "'24:00:00'::time"}},
	{"timetz", []string{"'12:34:56+02'::timetz", "'00:00:00-05:30'::timetz"}},
	{"timestamp", []string{
		"'2026-11-24 12:34:56.789012'::timestamp", "'epoch'::timestamp", "'infinity'::timestamp",
		"'-infinity'::timestamp", "'4713-01-01 00:00:00 BC'::timestamp", "'294276-12-31 23:59:59.999999'::timestamp",
	}},
	{"timestamptz", []string{
		"'2026-11-24 12:34:56.789012+02'::timestamptz", "'epoch'::timestamptz", "'infinity'::timestamptz",
		"'-infinity'::timestamptz", "'4713-01-01 00:00:00+00 BC'::timestamptz",
		"'294276-12-31 23:59:59.999999+00'::timestamptz",
	}},
	{"interval", []string{
		"'1 day 02:03:04.5'::interval", "'-1 month'::interval", "'1 year 2 mons 3 days'::interval", "'0'::interval",
		"'infinity'::interval", "'-infinity'::interval", "'178000000 years'::interval",
	}},
	{"uuid", []string{
		"'00000000-0000-0000-0000-000000000000'::uuid", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
	}},
	{"inet", []string{"'192.168.0.1'::inet", "'192.168.0.1/24'::inet", "'::1'::inet", "'2001:db8::/32'::inet"}},
	{"cidr", []string{"'192.168.0.0/24'::cidr", "'2001:db8::/32'::cidr"}},
	{"macaddr", []string{"'08:00:2b:01:02:03'::macaddr"}},
	{"macaddr8", []string{"'08:00:2b:01:02:03:04:05'::macaddr8"}},
	{"json", []string{
		`'{"a": [1, 2.50, null], "b": "é"}'::json`, `'null'::json`, `'"x"'::json`, `'[]'::json`, `'1e400'::json`,
	}},
	{"jsonb", []string{
		`'{"a": [1, 2.50, null], "b": "é"}'::jsonb`, `'null'::jsonb`, `'"x"'::jsonb`, `'[]'::jsonb`, `'1e400'::jsonb`,
	}},
	{"jsonpath", []string{`'$.a[*] ? (@ > 1)'::jsonpath`}},
	{"xml", []string{`'<a b="1">é</a>'::xml`, `'<a/>'::xml`}},
	{"oid", []string{"0::oid", "'4294967295'::oid", "'pg_class'::regclass::oid"}},
	{"xid", []string{"'0'::xid", "'4294967295'::xid"}},
	{"cid", []string{"'0'::cid", "'4294967295'::cid"}},
	{"xid8", []string{"'0'::xid8", "'18446744073709551615'::xid8"}},
	{"tid", []string{"'(0,1)'::tid"}},
	{"pg_lsn", []string{"'16/B374D848'::pg_lsn", "'0/0'::pg_lsn", "'FFFFFFFF/FFFFFFFF'::pg_lsn"}},
	{"pg_snapshot", []string{"'10:20:10,14,15'::pg_snapshot"}},
	{"regclass", []string{"'pg_class'::regclass"}},
	{"regtype", []string{"'int4'::regtype"}},
	{"bit", []string{"B'101'::bit(3)", "B'0'::bit(1)", "B'1010101010'::bit(10)"}},
	{"varbit", []string{"B'1011'::varbit", "B''::varbit", "B'101010101010101'::varbit"}},
	{"point", []string{"'(1,2)'::point"}},
	{"box", []string{"'(1,2),(3,4)'::box"}},
	{"circle", []string{"'<(1,2),3>'::circle"}},
	{"tsvector", []string{"to_tsvector('simple', 'a fat cat')"}},
	{"tsquery", []string{"to_tsquery('simple', 'a & b')"}},
	{"int2vector", []string{"'1 2 3'::int2vector"}},
	{"oidvector", []string{"'1 2 3'::oidvector"}},
	{"int4range", []string{"'[1,10)'::int4range", "'empty'::int4range", "'(,5]'::int4range", "'[1,)'::int4range"}},
	{"int8range", []string{"'[1,10)'::int8range"}},
	{"numrange", []string{"'[1.5,2.5]'::numrange", "'(,)'::numrange"}},
	{"daterange", []string{"'[2026-01-01,2026-12-31)'::daterange", "'(,infinity)'::daterange"}},
	{"tsrange", []string{"'[2026-01-01 00:00,2026-01-02 12:30)'::tsrange"}},
	{"tstzrange", []string{"'[2026-01-01 00:00+00,2026-01-02 12:30+00)'::tstzrange"}},
	{"int4multirange", []string{"'{[1,3),[5,8)}'::int4multirange", "'{}'::int4multirange"}},
	{"record", []string{"ROW(1, 'a', NULL)", "ROW()", "ROW(ROW(1, 2), 'x')"}},
	{"composite", []string{
		"ROW(1, 'a b', ARRAY[1.5, NULL]::float8[])::public.argus_pair", "ROW(NULL, NULL, NULL)::public.argus_pair",
		`ROW(2, 'q"uo,te', '{}')::public.argus_pair`,
	}},
	{"enum", []string{"'ok'::public.argus_mood", "'happy'::public.argus_mood"}},
	{"domain", []string{"1::public.argus_positive", "2147483647::public.argus_positive"}},
	{"bool[]", []string{"ARRAY[true, NULL, false]::bool[]"}},
	{"bytea[]", []string{`ARRAY['\x00'::bytea, NULL, '\xff']::bytea[]`}},
	{"text[]", []string{
		`ARRAY['a', 'b c', NULL, 'NULL', '', 'q"uo,te', '{x}', 'é']::text[]`, "ARRAY[]::text[]",
		"ARRAY[NULL]::text[]", "'[0:1]={a,b}'::text[]",
	}},
	{"varchar[]", []string{`ARRAY['a', NULL]::varchar[]`}},
	{"int2[]", []string{"ARRAY[1, NULL, -1]::int2[]"}},
	{"int4[]", []string{
		"ARRAY[1, NULL, 3]::int4[]", "ARRAY[]::int4[]", "ARRAY[[1, 2], [3, 4]]::int4[]", "ARRAY[[[1], [2]], [[3], [4]]]::int4[]",
		"'[0:2]={1,2,3}'::int4[]", "'[-1:0][3:4]={{1,2},{3,4}}'::int4[]",
	}},
	{"int8[]", []string{
		"ARRAY[1, NULL, 9223372036854775807]::int8[]", "ARRAY[]::int8[]", "ARRAY[[1, 2], [3, NULL]]::int8[]",
		"ARRAY[NULL, NULL]::int8[]",
	}},
	{"float4[]", []string{"ARRAY[1.5, NULL, 'NaN']::float4[]"}},
	{"float8[]", []string{
		"ARRAY[1.5, NULL, 'NaN', 'Infinity', '-Infinity', 0.1]::float8[]", "ARRAY[]::float8[]",
		"ARRAY[[1.5, NULL], [2.5, 'NaN']]::float8[]", "ARRAY[NULL]::float8[]",
	}},
	{"numeric[]", []string{"ARRAY[1.50, NULL, 'NaN']::numeric[]"}},
	{"date[]", []string{"ARRAY['2026-11-24', NULL, 'infinity']::date[]"}},
	{"timestamptz[]", []string{"ARRAY['2026-11-24 12:00+02', NULL, '-infinity']::timestamptz[]"}},
	{"interval[]", []string{"ARRAY['1 day', NULL]::interval[]"}},
	{"uuid[]", []string{"ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', NULL]::uuid[]"}},
	{"jsonb[]", []string{`ARRAY['{"a": 1}', NULL, 'null']::jsonb[]`}},
	{"oid[]", []string{"ARRAY[1, NULL, 4294967295]::oid[]"}},
	{"int4range[]", []string{"ARRAY['[1,2)', NULL, 'empty']::int4range[]"}},
	{"enum[]", []string{"ARRAY['ok', NULL]::public.argus_mood[]"}},
	{"composite[]", []string{"ARRAY[ROW(1, 'a', NULL), NULL]::public.argus_pair[]"}},
}

// typesQuery gives the cases of one type as one result set: the number of the
// row n, and the value v. The last row is NULL.
func typesQuery(c typeCase) string {
	var b strings.Builder
	b.WriteString("SELECT n, v FROM (VALUES ")
	for i, e := range c.exprs {
		fmt.Fprintf(&b, "(%d, %s), ", i+1, e)
	}
	fmt.Fprintf(&b, "(%d, NULL)) AS t(n, v) ORDER BY n", len(c.exprs)+1)
	return b.String()
}

func recordTypes(ctx context.Context, conn *sql.Conn) ([]record, error) {
	for _, statement := range typeSetup {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("%s: %w", statement, err)
		}
	}
	var records []record
	for _, c := range typeCases {
		result, err := recordRun(ctx, conn, conn, typesQuery(c))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", c.name, err)
		}
		records = append(records, recordedRecord{Name: text(c.name), Result: result})
	}
	return records, nil
}
