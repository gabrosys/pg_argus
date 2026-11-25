package main

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"go.yaml.in/yaml/v4"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
)

const metricPrefix = "cnpg"

// sample is one query file with one query, and the result set of that query.
type sample struct {
	name    string
	yaml    string
	columns []string
	rows    [][]any
	// The result set of the predicate query. Present when the query has one.
	predicate *resultSet
	// The server_version_num of the server that the query was recorded on, or 0.
	// CNPG does not run the query when its runonserver excludes that version.
	serverVersion int
}

type resultSet struct {
	columns []string
	rows    [][]any
}

type resultSetRecord struct {
	Columns []text  `json:"columns"`
	Rows    [][]any `json:"rows"`
}

type sampleRecord struct {
	Name      text             `json:"name"`
	YAML      text             `json:"yaml"`
	Columns   []text           `json:"columns"`
	Rows      [][]any          `json:"rows"`
	Predicate *resultSetRecord `json:"predicate"`
	// Only of a recorded query that has runonserver.
	ServerVersion int      `json:"server_version_num,omitempty"`
	Errors        []text   `json:"decode_errors"`
	Error         *text    `json:"error"`
	Metrics       []metric `json:"metrics"`
}

func (r sampleRecord) key() string { return string(r.Name) }

type metric struct {
	Name   text     `json:"name"`
	Help   text     `json:"help"`
	Type   string   `json:"type"`
	Labels [][]text `json:"labels"`
	Value  *bits    `json:"value,omitempty"`
	// Of a histogram.
	Count   *uint64 `json:"count,omitempty"`
	Sum     *bits   `json:"sum,omitempty"`
	Buckets [][]any `json:"buckets,omitempty"`
}

// tagged writes a driver value with its Go type. The values of the fixtures
// are driver values by construction.
func tagged(v any) any {
	t, err := tag(v)
	if err != nil {
		panic(err)
	}
	return t
}

// tag writes a driver value with its Go type, or fails for a type that a
// driver.Value cannot have.
func tag(v any) (any, error) {
	switch v := v.(type) {
	case nil:
		return nil, nil
	case int64:
		return map[string]int64{"int64": v}, nil
	case float64:
		return map[string]bits{"float64": bits(v)}, nil
	case bool:
		return map[string]bool{"bool": v}, nil
	case string:
		return map[string]text{"string": text(v)}, nil
	case []byte:
		return map[string]text{"bytes": text(v)}, nil
	case time.Time:
		return map[string][]int64{"time": {v.Unix(), int64(v.Nanosecond())}}, nil
	default:
		return nil, fmt.Errorf("%T is not a driver value", v)
	}
}

func sampleRecords(samples []sample) ([]record, error) {
	var records []record
	for _, s := range samples {
		r, err := s.record()
		if err != nil {
			return nil, fmt.Errorf("sample %q: %w", s.name, err)
		}
		first, err := marshal(r)
		if err != nil {
			return nil, fmt.Errorf("sample %q: %w", s.name, err)
		}
		// CNPG walks maps, so that some files give another result each time.
		// Such a file cannot be a fixture.
		for range 30 {
			again, err := s.record()
			if err != nil {
				return nil, fmt.Errorf("sample %q: %w", s.name, err)
			}
			if other, err := marshal(again); err != nil || !bytes.Equal(first, other) {
				return nil, fmt.Errorf("sample %q: the result changes between runs", s.name)
			}
		}
		records = append(records, r)
	}
	return records, nil
}

func (s sample) record() (sampleRecord, error) {
	r := sampleRecord{Name: text(s.name), YAML: text(s.yaml), Metrics: []metric{}, ServerVersion: s.serverVersion}
	result, err := resultSet{s.columns, s.rows}.record()
	if err != nil {
		return r, fmt.Errorf("the result set: %w", err)
	}
	r.Columns, r.Rows = result.Columns, result.Rows
	if s.predicate != nil {
		if r.Predicate, err = s.predicate.record(); err != nil {
			return r, fmt.Errorf("the predicate result: %w", err)
		}
	}

	queries, err := metrics.ParseQueries([]byte(s.yaml))
	if err != nil {
		r.Errors = errorTexts(err)
		return r, nil
	}
	if len(queries) != 1 {
		return r, fmt.Errorf("%d queries, expected 1", len(queries))
	}
	for key, q := range queries {
		if s.serverVersion != 0 {
			runs, err := runsOnServer(key, q, s.serverVersion)
			if err != nil {
				return r, fmt.Errorf("server_version_num %d: %w", s.serverVersion, err)
			}
			if !runs {
				if s.predicate != nil || len(s.columns) != 0 || len(s.rows) != 0 {
					return r, errors.New("a query that runonserver excludes has a result set")
				}
				continue
			}
		}
		if (q.PredicateQuery != "") != (s.predicate != nil) {
			return r, errors.New("a predicate query needs a result set, and the reverse")
		}
		db := sql.OpenDB(replay{q.PredicateQuery, s.predicate, resultSet{s.columns, s.rows}})
		results, err := metrics.FixtureRun(metricPrefix, key, q, db)
		if err := errors.Join(err, db.Close()); err != nil {
			t := text(err.Error())
			r.Error = &t
		}
		for _, result := range results {
			m, err := newMetric(result)
			if err != nil {
				return r, fmt.Errorf("a metric of %s: %w", key, err)
			}
			r.Metrics = append(r.Metrics, m)
		}
	}
	slices.SortStableFunc(r.Metrics, func(a, b metric) int {
		return cmp.Or(
			cmp.Compare(a.Name, b.Name),
			slices.CompareFunc(a.Labels, b.Labels, slices.Compare[[]text]),
		)
	})
	return r, nil
}

// runsOnServer says whether CNPG runs the query on a server with that
// server_version_num, apart from its predicate: QueriesCollector.toBeChecked.
func runsOnServer(key string, q metrics.UserQuery, serverVersion int) (bool, error) {
	db := sql.OpenDB(replay{result: resultSet{
		[]string{"server_version_num"}, [][]any{{strconv.Itoa(serverVersion)}},
	}})
	runs, err := metrics.FixtureRunsOn(metricPrefix, key, q, db)
	if err := errors.Join(err, db.Close()); err != nil {
		return false, fmt.Errorf("runonserver of %s: %w", key, err)
	}
	return runs, nil
}

func (r resultSet) record() (*resultSetRecord, error) {
	out := &resultSetRecord{Columns: texts(r.columns), Rows: [][]any{}}
	for _, row := range r.rows {
		if len(row) != len(r.columns) {
			return nil, fmt.Errorf("a row has %d values for %d columns", len(row), len(r.columns))
		}
		values := []any{}
		for _, v := range row {
			values = append(values, tagged(v))
		}
		out.Rows = append(out.Rows, values)
	}
	return out, nil
}

func newMetric(in prometheus.Metric) (metric, error) {
	var out metric
	// The name has no accessor: "Desc{fqName: %q, help: %q, ".
	rest, ok := strings.CutPrefix(in.Desc().String(), "Desc{fqName: ")
	if !ok {
		return out, errors.New("unexpected description " + in.Desc().String())
	}
	for _, field := range []struct {
		separator string
		value     *text
	}{{"", &out.Name}, {", help: ", &out.Help}} {
		if rest, ok = strings.CutPrefix(rest, field.separator); !ok {
			return out, errors.New("unexpected description " + in.Desc().String())
		}
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return out, fmt.Errorf("description %s: %w", in.Desc(), err)
		}
		value, err := strconv.Unquote(quoted)
		if err != nil {
			return out, fmt.Errorf("description %s: %w", in.Desc(), err)
		}
		*field.value, rest = text(value), rest[len(quoted):]
	}

	var m dto.Metric
	if err := in.Write(&m); err != nil {
		return out, fmt.Errorf("write %s: %w", out.Name, err)
	}
	out.Labels = [][]text{}
	for _, l := range m.GetLabel() {
		out.Labels = append(out.Labels, []text{text(l.GetName()), text(l.GetValue())})
	}
	switch {
	case m.Counter != nil:
		out.Type, out.Value = "counter", new(bits(m.Counter.GetValue()))
	case m.Gauge != nil:
		out.Type, out.Value = "gauge", new(bits(m.Gauge.GetValue()))
	case m.Histogram != nil:
		out.Type = "histogram"
		out.Count, out.Sum = new(m.Histogram.GetSampleCount()), new(bits(m.Histogram.GetSampleSum()))
		buckets := m.Histogram.GetBucket()
		// Prometheus sorts them by bound, but NaN bounds have no order.
		slices.SortFunc(buckets, func(a, b *dto.Bucket) int {
			return cmp.Or(
				cmp.Compare(a.GetUpperBound(), b.GetUpperBound()),
				cmp.Compare(a.GetCumulativeCount(), b.GetCumulativeCount()),
			)
		})
		for _, b := range buckets {
			out.Buckets = append(out.Buckets, []any{bits(b.GetUpperBound()), b.GetCumulativeCount()})
		}
	default:
		return out, fmt.Errorf("unexpected metric %v", &m)
	}
	return out, nil
}

// replay is a database that answers the predicate query with one result set
// and every other query with another.
type replay struct {
	predicateQuery string
	predicate      *resultSet
	result         resultSet
}

func (r replay) Connect(context.Context) (driver.Conn, error) { return connection{r}, nil }
func (r replay) Driver() driver.Driver                        { return nil }

type connection struct{ replay }

func (connection) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (connection) Close() error                        { return nil }
func (connection) Begin() (driver.Tx, error)           { return transaction{}, nil }

func (connection) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return transaction{}, nil
}

func (connection) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

func (c connection) QueryContext(
	_ context.Context, query string, _ []driver.NamedValue,
) (driver.Rows, error) {
	if c.predicate != nil && query == c.predicateQuery {
		return &rows{resultSet: *c.predicate}, nil
	}
	return &rows{resultSet: c.result}, nil
}

type transaction struct{}

func (transaction) Commit() error   { return nil }
func (transaction) Rollback() error { return nil }

type rows struct {
	resultSet
	next int
}

func (r *rows) Columns() []string { return r.columns }
func (r *rows) Close() error      { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	for i, v := range r.rows[r.next] {
		dest[i] = v
	}
	r.next++
	return nil
}

func collectSamples(documents []document) ([]sample, error) {
	samples := handWritten()
	samples = append(samples, typeSamples()...)
	samples = append(samples, histogramSamples()...)
	predicates, err := predicateSamples()
	if err != nil {
		return nil, fmt.Errorf("the predicate samples: %w", err)
	}
	samples = append(samples, predicates...)
	for _, d := range documents {
		if strings.HasPrefix(d.name, "default/") || strings.HasPrefix(d.name, "page/") {
			s, err := syntheticSamples(d)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", d.name, err)
			}
			samples = append(samples, s...)
		}
	}
	return samples, nil
}

// querySources returns the text of each query of a file, from its key to the
// next one, so that a sample can hold one query.
func querySources(input []byte) (map[string]string, error) {
	var node yaml.Node
	if err := yaml.Unmarshal(input, &node); err != nil {
		return nil, fmt.Errorf("parse the file: %w", err)
	}
	lines := strings.SplitAfter(string(input), "\n")
	sources := map[string]string{}
	top := node.Content[0].Content
	for i := 0; i+1 < len(top); i += 2 {
		end := len(lines)
		if i+2 < len(top) {
			end = top[i+2].Line - 1
		}
		sources[top[i].Value] = strings.Join(lines[top[i].Line-1:end], "")
	}
	return sources, nil
}

// syntheticSamples gives every query of a file rows of values that suit its
// columns: two rows, or one when it has no label to tell them apart.
func syntheticSamples(d document) ([]sample, error) {
	queries, err := metrics.ParseQueries(d.input)
	if err != nil {
		if d.queries {
			return nil, fmt.Errorf("parse the queries: %w", err)
		}
		return nil, nil // A manifest on the page.
	}
	sources, err := querySources(d.input)
	if err != nil {
		return nil, fmt.Errorf("split the queries: %w", err)
	}

	var samples []sample
	for _, key := range sortedKeys(queries) {
		if len(queries[key].Metrics) == 0 {
			continue // A manifest on the page that decodes as a query file.
		}
		s := sample{name: "synthetic/" + d.name + "/" + key, yaml: sources[key], rows: [][]any{nil, nil}}
		if queries[key].PredicateQuery != "" {
			s.predicate = &resultSet{[]string{"predicate"}, [][]any{{true}}}
		}
		labels := false
		add := func(column string, first, second any) {
			s.columns = append(s.columns, column)
			s.rows[0] = append(s.rows[0], first)
			s.rows[1] = append(s.rows[1], second)
		}
		for _, m := range queries[key].Metrics {
			for _, name := range sortedKeys(m) {
				n := int64(len(s.columns))
				switch m[name].Usage {
				case metrics.LABEL:
					labels = true
					add(name, name+" one", name+" two")
				case metrics.COUNTER, metrics.GAUGE:
					add(name, n*10, float64(n)+0.5)
				case metrics.DURATION:
					add(name, "1h2m3.5s", "-1")
				case metrics.MAPPEDMETRIC:
					values := sortedKeys(m[name].Mapping)
					add(name, strings.Join(values[:min(1, len(values))], ""), "not mapped")
				case metrics.HISTOGRAM:
					add(name, "{1,2}", "{1,2}")
					add(name+"_bucket", "{1,5}", "{2,6}")
					add(name+"_sum", 1.5, 2.5)
					add(name+"_count", int64(7), int64(8))
				case metrics.DISCARD:
					add(name, "discarded", nil)
				}
			}
		}
		if !labels {
			s.rows = s.rows[:1]
		}
		samples = append(samples, s)
	}
	if d.queries && len(samples) != len(queries) {
		return nil, fmt.Errorf("%d samples for %d queries", len(samples), len(queries))
	}
	return samples, nil
}

// typedValues are the values of every Go type that a driver can return.
var typedValues = []struct {
	name   string
	values []any
}{
	{"null", []any{nil}},
	{"int64", []any{
		int64(0), int64(1), int64(-1), int64(42), int64(999999), int64(1000000), int64(1 << 53), int64(1<<53 + 1),
		int64(math.MaxInt64), int64(math.MinInt64),
	}},
	{"float64", []any{
		0.0, math.Copysign(0, -1), 1.0, -1.0, 1.5, -1.5, 3.9, 0.1, 100000.0, 1e6, 1234567.0, 1e20, 1e21, 1e-4, 1e-5,
		math.MaxFloat64, math.SmallestNonzeroFloat64, math.NaN(), math.Inf(1), math.Inf(-1),
	}},
	{"bool", []any{true, false}},
	{"string", stringValues()},
	{"bytes", byteValues()},
	{"time", []any{
		time.Unix(0, 0).UTC(), time.Unix(1700000000, 0).UTC(), time.Unix(1700000000, 999999999).UTC(),
		time.Unix(-1, 500000000).UTC(), time.Unix(-1, 0).UTC(), time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Date(2026, 11, 24, 12, 0, 0, 0, time.FixedZone("", 2*3600)), time.Date(-4712, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(294276, 12, 31, 23, 59, 59, 0, time.UTC),
	}},
}

func stringValues() []any {
	var out []any
	for _, s := range []string{
		"", " ", "abc", "0", "1", "-1", "+1", "1.5", "-1.5", " 1", "1 ", "1\n", "1e3", "1e400", "-1e400", "1_000", "0x10",
		"0x1p-2", "NaN", "nan", "Infinity", "-Infinity", "+inf", "true", "false", "t", "1h2m3.5s", "1ms", "1.9ms",
		"-1.9ms", "-2s", "1µs", "1us", "1500us", "1 ms", "1d", "01:02:03", "9223372036854775807ns",
		"9223372036854775808ns", "2562047h47m16.854775807s", "-2562047h47m16.854775808s", "9007199254740993ms",
		"18446744073709551615", "18446744073709551616", "9007199254740993", "{1,2}", "{}", "é", "日本 😀", "a\nb", "a\"b\\",
		"a\x00b", "\x01", "\u0085", "\ufeff", "\ufffd", "\xff", "a\xe9", "\xed\xa0\x80", "2001-01-01",
		strings.Repeat("a", 1024), strings.Repeat("a", 1025), strings.Repeat("é", 512), strings.Repeat("é", 513),
	} {
		out = append(out, s)
	}
	return out
}

func byteValues() []any {
	var out []any
	for _, s := range stringValues() {
		out = append(out, []byte(s.(string)))
	}
	return out
}

// typeSamples crosses every usage with every Go type. Each row has the number
// of the value in the column n, which is a label, or for LABEL the metric.
func typeSamples() []sample {
	var samples []sample
	for _, usage := range []string{"COUNTER", "GAUGE", "MAPPEDMETRIC", "DURATION", "DISCARD", "LABEL", "HISTOGRAM"} {
		for _, t := range typedValues {
			s := sample{
				name:    fmt.Sprintf("type/%s/%s", usage, t.name),
				columns: []string{"n", "v"},
				yaml: "q:\n  query: q\n  metrics:\n  - n: {usage: LABEL}\n  - v:\n      usage: " + usage + "\n" +
					"      metric_mapping: {abc: 1, \"\": 2, \"1\": 3.5, \"-1\": -4, \"true\": 5, NaN: .nan, Infinity: .inf, é: 6}\n",
			}
			switch usage {
			case "LABEL":
				s.yaml = "q:\n  query: q\n  metrics:\n  - n: {usage: GAUGE}\n  - v: {usage: LABEL}\n"
			case "HISTOGRAM":
				s.columns = append(s.columns, "v_bucket", "v_sum", "v_count")
			}
			for i, v := range t.values {
				row := []any{strconv.Itoa(i), v}
				switch usage {
				case "LABEL":
					row[0] = int64(i)
				case "HISTOGRAM":
					row = append(row, "{1,5}", 1.5, int64(7))
				}
				s.rows = append(s.rows, row)
			}
			samples = append(samples, s)
		}
	}
	return samples
}

// predicateSamples answer the predicate query of one file with every value that
// driver.Bool is tried on, and with result sets of other shapes.
func predicateSamples() ([]sample, error) {
	const file = "q:\n  query: q\n  predicate_query: p\n  metrics:\n  - v: {usage: GAUGE}\n"
	one := func(name string, predicate resultSet) sample {
		return sample{"predicate/" + name, file, []string{"v"}, [][]any{{int64(1)}}, &predicate, 0}
	}
	column := []string{"predicate"}
	two := []string{"predicate", "other"}
	samples := []sample{
		one("shape/no_row", resultSet{column, nil}),
		one("shape/no_column", resultSet{nil, [][]any{{}}}),
		one("shape/no_column_no_row", resultSet{nil, nil}),
		one("shape/two_columns", resultSet{two, [][]any{{true, true}}}),
		one("shape/two_columns_no_row", resultSet{two, nil}),
		one("shape/two_columns_null", resultSet{two, [][]any{{nil, nil}}}),
		one("shape/two_rows", resultSet{column, [][]any{{true}, {false}}}),
		one("shape/two_rows_false_first", resultSet{column, [][]any{{false}, {true}}}),
		one("shape/two_rows_null_first", resultSet{column, [][]any{{nil}, {true}}}),
		one("shape/two_rows_bad_second", resultSet{column, [][]any{{true}, {"bad"}}}),
		{
			name: "predicate/empty_query", yaml: strings.Replace(file, "predicate_query: p", "predicate_query: \"\"", 1),
			columns: []string{"v"}, rows: [][]any{{int64(1)}},
		},
		{
			"predicate/blank_query", strings.Replace(file, "predicate_query: p", "predicate_query: \" \"", 1),
			[]string{"v"}, [][]any{{int64(1)}}, &resultSet{column, [][]any{{false}}}, 0,
		},
		{
			"predicate/columns_mismatch", file, []string{"v", "w"}, [][]any{{int64(1), int64(2)}},
			&resultSet{column, [][]any{{false}}}, 0,
		},
	}
	for _, v := range append([]any{nil}, boolValues...) {
		name, err := marshal(tagged(v))
		if err != nil {
			return nil, fmt.Errorf("the name of a sample: %w", err)
		}
		samples = append(samples, one("value/"+string(name), resultSet{column, [][]any{{v}}}))
	}
	return samples, nil
}

const histogramYAML = "q:\n  query: q\n  metrics:\n  - n: {usage: LABEL}\n  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n"

var histogramColumns = []string{"n", "h", "h_bucket", "h_sum", "h_count", "g"}

// histogramSamples crosses the four columns of a histogram with every Go type
// and with the forms of an array. The gauge g is beside the histogram.
func histogramSamples() []sample {
	bounds := []any{
		"{}", "{ }", "{1}", "{1,2}", "{ 1 , 2 }", "{\"1\",\"2\"}", "{1,2,3}", "{1,NULL}", "{NULL}", "{null,1}", "{\"NULL\"}",
		"{{1}}", "{{1},{2}}", "{{1,2}}", "{{}}", "{1,{2}}", "{1,2", "1,2}", "1,2", "1", "", " ", "{", "}", "{1,}", "{,1}", "{,}",
		"{1,,2}", "{1 2}", "{a}", "{1,a}", "{1.5x}", "{NaN}", "{1,NaN}", "{NaN,NaN}", "{nan,1}", "{Infinity}", "{1,+Inf}",
		"{1,Infinity}", "{1,Inf}", "{-Infinity,1}", "{-Inf,Inf}", "{Infinity,Infinity}", "{2,1}", "{3,1,2}", "{1,1}",
		"{1,2,1}", "{1,1.0}", "{0,-0}", "{-0,0}", "{-1,1}", "{1e400}", "{1e3,1E4}", "{0x1p1,4}", "{1_0}", "{1e308,1e-308}",
		"[0:1]={1,2}", "[1:2]={1,2}", " {1,2}", "{1,2} ", "{1,2}x", "{\"1,2\"}", "{\"1}", "{\"a\\\"b\"}", "{'1'}", "{1\\}",
		"{1;2}", "(1,2)", "[1,2]", "{\"\"}", "{\"\",1}", "{1,\"2\"}", "{é}", "{1,2}\x00", "{\xff}", "{{1},{2,3}}", "{{{1}}}",
	}
	counts := []any{
		"{}", "{1}", "{1,5}", "{1,5,9}", "{5,1}", "{5,5}", "{0,0}", "{-1,5}", "{-1,-5}", "{1,-5}", "{1,NULL}", "{NULL,NULL}",
		"{1.5,5}", "{1.0,5}", "{1e3,5}", "{0x1,5}", "{+1,5}", "{1_0,50}", "{9223372036854775807,9223372036854775807}",
		"{9223372036854775807,9223372036854775808}", "{-9223372036854775808,5}", "{-9223372036854775809,5}", "{{1,5}}",
		"{{1},{5}}", "{1,5", "", "{a,5}", "{\"1\",\"5\"}", "{ 1, 5 }", "{NaN,5}", "[0:1]={1,5}", "{1,}", "{8,9}", "{7,7}", "{1,8}",
		"{,}", "{1,5}x", "{01,05}", "{ }",
	}
	base := func() []any { return []any{"", "{1,2}", "{1,5}", 1.5, int64(7), int64(9)} }
	build := func(name string, column int, values []any) sample {
		s := sample{name: "histogram/" + name, yaml: histogramYAML, columns: histogramColumns}
		for i, v := range values {
			row := base()
			row[0], row[column] = strconv.Itoa(i), v
			s.rows = append(s.rows, row)
		}
		return s
	}
	samples := []sample{
		build("bounds", 1, bounds),
		build("buckets", 2, counts),
		// Around the largest count: the last float64 below 2^64, and 2^64.
		build("count_float64_limits", 4, []any{1e19, 18446744073709549568.0, 18446744073709551616.0, -0.5}),
	}
	for i, column := range []string{"bounds", "buckets", "sum", "count"} {
		for _, t := range typedValues {
			samples = append(samples, build(column+"_"+t.name, i+1, t.values))
		}
	}

	list := func(n int, format string) string {
		values := make([]string, n)
		for i := range values {
			values[i] = fmt.Sprintf(format, i+1)
		}
		return "{" + strings.Join(values, ",") + "}"
	}
	for _, n := range []int{511, 512, 513} {
		s := build(fmt.Sprintf("length_%d", n), 0, []any{"0"})
		s.rows[0][1], s.rows[0][2], s.rows[0][4] = list(n, "%d"), list(n, "%d"), int64(n)
		samples = append(samples, s)
	}
	s := build("length_513_repeated", 0, []any{"0"})
	s.rows[0][1], s.rows[0][2] = "{"+strings.Repeat("1,", 512)+"1}", list(513, "%d")
	samples = append(samples, s)

	// Pairs of values that matter together.
	pairs := build("pairs", 0, nil)
	for i, p := range [][4]any{
		{"{1,2}", "{1,5}", 1.5, int64(3)}, // The total below the last count.
		{"{1,2}", "{1,5}", 1.5, int64(5)},
		{"{1,2}", "{5,1}", 1.5, int64(7)},
		{"{2,1}", "{5,1}", 1.5, int64(7)},
		{"{1,1}", "{1,5}", 1.5, int64(7)},
		{"{1,2,1}", "{1,5,3}", 1.5, int64(7)},
		{"{1,+Inf}", "{1,5}", 1.5, int64(5)},
		{"{1,Infinity}", "{1,5}", 1.5, int64(7)},
		{"{1,Infinity}", "{1,5}", 1.5, int64(3)},
		{"{Infinity,1}", "{5,1}", 1.5, int64(5)},
		{"{Infinity}", "{5}", 1.5, int64(5)},
		{"{-Infinity,1}", "{1,5}", 1.5, int64(7)},
		{"{0,-0}", "{1,5}", 1.5, int64(7)},
		{"{-0,0}", "{1,5}", 1.5, int64(7)},
		{"{NaN,1}", "{1,5}", 1.5, int64(7)},
		{"{1,NaN}", "{1,5}", 1.5, int64(7)},
		{"{NaN,NaN}", "{1,5}", 1.5, int64(7)},
		{"{}", "{}", 1.5, int64(3)},
		{"{}", "{}", nil, nil},
		{"{}", "{1,2}", 0.0, int64(0)},
		{"{1,2}", "{}", 1.5, int64(7)},
		{"{1,2}", "{}", 1.5, int64(0)},
		{"{1,2,3}", "{1,5}", 1.5, int64(7)},
		{"{1}", "{1,5}", 1.5, int64(7)},
		{"{1,2}", "{-1,-5}", 1.5, int64(7)},
		{"{1,2}", "{1,5}", math.NaN(), int64(7)},
		{"{1,2}", "{1,5}", math.Inf(1), int64(7)},
		{"{1,2}", "{1,5}", -1.5, int64(7)},
		{"{1,2}", "{1,5}", 1.5, int64(-1)},
		{"{1,2}", "{1,5}", 1.5, int64(math.MinInt64)},
		{nil, "{1,5}", 1.5, int64(7)},
		{"{1,2}", nil, 1.5, int64(7)},
		{nil, nil, nil, nil},
		{"{1,2}", "{1,5}", nil, int64(7)},
		{"{1,2}", "{1,5}", 1.5, nil},
		{[]byte("{1,2}"), []byte("{1,5}"), []byte("1.5"), []byte("7")},
		{"{1,2}", "{1,5}", "1.5", "7"},
		{"{1,2}", "{1,5}", "x", int64(7)},
		{"{1,2}", "{1,5}", 1.5, "x"},
		{"{1,2}", "{1,5}", "x", "x"},
		{"{1,2}", "{9223372036854775807,9223372036854775807}", 1.5, "18446744073709551615"},
		{"{1,2}", "{9223372036854775807,9223372036854775807}", 1.5, int64(math.MaxInt64)},
	} {
		pairs.rows = append(pairs.rows, append(append([]any{strconv.Itoa(i)}, p[:]...), int64(i)))
	}
	return append(samples, pairs)
}

// handWritten are the cases where the shape of the file or of the result
// matters.
func handWritten() []sample {
	const header = "q:\n  query: q\n  metrics:\n"
	one := func(name, metrics string, columns string, rows ...[]any) sample {
		return sample{name, header + metrics, strings.Fields(columns), rows, nil, 0}
	}
	hist := []any{"{1,2}", "{1,5}", 1.5, int64(7)}
	return []sample{
		// Labels.
		one("label/order_as_mapping", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"a b v", []any{"A-val", "B-val", int64(1)}),
		one("label/order_differs", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"b a v", []any{"B-val", "A-val", int64(1)}),
		one("label/order_differs_three", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - c: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"c v a b", []any{"C-val", int64(1), "A-val", "B-val"}),
		one("label/after_value", "  - v: {usage: GAUGE}\n  - a: {usage: LABEL}\n", "a v", []any{"x", int64(1)}),
		one("label/not_sorted_in_mapping", "  - z: {usage: LABEL}\n  - a: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"z a v", []any{"Z-val", "A-val", int64(1)}),
		one("label/missing_column", "  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "k v", []any{"z", int64(1)}),
		one("label/missing_one_of_two", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"a k v", []any{"x", "y", int64(1)}),
		one("label/missing_column_histogram", "  - l: {usage: LABEL}\n  - h: {usage: HISTOGRAM}\n",
			"k h h_bucket h_sum h_count", append([]any{"z"}, hist...)),
		one("label/repeated_column", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"a a v", []any{"x", "y", int64(1)}),
		one("label/repeated_column_extra", "  - a: {usage: LABEL}\n  - x: {usage: DISCARD}\n  - v: {usage: GAUGE}\n",
			"a a v", []any{"x", "y", int64(1)}),
		one("label/repeated_in_mapping", "  - l: {usage: LABEL}\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"l v", []any{"z", int64(1)}),
		one("label/repeated_in_mapping_last_gauge", "  - l: {usage: LABEL}\n  - l: {usage: GAUGE}\n", "l", []any{int64(1)}),
		one("label/repeated_in_mapping_last_label", "  - l: {usage: GAUGE}\n  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"l v", []any{"x", int64(1)}),
		one("label/only_labels", "  - l: {usage: LABEL}\n", "l", []any{"x"}),
		one("label/none", "  - v: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("label/name_is_ignored", "  - l: {usage: LABEL, name: other}\n  - v: {usage: GAUGE}\n", "l v", []any{"x", int64(1)}),
		one("label/same_name_by_rename", "  - a: {usage: LABEL, name: x}\n  - b: {usage: LABEL, name: x}\n  - v: {usage: GAUGE}\n",
			"a b v", []any{"x", "y", int64(1)}),
		one("label/description", "  - l: {usage: LABEL, description: d}\n  - v: {usage: GAUGE, description: \"é \\\"x\\\"\\n\"}\n",
			"l v", []any{"x", int64(1)}),
		one("label/empty_values", "  - a: {usage: LABEL}\n  - b: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"a b v", []any{nil, "", int64(1)}, []any{"", "x", int64(2)}),
		one("label/invalid_utf8_one_row", "  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n",
			"l v", []any{"ok", int64(1)}, []any{"\xff", int64(2)}, []any{"ok2", int64(3)}),
		one("label/invalid_name_dash", "  - \"l-1\": {usage: LABEL}\n  - v: {usage: GAUGE}\n", "l-1 v", []any{"z", int64(1)}),
		{"label/invalid_name_space", header + "  - \"l 1\": {usage: LABEL}\n  - v: {usage: GAUGE}\n", []string{"l 1", "v"},
			[][]any{{"z", int64(1)}}, nil, 0},
		{"label/invalid_name_empty", header + "  - \"\": {usage: LABEL}\n  - v: {usage: GAUGE}\n", []string{"", "v"},
			[][]any{{"z", int64(1)}}, nil, 0},
		one("label/invalid_name_digit", "  - 1l: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "1l v", []any{"z", int64(1)}),
		one("label/invalid_name_reserved", "  - __x: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "__x v", []any{"z", int64(1)}),
		one("label/name_underscore", "  - _x: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "_x v", []any{"z", int64(1)}),
		one("label/name_colon", "  - \"x:y\": {usage: LABEL}\n  - v: {usage: GAUGE}\n", "x:y v", []any{"z", int64(1)}),
		one("label/name_unicode", "  - é: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "é v", []any{"z", int64(1)}),
		one("label/name_le", "  - le: {usage: LABEL}\n  - h: {usage: HISTOGRAM}\n", "le h h_bucket h_sum h_count",
			append([]any{"z"}, hist...)),
		one("label/name_invalid_utf8", "  - !!binary \"/w==\": {usage: LABEL}\n  - v: {usage: GAUGE}\n", "\xff v", []any{"z", int64(1)}),
		one("label/invalid_name_histogram", "  - \"l-1\": {usage: LABEL}\n  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n",
			"l-1 h h_bucket h_sum h_count g", append(append([]any{"z"}, hist...), int64(1))),

		// Names.
		one("name/plain", "  - v: {usage: COUNTER, description: d}\n", "v", []any{int64(1)}),
		one("name/column", "  - v: {usage: GAUGE, name: w}\n", "v", []any{int64(1)}),
		one("name/duration", "  - v: {usage: DURATION, name: w}\n", "v", []any{"1s"}),
		one("name/histogram", "  - h: {usage: HISTOGRAM, name: w}\n", "h h_bucket h_sum h_count", hist),
		{"name/query", "q:\n  query: q\n  name: r\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"}, [][]any{{int64(1)}}, nil, 0},
		{"name/query_and_column", "q:\n  query: q\n  name: r\n  metrics:\n  - v: {usage: GAUGE, name: w}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"name/query_number", "1:\n  query: q\n  metrics:\n  - 2: {usage: GAUGE, name: 1.50}\n", []string{"2"}, [][]any{{int64(1)}}, nil, 0},
		{"name/query_empty", "\"\":\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"}, [][]any{{int64(1)}}, nil, 0},
		{"name/reserved", "argus_self_x:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"}, [][]any{{int64(1)}}, nil, 0},
		{"name/column_with_space", header + "  - \"v x\": {usage: GAUGE}\n  - l: {usage: LABEL}\n", []string{"v x", "l"},
			[][]any{{int64(1), "z"}}, nil, 0},
		{"name/column_with_space_and_bad_label", header + "  - \"v x\": {usage: GAUGE}\n  - \"l-1\": {usage: LABEL}\n",
			[]string{"v x", "l-1"}, [][]any{{int64(1), "z"}}, nil, 0},
		{"name/query_with_dash", "a-b:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"}, [][]any{{int64(1)}}, nil, 0},
		{"name/query_unicode", "é:\n  query: q\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"}, [][]any{{int64(1)}}, nil, 0},
		{"name/invalid_utf8", "q:\n  query: q\n  name: !!binary \"/w==\"\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		one("name/description_invalid_utf8", "  - v: {usage: GAUGE, description: !!binary \"/w==\"}\n", "v", []any{int64(1)}),
		one("name/same_metric_by_rename", "  - v: {usage: GAUGE, name: x}\n  - w: {usage: GAUGE, name: x}\n",
			"v w", []any{int64(1), int64(2)}),
		one("name/same_metric_two_types", "  - v: {usage: GAUGE, name: x}\n  - w: {usage: COUNTER, name: x}\n",
			"v w", []any{int64(1), int64(2)}),
		one("name/pg_version", "  - v: {usage: GAUGE, pg_version: '<10'}\n", "v", []any{int64(1)}),
		one("name/pg_version_invalid", "  - v: {usage: GAUGE, pg_version: foo}\n", "v", []any{int64(1)}),

		// Usages.
		one("usage/unknown", "  - x: {usage: gauge}\n  - v: {usage: GAUGE}\n", "x v", []any{int64(1), int64(1)}),
		one("usage/unknown_not_returned", "  - x: {usage: gauge}\n  - v: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("usage/unknown_in_place", "  - x: {usage: gauge}\n  - v: {usage: GAUGE}\n", "x", []any{int64(1)}),
		one("usage/missing", "  - x: {description: d}\n  - v: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("usage/null_column", "  - x:\n  - v: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("usage/only_unknown", "  - x: {usage: FOO}\n", "x", []any{int64(1)}),
		one("usage/lower_case", "  - v: {usage: counter}\n", "v", []any{int64(1)}),
		one("usage/all", "  - l: {usage: LABEL}\n  - c: {usage: COUNTER}\n  - g: {usage: GAUGE}\n"+
			"  - m: {usage: MAPPEDMETRIC, metric_mapping: {x: 1.5}}\n  - d: {usage: DURATION}\n  - z: {usage: DISCARD}\n"+
			"  - h: {usage: HISTOGRAM}\n", "l c g m d z h h_bucket h_sum h_count",
			append([]any{"a", int64(1), 2.5, "x", "1h2m3.5s", "z"}, hist...),
			append([]any{"b", nil, nil, nil, nil, nil}, hist...)),
		one("usage/mapped_unmapped_text", "  - l: {usage: LABEL}\n  - m: {usage: MAPPEDMETRIC, metric_mapping: {x: 1}}\n  - g: {usage: GAUGE}\n",
			"l m g", []any{"a", "x", int64(1)}, []any{"b", "y", int64(2)}),
		one("usage/mapped_no_mapping", "  - m: {usage: MAPPEDMETRIC}\n", "m", []any{"x"}),
		one("usage/mapped_metrics_mapping", "  - m: {usage: MAPPEDMETRIC, metrics_mapping: {x: 1}}\n", "m", []any{"x"}),
		one("usage/mapped_both", "  - m: {usage: MAPPEDMETRIC, metrics_mapping: {x: 1, z: 3}, metric_mapping: {x: 2}}\n  - n: {usage: LABEL}\n",
			"m n", []any{"x", "1"}, []any{"z", "2"}),
		one("usage/mapped_keys", "  - m: {usage: MAPPEDMETRIC, metric_mapping: {yes: 1, 2: 2, ~: 3, 1.50: 4, true: 6}}\n  - n: {usage: LABEL}\n",
			"m n", []any{"yes", "1"}, []any{"2", "2"}, []any{"", "3"}, []any{"~", "4"}, []any{"1.50", "5"}, []any{"1.5", "6"},
			[]any{"true", "7"}, []any{"null", "8"}, []any{"Yes", "9"}),
		one("usage/duration_minus_one", "  - d: {usage: DURATION}\n  - n: {usage: LABEL}\n", "d n", []any{"-1", "1"}, []any{"-1ms", "2"}),
		one("usage/bad_value_beside_good", "  - n: {usage: LABEL}\n  - v: {usage: GAUGE}\n  - w: {usage: GAUGE}\n",
			"n v w", []any{"1", "x", int64(1)}, []any{"2", int64(2), int64(2)}),

		// Columns.
		one("columns/too_many", "  - v: {usage: GAUGE}\n", "v w", []any{int64(1), int64(2)}),
		one("columns/too_few", "  - v: {usage: GAUGE}\n  - w: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("columns/too_many_no_rows", "  - v: {usage: GAUGE}\n", "v w"),
		one("columns/none", "  - v: {usage: GAUGE}\n", ""),
		one("columns/other_name", "  - v: {usage: GAUGE}\n", "w", []any{int64(1)}),
		one("columns/other_order", "  - v: {usage: GAUGE}\n  - w: {usage: COUNTER}\n", "w v", []any{int64(1), int64(2)}),
		one("columns/case", "  - V: {usage: GAUGE}\n", "v", []any{int64(1)}),
		one("columns/repeated_in_result", "  - v: {usage: GAUGE}\n  - w: {usage: GAUGE}\n", "v v", []any{int64(1), int64(2)}),
		one("columns/repeated_in_mapping", "  - v: {usage: GAUGE}\n  - v: {usage: COUNTER, name: w}\n", "v", []any{int64(1)}),
		one("columns/repeated_in_mapping_two", "  - v: {usage: GAUGE}\n  - v: {usage: COUNTER, name: w}\n", "v v", []any{int64(1), int64(2)}),
		one("columns/repeated_unknown_last", "  - v: {usage: GAUGE}\n  - v: {usage: FOO}\n", "v", []any{int64(1)}),
		one("columns/multi_entry", "  - v: {usage: GAUGE}\n    w: {usage: COUNTER}\n    l: {usage: LABEL}\n", "v w l",
			[]any{int64(1), int64(2), "x"}),
		one("columns/no_rows", "  - v: {usage: GAUGE}\n", "v"),
		one("columns/no_mapping", "    []\n", "v", []any{int64(1)}),
		one("columns/no_mapping_no_columns", "    []\n", ""),
		one("columns/all_discarded", "  - v: {usage: DISCARD}\n", "v", []any{int64(1)}),
		one("columns/duplicate_series", "  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "l v",
			[]any{"x", int64(1)}, []any{"x", int64(2)}, []any{"y", int64(3)}),
		one("columns/duplicate_series_null_and_empty", "  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "l v",
			[]any{nil, int64(1)}, []any{"", int64(2)}),
		one("columns/duplicate_series_first_dropped", "  - l: {usage: LABEL}\n  - v: {usage: GAUGE}\n", "l v",
			[]any{"x", "bad"}, []any{"x", int64(2)}),

		// The columns of a histogram.
		one("histogram_columns/gauge_beside_bad", "  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n",
			"h h_bucket h_sum h_count g", []any{"{a}", "{1,5}", 1.5, int64(7), int64(9)}),
		one("histogram_columns/empty_beside_gauge", "  - h: {usage: HISTOGRAM}\n  - g: {usage: GAUGE}\n",
			"h h_bucket h_sum h_count g", []any{"{}", "{}", 1.5, int64(3), int64(7)}),
		one("histogram_columns/no_bucket_column", "  - h: {usage: HISTOGRAM}\n", "h h_sum h_count x", []any{"{1,2}", 1.5, int64(7), "x"}),
		one("histogram_columns/no_sum_column", "  - h: {usage: HISTOGRAM}\n", "h h_bucket h_count x", []any{"{1,2}", "{1,5}", int64(7), "x"}),
		one("histogram_columns/no_count_column", "  - h: {usage: HISTOGRAM}\n", "h h_bucket h_sum x", []any{"{1,2}", "{1,5}", 1.5, "x"}),
		one("histogram_columns/no_bounds_column", "  - h: {usage: HISTOGRAM}\n", "x h_bucket h_sum h_count", []any{"x", "{1,5}", 1.5, int64(7)}),
		one("histogram_columns/only_bounds", "  - h: {usage: HISTOGRAM}\n", "h", []any{"{1,2}"}),
		one("histogram_columns/other_order", "  - h: {usage: HISTOGRAM}\n", "h_count h_sum h_bucket h", []any{int64(7), 1.5, "{1,5}", "{1,2}"}),
		one("histogram_columns/repeated_bounds", "  - h: {usage: HISTOGRAM}\n  - x: {usage: DISCARD}\n",
			"h h_bucket h_sum h_count h", []any{"{1,2}", "{1,5}", 1.5, int64(7), "{3,4}"}),
		one("histogram_columns/two", "  - a: {usage: HISTOGRAM}\n  - b: {usage: HISTOGRAM, name: c, description: d}\n",
			"a a_bucket a_sum a_count b b_bucket b_sum b_count", append(append([]any{}, hist...), "{3}", "{4}", 2.5, int64(5))),
		one("histogram_columns/sum_declared_after", "  - h: {usage: HISTOGRAM}\n  - h_sum: {usage: GAUGE}\n",
			"h h_bucket h_sum h_count", hist),
		one("histogram_columns/sum_declared_before", "  - h_sum: {usage: GAUGE}\n  - h: {usage: HISTOGRAM}\n",
			"h h_bucket h_sum h_count", hist),
		one("histogram_columns/sum_declared_five", "  - h: {usage: HISTOGRAM}\n  - h_sum: {usage: GAUGE}\n",
			"h h_bucket h_sum h_count x", append(append([]any{}, hist...), "x")),
		one("histogram_columns/bucket_label", "  - h: {usage: HISTOGRAM}\n  - h_bucket: {usage: LABEL}\n  - g: {usage: GAUGE}\n",
			"h h_bucket h_sum h_count g", append(append([]any{}, hist...), int64(1))),
		one("histogram_columns/nested_suffix", "  - h: {usage: HISTOGRAM}\n  - h_sum: {usage: HISTOGRAM}\n",
			"h h_bucket h_sum h_count h_sum_bucket h_sum_sum h_sum_count",
			[]any{"{1,2}", "{1,5}", "{3}", int64(7), "{4}", 2.5, int64(5)}),
		one("histogram_columns/duplicate_series", "  - h: {usage: HISTOGRAM}\n", "h h_bucket h_sum h_count",
			hist, []any{"{1,2}", "{2,6}", 2.5, int64(8)}),

		// Files that CNPG refuses.
		{"refused/cache_seconds_text", "q:\n  query: q\n  cache_seconds: 30s\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"refused/cache_seconds_negative", "q:\n  query: q\n  cache_seconds: -1\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"refused/cache_seconds_fraction", "q:\n  query: q\n  cache_seconds: 1.5\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"refused/cache_seconds_quoted", "q:\n  query: q\n  cache_seconds: \"30\"\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"refused/cache_seconds_list", "q:\n  query: q\n  cache_seconds: [30]\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"refused/primary_quoted", "q:\n  query: q\n  primary: \"true\"\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"accepted/cache_seconds", "q:\n  query: q\n  cache_seconds: 30\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
		{"accepted/cache_seconds_whole_float", "q:\n  query: q\n  cache_seconds: 30.0\n  metrics:\n  - v: {usage: GAUGE}\n", []string{"v"},
			[][]any{{int64(1)}}, nil, 0},
	}
}
