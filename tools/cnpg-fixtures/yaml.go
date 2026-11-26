package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"

	"go.yaml.in/yaml/v4"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/metrics"
)

// document is one YAML input.
type document struct {
	name  string
	input []byte
	// queries states that the document is a query file, and that each of its
	// queries has to become a sample.
	queries bool
}

type yamlRecord struct {
	Name         text    `json:"name"`
	Input        string  `json:"input"`
	Tree         []event `json:"tree"`
	TreeError    *text   `json:"tree_error"`
	Queries      []query `json:"queries"`
	DecodeErrors []text  `json:"decode_errors"`
}

func (r yamlRecord) key() string { return string(r.Name) }

// event is one step of a walk of the tree. The tree is not written as nested
// JSON, because readers limit the nesting.
type event struct {
	Event string `json:"event"`
	Line  int    `json:"line,omitempty"`
	// The tag Go resolves, and whether the document states it.
	Tag      text  `json:"tag,omitempty"`
	Explicit bool  `json:"explicit_tag,omitempty"`
	Anchor   text  `json:"anchor,omitempty"`
	Value    *text `json:"value,omitempty"`
	Plain    bool  `json:"plain,omitempty"`
}

type query struct {
	Key             text       `json:"key"`
	Query           text       `json:"query"`
	PredicateQuery  text       `json:"predicate_query"`
	Metrics         [][]column `json:"metrics"`
	Master          bool       `json:"master"`
	Primary         bool       `json:"primary"`
	CacheSeconds    uint64     `json:"cache_seconds"`
	RunOnServer     text       `json:"runonserver"`
	TargetDatabases []text     `json:"target_databases"`
	Name            text       `json:"name"`
}

// column is one entry of an element of "metrics". The elements keep their
// order, the entries of one element are sorted by name.
type column struct {
	Column      text    `json:"column"`
	Usage       text    `json:"usage"`
	Description text    `json:"description"`
	Mapping     [][]any `json:"metric_mapping"`
	PgVersion   text    `json:"pg_version"`
	Name        text    `json:"name"`
}

func yamlRecords(documents []document) []record {
	records := make([]record, len(documents))
	for i, d := range documents {
		records[i] = newYAMLRecord(d)
	}
	return records
}

func newYAMLRecord(d document) yamlRecord {
	r := yamlRecord{Name: text(d.name), Input: base64Of(d.input)}
	var node yaml.Node
	if err := yaml.Unmarshal(d.input, &node); err != nil {
		t := text(err.Error())
		r.TreeError = &t
	} else {
		r.Tree = appendEvents([]event{}, &node)
	}
	if queries, err := metrics.ParseQueries(d.input); err != nil {
		r.DecodeErrors = errorTexts(err)
	} else {
		r.Queries = dumpQueries(queries)
	}
	return r
}

// errorTexts lists the errors of a file one by one, when Go reports several.
func errorTexts(err error) []text {
	var list *yaml.LoadErrors
	if !errors.As(err, &list) {
		return []text{text(err.Error())}
	}
	var out []text
	for _, e := range list.Errors {
		out = append(out, text(e.Error()))
	}
	return out
}

func appendEvents(events []event, n *yaml.Node) []event {
	explicit := n.Style&yaml.TaggedStyle != 0
	switch n.Kind {
	case 0: // Nothing was read.
		return events
	case yaml.DocumentNode:
		for _, c := range n.Content {
			events = appendEvents(events, c)
		}
		return events
	case yaml.MappingNode, yaml.SequenceNode:
		start, end := "+map", "-map"
		if n.Kind == yaml.SequenceNode {
			start, end = "+seq", "-seq"
		}
		events = append(events, event{
			Event: start, Line: n.Line, Tag: text(n.Tag), Explicit: explicit, Anchor: text(n.Anchor),
		})
		for _, c := range n.Content {
			events = appendEvents(events, c)
		}
		return append(events, event{Event: end})
	case yaml.AliasNode:
		value := text(n.Value)
		return append(events, event{Event: "alias", Line: n.Line, Value: &value})
	case yaml.ScalarNode:
		const quoted = yaml.DoubleQuotedStyle | yaml.SingleQuotedStyle | yaml.LiteralStyle | yaml.FoldedStyle
		value := text(n.Value)
		return append(events, event{
			Event: "scalar", Line: n.Line, Tag: text(n.Tag), Explicit: explicit, Anchor: text(n.Anchor),
			Value: &value, Plain: n.Style&quoted == 0,
		})
	default:
		panic(fmt.Sprintf("unknown node kind %d", n.Kind))
	}
}

func dumpQueries(queries metrics.UserQueries) []query {
	out := []query{}
	for _, key := range sortedKeys(queries) {
		q := queries[key]
		d := query{
			Key:             text(key),
			Query:           text(q.Query),
			PredicateQuery:  text(q.PredicateQuery),
			Metrics:         [][]column{},
			Master:          q.Master,
			Primary:         q.Primary,
			CacheSeconds:    q.CacheSeconds,
			RunOnServer:     text(q.RunOnServer),
			TargetDatabases: texts(q.TargetDatabases),
			Name:            text(q.Name),
		}
		for _, m := range q.Metrics {
			columns := []column{}
			for _, name := range sortedKeys(m) {
				c := m[name]
				mapping := [][]any{}
				for _, value := range sortedKeys(c.Mapping) {
					mapping = append(mapping, []any{text(value), bits(c.Mapping[value])})
				}
				columns = append(columns, column{
					Column:      text(name),
					Usage:       text(c.Usage),
					Description: text(c.Description),
					Mapping:     mapping,
					PgVersion:   text(c.SupportedVersions),
					Name:        text(c.Name),
				})
			}
			d.Metrics = append(d.Metrics, columns)
		}
		out = append(out, d)
	}
	return out
}

func sortedKeys[M ~map[string]V, V any](m M) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// collectDocuments returns the inputs of yaml.json.
func collectDocuments(cnpg, suite string) ([]document, error) {
	var documents []document
	for _, source := range []struct {
		name    string
		collect func() ([]document, error)
	}{
		{"the YAML suite", func() ([]document, error) { return suiteDocuments(suite) }},
		{"the default queries", func() ([]document, error) { return defaultQueries(cnpg) }},
		{"the Monitoring page", func() ([]document, error) { return pageExamples(cnpg) }},
	} {
		d, err := source.collect()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", source.name, err)
		}
		documents = append(documents, d...)
	}
	documents = append(documents, edgeCases()...)
	return append(documents, scalarCases()...), nil
}

func suiteDocuments(suite string) ([]document, error) {
	var documents []document
	for _, pattern := range []string{"????/in.yaml", "????/[0-9]*/in.yaml"} {
		paths, err := filepath.Glob(filepath.Join(suite, pattern))
		if err != nil {
			return nil, fmt.Errorf("the pattern %s: %w", pattern, err)
		}
		for _, path := range paths {
			id, err := filepath.Rel(suite, filepath.Dir(path))
			if err != nil {
				return nil, fmt.Errorf("the name of %s: %w", path, err)
			}
			if !regexp.MustCompile(`^[0-9A-Z]{4}(/[0-9]+)?$`).MatchString(id) {
				continue // The directories "name" and "tags" hold links.
			}
			input, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read suite/%s: %w", id, err)
			}
			documents = append(documents, document{name: "suite/" + id, input: input})
		}
	}
	if len(documents) < 400 {
		return nil, fmt.Errorf("the YAML suite has %d documents, expected at least 400", len(documents))
	}
	return documents, nil
}

// defaultQueries returns the queries of the ConfigMap that CNPG installs.
func defaultQueries(cnpg string) ([]document, error) {
	return defaultQueriesFile(filepath.Join(cnpg, defaultMonitoringPath))
}

// defaultMonitoringPath is the ConfigMap of the default queries in a CNPG clone.
const defaultMonitoringPath = "config/manager/default-monitoring.yaml"

func defaultQueriesFile(path string) ([]document, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the ConfigMap: %w", err)
	}
	data := configMapData(content)
	if data["queries"] == "" {
		return nil, errors.New("no default queries found")
	}
	return []document{{"default/queries", []byte(data["queries"]), true}}, nil
}

func configMapData(content []byte) map[string]string {
	var object struct {
		Kind string            `yaml:"kind"`
		Data map[string]string `yaml:"data"`
	}
	if err := yaml.Unmarshal(content, &object); err != nil || object.Kind != "ConfigMap" {
		return nil
	}
	return object.Data
}

var (
	yamlBlock = regexp.MustCompile("(?ms)^```yaml\n(.*?)^```$")
	// Some examples of the page write "some_query: |", which makes the query a
	// text. They are also used without the indicator.
	literalQuery = regexp.MustCompile(`\A(\w+): \|\n`)
)

// pageExamples returns every YAML block of the Monitoring page, the data of
// those that are ConfigMaps, and the examples of literalQuery corrected.
func pageExamples(cnpg string) ([]document, error) {
	page, err := os.ReadFile(filepath.Join(cnpg, "docs/src/monitoring.md"))
	if err != nil {
		return nil, fmt.Errorf("read the page: %w", err)
	}
	var documents []document
	corrected, embedded := 0, 0
	for i, block := range yamlBlock.FindAllSubmatch(page, -1) {
		name, input := fmt.Sprintf("page/%02d", i), block[1]
		documents = append(documents, document{name: name, input: input})
		data := configMapData(input)
		for _, key := range sortedKeys(data) {
			embedded++
			documents = append(documents, document{name + "/" + key, []byte(data[key]), true})
		}
		if literalQuery.Match(input) {
			corrected++
			documents = append(documents, document{
				name + "/corrected", literalQuery.ReplaceAll(input, []byte("${1}:\n")), true,
			})
		}
	}
	if len(documents) == 0 || corrected == 0 || embedded == 0 {
		return nil, errors.New("the Monitoring page has no examples of the expected form")
	}
	return documents, nil
}

// scalars are written in every place of a file that takes a scalar.
var scalars = []string{
	// Null.
	"", "~", "null", "Null", "NULL", "nUll", `"~"`, `"null"`, `''`, `""`,
	// Booleans.
	"true", "True", "TRUE", "tRue", "false", "False", "FALSE", "yes", "Yes", "YES", "yEs", "no", "No", "NO",
	"on", "On", "ON", "off", "Off", "OFF", "y", "Y", "n", "N", "t", "f",
	`"true"`, `'true'`, `"True"`, `"false"`, `"yes"`, `'Yes'`, `"YES"`, `"yEs"`, `"no"`, `"NO"`, `"on"`,
	`"ON"`, `"off"`, `"y"`, `'Y'`, `"n"`, `"N"`, `"t"`, `"1"`, `"0"`,
	// Integers.
	"0", "1", "2", "-1", "+1", "-0", "00", "007", "017", "018", "0o17", "0o18", "0O17", "0x1F", "0X1f", "0x",
	"-0x10", "+0x10", "0b101", "0B101", "0b2", "-0b1", "-0o17", "1_000", "0x1_0", "0b1_0", "_1", "1_", "1__0",
	"9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809",
	"18446744073709551615", "18446744073709551616", "123456789012345678901234567890", `"30"`, "30s", "1 2",
	// Floats.
	"1.0", "1.50", "30.0", "-1.5", "+1.5", ".5", "-.5", "5.", ".", "1e3", "1E3", "1e+3", "1e-3", "1.5e3", "1e",
	"e3", "1e400", "-1e400", "1e-400", "1_0.5", "1.5_0", "1e1_0", "0x1p-2", "0x1.8", "1e20", "1e21", "0.1",
	"123456789.0", "1e6", "1000000.0", "00.5", "0e0", "-0.0", `"1.5"`, `'1e3'`, "1,5", "1.2.3",
	".inf", "-.inf", "+.inf", ".Inf", ".INF", ".iNf", "inf", "Inf", "-inf", "+Inf", "Infinity", "infinity",
	".nan", ".NaN", ".NAN", ".nAn", "nan", "NaN", "+.nan", `".inf"`, `".nan"`,
	// Dates, sexagesimal numbers, special values.
	"2001-01-01", "2001-1-1", "2001-13-01", "2001-01-01T00:00:00Z", "2001-01-01t00:00:00.5+02:00",
	"2001-01-01 00:00:00", "2001-12-14 21:59:43.10 -5", `"2001-01-01"`, "12:30:45", "1:30", "190:20:30.15",
	"=", "<<", `"<<"`, "-", "--", "---x", "?x", ":x", "a:b", "a#b", "a #b", "'a''b'", `"a\tb\x41\u00e9"`,
	"é", "日本", `"\0"`, `"\x01"`, `"\xff"`, `"\ud83d\ude00"`, `"\U0001F600"`, `"\q"`, `"\/"`, "@a", "`a", "%a",
	// Tags.
	"!!str", "!!str 12", "!!str true", "!!str ~", `!!str "x"`, "!!str yes", `!!str "yes"`, "!!str 2001-01-01",
	"!!int 1", `!!int "1"`, "!!int 1.0", "!!int x", "!!float 1", `!!float "1.5"`, "!!float 1.5", "!!float x",
	"!!bool true", `!!bool "true"`, "!!bool yes", `!!bool "yes"`, "!!bool x", "!!bool 1", "!!null", "!!null ~",
	`!!null ""`, "!!null x", "!!timestamp 2001-01-01", "!!timestamp x", "!!binary aGk=", `!!binary "/w=="`,
	`!!binary "AA=="`, "!!binary '*'", "!!binary aGk", "!foo bar", "!foo 12", "!foo true", "!foo", "! x", "! 12",
	"! true", "!!foo x", "!<tag:yaml.org,2002:str> 12", "!<tag:yaml.org,2002:int> 12", "!<!foo> x", "!e!x y",
	"!!merge <<", "!!map {}", "!!seq []", "!!str []", "!!int {}", "&x 1", "&x true", "!!str &x 1", "&x !!str 1",
	// Collections where a scalar is expected, and the reverse.
	"[]", "[1]", "[a, b]", "{}", "{a: 1}", "{? a}", "[[]]", "[~]", "[yes, 1.50, \"x\"]",
}

// someScalars are written in the places that decode like one that gets them all.
var someScalars = []string{
	"", "~", "null", `"~"`, `""`, "true", "yes", "off", "y", `"true"`, `"yes"`, "0", "1", "-1", "007", "0o17", "0x1F",
	"1_000", "18446744073709551616", "1.50", "1e3", ".inf", ".nan", "2001-01-01", "12:30:45", "<<", `"<<"`, "=",
	"!!str 12", "!!int 1", `!!bool "true"`, "!!null x", "!!binary aGk=", `!!binary "/w=="`, "!foo bar", "! 12",
	"&x 1", "[]", "[1]", "[~]", "{}", "{a: 1}", "a:b", "é", `"\0"`,
}

// cacheScalars are written in cache_seconds, which pg_argus ignores: an
// unknown tag is the only outcome of CNPG's uint64 that someScalars and the
// other places lack.
var cacheScalars = append(slices.Clone(someScalars), "!!foo x")

// scalarPlaces are the places a scalar is written in, %s is the scalar. A
// key, a list element and an unknown key decode as the key of a query and
// the text of a query, which get all scalars.
var scalarPlaces = []struct {
	name, format string
	scalars      []string
}{
	{"cache_seconds", "a:\n  cache_seconds: %s\n", cacheScalars},
	{"column", "a:\n  metrics:\n  - ? %s\n    : {usage: GAUGE}\n", someScalars},
	{"column_name", "a:\n  metrics:\n  - c:\n      name: %s\n", someScalars},
	{"columns", "a:\n  metrics:\n  - c: %s\n", someScalars},
	{"description", "a:\n  metrics:\n  - c:\n      description: %s\n", someScalars},
	{"mapping", "a:\n  metrics:\n  - c:\n      metric_mapping: %s\n", someScalars},
	{"mapping_key", "a:\n  metrics:\n  - c:\n      metric_mapping:\n        ? %s\n        : 1\n", someScalars},
	{"mapping_value", "a:\n  metrics:\n  - c:\n      metric_mapping:\n        x: %s\n", scalars},
	{"master", "a:\n  master: %s\n", someScalars},
	{"metrics", "a:\n  metrics: %s\n", someScalars},
	{"metrics_element", "a:\n  metrics:\n  - %s\n", someScalars},
	{"name", "a:\n  name: %s\n", someScalars},
	{"pg_version", "a:\n  metrics:\n  - c:\n      pg_version: %s\n", someScalars},
	{"predicate_query", "a:\n  predicate_query: %s\n", someScalars},
	{"primary", "a:\n  primary: %s\n", scalars},
	{"query", "a:\n  query: %s\n", scalars},
	{"query_key", "? %s\n: query: q\n", scalars},
	{"query_value", "a: %s\n", someScalars},
	{"root", "%s\n", someScalars},
	{"runonserver", "a:\n  runonserver: %s\n", someScalars},
	{"target_databases", "a:\n  target_databases: %s\n", someScalars},
	{"target_databases_element", "a:\n  target_databases:\n  - %s\n", someScalars},
	{"unknown", "a:\n  unknown: %s\n", someScalars},
	{"unknown_key", "a:\n  query: q\n  ? %s\n  : 1\n", someScalars},
	{"usage", "a:\n  metrics:\n  - c:\n      usage: %s\n", someScalars},
}

func scalarCases() []document {
	var documents []document
	for _, p := range scalarPlaces {
		for _, s := range p.scalars {
			documents = append(documents, document{
				name: fmt.Sprintf("scalar/%s/%s", p.name, s), input: fmt.Appendf(nil, p.format, s),
			})
		}
	}
	return documents
}

func utf16Bytes(s string, bigEndian bool) []byte {
	var out []byte
	for _, u := range utf16.Encode([]rune(s)) {
		if bigEndian {
			out = append(out, byte(u>>8), byte(u))
		} else {
			out = append(out, byte(u), byte(u>>8))
		}
	}
	return out
}

// aliasLevels returns a file where every level repeats the one below by alias.
func aliasLevels(levels, width int, bottom string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "x:\n  l0: &l0 %s\n", bottom)
	for i := 1; i < levels; i++ {
		item := fmt.Sprintf("*l%d", i-1)
		fmt.Fprintf(&b, "  l%d: &l%d [%s]\n", i, i, strings.Join(slices.Repeat([]string{item}, width), ", "))
	}
	return b.String()
}

// nested returns depth levels of open and close around value.
func nested(depth int, open, value, end string) string {
	return strings.Repeat(open, depth) + value + strings.Repeat(end, depth)
}

func nestedBlock(depth int) string {
	var b strings.Builder
	for i := range depth {
		b.WriteString(strings.Repeat(" ", i) + "a:\n")
	}
	return b.String()
}

func repeatAlias(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "q%04d: *x\n", i)
	}
	return b.String()
}

// aliasedList returns a file with a list of the given length and queries that
// are aliases of the one that holds it.
func aliasedList(length, aliases int) string {
	list := strings.Join(slices.Repeat([]string{"a"}, length), ", ")
	return "x: &x\n  target_databases: [" + list + "]\n" + repeatAlias(aliases)
}

// aliasedUnknown is like aliasedList, in a key that is not decoded.
func aliasedUnknown(length, aliases int) string {
	list := strings.Join(slices.Repeat([]string{"a"}, length), ", ")
	return "x:\n  query: q\n  foo: &x [" + list + "]\n  bar: [" +
		strings.Join(slices.Repeat([]string{"*x"}, aliases), ", ") + "]\n"
}

// laterDocumentCases have a fault in the second document. Go scans that
// document up to its first token, and reads 512 bytes at a time: a byte that is
// not allowed is found only in a block it reads. Other faults are found only
// when they are in the first token or before it.
func laterDocumentCases() map[string]string {
	const second = "a: {query: q}\n---\n"
	cases := map[string]string{
		"control_comments_only":           second + strings.Repeat("# x\n", 2000) + "b: \x01\n",
		"invalid_utf8_comments_only":      second + strings.Repeat("# x\n", 2000) + "b: \xff\n",
		"control_block_50_lines":          second + strings.Repeat("b: 1\n", 50) + "c: x\x01\n",
		"control_block_100_lines":         second + strings.Repeat("b: 1\n", 100) + "c: x\x01\n",
		"invalid_utf8_block_50_lines":     second + strings.Repeat("b: 1\n", 50) + "c: x\xff\n",
		"invalid_utf8_block_100_lines":    second + strings.Repeat("b: 1\n", 100) + "c: x\xff\n",
		"control_sequence_20_lines":       second + "b:\n" + strings.Repeat("  - x\n", 20) + "c: \x01\n",
		"control_sequence_100_lines":      second + "b:\n" + strings.Repeat("  - x\n", 100) + "c: \x01\n",
		"invalid_utf8_sequence_20_lines":  second + "b:\n" + strings.Repeat("  - x\n", 20) + "c: \xff\n",
		"invalid_utf8_sequence_100_lines": second + "b:\n" + strings.Repeat("  - x\n", 100) + "c: \xff\n",
		"control_flow_20_lines":           second + "b: [\n" + strings.Repeat("# x\n", 20) + "\x01\n",
		"control_flow_80k":                second + "b: [\n" + strings.Repeat("# x\n", 20000) + "\x01\n",
		"invalid_utf8_flow_20_lines":      second + "b: [\n" + strings.Repeat("# x\n", 20) + "\xff\n",
		"invalid_utf8_flow_8k":            second + "b: [\n" + strings.Repeat("# x\n", 2000) + "\xff\n",
		"first_token_long_control":        second + strings.Repeat("x", 3000) + "\x01\n",
		"first_token_long_invalid_utf8":   second + strings.Repeat("x", 3000) + "\xff\n",
		"first_token_quoted_control":      second + "\"" + strings.Repeat("x", 3000) + "\x01\"\n",
		"first_token_quoted_unclosed":     second + "\"" + strings.Repeat("x", 3000) + "\n",
		"first_token_literal_control":     second + "|\n " + strings.Repeat("x", 3000) + "\x01\n",
		"first_token_bad":                 second + "@x\n",
		"first_token_bad_same_line":       "a: {query: q}\n--- @x\n",
		"first_token_tab":                 second + "\tb: 1\n",
		"second_token_bad":                second + "b: @x\n",
		"second_token_tab":                second + "b: 1\n\tc: 1\n",
		"control_second_token_long":       second + "b: 1\n" + strings.Repeat("x", 3000) + "\x01\n",
		"tag_bad":                         "a: {query: q}\n...\n%TAG x y\n---\nb: 1\n",
		"yaml_bad":                        "a: {query: q}\n...\n%YAML 1\n---\nb: 1\n",
		"empty_then_directive_unknown":    second + "...\n%FOO x\n---\nc: 1\n",
		"third_directive_unknown":         second + "b: 1\n...\n%FOO x\n---\nc: 1\n",
		"third_directive_tag_bad":         second + "b: 1\n...\n%TAG x y\n---\nc: 1\n",
		"third_directive_yaml_bad":        second + "b: 1\n...\n%YAML 1\n---\nc: 1\n",
	}
	for name, bad := range map[string]string{"control": "\x01", "invalid_utf8": "\xff"} {
		// The last byte of a block that is read, and the first of one that is not.
		at := func(first, offset int) string {
			s := "a: {query: q}\n---\nb: 1\nc: "
			if first > 0 {
				s = "# " + strings.Repeat("x", first) + "\n" + s
			}
			return s + strings.Repeat("x", offset-len(s)) + bad + "\n"
		}
		for _, c := range []struct {
			name          string
			first, offset int
		}{
			{"offset_511", 0, 511},
			{"offset_512", 0, 512},
			// The second document starts at offset 507 and 2017.
			{"across_blocks_offset_1023", 490, 1023},
			{"across_blocks_offset_1024", 490, 1024},
			{"far_document_offset_2047", 2000, 2047},
			{"far_document_offset_2048", 2000, 2048},
		} {
			cases[name+"_"+c.name] = at(c.first, c.offset)
		}
	}
	return cases
}

func edgeCases() []document {
	cases := map[string]string{
		// Streams.
		"empty":                          "",
		"blank":                          "\n\n",
		"spaces":                         "   ",
		"comment_only":                   "# x\n",
		"only_start":                     "---\n",
		"only_end":                       "...\n",
		"start_and_end":                  "---\n...\n",
		"start_comment":                  "--- # x\n",
		"start_content":                  "--- {a: {query: q}}\n",
		"start_scalar":                   "--- x\n",
		"no_final_newline":               "a:\n  query: q",
		"end_then_start":                 "a: {query: q}\n...\n---\nb: {query: r}\n",
		"multi":                          "a:\n  query: q\n---\nb:\n  query: r\n",
		"multi_first_empty":              "---\n---\na: {query: q}\n",
		"multi_first_null":               "~\n---\na: {query: q}\n",
		"multi_first_comment":            "# x\n---\na: {query: q}\n---\nb: {query: r}\n",
		"multi_second_bad_syntax":        "a: {query: q}\n---\nb: [\n",
		"multi_second_bad_type":          "a: {query: q}\n---\nb: 1\n",
		"multi_second_alias":             "a: &x {query: q}\n---\nb: *x\n",
		"multi_second_duplicate":         "a: {query: q}\n---\na: 1\na: 2\n",
		"multi_second_directive":         "a: {query: q}\n...\n%YAML 1.1\n---\nb: {query: r}\n",
		"multi_second_directive_unknown": "a: {query: q}\n...\n%FOO bar\n---\nb: {query: r}\n",
		"multi_second_directive_12":      "a: {query: q}\n...\n%YAML 1.2\n---\nb: {query: r}\n",
		"multi_second_no_end_directive":  "a: {query: q}\n%YAML 1.1\n---\nb: {query: r}\n",
		"multi_second_invalid_utf8":      "a: {query: q}\n---\nb: \xff\n",
		"trailing_after_flow":            "{a: {query: q}}\nx\n",
		"trailing_after_flow_map":        "{a: {query: q}}\nb: {query: r}\n",
		"trailing_after_flow_flow":       "{a: {query: q}}\n{b: {query: r}}\n",
		"trailing_after_flow_bracket":    "{a: {query: q}}\n]\n",
		"trailing_after_flow_comment":    "{a: {query: q}}\n# x\n",
		"trailing_after_scalar":          "x\n--- y\n",
		"trailing_after_quoted":          "\"x\"\ny\n",
		"trailing_after_end":             "a: {query: q}\n...\nb: {query: r}\n",
		"trailing_after_end_bad":         "a: {query: q}\n...\n]\n",
		"trailing_after_end_same_line":   "a: {query: q}\n... x\n",
		"trailing_after_end_comment":     "a: {query: q}\n... # x\n",
		"trailing_less_indented":         " a: {query: q}\nb: {query: r}\n",
		"trailing_more_indented":         "a: {query: q}\n b: {query: r}\n",
		"trailing_start_indented":        "a: {query: q}\n ---\n",
		// Directives.
		"directive_yaml_11":             "%YAML 1.1\n---\na: {query: q}\n",
		"directive_yaml_12":             "%YAML 1.2\n---\na: {query: q}\n",
		"directive_yaml_13":             "%YAML 1.3\n---\na: {query: q}\n",
		"directive_yaml_10":             "%YAML 1.0\n---\na: {query: q}\n",
		"directive_yaml_20":             "%YAML 2.0\n---\na: {query: q}\n",
		"directive_yaml_011":            "%YAML 01.1\n---\na: {query: q}\n",
		"directive_yaml_101":            "%YAML 1.01\n---\na: {query: q}\n",
		"directive_yaml_long":           "%YAML 1.1111111111\n---\na: {query: q}\n",
		"directive_yaml_no_minor":       "%YAML 1\n---\na: {query: q}\n",
		"directive_yaml_no_value":       "%YAML\n---\na: {query: q}\n",
		"directive_yaml_word":           "%YAML x.y\n---\na: {query: q}\n",
		"directive_yaml_extra":          "%YAML 1.1 x\n---\na: {query: q}\n",
		"directive_yaml_comment":        "%YAML 1.1 # x\n---\na: {query: q}\n",
		"directive_yaml_tab":            "%YAML\t1.1\n---\na: {query: q}\n",
		"directive_yaml_spaces":         "%YAML   1.1   \n---\na: {query: q}\n",
		"directive_yaml_crlf":           "%YAML 1.1\r\n---\r\na: {query: q}\r\n",
		"directive_yaml_lower":          "%yaml 1.1\n---\na: {query: q}\n",
		"directive_yaml_twice":          "%YAML 1.1\n%YAML 1.1\n---\na: {query: q}\n",
		"directive_yaml_glued":          "%YAML1.1\n---\na: {query: q}\n",
		"directive_yaml_after_comment":  "# x\n%YAML 1.1\n---\na: {query: q}\n",
		"directive_yaml_after_blank":    "\n\n%YAML 1.1\n---\na: {query: q}\n",
		"directive_yaml_indented":       " %YAML 1.1\n---\na: {query: q}\n",
		"directive_yaml_bom":            "\ufeff%YAML 1.1\n---\na: {query: q}\n",
		"directive_no_start":            "%YAML 1.1\na: {query: q}\n",
		"directive_only":                "%YAML 1.1\n",
		"directive_end":                 "%YAML 1.1\n...\n",
		"directive_unknown":             "%FOO bar\n---\na: {query: q}\n",
		"directive_unknown_no_value":    "%FOO\n---\na: {query: q}\n",
		"directive_empty":               "%\n---\na: {query: q}\n",
		"directive_space":               "% YAML 1.1\n---\na: {query: q}\n",
		"directive_in_text":             "a:\n  query: |\n    %FOO\n",
		"directive_in_text_column_0":    "--- |\n%FOO\n",
		"directive_in_plain":            "a: x\n  %FOO\n",
		"directive_in_quoted":           "a:\n  query: \"x\n%FOO\"\n",
		"directive_tag":                 "%TAG !e! tag:yaml.org,2002:\n---\na: {query: !e!str 12}\n",
		"directive_tag_custom":          "%TAG !e! !foo\n---\na: {query: !e!x 12}\n",
		"directive_tag_default":         "%TAG ! tag:yaml.org,2002:\n---\na: {query: !str 12}\n",
		"directive_tag_secondary":       "%TAG !! tag:example.com,2000:\n---\na: {query: !!str 12}\n",
		"directive_tag_twice":           "%TAG !e! a:\n%TAG !e! b:\n---\na: {query: q}\n",
		"directive_tag_invalid":         "%TAG x y\n---\na: {query: q}\n",
		"directive_tag_no_prefix":       "%TAG !e!\n---\na: {query: q}\n",
		"directive_tag_second_document": "%TAG !e! tag:yaml.org,2002:\n---\na: {query: q}\n---\nb: {query: !e!str 12}\n",
		"directive_tag_undefined":       "a: {query: !e!str 12}\n",
		"directive_both":                "%YAML 1.1\n%TAG !e! tag:yaml.org,2002:\n---\na: {query: !e!str 12}\n",
		// Encodings and characters.
		"bom":                   "\ufeffa:\n  query: q\n",
		"bom_only":              "\ufeff",
		"bom_twice":             "\ufeff\ufeffa: {query: q}\n",
		"bom_inside":            "a: {query: q}\n\ufeffb: {query: r}\n",
		"bom_in_text":           "a: {query: \"x\ufeffy\"}\n",
		"bom_in_plain":          "a: {query: x\ufeffy}\n",
		"bom_after_document":    "a: {query: q}\n...\n\ufeff---\nb: {query: r}\n",
		"bom_before_start":      "\ufeff---\na: {query: q}\n",
		"bom_comment":           "\ufeff# x\na: {query: q}\n",
		"utf16_le":              "\xff\xfe" + string(utf16Bytes("a:\n  query: é\n", false)),
		"utf16_be":              "\xfe\xff" + string(utf16Bytes("a:\n  query: é😀\n", true)),
		"utf16_odd":             "\xff\xfea\x00:",
		"utf16_surrogate":       "\xff\xfe" + "a\x00:\x00 \x00\x00\xd8x\x00",
		"utf16_no_bom":          string(utf16Bytes("a: {query: q}\n", false)),
		"utf16_bom_only":        "\xff\xfe",
		"utf8_latin1":           "a:\n  query: \xe9\n",
		"utf8_invalid_quoted":   "a: {query: \"\xff\"}\n",
		"utf8_truncated":        "a: {query: \"\xe2\x82",
		"utf8_invalid_comment":  "a: {query: q} # \xff\n",
		"utf8_overlong":         "a: {query: \"\xc0\x80\"}\n",
		"utf8_surrogate":        "a: {query: \"\xed\xa0\x80\"}\n",
		"utf8_too_large":        "a: {query: \"\xf4\x90\x80\x80\"}\n",
		"utf8_invalid_key":      "\xff: {query: q}\n",
		"utf8_max":              "a: {query: \"\U0010ffff\"}\n",
		"utf8_fffe":             "a: {query: \"\ufffe\"}\n",
		"utf8_ffff":             "a: {query: \"\uffff\"}\n",
		"utf8_fffd":             "a: {query: \ufffd}\n",
		"utf8_private":          "a: {query: \ue000}\n",
		"utf8_emoji":            "a: {query: 😀}\n",
		"utf8_key":              "é: {query: q}\n日本: {query: r}\n",
		"control_nul":           "a: {query: x\x00y}\n",
		"control_nul_end":       "a: {query: q}\n\x00",
		"control_01":            "a:\n  query: x\x01y\n",
		"control_07_quoted":     "a: {query: \"x\x07y\"}\n",
		"control_1b_comment":    "a: {query: q} # \x1b\n",
		"control_7f":            "a: {query: x\x7fy}\n",
		"control_80":            "a: {query: x\u0080y}\n",
		"control_85":            "a: {query: x\u0085y}\n",
		"control_85_break":      "a:\u0085  query: q\u0085",
		"control_9f":            "a: {query: x\u009fy}\n",
		"control_a0":            "a: {query: x\u00a0y}\n",
		"control_a0_indent":     "a:\n\u00a0\u00a0query: q\n",
		"control_2028":          "a: {query: x\u2028y}\n",
		"control_2029":          "a: {query: x\u2029y}\n",
		"control_2028_break":    "a:\u2028  query: q\n",
		"control_2028_literal":  "a:\n  query: |\n    x\u2028    y\u2029    z\n",
		"control_85_quoted":     "a: {query: \"x\u0085y\"}\n",
		"control_2028_quoted":   "a: {query: \"x\u2028y\"}\n",
		"control_vt":            "a: {query: x\x0by}\n",
		"control_ff":            "a: {query: x\x0cy}\n",
		"escape_nul":            "a:\n  query: \"x\\0y\"\n",
		"escape_all":            "a:\n  query: \"\\0\\a\\b\\t\\n\\v\\f\\r\\e\\ \\\"\\/\\\\\\N\\_\\L\\P\\x41\\u0041\\U00000041\"\n",
		"escape_surrogate":      "a:\n  query: \"\\ud800\"\n",
		"escape_surrogate_pair": "a:\n  query: \"\\ud83d\\ude00\"\n",
		"escape_too_large":      "a:\n  query: \"\\U00110000\"\n",
		"escape_short":          "a:\n  query: \"\\x4\"\n",
		"escape_unknown":        "a:\n  query: \"\\z\"\n",
		"escape_tab":            "a:\n  query: \"x\\\ty\"\n",
		"escape_newline":        "a:\n  query: \"x\\\n    y\"\n",
		"escape_single":         "a:\n  query: 'x\\ny''z'\n",
		// Line ends.
		"crlf":         "a:\r\n  query: |\r\n    SELECT 1\r\n",
		"cr":           "a:\r  query: q\r",
		"crlf_folded":  "a:\r\n  query: >\r\n    x\r\n    y\r\n\r\n    z\r\n",
		"crlf_quoted":  "a:\r\n  query: \"x\r\n    y\"\r\n",
		"crlf_plain":   "a:\r\n  query: x\r\n    y\r\n",
		"crlf_mixed":   "a:\r\n  query: |\n    x\r\n    y\n    z\r",
		"crlf_comment": "a: # x\r\n  query: q # y\r\n",
		"lf_cr":        "a:\n\r  query: q\n\r",
		// Tabs.
		"tab_indent":               "a:\n\tquery: q\n",
		"tab_indent_mixed":         "a:\n \tquery: q\n",
		"tab_indent_mixed_2":       "a:\n  query: q\n \tname: n\n",
		"tab_before_value":         "a:\n  query:\tq\n",
		"tab_after_value":          "a:\n  query: q\t\n",
		"tab_after_key":            "a\t:\n  query: q\n",
		"tab_before_comment":       "a:\n  query: q\t# x\n",
		"tab_blank_line":           "a:\n\t\n  query: q\n",
		"tab_comment_line":         "a:\n\t# x\n  query: q\n",
		"tab_sequence":             "a:\n  metrics:\n\t- c\n",
		"tab_after_dash":           "a:\n  target_databases:\n  -\tx\n",
		"tab_after_dash_map":       "a:\n  metrics:\n  -\tc: {usage: GAUGE}\n",
		"tab_in_plain":             "a:\n  query: x\ty\n",
		"tab_plain_continuation":   "a:\n  query: x\n  \ty\n",
		"tab_in_quoted":            "a:\n  query: \"x\ty\"\n",
		"tab_quoted_continuation":  "a:\n  query: \"x\n\ty\"\n",
		"tab_in_literal":           "a:\n  query: |\n    x\n    \ty\n",
		"tab_literal_indent":       "a:\n  query: |\n\tx\n",
		"tab_literal_blank":        "a:\n  query: |\n    x\n\t\n    y\n",
		"tab_literal_first":        "a:\n  query: |\n  \t\n    x\n",
		"tab_flow_indent":          "a: {\n\tquery: q\n\t}\n",
		"tab_flow_indent_sequence": "a:\n  target_databases: [\n\tx,\n\ty\n\t]\n",
		"tab_flow":                 "a: {\tquery:\tq\t}\n",
		"tab_flow_close":           "a: {query: q\n\t}\n",
		"tab_after_question":       "?\ta\n:\tquery: q\n",
		"tab_after_start":          "---\ta: 1\n",
		"tab_block_header":         "a:\n  query: |\t\n    x\n",
		"tab_only":                 "\t\n",
		"tab_before_root":          "\ta: {query: q}\n",
		"tab_after_anchor":         "a: &x\t{query: q}\n",
		"tab_after_tag":            "a:\n  query: !!str\t12\n",
		// Plain, quoted and block scalars.
		"plain_colon":                 "a:\n  query: SELECT a::text FROM b\n",
		"plain_colon_space":           "a:\n  query: a: b\n",
		"plain_colon_end":             "a:\n  query: a:\n",
		"plain_hash":                  "a:\n  query: SELECT 1 # c\n",
		"plain_hash_glued":            "a:\n  query: SELECT 1# c\n",
		"plain_multiline":             "a:\n  query: SELECT 1\n    FROM x\n\n    WHERE y\n  name: n\n",
		"plain_multiline_less":        "a:\n  query: SELECT 1\n  FROM x\n",
		"plain_multiline_comment":     "a:\n  query: SELECT 1\n    # x\n    FROM y\n",
		"plain_multiline_key":         "a:\n  query: x\n    y: z\n",
		"plain_multiline_dash":        "a:\n  query: x\n    - y\n",
		"plain_flow_indicators":       "a:\n  query: a[1]{2},3\n",
		"plain_flow_comma":            "a: {query: a,b}\n",
		"plain_flow_brackets":         "a: {query: a[1]}\n",
		"plain_flow_colon":            "a: {query: a:b}\n",
		"plain_flow_url":              "a: {query: http://x}\n",
		"plain_flow_colon_bracket":    "a: {query: x:}\n",
		"plain_flow_adjacent":         "{\"a\":{\"query\":\"q\"}}\n",
		"plain_flow_adjacent_plain":   "{a:{query:q}}\n",
		"plain_flow_multiline":        "a: {query: x\n  y}\n",
		"plain_flow_multiline_0":      "a: {query: x\ny}\n",
		"plain_percent":               "a:\n  query: %x\n",
		"plain_at":                    "a:\n  query: @x\n",
		"plain_backtick":              "a:\n  query: `x`\n",
		"plain_star":                  "a:\n  query: *\n",
		"plain_star_space":            "a:\n  query: * x\n",
		"plain_amp":                   "a:\n  query: & x\n",
		"plain_bang":                  "a:\n  query: ! x\n",
		"plain_pipe_text":             "a:\n  query: | x\n",
		"plain_gt_text":               "a:\n  runonserver: >=17\n",
		"plain_gt_space":              "a:\n  runonserver: > 17\n",
		"plain_dash_space":            "a:\n  query: - x\n",
		"plain_question":              "a:\n  query: ? x\n",
		"plain_comma":                 "a:\n  query: , x\n",
		"plain_bracket":               "a:\n  query: ]x\n",
		"plain_document_marker":       "a:\n  query: x\n---\n",
		"plain_document_marker_glued": "---a: {query: q}\n",
		"plain_document_end_glued":    "...a: {query: q}\n",
		"plain_trailing_space":        "a:\n  query: q   \n",
		"quoted_multiline":            "a:\n  query: \"SELECT 1\n\n    FROM x\n      WHERE y \"\n",
		"quoted_single_multiline":     "a:\n  query: 'SELECT 1\n\n    FROM x'\n",
		"quoted_less_indented":        "a:\n  query: \"x\ny\"\n",
		"quoted_marker":               "a:\n  query: \"x\n--- y\"\n",
		"quoted_marker_end":           "a:\n  query: \"x\n... y\"\n",
		"quoted_unclosed":             "a:\n  query: \"x\n",
		"quoted_unclosed_single":      "a:\n  query: 'x\n",
		"quoted_trailing":             "a:\n  query: \"x\" y\n",
		"quoted_trailing_comment":     "a:\n  query: \"x\" # y\n",
		"quoted_comment_glued":        "a:\n  query: \"x\"# y\n",
		"quoted_key":                  "\"a b\":\n  \"query\": q\n  'name': n\n",
		"quoted_key_multiline":        "\"a\n b\": {query: q}\n",
		"quoted_colon_glued":          "a:\n  \"query\":q\n",
		"literal":                     "a:\n  query: |\n    SELECT 1\n      FROM x\n\n    WHERE y\n\n  name: n\n",
		"literal_strip":               "a:\n  query: |-\n    x\n  \n  name: n\n",
		"literal_keep":                "a:\n  query: |+\n    x\n\n\n  name: n\n",
		"literal_keep_end":            "a:\n  query: |+\n    x\n\n",
		"literal_indent_2":            "a:\n  query: |2\n      x\n     y\n",
		"literal_indent_strip":        "a:\n  query: |2-\n    x\n",
		"literal_strip_indent":        "a:\n  query: |-2\n    x\n",
		"literal_indent_0":            "a:\n  query: |0\n    x\n",
		"literal_indent_10":           "a:\n  query: |10\n    x\n",
		"literal_bad_header":          "a:\n  query: |x\n    y\n",
		"literal_comment":             "a:\n  query: | # x\n    y\n",
		"literal_comment_glued":       "a:\n  query: |# x\n    y\n",
		"literal_empty":               "a:\n  query: |\n  name: n\n",
		"literal_empty_end":           "a:\n  query: |\n",
		"literal_leading_blank":       "a:\n  query: |\n\n    x\n",
		"literal_leading_blank_more":  "a:\n  query: |\n       \n    x\n",
		"literal_hash":                "a:\n  query: |\n    # x\n    y\n",
		"literal_hash_less":           "a:\n  query: |\n    x\n   # y\n  name: n\n",
		"literal_blank_hash":          "a:\n  query: |\n\n   # x\n  name: n\n",
		"literal_blank_hash_more":     "a:\n  query: |\n\n    # x\n    y\n",
		"literal_marker":              "a:\n  query: |\n    x\n---\nb: {query: q}\n",
		"literal_less":                "a:\n  query: |\n    x\n   y\n",
		"literal_no_newline":          "a:\n  query: |\n    x",
		"literal_no_newline_keep":     "a:\n  query: |+\n    x",
		"literal_root":                "|\n x\n",
		"literal_spaces_end":          "a:\n  query: |\n    x  \n",
		"literal_colon":               "a:\n  query: |\n    x: y\n",
		"literal_in_sequence":         "a:\n  target_databases:\n  - |\n   x\n  - >-\n   y\n",
		"literal_in_flow":             "a: {query: |\n  x\n}\n",
		"folded":                      "a:\n  query: >\n    SELECT 1\n      FROM x\n\n    WHERE 1\n  runonserver: \">=17\"\n",
		"folded_strip":                "a:\n  query: >-\n    x\n    y\n\n    z\n",
		"folded_keep":                 "a:\n  query: >+\n    x\n    y\n\n",
		"folded_more_indented":        "a:\n  query: >\n    x\n      y\n      z\n    w\n",
		"folded_leading_blank":        "a:\n  query: >\n\n\n    x\n",
		// Keys.
		"key_case":                 "a:\n  Query: q\n  PRIMARY: true\n",
		"key_unknown":              "a:\n  query: q\n  foo: {bar: [1, 2]}\n  metrics:\n  - c: {usage: GAUGE, foo: bar}\n",
		"key_hyphen":               "a:\n  target-databases: [x]\n  run_on_server: x\n",
		"key_number":               "1:\n  query: q\n",
		"key_bool":                 "true: {query: q}\nyes: {query: r}\n",
		"key_null":                 "~:\n  query: q\n",
		"key_empty":                ": {query: q}\n",
		"key_empty_quoted":         "\"\": {query: q}\n",
		"key_sequence":             "? [a]\n: {query: q}\n",
		"key_map":                  "? {a: b}\n: {query: q}\n",
		"key_map_flow":             "{{a: b}: {query: q}}\n",
		"key_explicit":             "? a\n: query: q\n",
		"key_explicit_no_value":    "? a\n? b\n",
		"key_no_colon":             "a\n",
		"key_no_space":             "a:{query: q}\n",
		"key_space_before_colon":   "a : {query : q}\n",
		"key_multiline":            "a\n b: {query: q}\n",
		"key_anchor":               "&x a: {query: q}\n*x : {query: r}\n",
		"key_alias":                "a: {name: &x n}\n*x : {query: q}\n",
		"key_tag":                  "!!str a: {query: q}\n!!int 1: {query: r}\n",
		"key_tag_bad":              "!!int a: {query: q}\n",
		"key_binary":               "!!binary aGk=: {query: q}\n",
		"key_binary_invalid_utf8":  "!!binary \"/w==\": {query: q}\n",
		"key_dot_space":            "\"a.b c\": {query: q}\n",
		"key_flow_single_pair":     "a:\n  metrics: [c: {usage: GAUGE}, d: {usage: LABEL}]\n",
		"key_flow_no_value":        "{a, b: {query: q}}\n",
		"key_flow_explicit":        "{? a : {query: q}}\n",
		"key_1000":                 strings.Repeat("k", 1000) + ": {query: q}\n",
		"key_1023":                 strings.Repeat("k", 1023) + ": {query: q}\n",
		"key_1024":                 strings.Repeat("k", 1024) + ": {query: q}\n",
		"key_1025":                 strings.Repeat("k", 1025) + ": {query: q}\n",
		"key_1200":                 strings.Repeat("k", 1200) + ": {query: q}\n",
		"key_1024_multibyte":       strings.Repeat("é", 1024) + ": {query: q}\n",
		"key_1025_multibyte":       strings.Repeat("é", 1025) + ": {query: q}\n",
		"key_quoted_1022":          "\"" + strings.Repeat("k", 1022) + "\": {query: q}\n",
		"key_quoted_1023":          "\"" + strings.Repeat("k", 1023) + "\": {query: q}\n",
		"key_quoted_1200":          "\"" + strings.Repeat("k", 1200) + "\": {query: q}\n",
		"key_single_1200":          "'" + strings.Repeat("k", 1200) + "': {query: q}\n",
		"key_explicit_1200":        "? \"" + strings.Repeat("k", 1200) + "\"\n: {query: q}\n",
		"key_explicit_plain_1200":  "? " + strings.Repeat("k", 1200) + "\n: {query: q}\n",
		"key_flow_1200":            "{" + strings.Repeat("k", 1200) + ": {query: q}}\n",
		"key_flow_explicit_1200":   "{? " + strings.Repeat("k", 1200) + " : {query: q}}\n",
		"key_spaces_1200":          "k" + strings.Repeat(" ", 1200) + ": {query: q}\n",
		"key_flow_collection_1200": "{[" + strings.Repeat("k", 1200) + "]: {query: q}}\n",
		"key_nested_1200":          "a:\n  query: q\n  metrics:\n  - " + strings.Repeat("k", 1200) + ": {usage: GAUGE}\n",
		// Duplicate keys.
		"duplicate_query":          "a:\n  query: x\na:\n  query: y\n",
		"duplicate_field":          "a:\n  query: x\n  query: y\n",
		"duplicate_three":          "a: {query: x, query: y, query: z}\nb: {name: x, name: y}\n",
		"duplicate_quoted":         "a: {query: x}\n\"a\": {query: y}\n",
		"duplicate_number":         "1: {query: x}\n\"1\": {query: y}\n",
		"duplicate_number_forms":   "1: {query: x}\n0x1: {query: y}\n",
		"duplicate_bool_forms":     "true: {query: x}\nTrue: {query: y}\n",
		"duplicate_null_forms":     "~: {query: x}\nnull: {query: y}\n",
		"duplicate_null_empty":     "~: {query: x}\n\"\": {query: y}\n",
		"duplicate_unknown":        "a:\n  foo: 1\n  foo: 2\n",
		"duplicate_unknown_nested": "a:\n  foo: {x: 1, x: 2}\n",
		"duplicate_column_in_map":  "a:\n  metrics:\n  - c: {usage: GAUGE}\n    c: {usage: LABEL}\n",
		"duplicate_column_in_list": "a:\n  metrics:\n  - c: {usage: GAUGE}\n  - c: {usage: LABEL}\n",
		"duplicate_mapping":        "a:\n  metrics:\n  - c: {metric_mapping: {x: 1, x: 2}}\n",
		"duplicate_mapping_forms":  "a:\n  metrics:\n  - c: {metric_mapping: {1: 1, \"1\": 2}}\n",
		"duplicate_mapping_bool":   "a:\n  metrics:\n  - c: {metric_mapping: {yes: 1, \"yes\": 2}}\n",
		"duplicate_usage":          "a:\n  metrics:\n  - c: {usage: GAUGE, usage: LABEL}\n",
		"duplicate_flow_key":       "? [a]\n: 1\n? [a]\n: 2\n",
		"duplicate_alias_key":      "n: {name: &x n}\n*x : {query: r}\n",
		"duplicate_case":           "a: {query: x, Query: y}\n",
		"duplicate_tagged":         "a: {query: x}\n!!str a: {query: y}\n",
		// Merge keys.
		"merge":                            "x: &x\n  query: q\n  primary: true\na:\n  <<: *x\n  query: r\n",
		"merge_after":                      "x: &x {query: q, name: n}\na:\n  query: r\n  <<: *x\n",
		"merge_sequence":                   "x: &x {query: q}\ny: &y {name: n}\na:\n  <<: [*x, *y]\n",
		"merge_sequence_order":             "x: &x {query: q, name: n}\ny: &y {query: r, runonserver: s}\na:\n  <<: [*x, *y]\n",
		"merge_inline":                     "a:\n  <<: {query: q}\n  name: n\n",
		"merge_sequence_inline":            "a:\n  <<: [{query: q}, {name: n}]\n",
		"merge_scalar":                     "a:\n  <<: 1\n",
		"merge_null":                       "a:\n  <<: ~\n  query: q\n",
		"merge_empty":                      "a:\n  <<:\n  query: q\n",
		"merge_empty_map":                  "a:\n  <<: {}\n  query: q\n",
		"merge_empty_sequence":             "a:\n  <<: []\n  query: q\n",
		"merge_sequence_scalar":            "a:\n  <<: [1]\n",
		"merge_sequence_null":              "a:\n  <<: [~]\n",
		"merge_sequence_nested":            "x: &x {query: q}\na:\n  <<: [[*x]]\n",
		"merge_alias_scalar":               "x: &x 1\na:\n  <<: *x\n",
		"merge_alias_sequence":             "x: &x [{query: q}]\na:\n  <<: *x\n",
		"merge_twice":                      "x: &x {query: q}\ny: &y {name: n}\na:\n  <<: *x\n  <<: *y\n",
		"merge_quoted":                     "x: &x {query: q}\na:\n  \"<<\": *x\n",
		"merge_tagged":                     "x: &x {query: q}\na:\n  !!merge <<: *x\n",
		"merge_tagged_str":                 "x: &x {query: q}\na:\n  !!str <<: *x\n",
		"merge_tagged_other":               "x: &x {query: q}\na:\n  !!merge foo: *x\n",
		"merge_chain":                      "x: &x {query: q}\ny: &y\n  <<: *x\n  name: n\na:\n  <<: *y\n  runonserver: r\n",
		"merge_chain_override":             "x: &x {query: q, name: n}\ny: &y\n  <<: *x\n  query: r\na:\n  <<: *y\n",
		"merge_root":                       "x: &x {a: {query: q}}\n<<: *x\nb: {query: r}\n",
		"merge_root_inline":                "<<: {a: {query: q}}\nb: {query: r}\n",
		"merge_root_override":              "<<: {a: {query: q, name: n}}\na: {query: r}\n",
		"merge_column":                     "a:\n  metrics:\n  - c: &c {usage: GAUGE, description: d}\n  - d:\n      <<: *c\n      description: e\n",
		"merge_metrics_element":            "a:\n  metrics:\n  - &m {c: {usage: GAUGE}}\n  - <<: *m\n    d: {usage: LABEL}\n",
		"merge_mapping":                    "a:\n  metrics:\n  - c: {metric_mapping: &m {x: 1, y: 2}}\n  - d:\n      metric_mapping:\n        <<: *m\n        y: 3\n",
		"merge_self":                       "a: &a\n  <<: *a\n  query: q\n",
		"merge_duplicate_inside":           "x: &x {query: q}\na:\n  <<: *x\n  query: r\n  query: s\n",
		"merge_source_duplicate":           "a:\n  <<: {query: q, query: r}\n",
		"merge_source_bad_type":            "x: &x {primary: foo}\na:\n  <<: *x\n",
		"merge_source_bad_type_overridden": "x: &x {primary: foo}\na:\n  <<: *x\n  primary: true\n",
		"merge_source_null_overrides":      "x: &x {query: q}\na:\n  query: ~\n  <<: *x\n",
		"merge_unknown_key":                "x: &x {foo: 1, query: q}\na:\n  <<: *x\n",
		"merge_in_unknown":                 "a:\n  foo:\n    <<: 1\n",
		"merge_partial_column":             "x: &x {metrics: [{c: {usage: GAUGE}}], target_databases: [a, b]}\na:\n  <<: *x\n  target_databases: [c]\n",
		"merge_flow":                       "x: &x {query: q}\na: {<<: *x, name: n}\n",
		"merge_value":                      "a: {query: <<}\n",
		"merge_key_number":                 "a:\n  metrics:\n  - c:\n      metric_mapping: {<<: {1: 1}, 1: 2}\n",
		// Aliases.
		"alias":                    "x: &q\n  query: s\na: *q\n",
		"alias_scalar":             "a: {query: &q SELECT 1}\nb: {query: *q}\n",
		"alias_bool":               "a: {primary: &p yes}\nb: {primary: *p, query: *p}\n",
		"alias_bool_quoted":        "a: {query: &p \"true\"}\nb: {primary: *p}\n",
		"alias_number":             "a: {cache_seconds: &n 30}\nb: {query: *n, name: *n}\n",
		"alias_null":               "a: {query: &n ~}\nb: {query: *n}\n",
		"alias_empty":              "a: {query: &n }\nb: {query: *n}\n",
		"alias_empty_block":        "a:\n  query: &n\n  name: *n\n",
		"alias_sequence":           "a: {target_databases: &t [x, y]}\nb: {target_databases: *t}\n",
		"alias_element":            "a: {target_databases: [&t x, *t, *t]}\n",
		"alias_metrics":            "a:\n  metrics: &m\n  - c: {usage: GAUGE}\nb:\n  metrics: *m\n",
		"alias_self":               "a: &a\n  metrics: [*a]\n",
		"alias_self_unknown":       "a: &a\n  foo: *a\n  query: q\n",
		"alias_self_root":          "&r\na: *r\n",
		"alias_undefined":          "a: *nope\n",
		"alias_undefined_unknown":  "a: {foo: *nope}\n",
		"alias_before_anchor":      "a: *x\nb: &x {query: q}\n",
		"alias_redefined":          "a: {query: &x q, name: &x n}\nb: {query: *x}\n",
		"alias_redefined_after":    "a: {query: &x q}\nb: {query: *x}\nc: {query: &x r, name: *x}\n",
		"alias_across_documents":   "a: {query: &x q}\n---\nb: {query: *x}\n",
		"alias_with_tag":           "a: {query: &x 1, name: !!str *x}\n",
		"alias_with_anchor":        "a: {query: &x 1, name: &y *x}\n",
		"alias_anchor_twice":       "a: {query: &x &y 1}\n",
		"alias_anchor_no_name":     "a: {query: & 1}\n",
		"alias_no_name":            "a: {query: *}\n",
		"alias_name_unicode":       "a: {query: &é q, name: *é}\n",
		"alias_name_dash":          "a: {query: &a-b_1 q, name: *a-b_1}\n",
		"alias_name_dot":           "a:\n  query: &a.b q\n  name: *a.b\n",
		"alias_name_colon":         "a:\n  query: &a:b q\n  name: *a:b\n",
		"alias_name_slash":         "a:\n  query: &a/b q\n",
		"alias_name_star":          "a:\n  query: &a* q\n",
		"alias_name_bang":          "a:\n  query: &a! q\n",
		"alias_name_at":            "a:\n  query: &@x q\n",
		"alias_name_digit":         "a:\n  query: &1 q\n  name: *1\n",
		"alias_name_dash_only":     "a:\n  query: &- q\n  name: *-\n",
		"alias_flow_glued":         "a: {query: &x q}\nb: {query: *x}\nc: [*x]\n",
		"alias_flow_comma":         "a: {target_databases: [&x a,*x,*x ]}\n",
		"alias_on_block":           "a: &x\n  query: q\nb: *x\n",
		"alias_on_sequence_dash":   "a:\n  metrics:\n  - &c\n    c: {usage: GAUGE}\n  - *c\n",
		"alias_key_flow":           "a: {query: &x name, *x : n}\n",
		"alias_anchor_before_dash": "a:\n  target_databases:\n  &x\n  - a\n",
		"alias_unused_anchor":      "a: &x {query: &y q}\n",
		// Alias expansion.
		"bomb":                 aliasLevels(10, 9, "[x]"),
		"bomb_root":            "a0: &a0 [x]\na1: &a1 [*a0, *a0, *a0, *a0, *a0, *a0, *a0, *a0, *a0]\na2: &a2 [*a1, *a1, *a1, *a1, *a1, *a1, *a1, *a1, *a1]\na3: &a3 [*a2, *a2, *a2, *a2, *a2, *a2, *a2, *a2, *a2]\na4: &a4 [*a3, *a3, *a3, *a3, *a3, *a3, *a3, *a3, *a3]\na5: &a5 [*a4, *a4, *a4, *a4, *a4, *a4, *a4, *a4, *a4]\n",
		"alias_map_50":         "x: &x {query: q, name: n}\n" + repeatAlias(50),
		"alias_list_60":        aliasedList(20, 60),
		"alias_ratio_above_99": aliasedList(400, 240),
		"alias_nodes_90000":    aliasedUnknown(1000, 89),
		"alias_nodes_110000":   aliasedUnknown(1000, 109),
		// Nesting.
		"deep_flow_sequence_100":   "a: " + nested(100, "[", "", "]") + "\n",
		"deep_flow_sequence_253":   "a: " + nested(253, "[", "", "]") + "\n",
		"deep_flow_sequence_254":   "a: " + nested(254, "[", "", "]") + "\n",
		"deep_flow_sequence_255":   "a: " + nested(255, "[", "", "]") + "\n",
		"deep_flow_sequence_256":   "a: " + nested(256, "[", "", "]") + "\n",
		"deep_flow_sequence_1000":  "a: " + nested(1000, "[", "", "]") + "\n",
		"deep_flow_sequence_10001": "a: " + nested(10001, "[", "", "]") + "\n",
		"deep_flow_map_254":        nested(254, "{a: ", "", "}") + "\n",
		"deep_flow_map_255":        nested(255, "{a: ", "", "}") + "\n",
		"deep_flow_map_256":        nested(256, "{a: ", "", "}") + "\n",
		"deep_flow_map_1000":       nested(1000, "{a: ", "", "}") + "\n",
		"deep_flow_map_10001":      nested(10001, "{a: ", "", "}") + "\n",
		"deep_unknown_253":         "a: {query: q, x: " + nested(253, "[", "", "]") + "}\n",
		"deep_unknown_254":         "a: {query: q, x: " + nested(254, "[", "", "]") + "}\n",
		"deep_unknown_1000":        "a: {query: q, x: " + nested(1000, "[", "", "]") + "}\n",
		"deep_unclosed":            strings.Repeat("[", 20000),
		"deep_unclosed_map":        strings.Repeat("{a: ", 11000),
		"deep_block_254":           nestedBlock(254),
		"deep_block_255":           nestedBlock(255),
		"deep_block_256":           nestedBlock(256),
		"deep_block_300":           nestedBlock(300),
		"deep_dashes_254":          strings.Repeat("- ", 254) + "x\n",
		"deep_dashes_255":          strings.Repeat("- ", 255) + "x\n",
		"deep_dashes_256":          strings.Repeat("- ", 256) + "x\n",
		"deep_dashes_1000":         strings.Repeat("- ", 1000) + "x\n",
		"deep_questions_1000":      strings.Repeat("? ", 1000) + "x\n",
		"deep_block_and_flow":      strings.Repeat("- ", 200) + nested(250, "[", "", "]") + "\n",
		"deep_alias_chain":         aliasLevels(150, 1, "["+nested(150, "[", "", "]")+"]"),
		"deep_alias_chain_300":     aliasLevels(300, 1, "x"),
		"deep_indent_first":        strings.Repeat(" ", 2000) + "a: {query: q}\n",
		// Structure.
		"root_null":                    "~\n",
		"root_scalar":                  "foo\n",
		"root_list":                    "- a\n",
		"root_empty_map":               "{}\n",
		"root_empty_list":              "[]\n",
		"root_quoted":                  "\"a\"\n",
		"root_query_null":              "a:\n",
		"root_query_scalar":            "a: 1\n",
		"root_query_list":              "a: [1]\n",
		"root_mixed":                   "a: {query: q}\nb: 1\nc: {query: r}\n",
		"flow_unclosed":                "a: {query: q\n",
		"flow_unclosed_sequence":       "a: [1\n",
		"flow_extra_close":             "a: {query: q}}\n",
		"flow_mismatch":                "a: {query: q]\n",
		"flow_trailing_comma":          "a: {query: q,}\n",
		"flow_double_comma":            "a: {query: q,,}\n",
		"flow_leading_comma":           "a: {,query: q}\n",
		"flow_no_comma":                "a: {query: q name: n}\n",
		"flow_sequence_trailing_comma": "a: {target_databases: [x,]}\n",
		"flow_sequence_double_comma":   "a: {target_databases: [x,,y]}\n",
		"flow_comment":                 "a: {query: q, # x\n  name: n}\n",
		"flow_comment_glued":           "a: {query: q,# x\n  name: n}\n",
		"flow_less_indented":           "a:\n  query: q\n  target_databases: [\nx\n]\n",
		"flow_close_less_indented":     "a: {\n  query: q\n}\n",
		"flow_dash":                    "a: {target_databases: [-, - x]}\n",
		"flow_document_marker":         "a: {query: q,\n---\nname: n}\n",
		"flow_empty_value":             "a: {query: , name: n}\n",
		"flow_quoted_adjacent":         "a: {\"query\":\"q\",'name':'n'}\n",
		"indent_mixed":                 "a:\n    query: q\nb:\n  query: r\n",
		"indent_bad":                   "a:\n  query: q\n name: n\n",
		"indent_bad_deeper":            "a:\n  query: q\n    name: n\n",
		"indent_list_same":             "a:\n  metrics:\n  - c:\n      usage: GAUGE\n",
		"indent_list_deeper":           "a:\n  metrics:\n    - c:\n        usage: GAUGE\n",
		"indent_list_less":             "a:\n  metrics:\n - c: {usage: GAUGE}\n",
		"indent_column_less":           "a:\n  metrics:\n  - c:\n    usage: GAUGE\n",
		"indent_mixed_map_list":        "a:\n  query: q\n  - x\n",
		"list_then_map":                "a:\n  metrics:\n  - c: {usage: GAUGE}\n  x: y\n",
		"two_values":                   "a: b: c\n",
		"list_inline":                  "a: - x\n",
		"dash_glued":                   "a:\n  target_databases:\n  -x\n",
		"dash_null":                    "a:\n  target_databases:\n  -\n  - x\n",
		"comment_between":              "a:\n  # x\n  query: q\n# y\n  name: n\n",
		"comment_indented":             "  # x\na: {query: q}\n    # y\n",
		"star_element":                 "a:\n  target_databases:\n  - *\n",
		// Definitions.
		"metrics_null":                      "a:\n  metrics:\n",
		"metrics_map":                       "a:\n  metrics:\n    c: {usage: GAUGE}\n",
		"metrics_multi_entry":               "a:\n  metrics:\n  - c: {usage: GAUGE}\n    d: {usage: LABEL}\n  - b: {usage: DISCARD}\n",
		"metrics_column_null":               "a:\n  metrics:\n  - c:\n",
		"metrics_element_null":              "a:\n  metrics:\n  -\n  - ~\n  - {}\n",
		"metrics_element_scalar":            "a:\n  metrics:\n  - c\n",
		"metrics_element_list":              "a:\n  metrics:\n  - [c]\n",
		"metrics_column_scalar":             "a:\n  metrics:\n  - c: GAUGE\n",
		"metrics_column_list":               "a:\n  metrics:\n  - c: [GAUGE]\n",
		"usage_lower":                       "a:\n  metrics:\n  - c: {usage: gauge}\n",
		"usage_unknown":                     "a:\n  metrics:\n  - c: {usage: FOO}\n  - d: {usage: GAUGE}\n",
		"usage_missing":                     "a:\n  metrics:\n  - c: {description: d}\n",
		"usage_space":                       "a:\n  metrics:\n  - c: {usage: \" GAUGE\"}\n",
		"mapping_numbers":                   "a:\n  metrics:\n  - c:\n      usage: MAPPEDMETRIC\n      metric_mapping: {x: 1, y: 2.5, z: -3, h: 0x10, o: 0o17, oo: 017, i: .inf, n: .nan, u: 1_000, e: 1e3}\n",
		"mapping_keys":                      "a:\n  metrics:\n  - c:\n      metric_mapping: {yes: 1, 2: 2, ~: 3, 1.50: 4, \"\": 5, true: 6}\n",
		"mapping_metrics_mapping":           "a:\n  metrics:\n  - c: {usage: MAPPEDMETRIC, metrics_mapping: {x: 1}}\n",
		"mapping_both":                      "a:\n  metrics:\n  - c: {usage: MAPPEDMETRIC, metrics_mapping: {x: 1, z: 3}, metric_mapping: {x: 2, y: 3}}\n",
		"mapping_both_order":                "a:\n  metrics:\n  - c: {usage: MAPPEDMETRIC, metric_mapping: {x: 2, y: 3}, metrics_mapping: {x: 1}}\n",
		"mapping_metrics_mapping_bad":       "a:\n  metrics:\n  - c: {usage: MAPPEDMETRIC, metrics_mapping: foo}\n",
		"mapping_metrics_mapping_bad_value": "a:\n  metrics:\n  - c: {usage: MAPPEDMETRIC, metrics_mapping: {x: y}}\n",
		"mapping_null":                      "a:\n  metrics:\n  - c: {metric_mapping: ~}\n",
		"mapping_empty":                     "a:\n  metrics:\n  - c: {metric_mapping: {}}\n",
		"cache_seconds_bad_only":            "a:\n  query: q\n  cache_seconds: 30s\n  metrics:\n  - c: {usage: GAUGE}\n",
		"cache_seconds_bad_two":             "a: {cache_seconds: 30s}\nb: {cache_seconds: -1}\n",
		"cache_seconds_bad_and_other":       "a: {cache_seconds: 30s, primary: 1}\n",
		"cache_seconds_bad_merge":           "x: &x {cache_seconds: 30s}\na:\n  <<: *x\n",
		"bad_types":                         "a:\n  query: [1]\n  primary: 1\n  metrics: x\n  target_databases: \"*\"\n  name: {}\n",
		"master_and_primary":                "a: {master: true, primary: false}\nb: {master: false, primary: true}\n",
		"target_databases_mixed":            "a:\n  target_databases: [1, true, ~, 1.50, \"x\", yes]\n",
		"names":                             "a:\n  name: b\n  metrics:\n  - c: {usage: GAUGE, name: d}\n  - e: {usage: LABEL, name: f}\n",
		"reserved":                          "argus_self_x:\n  query: q\n  metrics:\n  - c: {usage: GAUGE}\n",
		"full":                              "a:\n  query: |\n    SELECT 1\n  predicate_query: SELECT true\n  primary: true\n  master: false\n  cache_seconds: 30\n  runonserver: \">=16.0.0 <19\"\n  target_databases: [\"*\", app]\n  name: b\n  metrics:\n  - l: {usage: LABEL, description: l}\n  - c: {usage: COUNTER, description: \"é\", name: n, pg_version: \"<10\"}\n  - m: {usage: MAPPEDMETRIC, metric_mapping: {on: 1, off: 0}}\n",
	}
	for name, input := range laterDocumentCases() {
		cases["multi_second_"+name] = input
	}
	for name, input := range goCases() {
		if _, ok := cases[name]; ok {
			panic("two cases named " + name)
		}
		cases[name] = input
	}
	documents := make([]document, 0, len(cases))
	for name, input := range cases {
		documents = append(documents, document{name: "edge/" + name, input: []byte(input)})
	}
	slices.SortFunc(documents, func(a, b document) int { return strings.Compare(a.name, b.name) })
	return documents
}

// goCases were cases of the Rust tests, by group: Go decides each.
func goCases() map[string]string {
	cases := map[string]string{}
	add := func(group, format string, values ...string) {
		for i, v := range values {
			name := fmt.Sprintf("%s_%02d", group, i+1)
			if _, ok := cases[name]; ok {
				panic("two cases named " + name)
			}
			cases[name] = fmt.Sprintf(format, v)
		}
	}
	// Directives, also after `...` that no document follows.
	add("directive", "%s",
		"%YAML 1.1\n---\na: b\n",
		"%YAML 1.01\n---\na: b\n",
		"%TAG !e! tag:example.com,2000:\n---\na: !e!x b\n",
		"# %FOO\n---\na: b\n",
		"a: |\n  %FOO\n",
		"a\n%FOO\n",
		"---\n|\n%FOO\n",
		"\"a\n%FOO\"\n",
		"a: b\n...\n%YAML 1.1\n",
		"a: b\n...\n%YAML 1.1",
		"a: b\n...\n%TAG ! x\n",
		"a: b\n... # x\n# y\n%TAG ! x\n%YAML 1.1 # z\n\n",
		"a: b\n...\n%TAG ! x\n%TAG !b! y\n%FOO\n",
		"a: b\n---\n...\n%YAML 1.2\n---\nc: d\n",
		"%YAML 1.2\n---\na: b\n",
		"%YAML 1.0\n---\na: b\n",
		"%YAML 2.0\n---\na: b\n",
		"%YAML 1.1\n%YAML 1.1\n---\na: b\n",
		"%FOO\n---\na: b\n",
		"%FOO bar\n---\na: b\n",
		"%yaml 1.1\n---\na: b\n",
		"%YAML1.1\n---\na: b\n",
		"% YAML 1.1\n---\na: b\n",
		"# x\r%FOO\r---\ra: b\r",
		"\ufeff%FOO\n---\na: b\n",
		"a: b\n...\n%YAML 1.2\n---\nc: d\n",
		"a: b\n...\n%FOO\n---\nc: d\n",
		"a: b\n... # x\n# y\n\n%FOO\n---\nc: d\n",
		"a: b\n---\n...\n%FOO\n---\nc: d\n",
		"a: b\n%FOO\n---\nc: d\n",
		"a: b\n%YAML 1.1\n---\nc: d\n",
		"a: b\n...\n%YAML 1.2\n",
		"a: b\n...\n%FOO\n",
		"a: b\n...\n%TAG ! x\nfoo\n",
		"a: b\n...\n%TAG ! x\n%FOO\n",
		"a: b\n%YAML 1.1\n",
		"%YAML 1.1\n",
		"# x\n%YAML 1.2\n# %YAML\n---\na: b\n",
		"a: b\n...\n%FOO\n---\na: b\n",
	)
	// Only the first document is read: Go scans the second up to its first tokens.
	add("first_document", "%s",
		"a: b\n---\nc: d\n",
		"a: b\n---\n",
		"a: b\n...\n",
		"a: b\n...\n...\n",
		"a: b\n...\nc: d\n",
		"a: b\n...\n# c\n%YAML 1.1\n---\nc: d\n",
		"a: b\n---\nc: d\n  e: [\n",
		"a: b\n---\nc: *nope\n",
		"a: b\n---\n? &é c\n",
		"a: b\n---\nc: &é d\n",
		"a: b\n---\n- &é d\n",
		"a: b\n...\n---\n&a &é c: d\n",
		"a: b\n...\n---\n? &é c\n",
		"a: b\n--- [a, &é c: d]\n",
		"a: b\n--- [? &é c]\n",
		"a: b\n--- [: &é c]\n",
		"a: b\n--- [[&é c]: d]\n",
		"a: b\n---\n[[&é c]]: d\n",
		"a: b\n...\n---\n[&é c]: d\n",
		"a: b\n...\n---\n{&é c: d}\n",
		"a: b\n---\nc: d\n...\n%FOO\n---\ne: f\n",
		"{a: b}\nc: d\n",
		"{a: b} {c: d}\n",
		"'a'\nb\n",
		"a: b\n... c: d\n",
		"a: b\n---\n@x\n",
		"a: b\n---\n\"\\ud83d\\ude00\"\n",
		"a: b\n---\n\"x\" \"\\uD83D\"\n",
		"a: b\n---\n\"\\ud83d\\ude00\": c\n",
		"a: b\n---\n...\n\"\\ud83d\\ude00\": c\n",
		"a: b\n...\n---\n\"\\ud83d\\ude00\": c\n",
		"a: b\n--- [\"\\ud83d\\ude00\": c]\n",
		"",
		"\n",
		"# x\n",
		"\ufeff",
		"...\n",
	)
	// Encodings, control characters, noncharacters and separators.
	add("encoding", "%s",
		"a: \xff\n",
		"# \xc3\n",
		"a: b\n---\nc: \xff\n",
		"a: \xed\xa0\x80\n",
		"\xff\xfea\x00:\x00 \x00b\x00",
		"\xfe\xff\x00a\x00:\x00 \x00b",
		"\xff\xfe",
		"a\x00:\x00 \x00b\x00",
		"a: b\x00",
		"a: \x01\n",
		"# \x1b\n",
		"a: \"\x07\"\n",
		"a: b\n---\nc: d\n\x01",
		"a: \x7f\n",
		"a: \u0080\n",
		"a: \u0085\n",
		"a: \u009f\n",
		"a: \ufffe\n",
		"a: \uffff\n",
		"a: \u2028\n",
		"a: |\n  x\u2029\n",
		"# \u2028\n",
		"a: b\n---\nc: d\n---\n\u2029",
	)
	// Anchor and alias names that end in a colon or hold a character Go refuses.
	add("anchor_name", "%s",
		"&a: x",
		"&a: x\n",
		"? &a: x\n",
		"a: &b: c\n",
		"- &a: [x]\n",
		"- &a:b: x\n",
		"- &a:: x\n",
		"- &a:\n",
		"[&a:, b]",
		"- &a:é x\n",
		"- &a::é x\n",
		"- &a:b:é x\n",
		"- &: x\n",
		"- &:: x\n",
		"- &é x\n",
		"- &:é x\n",
		"- &aé x\n",
		"- &a\u00a0b x\n",
		"- &a😀\n",
		"é: &a x\nb: &é y\n",
		"a: b\n---\n&é c\n",
		"a: b\n---\n*aé\n",
		"a: b\n---\n&: c\n",
		"a: b\n---\n&:é c\n",
		"[&a[]]",
		"{a: &b{}}",
		"a: b\n---\n[&a[]]\n",
		"a: b\n---\n*a{}\n",
		"a: b\n---\n&a[]\n",
		"a: b\n---\n&a\ufeff c\n",
		"a: b\n---\n&aé c: d\n",
		"a: b\n---\n*aé : d\n",
		"a: b\n---\n&a\ufeff: d\n",
		"a: b\n---\n!t &é c: d\n",
		"a: b\n---\n[&é c]: d\n",
		"a: b\n--- {&é c: d}\n",
		"a: b\n--- [&é c: d]\n",
		"a: b\n...\n---\n&é c: d\n",
	)
	// Aliases with a colon that no anchor has.
	add("anchor_alias_key", "%s",
		"x: &a k\n*a: v\n",
		"x: &a k\ny: {*a:, b}\n",
		"- &a x\n- *a:\n",
		"- &a x\n- *a:é\n",
		"- &a x\n- [*a:é]\n",
		"- &a x\n- *aé\n",
	)
	// Names that Go reads.
	add("anchor_read", "%s",
		"- &:a x\n- *:a\n",
		"x: &a k\n*a : v\n",
		"- &a::b x\n- *a::b\n",
		"a: b\n---\n&x: c\n",
		"a: b\n---\n&x:é c\n",
	)
	// A tag or an anchor before plain text that starts with a colon in a flow collection.
	add("property_colon", "%s",
		"[!!str :x]",
		"[!foo :x]",
		"[! :x]",
		"[!<!x> :y]",
		"[&a :x]",
		"[!!str &a :x]",
		"[&a !!str :x]",
		"[!!str ::1/128]",
		"[!!str :x y]",
		"{!!str :x}",
		"{? !!str :x}",
		"a: [!!str :x]",
		"{a: [!!str :x]}",
		"[{a: b}, [c], !!str :x]",
		"{b: !!str :x}",
		"{b: &a :x}",
		"{!!str :x: y}",
		"{&a :x: y}",
		"{? !!str :x : y}",
		"[a: !!str :x]",
		"[!!str\n:x]",
		"[!!str # c\n :x]",
	)
	// A colon after a property where Go reads what pg_argus reads.
	add("property_colon_read", "%s",
		"[:x]",
		"[a, :x]",
		"[!!str a:x]",
		"[!!str \":x\"]",
		"[!!str ':x']",
		"[!!str a, :x]",
		"- !!str :x",
		"- &a :x",
		"- [a]\n- !!str :x",
		"- {a: b}\n- !!str :x",
		"- [[a], {b: c}]\n- !!str :x",
		"{:x}",
		"{a: :x}",
		"{a: b, :x: c}",
		"!!str :x",
		"a: !!str :x",
		"!!str :x: y",
		"a: [b]\nc: !!str :x",
		"[!!str : x]",
		"[!!str :, a]",
		"{!!str : x}",
	)
	// A comment line inside multi-line plain text.
	add("plain_comment", "%s",
		"a: x\n\t# c\n  y",
		"a: x\n\t#\n  y",
		"a: x\n\t \t# c\n  y",
		"a: x\n\n\t# c\n\n  y",
		"a: x\n\t# c\n\t# d\n  y",
		"a: x\n  y\n\t# c\n  z",
		"a: x\n\t# - y\n  - z",
		"a: x\r\t# c\r  y",
		"a: x\r\n\t# c\r\n  y",
		"- x\n\t# c\n  y",
		"a:\n- x\n\t# c\n  y",
		"a:\n  b: x\n \t# c\n     y",
		"? x\n\t# c\n  y\n: z",
		"a: &b !t x\n\t# c\n  y",
		"a: [x\n\t# c\n  y]",
		"a: [x\n\t# c\n :y]",
		"a: {x: y\n\t# c\n z}",
		"a: {x y\n\t# c\n  z: w}",
		"a: x # c\n  y",
		"a: x\t# c\n  y",
	)
	// Plain text that ends at a comment.
	add("plain_comment_end", "%s",
		"a: x\n  # c\n  y",
		"a: x\n \t# c\n  y",
		"a: x\n# c\n  y",
		"a: x\n\t# c\n  # d\n  y",
		"a: [x # c\n  y]",
		"x\n\t# c\n y",
		"a: x\n\t# c\n",
		"a: x\n\t# c",
		"a: x\n\t# c\nb: y",
		"a: x\n\t# c\n...\n",
		"a: x\n  y\n\t# c\n\t# d\n\nb: z",
		"a:\n\t# c\n  x",
		"a: !t\n\t# c\n  x",
		"a: x#c\n  y#d\n  -#z",
		"a: x\n\t\n  y#",
		"a: \"x\n\t# c\n  y\"",
		"a: 'x\n  # c\n  y'",
		"a: |\n  x\n  \t# c\n  y",
		"a: >\n  x\n  # c\n  y",
		"a: [x\n\t# c\n ]",
		"a: [x\n\t# c\n , y]",
		"a: {x\n\t# c\n : y}",
		"a:\n- x\n\t# c\n- y",
	)
	// A byte order mark after the first characters, outside quoted and block text.
	add("bom_misplaced", "%s",
		"\ufeff\ufeff\ufeff",
		"\n\ufeff",
		"# c\n\ufeff",
		"\ufeff\n\ufeff",
		"...\n\ufeff",
		"\n\ufeffa: b",
		"\ufeff\ufeff\ufeffa: b",
		" \ufeffa: b",
		"---\n\ufeffa: b",
		"a: b\n\ufeffc: d",
		"{\ufeffa: b}",
		"a\ufeff: b",
		"a: x\ufeffy",
		"a: \ufeffb",
		"a: x\n  \ufeffy",
		"[a\ufeff]",
		"- \ufeff\n- a",
		"a:\ufeff b",
		"---\ufeff\na",
		"# c\ufeff\na: b",
		"a: b\n# \ufeff",
		"a: # \ufeff\n  b",
		"a: | # \ufeff\n  b",
		"a: \"b\" # \ufeff\nc: d",
		"a: | # \ufeff",
		"a: | # \ufeff\n",
		"a: |+ # \ufeff\n\n",
		"a: | # \ufeff\n# c\nb: c",
		"a: |\n  x\ufeff\n# \ufeff\n",
		"a: |\n  x\ufeff\n\n # \ufeff\nb: c\n",
		"a: \"x\ufeff\" # \ufeff\n",
		"a: b\n... #\ufeff\n",
		"a: b\n...\n\ufeff",
		"a: b\n...\n\ufeffc: d",
		"a: b\n...\n\ufeff---\nc: d",
		"a: b\n...\n%TAG ! x\n# \ufeff\n",
		"%YAML 1.1 #\ufeff\n---\na",
		"a: &x\ufeff y",
		"a: b\n\ufeff",
		"{a: b}\n\ufeff",
		"%YAML 1.1\n\ufeff---\na",
		"a: |\ufeff\n  x",
	)
	// A byte order mark at the start, or in quoted and block text.
	add("bom_kept", "%s",
		"\ufeffa: b",
		"\ufeff\ufeffa: b",
		"\ufeff---\na: b",
		"\ufeff%YAML 1.1\n---\na: b",
		"a: \"x\ufeff\"",
		"a: \"x\n  \ufeffy\"",
		"a: '\ufeff'",
		"a: |\n  x\ufeff\n",
		"a: |\n  \ufeffx\n",
		"a: |\n\n  \ufeffx\n",
		"a: >\n  x\n  \ufeffy\n",
		"a: \"\\uFEFF\"",
		"a: b\n---\nc: \"\ufeff\"",
		"a: b\n---\n- c\n- d\n- \ufeff",
		"\ufeff",
		"\ufeff\ufeff",
		"\ufeff# c\n",
		"\"\ufeffa\": b",
	)
	// Booleans of a flag.
	add("boolean", "a: {primary: %s}",
		"true",
		"True",
		"TRUE",
		"y",
		"Y",
		"yes",
		"Yes",
		"YES",
		"on",
		"On",
		"ON",
		"\"yes\"",
		"'on'",
		"\"y\"",
		"!!str yes",
		"!!bool true",
		"!!bool \"true\"",
		"! \"yes\"",
		"false",
		"False",
		"FALSE",
		"n",
		"N",
		"no",
		"No",
		"NO",
		"off",
		"Off",
		"OFF",
		"\"no\"",
		"~",
		"",
		"null",
		"<<",
		"!!merge x",
		"\"true\"",
		"'false'",
		"!!str true",
		"1",
		"0",
		"yEs",
		"t",
		"1.0",
		"[]",
		"{}",
		"foo",
		"!foo yes",
		"! yes",
		"!!binary eWVz",
		"!!bool yes",
		"!!bool \"yes\"",
		"2001-01-01",
	)
	// Numbers of a mapping.
	add("number", "q:\n  metrics: [c: {metric_mapping: {k: %s}}]\n",
		"1",
		"+1",
		"-1",
		"0x1F",
		"0X1f",
		"-0x10",
		"0o17",
		"017",
		"0b101",
		"018",
		"00.5",
		"1_000",
		"1__0",
		"1_",
		"0x_1_0",
		"1_0.5",
		".5",
		".5_0",
		"-._5",
		"5.",
		"+.5",
		"1e3",
		"1E+3",
		"1e-400",
		"-0",
		"-0.0",
		"-00",
		"-0x0",
		"-0.00",
		"9223372036854775807",
		"18446744073709551615",
		"18446744073709551616",
		"-9223372036854775808",
		"-9223372036854775809",
		"+18446744073709551615",
		"0xFFFFFFFFFFFFFFFF",
		".inf",
		"+.INF",
		"-.Inf",
		"!!float 1",
		"!!float 0x10",
		"!!float \"1.5\"",
		"!!int \"1\"",
		"~",
		"",
		"!!null ~",
		".nan",
		".NaN",
		".NAN",
		"<<",
		"\"1\"",
		"'1.5'",
		"!!str 1",
		"true",
		"x",
		"1e400",
		"-1e400",
		".iNf",
		".nAn",
		"+.nan",
		"inf",
		"NaN",
		"0x",
		"0o18",
		"0b2",
		"0x1p-2",
		"0x1.8",
		"0xFFFFFFFFFFFFFFFFF",
		"-0xFFFFFFFFFFFFFFFF",
		".",
		"-",
		"+",
		"--1",
		"++1",
		"1e",
		"1e+",
		".e1",
		"1.2.3",
		"1:30",
		"._5",
		".5_",
		"_1",
		"1 2",
		"2001-01-01",
		"!!int 1.0",
		"!!int x",
		"!!float x",
		"!!int ~",
		"!!float \"\"",
		"!!null 1",
		"!!timestamp 1",
		"!foo 1",
		"! 1",
		"!!binary MQ==",
		"[1]",
		"{a: 1}",
		"١",
	)
	// Text as written, and the tags it takes.
	add("text", "a:\n  name: %s\n",
		"1",
		"0x1F",
		"1.50",
		".inf",
		"true",
		"yes",
		"2001-01-01",
		"<<",
		"!!merge x",
		"!foo x",
		"! 1",
		"!!seq x",
		"\"~\"",
		"!!str ~",
		"!!str",
		"~",
		"!!null \"\"",
		"!!binary aGk=",
		"!!binary \"aG\\nk=\"",
		"!!binary AA==",
		"\"a\\0b\"",
		"!!timestamp 2001-01-01",
		"!!bool true",
		"[]",
		"{}",
		"!!int x",
		"!!bool yes",
		"!!null x",
		"!!timestamp x",
		"!!binary aGk",
	)
	// A usage, which takes no unknown tag and no merge key.
	add("usage", "q: {metrics: [c: {usage: %s}]}",
		"!!str GAUGE",
		"!!binary R0FVR0U=",
		"!!merge GAUGE",
		"!foo GAUGE",
		"! GAUGE",
		"!!seq GAUGE",
		"[GAUGE]",
	)
	// pg_version is ignored, but it is text.
	add("pg_version", "q: {metrics: [c: {pg_version: %s}]}",
		"'<10'",
		"[]",
	)
	// Explicit timestamps.
	add("timestamp", "a: {name: !!timestamp '%s'}",
		"2001-01-01",
		"2001-1-1",
		"2000-02-29",
		"2001-02-29",
		"1900-02-29",
		"0000-02-29",
		"2001-04-31",
		"2001-04-30",
		"2001-12-31",
		"2001-13-01",
		"2001-00-01",
		"2001-01-00",
		"2001-012-1",
		"201-01-01",
		"20010-01-01",
		"2001-01-01 ",
		"2001-01-01T00:00:00Z",
		"2001-01-01t0:0:0Z",
		"2001-01-01T00:00:00z",
		"2001-01-01T00:00:00",
		"2001-01-01T00:00Z",
		"2001-01-01T24:00:00Z",
		"2001-01-01T23:60:00Z",
		"2001-01-01T23:59:60Z",
		"2001-01-01T23:59:59.123456789123Z",
		"2001-01-01T23:59:59,5Z",
		"2001-01-01T23:59:59.Z",
		"2001-01-01T23:59:59+02:00",
		"2001-01-01T23:59:59-24:60",
		"2001-01-01T23:59:59+25:00",
		"2001-01-01T23:59:59+00:61",
		"2001-01-01T23:59:59+0200",
		"2001-01-01T23:59:59+2:00",
		"2001-01-01T23:59:59+02:00x",
		"2001-01-01 23:59:59",
		"2001-01-01   3:9:9.5",
		"2001-01-01 23:59:59Z",
		"2001-01-01 23:59:59.",
		"2001-01-01 23:59:59 ",
		"2001-01-01 23:59:59.x",
		"2001-12-14 21:59:43.10 -5",
		"2001-01-01 23:59",
		"2001-01-01T 23:59:59Z",
		"2001-01-01é",
		"x",
		"2001",
		"",
	)
	// Target databases.
	add("target_databases", "a:\n  target_databases: %s\n",
		"[1, true, ~, 1.50, \"x\", yes, <<]",
		"",
		"~",
		"[]",
		"[~]",
		"<<",
		"x",
		"\"*\"",
		"{x: y}",
		"[[x]]",
		"[{}]",
	)
	// Values of cache_seconds, which pg_argus ignores.
	add("cache_seconds_value", "a:\n  cache_seconds: %s\n  name: n\n",
		"30",
		"30s",
		"-1",
		"~",
		"",
		"x",
		"true",
		"1.5",
		"[1]",
		"{a: 1, a: 2}",
		"!!int x",
		"!!binary '*'",
		"{<<: 1}",
		"!foo x",
	)
	// cache_seconds is still a key, there once, and hides no other error.
	add("cache_seconds_key", "%s",
		"a: {cache_seconds: 1, cache_seconds: 1}",
		"a: {name: &c cache_seconds, cache_seconds: 1, *c : 1}",
		"a: {cache_seconds: 30s, primary: 1}",
	)
	// Unknown keys: their values are not read, the keys are.
	add("unknown_key", "%s",
		"a:\n  foo: {x: 1, x: 2}\n  bar: !!int x\n  Query: q\n  baz: {<<: 1}\n  name: n\n  metrics: [c: {foo: [[]], usage: GAUGE}]\n",
		"a: {foo: 1, foo: 2}",
		"a: {!!int foo: 1}",
		"a: {!!binary '*': 1}",
		"a: {[foo]: 1}",
		"a: {? {foo: bar} : 1}",
	)
	// Text beyond the part of a later document that Go reads.
	far := "a: b\n---\nc: d\n" + strings.Repeat("e\n", 5000)
	add("encoding_far", "%s", far, far+"\x01")
	// Anchor names with each printable ASCII character but the flow indicators.
	for c := byte('!'); c <= '~'; c++ {
		if strings.IndexByte(",[]{}", c) >= 0 {
			continue
		}
		for i, name := range []string{string(c) + "x", "x" + string(c) + "y", "x:" + string(c) + "y", "x" + string(c)} {
			cases[fmt.Sprintf("anchor_graphic_%02x_%d", c, i)] = "- &" + name + " v\n- *" + name + "\n"
		}
	}
	return cases
}
