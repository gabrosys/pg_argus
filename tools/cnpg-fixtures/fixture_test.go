package main

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// pathmatch.json has one row for a malformed pattern: path.Match has to report
// it for every name.
func TestEveryMalformedPatternIsReportedForEveryName(t *testing.T) {
	t.Parallel()
	records, err := pathMatchRecords()
	if err != nil {
		t.Fatal(err)
	}
	bad := 0
	for _, r := range records {
		row, ok := r.(pathMatchRecord)
		if !ok {
			t.Fatalf("the record %s is %T", r.key(), r)
		}
		if !row.BadPattern {
			continue
		}
		bad++
		if row.Name != "" || row.Matched {
			t.Errorf("pattern %q: the row of a malformed pattern is %+v", row.Pattern, row)
		}
		for _, n := range pathNames {
			if _, err := path.Match(string(row.Pattern), n); err == nil {
				t.Errorf("pattern %q is well formed for the name %q", row.Pattern, n)
			}
		}
	}
	if bad != 33 {
		t.Errorf("%d malformed patterns, expected 33", bad)
	}
}

// The scalars that three places of yaml.json no longer get, and cache_seconds,
// decode as in a place that gets them all: each has the outcome of the same
// scalar there, or the outcome of a scalar that the place still gets.
func TestFewerScalarsLoseNoOutcome(t *testing.T) {
	t.Parallel()
	places := map[string]scalarPlace{}
	for _, p := range scalarPlaces {
		places[p.name] = scalarPlace{p.format, p.scalars}
	}
	for _, c := range []struct{ place, reference string }{
		{"mapping_key", "query_key"},
		{"target_databases_element", "query"},
		{"unknown_key", "query_key"},
		{"cache_seconds", "query"},
	} {
		t.Run(c.place, func(t *testing.T) {
			t.Parallel()
			p, ref := places[c.place], places[c.reference]
			if len(ref.scalars) != len(scalars) {
				t.Fatalf("%s does not get all scalars", c.reference)
			}
			inPlace, inRef := outcomesOf(c.place, p.format, scalars), outcomesOf(c.reference, ref.format, scalars)
			kept, keptCoarse := map[string]bool{}, map[string]bool{}
			for _, s := range p.scalars {
				kept[inPlace[s].class(true)] = true
				keptCoarse[inPlace[s].class(false)] = true
			}
			dropped := 0
			for _, s := range scalars {
				if slices.Contains(p.scalars, s) {
					continue
				}
				dropped++
				o, r := inPlace[s], inRef[s]
				switch {
				case o.same(r, c.place):
				case kept[o.class(true)]:
				// The scalar reads as in the reference place, and its CNPG
				// outcome is one of a scalar that the place still gets.
				case o.treeError == "" && o.tree == r.tree && keptCoarse[o.class(false)]:
				default:
					t.Errorf("%q: %+v is in no kept document", s, o)
				}
			}
			if dropped == 0 {
				t.Error("no scalar is dropped")
			}
		})
	}
}

type scalarPlace struct {
	format  string
	scalars []string
}

// outcome is what Go makes of a scalar in a place: the events of the scalar,
// the errors without their lines, and the kind of value CNPG reads.
type outcome struct {
	tree, shape, treeError, errors, value, kind string
}

var lineNumber = regexp.MustCompile(`line \d+`)
var quotedValue = regexp.MustCompile("`[^`]*`")

func outcomesOf(place, format string, values []string) map[string]outcome {
	records := make([]yamlRecord, len(values))
	for i, s := range values {
		records[i] = newYAMLRecord(document{name: place, input: fmt.Appendf(nil, format, s)})
	}
	// The events before and after the scalar are those of every document.
	var trees [][]string
	for _, r := range records {
		if r.TreeError == nil {
			trees = append(trees, eventTexts(r.Tree, true))
		}
	}
	prefix, suffix := commonEnds(trees)
	out := map[string]outcome{}
	for i, r := range records {
		var o outcome
		if r.TreeError != nil {
			o.treeError = lineNumber.ReplaceAllString(string(*r.TreeError), "line N")
		} else {
			events := eventTexts(r.Tree, true)[prefix : len(r.Tree)-suffix]
			o.tree = fmt.Sprint(events)
			o.shape = fmt.Sprint(eventTexts(r.Tree, false)[prefix : len(r.Tree)-suffix])
		}
		if r.DecodeErrors != nil {
			for _, e := range r.DecodeErrors {
				o.errors += lineNumber.ReplaceAllString(string(e), "line N") + "\n"
			}
		} else {
			o.value, o.kind = valueOf(place, r.Queries)
		}
		out[values[i]] = o
	}
	return out
}

// eventTexts are the events without their lines, with their values and
// anchors or without them.
func eventTexts(events []event, values bool) []string {
	out := make([]string, len(events))
	for i, e := range events {
		value := e.Value
		e.Line, e.Value = 0, nil
		if !values {
			e.Anchor = ""
		}
		out[i] = fmt.Sprintf("%+v", e)
		if values && value != nil {
			out[i] += " " + fmt.Sprintf("%q", string(*value))
		}
	}
	return out
}

func commonEnds(trees [][]string) (prefix, suffix int) {
	shortest := len(trees[0])
	for _, t := range trees {
		shortest = min(shortest, len(t))
	}
	same := func(at func([]string) string) bool {
		for _, t := range trees[1:] {
			if at(t) != at(trees[0]) {
				return false
			}
		}
		return true
	}
	for prefix < shortest && same(func(t []string) string { return t[prefix] }) {
		prefix++
	}
	for prefix+suffix < shortest && same(func(t []string) string { return t[len(t)-1-suffix] }) {
		suffix++
	}
	return prefix, suffix
}

// valueOf is the value of the place that CNPG reads, and its kind.
func valueOf(place string, queries []query) (string, string) {
	if len(queries) == 0 {
		return "", "none"
	}
	q := queries[0]
	switch place {
	case "mapping_key":
		if len(q.Metrics) == 0 || len(q.Metrics[0]) == 0 || len(q.Metrics[0][0].Mapping) == 0 {
			return "", "none"
		}
		return fmt.Sprint(q.Metrics[0][0].Mapping[0][0]), "text"
	case "target_databases_element":
		if len(q.TargetDatabases) == 0 {
			return "", "none"
		}
		return string(q.TargetDatabases[0]), "text"
	case "query":
		return string(q.Query), "text"
	case "query_key":
		return string(q.Key), "text"
	case "cache_seconds":
		return fmt.Sprint(q.CacheSeconds), "number"
	}
	// An unknown key holds no value.
	return "", "accepted"
}

// same: the outcome of the scalar in the reference place. An unknown key
// holds no value.
func (o outcome) same(r outcome, place string) bool {
	switch place {
	case "unknown_key":
		return o.tree == r.tree && o.treeError == r.treeError && o.errors == r.errors
	case "cache_seconds":
		// An error before the value becomes a number does not depend on its type.
		return o.tree == r.tree && o.treeError == r.treeError && o.errors != "" &&
			o.errors == r.errors && !strings.Contains(o.errors, "uint64")
	}
	return o == r
}

// class is the outcome without the scalar's own text, with the tags of its
// events or without them.
func (o outcome) class(tags bool) string {
	shape := ""
	if tags {
		shape = o.shape
	}
	return fmt.Sprint(o.treeError != "", shape, quotedValue.ReplaceAllString(o.errors, "`v`"), o.kind)
}
