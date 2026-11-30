// Command pgargusfixture writes the conformance fixtures with CNPG's own code.
// It is compiled inside a CNPG clone, see README.md.
package main

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"unicode/utf8"

	"github.com/cloudnative-pg/machinery/pkg/log"
	"github.com/go-logr/logr"
)

// maxFileSize is the size above which a file has to be split.
const maxFileSize = 5_000_000

// file is one generated file. Its records are sorted by key, which must be
// unique.
type file struct {
	name    string
	records []record
}

type record interface{ key() string }

func main() {
	// CNPG logs every dropped sample.
	log.SetLogger(logr.Discard())

	var err error
	switch {
	case len(os.Args) > 1 && os.Args[1] == "generate":
		err = generateCommand(os.Args[2:])
	case len(os.Args) > 1 && os.Args[1] == "record":
		err = recordCommand(os.Args[2:])
	default:
		err = errors.New("usage: pgargusfixture generate|record FLAGS")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgargusfixture:", err)
		os.Exit(1)
	}
}

func generateCommand(args []string) error {
	flags := flag.NewFlagSet("generate", flag.ContinueOnError)
	cnpg := flags.String("cnpg", "", "directory of the CNPG clone")
	suite := flags.String("suite", "", "directory of the YAML test suite clone")
	recorded := flags.String("recorded", "", "directory of the recorded result sets")
	out := flags.String("out", "", "output directory")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("flags: %w", err)
	}
	return run(*cnpg, *suite, *recorded, *out)
}

func run(cnpg, suite, recorded, out string) error {
	documents, err := collectDocuments(cnpg, suite)
	if err != nil {
		return fmt.Errorf("collect the documents: %w", err)
	}
	samples, err := collectSamples(documents)
	if err != nil {
		return fmt.Errorf("collect the samples: %w", err)
	}
	replayed, err := recordedSamples(recorded, documents)
	if err != nil {
		return fmt.Errorf("replay the recorded files: %w", err)
	}
	samples = append(samples, replayed...)

	sampleRecords, err := sampleRecords(samples)
	if err != nil {
		return fmt.Errorf("run the samples: %w", err)
	}
	pathMatch, err := pathMatchRecords()
	if err != nil {
		return fmt.Errorf("pathmatch.json: %w", err)
	}
	files := []file{
		{"yaml.json", yamlRecords(documents)},
		{"semver.json", semverRecords()},
		{"pathmatch.json", pathMatch},
		{"gotext.json", goTextRecords()},
		{"samples.json", sampleRecords},
	}
	for _, f := range files {
		if err := f.write(out); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
	}
	return nil
}

// write writes a JSON array with one record per line.
func (f file) write(dir string) error {
	slices.SortFunc(f.records, func(a, b record) int { return cmp.Compare(a.key(), b.key()) })
	var b bytes.Buffer
	b.WriteString("[\n")
	for i, r := range f.records {
		if i > 0 {
			if f.records[i-1].key() == r.key() {
				return fmt.Errorf("two records with the key %q", r.key())
			}
			b.WriteString(",\n")
		}
		line, err := marshal(r)
		if err != nil {
			return fmt.Errorf("record %q: %w", r.key(), err)
		}
		b.WriteString("  ")
		b.Write(line)
	}
	b.WriteString("\n]\n")
	if b.Len() > maxFileSize {
		return fmt.Errorf("%d bytes, split the file", b.Len())
	}
	return os.WriteFile(filepath.Join(dir, f.name), b.Bytes(), 0o644)
}

func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return nil, fmt.Errorf("encode %T: %w", v, err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// text is a string that JSON may not be able to hold: one that is not valid
// UTF-8 is written as {"base64": "..."}, never with replacement characters.
type text string

func (t text) MarshalJSON() ([]byte, error) {
	if utf8.ValidString(string(t)) {
		return marshal(string(t))
	}
	return marshal(map[string][]byte{"base64": []byte(t)})
}

func texts(in []string) []text {
	out := make([]text, len(in))
	for i, s := range in {
		out[i] = text(s)
	}
	return out
}

func base64Of(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// bits is a float64 written as its IEEE 754 bits in hex.
type bits float64

func (f bits) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, `"%016x"`, math.Float64bits(float64(f))), nil
}
