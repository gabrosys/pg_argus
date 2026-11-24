package main

import (
	"database/sql/driver"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/Masterminds/semver/v3"
)

// Version ranges.

type semverRecord struct {
	Constraint text            `json:"constraint"`
	OK         bool            `json:"ok"`
	Check      map[string]bool `json:"check"`
}

func (r semverRecord) key() string { return string(r.Constraint) }

var serverVersions = []string{"0.0.0", "11.0.0", "16.0.16", "17.0.12", "18.0.7", "19.0.0"}

func semverRecords() []record {
	constraints := []string{
		// The usual forms.
		">=17", ">=17.0.0", ">= 17.0.0", ">=17.0.0 <19.0.0", ">=17.0.0, <19.0.0", ">=17,<19",
		">=16 , <18", "<12 || >=17", "<12||>=17", "16 || 17 || 18", "16 17", "16,17",
		">=17 <18 || >=18.0.7", "!=17", "!=17.0.12", "!=18 !=19", "=18.0.7", "18.0.7", "18.0.8",
		// White space and empty parts.
		"", " ", "\t", "\n", "  >=17  ", "\t>=17\n", ">=\t17", ">=\n17", ">=17 ", " >=17",
		">=17,", ",>=17", ">=17,,<19", ">=17 , , <19", "||", ">=17||", "||>=17", ">=17 || ", " || ",
		">=17 | <12", "|", ">=17 || || <12", ">=17 && <19", ">=17 and <19",
		// Hyphen ranges.
		"16 - 18", "16-18", "16 -18", "16- 18", "16.0.16 - 18.0.7", "16 - 18.0.7", "16.x - 18.x",
		"16 - 18 || 19", "16 - 17 || 18 - 19", "16 - 17, 17 - 18", "16  -  18", " 16 - 18 ", "x - 18",
		"16 - x", "18 - 16", "11 - 16 17 - 18", "16 - 18 - 19", ">=16 - 18", "v16 - v18",
		"16.0.0-a - 18.0.0-b",
		// Operators that do not exist or are repeated.
		"==17", ">>17", "<>17", "=!17", "=<=17", "~~17", "^^17", "~=17", "=~17", "><17", "!17", "!",
		">", ">=", "^", "~", "=", "> =17", "! =17", "~ >17", "> 17 <", "@17", "17>",
		// Version syntax.
		"v17", "V17", ">=v17.0.0", "vv17", "17.", ".17", "17..0", "17.0.", "17.0.0.", "17.0.0.0",
		"1.2.3.4", "017", "17.00.0", "17.0.012", "17.01", "00.0.0", "-17", "+17", "17 .0", "17. 0",
		"one", "latest", "17a", "17.a", "17.0.a", "17_0", "1,2,3", "17.0x", "٣", "１７", "17é", ">=17\x00",
		// Wildcards.
		"*", "x", "X", "x.x", "x.x.x", "*.*.*", "17.x", "17.X", "17.*", "17.0.x", "17.0.*", "17.x.x",
		"17.x.12", "x.0.12", "*.1", "x.17", "xx", "17.xx", "1x", "17.0.1x", "|", "17.|", "||.1", "x|x",
		"*17", "17*", "**", "17.0.12|", "1|7", ">=x", "<x", ">x", "<=x", "!=x", "!=*", "~x", "^x", "=x",
		">*", "<*", "~>x", "=>x", "=<x", "x-beta", "x.x-beta", "17.x-beta", ">=17.x-0",
		// Prerelease and build.
		">=17-0", ">=17.0-0", ">=17.0.0-0", ">=17.0.0-beta1", ">17.0.12-rc1", "<17.0.12-rc1",
		"=17.0.12-rc1", "!=17.0.12-rc1", "17.0.12-rc1", "~17.0.12-rc1", "^17.0.12-rc1", "<=17.0.12-rc1",
		">=17.0.0-", "17-", "17.0.0-01", "17.0.0-a.01", "17.0.0-a..b", "17.0.0-a.b.c", "17.0.0--",
		"17.0.0-a_b", "18.0.7+build", "=18.0.7+build.1", ">=18.0.7+build", "18.0.7+", "18.0.7+a+b",
		"18.0.7-rc1+build", "18+build", "18.0+build", ">=17.0.0-beta1 <18 || >=19",
		"18.0.7-0 || 18.0.7", "!=18.0-rc1", "!=18-rc1", "18.0-rc1", "~18.0-rc1", "~18-rc1", "^0-rc1",
		// Zero.
		"0", "0.0", "0.0.0", "^0", "^0.0", "^0.0.0", "^0.0.1", "^0.1", "^0.1.0", "~0", "~0.0", "~0.0.0",
		"~0.0.1", ">0", ">=0", "<0", "<=0", "!=0", "!=0.0", "!=0.0.0", ">0.0", ">0.0.0", "<=0.0", "<=0.0.0",
		// Numbers.
		"18446744073709551615", "18446744073709551616", "<18446744073709551615.0.0",
		"<99999999999999999999", "18.0.18446744073709551616", "18.99999999999999999999.x",
		// Limits: 512 bytes and 32 groups.
		">=17" + strings.Repeat(" ", 508), ">=17" + strings.Repeat(" ", 509),
		strings.Repeat("17||", 31) + "18", strings.Repeat("17||", 32) + "18",
		strings.Repeat("16 - 17 ", 64), strings.Repeat("x", 512), strings.Repeat("1", 512),
	}
	operators := []string{"", "=", "!=", ">", "<", ">=", "=>", "<=", "=<", "~", "~>", "^"}
	versions := []string{
		"11", "16", "17", "18", "19", "20", "16.0", "17.0", "17.1", "18.0", "17.0.0", "17.0.12",
		"17.0.13", "18.0.6", "18.0.7", "18.0.8", "19.0.0", "17.x", "17.0.x", "17.x.x", "v18", "18.7",
	}
	for _, o := range operators {
		for _, v := range versions {
			constraints = append(constraints, o+v, o+" "+v)
		}
	}

	var records []record
	seen := map[string]bool{}
	for _, c := range constraints {
		if seen[c] {
			continue
		}
		seen[c] = true
		r := semverRecord{Constraint: text(c), Check: map[string]bool{}}
		if constraint, err := semver.NewConstraint(c); err == nil {
			r.OK = true
			for _, v := range serverVersions {
				r.Check[v] = constraint.Check(semver.MustParse(v))
			}
		}
		records = append(records, r)
	}
	return records
}

// Patterns.

type pathMatchRecord struct {
	Pattern    text `json:"pattern"`
	Name       text `json:"name"`
	Matched    bool `json:"matched"`
	BadPattern bool `json:"bad_pattern"`
}

func (r pathMatchRecord) key() string { return fmt.Sprintf("%q %q", r.Pattern, r.Name) }

func pathMatchRecords() []record {
	patterns := []string{
		"", "*", "**", "***", "?", "??", "*?", "?*", "a", "abc", "ABC", "a*", "*a", "*c", "a*c", "a**c",
		"a*b*c", "a?c", "a?", "?bc", "*b*", "app_*", "app_?", "app_[0-9]", "app_[0-9]*", "template[01]",
		"postgres", "/", "*/", "/*", "a/b", "a/*", "*/b", "a*/b", "a?b", "a[/]b", "a[^x]b", "a[^/]b",
		"*/*", "a*b?c*x", "a*b*c*d*e*/f", "[abc]", "[a-c]", "[c-a]", "[a-a]", "[^abc]", "[^a-c]", "[!abc]",
		"[^]", "[]", "[]a]", "[^]a]", "[a", "[a-", "[a-]", "[-a]", "[-]", "[a-b-c]", "[^-]", "[x-]", "[-x]",
		"[", "[^", "[^^]", "[^a^]", "[a^]", "[^bc", "a[", "a[b", "a[]", "ab[c]", "ab[b-d]", "ab[e-g]",
		"ab[^c]", "ab[^b-d]", "ab[^e-g]", "[a-ζ]*", "[é]", "[^é]", "[a-é]", "é", "é*", "?é", "日*", "[日本]",
		"\\", "a\\", "\\a", "\\*", "\\?", "\\[", "\\]", "\\\\", "a\\*", "a\\*b", "a\\?c", "[\\]a]", "[\\-x]",
		"[x\\-]", "[\\-]", "[\\^a]", "[\\", "[\\]", "[a\\", "[a-\\", "[\\a-\\c]", "[a\\-c]", "[\\\\]",
		"]", "a]", "]a", "^a", "a-c", "-", "*[", "*[a", "a*[", "a*[]", "a*[b-a]", "x*[", "*x[", "**[a-c]**",
		"*\\", "a*\\", "*a*a*a*b", "[[]", "[[a]", "[a[]", "[a][b][c]", "[a-c]?[c]", "*.sql", "cnpg_*_total",
		"a\nb", "a*\n", " ", "* ", "a b", "'a'", "%", "_", "a\x00", "[\x00]", "😀", "[😀-😂]", "[a-z0-9_]*",
	}
	names := []string{
		"", "a", "b", "c", "A", "ab", "ac", "abc", "ABC", "abcd", "aabc", "abbc", "bc", "a/b", "/", "a/", "/a",
		"a/b/c", "axb", "axbxcxdxexxx/f", "app_1", "app_a", "app_10", "template0", "template1", "postgres",
		"-", "a-c", "x", "]", "]a", "[", "^", "\\", "*", "?", "a*", "a*b", "a?c", "a[", "a\\b", "é", "aé",
		"α", "日本", "日", "😁", "a\nb", "a\n", " ", "a b", "'a'", "%", "_", "a\x00", "\x00", "aaaaaaaaab",
		"aaaaaaaaaa", "test.sql", "cnpg_backends_total",
	}
	var records []record
	for _, p := range patterns {
		for _, n := range names {
			matched, err := path.Match(p, n)
			records = append(records, pathMatchRecord{text(p), text(n), matched, err != nil})
		}
	}
	return records
}

// Numbers and text.

type goTextRecord struct {
	Func string `json:"func"`
	In   any    `json:"in"`
	OK   bool   `json:"ok"`
	Out  any    `json:"out"`

	id string
}

func (r goTextRecord) key() string { return r.Func + "\x00" + r.id }

func goTextRecords() []record {
	var records []record
	add := func(fn, id string, in any, err error, out any) {
		if err != nil {
			out = nil
		}
		records = append(records, goTextRecord{Func: fn, In: in, OK: err == nil, Out: out, id: id})
	}
	for _, s := range unique(numberTexts) {
		f, err := strconv.ParseFloat(s, 64)
		add("parse_float", s, text(s), err, bits(f))
		u, err := strconv.ParseUint(s, 10, 64)
		add("parse_uint", s, text(s), err, u)
	}
	for _, s := range unique(durationTexts) {
		d, err := time.ParseDuration(s)
		add("parse_duration", s, text(s), err, map[string]any{
			"nanos": int64(d),
			// As in the DURATION conversion of CNPG.
			"milliseconds": bits(float64(d / time.Millisecond)),
		})
	}
	for _, f := range formatFloats() {
		id := fmt.Sprintf("%016x", math.Float64bits(f))
		add("format_float", id, bits(f), nil, text(fmt.Sprintf("%v", f)))
	}
	for i, v := range boolValues {
		b, err := driver.Bool.ConvertValue(v)
		add("driver_bool", fmt.Sprintf("%03d", i), tagged(v), err, b)
	}
	return records
}

func unique(in []string) []string {
	var out []string
	seen := map[string]bool{}
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

var numberTexts = []string{
	"", " ", "0", "-0", "+0", "00", "1", "-1", "+1", "--1", "+-1", "42", "007", "1.", ".1", ".", "-.", "1.5",
	"1.50", "-1.5", "1,5", " 1", "1 ", "\t1", "1\n", "1 2", "1\x00", "1e", "1e+", "1e-", "e1", "1e3", "1E3",
	"1e+06", "1e-06", "1e+1.5", "1e400", "-1e400", "1e309", "1.7976931348623157e308",
	"1.7976931348623158e308", "1.7976931348623159e308", "1.797693134862315807e308", "1e308", "1e-323",
	"4.9e-324", "2.5e-324", "2.4703282292062327e-324", "2.4703282292062328e-324", "1e-400",
	"2.2250738585072011e-308", "2.2250738585072012e-308", "2.2250738585072014e-308", "0.1", "0.2", "0.3",
	"0.30000000000000004", "123456789012345678901234567890", "9007199254740993", "9007199254740992.5",
	"9007199254740991", "9223372036854775807", "9223372036854775808", "-9223372036854775808",
	"18446744073709551614", "18446744073709551615", "18446744073709551616", "99999999999999999999",
	"1e99999999999999999999", "1e-99999999999999999999", "0e99999999999999999999",
	"1" + strings.Repeat("0", 308), "1" + strings.Repeat("0", 309), "0." + strings.Repeat("0", 330) + "1",
	"1." + strings.Repeat("0", 800) + "1", strings.Repeat("9", 800), strings.Repeat("0", 800) + "1",
	"1.00000000000000011102230246251565404236316680908203125",
	"1.00000000000000011102230246251565404236316680908203124",
	"1.00000000000000011102230246251565404236316680908203126",
	"0x", "0x1", "0x10", "0x1p", "0x1p0", "0x1p-2", "0X1P+3", "0x1.8p1", "0x.8p1", "0x.p1", "0x1p1024",
	"0x1p-1074", "0x1p-1075", "0x1.8p-1075", "0x1.fffffffffffffp1023", "0x1.fffffffffffff8p1023",
	"0x1.fffffffffffff7p1023", "0xap1", "0xgp1", "0x1e3", "-0x1p-2", "0b1", "0o7", "0b101", "1p3",
	"1_000", "_1", "1_", "1__0", "0x_1p0", "0x1_0p0", "1_0.5", "1e1_0", "Infinity", "infinity",
	"INFINITY", "+Infinity", "-Infinity", "-infinity", "inf", "Inf", "INF", "iNf", "+inf", "-inf", "infi",
	"infinit", "infinityx", ".inf", "NaN", "nan", "NAN", "nAn", "+nan", "-nan", "nanx", "nan()", ".nan",
	"null", "NULL", "true", "t", "f", "abc", "1a", "a1", "1f", "1d", "0x1p-2 ", "$1", "1%", "1:30", "٣",
	"１", "−1", "1 ", "é", "\xff", "1\xff", "{1}", "1h", "2001-01-01",
}

var durationTexts = []string{
	"", " ", "0", "-0", "+0", "00", "1", "-1", "+1", "1h2m3.5s", "1h", "1m", "1s", "1ms", "1us", "1µs", "1μs",
	"1ns", "1d", "1w", "1H", "1S", "1h 2m", " 1s", "1s ", "1h-2m", "-1h2m", "+1h2m", "--1s", "+-1s", "-",
	"+", "s", ".s", ".5s", "5.s", "1.s", "-.5s", "1..5s", "1.5.5s", "1e3s", "1,5s", "1_000s", "0x1s",
	"0.9999999ms", "0.5ms", "1.9ms", "-1.9ms", "-0.5ms", "-1ns", "999999ns", "1000000ns", "-999999ns",
	"1.0000005ms", "1500us", "0s", "-0s", "0h0m0s", "1m1m", "1s1h", "3s2m1h", "1ms1s", "1.5h", "1.5m",
	"0.000000001s", "0.0000000001s", "1.00000000000000000001s", "0.1ns", "0.9ns", "0.5us",
	"9223372036854775807ns", "9223372036854775808ns", "-9223372036854775808ns", "-9223372036854775809ns",
	"9223372036854775.807us", "9223372036854775.808us", "9223372036854ms", "9223372036855ms",
	"9223372036s", "9223372037s", "153722867m", "153722868m", "2562047h", "2562048h",
	"2562047h47m16.854775807s", "2562047h47m16.854775808s", "-2562047h47m16.854775807s",
	"-2562047h47m16.854775808s", "-2562047h47m16.854775809s", "9223372036854775807s",
	"18446744073709551616ns", "99999999999999999999ns", "100000000000000000000000000000s",
	"0." + strings.Repeat("3", 60) + "s", strings.Repeat("0", 60) + "1s", "1" + strings.Repeat("s", 2),
	"9007199254740993ms", "1sec", "1min", "1 s", "1\x00s", "01:02:03", "1 day", "P1D", "PT1H", "inf",
	"NaN", "1m30", "30m1", "1hh", "1µ", "1µ", "١s", "1é", "1\xff", "\xff", "-1s-1s", "1h+1m",
}

// boolValues are the values that a predicate query may return. NULL is not
// listed, because database/sql does not convert it.
var boolValues = []any{
	true, false, int64(0), int64(1), int64(2), int64(-1), int64(math.MaxInt64), 0.0, 1.0, 1.5, math.NaN(),
	"", "0", "1", "2", "-1", "+1", "01", "1.0", "t", "T", "f", "F", "true", "TRUE", "True", "tRUE", "trUe",
	"false", "FALSE", "False", "fALSE", "yes", "no", "on", "off", "y", "n", " true", "true ", "true\n", "null",
	[]byte(""), []byte("0"), []byte("1"), []byte("t"), []byte("f"), []byte("true"), []byte("False"),
	[]byte("yes"), []byte("\xff"), "\xff", time.Unix(0, 0).UTC(), time.Unix(1, 0).UTC(),
}

func formatFloats() []float64 {
	out := []float64{
		0, math.Copysign(0, -1), 1, -1, 1.5, -1.5, 0.1, 0.2, 0.30000000000000004, 1.0 / 3, 2.0 / 3, 10, 100, 1000,
		99999, 100000, 999999, 1e6, 1234567, 12345678, 123456789, 1e7, 1.5e6, 1e15, 1e16, 1e17, 1e18,
		1e20, 1.5e20, 123456789012345680000, 999999999999999900000, 1e21, 1e22, 1.5e21, 1e23, 1e100, 1e308, 1e-1, 1e-3, 1e-4,
		0.00012345, 0.00009999, 1e-5, 1.5e-5, 1e-6, 1e-7, 1e-10, 1e-100, 1e-308, 5e-324, 1.5e-323,
		math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64, 2.2250738585072014e-308,
		2.225073858507201e-308, 1 << 53, 1<<53 - 1, 1<<53 + 2, 1 << 62, 1 << 63, 1 << 64, -(1 << 63),
		math.MaxInt32, math.MaxUint32, math.Pi, math.E, 1700000000, 1700000000.123456, 1.7e9, 100.5, 1e5,
		math.Inf(1), math.Inf(-1), math.NaN(),
	}
	for e := -30; e <= 30; e++ {
		p := math.Pow10(e)
		out = append(out, p, 9.5*p, -1.2345678901234567*p)
	}
	// Any bit pattern, from a fixed sequence (splitmix64).
	var state uint64
	for range 200 {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
		z = (z ^ z>>27) * 0x94d049bb133111eb
		out = append(out, math.Float64frombits(z^z>>31))
	}
	seen := map[uint64]bool{}
	var distinct []float64
	for _, f := range out {
		if b := math.Float64bits(f); !seen[b] {
			seen[b] = true
			distinct = append(distinct, f)
		}
	}
	return distinct
}
