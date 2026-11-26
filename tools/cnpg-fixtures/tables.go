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

// pathPatterns are matched against each of pathNames.
var pathPatterns = []string{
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

var pathNames = []string{
	"", "a", "b", "c", "A", "ab", "ac", "abc", "ABC", "abcd", "aabc", "abbc", "bc", "a/b", "/", "a/", "/a",
	"a/b/c", "axb", "axbxcxdxexxx/f", "app_1", "app_a", "app_10", "template0", "template1", "postgres",
	"-", "a-c", "x", "]", "]a", "[", "^", "\\", "*", "?", "a*", "a*b", "a?c", "a[", "a\\b", "é", "aé",
	"α", "日本", "日", "😁", "a\nb", "a\n", " ", "a b", "'a'", "%", "_", "a\x00", "\x00", "aaaaaaaaab",
	"aaaaaaaaaa", "test.sql", "cnpg_backends_total",
}

func pathMatchRecords() ([]record, error) {
	return pathMatches(pathPatterns, pathNames)
}

// pathMatches gives a row per pattern and name, and one row with an empty name
// for a malformed pattern: it fails when path.Match does not report such a
// pattern for every name.
func pathMatches(patterns, names []string) ([]record, error) {
	var records []record
	for _, p := range patterns {
		bad := 0
		var rows []record
		for _, n := range names {
			matched, err := path.Match(p, n)
			if err != nil {
				bad++
			}
			rows = append(rows, pathMatchRecord{text(p), text(n), matched, err != nil})
		}
		switch bad {
		case 0:
			records = append(records, rows...)
		case len(names):
			records = append(records, pathMatchRecord{Pattern: text(p), BadPattern: true})
		default:
			return nil, fmt.Errorf("pattern %q is malformed for %d of %d names", p, bad, len(names))
		}
	}
	return records, nil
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
	// Hexadecimal ties, subnormals and exponents out of range.
	"0x1.00000000000008p0", "0x1.00000000000018p0", "0x1.000000000000081p0",
	"0x1.0000000000000800000000000000001p0", "0x1.00000000000008000000000000000p0", "0x3p-1075",
	"0x1.0000000000001p-1075", "-0x0p0", "0x1p99999999999", "0x0p99999999999",
	// Underscores and odd input.
	"1.5_5", "+1_0", "1_.5", "1._5", "1_e5", "1e_5", "1e5_", "0x1p_0", "+", "-", "e", "0xp", "0x.p0",
	"\x00", "∞",
	// Decimals of 20 to 800 digits.
	"3621299722003322453832364e-19",
	"6622415499095145475277204056086569070293e-28",
	"4758584719540613589525481454212472019860395476200753292612652064279287757447621682752174888515904584e-64",
	"5452907845474855456527558282357416299864984032979232073202152738067569193350564618508941488594526698572296973291506159982596663747662994474605474270197340260788437037424479789102448594807559200487183066997676347140694742278758269801341105616701139124722926219308161409916920615977550242984889341834482357622051901189736775180860263117329653459566254658099326110023307750674965771322156728414243070555e-392",
	"17721547320309319654275417232309640707620088951137170307600467400328638315118291390785769682047381247146522817316934073034511656804290720064168251422475401880010256490386253550299214892276615573796270287790126030093756733434885355309765223760126143577891360189992605094868786798082659083441015996404310145998378113586606628395651853134449121623199866367893464195260214989926359151072815376397103211525919752891511335527136876019520765174017535624719146518603634124187628631752102500487681033707814978002686999030666602524361536634275401271160623075972731590026142553248814116545789739240806237000363893408306508477115984996642917038961848562751709939700115255447214404623497292905810709700961689799381191017488141644744058776234593712516798623272879502649788383268454913465847111511492086254165141456e-769",
	"21412018617613609841855176123198118661448760382623581240747898442477691293717323217497271494508813059977894950428646524300724646975885902970877503807132283616634033918569431589870480260703312777748109979999307831531851236006043662163326726047834136687335940382519652420826108751725009574975986266870374181873195115625504181107873742649791834194164612561535175175070934447885881897639661217504569912072409190114446306742588967970257591174551667422875422606543926987146033637980184155952003704783035535700131413119554624416237047308369147040721135539700958655439472099330941333693423219999737441929781597804082924647995237883190724803424641541930934674176726780699038458256992639990436778277779335321177802079210167210568853278785095070338444337197735643560512354353418741884021174283552066601486110548e-766",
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
	for _, b := range tieFloats {
		out = append(out, math.Float64frombits(b))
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

// tieFloats are values whose two shortest decimal candidates are equally near,
// such as 982318492793036.25: %v takes the one with the even last digit.
var tieFloats = []uint64{
	0x430beb4ec68dc662, 0x43070e5841549932, 0x4276e6371b95b280, 0x42e53e0e6e886434,
	0x43110e17690620a1, 0x42688b269dcc2500, 0x431f41d8a89ed45d, 0x430222f3aa1ee4da,
	0x4307a271e02a7532, 0x42d53afb74caa9c8, 0x430abb8e6b07355a, 0x426048b8070d4500,
	0x42636c9439d54500, 0x42b1160b25f1c850, 0x427758c45a1de280, 0x42a17d55315e56a0,
	0x42b9e0441729fb10, 0x430a6d0fdcdbbad2, 0x42d3f9ea8ec4c3e8, 0x42a1ce6ea7bf5c20,
	0x4307c313ab4f5442, 0x42688862c69e8500, 0x42b3701e2a7b2d10, 0x430859706612bc1a,
	0x430421bf847159ba, 0x426cbcfc1dc3a500, 0x430511b3b2f1d162, 0x42edd0ad4141f884,
	0x42eb6bce8b2166e4, 0x4303d797bb9dd3fa, 0x428b3f06e463c940, 0x42d55fa887c581c8,
	0x4262ec5bdc448500, 0x4307fae35e1d3afa, 0x430c2a3b6549d742, 0x42747a5240be6280,
	0x42d3a4ca54b42448, 0x4260f1d2055f6500, 0x4318c6d52f8eec01, 0x42e03cdd2f3e5ad4,
	0x430511655308eb32, 0x43096212161295c2, 0x42d26fea5dae4948, 0x42de0a73848f4728,
	0x43167a6944b706f1, 0x4306addca5ad92ca, 0x42ad12134671ce20, 0x42d0a96284928408,
	0x430a042a82132172, 0x42bd9b18ee197350, 0x42881897d6078140, 0x42bf5120ae19f750,
	0x427acef2701b6280, 0x4312352ca3888c49, 0x42625682b7cc2500, 0x42bab97430050f50,
	0x4261d806a4eac500, 0x43056b9c71079fea, 0x4306db2a3c40319a, 0x430069455046c02a,
	0x43140aba6129f8dd, 0x43095664bd67a82a, 0x426528b06ca06500, 0x42d141cac3001ee8,
	0x42b75c495d513950, 0x42bfd057f5fc3c50, 0x42b523a0f169d050, 0x42d614746ae9c688,
	0x42e893f609a14034, 0x426b2f795698c500, 0x43160164733dd2ed, 0x431afa96fc368135,
	0x431f9bece9a04dc1, 0x42d3643749488b48, 0x431296119a5a03ed, 0x43183b39df359cbd,
	0x431c0dcc33f80669, 0x42a0e74323d25e20, 0x430bbd849ff8c8b2, 0x4317f8bd248f07a1,
	0x42bc07d750b52e10, 0x42605d17b5638500, 0x42d675f0bacdfd88, 0x42d3bbf9f036f328,
	0x430a68f2edf11242, 0x42d1dc726d8c97a8, 0x427d6ca18f9dd280, 0x4300a925bd75cea2,
	0x42d3bb7c4e5fca88, 0x42be4d02a54bd650, 0x42b641beb66dc950, 0x4310b861ed6b5a21,
	0x4270fceb6e760280, 0x42d4c987ec041f88, 0x42605dd5499be500, 0x4304a1e36cdbbfba,
	0x42b7c6bca5313150, 0x42a1af6a696bfaa0, 0x4267bb2c3bbd0500, 0x4306f6818934a4b2,
	0x430886659c24ec42, 0x42e57d30d8934ff4, 0x42e041a8125baf94, 0x42d43e8f4b5957e8,
	0x4301a1b2eb836842, 0x4268b224c880c500, 0x42bedf70ec43e310, 0x4282b2dbfc545940,
	0x430480d514f066da, 0x42b372256a52e510, 0x42d68064bfec36a8, 0x426a9af60223e500,
	0x42782e886bc8f280, 0x42d041ff56999888, 0x430b865a0001eb12, 0x42d072f03dc30a28,
	0x430331d92eaa975a, 0x42d1c6999aff7468, 0x42a9e40ba37516a0, 0x426a4786a870a500,
	0x430866b48c73dfda, 0x42d0c3dfb2de6608, 0x42741b62e10d0280, 0x42a03c15f44444a0,
	0x42d5282c682f1048, 0x42b2695147a08c50, 0x4308c7c5d5b2d7c2, 0x42d0e64793c23528,
	0x42a5a308c32be0a0, 0x42d282ad6f081628, 0x42d4ef4960ed8828, 0x43150c28b0e71aa1,
	0x431504c8f9b0a2a1, 0x42ee82e024c69114, 0x4312878edc091ce5, 0x43162f94acc3ea99,
	0x4263a29d7415a500, 0x43077b1d5e3a9492, 0x4303fdd0c1f7f55a, 0x42887774445ec940,
	0x42b212b14c4ae050, 0x426ab64f8f9ea500, 0x42d12794b51c9a88, 0x42686205739a4500,
	0x43096e785705cb02, 0x4263b37ffd4d0500, 0x431a1d1169cd3a2d, 0x42655ceb9dd4e500,
	0x428fc9270039a140, 0x42ae822cf9ed3aa0, 0x42d30166f3f9d988, 0x42d5c43e238c68e8,
	0x42d558fcc2d63728, 0x426d110740450500, 0x43064b97a7c7312a, 0x4267c443be5e6500,
	0x4307eb658597c442, 0x4306465556acdf32, 0x42d28f25bbda7d48, 0x428dfbd5af5c2140,
	0x42a1b26371eea0a0, 0x42a08d245a485a20, 0x42d666e7e04fa528, 0x42a1bbad7edd2820,
	0x42a1cf9b7d8f3a20, 0x4313f3a8fad46b4d, 0x42bf39189e79ef50, 0x42a09c1c0430c8a0,
	0x42608b75434a8500, 0x4305b9dc4405950a, 0x426c766b2f2d2500, 0x43058cfa84caadba,
	0x431e542c4447fa0d, 0x42bf80f348047210, 0x42d090d4a8e87448, 0x4313b93917c5c689,
	0x42d4e15ac21b51e8, 0x42e8f03c874bb064, 0x426486e471212500, 0x43097860571f33a2,
	0x4300cce05f988a92, 0x4310207d2c145c1d, 0x43082fe9282d86ea, 0x42d20baf03357128,
	0x42b9106c4c3f2b50, 0x4262d999a48ba500, 0x4303dfb6150a5c4a, 0x4306ef5170dbf0b2,
	0x42ed96679168a5a4, 0x431b91e17128d955, 0x43064e0700a0e982, 0x431bdd808c2c1711,
	0x42658bef96768500, 0x43022f429be548a2, 0x42d30c406890dd48, 0x428d0f17ac758940,
	0x4307bd582e160cfa, 0x42dd99755ebd7da8, 0x42d5d2603b058448, 0x42e4c30e7148bfd4,
	0x4306baa6a9a715b2, 0x42ee3f93d6d2af54, 0x42e049d59875f054, 0x4263fb9b213bc500,
	0x42b016396deeeb10, 0x42b079147257c710, 0x42809b75031be940, 0x4307398fc25bcfda,
	0x42d15f6f035b1448, 0x42a05abe960f5ea0, 0x430b2b1f9cf8240a, 0x42d9ca9063e307c8,
	0x426c3078e848e500, 0x42df0b2dcf944b48, 0x43191f626f98c3c1, 0x42d6093cf2527cc8,
	0x430ae1da1a56bc2a, 0x43052484615a30f2, 0x430148ce9449ff2a, 0x4266ccd7e73d0500,
	0x4317d946c9bdba81, 0x42e536b1269afaa4, 0x42ae9937fc98fa20, 0x426b487e62192500,
	0x43035c2aeb68afc2, 0x42d5b05280dd3188, 0x42ea61621410a114, 0x430ad91cbba9cbd2,
	0x42d4108d7131aa68, 0x4279ed90db783280, 0x426cac5de4110500, 0x42d1bf87ed6063a8,
	0x4264a3b390b0a500, 0x42ee6c111192a694, 0x428d86c0a97c5140, 0x42a04754fe3d7620,
	0x430e3de0223efa32, 0x42d595231860b448, 0x42a0f05976548e20, 0x42d69aa8460c7428,
}
