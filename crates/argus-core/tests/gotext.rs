//! Tests of Go's number and text rules (design sections 6.1 and 6.3) against
//! `strconv`, `time.ParseDuration`, `fmt` and `database/sql/driver`.
//!
//! Integration tests use only the public API and read the generated fixtures
//! of `tests/fixtures`. The crate denies `unwrap`, `expect`, `panic` and
//! indexing in library code; a test that fails by panicking needs them, so
//! each test file opens with these allows.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use argus_core::gotext::{format_float, parse_bool, parse_duration_ms, parse_float, parse_uint};
use serde_json::Value;

const GOTEXT: &str = include_str!("fixtures/gotext.json");

fn rows_of(func: &str) -> Vec<Value> {
    let rows: Value = serde_json::from_str(GOTEXT).unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .filter(|r| r["func"] == func)
        .cloned()
        .collect()
}

fn bits(hex: &str) -> u64 {
    u64::from_str_radix(hex, 16).unwrap()
}

/// Compares floats by bits; any NaN equals any NaN.
fn same_float(got: f64, want: u64) -> bool {
    let want = f64::from_bits(want);
    if want.is_nan() {
        got.is_nan()
    } else {
        got.to_bits() == want.to_bits()
    }
}

/// The input text of a row, or `None` for text that is not valid UTF-8
/// (written as `{"base64": ...}`), which a `&str` cannot hold.
fn text(input: &Value) -> Option<&str> {
    input.as_str()
}

#[test]
fn parse_float_matches_go() {
    let rows = rows_of("parse_float");
    assert_eq!(rows.len(), 162);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_float(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            let want = bits(row["out"].as_str().unwrap());
            let got = got.unwrap_or_else(|| panic!("{s:?} must parse"));
            assert!(
                same_float(got, want),
                "{s:?}: got {:016x}, want {want:016x}",
                got.to_bits()
            );
        } else {
            refused += 1;
            assert!(got.is_none(), "{s:?} must be refused, got {got:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (88, 72, 2));
}

#[test]
fn parse_float_named_cases() {
    assert_eq!(parse_float("1e400"), None);
    assert_eq!(parse_float("-1e400"), None);
    assert_eq!(parse_float("0x1p-2"), Some(0.25));
    assert_eq!(parse_float("Infinity"), Some(f64::INFINITY));
    assert_eq!(parse_float("-inf"), Some(f64::NEG_INFINITY));
    assert!(parse_float("nan").unwrap().is_nan());
    assert_eq!(parse_float("+nan"), None);
    assert_eq!(parse_float("1_000"), Some(1000.0));
    assert_eq!(parse_float("1_"), None);
    assert_eq!(parse_float("1e+06"), Some(1_000_000.0));
    assert!(parse_float("-0").unwrap().is_sign_negative());
    assert_eq!(parse_float("1e-400"), Some(0.0));
}

#[test]
fn parse_float_hex_rounds_to_even() {
    let b = |s: &str| parse_float(s).map(f64::to_bits);
    // Half an ulp above 1.0: ties to the even neighbour.
    assert_eq!(b("0x1.00000000000008p0"), Some(0x3ff0_0000_0000_0000));
    assert_eq!(b("0x1.00000000000018p0"), Some(0x3ff0_0000_0000_0002));
    // Above the tie, and a lone digit far down that breaks it.
    assert_eq!(b("0x1.000000000000081p0"), Some(0x3ff0_0000_0000_0001));
    assert_eq!(
        b("0x1.0000000000000800000000000000001p0"),
        Some(0x3ff0_0000_0000_0001)
    );
    assert_eq!(
        b("0x1.00000000000008000000000000000p0"),
        Some(0x3ff0_0000_0000_0000)
    );
    // Subnormals: the smallest is 2^-1074.
    assert_eq!(b("0x1p-1074"), Some(1));
    assert_eq!(b("0x1p-1075"), Some(0));
    assert_eq!(b("0x3p-1075"), Some(2));
    assert_eq!(b("0x1.8p-1075"), Some(1));
    assert_eq!(b("0x1.0000000000001p-1075"), Some(1));
    // Largest finite value, and the tie above it.
    assert_eq!(b("0x1.fffffffffffffp1023"), Some(0x7fef_ffff_ffff_ffff));
    assert_eq!(b("0x1.fffffffffffff8p1023"), None);
    assert_eq!(b("0x1p1024"), None);
    assert_eq!(b("-0x0p0"), Some(0x8000_0000_0000_0000));
    assert_eq!(b("0x1p99999999999"), None);
    assert_eq!(b("0x0p99999999999"), Some(0));
}

#[test]
fn parse_float_underscores_follow_go() {
    for s in [
        "1_0", "1_0.5", "1.5_5", "1e1_0", "0x_1p0", "0x1_0p0", "+1_0",
    ] {
        assert!(parse_float(s).is_some(), "{s:?}");
    }
    for s in [
        "_1", "1_", "1__0", "1_.5", "1._5", "1_e5", "1e_5", "1e5_", "0x1p_0",
    ] {
        assert!(parse_float(s).is_none(), "{s:?}");
    }
}

#[test]
fn parse_float_never_panics_on_odd_input() {
    for s in [
        "+", "-", ".", "e", "0x", "0xp", "0x.p0", "1e", "1e+", "\u{0}", "∞",
    ] {
        assert_eq!(parse_float(s), None, "{s:?}");
    }
}

#[test]
fn parse_uint_matches_go() {
    let rows = rows_of("parse_uint");
    assert_eq!(rows.len(), 162);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_uint(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            assert_eq!(got, Some(row["out"].as_u64().unwrap()), "{s:?}");
        } else {
            refused += 1;
            assert_eq!(got, None, "{s:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (12, 148, 2));
}

#[test]
fn format_float_matches_go() {
    let rows = rows_of("format_float");
    assert_eq!(rows.len(), 432);
    for row in &rows {
        let v = f64::from_bits(bits(row["in"].as_str().unwrap()));
        assert!(row["ok"].as_bool().unwrap());
        assert_eq!(format_float(v), row["out"].as_str().unwrap());
    }
}

#[test]
fn format_float_named_cases() {
    assert_eq!(format_float(1_000_000.0), "1e+06");
    assert_eq!(format_float(100_000.0), "100000");
    assert_eq!(format_float(0.0001), "0.0001");
    assert_eq!(format_float(0.00001), "1e-05");
    assert_eq!(format_float(f64::NAN), "NaN");
    assert_eq!(format_float(f64::INFINITY), "+Inf");
    assert_eq!(format_float(f64::NEG_INFINITY), "-Inf");
    assert_eq!(format_float(-0.0), "-0");
    assert_eq!(format_float(5e-324), "5e-324");
    assert_eq!(format_float(f64::MAX), "1.7976931348623157e+308");
}

#[test]
fn parse_duration_matches_go() {
    let rows = rows_of("parse_duration");
    assert_eq!(rows.len(), 117);
    let (mut ok_rows, mut refused, mut skipped) = (0, 0, 0);
    for row in &rows {
        let Some(s) = text(&row["in"]) else {
            skipped += 1;
            assert!(!row["ok"].as_bool().unwrap());
            continue;
        };
        let got = parse_duration_ms(s);
        if row["ok"].as_bool().unwrap() {
            ok_rows += 1;
            let want = bits(row["out"]["milliseconds"].as_str().unwrap());
            let got = got.unwrap_or_else(|| panic!("{s:?} must parse"));
            assert!(
                same_float(got, want),
                "{s:?}: got {:016x}, want {want:016x}",
                got.to_bits()
            );
        } else {
            refused += 1;
            assert_eq!(got, None, "{s:?}");
        }
    }
    assert_eq!((ok_rows, refused, skipped), (56, 59, 2));
}

#[test]
fn parse_duration_named_cases() {
    assert_eq!(parse_duration_ms("1h2m3.5s"), Some(3_723_500.0));
    assert_eq!(parse_duration_ms("1µs"), Some(0.0));
    assert_eq!(parse_duration_ms("1μs"), Some(0.0));
    assert_eq!(parse_duration_ms("-1"), None);
    assert_eq!(parse_duration_ms("0"), Some(0.0));
    assert_eq!(parse_duration_ms("-1.9ms"), Some(-1.0));
    assert!(parse_duration_ms("-0.5ms").unwrap().is_sign_positive());
    assert_eq!(
        parse_duration_ms("9223372036854775807ns"),
        Some(9_223_372_036_854.0)
    );
    assert_eq!(parse_duration_ms("9223372036854775808ns"), None);
    assert_eq!(
        parse_duration_ms("-9223372036854775808ns"),
        Some(-9_223_372_036_854.0)
    );
    assert_eq!(parse_duration_ms("-9223372036854775809ns"), None);
}

#[test]
fn parse_bool_matches_driver_bool() {
    let rows = rows_of("driver_bool");
    assert_eq!(rows.len(), 54);
    let (mut tested, mut by_caller, mut skipped) = (0, 0, 0);
    for row in &rows {
        let input = &row["in"];
        let value = input["string"].as_str().or_else(|| input["bytes"].as_str());
        let Some(s) = value else {
            // Booleans, integers, floats and times belong to the caller;
            // invalid UTF-8 cannot be a `&str`.
            if input["string"].is_object() || input["bytes"].is_object() {
                skipped += 1;
                assert!(!row["ok"].as_bool().unwrap());
            } else {
                by_caller += 1;
            }
            continue;
        };
        tested += 1;
        let want = row["ok"]
            .as_bool()
            .unwrap()
            .then(|| row["out"].as_bool().unwrap());
        assert_eq!(parse_bool(s), want, "{s:?}");
    }
    assert_eq!((tested, by_caller, skipped), (39, 13, 2));
}

/// Inputs of 20 to 800 digits: Go's bits (from Go 1.27.4) and ours agree.
const LONG_DECIMALS: &[(&str, u64)] = &[
    ("3621299722003322453832364e-19", 0x41161a47e3887be1),
    (
        "6622415499095145475277204056086569070293e-28",
        0x4263461583cab077,
    ),
    (
        "4758584719540613589525481454212472019860395476200753292612652064279287757447621682752174888515904584e-64",
        0x4756e968946be087,
    ),
    (
        "5452907845474855456527558282357416299864984032979232073202152738067569193350564618508941488594526698572296973291506159982596663747662994474605474270197340260788437037424479789102448594807559200487183066997676347140694742278758269801341105616701139124722926219308161409916920615977550242984889341834482357622051901189736775180860263117329653459566254658099326110023307750674965771322156728414243070555e-392",
        0x418a0061b3a35336,
    ),
    (
        "17721547320309319654275417232309640707620088951137170307600467400328638315118291390785769682047381247146522817316934073034511656804290720064168251422475401880010256490386253550299214892276615573796270287790126030093756733434885355309765223760126143577891360189992605094868786798082659083441015996404310145998378113586606628395651853134449121623199866367893464195260214989926359151072815376397103211525919752891511335527136876019520765174017535624719146518603634124187628631752102500487681033707814978002686999030666602524361536634275401271160623075972731590026142553248814116545789739240806237000363893408306508477115984996642917038961848562751709939700115255447214404623497292905810709700961689799381191017488141644744058776234593712516798623272879502649788383268454913465847111511492086254165141456e-769",
        0x46365e24096a6b90,
    ),
    (
        "21412018617613609841855176123198118661448760382623581240747898442477691293717323217497271494508813059977894950428646524300724646975885902970877503807132283616634033918569431589870480260703312777748109979999307831531851236006043662163326726047834136687335940382519652420826108751725009574975986266870374181873195115625504181107873742649791834194164612561535175175070934447885881897639661217504569912072409190114446306742588967970257591174551667422875422606543926987146033637980184155952003704783035535700131413119554624416237047308369147040721135539700958655439472099330941333693423219999737441929781597804082924647995237883190724803424641541930934674176726780699038458256992639990436778277779335321177802079210167210568853278785095070338444337197735643560512354353418741884021174283552066601486110548e-766",
        0x46da647116e721ee,
    ),
];

/// Decimal numbers with more than 800 digits before the point that Go's slow
/// path reads wrong (it caps the decimal point at 800 digits): Go's bits and
/// ours. Ours are the correctly rounded values, as `float(s)` in Python and
/// exact decimal arithmetic give.
const BEYOND_800_DIGITS: &[(&str, u64, u64)] = &[
    (
        "5317684133080891967980000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000e-637",
        0x61b7a3cdb9a775e7,
        0x67bdd673360e8a5f,
    ),
    (
        "222619173728373203647284943912600000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001e-701",
        0x545a0e47246664ba,
        0x552fce6dd7eefdf6,
    ),
    (
        "977817680880699618215624384917200000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000e-514",
        0x7b507072a855e195,
        0x7d632347347da566,
    ),
];

#[test]
fn parse_float_long_decimals_agree_with_go_up_to_800_digits() {
    for (s, want) in LONG_DECIMALS {
        let got = parse_float(s).unwrap();
        assert_eq!(got.to_bits(), *want, "{} digits: {s}", s.len());
    }
}

#[test]
fn parse_float_beyond_800_digits_is_correctly_rounded_unlike_go() {
    for (s, go, ours) in BEYOND_800_DIGITS {
        assert!(s.find('.').is_none() && s.find('e').is_some_and(|e| e > 800));
        assert_ne!(go, ours);
        let got = parse_float(s).unwrap();
        assert_eq!(got.to_bits(), *ours, "{s}");
        // The correctly rounded value is the nearest to the decimal value:
        // it is the one std's own parser gives, and Go's is far from it.
        assert_eq!(got, s.parse::<f64>().unwrap());
        assert!(f64::from_bits(*go) < got / 5.0);
    }
}
