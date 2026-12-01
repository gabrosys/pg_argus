//! Go's number and text rules (design sections 6.1 and 6.3).
//!
//! The Go implementation reads query results with Go's standard library, so
//! the exporter must convert, test and print values the way Go does. Each
//! function here ports one Go function and is checked against the fixtures
//! that the conformance fixtures' Go build generates:
//!
//! | Function | Go |
//! |---|---|
//! | [`parse_float`] | `strconv.ParseFloat(s, 64)` |
//! | [`parse_uint`] | `strconv.ParseUint(s, 10, 64)` |
//! | [`format_float`] | `fmt.Sprintf("%v", f)` for a `float64` |
//! | [`parse_duration_ms`] | `time.ParseDuration`, in whole milliseconds |
//! | [`parse_bool`] | `driver.Bool.ConvertValue` on text |
//!
//! The Go code is Copyright 2009 The Go Authors, under a BSD-style licence;
//! the notice is in `THIRD-PARTY-NOTICES` at the root of the repository.
//! Differences from it:
//!
//! - Input is `&str`, so text that is not valid UTF-8 has no representation
//!   here; a caller that holds bytes refuses it first.
//! - Decimal floats are rounded by `str::parse::<f64>`, which is correctly
//!   rounded as Go's is, after the text has been checked against Go's
//!   grammar. Hexadecimal floats use a port of Go's `atofHex`.
//! - A range error is `None`, as is any syntax error.
//! - A decimal number with more than 800 digits after leading zeros
//!   before the decimal point (or without one) can give a different value than Go's.
//!   When a text is too close to halfway between two floats for Go's fast
//!   paths, Go falls back to a decimal type of 800 digits whose decimal
//!   point is capped at 800, so it reads such a number as 10^k times too
//!   small. [`parse_float`] returns the correctly rounded value there.

use std::fmt::Write;

/// Go stops accumulating the exponent once its value reaches this, so the
/// exponent of a longer number is read as at least this large (`readFloat`).
const EXP_CAP: i64 = 10_000;

/// Parses a float as `strconv.ParseFloat(s, 64)`.
///
/// Accepts an optional sign, decimal and hexadecimal forms (`0x1p-2`),
/// `inf`, `infinity` and `nan` in any case (`nan` takes no sign), and
/// underscores where Go's syntax allows them. The result is correctly
/// rounded. A value out of range and any text that Go refuses give `None`;
/// a value that underflows gives zero or a subnormal number, as in Go.
///
/// One input class differs from Go: a decimal number with more than 800
/// digits after leading zeros before the decimal point, or without one. Go's slow
/// path (reached only when the text is too close to a rounding boundary for
/// its fast paths) keeps 800 digits and caps the decimal point at 800, so
/// it reads the number as a power of ten too small. This function returns
/// the correctly rounded value instead. Up to 800 digits, and for any
/// number of digits after the point, it agrees with Go.
#[must_use]
pub fn parse_float(s: &str) -> Option<f64> {
    let b = s.as_bytes();
    let first = *b.first()?;
    if let Some(special) = special(b, first) {
        return special;
    }
    let scan = read_float(b)?;
    let value = match scan.number {
        Number::Decimal(text) => {
            let v: f64 = text.parse().ok()?;
            if v.is_infinite() {
                return None;
            }
            v
        }
        Number::Hex {
            mantissa,
            exp,
            trunc,
        } => atof_hex(mantissa, exp, trunc)?,
    };
    Some(if scan.neg { -value } else { value })
}

/// Go's `special`: `inf`, `infinity` and `nan`. `None` when the text is not
/// of that kind, `Some(result)` when it is, with `result` refusing trailing
/// text.
fn special(b: &[u8], first: u8) -> Option<Option<f64>> {
    let (sign_len, neg) = match first {
        b'+' => (1, false),
        b'-' => (1, true),
        _ => (0, false),
    };
    let rest = b.get(sign_len..)?;
    let lead = rest.first().map(u8::to_ascii_lowercase);
    // After a sign Go falls through to the `inf` case whatever follows.
    if sign_len == 1 || lead == Some(b'i') {
        let mut n = common_prefix_len_ignore_case(rest, b"infinity");
        if 3 < n && n < 8 {
            n = 3;
        }
        if n == 3 || n == 8 {
            let inf = if neg {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
            return Some((n == rest.len()).then_some(inf));
        }
        return None;
    }
    if lead == Some(b'n') && common_prefix_len_ignore_case(rest, b"nan") == 3 {
        return Some((rest.len() == 3).then_some(f64::NAN));
    }
    None
}

fn common_prefix_len_ignore_case(s: &[u8], prefix: &[u8]) -> usize {
    s.iter()
        .zip(prefix)
        .take_while(|(a, b)| a.to_ascii_lowercase() == **b)
        .count()
}

/// What `read_float` found.
struct Scan {
    neg: bool,
    number: Number,
}

enum Number {
    /// Normalised decimal text, `<int>.<frac>e<exp>`, ready for std.
    Decimal(String),
    /// A hexadecimal mantissa of at most 16 digits, a binary exponent, and
    /// whether non-zero digits were cut off.
    Hex {
        mantissa: u64,
        exp: i64,
        trunc: bool,
    },
}

/// Go's `readFloat`: checks the grammar of the whole text.
fn read_float(b: &[u8]) -> Option<Scan> {
    let mut i = 0;
    let mut neg = false;
    match b.first()? {
        b'+' => i = 1,
        b'-' => {
            neg = true;
            i = 1;
        }
        _ => {}
    }
    let mut hex = false;
    // `i + 2 < len`: a lone "0x" is the number 0 followed by junk.
    if b.get(i) == Some(&b'0')
        && b.get(i.saturating_add(1)).map(u8::to_ascii_lowercase) == Some(b'x')
        && i.saturating_add(2) < b.len()
    {
        hex = true;
        i = i.saturating_add(2);
    }
    let (max_mant, base): (u32, u64) = if hex { (16, 16) } else { (19, 10) };
    let mut underscores = false;
    let mut saw_dot = false;
    let mut saw_digits = false;
    let mut mantissa: u64 = 0;
    let mut nd: i64 = 0;
    let mut nd_mant: u32 = 0;
    let mut dp: i64 = 0;
    let mut trunc = false;
    let mut int_digits = String::new();
    let mut frac_digits = String::new();
    while let Some(&c) = b.get(i) {
        let digit = match c {
            b'_' => {
                underscores = true;
                i = i.saturating_add(1);
                continue;
            }
            b'.' => {
                if saw_dot {
                    break;
                }
                saw_dot = true;
                dp = nd;
                i = i.saturating_add(1);
                continue;
            }
            b'0'..=b'9' => u64::from(c.wrapping_sub(b'0')),
            b'a'..=b'f' | b'A'..=b'F' if hex => {
                u64::from(c.to_ascii_lowercase().wrapping_sub(b'a')).saturating_add(10)
            }
            _ => break,
        };
        saw_digits = true;
        if !hex {
            let target = if saw_dot {
                &mut frac_digits
            } else {
                &mut int_digits
            };
            target.push(char::from(c));
        }
        if c == b'0' && nd == 0 {
            dp = dp.saturating_sub(1);
        } else {
            nd = nd.saturating_add(1);
            if nd_mant < max_mant {
                mantissa = mantissa.wrapping_mul(base).wrapping_add(digit);
                nd_mant = nd_mant.saturating_add(1);
            } else if digit != 0 {
                trunc = true;
            }
        }
        i = i.saturating_add(1);
    }
    if !saw_digits {
        return None;
    }
    if !saw_dot {
        dp = nd;
    }
    let mut nd_mant = i64::from(nd_mant);
    if hex {
        dp = dp.saturating_mul(4);
        nd_mant = nd_mant.saturating_mul(4);
    }
    let exp_char = if hex { b'p' } else { b'e' };
    let mut e: i64 = 0;
    let mut e_neg = false;
    if b.get(i).map(u8::to_ascii_lowercase) == Some(exp_char) {
        i = i.saturating_add(1);
        match b.get(i)? {
            b'+' => i = i.saturating_add(1),
            b'-' => {
                e_neg = true;
                i = i.saturating_add(1);
            }
            _ => {}
        }
        if !b.get(i)?.is_ascii_digit() {
            return None;
        }
        while let Some(&c) = b.get(i) {
            if c == b'_' {
                underscores = true;
            } else if c.is_ascii_digit() {
                if e < EXP_CAP {
                    e = e
                        .saturating_mul(10)
                        .saturating_add(i64::from(c.wrapping_sub(b'0')));
                }
            } else {
                break;
            }
            i = i.saturating_add(1);
        }
        dp = dp.saturating_add(if e_neg { e.saturating_neg() } else { e });
    } else if hex {
        // A hexadecimal float must have an exponent.
        return None;
    }
    if i != b.len() {
        return None;
    }
    if underscores && !underscore_ok(b) {
        return None;
    }
    let number = if hex {
        let exp = if mantissa != 0 {
            dp.saturating_sub(nd_mant)
        } else {
            0
        };
        Number::Hex {
            mantissa,
            exp,
            trunc,
        }
    } else {
        let int_part = if int_digits.is_empty() {
            "0"
        } else {
            &int_digits
        };
        let frac_part = if frac_digits.is_empty() {
            "0"
        } else {
            &frac_digits
        };
        let signed_e = if e_neg { e.saturating_neg() } else { e };
        Number::Decimal(format!("{int_part}.{frac_part}e{signed_e}"))
    };
    Some(Scan { neg, number })
}

/// Go's `underscoreOK`: underscores only between digits, or between a base
/// prefix and a digit.
fn underscore_ok(s: &[u8]) -> bool {
    let mut s = s;
    if let [b'+' | b'-', rest @ ..] = s {
        s = rest;
    }
    let mut saw = b'^';
    let mut hex = false;
    if let [b'0', c, rest @ ..] = s
        && matches!(c.to_ascii_lowercase(), b'b' | b'o' | b'x')
    {
        hex = c.eq_ignore_ascii_case(&b'x');
        saw = b'0';
        s = rest;
    }
    for &c in s {
        let lower = c.to_ascii_lowercase();
        if c.is_ascii_digit() || (hex && (b'a'..=b'f').contains(&lower)) {
            saw = b'0';
            continue;
        }
        if c == b'_' {
            if saw != b'0' {
                return false;
            }
            saw = b'_';
            continue;
        }
        if saw == b'_' {
            return false;
        }
        saw = b'!';
    }
    saw != b'_'
}

/// Go's `atofHex` for `float64`: `mantissa * 2^exp` rounded to nearest, ties
/// to even, with `trunc` marking digits cut off below the mantissa.
fn atof_hex(mut mantissa: u64, mut exp: i64, trunc: bool) -> Option<f64> {
    const MANT_BITS: u32 = 52;
    const BIAS: i64 = -1023;
    const MAX_EXP: i64 = 1023;
    const MIN_EXP: i64 = BIAS + 1;
    // The mantissa is now implicitly divided by 2^52.
    exp = exp.saturating_add(i64::from(MANT_BITS));
    while mantissa != 0 && mantissa >> (MANT_BITS + 2) == 0 {
        mantissa <<= 1;
        exp = exp.saturating_sub(1);
    }
    if trunc {
        mantissa |= 1;
    }
    while mantissa >> (MANT_BITS + 3) != 0 {
        mantissa = mantissa >> 1 | mantissa & 1;
        exp = exp.saturating_add(1);
    }
    // Denormalise when the exponent is too small.
    while mantissa > 1 && exp < MIN_EXP - 2 {
        mantissa = mantissa >> 1 | mantissa & 1;
        exp = exp.saturating_add(1);
    }
    // Round on the two low bits, to even.
    let mut round = mantissa & 3;
    mantissa >>= 2;
    round |= mantissa & 1;
    exp = exp.saturating_add(2);
    if round == 3 {
        mantissa = mantissa.saturating_add(1);
        if mantissa == 1 << (MANT_BITS + 1) {
            mantissa >>= 1;
            exp = exp.saturating_add(1);
        }
    }
    if mantissa >> MANT_BITS == 0 {
        exp = BIAS;
    }
    if exp > MAX_EXP {
        return None;
    }
    let biased = u64::try_from(exp.saturating_sub(BIAS) & 0x7ff).ok()?;
    let bits = (mantissa & ((1 << MANT_BITS) - 1)) | (biased << MANT_BITS);
    Some(f64::from_bits(bits))
}

/// Parses an unsigned integer as `strconv.ParseUint(s, 10, 64)`: ASCII
/// digits only, no sign, no underscores, no prefix, at most 2^64 - 1.
#[must_use]
pub fn parse_uint(s: &str) -> Option<u64> {
    if s.is_empty() {
        return None;
    }
    s.bytes().try_fold(0u64, |acc, c| {
        if !c.is_ascii_digit() {
            return None;
        }
        acc.checked_mul(10)?
            .checked_add(u64::from(c.wrapping_sub(b'0')))
    })
}

/// Formats a float as Go's `%v` does for a `float64`: the shortest digits
/// that read back to the same value, in the `%e` form when the decimal
/// exponent is below -4 or at least 6 (`1e+06`) and in the `%f` form
/// otherwise. NaN is `NaN`, the infinities `+Inf` and `-Inf`, and negative
/// zero `-0`.
#[must_use]
pub fn format_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_owned();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.to_owned();
    }
    let sign = if v.is_sign_negative() { "-" } else { "" };
    if v == 0.0 {
        return format!("{sign}0");
    }
    let Some((digits, x)) = shortest_digits(v.abs()) else {
        // std's `{:e}` changed shape; give its own text, which a test of the
        // Go fixture would flag.
        return format!("{v:e}");
    };
    let mut out = String::from(sign);
    if !(-4..6).contains(&x) {
        let mut chars = digits.chars();
        out.extend(chars.next());
        let rest = chars.as_str();
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        let _ = write!(
            out,
            "e{}{:02}",
            if x < 0 { '-' } else { '+' },
            x.unsigned_abs()
        );
    } else if let Ok(last) = usize::try_from(x) {
        // Digits up to the point, padded with zeros, then the fraction.
        let int_len = last.saturating_add(1);
        out.extend(digits.chars().chain(std::iter::repeat('0')).take(int_len));
        let frac: String = digits.chars().skip(int_len).collect();
        if !frac.is_empty() {
            out.push('.');
            out.push_str(&frac);
        }
    } else {
        out.push_str("0.");
        for _ in 0..x.unsigned_abs().saturating_sub(1) {
            out.push('0');
        }
        out.push_str(&digits);
    }
    out
}

/// The shortest decimal digits that read back as `v` (positive, finite) and
/// the decimal exponent of the first digit, from std's `{:e}` (`d.ddde-x`).
///
/// When two candidates of the shortest length are equally near `v`, std
/// takes the larger and Go the one with the even last digit. So the length
/// is taken from the shortest form, and the digits from `v` rounded exactly
/// to that length (std rounds an exact tie to even), which is used when it
/// still reads back as `v`.
fn shortest_digits(v: f64) -> Option<(String, i64)> {
    let (digits, x) = split_sci(&format!("{v:e}"))?;
    let precision = digits.len().checked_sub(1)?;
    let exact = format!("{v:.precision$e}");
    if let Some((exact_digits, exact_x)) = split_sci(&exact)
        && exact_x == x
        && exact_digits.len() == digits.len()
        && exact.parse::<f64>().is_ok_and(|back| back == v)
    {
        return Some((exact_digits, exact_x));
    }
    Some((digits, x))
}

/// Splits std's `d.ddde-x` into the digits and the exponent.
fn split_sci(sci: &str) -> Option<(String, i64)> {
    let (mantissa, exp) = sci.split_once('e')?;
    let x: i64 = exp.parse().ok()?;
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    (!digits.is_empty()).then_some((digits, x))
}

/// Parses a duration as `time.ParseDuration` and returns whole milliseconds
/// as a `float64`, truncated toward zero.
///
/// The syntax is an optional sign and one or more decimal numbers with a
/// unit (`ns`, `us`, `µs`, `μs`, `ms`, `s`, `m`, `h`), as in `1h2m3.5s`; a
/// bare `0` is allowed. `-1` has no unit and is refused, as is a value that
/// does not fit in an `int64` of nanoseconds. Negative values that truncate
/// to zero give `+0`.
#[must_use]
pub fn parse_duration_ms(s: &str) -> Option<f64> {
    const LIMIT: u64 = 1 << 63;
    let mut b = s.as_bytes();
    let mut neg = false;
    if let [sign @ (b'-' | b'+'), rest @ ..] = b {
        neg = *sign == b'-';
        b = rest;
    }
    if b == b"0" {
        return Some(0.0);
    }
    if b.is_empty() {
        return None;
    }
    let mut total: u64 = 0;
    while !b.is_empty() {
        if !matches!(b.first()?, b'.' | b'0'..=b'9') {
            return None;
        }
        let (v, rest) = leading_int(b)?;
        let pre = rest.len() != b.len();
        b = rest;
        let (mut f, mut scale, mut post) = (0u64, 1.0f64, false);
        if let [b'.', rest @ ..] = b {
            let (frac, sc, after) = leading_fraction(rest);
            post = after.len() != rest.len();
            f = frac;
            scale = sc;
            b = after;
        }
        if !pre && !post {
            return None;
        }
        let unit_len = b
            .iter()
            .position(|&c| c == b'.' || c.is_ascii_digit())
            .unwrap_or(b.len());
        if unit_len == 0 {
            return None;
        }
        let (name, rest) = b.split_at(unit_len);
        b = rest;
        let unit: u64 = match name {
            b"ns" => 1,
            // "µs" is U+00B5 and "μs" is U+03BC, both in UTF-8.
            b"us" | b"\xC2\xB5s" | b"\xCE\xBCs" => 1_000,
            b"ms" => 1_000_000,
            b"s" => 1_000_000_000,
            b"m" => 60_000_000_000,
            b"h" => 3_600_000_000_000,
            _ => return None,
        };
        let mut v = v;
        if LIMIT.checked_div(unit).is_none_or(|max| v > max) {
            return None;
        }
        v = v.checked_mul(unit)?;
        if f > 0 {
            // As Go: float64 keeps nanosecond accuracy for fractions of
            // hours. `f` and `unit` are exact in a float64 for the values
            // that matter, and `as` saturates where Go's conversion has no
            // defined result, which the product (below `unit`) never
            // reaches.
            let extra = (f as f64 * (unit as f64 / scale)) as u64;
            v = v.checked_add(extra)?;
            if v > LIMIT {
                return None;
            }
        }
        total = total.checked_add(v)?;
        if total > LIMIT {
            return None;
        }
    }
    let nanos: i128 = if neg {
        i128::from(total).saturating_neg()
    } else if total > LIMIT - 1 {
        return None;
    } else {
        i128::from(total)
    };
    // `i128` division truncates toward zero, as Go's does.
    Some((nanos / 1_000_000) as f64)
}

/// Go's `leadingInt`: the digits at the start as an integer and the rest,
/// `None` above 2^63.
fn leading_int(b: &[u8]) -> Option<(u64, &[u8])> {
    let mut x: u64 = 0;
    let mut i = 0;
    while let Some(&c) = b.get(i) {
        if !c.is_ascii_digit() {
            break;
        }
        x = x
            .checked_mul(10)?
            .checked_add(u64::from(c.wrapping_sub(b'0')))?;
        if x > 1 << 63 {
            return None;
        }
        i = i.saturating_add(1);
    }
    Some((x, b.get(i..).unwrap_or_default()))
}

/// Go's `leadingFraction`: the fraction digits as an integer, the scale
/// `10^digits` and the rest. Digits that would overflow are skipped.
fn leading_fraction(b: &[u8]) -> (u64, f64, &[u8]) {
    let (mut x, mut scale, mut overflow) = (0u64, 1.0f64, false);
    let mut i = 0;
    while let Some(&c) = b.get(i) {
        if !c.is_ascii_digit() {
            break;
        }
        i = i.saturating_add(1);
        if overflow {
            continue;
        }
        let y = x
            .checked_mul(10)
            .and_then(|v| v.checked_add(u64::from(c.wrapping_sub(b'0'))));
        match y {
            Some(y) if x <= (u64::MAX >> 1) / 10 && y <= 1 << 63 => {
                x = y;
                scale *= 10.0;
            }
            _ => overflow = true,
        }
    }
    (x, scale, b.get(i..).unwrap_or_default())
}

/// Reads a boolean from text as `driver.Bool` does: `1`, `t`, `T`, `true`,
/// `TRUE` and `True` are true; `0`, `f`, `F`, `false`, `FALSE` and `False`
/// are false; anything else is `None`. Booleans and integers are the
/// caller's.
#[must_use]
pub fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}
