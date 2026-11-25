//! What a scalar means: the types that Go's resolver finds.

use std::borrow::Cow;

use super::binary;
use crate::gotext::parse_float;

/// What a scalar means.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Scalar {
    /// Null, also a text that is left out.
    Null,
    Bool(bool),
    /// An integer or a float, as a float.
    Number(f64),
    Timestamp,
    /// Text, which is what the document has.
    Text,
    /// The text that a `!!binary` scalar encodes.
    Binary(String),
    /// A merge key: a plain `<<`, or any text with the tag `!!merge`.
    Merge,
    /// A scalar with a tag that Go does not know.
    Tagged,
}

/// Why a scalar has no meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScalarError {
    /// The text is not of the type that the tag states.
    Tag,
    /// The text of a `!!binary` scalar is not base64.
    Base64,
}

/// Finds what a scalar means, from its parts in a [`Node`](super::Node).
pub(crate) fn resolve(text: &str, plain: bool, tag: Option<&str>) -> Result<Scalar, ScalarError> {
    let found = match tag {
        Some("!!str") => return Ok(Scalar::Text),
        None | Some("!") if !plain => return Ok(Scalar::Text),
        Some("!!binary") => {
            return binary::decode(text)
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .map(Scalar::Binary)
                .ok_or(ScalarError::Base64);
        }
        Some("!!merge") => return Ok(Scalar::Merge),
        None => return Ok(untagged(text)),
        // A quoted text is of these types when a plain one is.
        Some("!!null" | "!!bool" | "!!int" | "!!float") => implicit(text),
        Some("!!timestamp") if is_timestamp(text) => return Ok(Scalar::Timestamp),
        Some("!!timestamp") => return Err(ScalarError::Tag),
        Some(_) => return Ok(Scalar::Tagged),
    };
    match (tag, found) {
        (Some("!!null"), Implicit::Null) => Ok(Scalar::Null),
        (Some("!!bool"), Implicit::Bool(value)) => Ok(Scalar::Bool(value)),
        (Some("!!int" | "!!float"), Implicit::Int(value))
        | (Some("!!float"), Implicit::Float(value)) => Ok(Scalar::Number(value)),
        _ => Err(ScalarError::Tag),
    }
}

/// The type of a text that nothing states.
enum Implicit {
    Null,
    Bool(bool),
    Int(f64),
    Float(f64),
    Merge,
    Text,
}

/// What a plain scalar without a tag means. A timestamp stays text: Go accepts
/// the one wherever it accepts the other.
fn untagged(text: &str) -> Scalar {
    match implicit(text) {
        Implicit::Null => Scalar::Null,
        Implicit::Bool(value) => Scalar::Bool(value),
        Implicit::Int(value) | Implicit::Float(value) => Scalar::Number(value),
        Implicit::Merge => Scalar::Merge,
        Implicit::Text => Scalar::Text,
    }
}

fn implicit(text: &str) -> Implicit {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => return Implicit::Null,
        "true" | "True" | "TRUE" => return Implicit::Bool(true),
        "false" | "False" | "FALSE" => return Implicit::Bool(false),
        ".nan" | ".NaN" | ".NAN" => return Implicit::Float(f64::NAN),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => {
            return Implicit::Float(f64::INFINITY);
        }
        "-.inf" | "-.Inf" | "-.INF" => return Implicit::Float(f64::NEG_INFINITY),
        // The integer would lose the sign.
        "-0" => return Implicit::Float(-0.0),
        "<<" => return Implicit::Merge,
        _ => {}
    }
    let number = match text.as_bytes().first() {
        Some(b'.') => parse_float(text).map(Implicit::Float),
        Some(b'+' | b'-' | b'0'..=b'9') => number(text),
        _ => None,
    };
    number.unwrap_or(Implicit::Text)
}

/// The number that a text which starts with a sign or a digit stands for.
/// Underscores are allowed anywhere.
fn number(text: &str) -> Option<Implicit> {
    let text = if text.contains('_') {
        Cow::Owned(text.replace('_', ""))
    } else {
        Cow::Borrowed(text)
    };
    if let Some(value) = integer(&text) {
        return Some(Implicit::Int(value));
    }
    // Other numbers that `parse_float` knows, such as `0x1p-2` and `+inf`, are
    // text.
    let decimal = text
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'));
    if !decimal {
        return None;
    }
    parse_float(&text).map(Implicit::Float)
}

/// An integer of 64 bits, with or without a sign, in base 2, 8, 10 or 16.
fn integer(text: &str) -> Option<f64> {
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, text.strip_prefix('-')?),
        b'+' => (false, text.strip_prefix('+')?),
        _ => (false, text),
    };
    let (radix, digits) = match digits.strip_prefix('0') {
        None => (10, digits),
        Some(rest) => {
            let letter = rest.chars().next().map(|c| c.to_ascii_lowercase());
            let (radix, prefix) = match letter {
                Some('x') => (16, 1),
                Some('o') => (8, 1),
                Some('b') => (2, 1),
                // The zero itself is a digit.
                _ => (8, 0),
            };
            (
                radix,
                if prefix == 0 {
                    digits
                } else {
                    rest.get(prefix..)?
                },
            )
        }
    };
    // `from_str_radix` takes a sign of its own.
    if !digits.chars().all(|c| c.is_digit(radix)) {
        return None;
    }
    let value = i128::from(u64::from_str_radix(digits, radix).ok()?);
    if !negative {
        return Some(to_float(value));
    }
    let value = value.checked_neg()?;
    (value >= i128::from(i64::MIN)).then(|| to_float(value))
}

/// The nearest float, as Go's conversion gives.
fn to_float(value: i128) -> f64 {
    value as f64
}

/// Tells whether `text` has one of the forms of a timestamp that Go reads:
/// `2001-1-2`, with a time (`3:4:5.6`) after spaces, or with a time and a zone
/// (`Z` or `+07:00`) after `T` or `t`.
fn is_timestamp(text: &str) -> bool {
    timestamp(text.as_bytes()).is_some()
}

fn timestamp(text: &[u8]) -> Option<()> {
    let (year, rest) = text.split_at_checked(4)?;
    if !year.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let year: u32 = std::str::from_utf8(year).ok()?.parse().ok()?;
    let (month, rest) = short_number(literal(rest, b'-')?)?;
    let (day, rest) = short_number(literal(rest, b'-')?)?;
    if !(1..=days_in(month, year)?).contains(&day) {
        return None;
    }
    let rest = match rest {
        [] => rest,
        [b'T' | b't', rest @ ..] => zone(time(rest)?)?,
        [b' ', rest @ ..] => {
            let spaces = rest.iter().take_while(|&&b| b == b' ').count();
            time(rest.get(spaces..)?)?
        }
        _ => return None,
    };
    rest.is_empty().then_some(())
}

/// What follows `byte`.
fn literal(text: &[u8], byte: u8) -> Option<&[u8]> {
    text.strip_prefix(&[byte])
}

/// A number of one or two digits, and what follows it.
fn short_number(text: &[u8]) -> Option<(u8, &[u8])> {
    let digits = text
        .iter()
        .take(2)
        .take_while(|b| b.is_ascii_digit())
        .count();
    let (number, rest) = text.split_at_checked(digits)?;
    let number = std::str::from_utf8(number).ok()?.parse().ok()?;
    Some((number, rest))
}

/// A number of two digits, up to `max`, and what follows it.
fn two_digits(text: &[u8], max: u8) -> Option<&[u8]> {
    let (number, rest) = short_number(text)?;
    let full = text.len().checked_sub(rest.len()) == Some(2);
    (full && number <= max).then_some(rest)
}

fn days_in(month: u8, year: u32) -> Option<u8> {
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if leap { 29 } else { 28 }),
        _ => None,
    }
}

/// What follows a time of day, with or without a fraction of a second.
fn time(text: &[u8]) -> Option<&[u8]> {
    let (hour, rest) = short_number(text)?;
    let (minute, rest) = short_number(literal(rest, b':')?)?;
    let (second, rest) = short_number(literal(rest, b':')?)?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let [b'.' | b',', fraction @ ..] = rest else {
        return Some(rest);
    };
    let digits = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
    // Without digits it is not a fraction, and the caller refuses it.
    if digits == 0 {
        Some(rest)
    } else {
        fraction.get(digits..)
    }
}

/// What follows a zone. Go takes offsets up to 24 hours and 60 minutes.
fn zone(text: &[u8]) -> Option<&[u8]> {
    match text {
        [b'Z', rest @ ..] => Some(rest),
        [b'+' | b'-', rest @ ..] => two_digits(literal(two_digits(rest, 24)?, b':')?, 60),
        _ => None,
    }
}
