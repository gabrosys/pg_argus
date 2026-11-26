//! Lists of `key=value` pairs with percent-encoded values (design section
//! 4.6), shared by the resource attributes and the headers.

/// Why a value does not decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PercentError {
    /// A `%` is not followed by two hexadecimal digits.
    BadEscape,
    /// The decoded bytes are not UTF-8.
    NotUtf8,
}

/// Replaces each `%XY` by its byte. Other bytes stay as they are, so a `+`
/// is not a space.
pub(crate) fn decode(value: &str) -> Result<String, PercentError> {
    let mut out = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(b) = bytes.next() {
        if b != b'%' {
            out.push(b);
            continue;
        }
        let high = bytes.next().and_then(hex);
        let low = bytes.next().and_then(hex);
        let (Some(high), Some(low)) = (high, low) else {
            return Err(PercentError::BadEscape);
        };
        out.push(high.saturating_mul(16).saturating_add(low));
    }
    String::from_utf8(out).map_err(|_| PercentError::NotUtf8)
}

const fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b.saturating_sub(b'0')),
        b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
        b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
        _ => None,
    }
}

/// Why an element of a list of pairs is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PairError {
    /// The element is empty.
    Empty,
    /// It has no `=`.
    NoSeparator,
    /// It has no key.
    EmptyKey,
    /// Its value does not decode.
    Value(PercentError),
}

/// Reads `key=value` pairs separated by commas. Blanks around a key and a
/// value are trimmed and a value is percent-decoded; a value may hold `=`. A
/// list that is empty or only blanks gives no pair. `key` checks each trimmed
/// key before its value is decoded, and `value` each decoded value. The
/// first element that is refused refuses the list; `error` makes the error of
/// its number, counted from 1.
pub(crate) fn parse_pairs<E>(
    list: &str,
    error: impl Fn(usize, PairError) -> E,
    key: impl Fn(usize, &str) -> Result<(), E>,
    value: impl Fn(usize, &str) -> Result<(), E>,
) -> Result<Vec<(String, String)>, E> {
    if list.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for (n, element) in list.split(',').enumerate() {
        let n = n.saturating_add(1);
        if element.trim().is_empty() {
            return Err(error(n, PairError::Empty));
        }
        let (k, v) = element
            .split_once('=')
            .ok_or_else(|| error(n, PairError::NoSeparator))?;
        let k = k.trim();
        if k.is_empty() {
            return Err(error(n, PairError::EmptyKey));
        }
        key(n, k)?;
        let v = decode(v.trim()).map_err(|e| error(n, PairError::Value(e)))?;
        value(n, &v)?;
        out.push((k.to_owned(), v));
    }
    Ok(out)
}
