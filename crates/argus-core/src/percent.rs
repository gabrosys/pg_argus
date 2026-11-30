//! Lists of `key=value` pairs with percent-encoded values (design section
//! 4.6), shared by the resource attributes and the headers.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PercentError {
    /// A `%` is not followed by two hexadecimal digits.
    BadEscape,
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

/// Whether [`decode`] takes `value`, without allocating: for a check hook.
pub(crate) fn decodes(value: &str) -> bool {
    // The decoded bytes are checked as UTF-8 a chunk at a time; a sequence
    // that the end of a chunk cuts is carried over to the next one.
    let mut chunk = [0_u8; 64];
    let mut len = 0_usize;
    let mut bytes = value.bytes();
    loop {
        let byte = match bytes.next() {
            Some(b'%') => {
                let high = bytes.next().and_then(hex);
                let low = bytes.next().and_then(hex);
                let (Some(high), Some(low)) = (high, low) else {
                    return false;
                };
                Some(high.saturating_mul(16).saturating_add(low))
            }
            other => other,
        };
        if let Some(b) = byte {
            // `len` is below the chunk size here: a full chunk is emptied below.
            let Some(slot) = chunk.get_mut(len) else {
                return false;
            };
            *slot = b;
            len = len.saturating_add(1);
            if len < chunk.len() {
                continue;
            }
        }
        let Some(filled) = chunk.get(..len) else {
            return false;
        };
        let kept = match std::str::from_utf8(filled) {
            Ok(_) if byte.is_none() => return true,
            Ok(_) => 0,
            Err(e) if e.error_len().is_none() && byte.is_some() => {
                len.saturating_sub(e.valid_up_to())
            }
            Err(_) => return false,
        };
        // The last `kept` bytes, at most 3, of the `len` in the chunk.
        chunk.copy_within(len.saturating_sub(kept)..len, 0);
        len = kept;
    }
}

const fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b.saturating_sub(b'0')),
        b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
        b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PairError {
    Empty,
    NoSeparator,
    EmptyKey,
    Value(PercentError),
}

/// Reads `key=value` pairs separated by commas, as the headers and the
/// resource attributes share them; `error` gets the number of the element.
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

/// Whether [`parse_pairs`] takes `list` when keys and values have no other
/// check, without allocating: for a check hook.
pub(crate) fn pairs_valid(list: &str) -> bool {
    list.trim().is_empty()
        || list.split(',').all(|element| {
            element
                .split_once('=')
                .is_some_and(|(k, v)| !k.trim().is_empty() && decodes(v.trim()))
        })
}
