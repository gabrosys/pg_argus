//! PostgreSQL array text (design section 6.3).
//!
//! The rules follow `parseArray` and `scanLinearArray` of lib/pq v1.12.3
//! (MIT, `array.go`), which the Go implementation reads arrays with. The licence notice is in
//! `THIRD-PARTY-NOTICES`.

use std::borrow::Cow;
use std::error::Error;
use std::fmt;

/// Why array text is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrayError {
    /// The text is not an array literal.
    Malformed,
    /// The array has more than one dimension.
    MultiDimensional,
    /// The array has more elements than the caller allows.
    TooManyElements,
    /// The caller refused an element.
    Rejected,
}

impl fmt::Display for ArrayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("array cannot be read")
    }
}

impl Error for ArrayError {}

/// Splits array text into its elements, refusing more than `max` of them.
/// The count is checked before an element is read, so the memory held is at
/// most that of `max` elements.
///
/// # Errors
///
/// Returns why the text is refused.
pub fn parse_array(src: &str, max: usize) -> Result<Vec<Option<Cow<'_, str>>>, ArrayError> {
    let mut out = Vec::new();
    scan(src, max, |e| {
        out.push(e);
        true
    })?;
    Ok(out)
}

/// Hands each element to `f`, which returns whether it accepts it.
///
/// The syntax is that of lib/pq's `parseArray` for one dimension, which is
/// what the Go implementation reads arrays with: an unquoted element runs to the next comma or
/// closing brace and may hold blanks, a quoted one has backslash escapes, the
/// bare word `NULL` is a NULL, and a text that does not start with `{`
/// (a dimension prefix such as `[0:2]=` included), has anything after the
/// closing brace or has an empty element is refused. The only array of
/// several levels that is read is an empty one (`{{}}`), as in lib/pq.
///
/// The count of elements is checked before an element is read, and `f` sees
/// each one when it is complete, so the memory held is that of the longest
/// element and of what `f` keeps.
pub(super) fn scan<'a>(
    src: &'a str,
    max: usize,
    mut f: impl FnMut(Option<Cow<'a, str>>) -> bool,
) -> Result<(), ArrayError> {
    let b = src.as_bytes();
    if b.first() != Some(&b'{') {
        return Err(ArrayError::Malformed);
    }
    let depth = b.iter().take_while(|c| **c == b'{').count();
    if b.get(depth) == Some(&b'}') {
        // Only closing braces may follow, as many as were opened.
        let rest = b.get(depth..).unwrap_or_default();
        return if rest.len() == depth && rest.iter().all(|c| *c == b'}') {
            Ok(())
        } else {
            Err(ArrayError::Malformed)
        };
    }
    if depth > 1 {
        // lib/pq refuses it whether or not the rest is well formed.
        return Err(ArrayError::MultiDimensional);
    }
    let mut i = depth;
    let mut count = 0_usize;
    loop {
        if count >= max {
            return Err(ArrayError::TooManyElements);
        }
        count = count.saturating_add(1);
        let (element, end) = element(src, i)?;
        if !f(element) {
            return Err(ArrayError::Rejected);
        }
        i = end;
        match b.get(i) {
            Some(b',') => i = i.saturating_add(1),
            Some(b'}') if i.saturating_add(1) == b.len() => return Ok(()),
            _ => return Err(ArrayError::Malformed),
        }
    }
}

/// The element that starts at `start` and the offset after it.
fn element(src: &str, start: usize) -> Result<(Option<Cow<'_, str>>, usize), ArrayError> {
    let b = src.as_bytes();
    let text = |from: usize, to: usize| src.get(from..to).ok_or(ArrayError::Malformed);
    match b.get(start) {
        // A nested array: lib/pq stops reading and then refuses the text.
        Some(b'{') | None => Err(ArrayError::Malformed),
        Some(b'"') => {
            let content = start.saturating_add(1);
            let mut i = content;
            let mut owned: Option<Vec<u8>> = None;
            while let Some(&c) = b.get(i) {
                match c {
                    b'"' => {
                        let value = match owned {
                            Some(v) => {
                                Cow::Owned(String::from_utf8(v).map_err(|_| ArrayError::Malformed)?)
                            }
                            None => Cow::Borrowed(text(content, i)?),
                        };
                        return Ok((Some(value), i.saturating_add(1)));
                    }
                    b'\\' => {
                        // The next byte is taken as it is. Removing the
                        // backslash from UTF-8 leaves UTF-8.
                        let v = owned
                            .get_or_insert_with(|| b.get(content..i).unwrap_or_default().to_vec());
                        let escaped = b.get(i.saturating_add(1)).ok_or(ArrayError::Malformed)?;
                        v.push(*escaped);
                        i = i.saturating_add(2);
                    }
                    _ => {
                        if let Some(v) = owned.as_mut() {
                            v.push(c);
                        }
                        i = i.saturating_add(1);
                    }
                }
            }
            Err(ArrayError::Malformed)
        }
        Some(_) => {
            let len = b
                .get(start..)
                .unwrap_or_default()
                .iter()
                .position(|c| *c == b',' || *c == b'}')
                .ok_or(ArrayError::Malformed)?;
            if len == 0 {
                return Err(ArrayError::Malformed);
            }
            let end = start.saturating_add(len);
            let value = text(start, end)?;
            let element = if value == "NULL" {
                None
            } else {
                Some(Cow::Borrowed(value))
            };
            Ok((element, end))
        }
    }
}
