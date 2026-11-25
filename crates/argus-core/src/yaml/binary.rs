//! The text of a `!!binary` scalar.

/// Decodes base64 as Go's `base64.StdEncoding` does: line breaks are skipped,
/// the padding is required, and the bits it leaves over are ignored. `None`
/// when the text is not base64.
pub(super) fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len().div_ceil(4).saturating_mul(3));
    let mut quantum: u32 = 0;
    let mut digits: u32 = 0;
    let mut padding: u32 = 0;
    for c in text.bytes().filter(|c| !matches!(c, b'\n' | b'\r')) {
        let value = match c {
            b'A'..=b'Z' => c.checked_sub(b'A')?,
            b'a'..=b'z' => c.checked_sub(b'a')?.checked_add(26)?,
            b'0'..=b'9' => c.checked_sub(b'0')?.checked_add(52)?,
            b'+' => 62,
            b'/' => 63,
            // The padding ends the text and follows at least two digits.
            b'=' if digits >= 2 => {
                padding = padding.checked_add(1)?;
                0
            }
            _ => return None,
        };
        // A digit after the padding, also when the padding ended a quantum.
        if padding > 0 && c != b'=' {
            return None;
        }
        quantum = (quantum << 6) | u32::from(value);
        digits = digits.checked_add(1)?;
        if digits == 4 {
            let [_, a, b, c] = quantum.to_be_bytes();
            let bytes = [a, b, c];
            let used = 3_u32.checked_sub(padding)?;
            out.extend_from_slice(bytes.get(..usize::try_from(used).ok()?)?);
            (quantum, digits) = (0, 0);
        }
    }
    (digits == 0).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::decode;

    #[test]
    fn decodes_as_go() {
        for (text, bytes) in [
            ("", Some(&b""[..])),
            ("aGk=", Some(b"hi")),
            ("aG\nk\r\n=\n", Some(b"hi")),
            ("aGkh", Some(b"hi!")),
            ("aA==", Some(b"h")),
            // The bits left over are not checked.
            ("aB==", Some(b"h")),
            ("+/+/", Some(b"\xfb\xff\xbf")),
            ("aGk", None),
            ("aA=", None),
            ("a===", None),
            ("====", None),
            ("aA=a", None),
            ("aA==aA==", None),
            ("aGk=aGkh", None),
            ("aGk==", None),
            ("aA===", None),
            ("aGkh=", None),
            ("a Gk", None),
            ("aG-_", None),
        ] {
            assert_eq!(decode(text).as_deref(), bytes, "{text:?}");
        }
    }
}
