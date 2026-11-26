//! The text of a `!!binary` scalar.

use base64::Engine;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};

/// Go's `base64.StdEncoding`: the padding is required, and the bits it
/// leaves over are ignored.
const GO_STD: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
);

/// Decodes base64 as Go's decoder of `!!binary` does: line breaks are
/// skipped first. `None` when the text is not base64.
pub(super) fn decode(text: &str) -> Option<Vec<u8>> {
    let text: Vec<u8> = text
        .bytes()
        .filter(|c| !matches!(c, b'\n' | b'\r'))
        .collect();
    GO_STD.decode(text).ok()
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
