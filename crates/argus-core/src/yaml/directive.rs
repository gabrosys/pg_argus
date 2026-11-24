//! Checks of a document prefix: the text before the `---` or the first node
//! of a document, where the directives stand.
//!
//! The parser ignores a directive that it does not know, where Go refuses the
//! file.

use granit_parser::YamlVersion;

use super::error::{Reason, YamlError};

/// Checks a document prefix, which starts on line `line`. `version` is what
/// the parser read from its `%YAML` directive.
pub(super) fn check_prefix(
    prefix: &str,
    line: u32,
    version: Option<YamlVersion>,
) -> Result<(), YamlError> {
    let other_version = version.is_some_and(|v| v != YamlVersion::new(1, 1));
    let mut line = line;
    let mut rest = prefix;
    // Between the documents there are only blanks, comments, directives and
    // document end markers, so a `%` that starts a line starts a directive.
    while !rest.is_empty() {
        let (text, next) = split_line(rest);
        // Byte order marks are skipped, and refused elsewhere.
        let text = text.trim_start_matches('\u{feff}');
        if let Some(directive) = text.strip_prefix('%') {
            let name = directive.split([' ', '\t']).next().unwrap_or_default();
            match name {
                "YAML" if other_version => return Err(YamlError::at(line, Reason::Version)),
                "YAML" | "TAG" => {}
                _ => return Err(YamlError::at(line, Reason::UnknownDirective)),
            }
        }
        rest = next;
        line = line.saturating_add(1);
    }
    Ok(())
}

/// The first line of `text` without its break (`\n`, `\r` or both), and what
/// follows.
fn split_line(text: &str) -> (&str, &str) {
    let Some((line, _)) = text.split_once(['\n', '\r']) else {
        return (text, "");
    };
    let rest = text.get(line.len()..).unwrap_or_default();
    let next = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix(['\n', '\r']))
        .unwrap_or_default();
    (line, next)
}
