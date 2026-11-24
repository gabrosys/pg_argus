//! The error of the reader.

use std::error::Error;
use std::fmt;

use granit_parser::{ErrorKind, Marker, ScanError};

use super::{MAX_ALIAS_NODES, MAX_DEPTH};

/// The error of [`events`](super::events) and [`parse`](super::parse): the
/// input is not a YAML file that pg_argus reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YamlError {
    line: Option<u32>,
    reason: Reason,
}

/// Why an input is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Reason {
    InvalidUtf8,
    Utf16,
    ControlCharacter(char),
    ByteOrderMark,
    Version,
    UnknownDirective,
    Binary,
    Tab,
    Surrogate,
    Depth,
    AliasNodes,
    /// The message of the parser.
    Syntax(String),
    /// The events do not describe a tree. The parser never does this.
    Unbalanced,
}

impl YamlError {
    pub(super) fn new(line: Option<u32>, reason: Reason) -> Self {
        Self { line, reason }
    }

    pub(super) fn at(line: u32, reason: Reason) -> Self {
        Self::new(Some(line), reason)
    }

    /// The same error in a text that has `lines` lines before it.
    pub(super) fn after(self, lines: u32) -> Self {
        Self {
            line: self.line.map(|line| line.saturating_add(lines)),
            ..self
        }
    }

    /// The line of the input that the error refers to, counted from 1, when
    /// it refers to one.
    #[must_use]
    pub fn line(&self) -> Option<u32> {
        self.line
    }
}

impl From<ScanError> for YamlError {
    fn from(error: ScanError) -> Self {
        let reason = match error.kind() {
            ErrorKind::RecursionLimitExceeded => Reason::Depth,
            _ => Reason::Syntax(error.info()),
        };
        Self::at(line_of(error.marker()), reason)
    }
}

/// The line of a position, counted from 1.
pub(super) fn line_of(marker: &Marker) -> u32 {
    u32::try_from(marker.line()).unwrap_or(u32::MAX)
}

impl fmt::Display for YamlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(line) = self.line {
            write!(f, "line {line}: ")?;
        }
        match &self.reason {
            Reason::InvalidUtf8 => f.write_str("invalid UTF-8"),
            Reason::Utf16 => f.write_str("UTF-16 is not supported"),
            Reason::ControlCharacter(c) => {
                write!(
                    f,
                    "control character U+{:04X} is not allowed",
                    u32::from(*c)
                )
            }
            Reason::ByteOrderMark => f.write_str("byte order mark is not at the start of the file"),
            Reason::Version => f.write_str("%YAML directive is not 1.1"),
            Reason::UnknownDirective => f.write_str("unknown directive"),
            Reason::Binary => f.write_str("!!binary text is not valid UTF-8"),
            Reason::Tab => f.write_str("block collection is indented with a tab"),
            Reason::Surrogate => f.write_str("escape of a surrogate code point"),
            Reason::Depth => write!(f, "collections are nested deeper than {MAX_DEPTH} levels"),
            Reason::AliasNodes => {
                write!(f, "aliases expand to more than {MAX_ALIAS_NODES} nodes")
            }
            Reason::Syntax(message) => f.write_str(message),
            Reason::Unbalanced => f.write_str("unbalanced collections"),
        }
    }
}

impl Error for YamlError {}
