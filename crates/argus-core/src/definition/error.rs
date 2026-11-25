//! The errors and the warnings of query files.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use crate::yaml::YamlError;

/// The most characters of the file's text that a message repeats.
const SHOWN_CHARS: usize = 40;

/// The error of [`parse_file`](super::parse_file): the file is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionError(Kind);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Yaml(YamlError),
    Definition { line: u32, reason: Reason },
}

/// Why a definition is refused. The texts are ready to be shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Reason {
    /// The value is of another type. `key` is the key that has it, in quotes.
    Expected {
        what: &'static str,
        key: Option<String>,
        found: String,
    },
    /// The text is not of the type that the tag states.
    Tag {
        text: String,
        tag: String,
    },
    Base64,
    /// The key is there twice; the number is the line of the first.
    Repeated {
        key: String,
        first: u32,
    },
    Merge,
}

/// A refusal of the decoder, before it is the error of a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Failure {
    pub(super) line: u32,
    pub(super) reason: Reason,
}

impl Failure {
    pub(super) fn at(line: u32, reason: Reason) -> Self {
        Self { line, reason }
    }
}

impl From<Failure> for DefinitionError {
    fn from(Failure { line, reason }: Failure) -> Self {
        Self(Kind::Definition { line, reason })
    }
}

impl DefinitionError {
    /// The line of the file that the error refers to, counted from 1. A file
    /// that is not text at all has none.
    #[must_use]
    pub fn line(&self) -> Option<u32> {
        match &self.0 {
            Kind::Yaml(e) => e.line(),
            Kind::Definition { line, .. } => Some(*line),
        }
    }
}

impl From<YamlError> for DefinitionError {
    fn from(error: YamlError) -> Self {
        Self(Kind::Yaml(error))
    }
}

impl fmt::Display for DefinitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Kind::Yaml(e) => e.fmt(f),
            Kind::Definition { line, reason } => write!(f, "line {line}: {reason}"),
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Expected {
                what,
                key: Some(key),
                found,
            } => write!(f, "expected {what} for {key}, found {found}"),
            Self::Expected {
                what,
                key: None,
                found,
            } => write!(f, "expected {what}, found {found}"),
            Self::Tag { text, tag } => write!(f, "{text} is not valid for the tag {tag}"),
            Self::Base64 => f.write_str("!!binary text is not valid base64"),
            Self::Repeated { key, first } => {
                write!(f, "mapping key {key} is already on line {first}")
            }
            Self::Merge => f.write_str("merge key needs a mapping or a list of mappings"),
        }
    }
}

impl Error for DefinitionError {}

/// `text` in quotes, cut when it is long, with control characters escaped.
pub(super) fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    let mut chars = text.chars();
    for c in chars.by_ref().take(SHOWN_CHARS) {
        if c.is_control() {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out.push_str(if chars.next().is_some() {
        "...\""
    } else {
        "\""
    });
    out
}

/// What [`parse_file`](super::parse_file) reports about a column of a file
/// that it accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Warning {
    pub(super) query: Arc<str>,
    pub(super) column: Arc<str>,
    pub(super) line: u32,
    pub(super) problem: Problem,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Problem {
    NoUsage,
    UnknownUsage(Arc<str>),
    /// `metrics_mapping` cannot be read.
    Mapping(Reason),
}

/// What a [`Warning`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WarningKind {
    /// The column has no usage, or an empty one.
    MissingUsage,
    /// The usage is none of those that pg_argus knows.
    UnknownUsage,
    /// `metrics_mapping` cannot be read as a map of numbers and is ignored.
    IgnoredMapping,
}

impl Warning {
    /// The key of the query.
    #[must_use]
    pub fn query(&self) -> &str {
        &self.query
    }

    /// The key of the column.
    #[must_use]
    pub fn column(&self) -> &str {
        &self.column
    }

    /// The line of the file, counted from 1.
    #[must_use]
    pub fn line(&self) -> u32 {
        self.line
    }

    /// What the warning is about.
    #[must_use]
    pub fn kind(&self) -> WarningKind {
        match self.problem {
            Problem::NoUsage => WarningKind::MissingUsage,
            Problem::UnknownUsage(_) => WarningKind::UnknownUsage,
            Problem::Mapping(_) => WarningKind::IgnoredMapping,
        }
    }
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "line {}: query {}, column {}: ",
            self.line,
            quoted(&self.query),
            quoted(&self.column)
        )?;
        match &self.problem {
            Problem::NoUsage => f.write_str("column has no usage and is not mapped"),
            Problem::UnknownUsage(usage) => write!(
                f,
                "usage {} is unknown, column is not mapped",
                quoted(usage)
            ),
            Problem::Mapping(reason) => write!(f, "metrics_mapping is ignored: {reason}"),
        }
    }
}
