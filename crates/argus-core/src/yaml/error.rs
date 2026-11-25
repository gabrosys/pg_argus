//! The error of the reader.

use std::error::Error;
use std::fmt;

use granit_parser::{ErrorKind, Marker, ScanError};

use super::{MAX_ALIAS_TEXT, MAX_DEPTH, MAX_NODES, MAX_TAG_BYTES};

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
    /// A character that a file may not contain.
    Character(char),
    ByteOrderMark,
    Version,
    UnknownDirective,
    /// A plain scalar that starts with a colon, after a property.
    Colon,
    Binary,
    Tab,
    /// A comment between the lines of plain text.
    Comment,
    Surrogate,
    /// The name of an anchor or an alias.
    Name,
    Depth,
    Nodes,
    TagBytes,
    AliasText,
    /// A character that starts no token.
    Unexpected(char),
    /// Any other error of the parser.
    Syntax(&'static str),
    /// The parser gave what it never gives.
    Internal,
}

impl YamlError {
    pub(super) fn new(line: Option<u32>, reason: Reason) -> Self {
        Self { line, reason }
    }

    pub(super) fn at(line: u32, reason: Reason) -> Self {
        Self::new(Some(line), reason)
    }

    /// The error of the parser.
    pub(super) fn from_scan(error: &ScanError) -> Self {
        Self::at(line_of(error.marker()), reason_of(error.kind()))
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

/// The line of a position, counted from 1.
pub(super) fn line_of(marker: &Marker) -> u32 {
    u32::try_from(marker.line()).unwrap_or(u32::MAX)
}

/// The reason of an error of the parser. The texts of the parser are not
/// used: they do not follow the style of PostgreSQL.
fn reason_of(kind: &ErrorKind) -> Reason {
    use ErrorKind as K;
    Reason::Syntax(match kind {
        K::RecursionLimitExceeded => return Reason::Depth,
        K::UnsupportedYamlMajorVersion => return Reason::Version,
        K::BomInsideDocument => return Reason::ByteOrderMark,
        K::CommentInterceptedScalar => return Reason::Comment,
        K::TooManyReservedDirectiveParams { .. } => return Reason::UnknownDirective,
        K::UnexpectedCharacter { character } => return Reason::Unexpected(*character),
        K::InvalidLowSurrogateHexEscape
        | K::InvalidLowSurrogate
        | K::MissingLowSurrogate
        | K::UnpairedLowSurrogate => return Reason::Surrogate,

        K::UnexpectedEofFlowSequence
        | K::UnexpectedEofFlowMapping
        | K::UnexpectedEofImplicitFlowMapping
        | K::UnexpectedEofBlockSequence
        | K::UnexpectedEofBlockMapping
        | K::UnexpectedEof
        | K::ExpectedNodeContent => "expected a value",
        K::ExpectedBlockMappingKey => "expected a mapping key",
        K::ExpectedBlockSequenceEntry => "expected \"-\"",
        K::ExpectedFlowMappingSeparator => "expected \",\" or \"}\"",
        K::ExpectedFlowSequenceSeparator => "expected \",\" or \"]\"",
        K::ExpectedDocumentStart => "expected the start of a document",
        K::ExpectedWhitespace => "expected a space",

        K::DuplicateVersionDirective => "repeated %YAML directive",
        K::DuplicateTagDirective => "repeated %TAG directive",
        K::MissingDocumentEndBeforeDirective => "directive does not follow \"...\"",
        K::DirectiveByteLimitExceeded { .. } => "directive is too long",
        K::MissingYamlVersionSeparator | K::YamlVersionTooLong | K::MissingYamlVersion => {
            "invalid %YAML directive"
        }
        K::ExpectedTagDirectiveBang
        | K::InvalidGlobalTagCharacter
        | K::InvalidTagDirectiveTerminator => "invalid %TAG directive",
        K::MissingDirectiveName | K::InvalidDirectiveName | K::InvalidDirectiveTerminator => {
            "invalid directive"
        }

        K::UnknownAnchor => "alias refers to an undefined anchor",
        K::MissingAnchorOrAliasName => "anchor or alias has no name",
        K::UndeclaredTagHandle => "tag handle is not declared",
        K::ExpectedTagBang
        | K::InvalidTagTerminator
        | K::MissingTagUri
        | K::UnclosedVerbatimTag
        | K::InvalidTagEscape
        | K::InvalidTagUtf8LeadingByte
        | K::InvalidTagUtf8TrailingByte
        | K::InvalidTagUtf8 => "invalid tag",

        K::SimpleKeyExpected | K::InvalidSimpleKey => "mapping key is not followed by \":\"",
        K::MappingKeyNotAllowed => "mapping key is not allowed here",
        K::FlowMappingValueAdjacentCollection
        | K::InvalidColonPlacement
        | K::MappingValueNotAllowed => "mapping value is not allowed here",
        K::BlockEntryInFlowCollection | K::BlockSequenceEntryNotAllowed => {
            "sequence entry is not allowed here"
        }
        K::MisplacedFlowCollectionEnd | K::MismatchedFlowCollectionEnd { .. } => {
            "bracket does not match the open one"
        }
        K::UnclosedFlowCollection { .. } => "bracket is not closed",

        K::InvalidIndentation | K::InvalidQuotedScalarIndent | K::InvalidFlowScalarIndent => {
            "invalid indentation"
        }
        K::TabNotAllowed
        | K::TabInBlockIndentation
        | K::TabInIndentation
        | K::TabAtBlockScalarStart
        | K::TabInPlainScalar
        | K::InvalidBlockEntryWhitespace
        | K::InvalidMappingValueWhitespace => "tab is not allowed here",
        K::CommentNotSeparated => "comment does not follow a space",
        K::InvalidDocumentEnd => "unexpected text after \"...\"",

        K::ZeroBlockScalarIndent | K::InvalidBlockScalarHeader => "invalid block scalar header",
        K::InvalidBlockScalarIndent => "invalid indentation of a block scalar",
        K::UnclosedQuotedScalar => "quoted scalar is not closed",
        K::DocumentIndicatorInQuotedScalar => "document marker inside a quoted scalar",
        K::InvalidTrailingSingleQuotedScalar | K::InvalidTrailingDoubleQuotedScalar => {
            "unexpected text after a quoted scalar"
        }
        K::UnknownQuotedScalarEscape
        | K::InvalidQuotedScalarHexEscape
        | K::InvalidUnicodeEscape => "invalid escape in a quoted scalar",
        K::PlainScalarStartsWithDashFlowIndicator | K::UnexpectedEndOfPlainScalar => {
            "invalid plain scalar"
        }
        _ => "invalid syntax",
    })
}

impl fmt::Display for YamlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(line) = self.line {
            write!(f, "line {line}: ")?;
        }
        match &self.reason {
            Reason::InvalidUtf8 => f.write_str("invalid UTF-8"),
            Reason::Utf16 => f.write_str("UTF-16 is not supported"),
            Reason::Character(c) => {
                let what = match c {
                    '\u{2028}' => "line separator",
                    '\u{2029}' => "paragraph separator",
                    '\u{fffe}' | '\u{ffff}' => "noncharacter",
                    _ => "control character",
                };
                write!(f, "{what} U+{:04X} is not allowed", u32::from(*c))
            }
            Reason::ByteOrderMark => f.write_str("byte order mark is not at the start of the file"),
            Reason::Version => f.write_str("%YAML directive is not 1.1"),
            Reason::UnknownDirective => f.write_str("unknown directive"),
            Reason::Colon => f.write_str(
                "plain scalar after an anchor or tag starts with \":\" in a flow collection",
            ),
            Reason::Binary => f.write_str("!!binary text is not valid UTF-8"),
            Reason::Tab => f.write_str("block collection is indented with a tab"),
            Reason::Comment => f.write_str("comment inside a scalar"),
            Reason::Surrogate => f.write_str("escape of a surrogate code point"),
            Reason::Name => f.write_str("invalid anchor or alias name"),
            Reason::Depth => write!(f, "collections are nested deeper than {MAX_DEPTH} levels"),
            Reason::Nodes => write!(f, "document has more than {MAX_NODES} nodes"),
            Reason::TagBytes => write!(f, "tags have more than {MAX_TAG_BYTES} bytes"),
            Reason::AliasText => write!(
                f,
                "aliases expand to more than {MAX_ALIAS_TEXT} bytes of text"
            ),
            Reason::Unexpected(c) => write!(f, "unexpected character \"{c}\""),
            Reason::Syntax(message) => f.write_str(message),
            Reason::Internal => f.write_str("internal error of the YAML reader"),
        }
    }
}

impl Error for YamlError {}
