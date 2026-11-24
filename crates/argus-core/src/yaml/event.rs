//! The events of the first document.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use granit_parser::{
    Event as ParserEvent, Options, Parser, ScalarStyle, Scanner, Span, StrInput, StructureStyle,
    Tag, TokenType, YamlVersion, options,
};

use super::directive::check_prefix;
use super::error::{Reason, YamlError, line_of};
use super::{MAX_DEPTH, binary};

/// The prefix of the tags that `!!` abbreviates.
const CORE_PREFIX: &str = "tag:yaml.org,2002:";

/// The tokens that Go scans after the end of the first document: it looks two
/// tokens ahead of the one it reads.
const TOKENS_AFTER_FIRST_DOCUMENT: usize = 2;

/// One step of a walk over the tree of a document, with aliases unexpanded.
///
/// The line of a node is that of its first property (anchor or tag), or else
/// of its text; a node that the document leaves out has the line of what is
/// before or after it. A tag is there when the document states it, in the short form
/// (`!!int`) where there is one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A scalar.
    Scalar {
        /// The text, empty when the document has none.
        value: Arc<str>,
        /// The text is neither quoted nor a block scalar.
        plain: bool,
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The name of the anchor.
        anchor: Option<Box<str>>,
        /// The line, counted from 1.
        line: u32,
    },
    /// The start of a sequence.
    SeqStart {
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The name of the anchor.
        anchor: Option<Box<str>>,
        /// The line, counted from 1.
        line: u32,
    },
    /// The end of the innermost sequence.
    SeqEnd,
    /// The start of a mapping: a key and its value follow in turn.
    MapStart {
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The name of the anchor.
        anchor: Option<Box<str>>,
        /// The line, counted from 1.
        line: u32,
    },
    /// The end of the innermost mapping.
    MapEnd,
    /// An alias.
    Alias {
        /// The name of the anchor.
        name: Box<str>,
        /// The index of the event that has the anchor. It is lower than the
        /// index of the alias.
        target: usize,
        /// The line, counted from 1.
        line: u32,
    },
}

/// Reads the events of the first document of `input`. There are none when the
/// input has no document.
///
/// # Errors
///
/// Returns an error when the input is not a file that pg_argus reads (design
/// section 5), also when the reason is after the first document.
pub fn events(input: &[u8]) -> Result<Vec<Event>, YamlError> {
    let text = check_text(input)?;
    let mut reader = Reader::new(text);
    reader.read_document()?;
    Ok(reader.events)
}

/// Checks that `input` is UTF-8 without control characters.
///
/// The whole input is checked, so that it does not depend on how far the
/// parser reads. The parser also takes a NUL for the end of the input.
fn check_text(input: &[u8]) -> Result<&str, YamlError> {
    if input.starts_with(b"\xff\xfe") || input.starts_with(b"\xfe\xff") {
        return Err(YamlError::new(None, Reason::Utf16));
    }
    let text = std::str::from_utf8(input).map_err(|e| {
        let valid = input.get(..e.valid_up_to()).unwrap_or_default();
        let valid = std::str::from_utf8(valid).unwrap_or_default();
        YamlError::at(next_line(valid), Reason::InvalidUtf8)
    })?;
    match text.char_indices().find(|&(_, c)| !is_allowed(c)) {
        Some((at, c)) => Err(YamlError::at(
            next_line(text.get(..at).unwrap_or_default()),
            Reason::ControlCharacter(c),
        )),
        None => Ok(text),
    }
}

/// Tells whether a file may contain `c`: not a control character, apart from
/// the tab and the line breaks, and not one of the two noncharacters that
/// YAML excludes.
fn is_allowed(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r') || !(c.is_control() || matches!(c, '\u{fffe}' | '\u{ffff}'))
}

/// The line, counted from 1, of what follows `text`.
fn next_line(text: &str) -> u32 {
    let bytes = text.as_bytes();
    let breaks = bytes.iter().enumerate().filter(|&(i, &b)| {
        // A CR and the LF after it are one break.
        b == b'\r' || (b == b'\n' && i.checked_sub(1).and_then(|i| bytes.get(i)) != Some(&b'\r'))
    });
    u32::try_from(breaks.count().saturating_add(1)).unwrap_or(u32::MAX)
}

/// What follows the last line break of `text`.
fn last_line(text: &str) -> &str {
    text.rsplit(['\n', '\r']).next().unwrap_or_default()
}

/// Tells whether `text` starts with the `-` of an entry of a block sequence.
fn is_block_entry(text: &str) -> bool {
    text.strip_prefix('-')
        .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\t', '\n', '\r']))
}

fn parser_options(text: &str) -> Options {
    // Go adds no line feed to a block scalar that ends the file without one,
    // unless its last line is blank.
    let end = last_line(text);
    let blank = !end.is_empty() && end.trim_matches([' ', '\t']).is_empty();
    options! {
        // Go reads a mark inside a document as text.
        bom_inside_document_as_content: true,
        block_scalar_eof_without_line_feed: !blank,
        emit_anchor_events: true,
        flow_nesting_limit: MAX_DEPTH,
        block_nesting_limit: MAX_DEPTH,
    }
}

struct Reader<'a> {
    text: &'a str,
    parser: Parser<'a, StrInput<'a>>,
    events: Vec<Event>,
    /// The event of each anchor, by the number that the parser gives it.
    anchors: HashMap<usize, usize>,
    /// The collections that are open.
    depth: usize,
    /// The text of every empty scalar.
    empty: Arc<str>,
    /// How far the text is searched for tabs in the indentation.
    indented: usize,
}

impl<'a> Reader<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            parser: Parser::new_from_str_with_options(text, parser_options(text)),
            events: Vec::new(),
            anchors: HashMap::new(),
            depth: 0,
            empty: Arc::from(""),
            indented: 0,
        }
    }

    /// Reads the first document, and checks what follows it.
    fn read_document(&mut self) -> Result<(), YamlError> {
        while let Some((event, span)) = self.next()? {
            match event {
                ParserEvent::StreamStart => {}
                ParserEvent::StreamEnd => break,
                ParserEvent::DocumentStart(_, version) => {
                    self.check_document_start(0, &span, version, true)?;
                }
                ParserEvent::DocumentEnd => return self.check_rest(&span),
                event => self.add(event, &span)?,
            }
        }
        Ok(())
    }

    fn next(&mut self) -> Result<Option<(ParserEvent<'a>, Span)>, YamlError> {
        Ok(self.parser.next_event().transpose()?)
    }

    /// Checks the directives of a document that starts at `span`, and whose
    /// prefix starts at the byte offset `from`.
    fn check_document_start(
        &self,
        from: usize,
        span: &Span,
        version: Option<YamlVersion>,
        first: bool,
    ) -> Result<(), YamlError> {
        let to = span.start.byte_offset().unwrap_or(self.text.len());
        let prefix = self.text.get(from..to).unwrap_or_default();
        let line = next_line(self.text.get(..from).unwrap_or_default());
        check_prefix(prefix, line, first, version)
    }

    /// Checks what follows the first document, whose end is at `end`.
    fn check_rest(&mut self, end: &Span) -> Result<(), YamlError> {
        let end_offset = end.end.byte_offset().unwrap_or(self.text.len());
        let Some((ParserEvent::DocumentStart(_, version), span)) = self.next()? else {
            return Ok(());
        };
        self.check_document_start(end_offset, &span, version, false)?;
        // The tokens after the marker that ends the first document: `...`
        // when there is one, and otherwise the `---` of the second.
        let marker = if end.is_empty() { &span } else { end };
        let from = marker.start.byte_offset().unwrap_or(self.text.len());
        let rest = self.text.get(from..).unwrap_or_default();
        let line = line_of(&marker.start).saturating_sub(1);
        let tokens = Scanner::with_options(StrInput::new(rest), parser_options(rest));
        // The start of the stream and the marker come first.
        for token in tokens.take(TOKENS_AFTER_FIRST_DOCUMENT.saturating_add(2)) {
            let (span, token) = token
                .map_err(|e| YamlError::from(e).after(line))?
                .into_parts();
            let start = span.start.byte_offset().unwrap_or_default();
            let before = rest.get(..start).unwrap_or_default();
            let reason = match token {
                TokenType::BlockSequenceStart | TokenType::BlockMappingStart
                    if last_line(before).contains('\t') =>
                {
                    Reason::Tab
                }
                TokenType::ReservedDirective(..) => Reason::UnknownDirective,
                TokenType::VersionDirective(major, minor) if (major, minor) != (1, 1) => {
                    Reason::Version
                }
                _ => continue,
            };
            return Err(YamlError::at(line_of(&span.start), reason).after(line));
        }
        Ok(())
    }

    fn add(&mut self, event: ParserEvent<'a>, span: &Span) -> Result<(), YamlError> {
        let start = span
            .tag_start
            .as_ref()
            .filter(|tag| tag.index() < span.start.index())
            .unwrap_or(&span.start);
        let line = line_of(start);
        let event = match event {
            ParserEvent::Scalar(value, style, id, tag) => {
                self.define(id);
                self.check_escapes(style, span)?;
                let line = line.min(self.scalar_line(&value, style, span));
                let value = self.scalar_text(value, style, span);
                let tag = tag.as_deref().map(short_tag);
                if tag.as_deref() == Some("!!binary")
                    && binary::decode(&value).is_some_and(|b| std::str::from_utf8(&b).is_err())
                {
                    return Err(YamlError::at(line, Reason::Binary));
                }
                Event::Scalar {
                    value,
                    plain: style == ScalarStyle::Plain,
                    tag,
                    anchor: None,
                    line,
                }
            }
            ParserEvent::SequenceStart(style, id, tag) => {
                self.define(id);
                self.check_indentation(style, true, span)?;
                self.open(line)?;
                Event::SeqStart {
                    tag: tag.as_deref().map(short_tag),
                    anchor: None,
                    line,
                }
            }
            ParserEvent::MappingStart(style, id, tag) => {
                self.define(id);
                self.check_indentation(style, false, span)?;
                self.open(line)?;
                Event::MapStart {
                    tag: tag.as_deref().map(short_tag),
                    anchor: None,
                    line,
                }
            }
            ParserEvent::SequenceEnd => {
                self.depth = self.depth.saturating_sub(1);
                Event::SeqEnd
            }
            ParserEvent::MappingEnd => {
                self.depth = self.depth.saturating_sub(1);
                Event::MapEnd
            }
            ParserEvent::Anchor(_, name) => {
                self.name_anchor(&name, span);
                return Ok(());
            }
            ParserEvent::Alias(id) => {
                let target = self.anchors.get(&id).copied();
                let name = span.slice(self.text).and_then(|s| s.strip_prefix('*'));
                let (Some(target), Some(name)) = (target, name) else {
                    return Err(YamlError::at(line, Reason::Unbalanced));
                };
                Event::Alias {
                    name: name.into(),
                    target,
                    line,
                }
            }
            // The parser gives these between the documents or not at all.
            _ => return Err(YamlError::at(line, Reason::Unbalanced)),
        };
        self.events.push(event);
        Ok(())
    }

    /// Notes that the next event has the anchor `id`, when there is one.
    fn define(&mut self, id: usize) {
        if id != 0 {
            self.anchors.insert(id, self.events.len());
        }
    }

    /// Gives the last event the name of its anchor, which starts at `span`.
    fn name_anchor(&mut self, name: &str, span: &Span) {
        if let Some(
            Event::Scalar { anchor, line, .. }
            | Event::SeqStart { anchor, line, .. }
            | Event::MapStart { anchor, line, .. },
        ) = self.events.last_mut()
        {
            *anchor = Some(name.into());
            *line = line_of(&span.start).min(*line);
        }
    }

    /// Refuses a block collection whose line has a tab before it. The parser
    /// accepts some of them, Go none.
    ///
    /// A sequence that is indented no more than its key has no start of its
    /// own: its position is after the first `-`, where a tab is accepted.
    fn check_indentation(
        &mut self,
        style: StructureStyle,
        sequence: bool,
        span: &Span,
    ) -> Result<(), YamlError> {
        let start = span.start.byte_offset().unwrap_or(self.indented);
        let after = self.text.get(start..).unwrap_or_default();
        if style == StructureStyle::Flow || (sequence && !is_block_entry(after)) {
            return Ok(());
        }
        let before = self.text.get(self.indented..start).unwrap_or_default();
        if last_line(before).contains('\t') {
            return Err(YamlError::at(line_of(&span.start), Reason::Tab));
        }
        self.indented = start;
        Ok(())
    }

    /// Refuses an escape of half a surrogate pair in a double-quoted scalar.
    /// The parser reads a pair of them as one character, Go does not.
    fn check_escapes(&self, style: ScalarStyle, span: &Span) -> Result<(), YamlError> {
        if style != ScalarStyle::DoubleQuoted {
            return Ok(());
        }
        let mut rest = span.slice(self.text).unwrap_or_default();
        while let Some((_, escape)) = rest.split_once('\\') {
            let mut chars = escape.chars();
            if chars.next() == Some('u')
                && chars.next().is_some_and(|c| c.eq_ignore_ascii_case(&'d'))
                && chars
                    .next()
                    .is_some_and(|c| matches!(c, '8'..='9' | 'a'..='f' | 'A'..='F'))
            {
                return Err(YamlError::at(line_of(&span.start), Reason::Surrogate));
            }
            rest = escape.get(1..).unwrap_or_default();
        }
        Ok(())
    }

    /// The line of a scalar. The position of a block scalar is that of its
    /// content, when it has some; its line is that of its header, which
    /// nothing but blanks separates from the content.
    fn scalar_line(&self, value: &str, style: ScalarStyle, span: &Span) -> u32 {
        let line = line_of(&span.start);
        if !matches!(style, ScalarStyle::Literal | ScalarStyle::Folded) {
            return line;
        }
        let written = span.slice(self.text).unwrap_or_default();
        if value.trim_matches('\n').is_empty() && written.starts_with(['|', '>']) {
            return line;
        }
        let start = span.start.byte_offset().unwrap_or_default();
        let before = self.text.get(..start).unwrap_or_default();
        let header = before.trim_end_matches([' ', '\t', '\n', '\r']);
        let blanks = before.get(header.len()..).unwrap_or_default();
        line.saturating_sub(next_line(blanks).saturating_sub(1))
    }

    /// Opens a collection.
    fn open(&mut self, line: u32) -> Result<(), YamlError> {
        self.depth = self.depth.saturating_add(1);
        if self.depth > MAX_DEPTH {
            return Err(YamlError::at(line, Reason::Depth));
        }
        Ok(())
    }

    /// The text of a scalar. The parser gives `~` for a scalar that is not
    /// there; only a `~` that is written has the position of one.
    fn scalar_text(&self, value: Cow<'_, str>, style: ScalarStyle, span: &Span) -> Arc<str> {
        let absent = style == ScalarStyle::Plain
            && value == "~"
            && !span
                .slice(self.text)
                .is_some_and(|written| written.starts_with('~'));
        if absent || value.is_empty() {
            Arc::clone(&self.empty)
        } else {
            Arc::from(value)
        }
    }
}

/// A tag in its short form, as Go writes it.
fn short_tag(tag: &Tag) -> Arc<str> {
    let full = format!("{}{}", tag.handle(), tag.suffix());
    match full.strip_prefix(CORE_PREFIX) {
        Some(name) => format!("!!{name}").into(),
        None => full.into(),
    }
}
