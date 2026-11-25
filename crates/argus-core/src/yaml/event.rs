//! The events of the first document.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use granit_parser::{
    ErrorKind, Event as ParserEvent, Marker, Options, Parser, ScalarStyle, Scanner, Span, StrInput,
    StructureStyle, Tag, TokenType, YamlVersion, options,
};

use super::directive::check_prefix;
use super::error::{Reason, YamlError, line_of};
use super::{MAX_DEPTH, MAX_NODES, MAX_TAG_BYTES, binary};

/// The prefix of the tags that `!!` abbreviates.
const CORE_PREFIX: &str = "tag:yaml.org,2002:";

/// The tokens that Go scans after the end of the first document: it looks two
/// tokens ahead of the one it reads.
const TOKENS_AFTER_FIRST_DOCUMENT: usize = 2;

/// One step of a walk over the tree of a document, with aliases unexpanded.
///
/// The line of a node is that of its first property (anchor or tag), or else
/// of its text; a node that the document leaves out has the line of what is
/// before or after it. A tag is there when the document states it, in the
/// short form (`!!int`) where there is one.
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
        /// What the document has here.
        alias: Arc<Alias>,
        /// The index of the event that has the anchor. It is lower than the
        /// index of the alias.
        target: usize,
    },
}

/// An alias as the document has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alias {
    /// The name of the anchor.
    pub name: Box<str>,
    /// The line, counted from 1.
    pub line: u32,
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

/// Checks that `input` is UTF-8 with the characters that a file may contain.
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
            Reason::Character(c),
        )),
        None => Ok(text),
    }
}

/// Tells whether a file may contain `c`: not a control character, apart from
/// the tab and the line breaks, not one of the two noncharacters that YAML
/// excludes, and not a separator that Go reads as a line break.
fn is_allowed(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r')
        || !(c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{fffe}' | '\u{ffff}'))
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

/// The byte offset of a position. The parser knows it for a text in memory.
fn offset(marker: &Marker) -> Result<usize, YamlError> {
    let internal = || YamlError::at(line_of(marker), Reason::Internal);
    marker.byte_offset().ok_or_else(internal)
}

/// A part of `text` that a position of the parser limits.
fn part(text: &str, range: Range<usize>) -> Result<&str, YamlError> {
    text.get(range)
        .ok_or(YamlError::new(None, Reason::Internal))
}

/// What is written at `span`.
fn written<'t>(text: &'t str, span: &Span) -> Result<&'t str, YamlError> {
    part(text, offset(&span.start)?..offset(&span.end)?)
}

/// What follows the last line break of `text`.
fn last_line(text: &str) -> &str {
    text.rsplit(['\n', '\r']).next().unwrap_or_default()
}

/// The byte order marks at the start of `text`, in bytes: the mark of the
/// encoding, and one more that Go skips.
fn start_marks(text: &str) -> usize {
    let marks = text.chars().take(2).take_while(|&c| c == '\u{feff}');
    marks.map(char::len_utf8).sum()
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
    /// The collections that are open, and the flow collections among them,
    /// which are the innermost ones.
    depth: usize,
    flow_depth: usize,
    /// The text of every empty scalar.
    empty: Arc<str>,
    /// How far the text is searched for tabs in the indentation.
    indented: usize,
    /// How far the text is searched for byte order marks.
    unmarked: usize,
    /// The nodes of the events; each alias is at least one.
    nodes: usize,
    /// The bytes of the tags.
    tag_bytes: usize,
}

impl<'a> Reader<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            parser: Parser::new_from_str_with_options(text, parser_options(text)),
            events: Vec::new(),
            anchors: HashMap::new(),
            depth: 0,
            flow_depth: 0,
            empty: Arc::from(""),
            indented: 0,
            unmarked: start_marks(text),
            nodes: 0,
            tag_bytes: 0,
        }
    }

    /// Reads the first document, and checks what follows it.
    fn read_document(&mut self) -> Result<(), YamlError> {
        while let Some((event, span)) = self.next()? {
            match event {
                ParserEvent::StreamStart => {}
                ParserEvent::StreamEnd => return self.check_marks(self.text.len()),
                ParserEvent::DocumentStart(_, version) => {
                    self.check_prefix(0..offset(&span.start)?, version)?;
                }
                ParserEvent::DocumentEnd => return self.check_rest(&span),
                event => self.add(event, &span)?,
            }
        }
        Ok(())
    }

    fn next(&mut self) -> Result<Option<(ParserEvent<'a>, Span)>, YamlError> {
        let event = self.parser.next_event().transpose();
        event.map_err(|e| YamlError::from_scan(&e))
    }

    /// Checks the directives of a document whose prefix is at `range`.
    fn check_prefix(
        &self,
        range: Range<usize>,
        version: Option<YamlVersion>,
    ) -> Result<(), YamlError> {
        let line = next_line(part(self.text, 0..range.start)?);
        check_prefix(part(self.text, range)?, line, version)
    }

    /// Checks what follows the first document, whose end is at `end`.
    fn check_rest(&mut self, end: &Span) -> Result<(), YamlError> {
        let prefix = offset(&end.end)?;
        // The end is empty when no `...` stands there.
        let explicit = !end.is_empty();
        let (marker, followed) = match self.parser.next_event() {
            None | Some(Ok((ParserEvent::StreamEnd, _))) => {
                return self.check_marks(self.text.len());
            }
            Some(Ok((ParserEvent::DocumentStart(_, version), span))) => {
                let start = offset(&span.start)?;
                self.check_marks(start)?;
                self.check_prefix(prefix..start, version)?;
                (if explicit { end.start } else { span.start }, true)
            }
            // Go accepts directives after `...` that no document follows, as
            // far as it scans them.
            Some(Err(e))
                if explicit
                    && *e.kind() == ErrorKind::ExpectedDocumentStart
                    && offset(e.marker())? == self.text.len() =>
            {
                self.check_marks(self.text.len())?;
                (end.start, false)
            }
            Some(Err(e)) => return Err(YamlError::from_scan(&e)),
            Some(Ok((_, span))) => {
                return Err(YamlError::at(line_of(&span.start), Reason::Internal));
            }
        };
        let rest = part(self.text, offset(&marker)?..self.text.len())?;
        check_tokens(rest, followed).map_err(|e| e.after(line_of(&marker).saturating_sub(1)))
    }

    fn add(&mut self, event: ParserEvent<'a>, span: &Span) -> Result<(), YamlError> {
        let start = span
            .tag_start
            .as_ref()
            .filter(|tag| tag.index() < span.start.index())
            .unwrap_or(&span.start);
        let line = line_of(start);
        if event.is_node() {
            self.nodes = self.nodes.saturating_add(1);
            if self.nodes > MAX_NODES {
                return Err(YamlError::at(line, Reason::Nodes));
            }
        }
        let event = match event {
            ParserEvent::Scalar(value, style, id, tag) => {
                self.define(id);
                check_escapes(self.text, style, span)?;
                if style == ScalarStyle::Plain {
                    check_comments(self.text, span)?;
                    let property = id != 0 || tag.is_some();
                    if property && self.flow_depth > 0 && value.starts_with(':') {
                        return Err(YamlError::at(line_of(&span.start), Reason::Colon));
                    }
                } else if value.contains('\u{feff}') {
                    self.check_marks(offset(&span.start)?)?;
                    self.unmarked = offset(&span.end)?;
                }
                let line = line.min(self.scalar_line(&value, style, span)?);
                let tag = self.tag(tag.as_deref(), line)?;
                let value = self.scalar_text(value, style, span)?;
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
                self.open(style, line)?;
                let tag = self.tag(tag.as_deref(), line)?;
                Event::SeqStart {
                    tag,
                    anchor: None,
                    line,
                }
            }
            ParserEvent::MappingStart(style, id, tag) => {
                self.define(id);
                self.check_indentation(style, false, span)?;
                self.open(style, line)?;
                let tag = self.tag(tag.as_deref(), line)?;
                Event::MapStart {
                    tag,
                    anchor: None,
                    line,
                }
            }
            ParserEvent::SequenceEnd => {
                self.close();
                Event::SeqEnd
            }
            ParserEvent::MappingEnd => {
                self.close();
                Event::MapEnd
            }
            ParserEvent::Anchor(_, name) => {
                let after = part(self.text, offset(&span.end)?..self.text.len())?;
                // An alias with a name that is refused here has no anchor.
                if go_name(&name, after) != Some(&*name) {
                    return Err(YamlError::at(line, Reason::Name));
                }
                self.name_anchor(&name, line);
                return Ok(());
            }
            ParserEvent::Alias(id) => {
                let internal = || YamlError::at(line, Reason::Internal);
                let target = self.anchors.get(&id).copied().ok_or_else(internal)?;
                let name = written(self.text, span)?
                    .strip_prefix('*')
                    .ok_or_else(internal)?;
                Event::Alias {
                    alias: Arc::new(Alias {
                        name: name.into(),
                        line,
                    }),
                    target,
                }
            }
            // The parser gives these between the documents or not at all.
            _ => return Err(YamlError::at(line, Reason::Internal)),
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

    /// Gives the last event the name of its anchor, which is on line `at`.
    fn name_anchor(&mut self, name: &str, at: u32) {
        if let Some(
            Event::Scalar { anchor, line, .. }
            | Event::SeqStart { anchor, line, .. }
            | Event::MapStart { anchor, line, .. },
        ) = self.events.last_mut()
        {
            *anchor = Some(name.into());
            *line = at.min(*line);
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
        let start = offset(&span.start)?;
        let after = part(self.text, start..self.text.len())?;
        if style == StructureStyle::Flow || (sequence && !is_block_entry(after)) {
            return Ok(());
        }
        let before = part(self.text, self.indented..start)?;
        if last_line(before).contains('\t') {
            return Err(YamlError::at(line_of(&span.start), Reason::Tab));
        }
        self.indented = start;
        Ok(())
    }

    /// The line of a scalar. The position of a block scalar is that of its
    /// content, when it has some; its line is that of its header, which
    /// nothing but blanks separates from the content.
    fn scalar_line(&self, value: &str, style: ScalarStyle, span: &Span) -> Result<u32, YamlError> {
        let line = line_of(&span.start);
        if !matches!(style, ScalarStyle::Literal | ScalarStyle::Folded) {
            return Ok(line);
        }
        if value.trim_matches('\n').is_empty() && written(self.text, span)?.starts_with(['|', '>'])
        {
            return Ok(line);
        }
        let before = part(self.text, 0..offset(&span.start)?)?;
        let header = before.trim_end_matches([' ', '\t', '\n', '\r']);
        let blanks = part(before, header.len()..before.len())?;
        Ok(line.saturating_sub(next_line(blanks).saturating_sub(1)))
    }

    /// Opens a collection. One inside a flow collection is a flow collection.
    fn open(&mut self, style: StructureStyle, line: u32) -> Result<(), YamlError> {
        self.depth = self.depth.saturating_add(1);
        if self.depth > MAX_DEPTH {
            return Err(YamlError::at(line, Reason::Depth));
        }
        if style == StructureStyle::Flow {
            self.flow_depth = self.flow_depth.saturating_add(1);
        }
        Ok(())
    }

    /// Closes the innermost collection.
    fn close(&mut self) {
        self.depth = self.depth.saturating_sub(1);
        self.flow_depth = self.flow_depth.saturating_sub(1);
    }

    /// Refuses a byte order mark between the last quoted or block scalar and
    /// the byte offset `to`.
    ///
    /// Go keeps a mark as text, also in front of a key, or loses it. Only the
    /// text of a quoted or a block scalar may have one. The marks of a later
    /// document are not searched: its scalars are not read.
    fn check_marks(&mut self, to: usize) -> Result<(), YamlError> {
        if let Some(at) = part(self.text, self.unmarked..to)?.find('\u{feff}') {
            let before = part(self.text, 0..self.unmarked.saturating_add(at))?;
            return Err(YamlError::at(next_line(before), Reason::ByteOrderMark));
        }
        self.unmarked = to;
        Ok(())
    }

    /// The text of a scalar. The parser gives `~` for a scalar that is not
    /// there; only a `~` that is written has the position of one.
    fn scalar_text(
        &self,
        value: Cow<'_, str>,
        style: ScalarStyle,
        span: &Span,
    ) -> Result<Arc<str>, YamlError> {
        let absent = style == ScalarStyle::Plain
            && value == "~"
            && !written(self.text, span)?.starts_with('~');
        Ok(if absent || value.is_empty() {
            Arc::clone(&self.empty)
        } else {
            Arc::from(value)
        })
    }

    /// The tag of a node. Its length is checked before it is copied: a
    /// `%TAG` directive makes a long tag of a short one.
    fn tag(&mut self, tag: Option<&Tag>, line: u32) -> Result<Option<Arc<str>>, YamlError> {
        let Some(tag) = tag else { return Ok(None) };
        let (prefix, suffix) = tag.parts();
        self.tag_bytes = self
            .tag_bytes
            .saturating_add(prefix.len())
            .saturating_add(suffix.len());
        if self.tag_bytes > MAX_TAG_BYTES {
            return Err(YamlError::at(line, Reason::TagBytes));
        }
        Ok(Some(short_tag(tag)))
    }
}

/// Checks the tokens that Go scans after the first document. `rest` starts
/// with the marker that ends it, and `followed` tells that a document follows,
/// whose version is checked.
fn check_tokens(rest: &str, followed: bool) -> Result<(), YamlError> {
    let tokens = Scanner::with_options(StrInput::new(rest), parser_options(rest));
    // The start of the stream and the marker come first.
    let mut left = TOKENS_AFTER_FIRST_DOCUMENT.saturating_add(2);
    // Go scans an implicit key before it knows that it is one. The parser
    // gives the tokens that start the mapping and the key first, with an empty
    // position, so they do not count. A start of a mapping counts until the
    // next token is that of an implicit key.
    let mut mapping = false;
    for token in tokens {
        if left == 0 && !mapping {
            break;
        }
        let token = token.map_err(|e| YamlError::from_scan(&e))?;
        let (span, token) = token.into_parts();
        left = match token {
            TokenType::Key if span.is_empty() => left.saturating_add(usize::from(mapping)),
            _ => left.saturating_sub(1),
        };
        mapping = span.is_empty()
            && matches!(
                token,
                TokenType::BlockMappingStart | TokenType::FlowMappingStart
            );
        let reason = match token {
            TokenType::BlockSequenceStart | TokenType::BlockMappingStart
                if last_line(part(rest, 0..offset(&span.start)?)?).contains('\t') =>
            {
                Reason::Tab
            }
            TokenType::Scalar(style, _) => {
                check_escapes(rest, style, &span)?;
                continue;
            }
            // Go reads no more than the name.
            TokenType::Anchor(name) | TokenType::Alias(name)
                if go_name(&name, part(rest, offset(&span.end)?..rest.len())?).is_none() =>
            {
                Reason::Name
            }
            TokenType::ReservedDirective(..) => Reason::UnknownDirective,
            TokenType::VersionDirective(major, minor) if !followed && (major, minor) != (1, 1) => {
                Reason::Version
            }
            _ => continue,
        };
        return Err(YamlError::at(line_of(&span.start), reason));
    }
    Ok(())
}

/// The name that Go reads for the anchor or the alias that the parser reads as
/// `name`, with `after` behind it. `None` when Go refuses it.
///
/// The parser ends a name at a blank, a line break or a flow indicator. Go
/// refuses one at an opening bracket or a byte order mark. It also ends a name
/// at a character that is not ASCII, and before the colons that it then would
/// end with; what follows has to be one of those colons.
fn go_name<'n>(name: &'n str, after: &str) -> Option<&'n str> {
    let ascii = name.split(|c: char| !c.is_ascii()).next()?;
    let read = ascii.trim_end_matches(':');
    let followed = if read.len() == name.len() {
        !after.starts_with(['[', '{', '\u{feff}'])
    } else {
        read.len() < ascii.len()
    };
    (followed && !read.is_empty()).then_some(read)
}

/// Refuses a comment between the lines of the plain scalar at `span`.
///
/// Go ends the text before a comment. The parser reads over one whose line has
/// a tab in the indentation of the text, and goes on with the next line.
fn check_comments(text: &str, span: &Span) -> Result<(), YamlError> {
    let scalar = written(text, span)?;
    for (at, _) in scalar.match_indices(['\n', '\r']) {
        let end = at.saturating_add(1);
        let rest = part(scalar, end..scalar.len())?;
        if rest.trim_start_matches([' ', '\t']).starts_with('#') {
            let start = offset(&span.start)?;
            let before = part(text, 0..start.saturating_add(end))?;
            return Err(YamlError::at(next_line(before), Reason::Comment));
        }
    }
    Ok(())
}

/// Refuses an escape of half a surrogate pair in a double-quoted scalar.
/// The parser reads a pair of them as one character, Go does not.
fn check_escapes(text: &str, style: ScalarStyle, span: &Span) -> Result<(), YamlError> {
    if style != ScalarStyle::DoubleQuoted {
        return Ok(());
    }
    let mut rest = written(text, span)?;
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

/// A tag in its short form, as Go writes it.
fn short_tag(tag: &Tag) -> Arc<str> {
    let full = format!("{}{}", tag.handle(), tag.suffix());
    match full.strip_prefix(CORE_PREFIX) {
        Some(name) => format!("!!{name}").into(),
        None => full.into(),
    }
}
