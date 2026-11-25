//! The tree of the first document.

use std::sync::Arc;

use super::error::{Reason, YamlError};
use super::event::{Alias, Event, events};
use super::{MAX_ALIAS_TEXT, MAX_DEPTH, MAX_NODES};

/// A node of the tree, with aliases expanded.
///
/// The tags and the lines are those of [`Event`]. A node that an alias stands
/// for has the line of the anchor, and the alias with its own line. That node
/// alone has it, not what it contains. It is kept because Go does not always
/// treat an alias as what it stands for: it compares alias keys by name, and
/// merges no sequence through an alias.
///
/// The text may have any character, also U+0000 and control characters: they
/// come from the escapes of a double-quoted scalar. A tag may have them from
/// `%` escapes such as `%00`.
///
/// `Clone`, `Drop`, `Debug` and `PartialEq` recurse as deep as the tree, at
/// most 256 nodes. They are tested with a stack of 2 MiB, `Debug` also in its
/// alternate form; nothing is known about a smaller stack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    /// A scalar.
    Scalar {
        /// The text, empty when the document has none.
        value: Arc<str>,
        /// The text is neither quoted nor a block scalar.
        plain: bool,
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The line, counted from 1.
        line: u32,
        /// The alias, when the document has one here.
        alias: Option<Arc<Alias>>,
    },
    /// A sequence.
    Seq {
        /// The nodes.
        items: Vec<Node>,
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The line, counted from 1.
        line: u32,
        /// The alias, when the document has one here.
        alias: Option<Arc<Alias>>,
    },
    /// A mapping.
    Map {
        /// The keys and their values, in the order of the document. Merge
        /// keys and repeated keys are kept.
        entries: Vec<(Node, Node)>,
        /// The tag, when the document states one.
        tag: Option<Arc<str>>,
        /// The line, counted from 1.
        line: u32,
        /// The alias, when the document has one here.
        alias: Option<Arc<Alias>>,
    },
}

impl Node {
    /// The line of the node, counted from 1.
    #[must_use]
    pub fn line(&self) -> u32 {
        match self {
            Self::Scalar { line, .. } | Self::Seq { line, .. } | Self::Map { line, .. } => *line,
        }
    }

    /// The tag of the node, when the document states one.
    #[must_use]
    pub fn tag(&self) -> Option<&str> {
        match self {
            Self::Scalar { tag, .. } | Self::Seq { tag, .. } | Self::Map { tag, .. } => {
                tag.as_deref()
            }
        }
    }

    /// The alias, when the document has one here.
    #[must_use]
    pub fn alias(&self) -> Option<&Alias> {
        match self {
            Self::Scalar { alias, .. } | Self::Seq { alias, .. } | Self::Map { alias, .. } => {
                alias.as_deref()
            }
        }
    }
}

/// Reads the tree of the first document of `input`. `None` when the input has
/// no document.
///
/// # Errors
///
/// Returns an error when the input is not a file that pg_argus reads (design
/// section 5).
pub fn parse(input: &[u8]) -> Result<Option<Node>, YamlError> {
    build(&events(input)?)
}

/// A collection that is open.
enum Frame {
    Seq {
        items: Vec<Node>,
    },
    Map {
        entries: Vec<(Node, Node)>,
        key: Option<Node>,
    },
}

/// An open collection with what its start stated.
struct Open {
    frame: Frame,
    tag: Option<Arc<str>>,
    line: u32,
    alias: Option<Arc<Alias>>,
}

/// A position in the events: the document, or an alias that is being
/// expanded.
struct Cursor {
    next: usize,
    /// The collections that this cursor opened and did not close. The node of
    /// the cursor is complete when none is left.
    open: usize,
    /// The alias that the next node stands for.
    alias: Option<Arc<Alias>>,
    /// The line of the outermost alias, for errors.
    line: Option<u32>,
}

/// Builds the tree, replaying the events of an anchor for each of its aliases.
///
/// An anchor that contains its own alias never ends; the limits stop it. Each
/// cursor but the first stands inside a collection that the one before it
/// opened, so the cursors are no more than the open collections.
fn build(events: &[Event]) -> Result<Option<Node>, YamlError> {
    let mut cursors = vec![Cursor {
        next: 0,
        open: 0,
        alias: None,
        line: None,
    }];
    let mut stack: Vec<Open> = Vec::new();
    let mut nodes: usize = 0;
    let mut alias_text: usize = 0;
    while let Some(cursor) = cursors.last_mut() {
        let Some(event) = events.get(cursor.next) else {
            break;
        };
        cursor.next = cursor.next.saturating_add(1);
        let alias = cursor.alias.take();
        if let Event::Scalar { line, .. }
        | Event::SeqStart { line, .. }
        | Event::MapStart { line, .. } = event
        {
            nodes = nodes.saturating_add(1);
            if nodes > MAX_NODES {
                let line = cursor.line.unwrap_or(*line);
                return Err(YamlError::at(line, Reason::Nodes));
            }
        }
        if let (Event::Scalar { value, .. }, Some(line)) = (event, cursor.line) {
            alias_text = alias_text.saturating_add(value.len());
            if alias_text > MAX_ALIAS_TEXT {
                return Err(YamlError::at(line, Reason::AliasText));
            }
        }
        let node = match event {
            Event::Scalar {
                value,
                plain,
                tag,
                line,
                ..
            } => Node::Scalar {
                value: Arc::clone(value),
                plain: *plain,
                tag: tag.clone(),
                line: *line,
                alias,
            },
            Event::SeqStart { tag, line, .. } | Event::MapStart { tag, line, .. } => {
                if stack.len() >= MAX_DEPTH {
                    let line = cursor.line.unwrap_or(*line);
                    return Err(YamlError::at(line, Reason::Depth));
                }
                let frame = match event {
                    Event::SeqStart { .. } => Frame::Seq { items: Vec::new() },
                    _ => Frame::Map {
                        entries: Vec::new(),
                        key: None,
                    },
                };
                cursor.open = cursor.open.saturating_add(1);
                stack.push(Open {
                    frame,
                    tag: tag.clone(),
                    line: *line,
                    alias,
                });
                continue;
            }
            Event::SeqEnd | Event::MapEnd => {
                cursor.open = cursor.open.saturating_sub(1);
                close(stack.pop())?
            }
            Event::Alias { alias, target } => {
                let line = cursor.line.unwrap_or(alias.line);
                cursors.push(Cursor {
                    next: *target,
                    open: 0,
                    alias: Some(Arc::clone(alias)),
                    line: Some(line),
                });
                continue;
            }
        };
        if cursor.open == 0 {
            cursors.pop();
        }
        match stack.last_mut().map(|open| &mut open.frame) {
            None => return Ok(Some(node)),
            Some(Frame::Seq { items }) => items.push(node),
            Some(Frame::Map { entries, key }) => match key.take() {
                None => *key = Some(node),
                Some(key) => entries.push((key, node)),
            },
        }
    }
    if events.is_empty() {
        Ok(None)
    } else {
        Err(YamlError::new(None, Reason::Internal))
    }
}

/// The node of a collection that ends.
fn close(open: Option<Open>) -> Result<Node, YamlError> {
    let unbalanced = || YamlError::new(None, Reason::Internal);
    let Open {
        frame,
        tag,
        line,
        alias,
    } = open.ok_or_else(unbalanced)?;
    match frame {
        Frame::Seq { items } => Ok(Node::Seq {
            items,
            tag,
            line,
            alias,
        }),
        Frame::Map { entries, key: None } => Ok(Node::Map {
            entries,
            tag,
            line,
            alias,
        }),
        Frame::Map { key: Some(_), .. } => Err(unbalanced()),
    }
}
