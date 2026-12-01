//! Reader of YAML files (design section 5).
//!
//! The Go implementation reads query files with `go.yaml.in/yaml/v4`. This
//! reader gives
//! the tree that Go gives, except for the differences that section 5 and
//! appendix D state, and leaves what a node means (null, numbers, merge keys,
//! repeated keys) to its user. It stands on the events of `granit-parser`.
//!
//! The reader runs inside PostgreSQL, where an overflow of the stack or an
//! abort restarts every backend, so its input is bounded in every direction:
//!
//! - Nothing here recurses: the parser is a state machine, and the tree is
//!   built with an explicit stack.
//! - Collections nest at most [`MAX_DEPTH`] deep, block and flow together and
//!   after aliases are expanded. That bounds the recursion of `Clone`, `Drop`,
//!   `Debug` and `PartialEq` of a [`Node`].
//! - A document has at most [`MAX_NODES`] nodes, after aliases are expanded.
//! - Its tags have at most [`MAX_TAG_BYTES`], and the text that its aliases
//!   expand to at most [`MAX_ALIAS_TEXT`]. The copies of a scalar share its
//!   text and its tag, so that they cost little here; the limit is for a user
//!   that copies them.
//!
//! The size of the input is for the caller to limit.
//!
//! Only the first document is read. What follows it is checked just far
//! enough to know that it starts another document; its first two tokens are
//! scanned, as Go does. Invalid UTF-8, control characters, noncharacters and
//! the separators U+2028 and U+2029 are refused in the whole input. They can
//! still come from escapes: see [`Node`].

mod binary;
mod directive;
mod error;
mod event;
pub(crate) mod scalar;
mod tree;

pub use error::YamlError;
pub use event::{Alias, Event, events};
pub use tree::{Node, parse};

/// The deepest nesting of collections that is accepted.
pub const MAX_DEPTH: usize = 255;

/// The most nodes that a document may have, after aliases are expanded. A
/// node that the document leaves out counts.
pub const MAX_NODES: usize = 100_000;

/// The most bytes that the tags of a document may have. Each is counted where
/// it is written, with the prefix that its handle stands for.
pub const MAX_TAG_BYTES: usize = 1 << 20;

/// The most bytes of scalar text that the aliases of a document may expand
/// to, in all.
pub const MAX_ALIAS_TEXT: usize = 16 << 20;
