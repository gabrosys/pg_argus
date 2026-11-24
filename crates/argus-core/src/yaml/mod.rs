//! Reader of YAML files (design section 5).
//!
//! CNPG reads its query files with `go.yaml.in/yaml/v4`. This reader gives
//! the tree that Go gives, except for the differences that section 5 states,
//! and leaves what a node means (null, numbers, merge keys, repeated keys) to
//! its user. It stands on the events of `granit-parser`.
//!
//! The reader runs inside PostgreSQL, where an overflow of the stack or an
//! abort restarts every backend, so its input is bounded in every direction:
//!
//! - Nothing here recurses: the parser is a state machine, and the tree is
//!   built with an explicit stack.
//! - Collections nest at most [`MAX_DEPTH`] deep, block and flow together and
//!   after aliases are expanded. That bounds the recursion of `Clone`, `Drop`,
//!   `Debug` and `PartialEq` of a [`Node`].
//! - Aliases expand to at most [`MAX_ALIAS_NODES`] nodes, and the copies of a
//!   scalar share its text and its tag.
//!
//! Only the first document is read. What follows it is checked just far
//! enough to know that it starts another document; its first two tokens are
//! scanned, as Go does. Invalid UTF-8 and control characters are refused in
//! the whole input.

mod binary;
mod directive;
mod error;
mod event;
mod tree;

pub use error::YamlError;
pub use event::{Event, events};
pub use tree::{Node, parse};

/// The deepest nesting of collections that is accepted.
pub const MAX_DEPTH: usize = 255;

/// The most nodes that the aliases of a document may expand to, in all.
pub const MAX_ALIAS_NODES: usize = 100_000;
