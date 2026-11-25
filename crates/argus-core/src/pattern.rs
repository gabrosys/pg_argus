//! Name patterns with the semantics of Go's `path.Match` (design section 6.6).
//!
//! CNPG matches `target_databases` with `path.Match`; so do the query
//! intervals and the exclusion lists. The syntax is:
//!
//! - `*` matches any run of characters except `/`, also an empty one;
//! - `?` matches one character except `/`;
//! - `[...]` matches one character of a class: single characters and ranges
//!   `lo-hi`, a leading `^` negates it, and a class needs at least one item;
//! - `\` makes the next character literal, inside and outside a class;
//! - every other character matches itself.
//!
//! A pattern is checked in full by [`Pattern::new`]. Go reports a malformed
//! pattern lazily, but the Go version the fixtures record (1.27.4) reports it
//! for every name, so a pattern that is refused here matches no name there
//! either. Matching never fails after that.
//!
//! Matching is iterative, allocates nothing and takes time proportional to
//! the product of the pattern and name lengths at worst: only the last `*`
//! is ever retried, so there is no exponential backtracking.

use std::error::Error;
use std::fmt;

/// Tells whether `s` is a pattern rather than a plain name: it contains `*`,
/// `?` or `[` (design section 6.6).
///
/// A backslash alone does not make a pattern, and neither does `]`.
#[must_use]
pub fn is_pattern(s: &str) -> bool {
    s.contains(['*', '?', '['])
}

/// The error of [`Pattern::new`]: the pattern is malformed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatternError {
    reason: &'static str,
}

impl PatternError {
    fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}

impl fmt::Display for PatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed pattern: {}", self.reason)
    }
}

impl Error for PatternError {}

/// One element of a compiled pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    /// `*`
    Star,
    /// `?`
    Any,
    /// A literal character.
    Literal(char),
    /// A class: `ranges[start..end]` of the pattern, possibly negated.
    Class {
        start: usize,
        end: usize,
        negated: bool,
    },
}

/// A compiled name pattern. See the [module documentation](self) for the
/// syntax.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    source: String,
    tokens: Vec<Token>,
    /// The `(lo, hi)` pairs of every class, one after the other.
    ranges: Vec<(char, char)>,
}

impl Pattern {
    /// Compiles `pattern`.
    ///
    /// # Errors
    ///
    /// Returns an error when the pattern is malformed: a trailing `\`, a
    /// class that is not closed or is empty, or a class item that starts with
    /// `-` or `]` or a range that lacks its upper end.
    pub fn new(pattern: &str) -> Result<Self, PatternError> {
        let chars: Vec<char> = pattern.chars().collect();
        let mut tokens = Vec::new();
        let mut ranges = Vec::new();
        let mut i = 0;
        while let Some(&c) = chars.get(i) {
            i = i.saturating_add(1);
            match c {
                '*' => {
                    // Consecutive stars match what one does.
                    if tokens.last() != Some(&Token::Star) {
                        tokens.push(Token::Star);
                    }
                }
                '?' => tokens.push(Token::Any),
                '\\' => {
                    let &next = chars
                        .get(i)
                        .ok_or(PatternError::new("trailing backslash"))?;
                    i = i.saturating_add(1);
                    tokens.push(Token::Literal(next));
                }
                '[' => {
                    let start = ranges.len();
                    let negated = chars.get(i) == Some(&'^');
                    if negated {
                        i = i.saturating_add(1);
                    }
                    i = parse_class(&chars, i, &mut ranges)?;
                    tokens.push(Token::Class {
                        start,
                        end: ranges.len(),
                        negated,
                    });
                }
                c => tokens.push(Token::Literal(c)),
            }
        }
        Ok(Self {
            source: pattern.to_owned(),
            tokens,
            ranges,
        })
    }

    /// The pattern as it was given to [`Pattern::new`].
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.source
    }

    /// Tells whether the whole of `name` matches the pattern.
    #[must_use]
    pub fn matches(&self, name: &str) -> bool {
        // Position in the tokens and byte offset in the name. `retry` is the
        // last `*`: the token after it and the offset where it starts
        // consuming. Earlier stars never need a retry: the text between two
        // stars is matched at its first possible place.
        let mut ti = 0;
        let mut si = 0;
        let mut retry: Option<(usize, usize)> = None;
        loop {
            match self.tokens.get(ti) {
                Some(Token::Star) => {
                    ti = ti.saturating_add(1);
                    retry = Some((ti, si));
                    continue;
                }
                Some(token) => {
                    if let Some((c, next)) = next_char(name, si)
                        && self.accepts(token, c)
                    {
                        ti = ti.saturating_add(1);
                        si = next;
                        continue;
                    }
                }
                None if si == name.len() => return true,
                None => {}
            }
            // Mismatch: let the last star take one more character, but never
            // a `/`.
            let Some((after_star, start)) = retry else {
                return false;
            };
            match next_char(name, start) {
                Some((c, next)) if c != '/' => {
                    retry = Some((after_star, next));
                    ti = after_star;
                    si = next;
                }
                _ => return false,
            }
        }
    }

    /// Tells whether the single-character `token` accepts `c`.
    fn accepts(&self, token: &Token, c: char) -> bool {
        match *token {
            // Not reachable: `matches` handles `Token::Star` before it calls
            // this function, and no other caller exists. The arm stays
            // because the type cannot exclude one variant without a second
            // enum or an unreachable-code construct the crate denies.
            Token::Star => false,
            Token::Any => c != '/',
            Token::Literal(l) => l == c,
            Token::Class {
                start,
                end,
                negated,
            } => {
                let inside = self
                    .ranges
                    .get(start..end)
                    .is_some_and(|rs| rs.iter().any(|&(lo, hi)| lo <= c && c <= hi));
                inside != negated
            }
        }
    }
}

/// The character of `s` that starts at byte offset `at`, and the offset after
/// it. `None` at the end, or when `at` is not a character boundary.
fn next_char(s: &str, at: usize) -> Option<(char, usize)> {
    let c = s.get(at..)?.chars().next()?;
    Some((c, at.saturating_add(c.len_utf8())))
}

/// Parses the items of a class that starts at `chars[i]`, just after `[` and
/// an optional `^`. Pushes the ranges and returns the index after the `]`.
fn parse_class(
    chars: &[char],
    mut i: usize,
    ranges: &mut Vec<(char, char)>,
) -> Result<usize, PatternError> {
    let first = ranges.len();
    loop {
        if chars.get(i) == Some(&']') && ranges.len() > first {
            return Ok(i.saturating_add(1));
        }
        let (lo, next) = class_char(chars, i)?;
        i = next;
        let mut hi = lo;
        if chars.get(i) == Some(&'-') {
            (hi, i) = class_char(chars, i.saturating_add(1))?;
        }
        ranges.push((lo, hi));
    }
}

/// One character of a class at `chars[i]`, with an optional escape. The
/// character may not be `-` or `]` unless escaped, and must be followed by
/// something: the class has to be closed.
fn class_char(chars: &[char], mut i: usize) -> Result<(char, usize), PatternError> {
    match chars.get(i) {
        None => return Err(PatternError::new("class is not closed")),
        Some('-') => return Err(PatternError::new("misplaced \"-\" in class")),
        Some(']') => return Err(PatternError::new("empty class or misplaced \"]\"")),
        Some('\\') => {
            i = i.saturating_add(1);
            if chars.get(i).is_none() {
                return Err(PatternError::new("trailing backslash"));
            }
        }
        Some(_) => {}
    }
    let &c = chars
        .get(i)
        .ok_or(PatternError::new("class is not closed"))?;
    let next = i.saturating_add(1);
    if next >= chars.len() {
        return Err(PatternError::new("class is not closed"));
    }
    Ok((c, next))
}
