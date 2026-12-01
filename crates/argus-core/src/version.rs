//! Version ranges with the semantics of `github.com/Masterminds/semver/v3`
//! (design section 6.1).
//!
//! The Go implementation checks `runonserver` with this library, so a range
//! here must give the answer it gives. This is a port of `constraints.go` and of the parts of
//! `version.go` that it needs, at v3.5.0, with the same regular expressions
//! on `regex-lite`. That source is Copyright (C) 2014-2019, Matt Butcher and
//! Matt Farina, under the MIT licence; the notice is in `THIRD-PARTY-NOTICES`
//! at the root of the repository.
//!
//! Differences from the Go code, none of which changes an answer:
//!
//! - The server version has three numbers and no prerelease, so the checks
//!   that skip prereleases never fire; a prerelease in a range still compares
//!   as in Go.
//! - Go's `\s` is `[\t\n\f\r ]`, which `regex-lite` spells the same way; its
//!   own `\s` also accepts a vertical tab, so it is not used.
//! - A number that overflows 64 bits is an error, as in Go.
//! - The regular expressions compile once; a failure to compile is an
//!   error, not a panic.
//!
//! A range is at most 512 bytes with at most 32 `||` alternatives, as in Go,
//! and the regular expressions match in time proportional to the text.

use std::cmp::Ordering;
use std::error::Error;
use std::fmt;
use std::sync::LazyLock;

use regex_lite::{Captures, Regex};

/// The longest range accepted, in bytes.
const MAX_CONSTRAINT_LEN: usize = 512;
/// The most `||` alternatives accepted.
const MAX_CONSTRAINT_GROUPS: usize = 32;
/// The longest version text inside a range, in bytes.
const MAX_VERSION_LEN: usize = 256;

/// A server version as the Go implementation builds it from `server_version_num`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PgVersion {
    /// The major version.
    pub major: u64,
    /// The minor version, always 0 for PostgreSQL 10 and later.
    pub minor: u64,
    /// The patch version: the minor release of PostgreSQL.
    pub patch: u64,
}

impl PgVersion {
    /// Builds the version of `server_version_num` the way the Go implementation does: `n / 10000`,
    /// `(n / 100) % 100` and `n % 100`, so 180007 is `18.0.7`.
    #[must_use]
    pub fn from_num(n: u32) -> Self {
        Self {
            major: u64::from(n / 10_000),
            minor: u64::from((n / 100) % 100),
            patch: u64::from(n % 100),
        }
    }
}

impl fmt::Display for PgVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// The error of [`Constraint::parse`]: the range is not valid.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConstraintError {
    /// The range is longer than 512 bytes.
    TooLong,
    /// The range has more than 32 alternatives.
    TooManyGroups,
    /// An alternative of the range does not follow the grammar; the number
    /// is its index, counted from 0 (`||` separates alternatives).
    Improper(usize),
    /// A regular expression of the grammar did not compile.
    Internal(String),
}

impl fmt::Display for ConstraintError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLong => write!(f, "version range is longer than {MAX_CONSTRAINT_LEN} bytes"),
            Self::TooManyGroups => write!(
                f,
                "version range has more than {MAX_CONSTRAINT_GROUPS} alternatives"
            ),
            Self::Improper(i) => {
                write!(
                    f,
                    "version range is malformed in alternative {}",
                    i.saturating_add(1)
                )
            }
            Self::Internal(e) => write!(f, "cannot compile the version range grammar: {e}"),
        }
    }
}

impl Error for ConstraintError {}

/// The operator of one comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    /// `""`, `=`
    TildeOrEqual,
    /// `!=`
    NotEqual,
    /// `>`
    Greater,
    /// `<`
    Less,
    /// `>=`, `=>`
    GreaterEqual,
    /// `<=`, `=<`
    LessEqual,
    /// `~`, `~>`
    Tilde,
    /// `^`
    Caret,
}

impl Op {
    fn from_text(s: &str) -> Option<Self> {
        Some(match s {
            "" | "=" => Self::TildeOrEqual,
            "!=" => Self::NotEqual,
            ">" => Self::Greater,
            "<" => Self::Less,
            ">=" | "=>" => Self::GreaterEqual,
            "<=" | "=<" => Self::LessEqual,
            "~" | "~>" => Self::Tilde,
            "^" => Self::Caret,
            _ => return None,
        })
    }
}

/// A version that a range names; it may have a prerelease.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Bound {
    major: u64,
    minor: u64,
    patch: u64,
    pre: String,
}

/// One comparison of a range.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Comparison {
    op: Op,
    con: Bound,
    /// The minor was `x`, `*` or missing.
    minor_dirty: bool,
    /// The patch was `x`, `*` or missing.
    patch_dirty: bool,
    /// Any part was `x`, `*` or missing.
    dirty: bool,
}

/// A parsed version range: alternatives separated by `||`, each a list of
/// comparisons that must all hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Constraint {
    groups: Vec<Vec<Comparison>>,
}

// The grammar of constraints.go and version.go. Go's `\s` is spelled out.
const WS: &str = r"[\t\n\f\r ]";
const OPS: &str = r"=||!=|>|<|>=|=>|<=|=<|~|~>|\^";
const CV: &str = r"v?([0-9|x|X|\*]+)(\.[0-9|x|X|\*]+)?(\.[0-9|x|X|\*]+)?(-([0-9A-Za-z\-]+(\.[0-9A-Za-z\-]+)*))?(\+([0-9A-Za-z\-]+(\.[0-9A-Za-z\-]+)*))?";
const LOOSE: &str = r"v?([0-9]+)(\.[0-9]+)?(\.[0-9]+)?(-([0-9A-Za-z\-]+(\.[0-9A-Za-z\-]+)*))?(\+([0-9A-Za-z\-]+(\.[0-9A-Za-z\-]+)*))?";

struct Grammar {
    /// One comparison, anchored.
    one: Regex,
    /// `a - b`.
    range: Regex,
    /// A comparison inside a list.
    find: Regex,
    /// A whole list of comparisons.
    valid: Regex,
    /// A version, as `NewVersion` reads it.
    loose: Regex,
}

impl Grammar {
    fn build() -> Result<Self, regex_lite::Error> {
        Ok(Self {
            one: Regex::new(&format!("^{WS}*({OPS}){WS}*({CV}){WS}*$"))?,
            range: Regex::new(&format!("{WS}*({CV}){WS}+-{WS}+({CV}){WS}*"))?,
            find: Regex::new(&format!("(?:{OPS}){WS}*(?:{CV})"))?,
            valid: Regex::new(&format!(
                "^({WS}*(?:{OPS}){WS}*(?:{CV}){WS}*)((?:{WS}+|,{WS}*)(?:{OPS}){WS}*(?:{CV}){WS}*)*$"
            ))?,
            loose: Regex::new(&format!("^{LOOSE}$"))?,
        })
    }
}

static GRAMMAR: LazyLock<Result<Grammar, String>> =
    LazyLock::new(|| Grammar::build().map_err(|e| e.to_string()));

fn grammar() -> Result<&'static Grammar, ConstraintError> {
    GRAMMAR
        .as_ref()
        .map_err(|e| ConstraintError::Internal(e.clone()))
}

/// The text of group `i`, empty when it did not take part, as Go reports it.
fn group<'a>(caps: &Captures<'a>, i: usize) -> &'a str {
    caps.get(i).map_or("", |m| m.as_str())
}

fn is_x(s: &str) -> bool {
    matches!(s, "x" | "*" | "X")
}

impl Constraint {
    /// Parses a range such as `>=17.0.0`, `16 - 18 || 19` or `~17.x`.
    ///
    /// An empty string is an error, as in Go.
    ///
    /// # Errors
    ///
    /// Returns an error when the range is longer than 512 bytes, has more
    /// than 32 alternatives, or does not follow the grammar of Masterminds
    /// semver 3.5.0.
    pub fn parse(text: &str) -> Result<Self, ConstraintError> {
        if text.len() > MAX_CONSTRAINT_LEN {
            return Err(ConstraintError::TooLong);
        }
        let g = grammar()?;
        let rewritten = rewrite_range(g, text);
        let segments: Vec<&str> = rewritten.split("||").collect();
        if segments.len() > MAX_CONSTRAINT_GROUPS {
            return Err(ConstraintError::TooManyGroups);
        }
        let mut groups = Vec::with_capacity(segments.len());
        for (index, segment) in segments.into_iter().enumerate() {
            let improper = ConstraintError::Improper(index);
            if !g.valid.is_match(segment) {
                return Err(improper);
            }
            let mut found: Vec<&str> = g.find.find_iter(segment).map(|m| m.as_str()).collect();
            if found.is_empty() {
                found.push(segment);
            }
            let comparisons = found
                .into_iter()
                .map(|s| parse_comparison(g, s))
                .collect::<Option<Vec<_>>>()
                .ok_or(improper)?;
            groups.push(comparisons);
        }
        Ok(Self { groups })
    }

    /// Tells whether `version` satisfies the range.
    ///
    /// The version has no prerelease, so the rule that skips prereleases
    /// unless the range names one never applies.
    #[must_use]
    pub fn check(&self, version: &PgVersion) -> bool {
        self.groups
            .iter()
            .any(|group| group.iter().all(|c| c.check(version)))
    }
}

/// Rewrites each `a - b` into `>= a, <= b `, as `rewriteRange` does. Go
/// replaces the first occurrence of the matched text, not the match itself;
/// that is kept.
fn rewrite_range(g: &Grammar, text: &str) -> String {
    let mut out = text.to_owned();
    for caps in g.range.captures_iter(text) {
        let replacement = format!(">= {}, <= {} ", group(&caps, 1), group(&caps, 11));
        out = out.replacen(group(&caps, 0), &replacement, 1);
    }
    out
}

fn parse_comparison(g: &Grammar, text: &str) -> Option<Comparison> {
    let caps = g.one.captures(text)?;
    let op = Op::from_text(group(&caps, 1))?;
    let (major, minor, patch, pre) = (
        group(&caps, 3),
        group(&caps, 4),
        group(&caps, 5),
        group(&caps, 6),
    );
    let mut ver = group(&caps, 2).to_owned();
    let (mut minor_dirty, mut patch_dirty, mut dirty) = (false, false, false);
    if is_x(major) || major.is_empty() {
        ver = format!("0.0.0{pre}");
        dirty = true;
    } else if is_x(minor.trim_start_matches('.')) || minor.is_empty() {
        minor_dirty = true;
        dirty = true;
        ver = format!("{major}.0.0{pre}");
    } else if is_x(patch.trim_start_matches('.')) || patch.is_empty() {
        dirty = true;
        patch_dirty = true;
        ver = format!("{major}{minor}.0{pre}");
    }
    let con = parse_bound(g, &ver)?;
    Some(Comparison {
        op,
        con,
        minor_dirty,
        patch_dirty,
        dirty,
    })
}

/// `NewVersion` with `CoerceNewVersion` on, its default.
fn parse_bound(g: &Grammar, text: &str) -> Option<Bound> {
    if text.len() > MAX_VERSION_LEN {
        return None;
    }
    let caps = g.loose.captures(text)?;
    let number = |s: &str| -> Option<u64> {
        let digits = s.trim_start_matches('.');
        if digits.is_empty() {
            return Some(0);
        }
        digits.parse().ok()
    };
    let pre = group(&caps, 5);
    let meta = group(&caps, 8);
    if !pre.is_empty() && !valid_prerelease(pre) {
        return None;
    }
    if !meta.is_empty() && !valid_metadata(meta) {
        return None;
    }
    Some(Bound {
        major: number(group(&caps, 1))?,
        minor: number(group(&caps, 2))?,
        patch: number(group(&caps, 3))?,
        pre: pre.to_owned(),
    })
}

fn all_in(s: &str, set: impl Fn(char) -> bool) -> bool {
    s.chars().all(set)
}

fn is_identifier_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '-'
}

fn valid_prerelease(p: &str) -> bool {
    p.split('.').all(|part| {
        if part.is_empty() {
            false
        } else if all_in(part, |c| c.is_ascii_digit()) {
            part.len() <= 1 || !part.starts_with('0')
        } else {
            all_in(part, is_identifier_char)
        }
    })
}

fn valid_metadata(m: &str) -> bool {
    m.split('.')
        .all(|part| !part.is_empty() && all_in(part, is_identifier_char))
}

/// `comparePrerelease`: dot-separated parts, numbers below text, a missing
/// part below a present one.
fn compare_prerelease(v: &str, o: &str) -> Ordering {
    let mut vs = v.split('.');
    let mut os = o.split('.');
    loop {
        let (a, b) = (vs.next(), os.next());
        if a.is_none() && b.is_none() {
            return Ordering::Equal;
        }
        let d = compare_pre_part(a.unwrap_or(""), b.unwrap_or(""));
        if d != Ordering::Equal {
            return d;
        }
    }
}

/// A part that is all digits and fits 64 bits is a number, as `ParseUint`
/// reads it; `u64::from_str` would also take a leading plus sign.
fn pre_number(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn compare_pre_part(s: &str, o: &str) -> Ordering {
    if s == o {
        return Ordering::Equal;
    }
    if s.is_empty() {
        return Ordering::Less;
    }
    if o.is_empty() {
        return Ordering::Greater;
    }
    match (pre_number(s), pre_number(o)) {
        (None, None) => {
            if s > o {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => {
            if a > b {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
    }
}

impl Comparison {
    /// `Version.Compare` for a version without prerelease.
    fn compare(&self, v: &PgVersion) -> Ordering {
        v.major
            .cmp(&self.con.major)
            .then(v.minor.cmp(&self.con.minor))
            .then(v.patch.cmp(&self.con.patch))
            .then(if self.con.pre.is_empty() {
                Ordering::Equal
            } else {
                Ordering::Greater
            })
    }

    fn check(&self, v: &PgVersion) -> bool {
        match self.op {
            Op::TildeOrEqual => {
                if self.dirty {
                    self.tilde(v)
                } else {
                    self.compare(v) == Ordering::Equal
                }
            }
            Op::NotEqual => self.not_equal(v),
            Op::Greater => self.greater(v),
            Op::Less => self.compare(v) == Ordering::Less,
            Op::GreaterEqual => self.compare(v) != Ordering::Less,
            Op::LessEqual => self.less_equal(v),
            Op::Tilde => self.tilde(v),
            Op::Caret => self.caret(v),
        }
    }

    fn not_equal(&self, v: &PgVersion) -> bool {
        let c = &self.con;
        if self.dirty {
            if c.major != v.major {
                return true;
            }
            if c.minor != v.minor && !self.minor_dirty {
                return true;
            } else if self.minor_dirty {
                return false;
            } else if c.patch != v.patch && !self.patch_dirty {
                return true;
            } else if self.patch_dirty {
                // The version has no prerelease: an empty one against the
                // range's.
                return compare_prerelease("", &c.pre) != Ordering::Equal;
            }
        }
        self.compare(v) != Ordering::Equal
    }

    fn greater(&self, v: &PgVersion) -> bool {
        let c = &self.con;
        if !self.dirty {
            return self.compare(v) == Ordering::Greater;
        }
        match v.major.cmp(&c.major) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal if self.minor_dirty => false,
            Ordering::Equal if self.patch_dirty => v.minor > c.minor,
            Ordering::Equal => self.compare(v) == Ordering::Greater,
        }
    }

    fn less_equal(&self, v: &PgVersion) -> bool {
        let c = &self.con;
        if !self.dirty {
            return self.compare(v) != Ordering::Greater;
        }
        if v.major > c.major {
            return false;
        }
        !(v.major == c.major && v.minor > c.minor && !self.minor_dirty)
    }

    fn tilde(&self, v: &PgVersion) -> bool {
        let c = &self.con;
        if self.compare(v) == Ordering::Less {
            return false;
        }
        if c.major == 0 && c.minor == 0 && c.patch == 0 && !self.minor_dirty && !self.patch_dirty {
            return true;
        }
        if v.major != c.major {
            return false;
        }
        !(v.minor != c.minor && !self.minor_dirty)
    }

    fn caret(&self, v: &PgVersion) -> bool {
        let c = &self.con;
        if self.compare(v) == Ordering::Less {
            return false;
        }
        if c.major > 0 || self.minor_dirty {
            return v.major == c.major;
        }
        if c.major == 0 && v.major > 0 {
            return false;
        }
        if c.minor > 0 || self.patch_dirty {
            return v.minor == c.minor;
        }
        if c.minor == 0 && v.minor > 0 {
            return false;
        }
        c.patch == v.patch
    }
}
