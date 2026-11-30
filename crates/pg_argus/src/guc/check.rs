//! Syntax of the list settings, checked over the value as it is: these run in
//! check hooks, so they allocate nothing and never raise (design S6).
#![expect(unsafe_code, reason = "parses an interval with PostgreSQL")]

use pgrx::pg_sys;

/// The elements of a comma-separated list, blanks trimmed. A blank value is an
/// empty list; an empty element of a list that is not is kept, to be refused.
pub(crate) fn elements(value: &str) -> impl Iterator<Item = &str> {
    let value = value.trim_matches(is_blank);
    value
        .split(',')
        .map(|element| element.trim_matches(is_blank))
        .filter(move |_| !value.is_empty())
}

fn is_blank(c: char) -> bool {
    c == ' ' || c == '\t'
}

/// `exclude_*`: name patterns of design section 6.6.
pub(crate) fn patterns(value: &str) -> bool {
    elements(value).all(|element| !element.is_empty() && pattern(element))
}

/// `metrics_files`: paths whose last component alone may be a pattern.
pub(crate) fn files(value: &str) -> bool {
    elements(value).all(|element| {
        let (directory, name) = element.rsplit_once('/').unwrap_or(("", element));
        !name.is_empty() && !directory.contains(['*', '?', '[']) && pattern(name)
    })
}

/// `query_intervals`: `pattern=interval` rules.
pub(crate) fn intervals(value: &str) -> bool {
    elements(value).all(|element| {
        element.rsplit_once('=').is_some_and(|(pattern, interval)| {
            let pattern = pattern.trim_matches(is_blank);
            !pattern.is_empty() && self::pattern(pattern) && seconds(interval).is_some()
        })
    })
}

/// Lowest and highest interval of a rule, as for the interval settings.
pub(crate) const INTERVAL_SECONDS: (i32, i32) = (1, 86_400);

/// An interval in the syntax of an integer setting in seconds (`15s`, `5min`,
/// `30`), within [`INTERVAL_SECONDS`].
pub(crate) fn seconds(interval: &str) -> Option<i32> {
    let interval = interval.trim_matches(is_blank).as_bytes();
    // parse_int needs a terminated string; longer ones are no interval.
    let mut text = [0_u8; 32];
    text.get_mut(..interval.len())?.copy_from_slice(interval);
    if text.last() != Some(&0) {
        return None;
    }
    let mut result = 0;
    // SAFETY: `text` is NUL-terminated and outlives the call; parse_int
    // writes the result and at most a pointer to a constant hint, and does
    // not raise or allocate.
    let parsed = unsafe {
        pg_sys::parse_int(
            text.as_ptr().cast(),
            &raw mut result,
            pg_sys::GUC_UNIT_S as i32,
            std::ptr::null_mut(),
        )
    };
    (parsed && (INTERVAL_SECONDS.0..=INTERVAL_SECONDS.1).contains(&result)).then_some(result)
}

/// The rules of `argus_core::pattern::Pattern::new`, without its allocations:
/// a trailing `\`, or a class that is not closed, is empty, or has an item
/// that starts with an unescaped `-` or `]` is malformed.
pub(crate) fn pattern(pattern: &str) -> bool {
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.next().is_none() => return false,
            '[' => {
                let mut rest = chars.clone();
                if rest.next() == Some('^') {
                    chars = rest;
                }
                let Some(after) = class(chars) else {
                    return false;
                };
                chars = after;
            }
            _ => {}
        }
    }
    true
}

/// The items of a class just after `[` and `^`; the rest after its `]`.
fn class(mut chars: std::str::Chars<'_>) -> Option<std::str::Chars<'_>> {
    let mut items = 0_u32;
    loop {
        let mut rest = chars.clone();
        if rest.next() == Some(']') && items > 0 {
            return Some(rest);
        }
        chars = class_char(chars)?;
        let mut rest = chars.clone();
        if rest.next() == Some('-') {
            chars = class_char(rest)?;
        }
        items = items.saturating_add(1);
    }
}

/// One character of a class, maybe escaped, which something must follow.
fn class_char(mut chars: std::str::Chars<'_>) -> Option<std::str::Chars<'_>> {
    match chars.next()? {
        '-' | ']' => return None,
        '\\' => {
            chars.next()?;
        }
        _ => {}
    }
    (!chars.as_str().is_empty()).then_some(chars)
}
