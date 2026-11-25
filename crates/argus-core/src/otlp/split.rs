//! Halving a body that the endpoint refused (design section 9.3).
//!
//! On 400 or 413 the caller splits the request in two and sends each half,
//! and again for a half that is refused, until one point or record remains.
//! It does the same before the first post with a body above its byte limit
//! (section 9.2). The functions here make one step, on the wire format: they
//! check the body without keeping anything of it, count, copy byte ranges and
//! write new lengths. No item is decoded. On the heap a step takes the two
//! halves, each in one allocation of its exact length, and nothing else. A
//! half is never longer than the body. Both together are longer than it by
//! what both hold: the resource, the scope and the metadata of a metric that
//! is cut, and unknown fields. Measured: 1.000 times the body for points of
//! every kind and log records, and 2 times for a body that is nearly all
//! unknown fields, or one resource.
//!
//! The work is linear in the length of the body. A step is not interrupted.
//! Measured, for 16 MB in a release build on one machine: 2 to 62 ms for
//! points and for log records of 10 bytes to 1 MiB, and 0.43 s for the slowest
//! of eight bodies made to be slow (8 million empty scopes).

use super::wire::{Message, Reader, valid};

/// What halving a body gave.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "the halves are what the caller sends"]
pub enum Halves {
    /// Two bodies: the first has the first half of the points or records,
    /// and the second the rest, which is the larger one for an odd number.
    /// Both hold at least one. Resource, scope and metric metadata are kept
    /// in each, and no point or record is lost or duplicated. A metric or
    /// scope that has no point or record is left out, and so is data of a
    /// metric that data of another kind replaces. What is kept has its fields
    /// in the same order and with the same bytes, unknown fields included,
    /// but for the length of a message that is cut or has a part left out.
    Two(Vec<u8>, Vec<u8>),
    /// The body has no more than one point or record: it cannot be split,
    /// and the caller drops it, counted.
    Single,
    /// The body is no valid request. Nothing was split.
    Undecodable,
}

/// Halves an encoded `ExportMetricsServiceRequest` by data points.
pub fn halve_metrics(body: &[u8]) -> Halves {
    halve(body, Message::MetricsRequest, Level::MetricsRequest)
}

/// Halves an encoded `ExportLogsServiceRequest` by log records.
pub fn halve_logs(body: &[u8]) -> Halves {
    halve(body, Message::LogsRequest, Level::LogsRequest)
}

fn halve(body: &[u8], message: Message, level: Level) -> Halves {
    if !valid(body, message) {
        return Halves::Undecodable;
    }
    let all = tally(level, body);
    if all.items < 2 {
        return Halves::Single;
    }
    let cut = all.items / 2;
    let mut lengths = [Length(0), Length(0)];
    write(level, body, all, &mut Cut(cut), &mut lengths, BOTH);
    let mut halves = lengths.map(|length| Vec::with_capacity(length.0));
    write(level, body, all, &mut Cut(cut), &mut halves, BOTH);
    let [first, second] = halves;
    Halves::Two(first, second)
}

/// The messages around the items, outermost first. They nest at most five
/// deep, whatever the body is, and so do the functions that follow them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    MetricsRequest,
    ResourceMetrics,
    ScopeMetrics,
    Metric,
    /// The data of a metric.
    Data,
    LogsRequest,
    ResourceLogs,
    ScopeLogs,
}

/// What a field of a message is for the split.
enum Role {
    /// A point or a record.
    Item,
    /// A message around items.
    Around(Level),
    /// Metadata, or a field that is not known.
    Rest,
}

impl Level {
    const fn role(self, tag: u32) -> Role {
        match (self, tag) {
            (Self::MetricsRequest, 1) => Role::Around(Self::ResourceMetrics),
            (Self::ResourceMetrics, 2) => Role::Around(Self::ScopeMetrics),
            (Self::ScopeMetrics, 2) => Role::Around(Self::Metric),
            (Self::Metric, 5 | 7 | 9 | 10 | 11) => Role::Around(Self::Data),
            (Self::LogsRequest, 1) => Role::Around(Self::ResourceLogs),
            (Self::ResourceLogs, 2) => Role::Around(Self::ScopeLogs),
            (Self::Data, 1) | (Self::ScopeLogs, 2) => Role::Item,
            _ => Role::Rest,
        }
    }
}

/// What a message holds.
#[derive(Debug, Clone, Copy)]
struct Tally {
    /// Its points or records.
    items: usize,
    /// When all its items are kept, nothing in it is left out.
    whole: bool,
}

fn tally(level: Level, content: &[u8]) -> Tally {
    let mut reader = Reader::new(content);
    let mut all = Tally {
        items: 0,
        whole: true,
    };
    let mut kind = None;
    while let Some(field) = reader.field() {
        match level.role(field.tag) {
            Role::Item => all.items = all.items.saturating_add(1),
            Role::Around(inner) => {
                if inner == Level::Data && kind.replace(field.tag).is_some_and(|k| k != field.tag) {
                    // See `outline`.
                    all = Tally {
                        items: 0,
                        whole: false,
                    };
                }
                let of = tally(inner, field.content.unwrap_or_default());
                all.items = all.items.saturating_add(of.items);
                all.whole &= of.whole && (of.items > 0 || inner == Level::Data);
            }
            Role::Rest => {}
        }
    }
    all
}

/// The messages around items that are directly in a message.
#[derive(Debug, Clone, Copy)]
struct Outline {
    /// How many there are.
    inner: usize,
    /// How many of them come first and are left out: of several kinds of data
    /// of a metric a decoder keeps the last one, and it merges the data of one
    /// kind that follow each other.
    replaced: usize,
}

fn outline(level: Level, content: &[u8]) -> Outline {
    let mut reader = Reader::new(content);
    let mut all = Outline {
        inner: 0,
        replaced: 0,
    };
    let mut kind = None;
    while let Some(field) = reader.field() {
        if let Role::Around(inner) = level.role(field.tag) {
            if inner == Level::Data && kind.replace(field.tag) != Some(field.tag) {
                all.replaced = all.inner;
            }
            all.inner = all.inner.saturating_add(1);
        }
    }
    all
}

/// Where the second half begins: how many items are still of the first.
#[derive(Debug)]
struct Cut(usize);

impl Cut {
    /// Goes past `items`, and gives how many of them are of the first half.
    fn pass(&mut self, items: usize) -> usize {
        let first = items.min(self.0);
        self.0 = self.0.saturating_sub(first);
        first
    }
}

/// Which half gets something: the first, the second.
type To = [bool; 2];

const BOTH: To = [true, true];

/// Puts the content of a message to the halves that get it, each with its
/// items.
fn write<O: Out>(
    level: Level,
    content: &[u8],
    all: Tally,
    cut: &mut Cut,
    halves: &mut [O; 2],
    to: To,
) {
    let outline = outline(level, content);
    let mut replaced = outline.replaced;
    let mut reader = Reader::new(content);
    while let Some(field) = reader.field() {
        match level.role(field.tag) {
            Role::Item => {
                let first = cut.pass(1) > 0;
                put(halves, [first, !first], field.raw);
            }
            Role::Around(_) if replaced > 0 => replaced = replaced.saturating_sub(1),
            Role::Around(inner) => {
                let content = field.content.unwrap_or_default();
                // The only one holds what the message holds.
                let of = if outline.inner == 1 {
                    all
                } else {
                    tally(inner, content)
                };
                let mut after = Cut(cut.0);
                let head = after.pass(of.items);
                let to = if inner == Level::Data {
                    // It stays without points too: it can be one of several
                    // parts, and hold, for example, the temporality.
                    to
                } else {
                    [head > 0, of.items > head]
                };
                if of.whole && to != BOTH {
                    put(halves, to, field.raw);
                } else if to != [false, false] {
                    put(halves, to, field.key);
                    let starts = halves.each_ref().map(Out::size);
                    write(inner, content, of, cut, halves, to);
                    for ((half, start), to) in halves.iter_mut().zip(starts).zip(to) {
                        if to {
                            half.enclose(start);
                        }
                    }
                }
                *cut = after;
            }
            Role::Rest => put(halves, to, field.raw),
        }
    }
}

fn put<O: Out>(halves: &mut [O; 2], to: To, bytes: &[u8]) {
    for (half, to) in halves.iter_mut().zip(to) {
        if to {
            half.put(bytes);
        }
    }
}

/// Where a half goes: to a body, or only its length.
trait Out {
    fn put(&mut self, bytes: &[u8]);
    /// The bytes that were put.
    fn size(&self) -> usize;
    /// Puts the length of what was put since `start` before it.
    fn enclose(&mut self, start: usize);
}

struct Length(usize);

impl Out for Length {
    fn put(&mut self, bytes: &[u8]) {
        self.0 = self.0.saturating_add(bytes.len());
    }

    fn size(&self) -> usize {
        self.0
    }

    fn enclose(&mut self, start: usize) {
        let mut prefix = [0; 10];
        let prefix = varint(self.0.saturating_sub(start), &mut prefix).len();
        self.0 = self.0.saturating_add(prefix);
    }
}

impl Out for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }

    fn size(&self) -> usize {
        self.as_slice().len()
    }

    fn enclose(&mut self, start: usize) {
        let len = self.as_slice().len().saturating_sub(start);
        let mut prefix = [0; 10];
        let prefix = varint(len, &mut prefix);
        self.extend_from_slice(prefix);
        // `rotate_right` takes at most the length of the slice: the prefix
        // was just put at its end.
        if let Some(inner) = self.get_mut(start..) {
            inner.rotate_right(prefix.len());
        }
    }
}

/// The bytes of a varint, in the buffer.
fn varint(value: usize, buf: &mut [u8; 10]) -> &[u8] {
    let mut rest = value;
    let mut len = 0_usize;
    for slot in buf.iter_mut() {
        len = len.saturating_add(1);
        let byte = u8::try_from(rest & 0x7f).unwrap_or_default();
        rest >>= 7;
        if rest == 0 {
            *slot = byte;
            break;
        }
        *slot = byte | 0x80;
    }
    buf.get(..len).unwrap_or_default()
}
