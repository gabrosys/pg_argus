//! Protobuf wire format of the OTLP requests: a reader of fields, and a check
//! that a body is one that decodes.
//!
//! The input is any bytes. The reader goes forward only, each field takes at
//! least one byte, and what is nested is followed with a stack of at most
//! [`MAX_DEPTH`] frames and no recursion, so the work is linear in the length
//! of the body and the memory is fixed. [`valid`] accepts a body exactly when
//! `prost` decodes it as the message: the same wire types, UTF-8, varints,
//! groups and depth. It takes no memory for the items.

/// The wire type of a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Wire {
    Varint,
    Fixed64,
    Bytes,
    Group,
    EndGroup,
    Fixed32,
}

/// The rest of the bytes that are read.
#[derive(Debug, Clone, Copy)]
pub(super) struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(super) const fn new(rest: &'a [u8]) -> Self {
        Self { rest }
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    /// A varint of at most ten bytes and 64 bits.
    fn varint(&mut self) -> Option<u64> {
        let mut value = 0_u64;
        for shift in (0..70_u32).step_by(7) {
            let (&byte, rest) = self.rest.split_first()?;
            self.rest = rest;
            // Of the tenth byte only one bit is left.
            if shift == 63 && byte > 1 {
                return None;
            }
            value |= u64::from(byte & 0x7f).checked_shl(shift)?;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    }

    /// The tag and the wire type of the next field.
    fn key(&mut self) -> Option<(u32, Wire)> {
        let key = u32::try_from(self.varint()?).ok()?;
        let wire = match key & 7 {
            0 => Wire::Varint,
            1 => Wire::Fixed64,
            2 => Wire::Bytes,
            3 => Wire::Group,
            4 => Wire::EndGroup,
            5 => Wire::Fixed32,
            _ => return None,
        };
        let tag = key >> 3;
        (tag > 0).then_some((tag, wire))
    }

    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.rest.split_at_checked(len)?;
        self.rest = rest;
        Some(taken)
    }

    /// The content after a length.
    fn delimited(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.varint()?).ok()?;
        self.take(len)
    }

    /// Goes past a value that has no nested ones.
    fn skip(&mut self, wire: Wire) -> Option<()> {
        match wire {
            Wire::Varint => self.varint().map(drop),
            Wire::Fixed64 => self.take(8).map(drop),
            Wire::Bytes => self.delimited().map(drop),
            Wire::Fixed32 => self.take(4).map(drop),
            Wire::Group | Wire::EndGroup => None,
        }
    }

    /// What was read since `start`, an earlier state of this reader.
    fn since(&self, start: &Self) -> &'a [u8] {
        let len = start.rest.len().saturating_sub(self.rest.len());
        start.rest.get(..len).unwrap_or_default()
    }

    /// The next field, or `None` at the end: for bytes that are [`valid`].
    /// Bytes that are not end there, or at the first fault.
    pub(super) fn field(&mut self) -> Option<Field<'a>> {
        let start = *self;
        let (tag, wire) = self.key()?;
        let key = self.since(&start);
        let mut content = None;
        match wire {
            Wire::Bytes => content = Some(self.delimited()?),
            Wire::Group => {
                // The end of the group that this key starts.
                let mut open = 1_usize;
                while open > 0 {
                    match self.key()?.1 {
                        Wire::Group => open = open.checked_add(1)?,
                        Wire::EndGroup => open = open.checked_sub(1)?,
                        other => self.skip(other)?,
                    }
                }
            }
            other => self.skip(other)?,
        }
        Some(Field {
            tag,
            key,
            content,
            raw: self.since(&start),
        })
    }
}

/// One field of a message.
#[derive(Debug, Clone, Copy)]
pub(super) struct Field<'a> {
    pub(super) tag: u32,
    /// The bytes of the key.
    pub(super) key: &'a [u8],
    /// What follows the length, for a field that has one.
    pub(super) content: Option<&'a [u8]>,
    /// The whole field, key included.
    pub(super) raw: &'a [u8],
}

/// The type of a field.
enum Type {
    Varint,
    Fixed64,
    Fixed32,
    /// Repeated: packed, or one at a time.
    Varints,
    Fixed64s,
    Bytes,
    Text,
    Message(Message),
}

/// The messages of a request (opentelemetry-proto 0.33.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Message {
    MetricsRequest,
    ResourceMetrics,
    ScopeMetrics,
    Metric,
    Gauge,
    Sum,
    Histogram,
    ExponentialHistogram,
    Summary,
    NumberPoint,
    HistogramPoint,
    ExponentialPoint,
    Buckets,
    SummaryPoint,
    Quantile,
    Exemplar,
    LogsRequest,
    ResourceLogs,
    ScopeLogs,
    LogRecord,
    Resource,
    EntityRef,
    Scope,
    KeyValue,
    KeyValueList,
    Array,
    AnyValue,
}

impl Message {
    /// The type of a field, or `None` for one that is not known.
    const fn field(self, tag: u32) -> Option<Type> {
        use Type::{Bytes, Fixed32, Fixed64, Fixed64s, Text, Varint, Varints};
        Some(match (self, tag) {
            (Self::MetricsRequest, 1) => Type::Message(Self::ResourceMetrics),
            (Self::ResourceMetrics | Self::ResourceLogs, 1) => Type::Message(Self::Resource),
            (Self::ResourceMetrics, 2) => Type::Message(Self::ScopeMetrics),
            (Self::ScopeMetrics | Self::ScopeLogs, 1) => Type::Message(Self::Scope),
            (Self::ScopeMetrics, 2) => Type::Message(Self::Metric),
            (
                Self::ResourceMetrics | Self::ScopeMetrics | Self::ResourceLogs | Self::ScopeLogs,
                3,
            ) => Text,
            (Self::Metric, 1..=3) => Text,
            (Self::Metric, 5) => Type::Message(Self::Gauge),
            (Self::Metric, 7) => Type::Message(Self::Sum),
            (Self::Metric, 9) => Type::Message(Self::Histogram),
            (Self::Metric, 10) => Type::Message(Self::ExponentialHistogram),
            (Self::Metric, 11) => Type::Message(Self::Summary),
            (Self::Metric, 12) => Type::Message(Self::KeyValue),
            (Self::Gauge | Self::Sum, 1) => Type::Message(Self::NumberPoint),
            (Self::Histogram, 1) => Type::Message(Self::HistogramPoint),
            (Self::ExponentialHistogram, 1) => Type::Message(Self::ExponentialPoint),
            (Self::Summary, 1) => Type::Message(Self::SummaryPoint),
            (Self::Sum | Self::Histogram | Self::ExponentialHistogram, 2) => Varint,
            (Self::Sum, 3) => Varint,
            (Self::NumberPoint, 2 | 3 | 4 | 6) => Fixed64,
            (Self::NumberPoint, 5) => Type::Message(Self::Exemplar),
            (Self::NumberPoint | Self::SummaryPoint, 7) => Type::Message(Self::KeyValue),
            (Self::NumberPoint | Self::SummaryPoint, 8) => Varint,
            (Self::HistogramPoint, 2..=5 | 11 | 12) => Fixed64,
            (Self::HistogramPoint, 6 | 7) => Fixed64s,
            (Self::HistogramPoint, 8) => Type::Message(Self::Exemplar),
            (Self::HistogramPoint, 9) => Type::Message(Self::KeyValue),
            (Self::HistogramPoint, 10) => Varint,
            (Self::ExponentialPoint, 1) => Type::Message(Self::KeyValue),
            (Self::ExponentialPoint, 2..=5 | 7 | 12..=14) => Fixed64,
            (Self::ExponentialPoint, 6 | 10) => Varint,
            (Self::ExponentialPoint, 8 | 9) => Type::Message(Self::Buckets),
            (Self::ExponentialPoint, 11) => Type::Message(Self::Exemplar),
            (Self::Buckets, 1) => Varint,
            (Self::Buckets, 2) => Varints,
            (Self::SummaryPoint, 2..=5) => Fixed64,
            (Self::SummaryPoint, 6) => Type::Message(Self::Quantile),
            (Self::Quantile, 1 | 2) => Fixed64,
            (Self::Exemplar, 2 | 3 | 6) => Fixed64,
            (Self::Exemplar, 4 | 5) => Bytes,
            (Self::Exemplar, 7) => Type::Message(Self::KeyValue),
            (Self::LogsRequest, 1) => Type::Message(Self::ResourceLogs),
            (Self::ResourceLogs, 2) => Type::Message(Self::ScopeLogs),
            (Self::ScopeLogs, 2) => Type::Message(Self::LogRecord),
            (Self::LogRecord, 1 | 11) => Fixed64,
            (Self::LogRecord, 2 | 7) => Varint,
            (Self::LogRecord, 3 | 12) => Text,
            (Self::LogRecord, 5) => Type::Message(Self::AnyValue),
            (Self::LogRecord, 6) => Type::Message(Self::KeyValue),
            (Self::LogRecord, 8) => Fixed32,
            (Self::LogRecord, 9 | 10) => Bytes,
            (Self::Resource, 1) => Type::Message(Self::KeyValue),
            (Self::Resource, 2) => Varint,
            (Self::Resource, 3) => Type::Message(Self::EntityRef),
            (Self::EntityRef, 1..=4) => Text,
            (Self::Scope, 1 | 2) => Text,
            (Self::Scope, 3) => Type::Message(Self::KeyValue),
            (Self::Scope, 4) => Varint,
            (Self::KeyValue, 1) => Text,
            (Self::KeyValue, 2) => Type::Message(Self::AnyValue),
            (Self::KeyValue, 3) => Varint,
            (Self::KeyValueList, 1) => Type::Message(Self::KeyValue),
            (Self::Array, 1) => Type::Message(Self::AnyValue),
            (Self::AnyValue, 1) => Text,
            (Self::AnyValue, 2 | 3 | 8) => Varint,
            (Self::AnyValue, 4) => Fixed64,
            (Self::AnyValue, 5) => Type::Message(Self::Array),
            (Self::AnyValue, 6) => Type::Message(Self::KeyValueList),
            (Self::AnyValue, 7) => Bytes,
            _ => return None,
        })
    }
}

/// How deep messages and groups nest in a body, the request not counted:
/// `RECURSION_LIMIT` of prost.
const MAX_DEPTH: usize = 100;

/// What is nested, and what goes on after it.
#[derive(Clone, Copy)]
enum Frame<'a> {
    /// The rest of a message.
    Message(Message, Reader<'a>),
    /// A group of an unknown field, by its tag. Its end shows in the bytes.
    Group(u32),
}

/// The frames around the current place, the innermost last.
struct Stack<'a> {
    frames: [Frame<'a>; MAX_DEPTH],
    len: usize,
}

impl<'a> Stack<'a> {
    fn push(&mut self, frame: Frame<'a>) -> Option<()> {
        *self.frames.get_mut(self.len)? = frame;
        self.len = self.len.checked_add(1)?;
        Some(())
    }

    fn pop(&mut self) -> Option<Frame<'a>> {
        self.len = self.len.checked_sub(1)?;
        self.frames.get(self.len).copied()
    }

    /// The tag of the group that the current place is in, if in one.
    fn group(&self) -> Option<u32> {
        match self.frames.get(self.len.checked_sub(1)?)? {
            Frame::Group(tag) => Some(*tag),
            Frame::Message(..) => None,
        }
    }

    fn full(&self) -> bool {
        self.len >= self.frames.len()
    }
}

/// Whether the bytes decode as the message.
pub(super) fn valid(body: &[u8], message: Message) -> bool {
    check(body, message).is_some()
}

fn check(body: &[u8], request: Message) -> Option<()> {
    let mut stack = Stack {
        frames: [Frame::Group(0); MAX_DEPTH],
        len: 0,
    };
    let mut message = request;
    let mut reader = Reader::new(body);
    loop {
        let group = stack.group();
        if reader.is_empty() {
            match stack.pop() {
                None => return Some(()),
                // The end of a message: what is around it goes on.
                Some(Frame::Message(around, rest)) => (message, reader) = (around, rest),
                // A group has an end of its own.
                Some(Frame::Group(_)) => return None,
            }
            continue;
        }
        let (tag, wire) = reader.key()?;
        // What is in a group is not known.
        let known = if group.is_none() {
            message.field(tag)
        } else {
            None
        };
        match (known, wire) {
            (Some(Type::Message(inner)), Wire::Bytes) => {
                let content = reader.delimited()?;
                stack.push(Frame::Message(message, reader))?;
                (message, reader) = (inner, Reader::new(content));
            }
            (Some(Type::Varint | Type::Varints), Wire::Varint)
            | (Some(Type::Fixed64 | Type::Fixed64s), Wire::Fixed64)
            | (Some(Type::Fixed32), Wire::Fixed32)
            | (Some(Type::Bytes), Wire::Bytes) => reader.skip(wire)?,
            (Some(Type::Text), Wire::Bytes) => {
                std::str::from_utf8(reader.delimited()?).ok()?;
            }
            (Some(Type::Varints), Wire::Bytes) => {
                let mut packed = Reader::new(reader.delimited()?);
                while !packed.is_empty() {
                    packed.varint()?;
                }
            }
            (Some(Type::Fixed64s), Wire::Bytes) => {
                if !reader.delimited()?.len().is_multiple_of(8) {
                    return None;
                }
            }
            // Another wire type than that of the field.
            (Some(_), _) => return None,
            (None, Wire::EndGroup) => {
                if group != Some(tag) {
                    return None;
                }
                stack.pop()?;
            }
            (None, Wire::Group) => stack.push(Frame::Group(tag))?,
            // prost takes no unknown field at the limit, of any kind.
            (None, _) if stack.full() => return None,
            (None, _) => reader.skip(wire)?,
        }
    }
}
