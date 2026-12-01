//! The value of one result column (design section 6.3).

/// A result value. A type without a variant of its own (numeric, arrays,
/// infinite dates, uuid) arrives as [`Value::Text`].
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Value<'a> {
    /// SQL `NULL`.
    Null,
    /// `int2`, `int4` and `int8`.
    Int(i64),
    /// `float4` and `float8`.
    Float(f64),
    /// `bool`.
    Bool(bool),
    /// A `timestamp`, `timestamptz` or `date` as Unix seconds.
    UnixSeconds(i64),
    /// Text in UTF-8.
    Text(&'a str),
    /// Bytes that may not be UTF-8, such as `bytea`.
    Bytes(&'a [u8]),
}
