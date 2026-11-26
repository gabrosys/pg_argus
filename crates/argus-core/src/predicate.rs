//! The value of a predicate query, read as CNPG reads it (design 6.1).
//!
//! CNPG scans the first column of the first row into Go's `sql.NullBool`
//! (`isCollectable`, `pkg/management/postgres/metrics/parser.go`). pgx v5.13.0
//! `stdlib` hands the value to `driver.Bool` as Go `bool` for boolean, as an
//! integer for int2, int4, int8, oid, xid and cid, as `float64` or
//! `time.Time` for float4, float8, date and the timestamps, as bytes for
//! bytea, and as the text of the value for every other type, json, jsonb and
//! xml included (`initValueFuncs` in `stdlib/sql.go`). `driver.Bool` then
//! takes a bool, an integer 1 or 0, and text or bytes through
//! `strconv.ParseBool`: `1 t T TRUE true True` and `0 f F FALSE false
//! False`. A float, a date or a timestamp fails the query, and so does any
//! other value that no rule reads. No row and NULL are false; the caller
//! reads them.
//!
//! The caller passes the value as the output of the type's output function,
//! which for boolean is `t` or `f`, and for bytea the bytes themselves.

/// Type OIDs of the catalog, fixed in `pg_type.dat` on every major.
pub mod oid {
    /// `boolean`.
    pub const BOOL: u32 = 16;
    /// `bytea`.
    pub const BYTEA: u32 = 17;
    /// `bigint`.
    pub const INT8: u32 = 20;
    /// `smallint`.
    pub const INT2: u32 = 21;
    /// `integer`.
    pub const INT4: u32 = 23;
    /// `oid`.
    pub const OID: u32 = 26;
    /// `xid`.
    pub const XID: u32 = 28;
    /// `cid`.
    pub const CID: u32 = 29;
    /// `real`.
    pub const FLOAT4: u32 = 700;
    /// `double precision`.
    pub const FLOAT8: u32 = 701;
    /// `date`.
    pub const DATE: u32 = 1082;
    /// `timestamp`.
    pub const TIMESTAMP: u32 = 1114;
    /// `timestamptz`.
    pub const TIMESTAMPTZ: u32 = 1184;
}

/// Why a predicate value fails its query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The type cannot be read as a boolean, `InvalidOid` included: a query
    /// without a column.
    Type,
    /// The value is none of the forms of a boolean.
    Value,
}

/// Whether a value that is not NULL, of the column type `type_oid`, makes
/// the predicate hold.
///
/// # Errors
///
/// [`Refusal::Type`] for a float, a date, a timestamp or `InvalidOid`, and
/// [`Refusal::Value`] for a value that is not a boolean.
pub fn holds(type_oid: u32, value: &[u8]) -> Result<bool, Refusal> {
    use oid::{CID, DATE, FLOAT4, FLOAT8, INT2, INT4, INT8, OID, TIMESTAMP, TIMESTAMPTZ, XID};
    match type_oid {
        0 | FLOAT4 | FLOAT8 | DATE | TIMESTAMP | TIMESTAMPTZ => Err(Refusal::Type),
        INT2 | INT4 | INT8 | OID | XID | CID => match value {
            b"1" => Ok(true),
            b"0" => Ok(false),
            _ => Err(Refusal::Value),
        },
        _ => match value {
            b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
            b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
            _ => Err(Refusal::Value),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::oid::*;
    use super::*;

    const TEXT: u32 = 25;
    const VARCHAR: u32 = 1043;
    const NUMERIC: u32 = 1700;
    const CHAR: u32 = 18;
    const JSONB: u32 = 3802;
    const UUID: u32 = 2950;

    #[test]
    fn values_are_read_as_cnpg_reads_them() {
        let cases: [(u32, &[u8], Result<bool, Refusal>); 24] = [
            (BOOL, b"t", Ok(true)),
            (BOOL, b"f", Ok(false)),
            (INT4, b"1", Ok(true)),
            (INT8, b"0", Ok(false)),
            (INT2, b"2", Err(Refusal::Value)),
            (INT4, b"t", Err(Refusal::Value)),
            (OID, b"0", Ok(false)),
            (XID, b"1", Ok(true)),
            (CID, b"1", Ok(true)),
            (TEXT, b"True", Ok(true)),
            (TEXT, b"TRUE", Ok(true)),
            (VARCHAR, b"f", Ok(false)),
            (TEXT, b"False", Ok(false)),
            (TEXT, b"yes", Err(Refusal::Value)),
            (TEXT, b"", Err(Refusal::Value)),
            (NUMERIC, b"1", Ok(true)),
            (CHAR, b"t", Ok(true)),
            (BYTEA, b"true", Ok(true)),
            (JSONB, b"false", Ok(false)),
            (
                UUID,
                b"00000000-0000-0000-0000-000000000001",
                Err(Refusal::Value),
            ),
            (FLOAT8, b"1", Err(Refusal::Type)),
            (FLOAT4, b"0", Err(Refusal::Type)),
            (DATE, b"2024-01-02", Err(Refusal::Type)),
            (0, b"", Err(Refusal::Type)),
        ];
        for (type_oid, value, expected) in cases {
            assert_eq!(
                holds(type_oid, value),
                expected,
                "{type_oid} {:?}",
                String::from_utf8_lossy(value)
            );
        }
        for timestamp in [TIMESTAMP, TIMESTAMPTZ] {
            assert_eq!(holds(timestamp, b"1"), Err(Refusal::Type));
        }
    }
}
