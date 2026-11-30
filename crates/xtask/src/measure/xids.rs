//! Transaction IDs used by pg_argus (design section 13.3): the advance of
//! `pg_snapshot_xmax(pg_current_snapshot())` over a run, minus the
//! transactions of the application load, failed ones included. A client
//! that pgbench aborted leaves a transaction that may or may not have an
//! ID, so a run with one has no figure. Autovacuum
//! is off in both arms, and the statements of the harness assign no
//! transaction ID: [`XMAX`] and the reads of `pg_stat_activity` and
//! `pg_database` are plain `SELECT`s of functions and views that assign none.

use crate::env::server::Server;

/// The statement that reads the next transaction ID to be assigned.
pub const XMAX: &str = "SELECT pg_catalog.pg_snapshot_xmax(pg_catalog.pg_current_snapshot())";

/// `XMAX`'s output.
pub fn parse_xmax(text: &str) -> Option<u64> {
    text.trim().parse().ok()
}

/// Reads [`XMAX`] in database `postgres`.
pub fn read_xmax(server: &Server) -> Result<u64, String> {
    let out = server.psql("postgres", &[XMAX])?;
    parse_xmax(&out).ok_or_else(|| format!("xmax: {out:?}"))
}

/// The transaction IDs that pg_argus used from `before` to `after`, the two
/// reads of [`XMAX`], with `transactions` application transactions that
/// ended without error and `failed` that failed; negative when the load
/// assigned fewer than it counts.
pub fn used(before: u64, after: u64, transactions: u64, failed: u64) -> i128 {
    let advance = i128::from(after).saturating_sub(i128::from(before));
    advance
        .saturating_sub(i128::from(transactions))
        .saturating_sub(i128::from(failed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xid_arithmetic() {
        assert_eq!(parse_xmax("186500\n"), Some(186_500));
        assert_eq!(parse_xmax(""), None);
        // An idle run.
        assert_eq!(used(186_500, 186_500, 0, 0), 0);
        // 100 transactions and 10 failed ones, each with an ID: none left
        // for pg_argus; without the failed ones it would be 10.
        assert_eq!(used(1_000, 1_110, 100, 10), 0);
        // Two IDs of pg_argus besides the load.
        assert_eq!(used(1_000, 1_112, 100, 10), 2);
        assert_eq!(used(1_000, 1_090, 100, 0), -10);
    }
}
