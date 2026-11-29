//! What the unit tests share.

use std::time::Duration;

/// An upper time limit, enforced only when `ARGUS_TEST_TIMING` is 1 and
/// then multiplied by `ARGUS_TEST_TIME_FACTOR`, as in `tests/common`.
pub(crate) fn within(limit: Duration) -> Duration {
    if std::env::var_os("ARGUS_TEST_TIMING").is_none_or(|v| v != "1") {
        return limit.saturating_add(Duration::from_secs(24 * 3600));
    }
    let factor = std::env::var("ARGUS_TEST_TIME_FACTOR")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|f| *f > 0);
    limit.saturating_mul(factor.unwrap_or(1))
}
