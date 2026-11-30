//! The name server fault (section 13.5): the name server dead, answering
//! only after 10 s, and the first of two dead. It runs only inside the
//! container image of the integration tests (`tools/container`), where the
//! name servers of `dns.py` listen; [`super::plan`] skips it elsewhere.

use super::Condition;
use super::driver::Context;
use crate::stress::StressError;

/// Runs the fault.
pub fn run(_ctx: &mut Context<'_>) -> Result<Vec<Condition>, StressError> {
    Err(StressError::NotBuilt("the name server fault"))
}
