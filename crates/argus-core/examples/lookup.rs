//! Looks a host name up as an exporter does and prints the addresses and the
//! time in milliseconds. `tests/container.rs` runs it under strace: a test
//! binary starts threads of its own, and this program starts none.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::AtomicI32;
use std::time::{Duration, Instant};

use argus_core::http::getent::{Getent, Options};
use argus_core::http::lookup::{HostName, Lookup};
use argus_core::http::wait::TestWait;

static PID: AtomicI32 = AtomicI32::new(0);

fn main() -> Result<(), Box<dyn Error>> {
    let name = std::env::args()
        .nth(1)
        .ok_or("usage: lookup HOST (the name to look up)")?;
    let host = HostName::parse(&name)?;
    // The environment of the server, without RES_OPTIONS.
    let mut options = Options::new(false, &PID);
    options.env.retain(|(k, _)| k != "RES_OPTIONS");
    let getent = Getent::new(Arc::new(TestWait::new()?), options);
    // The second lookup shows that one leaves nothing behind for the next.
    for _ in 0..2 {
        let start = Instant::now();
        let addresses = getent.lookup(&host, Duration::from_millis(2500))?;
        let took = start.elapsed().as_millis();
        println!("{took} {addresses:?}");
    }
    Ok(())
}
