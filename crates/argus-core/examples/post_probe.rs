//! Posts once to a server in another process and prints the outcome:
//! `ok <status>` or `err <kind>: <cause>`. `tests/container.rs` runs it under
//! strace against `tools/container/server.py`: a test binary starts threads
//! of its own, and this program must start none (design S2).
//!
//! Usage: `post_probe CASE [CA_FILE]`, with CASE one of
//!
//! - `success`: a 200 from port 4318;
//! - `refused`: nothing listens on port 4321;
//! - `tls`: an `https` endpoint on port 4319, whose server answers the
//!   handshake with plain text (CA_FILE gets a certificate to trust, so that
//!   the failure is the handshake);
//! - `hang`: port 4320 accepts and never answers, so the request times out
//!   after 500 ms;
//! - `shutdown`: the same, and a shutdown arrives after 200 ms;
//! - `name`: `success` through a host name, which a `getent` child resolves;
//! - `control`: ureq's own agent with its default resolver on a host name and
//!   a timeout, which starts a thread. It shows that the trace sees one.

use std::error::Error;
use std::fs;
use std::io;
use std::os::fd::BorrowedFd;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant};

use argus_core::clock::SystemClock;
use argus_core::http::client::{Client, ClientOptions, Compression, PostError};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::getent::{Getent, Options};
use argus_core::http::lookup::AddressCache;
use argus_core::http::tls::TlsSettings;
use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};

static PID: AtomicI32 = AtomicI32::new(0);

/// A [`TestWait`] that marks a shutdown after a delay, by itself: the
/// program has one thread, so nothing else can play the signal handler.
#[derive(Debug)]
struct ShutdownAfter {
    inner: TestWait,
    start: Instant,
    after: Option<Duration>,
    fired: AtomicBool,
}

impl Wait for ShutdownAfter {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        loop {
            if let Some(after) = self.after
                && !self.fired.load(Ordering::SeqCst)
            {
                let until = after.saturating_sub(self.start.elapsed());
                if until.is_zero() {
                    self.fired.store(true, Ordering::SeqCst);
                    self.inner.request_shutdown();
                } else if until < timeout {
                    match self.inner.wait(fd, interest, until, mode)? {
                        Woken::TimedOut => continue,
                        other => return Ok(other),
                    }
                }
            }
            return self.inner.wait(fd, interest, timeout, mode);
        }
    }

    fn shutdown_requested(&self) -> bool {
        self.inner.shutdown_requested()
    }
}

fn kind(e: &PostError) -> &'static str {
    match e {
        PostError::Connect(_) => "connect",
        PostError::Timeout(_) => "timeout",
        PostError::Tls(_) => "tls",
        PostError::Shutdown => "shutdown",
        PostError::Lookup(_) | PostError::LookupUnavailable(_) => "lookup",
        PostError::Protocol(_) => "protocol",
        _ => "other",
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let case = args.next().ok_or("usage: post_probe CASE [CA_FILE]")?;
    if case == "control" {
        let config = ureq::config::Config::builder()
            .timeout_global(Some(Duration::from_secs(2)))
            .build();
        let status = ureq::Agent::new_with_config(config)
            .get("http://localhost:4318/")
            .call()?
            .status();
        println!("ok {status}");
        return Ok(());
    }
    let (url, timeout, after) = match case.as_str() {
        "success" => ("http://127.0.0.1:4318/v1/metrics", 5000, None),
        "name" => ("http://localhost:4318/v1/metrics", 5000, None),
        "refused" => ("http://127.0.0.1:4321/v1/metrics", 5000, None),
        "tls" => ("https://127.0.0.1:4319/v1/metrics", 5000, None),
        "hang" => ("http://127.0.0.1:4320/v1/metrics", 500, None),
        "shutdown" => ("http://127.0.0.1:4320/v1/metrics", 5000, Some(200)),
        other => return Err(format!("unknown case {other}").into()),
    };
    let mut tls = TlsSettings::default();
    if case == "tls" {
        let path = PathBuf::from(args.next().ok_or("tls needs a CA_FILE")?);
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
        fs::write(&path, cert.cert.pem())?;
        tls.ca_file = Some(path);
    }
    let wait = Arc::new(ShutdownAfter {
        inner: TestWait::new()?,
        start: Instant::now(),
        after: after.map(Duration::from_millis),
        fired: AtomicBool::new(false),
    });
    let otlp_timeout = Duration::from_millis(timeout);
    // The server's environment, without RES_OPTIONS, as the lookup example.
    let mut options = Options::new(false, &PID);
    options.env.retain(|(k, _)| k != "RES_OPTIONS");
    let getent = Getent::new(wait.clone(), options);
    let cache = Arc::new(AddressCache::new(
        getent,
        SystemClock,
        wait.clone(),
        otlp_timeout,
    ));
    let client = Client::new(
        ClientOptions {
            endpoint: Endpoint::full(url)?,
            signal: Signal::Metrics,
            compression: Compression::Gzip,
            tls,
            otlp_timeout,
            version: "0",
        },
        wait,
        cache,
    )?;
    // Two requests: the second shows that the first left nothing behind.
    for _ in 0..2 {
        let line = match client.post(
            &Headers::default(),
            &client.prepare(&[7_u8; 4096]),
            otlp_timeout,
            Interrupt::OnShutdown,
        ) {
            Ok(r) => format!("ok {}", r.status),
            Err(e) => format!("err {}: {e}", kind(&e)),
        };
        println!("{line}");
        if case == "success" || case == "name" {
            continue;
        }
        break;
    }
    Ok(())
}
