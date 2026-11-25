//! The text settings of the exporter (design section 9): headers, endpoint,
//! resource attributes and `Retry-After`; and the halving of a refused body.
//!
//! The input is cut at NUL bytes into those four texts. Properties: an
//! accepted endpoint holds no credentials, query or fragment and a port from
//! 1 to 65535; a base endpoint ends in its signal path; no header has a
//! reserved name or a control character; a `Retry-After` wait never exceeds
//! one hour. The input is also halved, as metrics and as logs: the halves are
//! valid, not empty, and no longer than what was halved.
#![no_main]

use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::retry::parse_retry_after;
use argus_core::otlp::parse_resource_attributes;
use argus_core::otlp::split::{Halves, halve_logs, halve_metrics};
use libfuzzer_sys::fuzz_target;

// The list of `endpoint.rs`, which is private there.
const RESERVED: [&str; 14] = [
    "content-type",
    "content-encoding",
    "content-length",
    "host",
    "transfer-encoding",
    "connection",
    "user-agent",
    "expect",
    "accept-encoding",
    "te",
    "trailer",
    "upgrade",
    "keep-alive",
    "proxy-connection",
];

fuzz_target!(|data: &[u8]| {
    for halve in [halve_metrics, halve_logs] {
        halves(halve, data);
    }

    let mut parts = data.split(|b| *b == 0).map(String::from_utf8_lossy);
    let headers = parts.next().unwrap_or_default();
    let url = parts.next().unwrap_or_default();
    let attrs = parts.next().unwrap_or_default();
    let wait = parts.next().unwrap_or_default();

    if let Ok(h) = Headers::parse(&headers) {
        for (k, v) in h.iter() {
            assert!(!k.is_empty());
            assert!(!RESERVED.iter().any(|r| k.eq_ignore_ascii_case(r)));
            assert!(!v.chars().any(char::is_control));
        }
        assert_eq!(h.len(), h.iter().count());
    }

    if let Ok(e) = Endpoint::full(&url) {
        endpoint(&e);
    }
    for (signal, tail) in [(Signal::Metrics, "/v1/metrics"), (Signal::Logs, "/v1/logs")] {
        if let Ok(e) = Endpoint::base(&url, signal) {
            endpoint(&e);
            assert!(e.as_uri().path().ends_with(tail));
        }
    }

    if let Ok(list) = parse_resource_attributes(&attrs) {
        assert!(list.iter().all(|(k, _)| !k.is_empty()));
    }

    // The clock is the first eight bytes of the data, so a date is near or
    // far from it.
    let mut raw = [0u8; 8];
    for (d, s) in raw.iter_mut().zip(data) {
        *d = *s;
    }
    if let Some(d) = parse_retry_after(&wait, u64::from_le_bytes(raw)) {
        assert!(d.as_secs() <= 3600);
    }
});

/// One step, and one more with each half.
fn halves(halve: fn(&[u8]) -> Halves, body: &[u8]) {
    let Halves::Two(first, second) = halve(body) else {
        return;
    };
    for half in [&first, &second] {
        assert!(!half.is_empty() && half.len() <= body.len());
        match halve(half) {
            Halves::Undecodable => panic!("a half is not valid"),
            Halves::Single => {}
            Halves::Two(a, b) => assert!(a.len() <= half.len() && b.len() <= half.len()),
        }
    }
}

fn endpoint(e: &Endpoint) {
    let uri = e.as_uri();
    let authority = uri.authority().expect("an endpoint has an authority");
    assert!(!authority.as_str().contains('@'));
    assert!(uri.query().is_none());
    assert!(!uri.to_string().contains('#'));
    assert!(e.port() != 0);
    assert!(!e.host().is_empty());
    assert_eq!(e.is_plaintext(), uri.scheme_str() == Some("http"));
}
