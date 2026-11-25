//! The output of `getent ahosts` (design section 9.1).
//!
//! Properties: an accepted output has at least one address, each address
//! once, and no IPv4-mapped IPv6 address; the parser is deterministic.
#![no_main]

use std::collections::HashSet;
use std::net::IpAddr;

use argus_core::http::lookup::parse_getent;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let first = parse_getent(data);
    let second = parse_getent(data);
    assert_eq!(first.is_ok(), second.is_ok());
    let (Ok(a), Ok(b)) = (first, second) else {
        return;
    };
    assert_eq!(a, b);
    assert!(!a.is_empty());
    let unique: HashSet<&IpAddr> = a.iter().collect();
    assert_eq!(unique.len(), a.len());
    for ip in &a {
        if let IpAddr::V6(v6) = ip {
            assert!(v6.to_ipv4_mapped().is_none());
        }
    }
});
