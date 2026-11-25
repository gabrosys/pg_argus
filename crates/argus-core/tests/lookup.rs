//! Tests of the address cache and the `getent` parser (design section 9.1)
//! with a scripted lookup, a test clock and a test wait.
#![cfg(feature = "test-support")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use argus_core::clock::{Mono, TestClock};
use argus_core::http::lookup::{
    AddressCache, HostName, Lookup, LookupError, SharedCache, parse_getent,
};
use argus_core::http::wait::TestWait;
use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::Resolver;
use ureq::unversioned::transport::NextTimeout;

const OTLP_TIMEOUT: Duration = Duration::from_secs(10);

/// A lookup that answers from a script and records each call.
#[derive(Debug, Default)]
struct Script {
    answers: Mutex<VecDeque<Result<Vec<IpAddr>, LookupError>>>,
    calls: Mutex<Vec<(String, Duration)>>,
}

impl Script {
    fn push(&self, a: Result<Vec<IpAddr>, LookupError>) {
        self.answers.lock().unwrap().push_back(a);
    }
    fn calls(&self) -> Vec<(String, Duration)> {
        self.calls.lock().unwrap().clone()
    }
}

impl Lookup for Script {
    fn lookup(&self, host: &HostName, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        self.calls
            .lock()
            .unwrap()
            .push((host.as_str().to_owned(), limit));
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Err(LookupError::Failed("script is empty".into())))
    }
}

struct Fixture {
    script: Arc<Script>,
    clock: Arc<TestClock>,
    wait: Arc<TestWait>,
    cache: AddressCache,
}

fn fixture() -> Fixture {
    let script = Arc::new(Script::default());
    let clock = Arc::new(TestClock::new(Mono::from_nanos(1_000_000_000_000)));
    let wait = Arc::new(TestWait::new().unwrap());
    let cache = AddressCache::new(script.clone(), clock.clone(), wait.clone(), OTLP_TIMEOUT);
    Fixture {
        script,
        clock,
        wait,
        cache,
    }
}

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

fn host(s: &str) -> HostName {
    HostName::parse(s).unwrap()
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn next(after: Duration) -> NextTimeout {
    NextTimeout {
        after: after.into(),
        reason: ureq::Timeout::PerCall,
        per_read: None,
        per_write: None,
    }
}

fn resolve(
    f: &Fixture,
    uri: &str,
    after: Duration,
) -> Result<Vec<std::net::SocketAddr>, ureq::Error> {
    let uri: Uri = uri.parse().unwrap();
    f.cache
        .resolve(&uri, &Config::default(), next(after))
        .map(|v| v.iter().copied().collect())
}

// ---- HostName ----

#[test]
fn host_names_accepted() {
    for s in [
        "a",
        "example.com",
        "a-b.c_d.example.",
        "1.2.3.4",
        "x".repeat(253).as_str(),
    ] {
        assert_eq!(HostName::parse(s).unwrap().as_str(), s, "{s}");
    }
}

#[test]
fn host_names_rejected() {
    for s in [
        "",
        "-x",
        "a b",
        "é",
        "a/b",
        "a:b",
        "a\n",
        "x".repeat(254).as_str(),
    ] {
        assert!(HostName::parse(s).is_err(), "{s:?}");
    }
}

// ---- parse_getent ----

#[test]
fn getent_takes_first_field_and_removes_duplicates() {
    let out = b"93.184.216.34   STREAM example.com\n93.184.216.34   DGRAM\n\
                93.184.216.34   RAW\n2606:2800::1  STREAM example.com\n";
    assert_eq!(
        parse_getent(out).unwrap(),
        vec![ip("93.184.216.34"), ip("2606:2800::1")]
    );
}

#[test]
fn getent_skips_garbage_and_maps_v4_in_v6() {
    let out =
        b"\nnot-an-address STREAM x\n\xff\xfe STREAM\n::ffff:10.0.0.1 STREAM x\n10.0.0.1 DGRAM\n";
    assert_eq!(parse_getent(out).unwrap(), vec![ip("10.0.0.1")]);
}

#[test]
fn getent_skips_scoped_addresses() {
    let out = b"fe80::1%eth0 STREAM x\n::1 STREAM x\n";
    assert_eq!(
        parse_getent(out).unwrap(),
        vec![IpAddr::V6(Ipv6Addr::LOCALHOST)]
    );
}

#[test]
fn getent_without_address_is_an_error() {
    assert!(parse_getent(b"").is_err());
    assert!(parse_getent(b"garbage\n").is_err());
}

// ---- cache ----

#[test]
fn hit_within_60_s_starts_no_lookup() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    let h = host("a.example");
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    // "For 60 seconds" is inclusive: exactly 60 s old is still a hit.
    f.clock.advance(secs(60));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    assert_eq!(f.script.calls().len(), 1);
    f.clock.advance(Duration::from_nanos(1));
    f.script.push(Ok(vec![ip("10.0.0.2")]));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.2")]
    );
    assert_eq!(f.script.calls().len(), 2);
}

#[test]
fn failure_uses_previous_addresses_without_lookup_for_10_s() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(5)).unwrap();
    f.clock.advance(secs(61));
    f.script.push(Err(LookupError::Failed("boom".into())));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    assert_eq!(f.script.calls().len(), 2);
    f.clock.advance(secs(10));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    assert_eq!(f.script.calls().len(), 2);
    f.clock.advance(Duration::from_nanos(1));
    f.script.push(Ok(vec![ip("10.0.0.3")]));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.3")]
    );
    assert_eq!(f.script.calls().len(), 3);
}

#[test]
fn failure_without_previous_addresses_is_remembered_for_10_s() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Err(LookupError::NotFound));
    assert_eq!(f.cache.addresses(&h, secs(5)), Err(LookupError::NotFound));
    f.clock.advance(secs(10));
    assert_eq!(f.cache.addresses(&h, secs(5)), Err(LookupError::NotFound));
    assert_eq!(f.script.calls().len(), 1);
    f.clock.advance(Duration::from_nanos(1));
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    assert!(f.cache.addresses(&h, secs(5)).is_ok());
    assert_eq!(f.script.calls().len(), 2);
}

#[test]
fn previous_addresses_are_used_up_to_one_hour_inclusive() {
    let h = host("a.example");
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(5)).unwrap();
    f.clock.advance(secs(3600));
    f.script.push(Err(LookupError::Failed("x".into())));
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    let g = fixture();
    g.script.push(Ok(vec![ip("10.0.0.1")]));
    g.cache.addresses(&h, secs(5)).unwrap();
    g.clock.advance(secs(3600) + Duration::from_nanos(1));
    g.script.push(Err(LookupError::Failed("x".into())));
    assert_eq!(
        g.cache.addresses(&h, secs(5)),
        Err(LookupError::Failed("x".into()))
    );
}

#[test]
fn hosts_do_not_share_entries() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.script.push(Ok(vec![ip("10.0.0.2")]));
    assert_eq!(
        f.cache.addresses(&host("a.example"), secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    assert_eq!(
        f.cache.addresses(&host("b.example"), secs(5)).unwrap(),
        vec![ip("10.0.0.2")]
    );
    // A failure of one does not touch the other.
    f.clock.advance(secs(61));
    f.script.push(Err(LookupError::NotFound));
    assert!(f.cache.addresses(&host("a.example"), secs(5)).is_ok());
    f.script.push(Ok(vec![ip("10.0.0.9")]));
    assert_eq!(
        f.cache.addresses(&host("b.example"), secs(5)).unwrap(),
        vec![ip("10.0.0.9")]
    );
}

#[test]
fn limit_is_a_quarter_of_the_timeout_only_with_previous_addresses() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(8)).unwrap();
    f.clock.advance(secs(61));
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(8)).unwrap();
    // Time left shorter than a quarter: the time left.
    f.clock.advance(secs(61));
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, Duration::from_secs(1)).unwrap();
    let limits: Vec<_> = f.script.calls().iter().map(|c| c.1).collect();
    assert_eq!(limits, vec![secs(8), Duration::from_millis(2500), secs(1)]);
}

#[test]
fn a_new_otlp_timeout_changes_the_limit_and_keeps_the_addresses() {
    // A client that is rebuilt after a reload keeps the cache and its
    // addresses, and sets the new timeout on it.
    let f = fixture();
    let h = host("a.example");
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(30)).unwrap();
    f.cache.set_otlp_timeout(secs(40));
    f.clock.advance(secs(61));
    f.script.push(Err(LookupError::Timeout));
    // The previous addresses stand in, and the lookup got a quarter of 40 s.
    assert_eq!(f.cache.addresses(&h, secs(30)).unwrap(), [ip("10.0.0.1")]);
    assert_eq!(f.script.calls()[1].1, secs(10));
    // A timeout that never happens limits a lookup to the new timeout.
    f.cache.set_otlp_timeout(secs(7));
    let uri: Uri = "http://b.example/".parse().unwrap();
    f.script.push(Ok(vec![ip("10.0.0.2")]));
    let none = NextTimeout {
        after: ureq::unversioned::transport::time::Duration::NotHappening,
        ..next(secs(1))
    };
    f.cache.resolve(&uri, &Config::default(), none).unwrap();
    assert_eq!(f.script.calls()[2].1, secs(7));
}

#[test]
fn the_error_of_the_last_lookup_is_reachable_through_a_shared_resolver() {
    let script = Arc::new(Script::default());
    let cache = Arc::new(AddressCache::new(
        script.clone(),
        Arc::new(TestClock::new(Mono::from_nanos(1_000_000_000_000))),
        Arc::new(TestWait::new().unwrap()),
        OTLP_TIMEOUT,
    ));
    // The agent takes the resolver by value; the caller keeps the cache.
    let resolver = SharedCache::new(cache.clone());
    let copy = resolver.clone();
    script.push(Err(LookupError::Unavailable("no getent".into())));
    let uri: Uri = "http://a.example/".parse().unwrap();
    let e = copy
        .resolve(&uri, &Config::default(), next(secs(5)))
        .unwrap_err();
    assert!(matches!(e, ureq::Error::HostNotFound), "{e:?}");
    assert_eq!(
        cache.last_error(),
        Some(LookupError::Unavailable("no getent".into()))
    );
    script.push(Ok(vec![ip("10.0.0.1")]));
    // Another host: a failure is remembered for 10 s.
    let uri: Uri = "http://b.example/".parse().unwrap();
    let found = resolver
        .resolve(&uri, &Config::default(), next(secs(5)))
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(cache.last_error(), None);
    assert!(Arc::ptr_eq(&resolver.cache(), &cache));
}

#[test]
fn limit_is_the_time_left_when_previous_addresses_are_too_old() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(8)).unwrap();
    f.clock.advance(secs(3601));
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(8)).unwrap();
    assert_eq!(f.script.calls()[1].1, secs(8));
}

#[test]
fn no_lookup_after_shutdown_and_previous_addresses_are_used() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&h, secs(5)).unwrap();
    f.clock.advance(secs(120));
    f.wait.request_shutdown();
    assert_eq!(
        f.cache.addresses(&h, secs(5)).unwrap(),
        vec![ip("10.0.0.1")]
    );
    assert_eq!(f.script.calls().len(), 1);
    // Too old, or unknown: no lookup and a shutdown error.
    assert_eq!(
        f.cache.addresses(&host("b.example"), secs(5)),
        Err(LookupError::Shutdown)
    );
    f.clock.advance(secs(3600));
    assert_eq!(f.cache.addresses(&h, secs(5)), Err(LookupError::Shutdown));
    assert_eq!(f.script.calls().len(), 1);
}

#[test]
fn shutdown_during_a_lookup_is_not_remembered_as_a_failure() {
    let f = fixture();
    let h = host("a.example");
    f.script.push(Err(LookupError::Shutdown));
    assert_eq!(f.cache.addresses(&h, secs(5)), Err(LookupError::Shutdown));
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    assert!(f.cache.addresses(&h, secs(5)).is_ok());
    assert_eq!(f.script.calls().len(), 2);
}

#[test]
fn resolver_maps_errors() {
    let f = fixture();
    f.script.push(Err(LookupError::NotFound));
    assert!(matches!(
        resolve(&f, "http://a.example/", secs(5)),
        Err(ureq::Error::HostNotFound)
    ));
    f.script.push(Err(LookupError::Failed("x".into())));
    assert!(matches!(
        resolve(&f, "http://b.example/", secs(5)),
        Err(ureq::Error::HostNotFound)
    ));
    f.script
        .push(Err(LookupError::Unavailable("no getent".into())));
    assert!(matches!(
        resolve(&f, "http://e.example/", secs(5)),
        Err(ureq::Error::HostNotFound)
    ));
    assert_eq!(
        f.cache.last_error(),
        Some(LookupError::Unavailable("no getent".into()))
    );
    f.script.push(Err(LookupError::Timeout));
    assert!(matches!(
        resolve(&f, "http://c.example/", secs(5)),
        Err(ureq::Error::Timeout(ureq::Timeout::Resolve))
    ));
    f.script.push(Err(LookupError::Shutdown));
    match resolve(&f, "http://d.example/", secs(5)) {
        Err(ureq::Error::Other(e)) => {
            assert_eq!(
                e.downcast_ref::<LookupError>(),
                Some(&LookupError::Shutdown)
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(f.cache.last_error(), Some(LookupError::Shutdown));
}

#[test]
fn not_found_names_both_causes_of_getent_status_2() {
    let text = LookupError::NotFound.to_string();
    assert!(text.contains("not found"), "{text}");
    assert!(text.contains("no answer from the name server"), "{text}");
}

#[test]
fn resolver_uses_port_of_uri_or_scheme() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1"), ip("::1")]));
    let got = resolve(&f, "http://a.example:4318/v1/logs", secs(5)).unwrap();
    assert_eq!(
        got,
        vec![
            "10.0.0.1:4318".parse().unwrap(),
            "[::1]:4318".parse().unwrap()
        ]
    );
    let got = resolve(&f, "https://a.example/", secs(5)).unwrap();
    assert_eq!(got[0].port(), 443);
}

#[test]
fn ip_literals_never_reach_the_lookup() {
    let f = fixture();
    let got = resolve(&f, "http://192.0.2.7:4318/", secs(5)).unwrap();
    assert_eq!(got, vec!["192.0.2.7:4318".parse().unwrap()]);
    let got = resolve(&f, "http://[2001:db8::1]:4318/", secs(5)).unwrap();
    assert_eq!(got, vec!["[2001:db8::1]:4318".parse().unwrap()]);
    let got = resolve(&f, "http://[2001:db8::1]/", secs(5)).unwrap();
    assert_eq!(got[0].port(), 80);
    assert!(f.script.calls().is_empty());
}

#[test]
fn invalid_host_names_do_not_reach_the_lookup() {
    let f = fixture();
    assert!(resolve(&f, "http://-x.example/", secs(5)).is_err());
    assert!(f.script.calls().is_empty());
}

#[test]
fn more_than_16_addresses_are_cut_in_order_without_duplicates() {
    let f = fixture();
    let mut all: Vec<IpAddr> = (1..=20_u8)
        .map(|i| Ipv4Addr::new(10, 0, 0, i).into())
        .collect();
    all.insert(1, all[0]);
    f.script.push(Ok(all.clone()));
    let got = f.cache.addresses(&host("a.example"), secs(5)).unwrap();
    all.remove(1);
    assert_eq!(got, all[..16].to_vec());
}

#[test]
fn cache_keeps_at_most_16_hosts_and_drops_the_oldest_used() {
    let f = fixture();
    for i in 0..16 {
        f.script.push(Ok(vec![ip("10.0.0.1")]));
        f.cache
            .addresses(&host(&format!("h{i}.example")), secs(5))
            .unwrap();
    }
    // Use h0 again so that h1 is the oldest used.
    f.cache.addresses(&host("h0.example"), secs(5)).unwrap();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&host("h16.example"), secs(5)).unwrap();
    assert_eq!(f.script.calls().len(), 17);
    f.cache.addresses(&host("h0.example"), secs(5)).unwrap();
    assert_eq!(f.script.calls().len(), 17);
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&host("h1.example"), secs(5)).unwrap();
    assert_eq!(f.script.calls().len(), 18);
}

#[test]
fn host_names_differing_in_case_share_an_entry() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    f.cache.addresses(&host("A.Example"), secs(5)).unwrap();
    f.cache.addresses(&host("a.example"), secs(5)).unwrap();
    assert_eq!(f.script.calls().len(), 1);
    // The original text is passed on.
    assert_eq!(f.script.calls()[0].0, "A.Example");
}

#[test]
fn empty_answer_counts_as_not_found() {
    let f = fixture();
    f.script.push(Ok(vec![]));
    assert_eq!(
        f.cache.addresses(&host("a.example"), secs(5)),
        Err(LookupError::NotFound)
    );
}

#[test]
fn a_panicking_lookup_does_not_disable_the_cache() {
    #[derive(Debug, Default)]
    struct PanicsOnce(std::sync::atomic::AtomicBool);
    impl Lookup for PanicsOnce {
        fn lookup(&self, _: &HostName, _: Duration) -> Result<Vec<IpAddr>, LookupError> {
            if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
                panic!("scripted panic");
            }
            Ok(vec![ip("10.0.0.1")])
        }
    }
    let cache = AddressCache::new(
        PanicsOnce::default(),
        Arc::new(TestClock::new(Mono::from_nanos(1))),
        Arc::new(TestWait::new().unwrap()),
        OTLP_TIMEOUT,
    );
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cache.addresses(&host("a.example"), secs(1))
    }));
    assert!(r.is_err());
    assert_eq!(
        cache.addresses(&host("a.example"), secs(1)).unwrap(),
        vec![ip("10.0.0.1")]
    );
}

#[test]
fn every_failure_kind_falls_back_to_previous_addresses() {
    for e in [
        LookupError::Timeout,
        LookupError::NotFound,
        LookupError::Unavailable("no getent".into()),
        LookupError::Failed("x".into()),
        LookupError::Shutdown,
    ] {
        let f = fixture();
        let h = host("a.example");
        f.script.push(Ok(vec![ip("10.0.0.1")]));
        f.cache.addresses(&h, secs(5)).unwrap();
        f.clock.advance(secs(61));
        f.script.push(Err(e.clone()));
        assert_eq!(
            f.cache.addresses(&h, secs(5)).unwrap(),
            vec![ip("10.0.0.1")],
            "{e:?}"
        );
    }
}

#[test]
fn timeout_names_the_lookup_whatever_limited_the_attempt() {
    let f = fixture();
    f.script.push(Err(LookupError::Timeout));
    let uri: Uri = "http://a.example/".parse().unwrap();
    // The first one is the lookup, the others are the failure remembered.
    for reason in [
        ureq::Timeout::Resolve,
        ureq::Timeout::Global,
        ureq::Timeout::PerCall,
    ] {
        let t = NextTimeout {
            reason,
            ..next(secs(5))
        };
        assert!(matches!(
            f.cache.resolve(&uri, &Config::default(), t),
            Err(ureq::Error::Timeout(ureq::Timeout::Resolve))
        ));
        assert_eq!(f.cache.last_error(), Some(LookupError::Timeout));
    }
    assert_eq!(f.script.calls().len(), 1);
}

#[test]
fn timeout_that_never_happens_limits_the_lookup_to_otlp_timeout() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1")]));
    let uri: Uri = "http://a.example/".parse().unwrap();
    let t = NextTimeout {
        after: ureq::unversioned::transport::time::Duration::NotHappening,
        ..next(secs(5))
    };
    f.cache.resolve(&uri, &Config::default(), t).unwrap();
    assert_eq!(f.script.calls()[0].1, OTLP_TIMEOUT);
}

#[test]
fn resolver_keeps_the_family_the_config_wants() {
    let f = fixture();
    f.script.push(Ok(vec![ip("10.0.0.1"), ip("::1")]));
    let uri: Uri = "http://a.example/".parse().unwrap();
    let cfg = Config::builder()
        .ip_family(ureq::config::IpFamily::Ipv6Only)
        .build();
    let got = f.cache.resolve(&uri, &cfg, next(secs(5))).unwrap();
    assert_eq!(got.len(), 1);
    assert!(got[0].is_ipv6());
}
