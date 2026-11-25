//! Tests of the endpoint and header parsing (design section 4.6).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "a test reports a failure by panicking"
)]

use argus_core::http::endpoint::{Endpoint, EndpointError, Headers, HeadersError, Scheme, Signal};

fn base(s: &str, signal: Signal) -> Endpoint {
    Endpoint::base(s, signal).unwrap()
}

// --- endpoints -------------------------------------------------------------

#[test]
fn base_appends_the_signal_path() {
    for (input, metrics, logs) in [
        (
            "http://h:4318",
            "http://h:4318/v1/metrics",
            "http://h:4318/v1/logs",
        ),
        (
            "http://h:4318/",
            "http://h:4318/v1/metrics",
            "http://h:4318/v1/logs",
        ),
        (
            "https://h/otel",
            "https://h/otel/v1/metrics",
            "https://h/otel/v1/logs",
        ),
        (
            "https://h/otel/",
            "https://h/otel/v1/metrics",
            "https://h/otel/v1/logs",
        ),
        (
            "http://h/a%20b/",
            "http://h/a%20b/v1/metrics",
            "http://h/a%20b/v1/logs",
        ),
        ("http://h//", "http://h/v1/metrics", "http://h/v1/logs"),
    ] {
        assert_eq!(base(input, Signal::Metrics).as_uri().to_string(), metrics);
        assert_eq!(base(input, Signal::Logs).as_uri().to_string(), logs);
    }
}

#[test]
fn full_is_used_as_it_is() {
    let e = Endpoint::full("http://h:4318/custom/path/").unwrap();
    assert_eq!(e.as_uri().to_string(), "http://h:4318/custom/path/");
    let e = Endpoint::full("http://h").unwrap();
    assert_eq!(e.as_uri().to_string(), "http://h/");
    assert_eq!(e.as_uri().path(), "/");
}

#[test]
fn scheme_host_and_port_are_exposed() {
    let e = base("HTTPS://Example.org", Signal::Logs);
    assert_eq!(e.scheme(), Scheme::Https);
    assert_eq!(e.host(), "Example.org");
    assert_eq!(e.port(), 443);
    assert!(!e.is_plaintext());
    let e = base("http://example.org", Signal::Logs);
    assert_eq!((e.scheme(), e.port()), (Scheme::Http, 80));
    assert!(e.is_plaintext());
    assert_eq!(base("http://h:1", Signal::Logs).port(), 1);
    assert_eq!(base("http://h:65535", Signal::Logs).port(), 65535);
    assert_eq!(e.as_uri().scheme_str(), Some("http"));
}

#[test]
fn ip_literals_are_hosts() {
    let e = base("http://[::1]:4318", Signal::Metrics);
    assert_eq!(e.host(), "[::1]");
    assert_eq!(e.port(), 4318);
    assert_eq!(e.as_uri().to_string(), "http://[::1]:4318/v1/metrics");
    assert_eq!(
        base("http://192.0.2.7", Signal::Metrics).host(),
        "192.0.2.7"
    );
    assert_eq!(
        base("https://[2001:db8::1]/x", Signal::Metrics).host(),
        "[2001:db8::1]"
    );
}

#[test]
fn a_bad_endpoint_is_an_error() {
    for bad in [
        "",
        "h",
        "h:4318",
        "http://",
        "http:///x",
        "http://u@h",
        "http://u:p@h",
        "http://:p@h",
        "http://h?x=1",
        "http://h/?",
        "http://h/p?x=1",
        "http://h#f",
        "http://h/p#",
        "ftp://h",
        "grpc://h",
        "https+unix://h",
        "http://h:0",
        "http://h:65536",
        "http://h:",
        "http://h:x",
        "http://h:-1",
        "http://[::1",
        "http://[zz]",
        "http://[::1%25eth0]",
        "http://[::1]x",
        "http://[::1]x:4318",
        "http://[::1]:4318x",
        "http://[::1]:",
        "http://[::1]4318",
        "http://[::1]::4318",
        "http://[::1]:43:18",
        "http://-h",
        "http://h h",
        " http://h",
        "http://h ",
        "http://h/\n",
        "http://h/\r",
        "http://h/\0",
        "http://h/\t",
        "http://h/\u{7f}",
        "http://h/é",
        "http://h\u{e9}",
        "http://h$/",
    ] {
        assert!(Endpoint::base(bad, Signal::Metrics).is_err(), "{bad:?}");
        assert!(Endpoint::full(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn endpoint_errors_name_the_rule_and_not_the_input() {
    let secret = "s3cr3t-token";
    for input in [
        format!("http://user:{secret}@h"),
        format!("http://h/?token={secret}"),
        format!("http://h/#{secret}"),
        format!("ftp://h/{secret}"),
        format!("http://h/{secret} x"),
        format!("http://{secret}!/"),
        format!("http://h:{secret}"),
    ] {
        let e = Endpoint::full(&input).unwrap_err();
        assert!(!format!("{e} {e:?}").contains(secret), "{input}");
        assert!(!e.to_string().is_empty());
    }
    assert_eq!(
        Endpoint::full("http://u@h").unwrap_err(),
        EndpointError::UserInfo
    );
    assert_eq!(
        Endpoint::full("http://h?a").unwrap_err(),
        EndpointError::Query
    );
    assert_eq!(
        Endpoint::full("http://h#a").unwrap_err(),
        EndpointError::Fragment
    );
    assert_eq!(
        Endpoint::full("ftp://h").unwrap_err(),
        EndpointError::UnsupportedScheme
    );
}

#[test]
fn endpoint_debug_hides_the_path() {
    let e = Endpoint::full("http://h:4318/tenant-token-123/v1/logs").unwrap();
    let text = format!("{e:?}");
    assert!(!text.contains("tenant-token-123"), "{text}");
    assert!(text.contains('h'));
}

// --- headers ---------------------------------------------------------------

fn pairs(h: &Headers) -> Vec<(&str, &str)> {
    h.iter().collect()
}

#[test]
fn headers_decode_values() {
    let h = Headers::parse("a=b,c=%20d").unwrap();
    assert_eq!(pairs(&h), [("a", "b"), ("c", " d")]);
    let h = Headers::parse(" Authorization = Bearer%20x%3D%3D , X-K=%C3%A9 ,e=").unwrap();
    assert_eq!(
        pairs(&h),
        [("Authorization", "Bearer x=="), ("X-K", "é"), ("e", "")]
    );
    // A value may hold `=`.
    assert_eq!(pairs(&Headers::parse("a=b=c").unwrap()), [("a", "b=c")]);
}

#[test]
fn an_empty_list_is_allowed() {
    for s in ["", "   "] {
        let h = Headers::parse(s).unwrap();
        assert!(h.is_empty());
        assert_eq!(h.len(), 0);
    }
}

#[test]
fn repeated_keys_are_kept_in_order() {
    let h = Headers::parse("x=1,X=2,x=3").unwrap();
    assert_eq!(pairs(&h), [("x", "1"), ("X", "2"), ("x", "3")]);
    assert_eq!(h.len(), 3);
}

#[test]
fn a_bad_list_is_an_error() {
    for bad in [
        "a",
        "a=1,b",
        "=1",
        " =1",
        "a b=1",
        "a:b=1",
        "a\"=1",
        "é=1",
        "a=%",
        "a=%4",
        "a=%zz",
        "a=%ff",
        "a=%0d",
        "a=%0A",
        "a=%00",
        "a=%7f",
        "a=%09",
        "a=x\ry",
        "a=x\ny",
        "a=x\0y",
        "a=1,",
        ",",
        "a=1,,b=2",
        "a=1, ,b=2",
    ] {
        assert!(Headers::parse(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn the_client_owns_some_headers() {
    for name in [
        "Content-Type",
        "content-encoding",
        "CONTENT-LENGTH",
        "Host",
        "transfer-encoding",
        "Connection",
        "User-Agent",
        "Expect",
        "accept-encoding",
        "TE",
        "Trailer",
        "Upgrade",
        "Keep-Alive",
        "Proxy-Connection",
    ] {
        let e = Headers::parse(&format!("ok=1,{name}=x")).unwrap_err();
        assert_eq!(e, HeadersError::Reserved(2), "{name}");
    }
    // Similar names are fine.
    assert!(Headers::parse("Content-Type-X=1,Hosts=2,Accept=3").is_ok());
}

#[test]
fn header_errors_count_the_element_and_hold_no_value() {
    let secret = "s3cr3t";
    for input in [
        format!("a=1,b=%zz{secret}"),
        format!("a=1,b={secret}\r\nx"),
        format!("a=1,{secret}"),
        format!("a=1,{secret} x={secret}"),
    ] {
        let e = Headers::parse(&input).unwrap_err();
        let text = format!("{e} {e:?}");
        assert!(!text.contains(secret), "{text}");
        assert!(e.to_string().contains('2'), "{e}");
    }
    assert_eq!(
        Headers::parse("a=1,=2").unwrap_err(),
        HeadersError::EmptyKey(2)
    );
    assert_eq!(
        Headers::parse("a=1,b").unwrap_err(),
        HeadersError::NoSeparator(2)
    );
    assert_eq!(Headers::parse("a=1,").unwrap_err(), HeadersError::Empty(2));
    assert_eq!(
        Headers::parse("a=%").unwrap_err(),
        HeadersError::BadEscape(1)
    );
    assert_eq!(
        Headers::parse("a=%ff").unwrap_err(),
        HeadersError::NotUtf8(1)
    );
    assert_eq!(
        Headers::parse("a=%0d").unwrap_err(),
        HeadersError::BadValue(1)
    );
    assert_eq!(
        Headers::parse("a b=1").unwrap_err(),
        HeadersError::BadKey(1)
    );
}

#[test]
fn debug_and_display_hide_the_values() {
    let h = Headers::parse("Authorization=Bearer%20hunter2,X-Id=abc123").unwrap();
    for text in [format!("{h:?}"), format!("{h:#?}"), h.to_string()] {
        assert!(!text.contains("hunter2"), "{text}");
        assert!(!text.contains("abc123"), "{text}");
        assert!(text.contains("Authorization"), "{text}");
        assert!(text.contains("X-Id"), "{text}");
    }
}
