//! The metrics exporter and its wait (design sections 2, 3.1, 3.4 and 9), on a server.
//! Timings that decide a check run three times and print the load average.
#![cfg(feature = "test-hooks")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::string_slice,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::disallowed_types,
    missing_docs,
    reason = "a test reports a failure by panicking"
)]
#![allow(
    unsafe_code,
    reason = "a descriptor without close-on-exec, which std does not make"
)]

mod harness;

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use harness::{Options, Server, State, kill, runs_in, start_worker, wait_log, wait_until};

const EXPORTER: &str = "pg_argus metrics exporter";
const SIGTERM: i32 = 15;
const SIGKILL: i32 = 9;
const EXITED: &str = "background worker \"pg_argus metrics exporter\" (PID";

const FUNCTIONS: &str = "
CREATE FUNCTION fault(text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_fault_wrapper';
CREATE FUNCTION exporter_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_set_wrapper';
CREATE FUNCTION exporter_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_state_wrapper';
";

fn load() -> String {
    fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_owned()
}

fn directory(_name: &str) -> PathBuf {
    harness::new_directory()
}

fn hang_script(dir: &Path) -> PathBuf {
    let path = dir.join("getent");
    fs::write(
        &path,
        format!(
            "#!/bin/sh\necho $$ >> '{}/children'\necho output\nexec /bin/sleep 60\n",
            dir.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn children(dir: &Path) -> Vec<i32> {
    fs::read_to_string(dir.join("children"))
        .unwrap_or_default()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect()
}

/// A zombie has ended.
fn alive(pid: i32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        let state = stat.rsplit(')').next().unwrap_or("").trim_start();
        !state.starts_with('Z') && !state.starts_with('X')
    })
}

fn descriptors(pid: i32) -> Vec<(i32, String)> {
    let mut out: Vec<(i32, String)> = fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .flatten()
        .map(|entry| {
            let fd = entry.file_name().to_str().unwrap().parse().unwrap();
            let target = fs::read_link(entry.path())
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            (fd, target)
        })
        .collect();
    out.sort();
    out
}

fn exporter_conf(dir: &Path, url: &str) -> Vec<String> {
    let getent = hang_script(dir);
    vec![
        "pg_argus.test_exporter = on".to_owned(),
        format!("pg_argus.test_exporter_url = '{url}'"),
        format!("pg_argus.test_exporter_getent = '{}'", getent.display()),
        "pg_argus.test_exporter_timeout = 60000".to_owned(),
    ]
}

struct Bench {
    server: Server,
    dir: PathBuf,
}

impl Bench {
    fn start(name: &str, url: &str, extra: &[&str]) -> Bench {
        let dir = directory(name);
        let mut lines = exporter_conf(&dir, url);
        lines.extend(extra.iter().map(|line| (*line).to_owned()));
        let opts = Options {
            conf: lines,
            ..Options::default()
        };
        Bench::with(Server::start(&opts), dir)
    }

    fn with(server: Server, dir: PathBuf) -> Bench {
        server
            .psql(&format!("{}{FUNCTIONS}", harness::HANDOFF_SQL))
            .expect("create the functions");
        let bench = Bench { server, dir };
        bench.test_launcher();
        bench.exporter();
        bench
    }

    /// Waits until the block names it: the extension's launcher publishes first.
    fn test_launcher(&self) {
        harness::start_test_launcher(
            &self.server,
            "pg_argus test launcher",
            || {
                let state = harness::handoff_state(&self.server)?;
                i32::try_from(state.i("launcher_pid")).map_err(|error| error.to_string())
            },
            || {
                self.sql_true(
                    "SELECT start_handoff('pg_argus_test_launcher_main', 'pg_argus test launcher', 0)",
                );
            },
        );
    }

    fn sql_true(&self, sql: &str) {
        assert_eq!(self.server.psql(sql).as_deref(), Ok("t"), "{sql}");
    }

    fn try_exporter_state(&self) -> Result<harness::State, String> {
        let text = self.server.psql("SELECT exporter_state()")?;
        Ok(harness::State::parse(&text))
    }

    fn handoff(&self) -> State {
        harness::handoff_state(&self.server).unwrap()
    }

    fn state(&self) -> State {
        self.try_exporter_state().unwrap()
    }

    fn wait_handoff(&self, what: &str, condition: impl Fn(&State) -> bool) -> State {
        harness::wait_state(what, || harness::handoff_state(&self.server), condition)
    }

    fn wait_state(&self, what: &str, condition: impl Fn(&State) -> bool) -> State {
        harness::wait_state(what, || self.try_exporter_state(), condition)
    }

    fn exporter(&self) -> i32 {
        let state = self.wait_handoff("the exporter publishes its PID", |s| {
            s.i("exporter_pid") != 0
                && self.server.worker_pid(EXPORTER)
                    == Some(i32::try_from(s.i("exporter_pid")).unwrap())
        });
        i32::try_from(state.i("exporter_pid")).unwrap()
    }

    /// Once it has executed `sleep`, so that its descriptors are final.
    fn lookup_child(&self) -> i32 {
        wait_until("a lookup runs", || !children(&self.dir).is_empty());
        let child = children(&self.dir)[0];
        wait_until("the child runs sleep", || {
            fs::read_to_string(format!("/proc/{child}/comm")).is_ok_and(|c| c.trim() == "sleep")
        });
        child
    }

    fn request(&self, deadline_ms: u64) -> State {
        let before = self.handoff();
        self.sql_true(&format!("SELECT request('', {deadline_ms})"));
        before
    }

    fn outcome(&self, before: &State) -> State {
        let id = before.i("last_id");
        let epoch = before.i("last_epoch");
        self.wait_handoff("the outcome of the request", |s| {
            (s.i("last_id") > id || s.i("last_epoch") > epoch) && s.i("last_outcome") != 0
        })
    }

    fn reload(&self, line: &str) {
        let reloads = self.state().i("reloads");
        harness::append(
            &self.server.data().join("postgresql.conf"),
            &format!("{line}\n"),
        );
        self.server.psql("SELECT pg_reload_conf()").unwrap();
        self.wait_state("the exporter reloads", |s| s.i("reloads") > reloads);
    }

    fn fault(&self, fault: &str, skip: i32) {
        self.sql_true(&format!("SELECT fault('{fault}', {skip})"));
    }

    fn set(&self, name: &str, value: i64) {
        self.sql_true(&format!("SELECT exporter_set('{name}', {value})"));
    }

    fn exits(&self) -> usize {
        self.server
            .log()
            .lines()
            .filter(|line| line.contains(EXITED) && line.ends_with("exited with exit code 1"))
            .count()
    }

    fn restarted(&self, old: i32) -> i32 {
        let start = Instant::now();
        let state = self.wait_handoff("a new exporter", |s| {
            s.i("exporter_pid") != 0
                && s.i("exporter_pid") != i64::from(old)
                && self.server.worker_pid(EXPORTER) == Some(s.pid("exporter_pid"))
        });
        let took = start.elapsed();
        if harness::timing() {
            assert!(took < Duration::from_secs(30), "restart after {took:?}");
        }
        state.pid("exporter_pid")
    }

    fn strays(&self) -> Vec<i32> {
        let data = self.server.data();
        let postmaster = self.server.postmaster();
        harness::processes()
            .filter(|pid| {
                runs_in(*pid, &data)
                    && *pid != postmaster
                    && harness::parent(*pid) != Some(postmaster)
            })
            .collect()
    }
}

impl Drop for Bench {
    fn drop(&mut self) {
        if !thread::panicking() {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

/// Without a shell, so that the time of the start of a shell is not measured.
fn signal(pid: i32, signal: i32) {
    assert!(pid > 1);
    // SAFETY: kill reads no memory; `pid` is a process of the test's server.
    assert_eq!(unsafe { libc::kill(pid, signal) }, 0, "kill {pid}");
}

/// The time from `start` to the end of `pid`; fails once `limit` has passed.
fn ended_within(pid: i32, start: Instant, limit: Duration) -> Duration {
    while alive(pid) {
        assert!(
            start.elapsed() < limit,
            "{pid} still runs {limit:?} after the start, load {}",
            load()
        );
        sleep(Duration::from_millis(1));
    }
    start.elapsed()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Answer(u16),
    ReadAndHang,
    Hold,
    Garbage,
    /// This status once the test opens the endpoint's gate.
    Gated(u16),
    /// 503 with `Retry-After` of this many seconds.
    RetryAfter(u64),
}

struct Endpoint {
    port: u16,
    accepted: Arc<AtomicU64>,
    requests: Arc<AtomicU64>,
    gate: Arc<AtomicBool>,
}

impl Endpoint {
    fn start(mode: Mode) -> Endpoint {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicU64::new(0));
        let requests = Arc::new(AtomicU64::new(0));
        let gate = Arc::new(AtomicBool::new(false));
        let (a, r, g) = (
            Arc::clone(&accepted),
            Arc::clone(&requests),
            Arc::clone(&gate),
        );
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                a.fetch_add(1, Ordering::SeqCst);
                let (r, g) = (Arc::clone(&r), Arc::clone(&g));
                thread::spawn(move || serve(stream, mode, &r, &g));
            }
        });
        Endpoint {
            port,
            accepted,
            requests,
            gate,
        }
    }

    /// A `Gated` endpoint answers from now on.
    fn open(&self) {
        self.gate.store(true, Ordering::SeqCst);
    }

    fn url(&self, host: &str, scheme: &str) -> String {
        format!("{scheme}://{host}:{}/v1/metrics", self.port)
    }
}

fn read_request(stream: &mut TcpStream) -> Option<usize> {
    let mut data = Vec::new();
    let mut buf = [0_u8; 65536];
    loop {
        if let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
            let length: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map_or(0, |v| v.trim().parse().unwrap_or(0));
            let mut have = data.len() - end - 4;
            while have < length {
                match stream.read(&mut buf) {
                    Ok(0) | Err(_) => return None,
                    Ok(n) => have += n,
                }
            }
            return Some(length);
        }
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return None,
            Ok(n) => data.extend_from_slice(&buf[..n]),
        }
    }
}

fn hold(stream: TcpStream) {
    let _keep = stream;
    loop {
        sleep(Duration::from_secs(3600));
    }
}

fn answer(
    stream: &mut TcpStream,
    requests: &AtomicU64,
    before: impl Fn(),
    status: impl Fn(usize, u64) -> u16,
    headers: &str,
) {
    while let Some(length) = read_request(stream) {
        let number = requests.fetch_add(1, Ordering::SeqCst) + 1;
        before();
        let code = status(length, number);
        let reply = format!("HTTP/1.1 {code} X\r\n{headers}Content-Length: 0\r\n\r\n");
        if stream.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

fn serve(mut stream: TcpStream, mode: Mode, requests: &AtomicU64, gate: &AtomicBool) {
    match mode {
        Mode::Answer(status) => answer(&mut stream, requests, || (), |_, _| status, ""),
        Mode::Gated(status) => {
            let wait = || {
                while !gate.load(Ordering::SeqCst) {
                    sleep(Duration::from_millis(5));
                }
            };
            answer(&mut stream, requests, wait, |_, _| status, "");
        }
        Mode::RetryAfter(seconds) => {
            let header = format!("Retry-After: {seconds}\r\n");
            answer(&mut stream, requests, || (), |_, _| 503, &header);
        }
        Mode::ReadAndHang => {
            if read_request(&mut stream).is_some() {
                requests.fetch_add(1, Ordering::SeqCst);
            }
            hold(stream);
        }
        Mode::Hold => hold(stream),
        Mode::Garbage => {
            let mut buf = [0_u8; 1024];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 400 not TLS\r\n\r\n");
            hold(stream);
        }
    }
}

/// The accept queue is full, so that a connect stays in SYN-SENT.
fn full_backlog() -> (TcpListener, Vec<TcpStream>, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut streams = Vec::new();
    for _ in 0..10_000 {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => streams.push(stream),
            Err(_) => return (listener, streams, addr.port()),
        }
    }
    panic!("the accept queue does not fill");
}

fn sockets_to(pid: i32, port: u16) -> Vec<(u8, u64)> {
    let inodes: Vec<String> = fs::read_dir(format!("/proc/{pid}/fd"))
        .map(|dir| {
            dir.flatten()
                .filter_map(|e| {
                    let link = fs::read_link(e.path()).ok()?.display().to_string();
                    Some(link.strip_prefix("socket:[")?.strip_suffix(']')?.to_owned())
                })
                .collect()
        })
        .unwrap_or_default();
    let text = fs::read_to_string("/proc/net/tcp").unwrap();
    text.lines()
        .skip(1)
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let remote = u16::from_str_radix(f.get(2)?.split(':').nth(1)?, 16).ok()?;
            let state = u8::from_str_radix(f.get(3)?, 16).ok()?;
            let tx = u64::from_str_radix(f.get(4)?.split(':').next()?, 16).ok()?;
            let inode = f.get(9)?;
            (remote == port && inodes.iter().any(|i| i == inode)).then_some((state, tx))
        })
        .collect()
}

const SYN_SENT: u8 = 2;

#[test]
fn the_wait_keeps_its_contract() {
    let server = Server::start(&Options::default());
    start_worker(&server, "pg_argus_test_wait_main");
    wait_log(&server, "pg_argus test wait: done");
    let log = server.log();
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("pg_argus test wait: "))
        .collect();
    eprintln!("load {}\n{}", load(), lines.join("\n"));
    let failed: Vec<&&str> = lines.iter().filter(|l| l.contains("FAILED")).collect();
    assert!(failed.is_empty(), "{failed:#?}");
    let passed = lines.iter().filter(|l| l.ends_with(": ok")).count();
    assert_eq!(passed, 21, "{lines:#?}");
    assert!(log.contains("done, 21 passed, 0 failed"), "{lines:#?}");
}

#[test]
fn fifty_requests_go_through_getent_and_the_client() {
    let endpoint = Endpoint::start(Mode::Answer(200));
    // A host name: the first request looks it up with the real getent.
    let bench = Bench::start(
        "fifty",
        &endpoint.url("localhost", "http"),
        &["pg_argus.test_exporter_getent = ''"],
    );
    let start = Instant::now();
    for _ in 0..50 {
        let before = bench.request(30_000);
        let after = bench.outcome(&before);
        assert_eq!(after.i("last_outcome"), 1, "accepted: {after:?}");
    }
    let took = start.elapsed();
    let state = bench.state();
    eprintln!("50 requests in {took:?}, load {}: {state:?}", load());
    assert_eq!(state.i("accepted"), 50, "{state:?}");
    assert_eq!(endpoint.requests.load(Ordering::SeqCst), 50);
    assert_eq!(state.i("spawns"), 1, "{state:?}");
    assert!(children(&bench.dir).is_empty());
    // Design 9.1: before each spawn, and only then.
    assert_eq!(state.i("by_close_range"), 1, "{state:?}");
    assert_eq!(state.i("cloexec_failed"), 0);
}

const FAILED: &str = "pg_argus: metric export failed: ";

/// A bug fixed in 7529be5: a reload is looked at during a send, not at the deadline.
#[test]
fn a_reload_during_a_send_moves_the_request_to_the_new_endpoint() {
    let hold = Endpoint::start(Mode::Hold);
    let ok = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start(
        "reload-send",
        &hold.url("127.0.0.1", "http"),
        &["pg_argus.test_exporter_timeout = 1000"],
    );
    let before = bench.request(60_000);
    wait_until("the held endpoint has the request", || {
        hold.accepted.load(Ordering::SeqCst) > 0
    });
    let start = Instant::now();
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        ok.url("127.0.0.1", "http")
    ));
    let after = bench.outcome(&before);
    let took = start.elapsed();
    assert_eq!(after.i("last_outcome"), 1, "accepted: {after:?}");
    assert_eq!(ok.requests.load(Ordering::SeqCst), 1);
    // One attempt of 1 s and a backoff of at most 1 s, far from the 60 s deadline.
    if harness::timing() {
        assert!(took < Duration::from_secs(20), "{took:?}");
    }
}

/// A bug fixed in 7529be5: an outage is logged when it starts (design 10.2).
#[test]
fn an_outage_is_logged_while_the_request_runs() {
    let hold = Endpoint::start(Mode::Hold);
    let bench = Bench::start(
        "outage",
        &hold.url("127.0.0.1", "http"),
        &["pg_argus.test_exporter_timeout = 1000"],
    );
    let before = bench.request(0);
    let text = format!("{FAILED}request timed out");
    wait_until(&text, || bench.server.log().contains(&text));
    let now = bench.handoff();
    assert_eq!(now.i("last_id"), before.i("last_id") + 1, "{now:?}");
    assert_eq!(now.i("last_outcome"), 0, "the request still runs: {now:?}");
    assert_eq!(bench.server.log().matches(FAILED).count(), 1);
}

/// A deadline that only a hang reaches.
fn far_deadline() -> u64 {
    u64::try_from(harness::LIMIT.as_millis()).unwrap()
}

/// A reload while the exporter waits for the answer of `gated`, which has its
/// request: `line`, if any, is written, the SIGHUP sent, and the endpoint answers
/// only once the exporter has woken with the reload pending. Returns once the
/// exporter has applied it.
fn reload_during_the_post(bench: &Bench, gated: &Endpoint, line: Option<&str>) {
    wait_until("the endpoint has the request", || {
        gated.requests.load(Ordering::SeqCst) > 0
    });
    let before = bench.state();
    if let Some(line) = line {
        harness::append(
            &bench.server.data().join("postgresql.conf"),
            &format!("{line}\n"),
        );
    }
    bench.server.psql("SELECT pg_reload_conf()").unwrap();
    bench.wait_state("the reload reaches the wait of the post", |s| {
        s.i("reload_wakes") > before.i("reload_wakes")
    });
    gated.open();
    bench.wait_state("the exporter reloads", |s| {
        s.i("reloads") > before.i("reloads")
    });
}

/// A bug fixed in 6e40e02: a reload taken during the last post applies when that post
/// ends the request, whatever the answer.
fn reload_during_the_last_post(status: u16) {
    let old = Endpoint::start(Mode::Gated(status));
    let new = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start(
        &format!("last-post-{status}"),
        &old.url("127.0.0.1", "http"),
        &[],
    );
    let before = bench.request(far_deadline());
    let url = new.url("127.0.0.1", "http");
    reload_during_the_post(
        &bench,
        &old,
        Some(&format!("pg_argus.test_exporter_url = '{url}'")),
    );
    let after = bench.outcome(&before);
    let expected = if status == 200 { 1 } else { 3 };
    assert_eq!(after.i("last_outcome"), expected, "{after:?}");
    assert_eq!(old.requests.load(Ordering::SeqCst), 1);
    let before = bench.request(30_000);
    assert_eq!(bench.outcome(&before).i("last_outcome"), 1);
    assert_eq!(new.requests.load(Ordering::SeqCst), 1, "the new endpoint");
    assert_eq!(old.requests.load(Ordering::SeqCst), 1, "not the old one");
}

#[test]
fn a_reload_during_a_last_post_that_is_accepted_is_applied() {
    reload_during_the_last_post(200);
}

#[test]
fn a_reload_during_a_last_post_that_is_dropped_is_applied() {
    reload_during_the_last_post(404);
}

/// Design 9.3: a point refused alone is kept while a reload is pending, also one that
/// changes no setting.
#[test]
fn a_point_refused_alone_is_kept_when_a_reload_is_pending() {
    let refusing = Endpoint::start(Mode::Gated(413));
    let bench = Bench::start("kept", &refusing.url("127.0.0.1", "http"), &[]);
    bench.set("points", 1);
    let before = bench.request(far_deadline());
    reload_during_the_post(&bench, &refusing, None);
    let after = bench.outcome(&before);
    assert_eq!(after.i("last_outcome"), 3, "{after:?}");
    assert_eq!(
        refusing.requests.load(Ordering::SeqCst),
        2,
        "sent again after the reload"
    );
    assert_eq!(bench.state().i("undelivered"), 1);
    // One warning: for the drop, none for the kept first refusal.
    let log = bench.server.log();
    let text = format!("{FAILED}the endpoint answered with status 413");
    assert_eq!(log.matches(&text).count(), 1, "{log}");
}

fn sigterm_during(phase: &str) {
    let backlog;
    let (url, endpoint): (String, Option<Endpoint>) = match phase {
        "lookup" => ("http://collector.test:4318/v1/metrics".to_owned(), None),
        "connect" => {
            backlog = full_backlog();
            (format!("http://127.0.0.1:{}/v1/metrics", backlog.2), None)
        }
        "tls" => {
            let e = Endpoint::start(Mode::Hold);
            (e.url("127.0.0.1", "https"), Some(e))
        }
        "send" => {
            let e = Endpoint::start(Mode::Hold);
            (e.url("127.0.0.1", "http"), Some(e))
        }
        "receive" => {
            let e = Endpoint::start(Mode::ReadAndHang);
            (e.url("127.0.0.1", "http"), Some(e))
        }
        // The wait between two attempts, held long by `Retry-After` so that the
        // signal lands in it whenever the test sends it.
        "backoff" => {
            let e = Endpoint::start(Mode::RetryAfter(3_600));
            (e.url("127.0.0.1", "http"), Some(e))
        }
        _ => unreachable!(),
    };
    let port: u16 = url
        .rsplit(':')
        .next()
        .unwrap()
        .split('/')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let bench = Bench::start(&format!("sigterm-{phase}"), &url, &[]);
    if phase == "send" {
        bench.set("body_bytes", 12_000_000);
    }
    let mut pid = bench.exporter();
    let mut times = Vec::new();
    for run in 0..3 {
        let exits = bench.exits();
        let before = bench.request(0);
        let in_phase = || match phase {
            "lookup" => children(&bench.dir).len() > run,
            "connect" => {
                sockets_to(pid, port)
                    .iter()
                    .filter(|s| s.0 == SYN_SENT)
                    .count()
                    > 0
            }
            "tls" | "send" => {
                endpoint.as_ref().unwrap().accepted.load(Ordering::SeqCst) > run as u64
                    && (phase == "tls" || sockets_to(pid, port).iter().any(|s| s.1 > 0))
            }
            "receive" => endpoint.as_ref().unwrap().requests.load(Ordering::SeqCst) > run as u64,
            // The backoff starts after the failed attempt is logged: a log write can wait for
            // the disk, which no SIGTERM shortens (3.1), and is not the wait measured here.
            "backoff" => {
                endpoint.as_ref().unwrap().requests.load(Ordering::SeqCst) > run as u64
                    && bench.server.log().matches(FAILED).count() > run
            }
            _ => unreachable!(),
        };
        let offered = Instant::now();
        wait_until(&format!("the exporter is in {phase}"), in_phase);
        let reached = offered.elapsed();
        let posts = || endpoint.as_ref().map(|e| e.requests.load(Ordering::SeqCst));
        let at_phase = posts();
        sleep(Duration::from_millis(50));
        let start = Instant::now();
        let at_signal = posts();
        signal(pid, SIGTERM);
        let took = ended_within(pid, start, harness::bound(Duration::from_millis(500)));
        let load = load();
        times.push(format!(
            "{} ms, phase reached {} ms after the offer (load {load})",
            took.as_millis(),
            reached.as_millis()
        ));
        if harness::timing() {
            assert!(
                took < Duration::from_millis(500),
                "{phase}: {took:?}, load {load}"
            );
        }
        if phase == "backoff" {
            // No attempt was made between the phase and the signal: it landed
            // in the backoff.
            assert_eq!(at_signal, at_phase, "{phase}: a new attempt");
        }
        wait_until("the exit is logged", || bench.exits() == exits + 1);
        let after = bench.outcome(&before);
        assert_eq!(after.i("last_outcome"), 2, "{phase}: {after:?}");
        // Points left by a shutdown are sent again at the next start; they are not
        // undelivered (design 9.3, 10.1).
        assert_eq!(bench.state().i("undelivered"), 0, "{phase}");
        if phase == "lookup" {
            let child = children(&bench.dir)[run];
            assert!(!alive(child), "the lookup child {child} is left");
        }
        assert!(bench.strays().is_empty(), "{:?}", bench.strays());
        if run < 2 {
            pid = bench.restarted(pid);
        }
    }
    eprintln!("SIGTERM during {phase}: {}", times.join(", "));
    bench.server.assert_no_crash_restart();
}

#[test]
fn sigterm_during_a_lookup_ends_the_exporter_and_its_child() {
    sigterm_during("lookup");
}

#[test]
fn sigterm_during_a_connect_ends_the_exporter() {
    sigterm_during("connect");
}

#[test]
fn sigterm_during_the_tls_handshake_ends_the_exporter() {
    sigterm_during("tls");
}

#[test]
fn sigterm_during_a_send_ends_the_exporter() {
    sigterm_during("send");
}

#[test]
fn sigterm_while_waiting_for_the_answer_ends_the_exporter() {
    sigterm_during("receive");
}

#[test]
fn sigterm_during_the_backoff_ends_the_exporter() {
    sigterm_during("backoff");
}

fn postmaster_killed(lookup: bool) {
    let mut times = Vec::new();
    for _ in 0..3 {
        let endpoint = Endpoint::start(Mode::Hold);
        let url = if lookup {
            "http://collector.test:4318/v1/metrics".to_owned()
        } else {
            endpoint.url("127.0.0.1", "http")
        };
        let mut bench = Bench::start("postmaster", &url, &[]);
        let pid = bench.exporter();
        bench.request(0);
        if lookup {
            wait_until("a lookup runs", || !children(&bench.dir).is_empty());
        } else {
            wait_until("a request is out", || {
                endpoint.accepted.load(Ordering::SeqCst) > 0
            });
        }
        let child = children(&bench.dir).first().copied();
        let start = Instant::now();
        bench.server.kill_postmaster(SIGKILL);
        let limit = harness::bound(Duration::from_secs(1));
        let worker = ended_within(pid, start, limit);
        let child_took = child.map(|c| ended_within(c, start, limit));
        let load = load();
        times.push(format!(
            "exporter {} ms, child {:?} (load {load})",
            worker.as_millis(),
            child_took
        ));
        if harness::timing() {
            assert!(worker < Duration::from_secs(1), "{worker:?}, load {load}");
            if let Some(took) = child_took {
                assert!(took < Duration::from_secs(1), "child {took:?}, load {load}");
            }
        }
    }
    eprintln!("postmaster killed, lookup {lookup}: {}", times.join("; "));
}

#[test]
fn a_killed_postmaster_ends_the_exporter_during_a_lookup() {
    postmaster_killed(true);
}

#[test]
fn a_killed_postmaster_ends_the_exporter_during_a_request() {
    postmaster_killed(false);
}

/// The two ways a process ends, FATAL and an ERROR (a panic); a failed allocation
/// ends by FATAL too (`load.rs`).
#[test]
fn an_error_in_a_wait_ends_the_exporter() {
    let hold = Endpoint::start(Mode::Hold);
    let bench = Bench::start("errors", &hold.url("127.0.0.1", "http"), &[]);
    let mut pid = bench.exporter();
    let cases = [
        (
            false,
            "fatal",
            "FATAL:  pg_argus test exporter: FATAL as asked",
        ),
        (false, "panic", "pg_argus test exporter: panic as asked"),
        (
            true,
            "fatal",
            "FATAL:  pg_argus test exporter: FATAL as asked",
        ),
    ];
    for (index, (lookup, kind, text)) in cases.into_iter().enumerate() {
        if index > 0 {
            pid = bench.restarted(pid);
        }
        if lookup {
            // The URL with a host name makes each request look it up.
            bench.reload("pg_argus.test_exporter_url = 'http://collector.test:4318/v1/metrics'");
        }
        let exits = bench.exits();
        let lines = bench.server.log().matches(text).count();
        let children_before = children(&bench.dir).len();
        // The first wait with a descriptor of a request; of a lookup the second, after the
        // child has recorded its PID and written its line.
        bench.fault(&format!("wait:{kind}"), i32::from(lookup));
        let before = bench.request(0);
        let after = bench.outcome(&before);
        let case = format!("{kind}, lookup {lookup}: {after:?}");
        assert_eq!(after.i("last_outcome"), 2, "{case}");
        assert_eq!(after.i("last_failed_by_launcher"), 2, "{case}");
        wait_until(&format!("the exit of {case}"), || {
            bench.exits() == exits + 1
        });
        assert!(!alive(pid), "{case}");
        assert!(
            bench.server.log().matches(text).count() > lines,
            "{case}: no \"{text}\""
        );
        if lookup {
            let new = children(&bench.dir);
            assert_eq!(new.len(), children_before + 1, "{case}: a lookup ran");
            assert!(!alive(*new.last().unwrap()), "{case}: the child is left");
        }
        assert!(bench.strays().is_empty(), "{case}: {:?}", bench.strays());
    }
    bench.server.assert_no_crash_restart();
}

/// Design 3.4 with the real exporter: SIGTERM, FATAL and an ERROR (a panic) at the
/// stages of a request.
#[test]
fn an_exporter_that_dies_with_a_request_loses_that_request_only() {
    let endpoint = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start("deaths", &endpoint.url("127.0.0.1", "http"), &[]);
    let mut pid = bench.exporter();
    let deliver = |bench: &Bench| {
        let before = bench.request(0);
        let after = bench.outcome(&before);
        assert_eq!(after.i("last_outcome"), 1, "accepted: {after:?}");
    };
    deliver(&bench);
    let cases = [
        ("sigterm", 0, "take"),
        ("sigterm", 1, "attach"),
        ("sigterm", 2, "send"),
        ("fatal", 1, "attach"),
        ("panic", 1, "attach"),
    ];
    for (kind, index, stage) in cases {
        let exits = bench.exits();
        let before_handoff = bench.handoff();
        bench.fault(&format!("{stage}:pause"), 0);
        let before = bench.request(0);
        bench.wait_state("the exporter pauses", |s| {
            s.i("paused_at") == index as i64 + 1
        });
        // The request's own segment: another can come and stay, for the statistics.
        let segment = PathBuf::from(format!(
            "/dev/shm/PostgreSQL.{}",
            bench.handoff().i("last_handle")
        ));
        assert!(segment.exists(), "{kind} at {stage}");
        // The next exporter waits at its start until the outcome is read: only the
        // launcher can fail the request then.
        bench.set("hold_start", 1);
        if kind == "sigterm" {
            kill(pid, SIGTERM);
        } else {
            bench.fault(&format!("{stage}:{kind}"), 0);
            bench.set("resume", 1);
        }
        let after = bench.outcome(&before);
        check_death(&before_handoff, &after, kind, stage);
        bench.set("hold_start", 0);
        wait_until("the exit is logged", || bench.exits() == exits + 1);
        wait_until("the segment is gone", || !segment.exists());
        pid = bench.restarted(pid);
        assert_eq!(
            bench.handoff().i("failed_by_new_exporter"),
            before_handoff.i("failed_by_new_exporter"),
            "a free slot is left alone: {kind} after {stage}"
        );
        deliver(&bench);
    }
    bench.server.assert_no_crash_restart();
}

fn check_death(before: &State, after: &State, kind: &str, stage: &str) {
    let case = format!("{kind} after {stage}: {after:?}");
    assert_eq!(after.i("last_outcome"), 2, "failed, {case}");
    assert_eq!(
        after.i("last_failed_by_launcher"),
        2,
        "by the launcher, {case}"
    );
    assert_eq!(after.i("last_alive"), 0, "no exporter PID, {case}");
    assert_eq!(
        after.i("failed_by_launcher"),
        before.i("failed_by_launcher") + 1,
        "{case}"
    );
    assert_eq!(
        after.i("failed_by_new_exporter"),
        before.i("failed_by_new_exporter"),
        "{case}"
    );
}

struct StrayRun {
    bench: Bench,
    target: String,
    exporter: Vec<(i32, String)>,
    child: Vec<(i32, String)>,
}

fn stray_bench(name: &str, extra: &[&str]) -> StrayRun {
    let dir = directory(name);
    stray_bench_in(dir, extra, None)
}

/// With `gate`, the server starts only once that file exists.
fn stray_bench_in(dir: PathBuf, extra: &[&str], gate: Option<PathBuf>) -> StrayRun {
    let file = dir.join("stray.txt");
    let mut lines = exporter_conf(&dir, "http://collector.test:4318/v1/metrics");
    lines.extend(extra.iter().map(|l| (*l).to_owned()));
    let opts = Options {
        conf: lines,
        stray: Some(file.clone()),
        start_gate: gate,
        ..Options::default()
    };
    let bench = Bench::with(Server::start(&opts), dir);
    let pid = bench.exporter();
    bench.request(0);
    let child = bench.lookup_child();
    let target = file.display().to_string();
    let exporter = descriptors(pid);
    let of_child = descriptors(child);
    StrayRun {
        bench,
        target,
        exporter,
        child: of_child,
    }
}

/// The standard three, and nothing else that the exporter holds: `getent` may have a
/// descriptor of its own open, such as an NSS module it is loading.
fn only_standard(of_child: &[(i32, String)], exporter: &[(i32, String)]) {
    let fds: Vec<i32> = of_child.iter().take(3).map(|(fd, _)| *fd).collect();
    assert_eq!(fds, [0, 1, 2], "{of_child:?}");
    let shared: Vec<_> = of_child
        .iter()
        .filter(|(fd, t)| *fd > 2 && exporter.iter().any(|(_, e)| e == t))
        .collect();
    assert!(shared.is_empty(), "inherited {shared:?} of {exporter:?}");
    assert_eq!(of_child[0].1, "/dev/null");
    assert!(of_child[1].1.starts_with("pipe:"), "{of_child:?}");
    assert_eq!(of_child[2].1, "/dev/null");
}

#[test]
fn a_stray_descriptor_of_the_starter_reaches_no_child() {
    let StrayRun {
        bench,
        target,
        exporter,
        child,
    } = stray_bench("stray", &[]);
    // The exporter inherited it: the descriptor reached the process.
    assert!(
        exporter.iter().any(|(n, t)| *n > 2 && *t == target),
        "{exporter:?}"
    );
    only_standard(&child, &exporter);
    let state = bench.state();
    assert!(state.i("by_close_range") >= 1, "{state:?}");
    bench.server.assert_no_crash_restart();
}

#[test]
fn control_without_close_on_exec_the_child_gets_the_stray_descriptor() {
    let StrayRun { target, child, .. } =
        stray_bench("control", &["pg_argus.test_exporter_skip_cloexec = on"]);
    assert!(
        child.iter().any(|(n, t)| *n > 2 && *t == target),
        "{child:?}"
    );
}

/// A server started while a stray test starts its own does not inherit its file.
#[test]
fn a_server_started_beside_a_stray_test_inherits_nothing() {
    let dir = directory("beside");
    let (file, gate) = (dir.join("stray.txt"), dir.join("gate"));
    let stray = {
        let gate = gate.clone();
        thread::spawn(move || stray_bench_in(dir, &[], Some(gate)))
    };
    // The file exists once the stray server's supervisor runs, and that server's start
    // waits for the gate: the whole start of this server is inside it.
    wait_until("the stray supervisor runs", || file.exists());
    let server = Server::start(&Options::default());
    let fds = descriptors(server.postmaster());
    fs::write(&gate, "").unwrap();
    let run = stray.join().unwrap();
    assert!(
        run.exporter.iter().any(|(_, t)| *t == run.target),
        "the control: {:?}",
        run.exporter
    );
    // The postmaster's own descriptors above 2 are pipes, sockets and anonymous inodes.
    assert!(
        !fds.iter().any(|(n, t)| *n > 2 && t.starts_with('/')),
        "{fds:?}"
    );
}

#[test]
fn a_descriptor_opened_later_reaches_no_child() {
    for control in [false, true] {
        let extra: &[&str] = if control {
            &["pg_argus.test_exporter_skip_cloexec = on"]
        } else {
            &[]
        };
        let bench = Bench::start("later", "http://collector.test:4318/v1/metrics", extra);
        let pid = bench.exporter();
        bench.fault("wake:open_stray", 0);
        let state = bench.wait_state("the exporter opens a descriptor", |s| s.i("stray_fd") > 2);
        let fd = i32::try_from(state.i("stray_fd")).unwrap();
        assert!(
            descriptors(pid)
                .iter()
                .any(|(n, t)| *n == fd && t == "/dev/null")
        );
        bench.request(0);
        let child = bench.lookup_child();
        let of_child = descriptors(child);
        if control {
            assert!(
                of_child.iter().any(|(n, _)| *n == fd),
                "control: {of_child:?}"
            );
        } else {
            only_standard(&of_child, &descriptors(bench.exporter()));
        }
    }
}

#[test]
fn the_listing_sets_the_flag_when_close_range_fails() {
    let bench = Bench::start("listing", "http://collector.test:4318/v1/metrics", &[]);
    bench.exporter();
    bench.fault("wake:open_stray", 0);
    bench.wait_state("the exporter opens a descriptor", |s| s.i("stray_fd") > 2);
    bench.fault("cloexec:enosys", 0);
    bench.request(0);
    let child = bench.lookup_child();
    only_standard(&descriptors(child), &descriptors(bench.exporter()));
    let state = bench.state();
    assert_eq!(state.i("by_listing"), 1, "{state:?}");
    assert_eq!(state.i("cloexec_failed"), 0, "{state:?}");
}

#[test]
fn no_lookup_starts_when_the_descriptors_cannot_be_prepared() {
    let bench = Bench::start("broken", "http://collector.test:4318/v1/metrics", &[]);
    bench.exporter();
    bench.fault("cloexec:broken", 0);
    let before = bench.request(5_000);
    let after = bench.outcome(&before);
    assert_eq!(after.i("last_outcome"), 2, "{after:?}");
    let state = bench.state();
    assert!(state.i("cloexec_failed") >= 1, "{state:?}");
    assert_eq!(state.i("spawns"), 1, "one start was tried: {state:?}");
    assert!(children(&bench.dir).is_empty(), "no child started");
    wait_log(
        &bench.server,
        "could not set close-on-exec on the file descriptors",
    );
    wait_log(
        &bench.server,
        "pg_argus: metric export failed: host name lookup failed",
    );
    // Logged when the failure starts, not at every attempt (design 10.2).
    let before = bench.request(2_000);
    bench.outcome(&before);
    assert_eq!(
        bench
            .server
            .log()
            .matches("pg_argus: metric export failed")
            .count(),
        1
    );
}

#[test]
fn the_exporter_keeps_the_default_signal_actions_it_needs() {
    let bench = Bench::start("signals", "http://127.0.0.1:1/v1/metrics", &[]);
    let pid = bench.exporter();
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let mask = |name: &str| {
        u64::from_str_radix(
            status
                .lines()
                .find_map(|l| l.strip_prefix(name))
                .unwrap()
                .trim(),
            16,
        )
        .unwrap()
    };
    let bit = |signal: u32| 1_u64 << (signal - 1);
    // SIGCHLD (17) neither ignored nor caught: the default action.
    assert_eq!(mask("SigIgn:") & bit(17), 0, "{status}");
    assert_eq!(mask("SigCgt:") & bit(17), 0, "{status}");
    // SIGTERM and SIGHUP caught, not blocked.
    assert_ne!(mask("SigCgt:") & bit(15), 0, "{status}");
    assert_ne!(mask("SigCgt:") & bit(1), 0, "{status}");
    assert_eq!(mask("SigBlk:") & (bit(15) | bit(1)), 0, "{status}");
    let reloads = bench.state().i("reloads");
    kill(pid, 1);
    bench.wait_state("the exporter reloads", |s| s.i("reloads") > reloads);
    assert!(alive(pid));
    assert_eq!(
        fs::read_dir(format!("/proc/{pid}/task")).unwrap().count(),
        1
    );
}

fn clones(text: &str) -> Vec<(i32, String)> {
    text.lines()
        .filter(|line| line.contains("clone(") || line.contains("clone3("))
        .filter_map(|line| {
            let (pid, rest) = line.split_once(' ')?;
            Some((pid.trim().parse().ok()?, rest.to_owned()))
        })
        .collect()
}

fn logged_pid(log: &str, text: &str) -> Option<i32> {
    let line = log.lines().find(|line| line.contains(text))?;
    let start = line.find('[')? + 1;
    let end = start + line[start..].find(']')?;
    line[start..end].parse().ok()
}

/// Design 13.2, S2. The positive control: the wait worker starts one thread, and it
/// is found.
#[test]
fn no_process_of_the_server_starts_a_thread() {
    let garbage = Endpoint::start(Mode::Garbage);
    let hold = Endpoint::start(Mode::Hold);
    let ok = Endpoint::start(Mode::Answer(200));
    let mut bench = Bench::start(
        "strace",
        &garbage.url("127.0.0.1", "https"),
        &["pg_argus.test_exporter_timeout = 500"],
    );
    bench.server.stop("fast");
    let base = bench.server.data().parent().unwrap().to_owned();
    let trace = bench.dir.join("strace.out");
    let log = fs::OpenOptions::new()
        .append(true)
        .open(base.join("log"))
        .unwrap();
    let mut strace = std::process::Command::new("strace")
        .args(["-f", "-qq", "-e", "trace=clone,clone3", "-o"])
        .arg(&trace)
        .arg(bench.server.bin().join("postgres"))
        .arg("-D")
        .arg(bench.server.data())
        .env("LC_ALL", "C")
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .expect("strace");
    wait_until("the traced server accepts connections", || {
        bench.server.psql("SELECT 1").is_ok()
    });
    bench.test_launcher();
    bench.wait_handoff("the exporter publishes its PID", |s| {
        s.i("exporter_pid") != 0 && s.i("launcher_pid") != 0
    });
    let exporter = i32::try_from(bench.handoff().i("exporter_pid")).unwrap();
    // The first attempt logs the failure; the deadline leaves it room under strace.
    let before = bench.request(30_000);
    let after = bench.outcome(&before);
    assert_eq!(after.i("last_outcome"), 2, "{after:?}");
    wait_log(&bench.server, "TLS failure");
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        hold.url("127.0.0.1", "http")
    ));
    let before = bench.request(1_500);
    assert_eq!(bench.outcome(&before).i("last_outcome"), 2);
    bench.reload("pg_argus.test_exporter_getent = ''");
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        ok.url("localhost", "http")
    ));
    let before = bench.request(30_000);
    assert_eq!(bench.outcome(&before).i("last_outcome"), 1);
    harness::start_worker(&bench.server, "pg_argus_test_wait_main");
    wait_log(&bench.server, "pg_argus test wait: done");
    let waiter = logged_pid(&bench.server.log(), "pg_argus test wait: done").unwrap();
    bench.server.stop("fast");
    strace.wait().unwrap();
    let text = fs::read_to_string(&trace).unwrap();
    let all = clones(&text);
    let threads: Vec<&(i32, String)> = all
        .iter()
        .filter(|(_, c)| c.contains("CLONE_THREAD"))
        .collect();
    eprintln!(
        "{} clone calls, {} with CLONE_THREAD",
        all.len(),
        threads.len()
    );
    assert!(
        !threads.is_empty(),
        "the control thread is not seen:\n{text}"
    );
    assert!(
        threads.iter().all(|(pid, _)| *pid == waiter),
        "{threads:#?}"
    );
    let of_exporter: Vec<&(i32, String)> = all.iter().filter(|(pid, _)| *pid == exporter).collect();
    assert!(
        of_exporter.iter().any(|(_, c)| c.contains("CLONE_VFORK")),
        "the lookup of the exporter is seen: {of_exporter:#?}"
    );
    bench.server.assert_no_crash_restart();
}

/// Design 9.1: with `io_method = io_uring` every process holds ring descriptors.
#[test]
#[ignore = "needs PG_ARGUS_IO_URING=1 and a server built with liburing"]
fn with_io_uring_the_child_gets_only_its_own_descriptors() {
    assert_eq!(
        std::env::var("PG_ARGUS_IO_URING").as_deref(),
        Ok("1"),
        "set PG_ARGUS_IO_URING=1 for a server built with liburing"
    );
    let StrayRun {
        bench,
        exporter,
        child,
        ..
    } = stray_bench("uring", &["io_method = io_uring"]);
    assert_eq!(
        bench.server.psql("SHOW io_method").as_deref(),
        Ok("io_uring")
    );
    // The exporter has the rings: the control that they exist.
    assert!(
        exporter.iter().any(|(_, t)| t.contains("io_uring")),
        "{exporter:?}"
    );
    only_standard(&child, &exporter);
    bench.server.assert_no_crash_restart();
}

fn core_files(dir: &Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

/// Design 9.1: the child's core limit is 0. Needs `kernel.core_pattern` to be a file
/// in `PG_ARGUS_CORE_DIR`, which only root sets (CI does), and `ulimit -c unlimited`.
#[test]
#[ignore = "needs PG_ARGUS_CORE_DIR, written by a plain-file kernel.core_pattern"]
fn an_immediate_stop_during_a_lookup_writes_no_core_file() {
    let cores = PathBuf::from(std::env::var("PG_ARGUS_CORE_DIR").expect("PG_ARGUS_CORE_DIR"));
    let pattern = fs::read_to_string("/proc/sys/kernel/core_pattern").unwrap();
    assert!(
        pattern.starts_with(cores.to_str().unwrap()),
        "core_pattern is {pattern}"
    );
    let limits = fs::read_to_string("/proc/self/limits").unwrap();
    let soft = |text: &str| {
        text.lines()
            .find(|l| l.starts_with("Max core file size"))
            .and_then(|l| l.split_whitespace().nth(4))
            .unwrap()
            .to_owned()
    };
    assert_eq!(soft(&limits), "unlimited", "run with ulimit -c unlimited");
    // Control: a process with the limit of the tests leaves a core file.
    let mut control = std::process::Command::new("/bin/sleep")
        .arg("60")
        .spawn()
        .unwrap();
    let control_pid = i32::try_from(control.id()).unwrap();
    kill(control_pid, 3);
    control.wait().unwrap();
    wait_until("the core file of the control", || {
        core_files(&cores)
            .iter()
            .any(|f| f.ends_with(&format!(".{control_pid}")))
    });
    let mut bench = Bench::start("cores", "http://collector.test:4318/v1/metrics", &[]);
    bench.request(0);
    let child = bench.lookup_child();
    let child_limits = fs::read_to_string(format!("/proc/{child}/limits")).unwrap();
    assert_eq!(soft(&child_limits), "0", "{child_limits}");
    bench.server.stop("immediate");
    let start = Instant::now();
    let took = ended_within(child, start, harness::bound(Duration::from_secs(5)));
    if harness::timing() {
        assert!(
            took < Duration::from_secs(5),
            "the lookup child ended {took:?} after the stop"
        );
    }
    sleep(Duration::from_secs(1));
    let found: Vec<String> = core_files(&cores)
        .into_iter()
        .filter(|f| f.ends_with(&format!(".{child}")))
        .collect();
    assert!(found.is_empty(), "core files of the child: {found:?}");
}

struct Container {
    dir: PathBuf,
    bin: PathBuf,
}

impl Container {
    fn new(name: &str) -> Container {
        let dir = directory(name);
        let config = std::env::var("PG_ARGUS_PG_CONFIG").expect("PG_ARGUS_PG_CONFIG");
        let out = std::process::Command::new(&config)
            .arg("--bindir")
            .output()
            .unwrap();
        let bin = PathBuf::from(String::from_utf8(out.stdout).unwrap().trim());
        fs::create_dir_all(dir.join("lib")).unwrap();
        fs::copy(harness::library(), dir.join("lib/pg_argus.so")).unwrap();
        // SAFETY: getuid and getgid cannot fail.
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        fs::write(
            dir.join("passwd"),
            format!("postgres:x:{uid}:{gid}::{}:/bin/sh\n", dir.display()),
        )
        .unwrap();
        fs::write(dir.join("resolv.conf"), "nameserver 127.0.0.1\n").unwrap();
        fs::write(
            dir.join("container.sh"),
            include_str!("scripts/container.sh"),
        )
        .unwrap();
        Container { dir, bin }
    }

    fn args(&self, extra: &[&str]) -> Vec<String> {
        // SAFETY: getuid and getgid cannot fail.
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        let prefix = self.bin.parent().unwrap().display().to_string();
        let d = self.dir.display().to_string();
        let mut args: Vec<String> = [
            "run",
            "--network",
            "none",
            "--memory",
            "2g",
            "--memory-swap",
            "2g",
            "--user",
            &format!("{uid}:{gid}"),
            "-v",
            "/usr/lib:/usr/lib:ro",
            "-v",
            "/usr/bin:/usr/bin:ro",
            "-v",
            "/usr/share:/usr/share:ro",
            "-v",
            "/etc/ld.so.cache:/etc/ld.so.cache:ro",
            "-v",
            "/etc/alternatives:/etc/alternatives:ro",
            "-v",
            &format!("{prefix}:{prefix}:ro"),
            "-v",
            &format!("{d}:{d}"),
            "-v",
            &format!("{d}/resolv.conf:/etc/resolv.conf:ro"),
            "-v",
            &format!("{d}/passwd:/etc/passwd:ro"),
            "-e",
            "RES_OPTIONS=timeout:30 attempts:3",
        ]
        .iter()
        .map(|a| (*a).to_owned())
        .collect();
        if Path::new("/usr/lib64").is_dir() {
            args.extend(["-v".to_owned(), "/usr/lib64:/usr/lib64:ro".to_owned()]);
        }
        args.extend(extra.iter().map(|a| (*a).to_owned()));
        args
    }

    fn docker(args: &[String]) -> String {
        let out = std::process::Command::new("docker")
            .args(args)
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "docker {args:?}: {text}");
        text
    }

    fn step(&self, step: &str) -> String {
        let mut args = self.args(&["--rm", "debian:trixie-slim", "/bin/sh"]);
        args.extend([
            format!("{}/container.sh", self.dir.display()),
            step.to_owned(),
            self.bin.display().to_string(),
            self.dir.display().to_string(),
        ]);
        Container::docker(&args)
    }

    fn beside(&self, init: bool, step: &str) -> String {
        let name = format!(
            "pg-argus-test-{}-{}",
            std::process::id(),
            self.dir.file_name().unwrap().to_string_lossy()
        );
        let d = self.dir.display().to_string();
        let mut extra = vec!["-d", "--name", &name];
        if init {
            extra.push("--init");
        }
        let postgres = self.bin.join("postgres").display().to_string();
        let data = format!("{d}/data");
        let log_dir = format!("log_directory={d}");
        extra.extend([
            "debian:trixie-slim",
            &postgres,
            "-D",
            &data,
            "-c",
            "logging_collector=on",
            "-c",
            &log_dir,
            "-c",
            "log_filename=log.server",
        ]);
        let args = self.args(&extra);
        // The step waits for the server to accept connections.
        Container::docker(&args);
        let exec: Vec<String> = [
            "exec",
            &name,
            "/bin/sh",
            &format!("{d}/container.sh"),
            step,
            &self.bin.display().to_string(),
            &d,
        ]
        .iter()
        .map(|a| (*a).to_owned())
        .collect();
        let out = std::process::Command::new("docker")
            .args(&exec)
            .output()
            .unwrap();
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &name])
            .output();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "{step}: {text}");
        text
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        if !thread::panicking() {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

/// The crash rules of the harness on every server log of the container (S1, 13.2).
fn assert_logs_clean(dir: &Path) {
    let mut read = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.starts_with("log.") {
            continue;
        }
        let log = fs::read_to_string(&path).unwrap();
        let found = harness::crash_lines(&log);
        assert!(found.is_empty(), "{name}: {found:?}");
        assert!(!log.contains("untracked child"), "{name}:\n{log}");
        read += 1;
    }
    assert_ne!(read, 0, "no log in {}", dir.display());
}

fn results(text: &str, step: &str) -> Vec<HashMap<String, String>> {
    text.lines()
        .filter_map(|l| l.strip_prefix(&format!("RESULT {step} ")))
        .map(|l| {
            l.split_whitespace()
                .filter_map(|f| f.split_once('='))
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect()
        })
        .collect()
}

/// S3 and 13.2.
#[test]
#[ignore = "needs docker"]
fn a_stop_during_a_lookup_with_a_dead_name_server_leaves_no_getent() {
    let c = Container::new("stops");
    c.step("init");
    let text = c.step("stops");
    eprintln!("{text}");
    let rows = results(&text, "stop");
    assert_eq!(rows.len(), 9, "{text}");
    assert_logs_clean(&c.dir);
    for row in rows {
        assert_eq!(row["getent_ran"], "1", "{row:?}");
        assert_eq!(row["child_core"], "0", "{row:?}");
        assert_eq!(row["getent_left"], "0", "{row:?}");
        if row["mode"] != "immediate" {
            // An immediate stop does not log the exit codes.
            assert_eq!(row["exits"], "1", "{row:?}");
        }
        // S3: each process is timed from its own receipt of the signal to its exit line. On a
        // loaded disk the stop of the server itself varies by seconds, in its checkpoint.
        if harness::timing() && row["mode"] != "immediate" {
            let ms: u64 = row["exporter_ms"]
                .parse()
                .unwrap_or_else(|_| panic!("{row:?}"));
            assert!(ms < 1_000, "{row:?}");
            let launcher: u64 = row["launcher_ms"]
                .parse()
                .unwrap_or_else(|_| panic!("{row:?}"));
            assert!(launcher < 1_000, "{row:?}");
            let last: u64 = row["last_exit_ms"]
                .parse()
                .unwrap_or_else(|_| panic!("{row:?}"));
            assert!(last < 2_000, "{row:?}");
            // 13.2: the stop with pg_argus is at most `shutdown_flush_timeout` plus 1 s longer.
            let stop: u64 = row["stop_ms"].parse().unwrap_or_else(|_| panic!("{row:?}"));
            let idle: u64 = row["idle_ms"].parse().unwrap_or_else(|_| panic!("{row:?}"));
            assert!(stop.saturating_sub(idle) < 2_000, "{row:?}");
        }
    }
}

/// Design 9.1. The preload library sets the flag before the postmaster's main, as a
/// wrapper that sets it and executes postgres does.
#[test]
fn a_postmaster_that_is_a_child_subreaper_starts_no_lookup() {
    let shim = harness::preload("subreaper");
    let dir = directory("subreaper");
    let opts = Options {
        conf: exporter_conf(&dir, "http://collector.test:4318/v1/metrics"),
        env: vec![("LD_PRELOAD".to_owned(), shim.display().to_string())],
        ..Options::default()
    };
    let bench = Bench::with(Server::start(&opts), dir);
    let before = bench.request(5_000);
    let after = bench.outcome(&before);
    assert_eq!(after.i("last_outcome"), 2, "{after:?}");
    wait_log(
        &bench.server,
        "host name lookup unavailable: the postmaster is a child subreaper",
    );
    assert!(children(&bench.dir).is_empty(), "no child started");
    assert_eq!(bench.state().i("spawns"), 0);
    bench.server.assert_no_crash_restart();
}

/// Design 9.1.
#[test]
#[ignore = "needs docker"]
fn a_postmaster_that_is_pid_1_starts_no_lookup() {
    let c = Container::new("pid1");
    c.step("init");
    let text = c.beside(false, "pid1-lookup");
    eprintln!("{text}");
    let row = &results(&text, "pid1")[0];
    assert_eq!(row["postmaster"], "1", "{row:?}");
    assert_eq!(row["getent_runs"], "0", "{row:?}");
    assert_ne!(row["refused"], "0", "{row:?}");
    assert_logs_clean(&c.dir);
}

/// Design 9.1: the exporter is killed with SIGKILL to make the orphan, which restarts
/// the server; the check is only that no "untracked child" line follows.
#[test]
#[ignore = "needs docker"]
fn under_docker_init_an_orphaned_lookup_goes_to_init() {
    let c = Container::new("init");
    c.step("init");
    let text = c.beside(true, "orphan");
    eprintln!("{text}");
    let row = &results(&text, "orphan")[0];
    assert_eq!(row["init"], "docker-init", "{row:?}");
    assert_ne!(row["postmaster"], "1", "{row:?}");
    assert_eq!(row["postmaster_parent"], "1", "{row:?}");
    assert_eq!(row["adopted_by"], "1", "{row:?}");
    assert_eq!(row["untracked"], "0", "{row:?}");
    assert_eq!(row["child_left"], "0", "{row:?}");
}

/// A `getent` that records its environment and answers 127.0.0.1, or hangs while
/// the file `hang` exists.
fn answer_script(dir: &Path) -> PathBuf {
    let path = dir.join("getent");
    let d = dir.display();
    fs::write(
        &path,
        format!(
            "#!/bin/sh\n/usr/bin/tr '\\0' '\\n' < /proc/$$/environ > '{d}/env'\n\
             echo $$ >> '{d}/spawned'\n\
             if [ -e '{d}/hang' ]; then exec /bin/sleep 60; fi\n\
             echo '127.0.0.1 STREAM collector.test'\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn spawned(dir: &Path) -> Vec<i32> {
    fs::read_to_string(dir.join("spawned"))
        .unwrap_or_default()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect()
}

/// Design 9.1: the child gets `RES_OPTIONS` and `LOCALDOMAIN` and no other variable.
/// With previous addresses a lookup that hangs ends at a quarter of the 8 s timeout,
/// the previous addresses are used, and no lookup starts in the next 10 s.
#[test]
fn the_lookup_passes_res_options_and_keeps_its_cap() {
    let endpoint = Endpoint::start(Mode::Answer(200));
    let dir = directory("resolver");
    let getent = answer_script(&dir);
    let opts = Options {
        conf: vec![
            "pg_argus.test_exporter = on".to_owned(),
            format!(
                "pg_argus.test_exporter_url = '{}'",
                endpoint.url("collector.test", "http")
            ),
            format!("pg_argus.test_exporter_getent = '{}'", getent.display()),
            "pg_argus.test_exporter_timeout = 8000".to_owned(),
        ],
        env: vec![
            ("RES_OPTIONS".to_owned(), "timeout:3 attempts:4".to_owned()),
            ("LOCALDOMAIN".to_owned(), "example.test".to_owned()),
            ("ARGUS_NOT_PASSED".to_owned(), "1".to_owned()),
        ],
        ..Options::default()
    };
    let bench = Bench::with(Server::start(&opts), dir);
    let deliver = |bench: &Bench| {
        let before = bench.request(30_000);
        let after = bench.outcome(&before);
        assert_eq!(after.i("last_outcome"), 1, "accepted: {after:?}");
    };
    deliver(&bench);
    let found = Instant::now();
    let mut env: Vec<String> = fs::read_to_string(bench.dir.join("env"))
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    env.sort();
    assert_eq!(
        env,
        [
            "LOCALDOMAIN=example.test",
            "RES_OPTIONS=timeout:3 attempts:4"
        ]
    );
    assert_eq!(spawned(&bench.dir).len(), 1);

    // The addresses are cached for 60 s.
    let left = Duration::from_secs(61).saturating_sub(found.elapsed());
    sleep(left);
    fs::write(bench.dir.join("hang"), "").unwrap();
    let start = Instant::now();
    deliver(&bench);
    let took = start.elapsed();
    let children = spawned(&bench.dir);
    assert_eq!(children.len(), 2, "{children:?}");
    assert!(!alive(children[1]), "the lookup child is left");
    eprintln!("request with a hanging lookup: {took:?}, load {}", load());
    assert!(took >= Duration::from_secs(2), "a quarter of 8 s: {took:?}");
    if harness::timing() {
        assert!(took < Duration::from_secs(3), "a quarter of 8 s: {took:?}");
    }

    // The failure, at 2 s or later, is remembered for 10 s: no lookup, the previous
    // addresses, right after it and 9 s after it at most.
    deliver(&bench);
    sleep(Duration::from_secs(11).saturating_sub(start.elapsed()));
    deliver(&bench);
    // The test's own delivery must come within the 10 s.
    if harness::timing() {
        assert_eq!(
            spawned(&bench.dir).len(),
            2,
            "a lookup within 10 s of the failure"
        );
    }
    fs::remove_file(bench.dir.join("hang")).unwrap();
    let after = took + Duration::from_millis(10_500);
    sleep(after.saturating_sub(start.elapsed()));
    deliver(&bench);
    assert_eq!(spawned(&bench.dir).len(), 3, "a lookup after 10 s");
    assert_eq!(endpoint.requests.load(Ordering::SeqCst), 5);
    bench.server.assert_no_crash_restart();
}

const EXPORT_LAUNCHER: &str = "pg_argus test export launcher";

/// Design 10.1: a request whose sender cannot be set up, here for a CA file
/// without PEM, is dropped with its points. The test export launcher sends one
/// request of 5 gauges per export.
#[test]
fn setup_failure_drops_points() {
    let ca = harness::new_directory().join("ca.txt");
    fs::write(&ca, "not a certificate\n").unwrap();
    let server = Server::start(&Options {
        conf: vec![
            "pg_argus.test_exporter = on".to_owned(),
            "pg_argus.otlp_metrics_endpoint = 'https://127.0.0.1:9/v1/metrics'".to_owned(),
            format!("pg_argus.otlp_ca_file = '{}'", ca.display()),
            "pg_argus.export_interval = '5s'".to_owned(),
        ],
        ..Options::default()
    });
    let functions = "
CREATE FUNCTION export_series(bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_series_wrapper';
CREATE FUNCTION export_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_export_state_wrapper';
SELECT export_series(5);
";
    server
        .psql(&format!("{}{functions}", harness::HANDOFF_SQL))
        .expect("create the functions");
    harness::start_test_launcher(
        &server,
        EXPORT_LAUNCHER,
        || Ok(harness::handoff_state(&server)?.pid("launcher_pid")),
        || {
            let started = server.psql(&format!(
                "SELECT start_handoff('pg_argus_test_export_launcher_main', '{EXPORT_LAUNCHER}', 0)"
            ));
            assert_eq!(started.as_deref(), Ok("t"));
        },
    );
    let s = harness::wait_state(
        "one export failed",
        || Ok(State::parse(&server.psql("SELECT export_state()")?)),
        |s: &State| s.n("error") >= 1,
    );
    assert_eq!(
        (s.n("error"), s.n("undelivered"), s.n("not_exported")),
        (1, 5, 5),
        "{s:?}"
    );
    let log = server.log();
    assert!(log.contains("could not set up the client"), "{log}");
    server.assert_no_crash_restart();
}
