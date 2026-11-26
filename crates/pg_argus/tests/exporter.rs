//! The metrics exporter and its wait (design sections 2, 3.1, 3.4 and 9),
//! on a server: the exporter is the real one, the launcher the test launcher
//! of the test hooks, and the endpoints run in this test process.
//!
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
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use harness::{Options, Server, kill, runs_in, start_worker, wait_log, wait_until};

const EXPORTER: &str = "pg_argus metrics exporter";
const SIGTERM: i32 = 15;
const SIGKILL: i32 = 9;
const EXITED: &str = "background worker \"pg_argus metrics exporter\" (PID";

/// Besides `harness::HANDOFF_SQL`.
const FUNCTIONS: &str = "
CREATE FUNCTION handoff_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_handoff_state_wrapper';
CREATE FUNCTION fault(text, int) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_fault_wrapper';
CREATE FUNCTION exporter_set(text, bigint) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_set_wrapper';
CREATE FUNCTION exporter_state() RETURNS text LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_exporter_state_wrapper';
";

// ------------------------------------------------------------------ helpers

fn load() -> String {
    fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_owned()
}

/// The harness's state, read as signed numbers: this suite compares values
/// that the hooks print as `i64`.
struct State(harness::State);

impl State {
    fn n(&self, name: &str) -> i64 {
        self.0.i(name)
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A directory of this test for scripts and their output.
fn directory(name: &str) -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let n = COUNT.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("exporter-{}-{n}-{name}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

/// A program in place of `getent` that records its PID, writes a line that
/// is not an answer, and hangs.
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

/// Whether `pid` is a process that has not ended; a zombie has ended.
fn alive(pid: i32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        let state = stat.rsplit(')').next().unwrap_or("").trim_start();
        !state.starts_with('Z') && !state.starts_with('X')
    })
}

/// The descriptors of `pid` and what they point to.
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

/// The settings of the test exporter: `url`, the hang script of `dir` as
/// `getent`, attempts of 60 s.
fn exporter_conf(dir: &Path, url: &str) -> Vec<String> {
    let getent = hang_script(dir);
    vec![
        "pg_argus.test_exporter = on".to_owned(),
        format!("pg_argus.test_exporter_url = '{url}'"),
        format!("pg_argus.test_exporter_getent = '{}'", getent.display()),
        "pg_argus.test_exporter_timeout = 60000".to_owned(),
    ]
}

/// A server with the exporter and the test launcher.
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

    /// Starts the test launcher and waits until the block names it, not
    /// the extension's launcher.
    fn test_launcher(&self) {
        harness::start_test_launcher(
            &self.server,
            "pg_argus test launcher",
            || {
                let state = self.try_read("handoff_state")?;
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

    fn try_read(&self, function: &str) -> Result<harness::State, String> {
        let text = self.server.psql(&format!("SELECT {function}()"))?;
        Ok(harness::State::parse(&text))
    }

    fn handoff(&self) -> State {
        State(self.try_read("handoff_state").unwrap())
    }

    fn state(&self) -> State {
        State(self.try_read("exporter_state").unwrap())
    }

    fn wait_on(&self, function: &str, what: &str, condition: impl Fn(&State) -> bool) -> State {
        harness::wait_state(what, || self.try_read(function).map(State), condition)
    }

    fn wait_handoff(&self, what: &str, condition: impl Fn(&State) -> bool) -> State {
        self.wait_on("handoff_state", what, condition)
    }

    fn wait_state(&self, what: &str, condition: impl Fn(&State) -> bool) -> State {
        self.wait_on("exporter_state", what, condition)
    }

    /// The PID of the exporter once it has published itself.
    fn exporter(&self) -> i32 {
        let state = self.wait_handoff("the exporter publishes its PID", |s| {
            s.n("exporter_pid") != 0
                && self.server.worker_pid(EXPORTER)
                    == Some(i32::try_from(s.n("exporter_pid")).unwrap())
        });
        i32::try_from(state.n("exporter_pid")).unwrap()
    }

    /// The child of the lookup that runs, once it has executed `sleep`, so
    /// that its descriptors are final.
    fn lookup_child(&self) -> i32 {
        wait_until("a lookup runs", || !children(&self.dir).is_empty());
        let child = children(&self.dir)[0];
        wait_until("the child runs sleep", || {
            fs::read_to_string(format!("/proc/{child}/comm")).is_ok_and(|c| c.trim() == "sleep")
        });
        child
    }

    /// Offers a request, without a deadline when `deadline_ms` is 0.
    fn request(&self, deadline_ms: u64) -> State {
        let before = self.handoff();
        self.sql_true(&format!("SELECT request('', {deadline_ms})"));
        before
    }

    /// The outcome of the request after `before`: 1 accepted, 2 failed.
    fn outcome(&self, before: &State) -> State {
        let id = before.n("last_id");
        let epoch = before.n("last_epoch");
        self.wait_handoff("the outcome of the request", |s| {
            (s.n("last_id") > id || s.n("last_epoch") > epoch) && s.n("last_outcome") != 0
        })
    }

    /// Appends `line` to the configuration and waits until the exporter has
    /// reloaded it.
    fn reload(&self, line: &str) {
        let reloads = self.state().n("reloads");
        harness::append(
            &self.server.data().join("postgresql.conf"),
            &format!("{line}\n"),
        );
        self.server.psql("SELECT pg_reload_conf()").unwrap();
        self.wait_state("the exporter reloads", |s| s.n("reloads") > reloads);
    }

    /// A reload that changes no setting, and the wait until the exporter
    /// has read the files again.
    fn reload_unchanged(&self) {
        let reloads = self.state().n("reloads");
        self.server.psql("SELECT pg_reload_conf()").unwrap();
        self.wait_state("the exporter reloads", |s| s.n("reloads") > reloads);
    }

    fn fault(&self, fault: &str, skip: i32) {
        self.sql_true(&format!("SELECT fault('{fault}', {skip})"));
    }

    fn set(&self, name: &str, value: i64) {
        self.sql_true(&format!("SELECT exporter_set('{name}', {value})"));
    }

    /// Exits of the exporter with code 1 in the log so far.
    fn exits(&self) -> usize {
        self.server
            .log()
            .lines()
            .filter(|line| line.contains(EXITED) && line.ends_with("exited with exit code 1"))
            .count()
    }

    /// Waits until the postmaster has started the exporter again after
    /// `old` ended: 10 s of restart time.
    fn restarted(&self, old: i32) -> i32 {
        let start = Instant::now();
        let pid = loop {
            let pid = self.exporter();
            if pid != old {
                break pid;
            }
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "no new exporter"
            );
            sleep(Duration::from_millis(100));
        };
        let took = start.elapsed();
        assert!(took < Duration::from_secs(30), "restart after {took:?}");
        pid
    }

    /// The processes with the data directory as working directory whose
    /// parent is not the postmaster: a lookup child that was left.
    fn strays(&self) -> Vec<i32> {
        let data = self.server.data();
        let postmaster = self.server.postmaster();
        fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .filter_map(|e| e.file_name().to_str()?.parse::<i32>().ok())
            .filter(|pid| {
                runs_in(*pid, &data) && *pid != postmaster && parent(*pid) != Some(postmaster)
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

fn parent(pid: i32) -> Option<i32> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))?
        .trim()
        .parse()
        .ok()
}

/// Sends `signal` to `pid` without a shell, so that the time of the start
/// of a shell is not measured.
fn signal(pid: i32, signal: i32) {
    assert!(pid > 1);
    // SAFETY: kill reads no memory; `pid` is a process of the test's server.
    assert_eq!(unsafe { libc::kill(pid, signal) }, 0, "kill {pid}");
}

/// Waits until `pid` has ended, at most `limit`, and returns the time.
fn ended_within(pid: i32, start: Instant, limit: Duration) -> Duration {
    while alive(pid) {
        assert!(
            start.elapsed() < limit.max(Duration::from_secs(30)),
            "{pid} still runs"
        );
        sleep(Duration::from_millis(1));
    }
    start.elapsed()
}

// ---------------------------------------------------------------- endpoints

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Reads each request and answers with this status.
    Answer(u16),
    /// Reads the request and never answers.
    ReadAndHang,
    /// Accepts and never reads.
    Hold,
    /// Answers a TLS hello with text that is not TLS.
    Garbage,
    /// Reads each request, waits this many milliseconds, then answers with
    /// the status.
    Delayed(u64, u16),
    /// Answers the odd requests with the first status, the even ones with
    /// the second.
    Alternate(u16, u16),
    /// Answers 413 to a body above this many bytes, else 200.
    Limit(usize),
}

/// An endpoint in this process.
struct Endpoint {
    port: u16,
    accepted: Arc<AtomicU64>,
    requests: Arc<AtomicU64>,
}

impl Endpoint {
    fn start(mode: Mode) -> Endpoint {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicU64::new(0));
        let requests = Arc::new(AtomicU64::new(0));
        let (a, r) = (Arc::clone(&accepted), Arc::clone(&requests));
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                a.fetch_add(1, Ordering::SeqCst);
                let r = Arc::clone(&r);
                thread::spawn(move || serve(stream, mode, &r));
            }
        });
        Endpoint {
            port,
            accepted,
            requests,
        }
    }

    fn url(&self, host: &str, scheme: &str) -> String {
        format!("{scheme}://{host}:{}/v1/metrics", self.port)
    }
}

/// Reads one request: headers, then a body of Content-Length bytes. Gives
/// the length of the body, none at the end of the connection.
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

/// Answers each request with the status that `status` gives for its body
/// length and number, after `delay`.
fn answer(
    stream: &mut TcpStream,
    requests: &AtomicU64,
    delay: Duration,
    status: impl Fn(usize, u64) -> u16,
) {
    while let Some(length) = read_request(stream) {
        let number = requests.fetch_add(1, Ordering::SeqCst) + 1;
        sleep(delay);
        let code = status(length, number);
        let reply = format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\n\r\n");
        if stream.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

fn serve(mut stream: TcpStream, mode: Mode, requests: &AtomicU64) {
    match mode {
        Mode::Answer(status) => answer(&mut stream, requests, Duration::ZERO, |_, _| status),
        Mode::Delayed(ms, status) => {
            answer(&mut stream, requests, Duration::from_millis(ms), |_, _| {
                status
            });
        }
        Mode::Alternate(odd, even) => {
            answer(&mut stream, requests, Duration::ZERO, |_, n| {
                if n % 2 == 1 { odd } else { even }
            });
        }
        Mode::Limit(bytes) => {
            answer(&mut stream, requests, Duration::ZERO, |length, _| {
                if length > bytes { 413 } else { 200 }
            });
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

/// A listener whose accept queue is full, so that a connect stays in
/// SYN-SENT. The streams keep the queue full.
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

/// TCP sockets of `pid` whose remote port is `port`: state and send queue,
/// from `/proc/net/tcp`, matched by inode.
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

// ---------------------------------------------------------------- the wait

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
    assert_eq!(passed, 27, "{lines:#?}");
    assert!(log.contains("done, 27 passed, 0 failed"), "{lines:#?}");
}

// ---------------------------------------------------------------- requests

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
        assert_eq!(after.n("last_outcome"), 1, "accepted: {after:?}");
    }
    let took = start.elapsed();
    let state = bench.state();
    eprintln!("50 requests in {took:?}, load {}: {state:?}", load());
    assert_eq!(state.n("accepted"), 50, "{state:?}");
    assert_eq!(endpoint.requests.load(Ordering::SeqCst), 50);
    // One lookup, then the cache; no hang script ran.
    assert_eq!(state.n("spawns"), 1, "{state:?}");
    assert!(children(&bench.dir).is_empty());
    // Design 9.1: before each spawn, and only then.
    assert_eq!(state.n("by_close_range"), 1, "{state:?}");
    assert_eq!(state.n("cloexec_failed"), 0);
}

/// Waits at most `limit` for `text` in the log.
fn logged_within(server: &Server, text: &str, limit: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if server.log().contains(text) {
            return true;
        }
        sleep(Duration::from_millis(20));
    }
    false
}

const FAILED: &str = "pg_argus: metric export failed: ";
const AGAIN: &str = "pg_argus: metric export works again";

/// A status of the last row of design 9.3 drops the request: it is a
/// failure, logged when it starts (10.2) and not again, and no recovery.
/// The next delivered request logs that it works again.
#[test]
fn a_refused_request_is_logged_as_a_failure_and_its_end_too() {
    let refusing = Endpoint::start(Mode::Answer(404));
    let ok = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start("refused", &refusing.url("127.0.0.1", "http"), &[]);
    for _ in 0..2 {
        let before = bench.request(5_000);
        let after = bench.outcome(&before);
        assert_eq!(after.n("last_outcome"), 3, "rejected: {after:?}");
    }
    assert_eq!(refusing.requests.load(Ordering::SeqCst), 2);
    let log = bench.server.log();
    let text = format!("{FAILED}the endpoint answered with status 404");
    assert_eq!(log.matches(&text).count(), 1, "{log}");
    assert!(!log.contains(AGAIN), "{log}");
    let state = bench.state();
    assert_eq!(state.n("undelivered"), 2, "{state:?}");
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        ok.url("127.0.0.1", "http")
    ));
    let before = bench.request(5_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
    wait_log(&bench.server, AGAIN);
    assert_eq!(bench.server.log().matches(AGAIN).count(), 1);
}

/// A point alone above the request size limit is dropped without a post,
/// and logged with that reason (design 9.2, 10.2). Control: the same point
/// under the default limit is accepted.
#[test]
fn a_point_alone_above_the_limit_is_dropped_and_logged() {
    let ok = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start("too-large", &ok.url("127.0.0.1", "http"), &[]);
    bench.set("points", 1);
    bench.set("max_bytes", 10);
    let before = bench.request(5_000);
    let after = bench.outcome(&before);
    assert_eq!(after.n("last_outcome"), 3, "rejected: {after:?}");
    assert_eq!(ok.requests.load(Ordering::SeqCst), 0, "nothing posted");
    wait_log(
        &bench.server,
        &format!("{FAILED}a point is above the request size limit"),
    );
    assert_eq!(bench.state().n("undelivered"), 1);
    bench.set("max_bytes", 0);
    let before = bench.request(5_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
    assert_eq!(ok.requests.load(Ordering::SeqCst), 1);
    wait_log(&bench.server, AGAIN);
}

/// A reload is looked at during a send (design 9.3): a request held by an
/// endpoint that does not answer goes to the new endpoint after the current
/// attempt, not at its deadline.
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
    assert_eq!(after.n("last_outcome"), 1, "accepted: {after:?}");
    assert_eq!(ok.requests.load(Ordering::SeqCst), 1);
    // One attempt of 1 s and a backoff of at most 1 s, far from the 60 s
    // deadline.
    assert!(took < Duration::from_secs(20), "{took:?}");
}

/// An outage is logged when it starts (design 10.2), while the request
/// still runs, not when it ends.
#[test]
fn an_outage_is_logged_while_the_request_runs() {
    let hold = Endpoint::start(Mode::Hold);
    let bench = Bench::start(
        "outage",
        &hold.url("127.0.0.1", "http"),
        &["pg_argus.test_exporter_timeout = 1000"],
    );
    let before = bench.request(0);
    assert!(
        logged_within(
            &bench.server,
            &format!("{FAILED}request timed out"),
            Duration::from_secs(20)
        ),
        "{}",
        bench.server.log()
    );
    let now = bench.handoff();
    assert_eq!(now.n("last_id"), before.n("last_id") + 1, "{now:?}");
    assert_eq!(now.n("last_outcome"), 0, "the request still runs: {now:?}");
    assert_eq!(bench.server.log().matches(FAILED).count(), 1);
}

/// A reload taken during the last post of a request is applied when that
/// post ends the request (design 9.3): the next request goes to the new
/// endpoint, whatever the answer to the old one was.
fn reload_during_the_last_post(status: u16) {
    let old = Endpoint::start(Mode::Delayed(2_000, status));
    let new = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start(
        &format!("last-post-{status}"),
        &old.url("127.0.0.1", "http"),
        &[],
    );
    let before = bench.request(30_000);
    wait_until("the old endpoint has the request", || {
        old.accepted.load(Ordering::SeqCst) > 0
    });
    let url = new.url("127.0.0.1", "http");
    bench.reload(&format!("pg_argus.test_exporter_url = '{url}'"));
    let after = bench.outcome(&before);
    let expected = if status == 200 { 1 } else { 3 };
    assert_eq!(after.n("last_outcome"), expected, "{after:?}");
    assert_eq!(old.requests.load(Ordering::SeqCst), 1);
    let before = bench.request(30_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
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

/// A refusal that leads to a split starts no failure condition (design
/// 10.2): an endpoint that refuses bodies above 700 bytes gets each request
/// in halves, and nothing is logged.
#[test]
fn a_request_split_on_413_logs_nothing() {
    let limited = Endpoint::start(Mode::Limit(700));
    let bench = Bench::start(
        "split",
        &limited.url("127.0.0.1", "http"),
        &["pg_argus.test_exporter_compression = 'none'"],
    );
    bench.set("points", 64);
    for _ in 0..3 {
        let before = bench.request(10_000);
        assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
    }
    // Each request: the whole one refused, then halves that fit.
    assert!(limited.requests.load(Ordering::SeqCst) >= 9);
    let log = bench.server.log();
    assert!(!log.contains(FAILED), "{log}");
    assert!(!log.contains(AGAIN), "{log}");
    assert_eq!(bench.state().n("undelivered"), 0);
}

/// 502 and 503 in turn are one condition, logged once when it starts and
/// once when it clears (design 10.2).
#[test]
fn alternating_502_and_503_are_one_condition() {
    let flapping = Endpoint::start(Mode::Alternate(502, 503));
    let ok = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start("flapping", &flapping.url("127.0.0.1", "http"), &[]);
    let before = bench.request(6_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 2);
    assert!(
        flapping.requests.load(Ordering::SeqCst) >= 3,
        "both statuses were answered"
    );
    // The point left at the deadline is undelivered (design 10.1).
    assert_eq!(bench.state().n("undelivered"), 1);
    let log = bench.server.log();
    assert_eq!(log.matches(FAILED).count(), 1, "{log}");
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        ok.url("127.0.0.1", "http")
    ));
    let before = bench.request(6_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
    wait_log(&bench.server, AGAIN);
    let log = bench.server.log();
    assert_eq!(log.matches(FAILED).count(), 1, "{log}");
    assert_eq!(log.matches(AGAIN).count(), 1, "{log}");
    // A request that cannot be set up is no undelivered point of 10.1.
    bench.reload("pg_argus.test_exporter_url = 'not a url'");
    let before = bench.request(6_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 2);
    assert_eq!(bench.state().n("undelivered"), 1);
}

/// Design 9.3: a point refused alone is kept while a reload is pending, also
/// one that changes no setting, and sent again after it.
#[test]
fn a_point_refused_alone_is_kept_when_a_reload_is_pending() {
    let refusing = Endpoint::start(Mode::Delayed(2_000, 413));
    let bench = Bench::start("kept", &refusing.url("127.0.0.1", "http"), &[]);
    bench.set("points", 1);
    let before = bench.request(30_000);
    wait_until("the endpoint has the request", || {
        refusing.accepted.load(Ordering::SeqCst) > 0
    });
    bench.reload_unchanged();
    let after = bench.outcome(&before);
    assert_eq!(after.n("last_outcome"), 3, "{after:?}");
    assert_eq!(
        refusing.requests.load(Ordering::SeqCst),
        2,
        "sent again after the reload"
    );
    assert_eq!(bench.state().n("undelivered"), 1);
    // One warning: for the drop, none for the kept first refusal.
    let log = bench.server.log();
    let text = format!("{FAILED}the endpoint answered with status 413");
    assert_eq!(log.matches(&text).count(), 1, "{log}");
}

/// A SIGTERM while the failure warning is written: the write does not end
/// on a signal (the hook holds it as a disk that does not answer would). The
/// time is printed, not bounded: whether S3 bounds it is an open question
/// of design 3.1.
#[test]
fn sigterm_during_a_held_warning_write() {
    let failing = Endpoint::start(Mode::Answer(503));
    let bench = Bench::start("held-warning", &failing.url("127.0.0.1", "http"), &[]);
    let pid = bench.exporter();
    bench.set("warning_delay_ms", 2_000);
    let before = bench.request(0);
    bench.wait_state("the warning is held", |s| s.n("in_warning") == 1);
    let start = Instant::now();
    signal(pid, SIGTERM);
    let took = ended_within(pid, start, Duration::from_secs(30));
    eprintln!(
        "SIGTERM during a held warning write of 2 s: exit after {} ms (load {})",
        took.as_millis(),
        load()
    );
    let after = bench.outcome(&before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    assert!(
        bench.server.log().contains(FAILED),
        "the warning was written"
    );
    bench.server.assert_no_crash_restart();
}

// -------------------------------------------------------------- SIGTERM

/// SIGTERM in each phase of a send: exit code 1 within 500 ms, no child
/// left. Three runs, each after the restart of the exporter.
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
        "backoff" => {
            let e = Endpoint::start(Mode::Answer(503));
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
            // The backoff starts after the failed attempt is logged: a log
            // write can wait for the disk, which no SIGTERM shortens (design
            // 3.1), and it is not the wait this test measures.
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
        if phase == "backoff" {
            // The first backoff is 0.5 s to 1 s.
            sleep(Duration::from_millis(100));
        } else {
            sleep(Duration::from_millis(50));
        }
        let start = Instant::now();
        let at_signal = posts();
        signal(pid, SIGTERM);
        let took = ended_within(pid, start, Duration::from_millis(500));
        let load = load();
        times.push(format!(
            "{} ms, phase reached {} ms after the offer (load {load})",
            took.as_millis(),
            reached.as_millis()
        ));
        assert!(
            took < Duration::from_millis(500),
            "{phase}: {took:?}, load {load}"
        );
        if phase == "backoff" {
            // No attempt was made between the phase and the signal: it landed
            // in the backoff.
            assert_eq!(at_signal, at_phase, "{phase}: a new attempt");
        }
        wait_until("the exit is logged", || bench.exits() == exits + 1);
        let after = bench.outcome(&before);
        assert_eq!(after.n("last_outcome"), 2, "{phase}: {after:?}");
        // Points left by a shutdown are sent again at the next start; they
        // are not undelivered (design 9.3, 10.1).
        assert_eq!(bench.state().n("undelivered"), 0, "{phase}");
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

// ------------------------------------------------------ postmaster death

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
        let worker = ended_within(pid, start, Duration::from_secs(1));
        let child_took = child.map(|c| ended_within(c, start, Duration::from_secs(1)));
        let load = load();
        times.push(format!(
            "exporter {} ms, child {:?} (load {load})",
            worker.as_millis(),
            child_took
        ));
        assert!(worker < Duration::from_secs(1), "{worker:?}, load {load}");
        if let Some(took) = child_took {
            assert!(took < Duration::from_secs(1), "child {took:?}, load {load}");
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

// ------------------------------------------------------ errors and deaths

/// FATAL, ERROR from C and from Rust, a panic, a failed allocation and the
/// ERROR of the wait itself, in a wait of a request and of a lookup: exit
/// code 1, the request failed by the launcher, the child gone.
#[test]
fn an_error_in_a_wait_ends_the_exporter() {
    let hold = Endpoint::start(Mode::Hold);
    let bench = Bench::start("errors", &hold.url("127.0.0.1", "http"), &[]);
    let mut pid = bench.exporter();
    let kinds = [
        ("fatal", "FATAL:  pg_argus test exporter: FATAL as asked"),
        ("error", "requested tranche"),
        (
            "rust_error",
            "ERROR:  pg_argus test exporter: ERROR as asked",
        ),
        ("panic", "pg_argus test exporter: panic as asked"),
        ("alloc", "FATAL:  pg_argus: out of memory"),
        ("epoll", "epoll_ctl() failed"),
    ];
    let mut first = true;
    for lookup in [false, true] {
        for (kind, text) in kinds {
            if !first {
                pid = bench.restarted(pid);
            }
            first = false;
            if lookup && kind == "fatal" {
                // The URL with a host name makes each request look it up.
                bench
                    .reload("pg_argus.test_exporter_url = 'http://collector.test:4318/v1/metrics'");
            }
            let exits = bench.exits();
            let lines = bench.server.log().matches(text).count();
            let children_before = children(&bench.dir).len();
            // A wait with a descriptor: the first of the request; for a
            // lookup the second, after the child has recorded its PID and
            // written its line.
            bench.fault(&format!("wait:{kind}"), i32::from(lookup));
            let before = bench.request(0);
            let after = bench.outcome(&before);
            let case = format!("{kind}, lookup {lookup}: {after:?}");
            assert_eq!(after.n("last_outcome"), 2, "{case}");
            assert_eq!(after.n("last_failed_by_launcher"), 2, "{case}");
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
    }
    bench.server.assert_no_crash_restart();
}

/// The death cases of the hand-off with the real exporter: SIGTERM, FATAL,
/// ERROR from C and from Rust, and a panic, after the take, after the
/// attach and before the send. The launcher fails the request, the segment
/// goes, and the restarted exporter delivers the next one.
#[test]
fn an_exporter_that_dies_with_a_request_loses_that_request_only() {
    let endpoint = Endpoint::start(Mode::Answer(200));
    let bench = Bench::start("deaths", &endpoint.url("127.0.0.1", "http"), &[]);
    let mut pid = bench.exporter();
    let deliver = |bench: &Bench| {
        let before = bench.request(0);
        let after = bench.outcome(&before);
        assert_eq!(after.n("last_outcome"), 1, "accepted: {after:?}");
    };
    deliver(&bench);
    let baseline = bench.server.segments();
    for kind in ["sigterm", "fatal", "error", "rust_error", "panic"] {
        for (index, stage) in ["take", "attach", "send"].into_iter().enumerate() {
            let exits = bench.exits();
            let before_handoff = bench.handoff();
            if kind == "sigterm" {
                bench.fault(&format!("{stage}:pause"), 0);
                let before = bench.request(0);
                bench.wait_state("the exporter pauses", |s| {
                    s.n("paused_at") == index as i64 + 1
                });
                assert_eq!(bench.server.segments(), baseline + 1, "{stage}");
                kill(pid, SIGTERM);
                let after = bench.outcome(&before);
                check_death(&before_handoff, &after, kind, stage);
            } else {
                bench.fault(&format!("{stage}:{kind}"), 0);
                let before = bench.request(0);
                let after = bench.outcome(&before);
                check_death(&before_handoff, &after, kind, stage);
            }
            wait_until("the exit is logged", || bench.exits() == exits + 1);
            wait_until("the segment is gone", || {
                bench.server.segments() == baseline
            });
            pid = bench.restarted(pid);
            deliver(&bench);
        }
    }
    bench.server.assert_no_crash_restart();
}

fn check_death(before: &State, after: &State, kind: &str, stage: &str) {
    let case = format!("{kind} after {stage}: {after:?}");
    assert_eq!(after.n("last_outcome"), 2, "failed, {case}");
    assert_eq!(
        after.n("last_failed_by_launcher"),
        2,
        "by the launcher, {case}"
    );
    assert_eq!(after.n("last_alive"), 0, "no exporter PID, {case}");
    assert_eq!(
        after.n("failed_by_launcher"),
        before.n("failed_by_launcher") + 1,
        "{case}"
    );
    assert_eq!(
        after.n("failed_by_new_exporter"),
        before.n("failed_by_new_exporter"),
        "{case}"
    );
}

// ------------------------------------------------------------ descriptors

/// A descriptor without close-on-exec in this process, at 9 or above, which
/// a server started now inherits. Closed on drop.
struct Stray(i32);

impl Stray {
    fn open(path: &Path) -> Stray {
        let file = fs::File::create(path).unwrap();
        use std::os::fd::AsRawFd;
        // SAFETY: duplicates an open descriptor; F_DUPFD leaves the copy
        // without close-on-exec.
        let fd = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_DUPFD, 9) };
        assert!(fd >= 9);
        Stray(fd)
    }
}

impl Drop for Stray {
    fn drop(&mut self) {
        // SAFETY: the descriptor that `open` made, closed once.
        unsafe { libc::close(self.0) };
    }
}

/// Serializes the starts that a stray descriptor must reach.
static STRAY: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// What `stray_bench` found.
struct StrayRun {
    bench: Bench,
    fd: i32,
    target: String,
    exporter: Vec<(i32, String)>,
    child: Vec<(i32, String)>,
}

/// Starts a bench whose postmaster inherits a stray descriptor, with the
/// logging collector when `collector`, offers a request whose lookup hangs,
/// and returns the descriptors of the exporter and of the child.
fn stray_bench(name: &str, extra: &[&str], collector: bool) -> StrayRun {
    let dir = directory(name);
    let file = dir.join("stray.txt");
    let mut lines = exporter_conf(&dir, "http://collector.test:4318/v1/metrics");
    lines.extend(extra.iter().map(|l| (*l).to_owned()));
    let opts = Options {
        conf: lines,
        collector,
        ..Options::default()
    };
    let (server, fd) = {
        let _lock = STRAY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let stray = Stray::open(&file);
        (Server::start(&opts), stray.0)
    };
    let bench = Bench::with(server, dir);
    let pid = bench.exporter();
    bench.request(0);
    let child = bench.lookup_child();
    let target = file.display().to_string();
    let exporter = descriptors(pid);
    let of_child = descriptors(child);
    StrayRun {
        bench,
        fd,
        target,
        exporter,
        child: of_child,
    }
}

fn only_standard(of_child: &[(i32, String)]) {
    let fds: Vec<i32> = of_child.iter().map(|(fd, _)| *fd).collect();
    assert_eq!(fds, [0, 1, 2], "{of_child:?}");
    assert_eq!(of_child[0].1, "/dev/null");
    assert!(of_child[1].1.starts_with("pipe:"), "{of_child:?}");
    assert_eq!(of_child[2].1, "/dev/null");
}

#[test]
fn a_stray_descriptor_of_the_starter_reaches_no_child() {
    let StrayRun {
        bench,
        fd,
        target,
        exporter,
        child,
    } = stray_bench("stray", &[], false);
    // The exporter inherited it: the descriptor reached the process.
    assert!(
        exporter.iter().any(|(n, t)| *n == fd && *t == target),
        "{exporter:?}"
    );
    only_standard(&child);
    let state = bench.state();
    assert!(state.n("by_close_range") >= 1, "{state:?}");
    bench.server.assert_no_crash_restart();
}

#[test]
fn control_without_close_on_exec_the_child_gets_the_stray_descriptor() {
    let StrayRun {
        fd, target, child, ..
    } = stray_bench(
        "control",
        &["pg_argus.test_exporter_skip_cloexec = on"],
        false,
    );
    assert!(
        child.iter().any(|(n, t)| *n == fd && *t == target),
        "{child:?}"
    );
}

#[test]
fn with_the_logging_collector_a_stray_descriptor_reaches_no_child() {
    let StrayRun {
        bench,
        fd,
        target,
        exporter,
        child,
    } = stray_bench("collector", &[], true);
    // The exporter writes to the collector's pipe, and it inherited the
    // stray descriptor.
    assert!(
        exporter[1].1.starts_with("pipe:") && exporter[2].1.starts_with("pipe:"),
        "{exporter:?}"
    );
    assert!(
        exporter.iter().any(|(n, t)| *n == fd && *t == target),
        "{exporter:?}"
    );
    only_standard(&child);
    bench.server.assert_no_crash_restart();
}

#[test]
fn control_with_the_logging_collector_and_without_close_on_exec_the_child_gets_it() {
    let StrayRun {
        fd, target, child, ..
    } = stray_bench(
        "collector-control",
        &["pg_argus.test_exporter_skip_cloexec = on"],
        true,
    );
    assert!(
        child.iter().any(|(n, t)| *n == fd && *t == target),
        "{child:?}"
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
        let state = bench.wait_state("the exporter opens a descriptor", |s| s.n("stray_fd") > 2);
        let fd = i32::try_from(state.n("stray_fd")).unwrap();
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
            only_standard(&of_child);
        }
    }
}

#[test]
fn the_listing_sets_the_flag_when_close_range_fails() {
    let bench = Bench::start("listing", "http://collector.test:4318/v1/metrics", &[]);
    bench.exporter();
    bench.fault("wake:open_stray", 0);
    bench.wait_state("the exporter opens a descriptor", |s| s.n("stray_fd") > 2);
    bench.fault("cloexec:enosys", 0);
    bench.request(0);
    let child = bench.lookup_child();
    only_standard(&descriptors(child));
    let state = bench.state();
    assert_eq!(state.n("by_listing"), 1, "{state:?}");
    assert_eq!(state.n("cloexec_failed"), 0, "{state:?}");
}

#[test]
fn no_lookup_starts_when_the_descriptors_cannot_be_prepared() {
    let bench = Bench::start("broken", "http://collector.test:4318/v1/metrics", &[]);
    bench.exporter();
    bench.fault("cloexec:broken", 0);
    let before = bench.request(5_000);
    let after = bench.outcome(&before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    let state = bench.state();
    assert!(state.n("cloexec_failed") >= 1, "{state:?}");
    assert_eq!(state.n("spawns"), 1, "one start was tried: {state:?}");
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
    // A SIGHUP reloads and ends nothing.
    let reloads = bench.state().n("reloads");
    kill(pid, 1);
    bench.wait_state("the exporter reloads", |s| s.n("reloads") > reloads);
    assert!(alive(pid));
    // One thread.
    assert_eq!(
        fs::read_dir(format!("/proc/{pid}/task")).unwrap().count(),
        1
    );
}

// ------------------------------------------------------------------ S2

/// The clone calls of `strace -f -e trace=clone,clone3` output, by PID: the
/// flags of each.
fn clones(text: &str) -> Vec<(i32, String)> {
    text.lines()
        .filter(|line| line.contains("clone(") || line.contains("clone3("))
        .filter_map(|line| {
            let (pid, rest) = line.split_once(' ')?;
            Some((pid.trim().parse().ok()?, rest.to_owned()))
        })
        .collect()
}

/// The PID in the prefix `%b [%p] ` of the first log line with `text`.
fn logged_pid(log: &str, text: &str) -> Option<i32> {
    let line = log.lines().find(|line| line.contains(text))?;
    let start = line.find('[')? + 1;
    let end = start + line[start..].find(']')?;
    line[start..end].parse().ok()
}

/// No process of the server starts a thread while the exporter sends with
/// a TLS error, times out and looks a name up (design 13.2, S2). The
/// positive control: the wait worker starts one thread, and it is found.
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
        s.n("exporter_pid") != 0 && s.n("launcher_pid") != 0
    });
    let exporter = i32::try_from(bench.handoff().n("exporter_pid")).unwrap();
    // A TLS error.
    let before = bench.request(1_500);
    let after = bench.outcome(&before);
    assert_eq!(after.n("last_outcome"), 2, "{after:?}");
    wait_log(&bench.server, "TLS failure");
    // A timeout.
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        hold.url("127.0.0.1", "http")
    ));
    let before = bench.request(1_500);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 2);
    // A lookup with getent, then a request that goes through.
    bench.reload("pg_argus.test_exporter_getent = ''");
    bench.reload(&format!(
        "pg_argus.test_exporter_url = '{}'",
        ok.url("localhost", "http")
    ));
    let before = bench.request(30_000);
    assert_eq!(bench.outcome(&before).n("last_outcome"), 1);
    // The positive control.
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

// ------------------------------------------------------------ io_uring

/// With `io_method = io_uring` every process holds ring descriptors; the
/// child gets none. Needs a server built with liburing.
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
    } = stray_bench("uring", &["io_method = io_uring"], false);
    assert_eq!(
        bench.server.psql("SHOW io_method").as_deref(),
        Ok("io_uring")
    );
    // The exporter has the rings: the control that they exist.
    assert!(
        exporter.iter().any(|(_, t)| t.contains("io_uring")),
        "{exporter:?}"
    );
    only_standard(&child);
    bench.server.assert_no_crash_restart();
}

// ------------------------------------------------------------ core files

fn core_files(dir: &Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

/// An immediate stop sends SIGQUIT to the process group of the exporter,
/// which the lookup child is in. The child's core limit is 0, so no core
/// file is written. Needs `kernel.core_pattern` to be a file in
/// `PG_ARGUS_CORE_DIR`, which only root sets (CI does), and an unlimited
/// core limit for the tests.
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
    ended_within(child, start, Duration::from_secs(5));
    sleep(Duration::from_secs(1));
    let found: Vec<String> = core_files(&cores)
        .into_iter()
        .filter(|f| f.ends_with(&format!(".{child}")))
        .collect();
    assert!(found.is_empty(), "core files of the child: {found:?}");
}

// ------------------------------------------------------------ containers

/// What the container needs: the server's programs, the library of this
/// build, a passwd entry and a resolver that names the sink.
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

    /// Runs a step of the script in a new container that ends with it.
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

    /// Runs postgres as the command of a container, with `--init` or
    /// without, then `step` next to it; stops and removes the container.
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
        Container::docker(&args);
        sleep(Duration::from_secs(3));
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

/// The crash rules of the harness on every server log of the container
/// (`log.*`), and no "untracked child" line (S1, 13.2).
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

/// `name=value` fields of the RESULT lines of `step`.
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

/// Fast, smart and immediate stops while `getent` waits for a name server
/// that never answers: no getent is left and nothing crashed (S3, 13.2).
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
        // S3: after SIGTERM the metrics exporter exits within 1 s. The time
        // is from the shutdown request to the exporter's exit, from the log;
        // an immediate stop logs no exit. The whole stop and the same stop
        // without a lookup are printed: on a loaded disk the stop of the
        // server itself varies by seconds, so they decide nothing here.
        if row["mode"] != "immediate" {
            let ms: u64 = row["exporter_ms"].parse().unwrap();
            assert!(ms < 1_000, "{row:?}");
        }
    }
}

/// A postmaster that is PID 1 adopts orphans, so no lookup starts (9.1).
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

/// Under docker-init, with postgres as its direct child, the postmaster is
/// not PID 1, and an orphaned getent goes to docker-init, not to the
/// postmaster. The exporter is killed with SIGKILL to make the orphan, which
/// restarts the server; the check is only that no "untracked child" line
/// follows.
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
