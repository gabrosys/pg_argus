//! Tests of the lookup process (design section 9.1) with scripts in place of
//! `getent`.
//!
//! Every test holds one lock: the core limit of the process is lowered while
//! a lookup starts, a script must not be open for writing while another test
//! starts a process, and the test process must have no child at the end of
//! each test.
#![cfg(feature = "test-support")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::string_slice,
    reason = "a test reports a failure by panicking"
)]
#![allow(
    clippy::zombie_processes,
    reason = "the code under test reaps the children, and each test checks it"
)]

use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::os::fd::BorrowedFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

mod common;

use argus_core::clock::{Mono, TestClock};
use argus_core::http::client::{Client, ClientOptions, Compression, PostError};
use argus_core::http::endpoint::{Endpoint, Headers, Signal};
use argus_core::http::getent::{Getent, Options, kill_and_reap};
use argus_core::http::lookup::{AddressCache, HostName, Lookup, LookupError};
use argus_core::http::tls::TlsSettings;
use argus_core::http::wait::{Interest, Interrupt, TestWait, Wait, Woken};
use common::{scaled, within};
use rustix::process::{
    Pid, Resource, Rlimit, WaitOptions, getrlimit, setrlimit, test_kill_process, waitpid,
};

const SECOND: Duration = Duration::from_secs(1);
/// A limit that no test reaches.
const LONG: Duration = Duration::from_secs(30);
/// The bound of a lookup's end after a shutdown, best of five runs: 100 ms of
/// reaping, one wait of 10 ms and some room.
const PROMPT: Duration = Duration::from_millis(150);

static LOCK: Mutex<()> = Mutex::new(());

/// The processes whose parent is this process, zombies included.
fn children() -> Vec<i32> {
    let me = std::process::id().to_string();
    let mut found = Vec::new();
    for entry in fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        // pid (name) state ppid ...
        let rest = &stat[stat.rfind(')').unwrap() + 1..];
        if rest.split_ascii_whitespace().nth(1) == Some(me.as_str()) {
            found.push(pid);
        }
    }
    found
}

/// The lock, a directory for scripts, and the check at the end.
struct Bench {
    dir: PathBuf,
    slot: &'static AtomicI32,
    wait: Arc<TestWait>,
    _lock: MutexGuard<'static, ()>,
}

impl Drop for Bench {
    fn drop(&mut self) {
        if !thread::panicking() {
            assert_eq!(children(), Vec::<i32>::new(), "a child is left");
            assert_eq!(self.slot.load(Ordering::SeqCst), 0, "the slot is not empty");
            fs::remove_dir_all(&self.dir).unwrap();
        }
    }
}

fn new_slot() -> &'static AtomicI32 {
    Box::leak(Box::new(AtomicI32::new(0)))
}

fn bench(name: &str) -> Bench {
    let lock = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("transport-{}-{name}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    Bench {
        dir,
        slot: new_slot(),
        wait: Arc::new(TestWait::new().unwrap()),
        _lock: lock,
    }
}

impl Bench {
    fn script(&self, body: &str) -> PathBuf {
        let path = self.dir.join("getent");
        let text = format!(
            "#!/bin/sh\ncd_dir='{}'\n{body}\n",
            self.dir.to_str().unwrap()
        );
        fs::write(&path, text).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn options(&self, executable: PathBuf) -> Options {
        Options {
            executables: vec![executable],
            postmaster_is_init: false,
            env: Vec::new(),
            pid: self.slot,
            before_spawn: Options::new(false, self.slot).before_spawn,
        }
    }

    /// A lookup with `body` as the script of `getent`. The body finds the
    /// directory of the test in `$cd_dir`.
    fn getent(&self, body: &str) -> Getent<Arc<TestWait>> {
        Getent::new(self.wait.clone(), self.options(self.script(body)))
    }

    fn slot(&self) -> i32 {
        self.slot.load(Ordering::SeqCst)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.file(name)).unwrap()
    }

    fn run(&self, body: &str, limit: Duration) -> Result<Vec<IpAddr>, LookupError> {
        self.lookup(&self.getent(body), limit)
    }

    fn lookup(
        &self,
        g: &Getent<Arc<TestWait>>,
        limit: Duration,
    ) -> Result<Vec<IpAddr>, LookupError> {
        self.timed(g, limit).0
    }

    /// A lookup and how long it took. A test that measures makes its `Getent`
    /// first and does not count it: writing the script can take seconds on a
    /// busy disk.
    fn timed(
        &self,
        g: &Getent<Arc<TestWait>>,
        limit: Duration,
    ) -> (Result<Vec<IpAddr>, LookupError>, Duration) {
        let t = Instant::now();
        let r = g.lookup(&host(), limit);
        let took = t.elapsed();
        assert_eq!(self.slot(), 0);
        assert_eq!(children(), Vec::<i32>::new());
        (r, took)
    }
}

fn host() -> HostName {
    HostName::parse("collector.example").unwrap()
}

fn ips(list: &[&str]) -> Vec<IpAddr> {
    list.iter().map(|s| s.parse().unwrap()).collect()
}

fn failed(r: Result<Vec<IpAddr>, LookupError>) -> String {
    match r {
        Err(LookupError::Failed(why)) => why,
        other => panic!("expected Failed, got {other:?}"),
    }
}

fn unavailable(r: Result<Vec<IpAddr>, LookupError>) -> String {
    match r {
        Err(LookupError::Unavailable(why)) => why,
        other => panic!("expected Unavailable, got {other:?}"),
    }
}

/// Waits until `ok`, at most [`LONG`]: what it waits for can need the disk.
fn until(what: &str, ok: impl Fn() -> bool) {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < scaled(LONG), "no {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn exists(pid: i32) -> bool {
    test_kill_process(Pid::from_raw(pid).unwrap()).is_ok()
}

/// A child of the test that ignores SIGTERM and lives for a minute.
fn sleeper() -> Child {
    Command::new("/bin/sleep")
        .arg("60")
        .stdin(Stdio::null())
        .spawn()
        .unwrap()
}

fn raw(c: &Child) -> i32 {
    Pid::from_child(c).as_raw_nonzero().get()
}

const ONE: &str = "echo '192.0.2.1       STREAM collector.example'";

// ---- answers ----

#[test]
fn several_addresses() {
    let b = bench("several");
    let r = b.run(
        "cat <<END\n\
         2001:db8::1     STREAM collector.example\n\
         2001:db8::1     DGRAM\n\
         2001:db8::1     RAW\n\
         192.0.2.1       STREAM\n\
         192.0.2.1       DGRAM\n\
         192.0.2.1       RAW\n\
         192.0.2.2       STREAM\n\
         END",
        LONG,
    );
    assert_eq!(r.unwrap(), ips(&["2001:db8::1", "192.0.2.1", "192.0.2.2"]));
}

#[test]
fn real_getent_answers_for_localhost() {
    let b = bench("real");
    let options = Options {
        env: Vec::new(),
        ..Options::new(false, b.slot)
    };
    let g = Getent::new(b.wait.clone(), options);
    let r = g
        .lookup(&HostName::parse("localhost").unwrap(), LONG)
        .unwrap();
    assert!(r.iter().all(IpAddr::is_loopback), "{r:?}");
}

#[test]
fn arguments_are_the_database_and_the_host() {
    let b = bench("arguments");
    b.run(
        &format!("for a in \"$@\"; do echo \"[$a]\"; done > \"$cd_dir/args\"\n{ONE}"),
        LONG,
    )
    .unwrap();
    assert_eq!(b.read("args"), "[ahosts]\n[collector.example]\n");
}

#[test]
fn exit_2_is_not_found_also_with_output() {
    let b = bench("exit2");
    assert_eq!(b.run("exit 2", LONG), Err(LookupError::NotFound));
    assert_eq!(
        b.run(&format!("{ONE}\nexit 2"), LONG),
        Err(LookupError::NotFound)
    );
    // glibc's getent exits with 2 for EAI_AGAIN too.
    let text = b.run("exit 2", LONG).unwrap_err().to_string();
    assert!(text.contains("not found"), "{text}");
    assert!(text.contains("no answer from the name server"), "{text}");
}

#[test]
fn other_exit_codes_fail() {
    let b = bench("exit1");
    for code in [1, 3, 13, 127, 255] {
        let why = failed(b.run(&format!("{ONE}\nexit {code}"), LONG));
        assert!(why.contains(&code.to_string()), "{why}");
    }
}

#[test]
fn exit_0_without_an_address_fails() {
    let b = bench("empty");
    for body in ["exit 0", "echo garbage", "printf '192.0.2.1'"] {
        failed(b.run(body, LONG));
    }
}

#[test]
fn partial_line_at_end_of_file_is_skipped() {
    let b = bench("partial");
    let r = b.run(
        "printf '192.0.2.1 STREAM x\\n192.0.2.2 STR'; sleep 0.1; exit 0",
        LONG,
    );
    assert_eq!(r.unwrap(), ips(&["192.0.2.1"]));
}

#[test]
fn slow_pieces_are_joined() {
    let b = bench("pieces");
    let r = b.run(
        "printf 192.0.; sleep 0.1; printf '2.1 STR'; sleep 0.1; echo EAM",
        LONG,
    );
    assert_eq!(r.unwrap(), ips(&["192.0.2.1"]));
}

#[test]
fn killed_after_a_full_answer_fails() {
    let b = bench("killed");
    for (signal, number) in [("KILL", "9"), ("TERM", "15"), ("QUIT", "3")] {
        let why = failed(b.run(&format!("{ONE}\nkill -{signal} $$\nsleep 60"), LONG));
        assert!(why.contains(number), "{why}");
    }
}

#[test]
fn full_answer_then_silence_times_out() {
    let b = bench("answer-silent");
    assert_eq!(
        b.run(&format!("{ONE}\nexec sleep 60"), Duration::from_millis(200)),
        Err(LookupError::Timeout)
    );
}

// ---- the limit ----

/// Runs `body`, which never ends, and checks that the lookup ends with a
/// timeout at `limit`, not before and, in the best of five runs, within
/// 150 ms of it.
fn times_out(b: &Bench, body: &str) {
    let limit = Duration::from_millis(200);
    let mut best = Duration::MAX;
    let g = b.getent(body);
    for _ in 0..5 {
        let (r, took) = b.timed(&g, limit);
        assert_eq!(r, Err(LookupError::Timeout));
        assert!(took >= limit, "{took:?}");
        assert!(took < limit + within(SECOND), "{took:?}");
        best = best.min(took);
    }
    println!("best of five: {best:?} for a limit of {limit:?}");
    assert!(best < limit + within(PROMPT), "best {best:?}");
}

#[test]
fn silent_child_is_killed_at_the_limit() {
    times_out(&bench("silent"), "exec sleep 60");
}

#[test]
fn child_that_ignores_sigterm_is_killed_at_the_limit() {
    times_out(
        &bench("sigterm"),
        "trap '' TERM INT HUP QUIT\nexec sleep 60",
    );
}

#[test]
fn closed_output_does_not_mean_exit() {
    times_out(
        &bench("closed"),
        &format!("{ONE}\nexec 1>&-\nexec sleep 60"),
    );
}

#[test]
fn child_that_exits_some_time_after_closing_its_output_succeeds() {
    let b = bench("closed-exit");
    let g = b.getent(&format!("{ONE}\nexec 1>&-\nsleep 0.15"));
    let (r, took) = b.timed(&g, LONG);
    assert_eq!(r.unwrap(), ips(&["192.0.2.1"]));
    assert!(took >= Duration::from_millis(150), "{took:?}");
}

#[test]
fn a_child_that_writes_all_the_time_is_killed_at_the_limit() {
    times_out(
        &bench("trickle"),
        "trap '' PIPE\nwhile :; do echo x || exit 1; sleep 0.01; done",
    );
}

#[test]
fn zero_limit_starts_nothing() {
    let b = bench("zero");
    let r = b.run(&format!(": > \"$cd_dir/started\"\n{ONE}"), Duration::ZERO);
    assert_eq!(r, Err(LookupError::Timeout));
    assert!(!b.file("started").exists());
}

/// How often `counted` ran.
static PREPARED: AtomicI32 = AtomicI32::new(0);

fn counted() -> Result<(), String> {
    PREPARED.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

fn refused() -> Result<(), String> {
    Err("the descriptors could not be prepared".to_owned())
}

#[test]
fn the_preparation_runs_before_each_start() {
    let b = bench("prepare");
    let before = PREPARED.load(Ordering::SeqCst);
    let options = Options {
        before_spawn: counted,
        ..b.options(b.script(&format!(": > \"$cd_dir/started\"\n{ONE}")))
    };
    let g = Getent::new(b.wait.clone(), options);
    b.lookup(&g, LONG).unwrap();
    b.lookup(&g, LONG).unwrap();
    assert_eq!(PREPARED.load(Ordering::SeqCst) - before, 2);
    // A start that is refused earlier does not prepare.
    assert_eq!(b.lookup(&g, Duration::ZERO), Err(LookupError::Timeout));
    assert_eq!(PREPARED.load(Ordering::SeqCst) - before, 2);
}

#[test]
fn a_failed_preparation_starts_no_process() {
    let b = bench("refused");
    let options = Options {
        before_spawn: refused,
        ..b.options(b.script(&format!(": > \"$cd_dir/started\"\n{ONE}")))
    };
    let g = Getent::new(b.wait.clone(), options);
    assert_eq!(
        b.lookup(&g, LONG),
        Err(LookupError::Failed(
            "the descriptors could not be prepared".to_owned()
        ))
    );
    assert!(!b.file("started").exists());
    assert_eq!(b.slot(), 0);
}

#[test]
fn options_prepare_nothing_by_default() {
    let b = bench("default");
    assert_eq!((Options::new(false, b.slot).before_spawn)(), Ok(()));
}

#[test]
fn an_endless_limit_does_not_overflow() {
    let b = bench("endless");
    assert!(b.run(ONE, Duration::MAX).is_ok());
}

// ---- the size of the output ----

#[test]
fn output_of_64_kib_is_accepted_and_one_byte_more_is_not() {
    let b = bench("size");
    let body = |n: usize| {
        format!("printf '192.0.2.1 STREAM x\\n'\nhead -c {n} /dev/zero | tr '\\0' '\\n'")
    };
    let first = "192.0.2.1 STREAM x\n".len();
    assert_eq!(
        b.run(&body(65536 - first), LONG).unwrap(),
        ips(&["192.0.2.1"])
    );
    let why = failed(b.run(&body(65536 - first + 1), LONG));
    assert!(why.contains("64 KiB"), "{why}");
}

#[test]
fn flood_is_killed_at_once() {
    let b = bench("flood");
    for body in [
        "head -c 66560 /dev/zero\nexec sleep 60",
        "exec head -c 10485760 /dev/zero",
        "exec cat /dev/zero",
    ] {
        let mut best = Duration::MAX;
        let g = b.getent(body);
        for _ in 0..5 {
            let (r, took) = b.timed(&g, LONG);
            let why = failed(r);
            assert!(why.contains("64 KiB"), "{why}");
            assert!(took < within(SECOND), "{took:?}");
            best = best.min(took);
        }
        println!("best of five: {best:?} for {body:?}");
        assert!(best < within(PROMPT), "{best:?}");
    }
}

// ---- shutdown ----

/// The time from a shutdown request to the end of the lookup, best of five.
/// The script creates `ready`, and the request comes 50 ms later.
fn shutdown_during(name: &str, body: &str) {
    let mut best = Duration::MAX;
    for i in 0..5 {
        let b = bench(&format!("{name}-{i}"));
        let g = b.getent(body);
        let wait = b.wait.clone();
        let ready = b.file("ready");
        let h = thread::spawn(move || {
            until("ready", || ready.exists());
            thread::sleep(Duration::from_millis(50));
            let at = Instant::now();
            wait.request_shutdown();
            at
        });
        let r = g.lookup(&host(), LONG);
        let back = Instant::now();
        let took = back.duration_since(h.join().unwrap());
        assert_eq!(r, Err(LookupError::Shutdown));
        assert_eq!(b.slot(), 0);
        assert!(took < within(SECOND), "{took:?}");
        best = best.min(took);
    }
    println!("best of five: {best:?}");
    assert!(best < within(PROMPT), "best {best:?}");
}

#[test]
fn shutdown_during_the_read_ends_the_lookup() {
    shutdown_during(
        "shutdown-read",
        &format!("trap '' TERM\n{ONE}\n: > \"$cd_dir/ready\"\nexec sleep 60"),
    );
}

#[test]
fn shutdown_during_the_wait_after_end_of_file_ends_the_lookup() {
    shutdown_during(
        "shutdown-eof",
        &format!("trap '' TERM\n{ONE}\nexec 1>&-\n: > \"$cd_dir/ready\"\nexec sleep 60"),
    );
}

#[test]
fn no_lookup_starts_after_a_shutdown() {
    let b = bench("after-shutdown");
    b.wait.request_shutdown();
    let r = b.run(&format!(": > \"$cd_dir/started\"\n{ONE}"), LONG);
    assert_eq!(r, Err(LookupError::Shutdown));
    assert!(!b.file("started").exists());
}

#[test]
fn wakes_without_a_shutdown_do_not_end_the_lookup() {
    let b = bench("wakes");
    let g = b.getent(&format!("sleep 0.15\n{ONE}\nexec 1>&-\nsleep 0.15"));
    let wait = b.wait.clone();
    let h = thread::spawn(move || {
        for _ in 0..30 {
            wait.wake();
            thread::sleep(Duration::from_millis(10));
        }
    });
    let r = b.lookup(&g, LONG);
    h.join().unwrap();
    assert_eq!(r.unwrap(), ips(&["192.0.2.1"]));
    assert!(b.wait.wakes() > 0);
}

// ---- the PID slot and the unreaped child ----

#[test]
fn slot_holds_the_child_while_it_runs() {
    let b = bench("slot");
    let g = b.getent(&format!("echo $$ > \"$cd_dir/pid\"\nsleep 0.1\n{ONE}"));
    let slot = b.slot;
    let me = thread::spawn(move || {
        until("pid", || slot.load(Ordering::SeqCst) != 0);
        slot.load(Ordering::SeqCst)
    });
    b.lookup(&g, LONG).unwrap();
    let pid = b.read("pid").trim().parse::<i32>().unwrap();
    assert_eq!(me.join().unwrap(), pid);
}

#[test]
fn an_unreaped_child_refuses_the_next_lookup_and_is_reaped_later() {
    let b = bench("unreaped");
    let g = b.getent(&format!(": > \"$cd_dir/started\"\n{ONE}"));
    let mut left = sleeper();
    let pid = raw(&left);
    b.slot.store(pid, Ordering::SeqCst);
    // It runs, so this lookup is refused; it is killed again.
    failed(g.lookup(&host(), LONG));
    assert_eq!(b.slot(), pid);
    assert!(!b.file("started").exists());
    until("zombie", || {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| s.contains(") Z "))
    });
    assert_eq!(g.lookup(&host(), LONG).unwrap(), ips(&["192.0.2.1"]));
    assert_eq!(b.slot(), 0);
    assert!(left.try_wait().is_err(), "reaped by the lookup");
}

#[test]
fn postmaster_as_init_refuses_before_any_spawn() {
    let b = bench("init");
    let mut options = b.options(b.script(&format!(": > \"$cd_dir/started\"\n{ONE}")));
    options.postmaster_is_init = true;
    let g = Getent::new(b.wait.clone(), options);
    let why = unavailable(g.lookup(&host(), LONG));
    assert!(why.contains("PID 1"), "{why}");
    // Also with a child that is not reaped.
    let mut left = sleeper();
    b.slot.store(raw(&left), Ordering::SeqCst);
    unavailable(g.lookup(&host(), LONG));
    assert!(!b.file("started").exists());
    b.slot.store(0, Ordering::SeqCst);
    left.kill().unwrap();
    left.wait().unwrap();
}

#[test]
fn a_second_lookup_at_the_same_time_is_refused() {
    let b = bench("second");
    // The script outlasts the bound below, which is scaled too.
    let nap = scaled(Duration::from_millis(300)).as_secs_f64();
    let g = Arc::new(b.getent(&format!(": > \"$cd_dir/ready\"\nsleep {nap}\n{ONE}")));
    let g2 = g.clone();
    let h = thread::spawn(move || g2.lookup(&host(), LONG));
    let ready = b.file("ready");
    until("ready", || ready.exists());
    let t = Instant::now();
    failed(g.lookup(&host(), LONG));
    assert!(t.elapsed() < within(Duration::from_millis(250)));
    assert!(h.join().unwrap().is_ok());
}

#[test]
fn a_slot_that_holds_no_child_is_cleared() {
    let b = bench("bad-slot");
    let mut gone = sleeper();
    let pid = raw(&gone);
    gone.kill().unwrap();
    gone.wait().unwrap();
    for value in [1, -1, -pid, i32::MIN, pid] {
        b.slot.store(value, Ordering::SeqCst);
        assert!(b.run(ONE, LONG).is_ok(), "{value}");
    }
}

#[test]
fn drop_kills_and_does_not_block() {
    let b = bench("drop");
    let g = b.getent(ONE);
    let left = sleeper();
    let pid = raw(&left);
    b.slot.store(pid, Ordering::SeqCst);
    let t = Instant::now();
    drop(g);
    assert!(t.elapsed() < within(Duration::from_millis(100)));
    let dead = Pid::from_raw(pid).unwrap();
    // Killed; either reaped by the one try or still to reap.
    if b.slot() != 0 {
        let (_, status) = waitpid(Some(dead), WaitOptions::empty()).unwrap().unwrap();
        assert_eq!(status.terminating_signal(), Some(9));
        b.slot.store(0, Ordering::SeqCst);
    }
}

// ---- a wait that fails ----

#[derive(Debug)]
struct Broken {
    panics: bool,
}

impl Wait for Broken {
    fn wait(
        &self,
        _: Option<BorrowedFd<'_>>,
        _: Interest,
        _: Duration,
        _: Interrupt,
    ) -> io::Result<Woken> {
        assert!(!self.panics, "wait panics");
        Err(io::Error::other("wait is broken"))
    }

    fn shutdown_requested(&self) -> bool {
        false
    }
}

/// The child is killed at least, whether or not it was reaped already.
fn finish(b: &Bench) {
    kill_and_reap(b.slot, SECOND);
    assert_eq!(b.slot(), 0);
    assert_eq!(children(), Vec::<i32>::new());
}

#[test]
fn a_wait_that_fails_kills_the_child() {
    let b = bench("broken");
    let g = Getent::new(
        Broken { panics: false },
        b.options(b.script("exec sleep 60")),
    );
    let t = Instant::now();
    let why = failed(g.lookup(&host(), LONG));
    assert!(why.contains("wait is broken"), "{why}");
    assert!(t.elapsed() < within(SECOND));
    let pid = b.slot();
    if pid != 0 {
        until("death", || {
            fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| s.contains(") Z "))
        });
    }
    finish(&b);
}

#[test]
fn a_wait_that_panics_kills_the_child() {
    let b = bench("panic");
    let g = Getent::new(
        Broken { panics: true },
        b.options(b.script("exec sleep 60")),
    );
    let r = catch_unwind(AssertUnwindSafe(|| g.lookup(&host(), LONG)));
    assert!(r.is_err());
    let pid = b.slot();
    if pid != 0 {
        until("death", || {
            fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| s.contains(") Z "))
        });
    }
    finish(&b);
    // The next lookup runs.
    failed(
        catch_unwind(AssertUnwindSafe(|| g.lookup(&host(), LONG)))
            .unwrap_or_else(|_| Err(LookupError::Failed("panicked again".to_owned()))),
    );
    finish(&b);
}

#[derive(Debug)]
struct AlwaysReady;

impl Wait for AlwaysReady {
    fn wait(
        &self,
        _: Option<BorrowedFd<'_>>,
        _: Interest,
        _: Duration,
        _: Interrupt,
    ) -> io::Result<Woken> {
        Ok(Woken::Ready)
    }

    fn shutdown_requested(&self) -> bool {
        false
    }
}

#[test]
fn a_pipe_that_is_always_ready_does_not_pass_the_limit() {
    let b = bench("always-ready");
    let g = Getent::new(AlwaysReady, b.options(b.script("exec sleep 60")));
    let t = Instant::now();
    let r = g.lookup(&host(), Duration::from_millis(200));
    assert_eq!(r, Err(LookupError::Timeout));
    assert!(t.elapsed() < Duration::from_millis(200) + within(SECOND));
    finish(&b);
}

// ---- the executable ----

#[test]
fn the_first_existing_executable_is_used() {
    let b = bench("first");
    let mut options = b.options(b.file("missing"));
    options.executables.push(b.script(ONE));
    options.executables.push(PathBuf::from("/bin/false"));
    let g = Getent::new(b.wait.clone(), options);
    assert!(g.lookup(&host(), LONG).is_ok());
}

#[test]
fn no_executable_is_unavailable() {
    let b = bench("none");
    let mut options = b.options(b.file("missing"));
    // A directory is no executable, and a path that is not absolute is not
    // used: the program would be searched for, and std would fork.
    options.executables.push(b.dir.clone());
    options.executables.push(PathBuf::from("getent"));
    let g = Getent::new(b.wait.clone(), options.clone());
    unavailable(g.lookup(&host(), LONG));
    options.executables.clear();
    let g = Getent::new(b.wait.clone(), options);
    unavailable(g.lookup(&host(), LONG));
}

#[test]
fn a_program_that_cannot_run_fails() {
    let b = bench("noexec");
    let path = b.script(ONE);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    let g = Getent::new(b.wait.clone(), b.options(path));
    failed(g.lookup(&host(), LONG));
    assert_eq!(b.slot(), 0);
    // Executable, and neither a binary nor a script: no shell runs it.
    let path = b.file("plain");
    fs::write(&path, ONE).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    let g = Getent::new(b.wait.clone(), b.options(path));
    failed(g.lookup(&host(), LONG));
    assert_eq!(b.slot(), 0);
    // The interpreter is missing.
    let path = b.file("interpreter");
    fs::write(&path, "#!/nonexistent/sh\n").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    let g = Getent::new(b.wait.clone(), b.options(path));
    failed(g.lookup(&host(), LONG));
    assert_eq!(b.slot(), 0);
}

#[test]
fn defaults() {
    let b = bench("defaults");
    let o = Options::new(true, b.slot);
    assert_eq!(
        o.executables,
        [Path::new("/usr/bin/getent"), Path::new("/bin/getent")]
    );
    assert!(o.postmaster_is_init);
    // Only the variables of the resolver are kept.
    let here: Vec<(OsString, OsString)> = std::env::vars_os()
        .filter(|(k, _)| k == "RES_OPTIONS" || k == "LOCALDOMAIN")
        .collect();
    assert_eq!(o.env, here);
}

// ---- the environment of the child ----

fn environment(env: &[(&str, &str)]) -> Vec<String> {
    let b = bench("environment");
    let mut options = b.options(b.script(&format!(
        "tr '\\0' '\\n' < /proc/$$/environ > \"$cd_dir/env\"\npwd > \"$cd_dir/pwd\"\n{ONE}"
    )));
    options.env = env
        .iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)))
        .collect();
    let g = Getent::new(b.wait.clone(), options);
    g.lookup(&host(), LONG).unwrap();
    // The working directory is the server's own.
    let here = std::env::current_dir().unwrap();
    assert_eq!(b.read("pwd").trim_end(), here.to_str().unwrap());
    let mut lines: Vec<String> = b.read("env").lines().map(str::to_owned).collect();
    lines.sort();
    lines
}

#[test]
fn environment_is_two_variables() {
    assert_eq!(environment(&[]), ["RES_OPTIONS=timeout:1 attempts:2"]);
    assert_eq!(
        environment(&[
            ("PATH", "/nonexistent"),
            ("LD_PRELOAD", "/nonexistent.so"),
            ("LOCALDOMAIN", "a.example b.example"),
            ("HOSTALIASES", "/etc/passwd"),
        ]),
        [
            "LOCALDOMAIN=a.example b.example",
            "RES_OPTIONS=timeout:1 attempts:2"
        ]
    );
    assert_eq!(
        environment(&[("RES_OPTIONS", "edns0 timeout:2")]),
        ["RES_OPTIONS=edns0 timeout:2"]
    );
    // Set and empty is set; of two values, the first counts, as in getenv.
    assert_eq!(
        environment(&[("RES_OPTIONS", ""), ("RES_OPTIONS", "rotate")]),
        ["RES_OPTIONS="]
    );
}

/// `RES_OPTIONS` and `LOCALDOMAIN` of this process reach the child, and no
/// other variable of it does.
#[test]
fn the_resolver_variables_of_this_process_reach_the_child() {
    const NAME: &str = "the_resolver_variables_of_this_process_reach_the_child";
    const FLAG: &str = "ARGUS_TEST_RESOLVER_VARIABLES";
    if std::env::var_os(FLAG).is_none() {
        // The other tests look at the children of this process.
        let _b = bench("resolver-variables-parent");
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--nocapture"])
            .env(FLAG, "1")
            .env("RES_OPTIONS", "timeout:3 rotate")
            .env("LOCALDOMAIN", "a.example b.example")
            .env("PGPASSWORD", "hunter2")
            .env("HOSTALIASES", "/nonexistent")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains("1 passed"), "{out:?}");
        return;
    }
    let b = bench("resolver-variables");
    let script = b.script(&format!(
        "tr '\\0' '\\n' < /proc/$$/environ > \"$cd_dir/env\"\n{ONE}"
    ));
    let options = Options {
        executables: vec![script],
        ..Options::new(false, b.slot)
    };
    let g = Getent::new(b.wait.clone(), options);
    b.lookup(&g, LONG).unwrap();
    let mut lines: Vec<String> = b.read("env").lines().map(str::to_owned).collect();
    lines.sort();
    assert_eq!(
        lines,
        [
            "LOCALDOMAIN=a.example b.example",
            "RES_OPTIONS=timeout:3 rotate"
        ]
    );
}

// ---- the lookup and the HTTP client together ----

/// A server on 127.0.0.1 that answers each request with a 200. It ends with
/// its connections.
fn collector(connections: usize) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for _ in 0..connections {
            let (mut s, _) = listener.accept().unwrap();
            s.set_read_timeout(Some(LONG)).unwrap();
            let mut data = Vec::new();
            let mut buf = [0_u8; 4096];
            loop {
                let n = s.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
                if data.ends_with(b"the body") {
                    data.clear();
                    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .unwrap();
                }
            }
        }
    });
    (port, handle)
}

/// A wait that a lookup asked for.
#[derive(Debug, Clone, Copy)]
struct Asked {
    /// For output of the child, not for its end.
    output: bool,
    timeout: Duration,
}

/// A [`TestWait`] that keeps what it was asked for.
#[derive(Debug)]
struct Recorded {
    wait: Arc<TestWait>,
    asked: Mutex<Vec<Asked>>,
}

impl Recorded {
    fn new(wait: &Arc<TestWait>) -> Self {
        Self {
            wait: wait.clone(),
            asked: Mutex::default(),
        }
    }

    fn asked(&self) -> Vec<Asked> {
        self.asked.lock().unwrap().clone()
    }
}

impl Wait for Recorded {
    fn wait(
        &self,
        fd: Option<BorrowedFd<'_>>,
        interest: Interest,
        timeout: Duration,
        mode: Interrupt,
    ) -> io::Result<Woken> {
        self.asked.lock().unwrap().push(Asked {
            output: fd.is_some(),
            timeout,
        });
        self.wait.wait(fd, interest, timeout, mode)
    }

    fn shutdown_requested(&self) -> bool {
        self.wait.shutdown_requested()
    }
}

/// The client of an exporter, on a lookup of this file.
struct Exporter {
    client: Client,
    clock: Arc<TestClock>,
    cache: Arc<AddressCache>,
}

impl Bench {
    fn exporter(&self, getent: impl Lookup, url: &str, otlp_timeout: Duration) -> Exporter {
        let clock = Arc::new(TestClock::new(Mono::from_nanos(1_000_000_000_000)));
        let cache = Arc::new(AddressCache::new(
            getent,
            clock.clone(),
            self.wait.clone(),
            otlp_timeout,
        ));
        Exporter {
            client: self.client(cache.clone(), url, otlp_timeout),
            clock,
            cache,
        }
    }

    fn client(&self, cache: Arc<AddressCache>, url: &str, otlp_timeout: Duration) -> Client {
        let options = ClientOptions {
            endpoint: Endpoint::full(url).unwrap(),
            signal: Signal::Metrics,
            compression: Compression::None,
            tls: TlsSettings::default(),
            otlp_timeout,
            version: "0",
        };
        Client::new(options, self.wait.clone(), cache).unwrap()
    }

    /// The lookups that a script which calls `echo >> "$cd_dir/runs"` made.
    fn runs(&self) -> usize {
        fs::read_to_string(self.file("runs")).map_or(0, |t| t.lines().count())
    }
}

impl Exporter {
    fn post(&self, timeout: Duration) -> Result<u16, PostError> {
        let r = self.client.post(
            &Headers::default(),
            &self.client.prepare(b"the body"),
            timeout,
            Interrupt::OnShutdown,
        );
        r.map(|r| r.status)
    }
}

const LOOPBACK: &str = "echo >> \"$cd_dir/runs\"\necho '127.0.0.1       STREAM x'";

#[test]
fn a_post_runs_the_lookup_and_connects_to_its_answer() {
    let b = bench("post");
    let (port, h) = collector(1);
    let url = format!("http://collector.example:{port}/v1/metrics");
    let e = b.exporter(b.getent(LOOPBACK), &url, LONG);
    for _ in 0..3 {
        assert_eq!(e.post(LONG), Ok(200));
    }
    assert_eq!(b.runs(), 1);
    // The answer is good for a minute, its last instant included.
    e.clock.advance(Duration::from_secs(60));
    assert_eq!(e.post(LONG), Ok(200));
    assert_eq!(b.runs(), 1);
    // After it the name is looked up again; the connection is kept.
    e.clock.advance(Duration::from_nanos(1));
    assert_eq!(e.post(LONG), Ok(200));
    assert_eq!(b.runs(), 2);
    drop(e);
    h.join().unwrap();
}

#[test]
fn a_post_to_localhost_works_with_the_real_getent() {
    let b = bench("post-real");
    let (port, h) = collector(1);
    let options = Options {
        env: Vec::new(),
        ..Options::new(false, b.slot)
    };
    let url = format!("http://localhost:{port}/v1/metrics");
    let e = b.exporter(Getent::new(b.wait.clone(), options), &url, LONG);
    assert_eq!(e.post(LONG), Ok(200));
    drop(e);
    h.join().unwrap();
}

#[test]
fn a_post_whose_lookup_hangs_ends_at_its_timeout() {
    let b = bench("post-hang");
    let wait = Arc::new(Recorded::new(&b.wait));
    let g = Getent::new(wait.clone(), b.options(b.script("exec sleep 60")));
    let e = b.exporter(g, "http://collector.example:9/v1/metrics", LONG);
    let timeout = scaled(Duration::from_millis(300));
    let t = Instant::now();
    let r = e.post(timeout);
    assert!(matches!(r, Err(PostError::Timeout(_))), "{r:?}");
    let took = t.elapsed();
    assert!(
        took >= timeout && took < timeout + within(SECOND),
        "{took:?}"
    );
    // At any speed: no wait is asked to go beyond the timeout, and those for
    // the output of the child, after each of which the time left is less, are
    // the ones that use it up.
    let asked = wait.asked();
    assert!(asked.iter().any(|a| a.output), "{asked:?}");
    assert!(asked.iter().all(|a| a.timeout <= timeout), "{asked:?}");
    assert_eq!(children(), Vec::<i32>::new());
}

#[test]
fn a_post_whose_lookup_fails_starts_no_other_for_10_s() {
    let b = bench("post-fails");
    let g = b.getent("echo >> \"$cd_dir/runs\"\nexit 2");
    let e = b.exporter(g, "http://collector.example:9/v1/metrics", LONG);
    for _ in 0..3 {
        let r = e.post(LONG);
        assert!(matches!(r, Err(PostError::Lookup(_))), "{r:?}");
    }
    assert_eq!(b.runs(), 1);
    e.clock.advance(Duration::from_millis(10_001));
    assert!(matches!(e.post(LONG), Err(PostError::Lookup(_))));
    assert_eq!(b.runs(), 2);
}

#[test]
fn a_post_whose_lookup_hangs_uses_the_previous_address_after_a_quarter() {
    let b = bench("post-quarter");
    let (port, h) = collector(2);
    let g = b.getent(&format!(
        "if [ -e \"$cd_dir/hang\" ]; then echo >> \"$cd_dir/runs\"; exec sleep 60; fi\n{LOOPBACK}"
    ));
    let url = format!("http://collector.example:{port}/v1/metrics");
    let otlp_timeout = scaled(Duration::from_secs(4));
    let e = b.exporter(g, &url, otlp_timeout);
    assert_eq!(e.post(otlp_timeout), Ok(200));
    fs::write(b.file("hang"), "").unwrap();
    // Another client with the same cache has no connection to use again.
    e.clock.advance(Duration::from_secs(61));
    drop(e.client);
    let client = b.client(e.cache.clone(), &url, otlp_timeout);
    let e = Exporter { client, ..e };
    let t = Instant::now();
    assert_eq!(e.post(otlp_timeout), Ok(200));
    let took = t.elapsed();
    assert!(took >= otlp_timeout / 4, "{took:?}");
    assert!(took < otlp_timeout / 4 + within(SECOND), "{took:?}");
    assert_eq!(b.runs(), 2);
    drop(e);
    h.join().unwrap();
}

#[test]
fn a_shutdown_ends_a_post_in_its_lookup() {
    // In the wait for the output of the child, and in the one for its end.
    for (name, script, output) in [
        ("output", "exec sleep 60", true),
        ("end", "exec >&-\nexec sleep 60", false),
    ] {
        let mut best = Duration::MAX;
        for i in 0..5 {
            let b = bench(&format!("post-shutdown-{name}-{i}"));
            let recorded = Arc::new(Recorded::new(&b.wait));
            let g = Getent::new(recorded.clone(), b.options(b.script(script)));
            let e = b.exporter(g, "http://collector.example:9/v1/metrics", LONG);
            let wait = b.wait.clone();
            let h = thread::spawn(move || {
                until("wait", || {
                    recorded.asked().iter().any(|a| a.output == output)
                });
                let at = Instant::now();
                wait.request_shutdown();
                (at, recorded.asked().len(), recorded)
            });
            assert_eq!(e.post(LONG), Err(PostError::Shutdown), "{name}");
            let back = Instant::now();
            let (at, before, recorded) = h.join().unwrap();
            let took = back.saturating_duration_since(at);
            assert!(took < within(SECOND), "{name}: {took:?}");
            best = best.min(took);
            // At any speed: none of the waits from then on, the one that the
            // shutdown ended aside, is asked for more than the reaping.
            let asked = recorded.asked();
            let later: Duration = asked[before..].iter().map(|a| a.timeout).sum();
            assert!(later <= Duration::from_millis(110), "{name}: {asked:?}");
            assert_eq!(children(), Vec::<i32>::new());
        }
        println!("best of five: {best:?} in the wait for the {name}");
        assert!(best < within(PROMPT), "{name}: best {best:?}");
    }
}

// ---- process-wide state, in a process of its own ----

/// Runs the body of test `name` in a process of its own without any
/// descriptor above 2, and fails when that fails. The test calls this first
/// and returns when it gives true.
fn in_own_process(name: &str) -> bool {
    const FLAG: &str = "ARGUS_TEST_OWN_PROCESS";
    if std::env::var_os(FLAG).is_some() {
        return false;
    }
    let b = bench(&format!("own-{name}"));
    let close = "for f in /proc/$$/fd/*; do n=${f##*/}; \
                 if (( n > 2 )); then eval \"exec $n>&-\"; fi; done; exec \"$@\"";
    let out = Command::new("/bin/bash")
        .args(["-c", close, "bash"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(FLAG, "1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{text}");
    assert!(text.contains("1 passed"), "{text}");
    drop(b);
    true
}

#[test]
fn child_has_no_descriptor_above_2() {
    if in_own_process("child_has_no_descriptor_above_2") {
        return;
    }
    let b = bench("descriptors");
    // Descriptors of the parent that a child must not see.
    let _file = fs::File::open("/etc/passwd").unwrap();
    let _pipe = io::pipe().unwrap();
    // `exec` leaves the script's own descriptor behind; `ls` opens one, the
    // lowest free, for the directory it lists.
    b.run(
        &format!(
            "out=$(readlink /proc/$$/fd/1)\necho \"$out\" > \"$cd_dir/stdout\"\n{ONE}\n\
             exec ls -l /proc/self/fd > \"$cd_dir/ls\""
        ),
        LONG,
    )
    .unwrap();
    assert!(b.read("stdout").starts_with("pipe:"));
    let text = b.read("ls");
    let fds: Vec<(i32, &str)> = text
        .lines()
        .filter_map(|l| {
            let (left, to) = l.split_once(" -> ")?;
            Some((left.rsplit(' ').next()?.parse().ok()?, to))
        })
        .collect();
    assert_eq!(fds.len(), 4, "{text}");
    assert_eq!(fds[0], (0, "/dev/null"));
    assert_eq!(fds[1].0, 1);
    assert_eq!(fds[2], (2, "/dev/null"));
    assert_eq!(fds[3].0, 3);
    assert!(fds[3].1.ends_with("/fd"), "{text}");
}

fn core_soft() -> Option<u64> {
    getrlimit(Resource::Core).current
}

#[test]
fn core_limit_is_zero_in_the_child_and_unchanged_in_the_parent() {
    if in_own_process("core_limit_is_zero_in_the_child_and_unchanged_in_the_parent") {
        return;
    }
    let b = bench("core");
    let hard = getrlimit(Resource::Core).maximum;
    // A soft limit between 0 and the hard limit, and then the hard limit.
    let mut softs = vec![hard, Some(0)];
    if hard.is_none_or(|h| h > 4096) {
        softs.insert(0, Some(4096));
    }
    for soft in softs {
        setrlimit(
            Resource::Core,
            Rlimit {
                current: soft,
                maximum: hard,
            },
        )
        .unwrap();
        // A success.
        b.run(
            &format!("grep core /proc/$$/limits > \"$cd_dir/limits\"\nulimit -c > \"$cd_dir/soft\"\n{ONE}"),
            LONG,
        )
        .unwrap();
        assert_eq!(b.read("soft").trim(), "0");
        let limits = b.read("limits");
        let fields: Vec<&str> = limits.split_ascii_whitespace().collect();
        assert_eq!(fields[4], "0", "{limits}");
        let hard_text = hard.map_or("unlimited".to_owned(), |h| h.to_string());
        assert_eq!(fields[5], hard_text, "{limits}");
        assert_eq!(core_soft(), soft);
        assert_eq!(getrlimit(Resource::Core).maximum, hard);
        // A spawn that fails.
        let path = b.file("plain");
        fs::write(&path, "x").unwrap();
        let g = Getent::new(b.wait.clone(), b.options(path));
        failed(g.lookup(&host(), LONG));
        assert_eq!(core_soft(), soft);
        // While the child runs, a kill at the limit, and after it.
        let g = b.getent("exec sleep 60");
        let seen = thread::scope(|s| {
            let slot = b.slot;
            let h = s.spawn(move || {
                until("pid", || slot.load(Ordering::SeqCst) != 0);
                thread::sleep(Duration::from_millis(50));
                core_soft()
            });
            assert_eq!(
                b.lookup(&g, Duration::from_millis(300)),
                Err(LookupError::Timeout)
            );
            h.join().unwrap()
        });
        assert_eq!(seen, soft);
        assert_eq!(core_soft(), soft);
    }
}

// ---- kill_and_reap ----

#[test]
fn kill_and_reap_ends_a_child_that_ignores_sigterm() {
    // The limit is scaled with the bound on the time taken, which it must
    // stay below to tell a kill from a wait for the limit.
    let limit = scaled(Duration::from_millis(100));
    let mut best = Duration::MAX;
    for i in 0..5 {
        let b = bench(&format!("kill-{i}"));
        let path = b.script("trap '' TERM\n: > \"$cd_dir/ready\"\nexec sleep 60");
        let child = Command::new(path).spawn().unwrap();
        let ready = b.file("ready");
        until("ready", || ready.exists());
        b.slot.store(raw(&child), Ordering::SeqCst);
        let t = Instant::now();
        kill_and_reap(b.slot, limit);
        let took = t.elapsed();
        assert_eq!(b.slot(), 0);
        assert!(!exists(raw(&child)));
        assert!(took < within(SECOND));
        best = best.min(took);
    }
    println!("best of five: {best:?}");
    assert!(best < limit + within(Duration::from_millis(20)), "{best:?}");
}

#[test]
fn kill_and_reap_takes_a_child_that_has_ended() {
    let b = bench("kill-ended");
    let mut child = Command::new("/bin/true").spawn().unwrap();
    let pid = raw(&child);
    until("zombie", || {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| s.contains(") Z "))
    });
    b.slot.store(pid, Ordering::SeqCst);
    kill_and_reap(b.slot, Duration::ZERO);
    assert_eq!(b.slot(), 0);
    assert!(child.try_wait().is_err());
    // No child of that number any more: nothing is signalled, and the slot
    // is empty after the call.
    b.slot.store(pid, Ordering::SeqCst);
    kill_and_reap(b.slot, SECOND);
    assert_eq!(b.slot(), 0);
}

#[test]
fn kill_and_reap_signals_no_group_and_not_init() {
    let b = bench("kill-group");
    let mut child = Command::new("/bin/sleep")
        .arg("60")
        .process_group(0)
        .spawn()
        .unwrap();
    let pid = raw(&child);
    // The limit is scaled with the bound, which it must stay below.
    let limit = scaled(SECOND);
    for value in [0, 1, -1, -pid, i32::MIN] {
        b.slot.store(value, Ordering::SeqCst);
        let t = Instant::now();
        kill_and_reap(b.slot, limit);
        assert!(t.elapsed() < limit / 2);
        assert_eq!(b.slot(), 0);
        thread::sleep(Duration::from_millis(20));
        assert!(child.try_wait().unwrap().is_none(), "{value}");
    }
    // Someone else's process is not signalled either.
    let mut other = Command::new("/bin/sh")
        .args(["-c", "sleep 60 & echo $!; exec sleep 0.2"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    io::BufRead::read_line(
        &mut io::BufReader::new(other.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let foreign: i32 = line.trim().parse().unwrap();
    other.wait().unwrap();
    b.slot.store(foreign, Ordering::SeqCst);
    kill_and_reap(b.slot, SECOND);
    assert_eq!(b.slot(), 0);
    assert!(exists(foreign));
    rustix::process::kill_process(
        Pid::from_raw(foreign).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
}
