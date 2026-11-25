//! The lookup process as the kernel and the C library see it (design sections
//! 2 and 9.1), in a container: `cargo test --features test-support --test
//! container -- --ignored`. It needs Docker and builds the image of
//! `tools/container`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Builds the example `name` and gives its path.
fn example(name: &str) -> PathBuf {
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).parent().unwrap();
    let status = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["build", "--locked", "--example", name])
        .args(["--features", "test-support", "--target-dir"])
        .arg(target)
        .status()
        .unwrap();
    assert!(status.success());
    target.join("debug/examples").join(name)
}

/// The duration and the addresses of each lookup that the example printed.
fn lookups(path: &Path) -> Vec<(u64, String)> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| {
            let (ms, addresses) = l.split_once(' ').unwrap();
            (ms.parse().unwrap(), addresses.to_owned())
        })
        .collect()
}

#[test]
#[ignore = "needs Docker"]
fn lookup_survives_a_dead_name_server_and_does_not_fork() {
    let out =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("container-{}", std::process::id()));
    fs::create_dir_all(&out).unwrap();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/container/lookup.sh");
    let status = Command::new(script)
        .arg(example("lookup"))
        .arg(&out)
        .status()
        .unwrap();
    assert!(status.success());

    for run in ["plain", "traced"] {
        let answers = lookups(&out.join(format!("{run}.txt")));
        println!("{run}: {answers:?}");
        assert_eq!(answers.len(), 2);
        for (ms, addresses) in answers {
            assert!(ms < 2500, "{ms}");
            // The dead server was asked first and waited for.
            assert!(ms >= 900, "{ms}");
            assert!(addresses.contains("192.0.2.10"), "{addresses}");
        }
        let log = fs::read_to_string(out.join(format!("{run}.dns"))).unwrap();
        assert!(log.starts_with("127.0.0.1 "), "{log}");
        assert!(log.contains("127.0.0.2 "), "{log}");
    }

    let trace = fs::read_to_string(out.join("traced.strace")).unwrap();
    println!("{trace}");
    assert!(!trace.contains(" fork("), "{trace}");
    assert!(!trace.contains("CLONE_THREAD"), "{trace}");
    // A call that another process interrupts in the output is printed as
    // "clone(... <unfinished ...>" with its arguments, so every clone counts
    // once here.
    let clones: Vec<&str> = trace
        .lines()
        .filter(|l| {
            [" clone(", " clone3(", " vfork("]
                .iter()
                .any(|c| l.contains(c))
        })
        .collect();
    for line in &clones {
        assert!(line.contains("CLONE_VFORK"), "{line}");
        assert!(line.contains("CLONE_VM"), "{line}");
    }
    // One per lookup, or two where the kernel or its filter has no clone3 and
    // the C library calls clone.
    let refused = clones.iter().filter(|l| l.contains("ENOSYS")).count();
    assert_eq!(clones.len() - refused, 2, "{trace}");
    let started = trace.matches("execve(\"/usr/bin/getent\"").count();
    assert_eq!(started, 2, "{trace}");
    fs::remove_dir_all(&out).unwrap();
}

/// The lines of `trace` that start a thread or a process.
fn clones(trace: &str) -> Vec<&str> {
    // A call that another process interrupts in the output is printed as
    // "clone(... <unfinished ...>" with its arguments, so every clone counts
    // once here.
    trace
        .lines()
        .filter(|l| {
            [" clone(", " clone3(", " vfork(", " fork("]
                .iter()
                .any(|c| l.contains(c))
        })
        .collect()
}

#[test]
#[ignore = "needs Docker"]
fn client_starts_no_thread() {
    let out = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("container-post-{}", std::process::id()));
    fs::create_dir_all(&out).unwrap();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/container/post.sh");
    let status = Command::new(script)
        .arg(example("post_probe"))
        .arg(&out)
        .status()
        .unwrap();
    assert!(status.success());

    let said = |case: &str| fs::read_to_string(out.join(format!("{case}.txt"))).unwrap();
    // What the probe saw, so that the traces are of the paths they name.
    assert!(
        said("success").starts_with("ok 200\nok 200\n"),
        "{}",
        said("success")
    );
    assert!(
        said("name").starts_with("ok 200\nok 200\n"),
        "{}",
        said("name")
    );
    for (case, kind) in [
        ("refused", "err connect"),
        ("tls", "err tls"),
        ("hang", "err timeout"),
        ("shutdown", "err shutdown"),
    ] {
        assert!(said(case).starts_with(kind), "{case}: {}", said(case));
    }
    assert!(said("control").starts_with("ok 200"), "{}", said("control"));

    for case in ["success", "refused", "tls", "hang", "shutdown", "name"] {
        let trace = fs::read_to_string(out.join(format!("{case}.strace"))).unwrap();
        assert!(!trace.contains("CLONE_THREAD"), "{case}: {trace}");
        // The only processes are the lookup's, started by posix_spawn.
        let lines = clones(&trace);
        let refused = lines.iter().filter(|l| l.contains("ENOSYS")).count();
        for line in &lines {
            assert!(line.contains("CLONE_VFORK"), "{case}: {line}");
            assert!(line.contains("CLONE_VM"), "{case}: {line}");
        }
        let started = trace.matches("execve(\"/usr/bin/getent\"").count();
        assert_eq!(lines.len() - refused, started, "{case}: {trace}");
        assert_eq!(started, usize::from(case == "name"), "{case}: {trace}");
    }

    // The positive control: ureq's default resolver starts a thread, and the
    // method sees it.
    let control = fs::read_to_string(out.join("control.strace")).unwrap();
    assert!(control.contains("CLONE_THREAD"), "{control}");
    fs::remove_dir_all(&out).unwrap();
}
