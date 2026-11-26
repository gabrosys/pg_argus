#!/usr/bin/env bash
# Tests for check-lock-alloc.sh. Each case writes one source file into a
# small tree in a temporary directory and checks the exit status and, for
# failures, the file, line and token in the message. Exits non-zero on the
# first wrong result.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
script="$here/check-lock-alloc.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# run NAME CONTENT: a tree with CONTENT as crates/x/src/lib.rs.
run() {
    root="$tmp/$1"
    mkdir -p "$root/crates/x/src"
    printf '%s\n' "$2" >"$root/crates/x/src/lib.rs"
    out=$("$script" "$root" 2>&1) && rc=0 || rc=$?
}

# fail NAME LINE: CONTENT: exit 1 and a message naming the file and LINE.
fail() {
    run "$1" "$3"
    if [ "$rc" -ne 1 ] || ! grep -Fq "crates/x/src/lib.rs:$2" <<<"$out"; then
        printf 'FAIL %s: want exit 1 naming %s, got exit %s: %s\n' "$1" "$2" "$rc" "$out" >&2
        exit 1
    fi
    printf 'ok   %s\n' "$1"
}

pass() { # NAME CONTENT
    run "$1" "$2"
    if [ "$rc" -ne 0 ]; then
        printf 'FAIL %s: want exit 0, got exit %s: %s\n' "$1" "$rc" "$out" >&2
        exit 1
    fi
    printf 'ok   %s\n' "$1"
}

pass clean 'fn f() { let e = with_block(|b| { b.epoch = b.epoch.saturating_add(1); b.epoch }); }'

# with_block closures.
fail format 2: 'fn f() {
    with_block(|b| b.name = format!("{}", 1));
}'
fail string-new 3: 'fn f() {
    with_block(|b| {
        let s = String::new();
    });
}'
fail vec-macro 1: 'fn f() { with_block(|b| vec![b.a]); }'
fail to-string 1: 'fn f() { with_block(|b| b.a.to_string()); }'
fail to-owned 1: 'fn f() { with_block(|b| b.a.to_owned()); }'
fail collect 1: 'fn f() { with_block(|b| b.items.iter().collect::<Vec<_>>()); }'
fail push 1: 'fn f() { with_block(|b| b.list.push(1)); }'
fail clone 1: 'fn f() { with_block(|b| b.name.clone()); }'
fail boxed 1: 'fn f() { with_block(|b| Box::new(b.a)); }'
fail cstring 1: 'fn f() { with_block(|b| CString::new("x")); }'
fail ereport 1: 'fn f() { with_block(|b| ereport!(ERROR, CODE, "x")); }'
fail error-macro 1: 'fn f() { with_block(|b| error!("x")); }'
fail panic-macro 1: 'fn f() { with_block(|b| panic!("x")); }'
fail assert-macro 1: 'fn f() { with_block(|b| assert!(b.a > 0)); }'
fail log-macro 1: 'fn f() { with_block(|b| log!("x")); }'
fail unwrap 1: 'fn f() { with_block(|b| b.a.unwrap()); }'
fail qualified 1: 'fn f() { shmem::with_block(|b| b.a.to_string()); }'
fail nested-closure 3: 'fn f() {
    with_block(|b| {
        b.list.iter().map(|x| x.to_string()).count()
    });
}'

# After the closure, and in look-alikes, allocation is allowed.
pass after-closure 'fn f() {
    let a = with_block(|b| b.a);
    let s = format!("{a}");
}'
pass comment 'fn f() { with_block(|b| b.a /* format!("x") */); // String::new()
}'
pass string-literal 'fn f() { with_block(|b| b.check("format!(x) String Vec")); }'
pass raw-string 'fn f() { with_block(|b| b.check(r#"format!("x") Vec"#)); }'
pass char-literal 'fn f() { with_block(|b| b.sep = '"'"'('"'"'); let s = String::new(); }'
pass lifetime 'fn f<'"'"'a>(x: &'"'"'a str) { with_block(|b| b.a); let s = x.to_owned(); }'
pass longer-word 'fn f() { with_block(|b| b.my_string_len + b.pushed); }'
pass definition 'pub fn with_block<R>(f: impl FnOnce(&mut Block) -> R) -> R { f(&mut BLOCK.exclusive()) }
fn g() { let s = String::new(); }'

# LWLockAcquire to LWLockRelease.
fail acquire 3: 'unsafe fn f() {
    LWLockAcquire(lock, LW_EXCLUSIVE);
    let v = Vec::new();
    LWLockRelease(lock);
}'
pass released 'unsafe fn f() {
    LWLockAcquire(lock, LW_EXCLUSIVE);
    x = 1;
    LWLockRelease(lock);
    let v = Vec::new();
}'

# Guards of PgLwLock.
fail guard-block 3: 'fn f() {
    let mut g = LOCK.exclusive();
    g.list.push(1);
}'
fail guard-share 3: 'fn f() {
    let g = LOCK.share();
    let s = g.name.to_string();
}'
pass guard-dropped 'fn f() {
    let g = LOCK.exclusive();
    g.a = 1;
    drop(g);
    let s = String::new();
}'
pass guard-inner-block 'fn f() {
    let a = {
        let g = LOCK.exclusive();
        g.a
    };
    let s = format!("{a}");
}'
pass guard-temporary 'fn f() {
    LOCK.exclusive().a = 1;
    let s = String::new();
}'
pass guard-copy 'fn f() {
    let r = *LOCK.share();
    let s = String::from_utf8_lossy(&r.text);
}'
pass guard-field 'fn f() {
    let raw = LOCK.share().connected;
    let s = raw.to_string();
}'
fail guard-temporary-same-statement 1: 'fn f() { let n = LOCK.share().name.to_string(); }'

# Only the sources of the crates are scanned.
root="$tmp/tests-not-scanned"
mkdir -p "$root/crates/x/tests"
printf 'fn f() { with_block(|b| format!("x")); }\n' >"$root/crates/x/tests/t.rs"
if ! "$script" "$root"; then
    printf 'FAIL tests-not-scanned\n' >&2
    exit 1
fi
printf 'ok   tests-not-scanned\n'

printf 'all cases passed\n'
