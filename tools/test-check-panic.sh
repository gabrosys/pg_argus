#!/usr/bin/env bash
# Tests for check-panic.sh. Each case builds a small tree in a temporary
# directory and checks the exit status and, for failures, the file name in
# the message. Exits non-zero on the first wrong result.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
script="$here/check-panic.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# new_tree NAME: create a clean tree with a valid toolchain file.
new_tree() {
    root="$tmp/$1"
    mkdir -p "$root"
    printf '[toolchain]\nchannel = "1.99.1"\n' >"$root/rust-toolchain.toml"
}

# put FILE CONTENT: write CONTENT to FILE under $root, creating directories.
put() {
    mkdir -p "$(dirname "$root/$1")"
    printf '%b' "$2" >"$root/$1"
}

# expect_fail NAME FILE: the check must exit 1 and name FILE.
expect_fail() {
    local out rc=0
    out=$("$script" "${run_root:-$root}" 2>&1) || rc=$?
    if [ "$rc" -ne 1 ] || ! grep -Fq "$2" <<<"$out"; then
        printf 'FAIL %s: want exit 1 naming %s, got exit %s: %s\n' "$1" "$2" "$rc" "$out" >&2
        exit 1
    fi
    printf 'ok   %s\n' "$1"
}

expect_pass() {
    local out rc=0
    out=$("$script" "${run_root:-$root}" 2>&1) || rc=$?
    if [ "$rc" -ne 0 ]; then
        printf 'FAIL %s: want exit 0, got exit %s: %s\n' "$1" "$rc" "$out" >&2
        exit 1
    fi
    printf 'ok   %s\n' "$1"
}

case_fail() { # NAME FILE CONTENT
    new_tree "$1"
    put "$2" "$3"
    expect_fail "$1" "$2"
}

case_pass() { # NAME FILE CONTENT
    new_tree "$1"
    put "$2" "$3"
    expect_pass "$1"
}

new_tree clean
put Cargo.toml '[profile.release]\npanic = "unwind"\n'
expect_pass clean

case_fail plain-key Cargo.toml '[profile.release]\npanic = "abort"\n'
case_fail dotted-key Cargo.toml '[package]\nname = "x"\nprofile.release.panic = "abort"\n'
case_fail inline-table Cargo.toml 'profile = { release = { panic = "abort" } }\n'
case_fail quoted-key Cargo.toml '[profile.release]\n"panic" = "abort"\n'
case_fail single-quotes Cargo.toml "[profile.release]\npanic = 'abort'\n"
case_fail profile-rustflags Cargo.toml '[profile.release]\nrustflags = ["-C", "panic=abort"]\n'
case_fail config-two-tokens .cargo/config.toml '[build]\nrustflags = ["-C", "panic=abort"]\n'
case_fail config-one-token .cargo/config.toml '[build]\nrustflags = ["-Cpanic=abort"]\n'
case_fail config-no-extension .cargo/config '[profile.dev]\npanic = "abort"\n'
case_fail workflow-env .github/workflows/ci.yml 'env:\n  RUSTFLAGS: -Cpanic=abort\n'
case_fail workflow-two-tokens .github/workflows/ci.yml 'env:\n  RUSTFLAGS: -C panic=abort\n'
case_fail workflow-list .github/workflows/ci.yml 'env:\n  RUSTFLAGS:\n    - -C\n    - panic=abort\n'
case_fail workflow-yaml-ext .github/workflows/ci.yaml 'env:\n  RUSTFLAGS: "-C panic=abort"\n'
case_fail hash-in-string Cargo.toml '[build]\nrustflags = ["#", "-C", "panic=abort"]\n'
case_fail setting-with-comment Cargo.toml '[profile.release]\npanic = "abort" # why\n'

case_pass toml-comment Cargo.toml '# panic = "abort" is forbidden\n[profile.release]\npanic = "unwind"\n'
case_pass workflow-comment .github/workflows/ci.yml 'env:\n  # never set RUSTFLAGS=-Cpanic=abort\n  RUSTFLAGS: -Dwarnings\n'
case_pass trailing-comment Cargo.toml '[profile.release]\npanic = "unwind" # not panic = "abort"\n'

# Build output at the root is skipped; a directory named target elsewhere is not.
case_pass root-target-skipped target/debug/Cargo.toml 'panic = "abort"\n'
case_pass fuzz-target-skipped fuzz/target/x/Cargo.toml 'panic = "abort"\n'
case_fail nested-target-scanned crates/target/Cargo.toml '[profile.dev]\npanic = "abort"\n'

# Cargo reads profile settings from the environment too.
case_fail env-workflow .github/workflows/ci.yml 'env:\n  CARGO_PROFILE_RELEASE_PANIC: abort\n'
case_fail env-workflow-quoted .github/workflows/ci.yml 'env:\n  CARGO_PROFILE_RELEASE_PANIC: "abort"\n'
case_fail env-run-line .github/workflows/ci.yml 'run: CARGO_PROFILE_DEV_PANIC=abort cargo build\n'
case_fail env-custom-profile .github/workflows/ci.yml 'env:\n  CARGO_PROFILE_FUZZ_PANIC: abort\n'
case_fail env-cargo-table .cargo/config.toml '[env]\nCARGO_PROFILE_RELEASE_PANIC = "abort"\n'
case_pass env-unwind .github/workflows/ci.yml 'env:\n  CARGO_PROFILE_RELEASE_PANIC: unwind\n'

# Backslash escapes.
case_fail escaped-quote-hash Cargo.toml '[build]\nrustflags = ["a\\"#b", "-C", "panic=abort"]\n'
case_fail escaped-quote-cli .github/workflows/ci.yml 'run: cargo build --config "profile.release.panic=\\"abort\\""\n'
case_fail unicode-escape-key Cargo.toml '[profile.release]\n"\\u0070anic" = "abort"\n'
case_fail unicode-escape-long Cargo.toml '[profile.release]\n"\\U00000070anic" = "abort"\n'

# The root may have a trailing slash or glob characters.
new_tree trailing-slash
put target/debug/Cargo.toml 'panic = "abort"\n'
put crates/target/Cargo.toml 'panic = "abort"\n'
run_root="$root/" expect_fail trailing-slash crates/target/Cargo.toml
rm -r "$root/crates"
run_root="$root/" expect_pass trailing-slash-pruned
new_tree 'w[x]y*z'
put target/debug/Cargo.toml 'panic = "abort"\n'
put fuzz/target/Cargo.toml 'panic = "abort"\n'
expect_pass glob-root-pruned
put crates/target/Cargo.toml 'panic = "abort"\n'
expect_fail glob-root-scans crates/target/Cargo.toml

# Toolchain.
new_tree old-toolchain
printf '[toolchain]\nchannel = "1.99.0"\n' >"$root/rust-toolchain.toml"
expect_fail old-toolchain rust-toolchain.toml
new_tree no-toolchain
rm "$root/rust-toolchain.toml"
expect_fail no-toolchain rust-toolchain.toml

printf 'all cases passed\n'
