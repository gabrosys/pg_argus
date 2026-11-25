#!/usr/bin/env bash
# Fail when the tree could build with panic=abort or on a Rust below 1.99.1
# (design S1, section 1.3). Usage: check-panic.sh [root]; root defaults to
# the repository.
# This is a text check, not a parser: it fails closed on anything that reads
# as panic=abort once comments, quotes, blanks and backslashes are removed,
# and on TOML unicode escapes. A false positive is cheaper than a missed abort.
set -euo pipefail

root=$(cd "${1:-$(dirname "${BASH_SOURCE[0]}")/..}" && pwd -P)
# find -path reads glob characters: escape them in the pruned paths.
esc=${root//[][*?\\]/\\&}
min_major=1 min_minor=99 min_patch=1
fail=0

report() {
    printf 'check-panic: %s: %s\n' "$1" "$2" >&2
    fail=1
}

# Build output and local notes at the workspace root are not scanned. Only the
# root ones: a member crate may be called target.
prune=(-path "$esc/target" -o -path "$esc/fuzz/target" -o -path "$esc/.git"
    -o -path "$esc/.draft" -o -path "$esc/.superpowers")

# Print FILE without comments, with whitespace and quotes removed, so that
# every spelling of the setting reduces to "panic=abort": `panic = "abort"`,
# `"panic" = 'abort'`, `profile.release.panic = "abort"`, an inline table,
# `CARGO_PROFILE_RELEASE_PANIC: abort`, `-Cpanic=abort`, `-C panic=abort` and
# `"-C", "panic=abort"`. A `#` inside a quoted string does not start a comment.
# A backslash inside a double-quoted string escapes the next character.
normalize() {
    awk '
    {
        out = ""; q = ""
        for (i = 1; i <= length($0); i++) {
            c = substr($0, i, 1)
            if (q == "\"" && c == "\\") {
                out = out c substr($0, ++i, 1)
                continue
            } else if (q != "") {
                if (c == q) q = ""
            } else if (c == "\"" || c == "\047") {
                q = c
            } else if (c == "#") {
                break
            }
            out = out c
        }
        print out
    }' "$1" | tr -d ' \t\r\n\\"'"'"
}

# panic=abort in any Cargo manifest, cargo config, workflow or composite
# action: as a profile setting or in rustflags.
while IFS= read -r -d '' f; do
    if normalize "$f" | grep -Eq '(panic=|PANIC[:=])abort'; then
        report "$f" 'sets panic=abort'
    fi
    case $f in
    *.toml | */.cargo/config)
        if grep -Eq '\\[uU][0-9A-Fa-f]' "$f"; then
            report "$f" 'has a unicode escape, which this check does not decode'
        fi
        ;;
    esac
done < <(find "$root" \( "${prune[@]}" \) -prune -o -type f \
    \( -name Cargo.toml -o -path '*/.cargo/config.toml' -o -path '*/.cargo/config' \
    -o -path '*/.github/workflows/*.yml' -o -path '*/.github/workflows/*.yaml' \
    -o -path '*/.github/actions/*.yml' -o -path '*/.github/actions/*.yaml' \) -print0)

# Toolchain version.
tc="$root/rust-toolchain.toml"
if [ ! -f "$tc" ]; then
    report "$tc" 'missing'
else
    channel=$(sed -nE 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"([^"]*)".*/\1/p' "$tc" | head -n 1)
    if [[ "$channel" =~ ^([0-9]+)\.([0-9]+)(\.([0-9]+))?$ ]]; then
        maj=${BASH_REMATCH[1]} min=${BASH_REMATCH[2]} pat=${BASH_REMATCH[4]:-0}
        if (( maj < min_major || (maj == min_major && (min < min_minor || (min == min_minor && pat < min_patch))) )); then
            report "$tc" "channel $channel is below $min_major.$min_minor.$min_patch"
        fi
    else
        report "$tc" "channel '$channel' is not a plain version"
    fi
fi

exit "$fail"
