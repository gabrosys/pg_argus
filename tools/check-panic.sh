#!/usr/bin/env bash
# Fail when the tree could build with panic=abort or on a Rust below 1.99.1
# (design S1, section 1.3). Usage: check-panic.sh [root]; root defaults to
# the repository.
set -euo pipefail

root=${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}
min_major=1 min_minor=99 min_patch=1
fail=0

report() {
    printf 'check-panic: %s: %s\n' "$1" "$2" >&2
    fail=1
}

prune=(-name target -o -name .git -o -name .draft -o -name .superpowers)

# panic = "abort" in any Cargo manifest or cargo config.
while IFS= read -r -d '' f; do
    if grep -Eq '^[[:space:]]*panic[[:space:]]*=[[:space:]]*["'\'']abort["'\'']' "$f"; then
        report "$f" 'sets panic = "abort"'
    fi
done < <(find "$root" \( "${prune[@]}" \) -prune -o \
    \( -name Cargo.toml -o -path '*/.cargo/config.toml' -o -path '*/.cargo/config' \) \
    -type f -print0)

# panic=abort in rustflags (also -Cpanic=abort, -C panic=abort) in cargo
# configs, workflows and composite actions.
while IFS= read -r -d '' f; do
    if grep -Eq 'panic[[:space:]]*=[[:space:]]*["'\'']?abort' "$f"; then
        report "$f" 'holds panic=abort'
    fi
done < <(find "$root" \( "${prune[@]}" \) -prune -o \
    -type f \( -path '*/.cargo/config*' -o -path '*/.github/workflows/*.yml' \
    -o -path '*/.github/workflows/*.yaml' -o -path '*/.github/actions/*.yml' \
    -o -path '*/.github/actions/*.yaml' \) -print0)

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
