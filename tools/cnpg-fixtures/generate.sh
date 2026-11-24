#!/usr/bin/env bash
# Writes the conformance fixtures with CNPG's own Go code. See README.md.
set -euo pipefail

usage() {
    echo "usage: $0 WORK_DIR [OUTPUT_DIR]" >&2
    exit 2
}

fail() {
    echo "generate.sh: $*" >&2
    exit 1
}

[[ $# -ge 1 && $# -le 2 && -n $1 ]] || usage

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=/dev/null
source "$here/commits.env"

mkdir -p "$1"
work=$(cd "$1" && pwd -P)
output=${2:-$here/../../crates/argus-core/tests/fixtures}
mkdir -p "$output"
output=$(cd "$output" && pwd -P)

# The Go environment is fixed: the results depend on the Go version, and the
# float to integer conversions out of range depend on the architecture.
export GOTOOLCHAIN=local GOWORK=off GOFLAGS=-mod=readonly GOEXPERIMENT='' GODEBUG='' \
    GOFIPS140=off CGO_ENABLED=0 TZ=UTC LC_ALL=C GIT_TERMINAL_PROMPT=0
unset GOOS GOARCH

cd "$work"
[[ $(go env GOVERSION) == "go$GO_VERSION" ]] ||
    fail "go $GO_VERSION is required, found $(go env GOVERSION)"
[[ $(go env GOARCH) == amd64 ]] ||
    fail "the fixtures are defined on amd64, found $(go env GOARCH)"

# fetch NAME URL COMMIT: a detached, unmodified checkout in $work/NAME. An
# existing checkout is used again when it is at the commit.
fetch() {
    local dir=$work/$1 url=$2 commit=$3
    if [[ ! -e $dir ]]; then
        git init --quiet "$dir"
        git -C "$dir" config core.autocrlf false
        git -C "$dir" remote add origin "$url"
    fi
    # The directory itself, not a repository around it.
    [[ $(git -C "$dir" rev-parse --show-toplevel) == "$dir" ]] ||
        fail "$dir is not a git checkout"
    if [[ $(git -C "$dir" rev-parse --quiet --verify HEAD) != "$commit" ]]; then
        git -C "$dir" fetch --quiet --depth=1 --filter=blob:none origin "$commit"
        git -C "$dir" checkout --quiet --detach FETCH_HEAD
    fi
    check_clean "$dir" "$commit"
}

check_clean() {
    local dir=$1 commit=$2 head status
    head=$(git -C "$dir" rev-parse HEAD)
    [[ $head == "$commit" ]] || fail "$dir is at $head, expected $commit"
    status=$(git -C "$dir" status --porcelain --ignored)
    [[ -z $status ]] || fail "$dir is modified:"$'\n'"$status"
}

fetch cnpg "$CNPG_URL" "$CNPG_COMMIT"
fetch yaml-test-suite "$YAML_SUITE_URL" "$YAML_SUITE_COMMIT"

# The overlay adds our files to the build without writing in the clone. Every
# Go dependency therefore comes from CNPG's go.sum.
json_string() {
    local s=${1//\\/\\\\}
    printf '"%s"' "${s//\"/\\\"}"
}
{
    printf '{"Replace":{\n'
    for file in "$here"/*.go; do
        name=$(basename "$file")
        case $name in
            zz_fixture.go) target=$work/cnpg/pkg/management/postgres/metrics/$name ;;
            *) target=$work/cnpg/cmd/pgargusfixture/$name ;;
        esac
        printf '%s:%s,\n' "$(json_string "$target")" "$(json_string "$file")"
    done | sed '$ s/,$//'
    printf '}}\n'
} > "$work/overlay.json"

rm -rf "$work/out"
mkdir "$work/out"
cd "$work/cnpg"
go run -overlay "$work/overlay.json" ./cmd/pgargusfixture \
    -cnpg "$work/cnpg" -suite "$work/yaml-test-suite" -out "$work/out"
check_clean "$work/cnpg" "$CNPG_COMMIT"
check_clean "$work/yaml-test-suite" "$YAML_SUITE_COMMIT"

# Replace every generated file, so that one that is no longer written does not
# stay behind. Subdirectories are not generated here.
rm -f "$output"/*.json
cp "$work/out"/*.json "$output"/
