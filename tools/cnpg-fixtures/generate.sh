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
export GOENV=off GOTOOLCHAIN=local GOWORK=off GOFLAGS=-mod=readonly GOEXPERIMENT='' GODEBUG='' \
    GOFIPS140=off GOAMD64=v1 CGO_ENABLED=0 TZ=UTC LC_ALL=C GIT_TERMINAL_PROMPT=0
unset GOOS GOARCH
# GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE and the others that name a repository.
# shellcheck disable=SC2046
unset $(git rev-parse --local-env-vars)

# Every file is written under a private name and renamed, so that nothing else
# in the two directories is touched and an interrupted run can be repeated.
private=()
cleanup() {
    [[ ${#private[@]} -eq 0 ]] || rm -rf -- "${private[@]}"
}
trap cleanup EXIT
tmp=$(mktemp -d "$work/.generate.XXXXXXXXXX")
private+=("$tmp")

cd "$work"
[[ $(go env GOVERSION) == "go$GO_VERSION" ]] ||
    fail "go $GO_VERSION is required, found $(go env GOVERSION)"
[[ $(go env GOARCH) == amd64 ]] ||
    fail "the fixtures are defined on amd64, found $(go env GOARCH)"

# fetch DIR URL COMMIT: a detached, unmodified checkout. The directory has the
# commit in its name and appears when the checkout is complete, so one that
# exists is used again.
fetch() {
    local dir=$1 url=$2 commit=$3 new
    if [[ ! -e $dir ]]; then
        new=$tmp/$(basename "$dir")
        git init --quiet "$new"
        git -C "$new" config core.autocrlf false
        git -C "$new" remote add origin "$url"
        git -C "$new" fetch --quiet --depth=1 --filter=blob:none origin "$commit"
        git -C "$new" checkout --quiet --detach FETCH_HEAD
        mv -T -- "$new" "$dir"
    fi
    # The directory itself, not a repository around it.
    [[ $(git -C "$dir" rev-parse --show-toplevel) == "$dir" ]] ||
        fail "$dir is not a git checkout"
    check_clean "$dir" "$commit"
}

check_clean() {
    local dir=$1 commit=$2 head status
    head=$(git -C "$dir" rev-parse HEAD)
    [[ $head == "$commit" ]] || fail "$dir is at $head, expected $commit"
    status=$(git -C "$dir" status --porcelain --ignored --untracked-files=all)
    [[ -z $status ]] || fail "$dir is modified, remove it:"$'\n'"$status"
}

cnpg=$work/cnpg-$CNPG_COMMIT
suite=$work/yaml-test-suite-$YAML_SUITE_COMMIT
fetch "$cnpg" "$CNPG_URL" "$CNPG_COMMIT"
fetch "$suite" "$YAML_SUITE_URL" "$YAML_SUITE_COMMIT"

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
            zz_fixture.go) target=$cnpg/pkg/management/postgres/metrics/$name ;;
            *) target=$cnpg/cmd/pgargusfixture/$name ;;
        esac
        printf '%s:%s,\n' "$(json_string "$target")" "$(json_string "$file")"
    done | sed '$ s/,$//'
    printf '}}\n'
} > "$tmp/overlay.json"

mkdir "$tmp/out"
cd "$cnpg"
go run -overlay "$tmp/overlay.json" ./cmd/pgargusfixture \
    -cnpg "$cnpg" -suite "$suite" -out "$tmp/out"
check_clean "$cnpg" "$CNPG_COMMIT"
check_clean "$suite" "$YAML_SUITE_COMMIT"

# The output directory holds the generated files and "recorded", which is not
# generated here. Anything else is left behind by a rename or does not belong.
unknown=()
shopt -s dotglob nullglob
for path in "$output"/*; do
    name=$(basename "$path")
    if [[ -L $path ]]; then
        unknown+=("$name")
    elif [[ $name == recorded ]]; then
        [[ -d $path ]] || unknown+=("$name")
    elif [[ ! -f $path || ! -f $tmp/out/$name ]]; then
        unknown+=("$name")
    fi
done
[[ ${#unknown[@]} -eq 0 ]] ||
    fail "$output has files that are not generated, remove them: ${unknown[*]}"

stage=$(mktemp -d "$output/.generate.XXXXXXXXXX")
private+=("$stage")
cp "$tmp/out"/*.json "$stage/"
for path in "$stage"/*.json; do
    mv -fT -- "$path" "$output/$(basename "$path")"
done
