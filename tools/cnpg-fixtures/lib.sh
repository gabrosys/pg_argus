# shellcheck shell=bash
# shellcheck disable=SC2154 # $here and $tmp are set by the sourcing script
# Shared by generate.sh and record.sh: the Go environment, the checkouts and
# the overlay that adds the Go files here to a CNPG build. It expects
# $here (this directory) and, for the functions that write, $tmp.

fail() {
    echo "$(basename "$0"): $*" >&2
    exit 1
}

# go_environment fixes the Go environment.
go_environment() {
    # The Go environment is fixed: the results depend on the Go version, and the
    # float to integer conversions out of range depend on the architecture.
    export GOENV=off GOTOOLCHAIN=local GOWORK=off GOFLAGS=-mod=readonly GOEXPERIMENT='' GODEBUG='' \
        GOFIPS140=off GOAMD64=v1 CGO_ENABLED=0 TZ=UTC LC_ALL=C GIT_TERMINAL_PROMPT=0
    unset GOOS GOARCH
    # GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE and the others that name a repository.
    # shellcheck disable=SC2046
    unset $(git rev-parse --local-env-vars)
}

# check_go requires the Go version and the architecture of the fixtures.
check_go() {
    [[ $(go env GOVERSION) == "go$GO_VERSION" ]] ||
        fail "go $GO_VERSION is required, found $(go env GOVERSION)"
    [[ $(go env GOARCH) == amd64 ]] ||
        fail "the fixtures are defined on amd64, found $(go env GOARCH)"
}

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

# write_overlay FILE CNPG: the overlay that adds the Go files of $here to the
# clone, without writing in it. Every Go dependency therefore comes from
# CNPG's go.sum.
write_overlay() {
    local out=$1 cnpg=$2 file name target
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
    } > "$out"
}
