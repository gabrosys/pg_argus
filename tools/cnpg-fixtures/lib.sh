# shellcheck shell=bash
# shellcheck disable=SC2154 # $here and $tmp are set by the sourcing script
# Shared by generate.sh, record.sh and test.sh: the Go environment, the
# checkouts, the overlay that adds the Go files here to a CNPG build, and the
# servers. It expects $here (this directory) and commits.env.

fail() {
    echo "$(basename "$0"): $*" >&2
    exit 1
}

# What this run created: private directories and the containers that it
# started. It removes nothing else.
private=()
containers=()
cleanup() {
    local c
    [[ ${#containers[@]} -eq 0 ]] || for c in "${containers[@]}"; do
        docker rm --force --volumes "$c" > /dev/null 2>&1 || true
    done
    [[ ${#private[@]} -eq 0 ]] || rm -rf -- "${private[@]}"
}

# prepare WORK_DIR NAME: enters WORK_DIR and sets $work, $tmp (a private
# directory there, removed at the end) and $cnpg, the checkout of CNPG.
# $tmp/overlay.json is the overlay for it.
prepare() {
    trap cleanup EXIT
    mkdir -p "$1"
    work=$(cd "$1" && pwd -P)
    tmp=$(mktemp -d "$work/.$2.XXXXXXXXXX")
    private+=("$tmp")
    cd "$work" || exit
    check_go
    cnpg=$work/cnpg-$CNPG_COMMIT
    fetch "$cnpg" "$CNPG_URL" "$CNPG_COMMIT"
    write_overlay "$tmp/overlay.json" "$cnpg"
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

# target FILE CNPG: where a Go file of $here belongs in a checkout of CNPG.
target() {
    local name
    name=$(basename "$1")
    case $name in
        zz_fixture.go) echo "$2/pkg/management/postgres/metrics/$name" ;;
        zz_instance.go) echo "$2/pkg/management/postgres/$name" ;;
        *) echo "$2/cmd/pgargusfixture/$name" ;;
    esac
}

# write_overlay FILE CNPG: the overlay that adds the Go files of $here to the
# clone, without writing in it. Every Go dependency therefore comes from
# CNPG's go.sum.
write_overlay() {
    local out=$1 cnpg=$2 file
    json_string() {
        local s=${1//\\/\\\\}
        printf '"%s"' "${s//\"/\\\"}"
    }
    {
        printf '{"Replace":{\n'
        for file in "$here"/*.go; do
            printf '%s:%s,\n' "$(json_string "$(target "$file" "$cnpg")")" "$(json_string "$file")"
        done | sed '$ s/,$//'
        printf '}}\n'
    } > "$out"
}

# start_server MAJOR NAME: starts the pinned server of that major, with no
# network, and sets $server to its container.
start_server() {
    local major=$1 image_var="POSTGRES_IMAGE_$1" ready=0 i
    local image=${!image_var}
    server=pg-argus-$2-$major-$$-$RANDOM
    docker pull --quiet "$image" > /dev/null
    # The same server settings on every run: the results of the type files do
    # not depend on the host, the time or the locale.
    containers+=("$server")
    docker run --detach --name "$server" --platform linux/amd64 --network none \
        --env POSTGRES_HOST_AUTH_METHOD=trust \
        --env POSTGRES_INITDB_ARGS='--encoding=UTF8 --locale=C.UTF-8' \
        --env TZ=UTC "$image" postgres \
        -c timezone=UTC -c log_timezone=UTC -c 'datestyle=ISO, MDY' -c intervalstyle=postgres \
        -c lc_messages=C -c lc_monetary=C.UTF-8 -c lc_numeric=C.UTF-8 -c lc_time=C.UTF-8 \
        -c extra_float_digits=1 -c bytea_output=hex -c standard_conforming_strings=on > /dev/null
    # The server that initdb starts has no TCP socket; the real one has.
    for ((i = 0; i < 240; i++)); do
        if docker exec "$server" pg_isready --quiet --host 127.0.0.1 --username postgres; then
            ready=1
            break
        fi
        sleep 0.5
    done
    [[ $ready -eq 1 ]] || fail "the server of $image did not start"
}
