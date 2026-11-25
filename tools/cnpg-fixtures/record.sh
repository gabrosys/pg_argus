#!/usr/bin/env bash
# Records result sets from PostgreSQL 18 and 19 through CNPG's database code,
# into DIR/recorded. See README.md.
set -euo pipefail

usage() {
    cat >&2 <<'USAGE'
usage: record.sh types WORK_DIR [FIXTURES_DIR]
       record.sh all WORK_DIR [FIXTURES_DIR]
       record.sh check [FIXTURES_DIR]
USAGE
    exit 2
}

[[ $# -ge 1 ]] || usage
mode=$1
shift
case $mode in
    types | all) [[ $# -ge 1 && $# -le 2 && -n $1 ]] || usage ;;
    check) [[ $# -le 1 ]] || usage ;;
    *) usage ;;
esac

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=/dev/null
source "$here/commits.env"
# shellcheck source=/dev/null
source "$here/lib.sh"

majors=(18 19)
# The files of recorded/, apart from the checksums.
types_files=(types-18.json types-19.json)
default_files=(default-18.json default-19.json)

# check_recorded DIR: nothing but the expected files, and the default result
# sets are those that the checksums name. They cannot be recorded again, so
# only their checksums protect them.
check_recorded() {
    local dir=$1 path name expected found
    [[ -d $dir ]] || fail "$dir is missing"
    expected=$(printf '%s\n' SHA256SUMS "${types_files[@]}" "${default_files[@]}" | sort)
    found=$(
        shopt -s dotglob nullglob
        for path in "$dir"/*; do
            name=$(basename "$path")
            if [[ -L $path || ! -f $path ]]; then
                echo "$name (not a regular file)"
            else
                echo "$name"
            fi
        done | sort
    )
    [[ $found == "$expected" ]] ||
        fail "$dir has to hold exactly these files:"$'\n'"$expected"$'\n'"and holds:"$'\n'"$found"
    # sha256sum -c ignores the files that the list does not name.
    local named
    named=$(sed -E 's/^[0-9a-f]{64}  //' "$dir/SHA256SUMS" | sort)
    [[ $named == "$(printf '%s\n' "${default_files[@]}" | sort)" ]] ||
        fail "SHA256SUMS has to name exactly ${default_files[*]}"
    (cd "$dir" && sha256sum --check --strict --quiet SHA256SUMS) ||
        fail "a recorded file does not match SHA256SUMS"
}

if [[ $mode == check ]]; then
    fixtures=${1:-$here/../../crates/argus-core/tests/fixtures}
    check_recorded "$fixtures/recorded"
    echo "recorded: ok"
    exit 0
fi

go_environment
mkdir -p "$1"
work=$(cd "$1" && pwd -P)
fixtures=${2:-$here/../../crates/argus-core/tests/fixtures}
mkdir -p "$fixtures/recorded"
output=$(cd "$fixtures/recorded" && pwd -P)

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
trap cleanup EXIT
tmp=$(mktemp -d "$work/.record.XXXXXXXXXX")
private+=("$tmp")

cd "$work"
check_go
command -v docker > /dev/null || fail "docker is required"

cnpg=$work/cnpg-$CNPG_COMMIT
fetch "$cnpg" "$CNPG_URL" "$CNPG_COMMIT"
write_overlay "$tmp/overlay.json" "$cnpg"

# One static binary, copied into each container: the server needs no network
# and no published port, and the binary needs no Go there.
(cd "$cnpg" && GOOS=linux GOARCH=amd64 go build -overlay "$tmp/overlay.json" -trimpath \
    -o "$tmp/pgargusfixture" ./cmd/pgargusfixture)

flags=()
[[ $mode == all ]] && flags+=(-default)

# record MAJOR: starts the server of that major and records into
# $tmp/recorded-MAJOR.
record() {
    local major=$1 image_var="POSTGRES_IMAGE_$1" name ready=0 i
    local image=${!image_var}
    name=pg-argus-record-$major-$$-$RANDOM
    docker pull --quiet "$image" > /dev/null
    # The same server settings on every run: the results of the type files do
    # not depend on the host, the time or the locale.
    containers+=("$name")
    docker run --detach --name "$name" --platform linux/amd64 --network none \
        --env POSTGRES_HOST_AUTH_METHOD=trust \
        --env POSTGRES_INITDB_ARGS='--encoding=UTF8 --locale=C.UTF-8' \
        --env TZ=UTC "$image" postgres \
        -c timezone=UTC -c log_timezone=UTC -c 'datestyle=ISO, MDY' -c intervalstyle=postgres \
        -c lc_messages=C -c lc_monetary=C.UTF-8 -c lc_numeric=C.UTF-8 -c lc_time=C.UTF-8 \
        -c extra_float_digits=1 -c bytea_output=hex -c standard_conforming_strings=on > /dev/null
    # The server that initdb starts has no TCP socket; the real one has.
    for ((i = 0; i < 240; i++)); do
        if docker exec "$name" pg_isready --quiet --host 127.0.0.1 --username postgres; then
            ready=1
            break
        fi
        sleep 0.5
    done
    [[ $ready -eq 1 ]] || fail "the server of $image did not start"

    docker cp "$tmp/pgargusfixture" "$name:/tmp/pgargusfixture"
    docker cp "$cnpg/config/manager/default-monitoring.yaml" "$name:/tmp/default-monitoring.yaml"
    docker exec "$name" mkdir /tmp/recorded
    docker exec "$name" /tmp/pgargusfixture record \
        -dsn 'host=/var/run/postgresql user=postgres dbname=postgres' -major "$major" \
        -monitoring /tmp/default-monitoring.yaml "${flags[@]}" -out /tmp/recorded
    mkdir "$tmp/recorded-$major"
    docker cp "$name:/tmp/recorded/." "$tmp/recorded-$major"
    docker rm --force --volumes "$name" > /dev/null
}

for major in "${majors[@]}"; do
    record "$major"
done

# The files are renamed into place from a private directory beside them, so
# that nothing else there is touched. A stop between two renames leaves a mixed
# set (the new types file beside the old default file, or no checksums for the new
# ones): "check" and CI catch it.
stage=$(mktemp -d "$output/.record.XXXXXXXXXX")
private+=("$stage")
for major in "${majors[@]}"; do
    cp "$tmp/recorded-$major"/*.json "$stage/"
done
if [[ $mode == all ]]; then
    (cd "$stage" && sha256sum "${default_files[@]}" > SHA256SUMS)
fi
for path in "$stage"/*; do
    mv -fT -- "$path" "$output/$(basename "$path")"
done
rmdir "$stage"
check_recorded "$output"
