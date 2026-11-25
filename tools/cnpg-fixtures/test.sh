#!/usr/bin/env bash
# Tests the Go code here, compiled inside the CNPG clone. See README.md.
set -euo pipefail

usage() {
    cat >&2 <<'USAGE'
usage: test.sh unit WORK_DIR    without a server
       test.sh all WORK_DIR     also on PostgreSQL 18 and 19, in docker
USAGE
    exit 2
}

[[ $# -eq 2 && -n $2 ]] || usage
mode=$1
case $mode in
    unit | all) ;;
    *) usage ;;
esac

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=tools/cnpg-fixtures/lib.sh
source "$here/commits.env"
# shellcheck source=tools/cnpg-fixtures/lib.sh
source "$here/lib.sh"
go_environment
recorded=$(cd "$here/../../crates/argus-core/tests/fixtures/recorded" && pwd -P)
[[ $mode == unit ]] || command -v docker > /dev/null || fail "docker is required"
prepare "$2" test

# "go vet" and "go test" do not work on a package that only an overlay has, so
# they get a copy of the checkout.
copy=$tmp/cnpg
git -C "$cnpg" checkout-index --all --prefix="$copy/"
mkdir "$copy/cmd/pgargusfixture"
for file in "$here"/*.go; do
    cp -- "$file" "$(target "$file" "$copy")"
done
cd "$copy"
formatted=$(gofmt -l "$here")
[[ -z $formatted ]] || fail "not formatted:"$'\n'"$formatted"
go vet ./cmd/pgargusfixture ./pkg/management/postgres/metrics ./pkg/management/postgres
ARGUS_FIXTURE_CNPG=$cnpg ARGUS_FIXTURE_RECORDED=$recorded \
    go test -v -count=1 ./cmd/pgargusfixture
[[ $mode == all ]] || exit 0

# The binary is static, and runs in a container as it is.
go test -c -o "$tmp/fixture.test" ./cmd/pgargusfixture
for major in 18 19; do
    start_server "$major" test
    docker cp "$tmp/fixture.test" "$server:/tmp/fixture.test"
    docker exec --env ARGUS_FIXTURE_DSN='host=/var/run/postgresql user=postgres dbname=postgres' \
        "$server" /tmp/fixture.test -test.v -test.count=1 -test.run '^TestServer' | tee "$tmp/server-$major.log"
    # A pattern that matches no test, and a skipped test, succeed too.
    for name in TestServer TestServerTerminated; do
        grep -q "^--- PASS: $name " "$tmp/server-$major.log" ||
            fail "$name did not pass on PostgreSQL $major"
    done
    ! grep -q -- '--- SKIP' "$tmp/server-$major.log" ||
        fail "a server test was skipped on PostgreSQL $major"
    docker rm --force --volumes "$server" > /dev/null
done
