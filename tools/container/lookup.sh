#!/usr/bin/env bash
# Runs the lookup example in a container, whose first name server never
# answers, once as it is and once under strace. Usage: lookup.sh BINARY OUT_DIR
# OUT_DIR gets, for both runs, what the example printed (plain.txt,
# traced.txt) and the queries that the name servers got (plain.dns,
# traced.dns), and the calls that start processes (traced.strace).
set -euo pipefail

if [[ $# -ne 2 || ! -x $1 || ! -d $2 ]]; then
    echo "usage: lookup.sh BINARY OUT_DIR" >&2
    exit 2
fi
binary=$(readlink -f "$1")
out=$(cd "$2" && pwd -P)
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
tag=pg-argus-lookup:local
name=pg-argus-lookup-$$-$RANDOM

# What this run created: the container.
cleanup() {
    docker rm --force --volumes "$name" > /dev/null 2>&1 || true
}
trap cleanup EXIT

docker build --quiet --tag "$tag" "$here" > /dev/null
printf 'nameserver 127.0.0.1\nnameserver 127.0.0.2\n' > "$out/resolv.conf"

# No network but the loopback of the container, where the name servers listen.
# The files in OUT_DIR belong to the caller, who may bind port 53 there.
docker run --detach --rm --init --name "$name" --network none --memory 1g --memory-swap 1g \
    --user "$(id -u):$(id -g)" --sysctl net.ipv4.ip_unprivileged_port_start=0 \
    --mount "type=bind,src=$binary,dst=/usr/local/bin/lookup,readonly" \
    --mount "type=bind,src=$out/resolv.conf,dst=/etc/resolv.conf,readonly" \
    --mount "type=bind,src=$out,dst=/out" \
    "$tag" sleep 120 > /dev/null

# run NAME COMMAND...: the command with new name servers.
run() {
    local run=$1
    shift
    # shellcheck disable=SC2016 # expanded by the shell in the container
    docker exec "$name" sh -euc '
        run=$1
        shift
        rm -f /out/ready
        python3 /usr/local/lib/dns.py "/out/$run.dns" /out/ready &
        dns=$!
        trap "kill $dns" EXIT
        tries=0
        until [ -e /out/ready ]; do
            tries=$((tries + 1))
            [ "$tries" -le 100 ] || exit 1
            sleep 0.1
        done
        timeout 20 "$@" > "/out/$run.txt"
    ' sh "$run" "$@"
}

run plain /usr/local/bin/lookup collector.example
# "?": the call does not exist on every architecture.
run traced strace --follow-forks --output /out/traced.strace \
    --trace '?clone,?clone3,?fork,?vfork,execve' /usr/local/bin/lookup collector.example
