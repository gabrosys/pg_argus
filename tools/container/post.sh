#!/usr/bin/env bash
# Runs the post_probe example in a container against servers in another
# process, once for each case, under strace. Usage: post.sh BINARY OUT_DIR
# OUT_DIR gets, for each case, what the probe printed (CASE.txt) and the calls
# that start threads and processes (CASE.strace).
set -euo pipefail

if [[ $# -ne 2 || ! -x $1 || ! -d $2 ]]; then
    echo "usage: post.sh BINARY OUT_DIR" >&2
    exit 2
fi
binary=$(readlink -f "$1")
out=$(cd "$2" && pwd -P)
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
tag=pg-argus-lookup:local
name=pg-argus-post-$$-$RANDOM

# What this run created: the container.
cleanup() {
    docker rm --force --volumes "$name" > /dev/null 2>&1 || true
}
trap cleanup EXIT

docker build --quiet --tag "$tag" "$here" > /dev/null

# No network but the loopback of the container, where the servers listen.
docker run --detach --rm --init --name "$name" --network none --memory 1g --memory-swap 1g \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$binary,dst=/usr/local/bin/post_probe,readonly" \
    --mount "type=bind,src=$out,dst=/out" \
    "$tag" sleep 300 > /dev/null

# The servers are another process, started before any case.
docker exec --detach "$name" python3 /usr/local/lib/server.py /out/ready
tries=0
until [[ -e $out/ready ]]; do
    tries=$((tries + 1))
    [[ $tries -le 100 ]] || { echo "the servers did not start" >&2; exit 1; }
    sleep 0.1
done

# "?": the call does not exist on every architecture.
for case in success refused tls hang shutdown name control; do
    docker exec "$name" timeout 30 strace --follow-forks --output "/out/$case.strace" \
        --trace '?clone,?clone3,?fork,?vfork,execve' \
        /usr/local/bin/post_probe "$case" /out/ca.pem > "$out/$case.txt"
done
