#!/bin/sh
# The life of one test server, in a process of its own: the test process can
# end in any way, and the end of this one's standard input then ends the
# server. Usage: supervisor.sh BIN BASE LIMIT
#   BIN    directory of the server's programs
#   BASE   directory of the server: data, lib, log
#   LIMIT  seconds of the fast stop
# Start, report, wait for the end of the test, fast stop, immediate stop,
# SIGKILL for what is left. Exit code 1 if a process is left even then.
bin=${1:?} base=${2:?} limit=${3:?}
data=$base/data

# A process of the cluster is known by its working directory, which is also
# the proof that a PID was not given to another process.
pids() {
    for p in /proc/[0-9]*; do
        if [ "$(readlink "$p/cwd" 2>/dev/null)" = "$data" ]; then
            echo "${p#/proc/}"
        fi
    done
}
running() {
    pid=
    [ -r "$data/postmaster.pid" ] && read -r pid <"$data/postmaster.pid"
    [ -n "$pid" ] && [ "$(readlink "/proc/$pid/cwd" 2>/dev/null)" = "$data" ]
}
stop() { # MODE SECONDS
    "$bin/pg_ctl" -D "$data" -m "$1" -t "$2" -w stop >>"$base/stop" 2>&1
}

"$bin/pg_ctl" -D "$data" -l "$base/log" -t 120 -w start </dev/null >"$base/start" 2>&1
echo "$?"
while read -r _; do :; done

if running && ! stop fast "$limit"; then
    echo "harness: the fast stop of $data failed, immediate stop" >&2
    if running && ! stop immediate 15; then
        echo "harness: the immediate stop of $data failed, SIGKILL" >&2
    fi
fi
# Children of a postmaster that is gone, and one that ignores both stops. A
# postmaster removes its PID file shortly before it ends.
tries=0
while [ -n "$(pids)" ] && [ "$tries" -lt 100 ]; do
    if [ "$tries" -ge 10 ] || [ -e "$data/postmaster.pid" ]; then
        for pid in $(pids); do
            kill -s KILL "$pid" 2>/dev/null
        done
    fi
    tries=$((tries + 1))
    sleep 0.1
done
# A postmaster that was killed left its shared memory. The next start of the
# cluster removes it, and single-user mode is a start without a port.
if [ -e "$data/postmaster.pid" ]; then
    "$bin/postgres" --single -D "$data" -c shared_preload_libraries= postgres \
        </dev/null >>"$base/single" 2>&1
fi
left=$(pids)
rm -rf "${base:?}/data" "${base:?}/lib"
[ -z "$left" ]
