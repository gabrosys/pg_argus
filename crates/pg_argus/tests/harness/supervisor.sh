#!/bin/sh
# The life of one test server, in a process of its own: the test process can
# end in any way, and the end of this one's standard input then ends the
# server. Usage: supervisor.sh BIN BASE LIMIT WAIT [GATE]
#   BIN    directory of the server's programs
#   BASE   directory of the server: data, lib, log
#   LIMIT  seconds of the fast stop
#   WAIT   seconds that killed processes get to go, the harness's limit
#   GATE   a file to wait for, up to WAIT seconds, before the start
# Start, report, wait for the end of the test, fast stop, immediate stop,
# SIGKILL for what is left. Exit code 1 if a process is left even then, or
# the shared memory of a killed postmaster could not be removed.
bin=${1:?} base=${2:?} limit=${3:?} wait=${4:?} gate=${5:-}
data=$base/data
# A test that ends leaves this process's pipes without a reader: a write
# to them must fail, not end the process before the server is stopped.
trap '' PIPE

# A process of the cluster is known by its working directory, which is also
# the proof that a PID was not given to another process.
# test -ef is a builtin of dash: no program per /proc entry.
pids() {
    for p in /proc/[0-9]*; do
        if [ "$p/cwd" -ef "$data" ]; then
            echo "${p#/proc/}"
        fi
    done
}
running() {
    pid=
    [ -r "$data/postmaster.pid" ] && read -r pid <"$data/postmaster.pid"
    [ -n "$pid" ] && [ "/proc/$pid/cwd" -ef "$data" ]
}
# What went wrong on the way, for the test and on standard error.
say() {
    echo "$1" >>"$base/supervisor"
    echo "harness: $1" >&2
}
stop() { # MODE SECONDS
    "$bin/pg_ctl" -D "$data" -m "$1" -t "$2" -w stop >>"$base/stop" 2>&1
}

tries=0
while [ -n "$gate" ] && [ ! -e "$gate" ] && [ "$tries" -lt $((wait * 100)) ]; do
    tries=$((tries + 1))
    sleep 0.01
done
"$bin/pg_ctl" -D "$data" -l "$base/log" -t "$wait" -w start </dev/null >"$base/start" 2>&1
echo "$?"
while read -r _; do :; done

start=$(date +%s)
if running && ! stop fast "$limit"; then
    say "the fast stop of $data failed after $(($(date +%s) - start)) s, immediate stop"
    if running && ! stop immediate 15; then
        say "the immediate stop of $data failed, SIGKILL"
    fi
fi
# Children of a postmaster that is gone, and one that ignores both stops. A
# postmaster removes its PID file shortly before it ends. A process in an
# uninterruptible wait, for the storage, goes only when the wait ends: it
# gets up to WAIT seconds, and SIGKILL every 0.1 s.
tries=0
while [ -n "$(pids)" ] && [ "$tries" -lt $((wait * 10)) ]; do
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
# It fails when the PID of the file belongs to another process now, and with
# FATAL between its lock file and the removal of the segments, which removes
# the lock file on the way out: the status tells both. A backend that ignores
# SIGTERM gets SIGKILL 10 s later.
failed=0
if [ -e "$data/postmaster.pid" ]; then
    say "the postmaster of $data left its shared memory, single-user clean-up"
    timeout -k 10 60 "$bin/postgres" --single -D "$data" -c shared_preload_libraries= \
        postgres </dev/null >>"$base/single" 2>&1
    status=$?
    if [ "$status" -ne 0 ] || [ -e "$data/postmaster.pid" ]; then
        say "the single-user clean-up of $data failed (status $status): $(tail -n 3 "$base/single")"
        failed=1
    fi
fi
left=$(pids)
[ -n "$left" ] && say "processes are left: $left"
rm -rf "${base:?}/data" "${base:?}/lib"
[ -z "$left" ] && [ "$failed" -eq 0 ]
