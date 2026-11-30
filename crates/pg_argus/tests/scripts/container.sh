#!/bin/sh
# Scenarios of the metrics exporter in a container without network, whose
# only name server is a UDP socket that never answers. Run by tests/exporter.rs.
# Usage: container.sh STEP BIN DIR
#   STEP  init | stops | pid1-lookup | orphan; the last two run next to a
#         postgres that is the container's command, logging to log.server
#   BIN   directory of the server's programs
#   DIR   directory of the test: lib/pg_argus.so, the cluster, the logs
# Prints RESULT lines for the test to check.
set -eu
step=${1:?} bin=${2:?} dir=${3:?}
data=$dir/data
export RES_OPTIONS="timeout:30 attempts:3"

# Runs CONDITION every 10 ms until it holds, up to TRIES times: by default
# 60000, the tests' hang guard of 600 s, which only a failure reaches.
wait_for() {
    i=0
    while ! eval "$1"; do
        i=$((i + 1))
        [ "$i" -lt "${2:-60000}" ] || return 1
        sleep 0.01
    done
}

parent_of() {
    awk '/^PPid:/ { print $2 }' "/proc/$1/status"
}

# The server that is the container's command accepts connections.
server_ready() {
    wait_for "'$bin/pg_isready' -q -h /tmp"
}

# The name server: bound once /proc/net/udp lists 127.0.0.1:53.
sink() {
    /usr/bin/python3 -c '
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 53))
while True:
    s.recv(512)
' &
    wait_for "grep -q ' 0100007F:0035 ' /proc/net/udp"
}

psql() {
    "$bin/psql" -X -At -v ON_ERROR_STOP=1 -h /tmp -U postgres -d postgres -c "$1"
}

functions() {
    psql "CREATE FUNCTION start_handoff(text, text, int) RETURNS bool LANGUAGE c STRICT
              AS 'pg_argus', 'pg_argus_test_start_handoff_worker_wrapper';
          CREATE FUNCTION request(text, bigint) RETURNS bool LANGUAGE c STRICT
              AS 'pg_argus', 'pg_argus_test_handoff_request_wrapper';" >/dev/null 2>&1 || true
    psql "SELECT start_handoff('pg_argus_test_launcher_main', 'pg_argus test launcher', 0)" >/dev/null
    wait_for "pgrep -f 'pg_argus test launcher' >/dev/null"
}

# Milliseconds on CLOCK_BOOTTIME, which no clock step moves, at 10 ms
# resolution: the wall clock of a virtual machine can step back mid-stop.
now() {
    read -r up _ </proc/uptime
    echo "${up%.*}${up#*.}0"
}

# Waits up to 20 s for a process named getent.
getent_runs() {
    wait_for "pgrep -x getent >/dev/null"
}

# The times of a stop, in ms, from the times of the log lines (%m) and the
# records of SIGTERM by the exporter and the launcher: "EXPORTER POSTMASTER
# LAST LAUNCHER", the exporter's receipt of SIGTERM to its exit (S3), the
# postmaster's request to that receipt, the request to the exit of the last
# pg_argus process, and the launcher's receipt to its exit. A field is "-"
# when a line is missing. The times are of the day: a stop across midnight
# adds a day to a span that would be negative.
stop_times() {
    awk '
        function ms(t) { split(t, a, ":"); return ((a[1] * 60 + a[2]) * 60 + a[3]) * 1000 }
        function span(from, to) { return sprintf("%d", to >= from ? to - from : to - from + 86400000) }
        /received (fast|smart) shutdown request/ { start = ms($2) }
        /pg_argus test: exporter SIGTERM at / { term = ms($NF) }
        /pg_argus test: launcher SIGTERM at / { lterm = ms($NF) }
        /"pg_argus launcher" \(PID [0-9]+\) exited/ { lexit = ms($2) }
        /"pg_argus metrics exporter" \(PID [0-9]+\) exited with exit code 1/ { exit_ = ms($2) }
        /"pg_argus (metrics exporter|launcher)" \(PID [0-9]+\) exited/ { last = ms($2) }
        END {
            e = (term != "" && exit_ != "") ? span(term, exit_) : "-"
            p = (start != "" && term != "") ? span(start, term) : "-"
            l = (start != "" && last != "") ? span(start, last) : "-"
            k = (lterm != "" && lexit != "") ? span(lterm, lexit) : "-"
            printf "%s %s %s %s", e, p, l, k
        }
    ' "$1"
}

case $step in
init)
    "$bin/initdb" -D "$data" -A trust -U postgres --no-sync >/dev/null
    cat >>"$data/postgresql.conf" <<EOF
shared_preload_libraries = 'pg_argus'
dynamic_library_path = '$dir/lib:\$libdir'
listen_addresses = ''
unix_socket_directories = '/tmp'
dynamic_shared_memory_type = posix
log_min_messages = warning
log_line_prefix = '%m %b [%p] '
restart_after_crash = on
fsync = off
pg_argus.test_exporter = on
pg_argus.test_exporter_url = 'http://collector.test:4318/v1/metrics'
pg_argus.test_exporter_timeout = 60000
EOF
    echo "RESULT init ok"
    ;;
stops)
    sink
    for mode in fast smart immediate; do
        for run in 1 2 3; do
            log=$dir/log.$mode.$run
            # The same stop without pg_argus, for the time of the server.
            # Each stop follows a checkpoint, so that the shutdown checkpoints of both
            # write about as much.
            "$bin/pg_ctl" -D "$data" -l "$log.idle" -o "-c shared_preload_libraries=" -w start >/dev/null
            psql "CHECKPOINT" >/dev/null
            t0=$(now)
            "$bin/pg_ctl" -D "$data" -m "$mode" -w stop >/dev/null
            idle=$(($(now) - t0))
            "$bin/pg_ctl" -D "$data" -l "$log" -w start >/dev/null
            functions
            psql "SELECT request('', 0)" >/dev/null
            if getent_runs; then running=1; else running=0; fi
            child=$(pgrep -x getent | head -n 1)
            core=$(awk '/Max core/ { print $5 }' "/proc/$child/limits")
            psql "CHECKPOINT" >/dev/null
            t0=$(now)
            "$bin/pg_ctl" -D "$data" -m "$mode" -w stop >/dev/null
            t1=$(now)
            # An immediate stop leaves the killed getent to be reaped by PID 1. A getent
            # that is left runs for its 90 s of retries (RES_OPTIONS), past this wait
            # of 20 s.
            wait_for "! pgrep -x getent >/dev/null" 2000 || true
            left=$(pgrep -cx getent || true)
            exits=$(grep -c 'pg_argus metrics exporter" (PID [0-9]*) exited with exit code 1' "$log" || true)
            # shellcheck disable=SC2046 # four numbers, split on purpose
            set -- $(stop_times "$log")
            echo "RESULT stop mode=$mode run=$run getent_ran=$running child_core=$core stop_ms=$((t1 - t0)) idle_ms=$idle exporter_ms=${1:-} postmaster_ms=${2:-} last_exit_ms=${3:-} launcher_ms=${4:-} getent_left=$left exits=$exits load=$(cut -d' ' -f1 /proc/loadavg)"
        done
    done
    ;;
pid1-lookup)
    # The container's command is postgres itself, so it is PID 1, as in
    # the official image without an init process.
    sink
    log=$dir/log.server
    server_ready
    functions
    psql "SELECT request('', 5000)" >/dev/null
    # The request ends at its deadline, and its failure is logged then.
    wait_for "grep -q 'the postmaster is PID 1' '$log'"
    echo "RESULT pid1 postmaster=$(head -n 1 "$data/postmaster.pid") getent_runs=$(pgrep -cx getent || true) refused=$(grep -c 'the postmaster is PID 1' "$log" || true)"
    ;;
orphan)
    # The container's PID 1 is docker-init and postgres is its direct child:
    # an orphaned getent goes to docker-init.
    sink
    log=$dir/log.server
    server_ready
    postmaster=$(head -n 1 "$data/postmaster.pid")
    functions
    psql "SELECT request('', 0)" >/dev/null
    getent_runs
    child=$(pgrep -x getent | head -n 1)
    exporter=$(awk '/^PPid:/ { print $2 }' "/proc/$child/status")
    before=$(grep -c 'untracked child' "$log" || true)
    kill -9 "$exporter"
    wait_for "[ \"\$(parent_of $child)\" != $exporter ]"
    adopted=$(parent_of "$child")
    kill -9 "$child"
    sleep 1.5
    after=$(grep -c 'untracked child' "$log" || true)
    echo "RESULT orphan init=$(cat /proc/1/comm) postmaster=$postmaster postmaster_parent=$(awk '/^PPid:/ { print $2 }' "/proc/$postmaster/status") adopted_by=$adopted untracked=$((after - before)) child_left=$(pgrep -cx getent || true)"
    ;;
*)
    echo "unknown step $step" >&2
    exit 2
    ;;
esac
