#!/usr/bin/env bash
# Loads the extension into servers of its own and checks it.
# Usage: test-extension.sh PG_CONFIG PACKAGE HOOKS WORK PORT
#   PACKAGE  output directory of `cargo pgrx package`
#   HOOKS    library built with the feature test-hooks, dev or release
#   WORK     directory for the clusters and logs, emptied first
#   PORT     a free port on 127.0.0.1
# Every check runs; any failure gives exit 1.
set -uo pipefail

[ $# -eq 5 ] || { printf 'usage: %s PG_CONFIG PACKAGE HOOKS WORK PORT\n' "$0" >&2; exit 2; }
pg_config=$1 package=$2 hooks=$3 work=$4 port=$5
bin=$("$pg_config" --bindir) || exit 2
[ -f "$hooks" ] || { printf 'no library %s\n' "$hooks" >&2; exit 2; }
library=$(find "$package" -name pg_argus.so)
control=$(find "$package" -name pg_argus.control)
[ -f "$library" ] && [ -f "$control" ] || { printf 'no package in %s\n' "$package" >&2; exit 2; }
# Both paths of the server configuration must be absolute.
libdir=$(realpath "$(dirname "$library")")
sharedir=$(realpath "$(dirname "$control")/..")

rm -rf "${work:?}"
mkdir -p "$work/hooks-lib" || exit 2
work=$(cd "$work" && pwd)
cp "$hooks" "$work/hooks-lib/pg_argus.so" || exit 2

failures=0
data=
log=
check() { # NAME COMMAND...
    local name=$1
    shift
    if "$@"; then
        printf 'ok   %s\n' "$name"
    else
        printf 'FAIL %s\n' "$name"
        failures=$((failures + 1))
    fi
}
not() { ! "$@"; }

sql() { "$bin/psql" -X -At -v VERBOSITY=verbose -h 127.0.0.1 -p "$port" -U postgres -d postgres 2>&1; }

start() { # NAME LIBDIR PRELOAD
    data=$work/$1 log=$work/$1.log
    "$bin/initdb" -D "$data" -A trust -U postgres --no-sync >"$work/$1.initdb" 2>&1 || {
        cat "$work/$1.initdb"
        exit 1
    }
    # log_min_messages = log would hide ERROR lines.
    cat >>"$data/postgresql.conf" <<CONF
shared_preload_libraries = '$3'
dynamic_library_path = '$2:\$libdir'
extension_control_path = '$sharedir:\$system'
listen_addresses = '127.0.0.1'
port = $port
unix_socket_directories = ''
log_min_messages = warning
log_line_prefix = '%b [%p] '
restart_after_crash = on
CONF
    "$bin/pg_ctl" -D "$data" -l "$log" -t 60 -w start >"$work/$1.start" 2>&1 || {
        cat "$work/$1.start" "$log"
        printf 'FAIL the server %s does not start\n' "$1"
        exit 1
    }
    postmaster=$(head -n 1 "$data/postmaster.pid")
}
stop() {
    [ -n "$data" ] && [ -f "$data/postmaster.pid" ] &&
        "$bin/pg_ctl" -D "$data" -m immediate -t 60 -w stop >/dev/null 2>&1
    data=
}
trap stop EXIT

crashed() { grep -Eq 'was terminated by signal|terminating any other active|all server processes terminated|PANIC' "$log"; }
postmaster_alive() { kill -0 "$postmaster" 2>/dev/null; }
wait_log() { # REGEX
    for _ in {1..100}; do
        grep -Eq -- "$1" "$log" && return 0
        sleep 0.1
    done
    printf 'no "%s" in %s:\n' "$1" "$log"
    tail -n 40 "$log"
    return 1
}
wait_setting() { # NAME VALUE
    for _ in {1..100}; do
        [ "$(sql <<<"SHOW $1")" = "$2" ] && return 0
        sleep 0.1
    done
    return 1
}
wait_dead() {
    for _ in {1..100}; do
        postmaster_alive || return 0
        sleep 0.1
    done
    return 1
}
set_and_reload() { # LINE
    printf '%s\n' "$1" >>"$data/postgresql.conf"
    kill -HUP "$postmaster"
}
hook_symbols() { nm -D --defined-only "$1" | grep 'pg_argus_test'; }
hook_settings() { grep -aq 'pg_argus\.test_' "$1"; }

"$bin/postgres" --version

printf -- '-- package\n'
check 'control: the test library exports hook functions' hook_symbols "$hooks"
check 'control: the test library has hook settings' hook_settings "$hooks"
check 'the package exports no hook function' not hook_symbols "$library"
check 'the package has no hook setting' not hook_settings "$library"

printf -- '-- not preloaded\n'
start unloaded "$libdir" ''
guard_line='ERROR:  55000: pg_argus must be loaded via shared_preload_libraries'
guard() {
    local out
    out=$(sql <<'SQL'
SELECT pg_backend_pid() AS pid \gset
LOAD 'pg_argus';
LOAD 'pg_argus';
CREATE EXTENSION pg_argus;
SELECT 'same session ' || (pg_backend_pid() = :pid);
SELECT 'extensions ' || count(*) FROM pg_extension WHERE extname = 'pg_argus';
SQL
    )
    printf '%s\n' "$out"
    [ "$(grep -Fxc "$guard_line" <<<"$out")" -eq 3 ] && grep -Fxq 'same session true' <<<"$out" &&
        grep -Fxq 'extensions 0' <<<"$out"
}
check 'LOAD and CREATE EXTENSION fail, the session goes on' guard
check 'postmaster alive' postmaster_alive
check 'no crash' not crashed
stop

printf -- '-- preloaded package\n'
start package "$libdir" pg_argus
check 'pg_argus.enabled is on' wait_setting pg_argus.enabled on
preloaded() {
    local out
    out=$(sql <<'SQL'
LOAD 'pg_argus';
CREATE EXTENSION pg_argus;
SET pg_argus.enabled = off;
SET pg_argus.missing = 1;
SQL
    )
    printf '%s\n' "$out"
    grep -Fxq 'LOAD' <<<"$out" && grep -Fxq 'CREATE EXTENSION' <<<"$out" &&
        grep -Fxq 'ERROR:  55P02: parameter "pg_argus.enabled" cannot be changed now' <<<"$out" &&
        grep -Fxq 'ERROR:  42602: invalid configuration parameter name "pg_argus.missing"' <<<"$out"
}
check 'LOAD, CREATE EXTENSION, context and prefix of the settings' preloaded
set_and_reload 'pg_argus.enabled = off'
check 'a reload changes pg_argus.enabled' wait_setting pg_argus.enabled off
check 'no crash' not crashed
stop

printf -- '-- allocator\n'
start hooks "$work/hooks-lib" pg_argus
start_worker() { # FUNCTION
    sql <<SQL
CREATE OR REPLACE FUNCTION start_worker(text) RETURNS bool LANGUAGE c STRICT
    AS 'pg_argus', 'pg_argus_test_start_worker_wrapper';
SELECT start_worker('$1');
SQL
}
start_worker pg_argus_test_alloc_main
check 'a failed allocation is FATAL' wait_log 'FATAL:  pg_argus: out of memory'
check 'exit code 1' wait_log 'background worker "pg_argus_test_alloc_main" \(PID [0-9]+\) exited with exit code 1'
check 'no crash' not crashed

printf -- '-- reload while the allocations of the postmaster fail\n'
set_and_reload 'pg_argus.test_fail_postmaster_alloc = on'
check 'allocations fail' wait_setting pg_argus.test_fail_postmaster_alloc on
set_and_reload 'pg_argus.enabled = off'
check 'reload to off' wait_setting pg_argus.enabled off
set_and_reload 'pg_argus.enabled = on'
check 'reload to on' wait_setting pg_argus.enabled on
set_and_reload 'pg_argus.enabled = 42x'
check 'an invalid value is refused' wait_log 'parameter "pg_argus.enabled" requires a Boolean value'
check 'postmaster alive' postmaster_alive
check 'no crash' not crashed
set_and_reload 'pg_argus.enabled = on'
set_and_reload 'pg_argus.test_alloc_in_hook = on'
check 'control: an allocation in a hook ends the postmaster' wait_dead
check 'control: with FATAL' wait_log '^postmaster \[[0-9]+\] FATAL:  pg_argus: out of memory'
stop

printf -- '-- control of the crash check\n'
start abort "$work/hooks-lib" pg_argus
start_worker pg_argus_test_abort_main
check 'control: an abort is a crash' wait_log 'background worker "pg_argus_test_abort_main" \(PID [0-9]+\) was terminated by signal 6'
check 'control: the crash check sees it' crashed
stop

printf '%s failures\n' "$failures"
[ "$failures" -eq 0 ]
