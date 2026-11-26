#!/usr/bin/env bash
# Fail when Rust code of the crates allocates, formats, logs or can panic
# while it holds an LWLock (design S1). Usage: check-lock-alloc.sh [root];
# root defaults to the repository.
#
# A failed allocation under an LWLock ends the process with FATAL while the
# lock is held, and an ERROR raised there must be followed by LWLockReleaseAll
# or the end of the process. The rule of the code is therefore: nothing under
# the lock allocates, raises or waits.
#
# Regions checked, in every .rs file under crates/*/src:
# - the argument of a with_block(...) call, the closure run under the lock;
# - the code from LWLockAcquire to LWLockRelease;
# - a guard `let NAME = EXPR.exclusive();` or `.share();`, from there to the
#   end of its block or to drop(NAME);
# - a guard taken as a temporary, `EXPR.exclusive()` or `.share()` inside a
#   larger expression, to the end of its statement.
#
# This is a text check, not a parser: comments and the contents of string
# and character literals are ignored, and a call to a function that
# allocates is not seen. It fails closed on the tokens below, also where the
# type would make them harmless: a false positive is cheaper than a missed
# allocation.
set -euo pipefail

root=$(cd "${1:-$(dirname "${BASH_SOURCE[0]}")/..}" && pwd -P)
fail=0

prog=$(cat <<'AWK'
# Words and macros that allocate, format, log or panic.
BEGIN {
    n = split("String CString Vec Box Rc Arc HashMap HashSet BTreeMap " \
        "BTreeSet VecDeque to_string to_owned to_vec collect push push_str " \
        "insert extend clone unwrap expect", w, " ")
    for (i = 1; i <= n; i++) word[w[i]] = 1
    n = split("format vec ereport error panic assert assert_eq assert_ne " \
        "unreachable todo unimplemented log warning notice info debug1 " \
        "debug2 debug3 debug4 debug5 FATAL PANIC print println eprint " \
        "eprintln write writeln", w, " ")
    for (i = 1; i <= n; i++) macro[w[i]] = 1
}
{ src = src $0 "\n" }
function idchar(c) { return c ~ /[A-Za-z0-9_]/ }
# The next character at or after i that is not white space, and its index.
function next_char(i) {
    while (i <= len && clean[i] ~ /[ \t\n]/) i++
    nx = i
    return i <= len ? clean[i] : ""
}
END {
    len = split(src, ch, "")
    # clean: the source with comments and literal contents as blanks;
    # newlines stay, for the line numbers.
    i = 1
    while (i <= len) {
        c = ch[i]; d = (i < len) ? ch[i + 1] : ""
        if (c == "/" && d == "/") {
            while (i <= len && ch[i] != "\n") clean[i++] = " "
            continue
        }
        if (c == "/" && d == "*") {
            depth = 0
            while (i <= len) {
                if (ch[i] == "/" && i < len && ch[i + 1] == "*") {
                    depth++; clean[i++] = " "; clean[i++] = " "; continue
                }
                if (ch[i] == "*" && i < len && ch[i + 1] == "/") {
                    depth--; clean[i++] = " "; clean[i++] = " "
                    if (depth == 0) break
                    continue
                }
                clean[i] = (ch[i] == "\n") ? "\n" : " "; i++
            }
            continue
        }
        # Raw strings: r"..", r#".."#, br".., cr#"..
        if (c == "r" && (d == "\"" || d == "#") && (i == 1 || !idchar(ch[i - 1]) || ch[i - 1] == "b" || ch[i - 1] == "c")) {
            j = i + 1; hashes = 0
            while (j <= len && ch[j] == "#") { hashes++; j++ }
            if (j <= len && ch[j] == "\"") {
                for (k = i; k <= j; k++) clean[k] = ch[k]
                k = j + 1
                while (k <= len) {
                    if (ch[k] == "\"") {
                        m = 0
                        while (m < hashes && k + 1 + m <= len && ch[k + 1 + m] == "#") m++
                        if (m == hashes) break
                    }
                    clean[k] = (ch[k] == "\n") ? "\n" : " "; k++
                }
                for (m = 0; m <= hashes && k + m <= len; m++) clean[k + m] = ch[k + m]
                i = k + hashes + 1
                continue
            }
        }
        if (c == "\"") {
            clean[i++] = "\""
            while (i <= len && ch[i] != "\"") {
                if (ch[i] == "\\") { clean[i++] = " " }
                if (i <= len) { clean[i] = (ch[i] == "\n") ? "\n" : " "; i++ }
            }
            if (i <= len) clean[i++] = "\""
            continue
        }
        # A character literal, not a lifetime: 'x', '\n', '\u{..}'.
        if (c == "'") {
            if (d == "\\") {
                j = i + 2
                while (j <= len && ch[j] != "'" && ch[j] != "\n") j++
                if (j <= len && ch[j] == "'") {
                    clean[i] = "'"; for (k = i + 1; k < j; k++) clean[k] = " "
                    clean[j] = "'"; i = j + 1; continue
                }
            } else if (i + 2 <= len && ch[i + 2] == "'") {
                clean[i] = "'"; clean[i + 1] = " "; clean[i + 2] = "'"
                i += 3; continue
            }
        }
        clean[i] = c; i++
    }

    # Regions: kind "paren" (ends when the bracket at rdepth closes),
    # "until" (ends at LWLockRelease), "block" (ends when the enclosing
    # block closes or at drop(NAME)), "stmt" (ends at ; at its depth or
    # when its enclosing bracket closes).
    depth = 0; line = 1; nreg = 0; stmt_start = 1
    for (i = 1; i <= len; i++) {
        c = clean[i]
        if (c == "\n") { line++; continue }
        if (c == "(" || c == "{" || c == "[") {
            depth++
            if (c == "{") stmt_start = i + 1
            continue
        }
        if (c == ")" || c == "}" || c == "]") {
            for (r = nreg; r >= 1; r--) {
                if (!alive[r]) continue
                if ((kind[r] == "paren" && depth == rdepth[r]) ||
                    ((kind[r] == "block" || kind[r] == "stmt") && depth == rdepth[r]))
                    alive[r] = 0
            }
            depth--
            if (c == "}") stmt_start = i + 1
            continue
        }
        if (c == ";") {
            for (r = nreg; r >= 1; r--)
                if (alive[r] && kind[r] == "stmt" && depth == rdepth[r]) alive[r] = 0
            stmt_start = i + 1
            continue
        }
        if (!idchar(c) || (i > 1 && idchar(clean[i - 1]))) continue
        # An identifier starts here.
        j = i
        while (j <= len && idchar(clean[j])) j++
        id = ""
        for (k = i; k < j; k++) id = id clean[k]
        after = next_char(j)
        active = 0
        for (r = 1; r <= nreg; r++) if (alive[r]) active = 1
        if (active) {
            if ((id in word) || ((id in macro) && after == "!")) {
                printf "check-lock-alloc: %s:%d: %s%s under an LWLock\n", file, line, id, (id in macro) ? "!" : "" > "/dev/stderr"
                bad = 1
            }
            if (id == "LWLockRelease") {
                for (r = 1; r <= nreg; r++) if (alive[r] && kind[r] == "until") alive[r] = 0
            }
            if (id == "drop" && after == "(") {
                p = nx + 1
                dname = ""
                while (p <= len && clean[p] ~ /[ \t\n]/) p++
                while (p <= len && idchar(clean[p])) dname = dname clean[p++]
                for (r = 1; r <= nreg; r++) if (alive[r] && kind[r] == "block" && rname[r] == dname) alive[r] = 0
            }
        }
        if (id == "with_block" && after == "(") {
            nreg++; kind[nreg] = "paren"; rdepth[nreg] = depth + 1; alive[nreg] = 1
        } else if (id == "LWLockAcquire") {
            nreg++; kind[nreg] = "until"; alive[nreg] = 1
        } else if ((id == "exclusive" || id == "share") && i > 1 && clean[i - 1] == "." && after == "(") {
            # A call with no argument: `.exclusive()`.
            q = nx + 1
            while (q <= len && clean[q] ~ /[ \t\n]/) q++
            if (clean[q] == ")") {
                stmt = ""
                for (k = stmt_start; k < i - 1; k++) stmt = stmt clean[k]
                gsub(/[ \t\n]+/, " ", stmt)
                end_char = next_char(q + 1)
                nreg++; alive[nreg] = 1; rdepth[nreg] = depth
                # Only a guard bound by name lives to the end of its block:
                # `let g = PATH.exclusive();`. A copy, `*PATH.share()`, or a
                # field of it ends with the statement.
                if (end_char == ";" && match(stmt, /^ ?let (mut )?[A-Za-z_][A-Za-z0-9_]* ?= ?[A-Za-z_][A-Za-z0-9_:]*(\.[A-Za-z_][A-Za-z0-9_]*)* ?$/)) {
                    kind[nreg] = "block"
                    rname[nreg] = stmt
                    sub(/^ ?let (mut )?/, "", rname[nreg])
                    sub(/ ?=.*/, "", rname[nreg])
                } else {
                    kind[nreg] = "stmt"
                }
            }
        }
        i = j - 1
    }
    exit bad
}
AWK
)

while IFS= read -r -d '' f; do
    if ! awk -v file="${f#"$root"/}" "$prog" "$f"; then
        fail=1
    fi
done < <(find "$root/crates" -path "$root/crates/*/src/*" -name '*.rs' -type f -print0)

exit "$fail"
