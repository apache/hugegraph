#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Local regression tests for the cron serialization helpers in util.sh:
#   shell_quote, reject_unsafe_path, cron_quote,
#   crontab_append, crontab_remove.
# Runs the full suite against the Server, PD and Store copies of util.sh in
# turn, since each module ships its own copy
# No cluster, Java, or real crontab needed: `crontab` is replaced by a stub that
# reads/writes a temp file, so the invoking user's crontab is not touched.
# Run: bash test-cron-quote.sh

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Walk up to the repository root (the dir holding hugegraph-server/).
ROOT="$SCRIPT_DIR"
while [ "$ROOT" != "/" ] && [ ! -d "$ROOT/hugegraph-server" ]; do
    ROOT="$(dirname "$ROOT")"
done

MODULE_NAMES=(server pd store)
MODULE_UTILS=(
    "$ROOT/hugegraph-server/hugegraph-dist/src/assembly/static/bin/util.sh"
    "$ROOT/hugegraph-pd/hg-pd-dist/src/assembly/static/bin/util.sh"
    "$ROOT/hugegraph-store/hg-store-dist/src/assembly/static/bin/util.sh"
)

PASS=0
FAIL=0
SKIP=0

ok()   { echo "PASS: ${CURRENT_MODULE:+[$CURRENT_MODULE] }$1"; PASS=$((PASS+1)); }
bad()  { echo "FAIL: ${CURRENT_MODULE:+[$CURRENT_MODULE] }$1"; FAIL=$((FAIL+1)); }
skip() { echo "SKIP: $1"; SKIP=$((SKIP+1)); }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT


# ---- stub crontab ---------------------------------------------------------
STUB_DIR="$TMP/stubbin"
CRON_FILE="$TMP/crontab.txt"
mkdir -p "$STUB_DIR"
cat > "$STUB_DIR/crontab" <<EOF
#!/bin/sh
case "\$1" in
    -l)
        # Supports CRON_STUB_FAIL_READ_AT=N: the Nth '-l' call in this process
        # fails (prints nothing, exits 1), simulating a transient read error
        # either on the initial read or on crontab_remove's post-write verify.
        c=0
        [ -f "$TMP/cron-read-count" ] && c=\$(cat "$TMP/cron-read-count")
        c=\$((c + 1))
        echo "\$c" > "$TMP/cron-read-count"
        if [ -n "\${CRON_STUB_FAIL_READ_AT:-}" ] && [ "\$c" -eq "\$CRON_STUB_FAIL_READ_AT" ]; then
            echo "mocked read failure" >&2
            exit 1
        fi
        [ -f "$CRON_FILE" ] && cat "$CRON_FILE"; exit 0 ;;
    -r) rm -f "$CRON_FILE"; exit 0 ;;
    # Buffer all of stdin first, then replace: the real crontab does not truncate
    # the table while the producer (crontab -l) is still reading it.
    # CRON_STUB_FAIL_WRITE=1 simulates the install itself failing.
    -)  [ -n "\${CRON_STUB_FAIL_WRITE:-}" ] && exit 1
        cat > "$CRON_FILE.new" && mv "$CRON_FILE.new" "$CRON_FILE"; exit 0 ;;
    --) shift; [ -n "\${CRON_STUB_FAIL_WRITE:-}" ] && exit 1
        cp "\$1" "$CRON_FILE"; exit 0 ;;
esac
exit 1
EOF
chmod +x "$STUB_DIR/crontab"
export PATH="$STUB_DIR:$PATH"
: > "$CRON_FILE"

# Which POSIX shells to execute the serialized values through.
SHELLS="/bin/sh"
command -v dash >/dev/null 2>&1 && SHELLS="$SHELLS $(command -v dash)"
[ -x /bin/bash ] && SHELLS="$SHELLS /bin/bash"

run_suite() { # usage: run_suite MODULE_NAME UTIL_PATH
    local CURRENT_MODULE="$1"
    local UTIL="$2"
    # shellcheck disable=SC1090
    . "$UTIL"
    : > "$CRON_FILE"

# ---------------------------------------------------------------------------
echo "== A. shell_quote round-trips through each shell =="

# Values that must survive byte-for-byte. Built with $'..' so the odd ones are exact.
VALUES=(
    "/opt/hugegraph"
    "/var/log/Huge Graph"
    "/data/team's-logs"
    "/data/o''neill"
    "'leading-and-trailing'"
    "'"
    "''"
    '/data/a\b'
    '/data/a\'"'"'b'
    '/data/a\\b'
    '/tmp/$(touch PWNED)'
    '/tmp/`touch PWNED`'
    '/tmp/$HOME'
    '/a;touch PWNED;b'
    '/a&b|c>d<e'
    '/a*?[x]~#!(){}b'
    $'/tmp/tab\tsep'
    '/tmp/dq"x'
    "/tmp/-n"
    ""
)

for sh_bin in $SHELLS; do
    n=0
    for v in "${VALUES[@]}"; do
        n=$((n+1))
        q="$(shell_quote "$v")"
        # Execute exactly like cron would: hand the text to `sh -c`.
        got="$(cd "$TMP" && "$sh_bin" -c "V=$q; printf %s \"\$V\"" 2>&1)"
        if [ "$got" = "$v" ]; then
            ok "$(basename "$sh_bin") #$n round-trips: [$v]"
        else
            bad "$(basename "$sh_bin") #$n: want [$v] got [$got]"
        fi
    done
done
[ -e "$TMP/PWNED" ] && bad "a metacharacter value executed a command" \
    || ok "no metacharacter value was executed"

# An apostrophe is closed, escaped and reopened.
expected="'/data/team'\\''s-logs'"
got="$(shell_quote "/data/team's-logs")"
[ "$got" = "$expected" ] && ok "apostrophe is escaped -> $expected" || bad "apostrophe escaping: want $expected got $got"

# Callers must not need extra quotes: output is already one complete word.
case "$(shell_quote "a b")" in "'a b'") ok "output carries its own quotes" ;; *) bad "own quotes" ;; esac

# A trailing newline must be preserved by the quoting itself (no $( ) strip).
q="$(shell_quote $'x\n')"; [ "$q" = $'\'x\n\'' ] && ok "shell_quote keeps a trailing newline" \
    || bad "shell_quote lost trailing newline"
# (command substitution above strips only OUR capture; compare via printf -v to be exact)
printf -v q '%s' "$(shell_quote $'x\n'; printf .)"; q="${q%.}"
[ "$q" = $'\'x\n\'' ] && ok "shell_quote emits the newline inside the quotes" || bad "newline inside quotes"

# Should not emit bash-only ANSI-C quoting (dash cannot parse it).
for v in '/data/a\b' $'/tmp/nl\nx' "/data/team's"; do
    label="${v//$'\n'/<LF>}"
    case "$(shell_quote "$v")" in
        *\$\'*) bad "emitted \$'...' for [$label]" ;;
        *) ok "no \$'...' emitted for [$label]" ;;
    esac
done

# ---------------------------------------------------------------------------
echo "== B. reject_unsafe_path =="

expect_rc() { # desc want_rc value label mode
    local out rc
    out="$(reject_unsafe_path "$3" "$4" "$5" 2>&1 >/dev/null)"; rc=$?
    if [ "$rc" -eq "$2" ]; then ok "$1"; else bad "$1 (rc=$rc want=$2)"; fi
    LAST_ERR="$out"
}

expect_rc "crlf: plain path accepted"            0 "/opt/x" L crlf
expect_rc "crlf: LF rejected"                    1 $'/opt/x\ny' L crlf
expect_rc "crlf: CR rejected"                    1 $'/opt/x\ry' L crlf
expect_rc "crlf: trailing LF rejected"           1 $'/opt/x\n' L crlf
expect_rc "crlf: '%' still accepted (non-cron)"  0 "/opt/100%/x" L crlf
expect_rc "cron: plain path accepted"            0 "/opt/x" L cron
expect_rc "cron: '%' rejected"                   1 "/opt/100%/x" L cron
expect_rc "cron: LF rejected"                    1 $'/opt/x\ny' L cron
expect_rc "cron: apostrophe/space accepted"      0 "/data/team's logs" L cron
expect_rc "cron: empty accepted"                 0 "" L cron
expect_rc "classpath: plain path accepted"       0 "/opt/x" L classpath
expect_rc "classpath: ':' rejected"              1 "/data/a:b/plugins" L classpath
expect_rc "classpath: ';' rejected (Cygwin)"     1 "/data/a;b/plugins" L classpath
expect_rc "classpath: LF rejected"               1 $'/opt/x\ny' L classpath
expect_rc "classpath: '%' accepted (not cron)"   0 "/opt/100%/x" L classpath
expect_rc "classpath: space/apostrophe accepted" 0 "/data/team's plugins" L classpath
expect_rc "crlf: ':' accepted "    0 "/data/a:b" L crlf
expect_rc "cron: ':' accepted "    0 "/data/a:b" L cron

expect_rc "message names the label" 1 "a%b" "CONF_OVERRIDE" cron
case "$LAST_ERR" in *CONF_OVERRIDE*"%"*) ok "error mentions label and %" ;; *) bad "error text: $LAST_ERR" ;; esac
expect_rc "message for CR/LF" 1 $'a\nb' "LOGS_OVERRIDE" crlf
case "$LAST_ERR" in *LOGS_OVERRIDE*CR/LF*) ok "error mentions label and CR/LF" ;; *) bad "error text: $LAST_ERR" ;; esac

# Errors go to stderr, not stdout.
out="$(reject_unsafe_path $'a\nb' L crlf 2>/dev/null)"
[ -z "$out" ] && ok "diagnostics go to stderr only" || bad "diagnostic leaked to stdout"

# CR/LF must be checked on the raw value, before canonicalization: $( ) strips a
# trailing newline, so a check made afterwards would not see it.
raw=$'/tmp/x\n'
stripped="$(printf '%s' "$raw")"
reject_unsafe_path "$stripped" L crlf 2>/dev/null \
    && ok "a trailing LF is already gone after command substitution" \
    || bad "stripped value unexpectedly rejected"
reject_unsafe_path "$raw" L crlf 2>/dev/null \
    && bad "raw trailing-LF value must be rejected" \
    || ok "raw value with trailing LF is rejected"

# ---------------------------------------------------------------------------
echo "== C. cron_quote =="
q="$(cron_quote "/data/team's-logs" L)"; rc=$?
[ $rc -eq 0 ] && [ "$q" = "'/data/team'\\''s-logs'" ] && ok "cron_quote quotes valid input" || bad "cron_quote valid ($q)"
out="$(cron_quote "/a%b" L 2>/dev/null)"; rc=$?
[ $rc -ne 0 ] && [ -z "$out" ] && ok "cron_quote rejects '%' and prints nothing" || bad "cron_quote % (rc=$rc out=$out)"
out="$(cron_quote $'/a\nb' L 2>/dev/null)"; rc=$?
[ $rc -ne 0 ] && [ -z "$out" ] && ok "cron_quote rejects LF and prints nothing" || bad "cron_quote LF"

# ---------------------------------------------------------------------------
echo "== D. serialized job executes through sh with the right environment =="

# Build a job the same way start-monitor.sh does, but point the "monitor" at a
# probe script that records what it received, then run the saved line via sh -c.
for sh_bin in $SHELLS; do
    BASE="$TMP/it's a dir/with space"
    mkdir -p "$BASE/bin"
    PROBE="$BASE/bin/monitor-hugegraph.sh"
    cat > "$PROBE" <<'EOF'
#!/bin/sh
printf 'CONF=[%s]\nLOGS=[%s]\nPID=[%s]\nPLUG=[%s]\nJH=[%s]\n' \
    "$CONF_OVERRIDE" "$LOGS_OVERRIDE" "$PID_FILE_OVERRIDE" "$PLUGINS_OVERRIDE" "$JAVA_HOME"
EOF
    chmod +x "$PROBE"

    c="/data/team's conf"; l='/var/log/a\b'; p='/run/$HOME/pid'; o='/opt/`id`/plugins'; jh="/usr/lib/jvm/jdk 17's"
    job="*/1 * * * * export JAVA_HOME=$(cron_quote "$jh" JH) &&"
    job="$job export CONF_OVERRIDE=$(cron_quote "$c" C) &&"
    job="$job export LOGS_OVERRIDE=$(cron_quote "$l" L) &&"
    job="$job export PID_FILE_OVERRIDE=$(cron_quote "$p" P) &&"
    job="$job export PLUGINS_OVERRIDE=$(cron_quote "$o" O)"
    job="$job && $(cron_quote "$PROBE" M)"

    cmd="${job#\*/1 \* \* \* \* }"   # drop the 5 time fields: what cron hands to sh -c
    res="$("$sh_bin" -c "$cmd" 2>&1)"
    want="CONF=[$c]
LOGS=[$l]
PID=[$p]
PLUG=[$o]
JH=[$jh]"
    if [ "$res" = "$want" ]; then ok "$(basename "$sh_bin"): all six values survive execution"
    else bad "$(basename "$sh_bin"): got:
$res"; fi
done

# ---------------------------------------------------------------------------
echo "== E1. crontab_append / crontab_remove (stubbed crontab) =="

printf '%s\n' "# existing entry" "0 3 * * * /usr/bin/backup" > "$CRON_FILE"
BEFORE="$(cat "$CRON_FILE")"

TOP="$TMP/team's top"; mkdir -p "$TOP/bin"
KEY="$(cron_quote "$TOP/bin/monitor-hugegraph.sh" M)"   # what start-monitor.sh saves
JOB="*/1 * * * * export CONF_OVERRIDE=$(cron_quote "/data/team's conf" C) && $KEY"

crontab_append "$JOB"; rc=$?
[ $rc -eq 0 ] && grep -qF -- "$JOB" "$CRON_FILE" && ok "append wrote the entry" || bad "append (rc=$rc)"

crontab_append "$JOB"; rc=$?
[ $rc -ne 0 ] && ok "duplicate append is refused (rc=$rc)" || bad "duplicate append accepted"
[ "$(grep -cF -- "$JOB" "$CRON_FILE")" -eq 1 ] && ok "exactly one copy after duplicate add" || bad "duplicate entry written"

# The unquoted path does not match the serialized line when it contains an apostrophe.
RAW_KEY="$TOP/bin/monitor-hugegraph.sh"
grep -qF -- "$RAW_KEY" "$CRON_FILE" \
    && bad "unquoted key unexpectedly matches the serialized line" \
    || ok "unquoted key does not match an apostrophe install path"

# stop-monitor.sh derives the key with shell_quote; it must match what was saved.
STOP_KEY="$(shell_quote "$TOP/bin/monitor-hugegraph.sh")"
[ "$STOP_KEY" = "$KEY" ] && ok "stop key equals the saved key" || bad "stop key differs: $STOP_KEY vs $KEY"
crontab_remove "$STOP_KEY"; rc=$?
[ $rc -eq 0 ] && ok "remove succeeded for apostrophe install path" || bad "remove rc=$rc"
grep -qF -- "$JOB" "$CRON_FILE" && bad "job still present after remove" || ok "job removed"
[ "$(cat "$CRON_FILE")" = "$BEFORE" ] && ok "unrelated crontab lines untouched" || bad "other entries damaged"

crontab_remove "$STOP_KEY"; rc=$?
[ $rc -eq 0 ] && ok "removing an absent job is a no-op success" || bad "absent remove rc=$rc"

# printf, not echo: backslashes and a leading -n must be written verbatim.
: > "$CRON_FILE"
crontab_append '-n \t \\ literal'; rc=$?
[ "$(cat "$CRON_FILE")" = '-n \t \\ literal' ] && ok "append is literal (backslashes, leading -n)" \
    || bad "append mangled: $(cat "$CRON_FILE")"

# grep -F -- : a job beginning with '-' is a pattern, not an option.
crontab_append '-n \t \\ literal'; rc=$?
[ $rc -ne 0 ] && ok "duplicate detection works for a job starting with '-'" || bad "leading '-' broke grep"

# ---------------------------------------------------------------------------
echo "== E2. crontab_remove 3-way return code (0/1/2) =="

# rc=1: the very first read fails, so no write is ever attempted; the table
# must be left exactly as it was.
printf '%s\n' "# untouched" > "$CRON_FILE"
rm -f "$TMP/cron-read-count"
CRON_STUB_FAIL_READ_AT=1 crontab_remove "anykey"; rc=$?
[ $rc -eq 1 ] && [ "$(cat "$CRON_FILE")" = "# untouched" ] \
    && ok "rc=1: initial read failure leaves the table untouched" \
    || bad "rc=1 initial-read case (rc=$rc): $(cat "$CRON_FILE")"

# rc=2: the install itself fails. A write was attempted, so the function must
# report "unconfirmed" (2), not "untouched" (1), even though this stub happens
# to leave the file alone when the simulated install fails.
E2_KEY="e2-job-$$"
printf '%s\n' "# keep" "*/1 * * * * $E2_KEY" > "$CRON_FILE"
rm -f "$TMP/cron-read-count"
CRON_STUB_FAIL_WRITE=1 crontab_remove "$E2_KEY"; rc=$?
[ $rc -eq 2 ] && ok "rc=2: install failure is reported as unconfirmed" \
    || bad "rc=2 install-failure case (rc=$rc)"

# rc=2: the install succeeds (job IS removed) but the post-write verify read
# fails. The function must not claim rc=0/1 here since it cannot confirm
# anything - but the removal must still have gone through underneath.
printf '%s\n' "# keep" "*/1 * * * * $E2_KEY" > "$CRON_FILE"
rm -f "$TMP/cron-read-count"
CRON_STUB_FAIL_READ_AT=2 crontab_remove "$E2_KEY"; rc=$?
[ $rc -eq 2 ] && ok "rc=2: verify-read failure after a successful write is reported as unconfirmed" \
    || bad "rc=2 verify-read-failure case (rc=$rc)"
grep -qF -- "$E2_KEY" "$CRON_FILE" \
    && bad "rc=2 verify-read-failure: the job was not actually removed" \
    || ok "rc=2 verify-read-failure: the job was removed despite the unconfirmed return code"

# rc=0 sanity: the ordinary success path (no induced failures) still returns 0.
printf '%s\n' "# keep" "*/1 * * * * $E2_KEY" > "$CRON_FILE"
rm -f "$TMP/cron-read-count"
crontab_remove "$E2_KEY"; rc=$?
[ $rc -eq 0 ] && ok "rc=0: ordinary remove still succeeds" || bad "rc=0 sanity (rc=$rc)"
: > "$CRON_FILE"

# ---------------------------------------------------------------------------
echo "== F. legacy unquoted monitor line vs. current quoted form =="

# Older start-monitor.sh versions wrote the bare, unquoted path as the whole
# job's last word: "... && $TOP/bin/monitor-hugegraph.sh". Current start-/
# stop-monitor.sh pass both the quoted and unquoted forms as dedup/removal
# keys, so an in-place upgrade still recognizes and can remove that old line.
G_TOP="$TMP/legacy-top"; mkdir -p "$G_TOP/bin"
G_RAW="$G_TOP/bin/monitor-hugegraph.sh"
G_Q="$(shell_quote "$G_RAW")"
LEGACY_LINE="*/1 * * * * export JAVA_HOME=/usr/lib/jvm/jdk-17 && $G_RAW"

printf '%s\n' "# keep me" "$LEGACY_LINE" > "$CRON_FILE"
G_SNAP_COUNT="$(wc -l < "$CRON_FILE")"

# A fresh install with different exported vars (e.g. CONF_OVERRIDE newly set)
# builds a different full line, but keying on $G_Q/$G_RAW must still detect
# the legacy line as the "same" job and refuse to add a second one.
NEW_LINE="*/1 * * * * export JAVA_HOME=/usr/lib/jvm/jdk-17 && export CONF_OVERRIDE='/data/conf' && $G_Q"
crontab_append "$NEW_LINE" "$G_Q" "$G_RAW"; rc=$?
[ $rc -ne 0 ] && ok "append detects the legacy unquoted line as a duplicate" \
    || bad "append did not detect the legacy line (rc=$rc)"
[ "$(wc -l < "$CRON_FILE")" -eq "$G_SNAP_COUNT" ] && ok "no second job was installed alongside the legacy one" \
    || bad "a second job was installed: $(cat "$CRON_FILE")"

# Removing with both keys must delete the legacy (unquoted) line.
crontab_remove "$G_Q" "$G_RAW"; rc=$?
[ $rc -eq 0 ] && ok "remove succeeds with quoted+unquoted keys" || bad "remove rc=$rc"
grep -qF -- "$G_RAW" "$CRON_FILE" && bad "legacy unquoted line still present after remove" \
    || ok "legacy unquoted line was removed"
grep -qF -- "# keep me" "$CRON_FILE" && ok "unrelated crontab lines untouched" || bad "unrelated line lost"

# Removing with ONLY the quoted key must NOT match the legacy unquoted line
# (this is the bug the fix addresses): confirms the old behavior would have
# left the stale entry in place.
printf '%s\n' "$LEGACY_LINE" > "$CRON_FILE"
crontab_remove "$G_Q"; rc=$?
[ $rc -eq 0 ] && grep -qF -- "$G_RAW" "$CRON_FILE" \
    && ok "quoted-only key leaves the legacy unquoted line (demonstrates the gap)" \
    || bad "quoted-only key unexpectedly removed/altered the legacy line"

# ---- real scripts: start-monitor.sh must not duplicate, stop-monitor.sh must remove ----
SM="$(cd "$(dirname "$UTIL")" && pwd)/start-monitor.sh"
STOPM="$(cd "$(dirname "$UTIL")" && pwd)/stop-monitor.sh"
if [ -f "$SM" ] && [ -f "$STOPM" ]; then
    RTOP="$TMP/real-top-$CURRENT_MODULE"; mkdir -p "$RTOP/bin"
    # Resolve symlinks now (e.g. macOS /var -> /private/var): start-monitor.sh's
    # abs_path() uses `cd -P`, so TOP inside the script is the physical path.
    # Keeping $RTOP logical here would make our expected key never match the
    # one the script actually serializes.
    RTOP="$(cd -P "$RTOP" && pwd)"
    cp "$SM" "$STOPM" "$UTIL" "$RTOP/bin/"
    cat > "$RTOP/bin/monitor-hugegraph.sh" <<'EOF'
#!/bin/sh
exit 0
EOF
    chmod +x "$RTOP/bin/monitor-hugegraph.sh"
    LEGACY_REAL="*/1 * * * * export JAVA_HOME=/usr && $RTOP/bin/monitor-hugegraph.sh"
    UNRELATED="*/1 * * * * export JAVA_HOME=/usr && /bin/true # && $RTOP/bin/monitor-hugegraph.sh"
    printf '%s\n' "$UNRELATED" > "$CRON_FILE"
    JAVA_HOME=/usr bash "$RTOP/bin/start-monitor.sh" >/dev/null 2>&1
    [ "$(wc -l < "$CRON_FILE")" -eq 2 ] \
        && ok "an inline comment does not prevent installing the monitor" \
        || bad "inline comment was mistaken for an installed monitor"
    bash "$RTOP/bin/stop-monitor.sh" >/dev/null 2>&1
    [ "$(cat "$CRON_FILE")" = "$UNRELATED" ] \
        && ok "stopping the monitor preserves an unrelated command with an inline comment" \
        || bad "stopping the monitor altered an unrelated command"
    LEGACY_HOURLY="@hourly export JAVA_HOME=/usr && $RTOP/bin/monitor-hugegraph.sh"
    LEGACY_HASH="*/1 * * * * export JAVA_HOME=/opt/jdk#17 && $RTOP/bin/monitor-hugegraph.sh"
    SPACED_JOB="*/1 * * * * export JAVA_HOME='/usr'  "$'\t'"&&  $(shell_quote "$RTOP/bin/monitor-hugegraph.sh") # pidfile:default"
    for legacy_job in "$LEGACY_REAL" "$LEGACY_REAL # pidfile:default" "$LEGACY_HOURLY" \
                      "$LEGACY_HASH" "$SPACED_JOB"; do
        printf '%s\n' "$legacy_job" > "$CRON_FILE"
        JAVA_HOME=/usr PID_FILE_OVERRIDE="$RTOP/other.pid" bash "$RTOP/bin/start-monitor.sh"
        cp "$CRON_FILE" "$TMP/legacy-with-other"
        JAVA_HOME=/usr bash "$RTOP/bin/start-monitor.sh" >/dev/null 2>&1
        cmp -s "$TMP/legacy-with-other" "$CRON_FILE" \
            && ok "start-monitor.sh does not duplicate an existing legacy-format job" \
            || bad "start-monitor.sh duplicated the job: $(cat "$CRON_FILE")"

        bash "$RTOP/bin/stop-monitor.sh" >/dev/null 2>&1
        [ "$(wc -l < "$CRON_FILE")" -eq 1 ] && grep -qF -- "$RTOP/other.pid" "$CRON_FILE" \
            && ok "stop-monitor.sh removes the legacy-format job and keeps the other instance" \
            || bad "stop-monitor.sh left the wrong jobs: $(cat "$CRON_FILE")"
    done

    # Regression: a shorter install's path must not be treated as "already
    # installed"/"found" just because it is a literal SUBSTRING of a longer,
    # unrelated install's path (e.g. /opt/hg vs /data/opt/hg). The legacy key
    # must be anchored with "&& " so grep -F cannot cross a path boundary.
    SHORT_TOP="$TMP/opt-hg-$CURRENT_MODULE"; mkdir -p "$SHORT_TOP/bin"
    SHORT_TOP="$(cd -P "$SHORT_TOP" && pwd)"
    cp "$SM" "$STOPM" "$UTIL" "$SHORT_TOP/bin/"
    cat > "$SHORT_TOP/bin/monitor-hugegraph.sh" <<'EOF'
#!/bin/sh
exit 0
EOF
    chmod +x "$SHORT_TOP/bin/monitor-hugegraph.sh"

    # LONG_TOP is constructed so that $SHORT_TOP is a literal SUFFIX of
    # $LONG_TOP: this guarantees "$SHORT_TOP/bin/monitor-hugegraph.sh" is a
    # substring of "$LONG_TOP/bin/monitor-hugegraph.sh", reproducing the
    # exact /opt/hg-inside-/data/opt/hg collision from the review.
    LONG_TOP="$TMP/data-prefix-$CURRENT_MODULE$SHORT_TOP"; mkdir -p "$LONG_TOP/bin"
    LONG_TOP="$(cd -P "$LONG_TOP" && pwd)"
    cp "$SM" "$STOPM" "$UTIL" "$LONG_TOP/bin/"
    cat > "$LONG_TOP/bin/monitor-hugegraph.sh" <<'EOF'
#!/bin/sh
exit 0
EOF
    chmod +x "$LONG_TOP/bin/monitor-hugegraph.sh"

    # Install the LONG path's job first (simulating it was already running).
    : > "$CRON_FILE"
    JAVA_HOME=/usr bash "$LONG_TOP/bin/start-monitor.sh" >/dev/null 2>&1
    LONG_COUNT_AFTER_FIRST="$(wc -l < "$CRON_FILE")"

    # Now install the SHORT path's job: its path is a substring of the long
    # path's job line, so an unanchored key would wrongly call this a dup.
    JAVA_HOME=/usr bash "$SHORT_TOP/bin/start-monitor.sh" >/dev/null 2>&1
    [ "$(wc -l < "$CRON_FILE")" -eq $((LONG_COUNT_AFTER_FIRST + 1)) ] \
        && ok "start-monitor.sh for a shorter path installs alongside a longer, unrelated path's job" \
        || bad "start-monitor.sh wrongly treated the shorter path's job as a duplicate: $(cat "$CRON_FILE")"
    grep -qF -- "$LONG_TOP/bin/monitor-hugegraph.sh" "$CRON_FILE" \
        && ok "the longer path's job is still present" \
        || bad "the longer path's job was lost"

    # Verify presence/absence using the SAME anchored form start-monitor.sh
    # actually writes ("&& 'quoted path'"), not the bare path: a bare-path
    # grep -F is itself unanchored and would wrongly match as a substring of
    # the LONG path's line (which legitimately contains the SHORT path as a
    # suffix), producing a false "still present" here.
    SHORT_ANCHORED="&& $(shell_quote "$SHORT_TOP/bin/monitor-hugegraph.sh")"
    LONG_ANCHORED="&& $(shell_quote "$LONG_TOP/bin/monitor-hugegraph.sh")"

    # stop-monitor.sh for the SHORT path must remove only its own job, not
    # the longer, unrelated path's job.
    bash "$SHORT_TOP/bin/stop-monitor.sh" >/dev/null 2>&1
    grep -qF -- "$SHORT_ANCHORED" "$CRON_FILE" \
        && bad "stop-monitor.sh left the shorter path's own job in place" \
        || ok "stop-monitor.sh removed the shorter path's own job"
    grep -qF -- "$LONG_ANCHORED" "$CRON_FILE" \
        && ok "stop-monitor.sh for the shorter path did not remove the longer, unrelated path's job" \
        || bad "stop-monitor.sh wrongly removed the longer path's unrelated job"
fi
: > "$CRON_FILE"

# ---------------------------------------------------------------------------
echo "== G. rejected input never changes the existing crontab =="

printf '%s\n' "# keep me" "5 5 * * * /bin/true" > "$CRON_FILE"
SNAP="$(cat "$CRON_FILE")"

# Reproduce start-monitor.sh's flow.
build_and_append() {
    local q
    q="$(cron_quote "$1" CONF_OVERRIDE)" || return 1
    crontab_append "*/1 * * * * export CONF_OVERRIDE=$q"
}
build_and_append "/opt/100%/conf";  rc=$?
[ $rc -ne 0 ] && [ "$(cat "$CRON_FILE")" = "$SNAP" ] && ok "'%' rejected, crontab unchanged" || bad "'%' flow (rc=$rc)"
build_and_append $'/opt/x\n* * * * * evil'; rc=$?
[ $rc -ne 0 ] && [ "$(cat "$CRON_FILE")" = "$SNAP" ] && ok "newline-injection rejected, crontab unchanged" || bad "LF flow (rc=$rc)"
grep -q evil "$CRON_FILE" && bad "injected job reached crontab" || ok "no injected job in crontab"

# start-monitor.sh itself: wrong order of validation must exit non-zero w/o touching cron.
# Only Server ships start-monitor.sh; PD/Store have no monitor script, so this
# check is naturally skipped for those modules via the -f guard below.
SM="$(cd "$(dirname "$UTIL")" && pwd)/start-monitor.sh"
if [ -f "$SM" ]; then
    out="$(JAVA_HOME=/usr CONF_OVERRIDE='/opt/100%/conf' bash "$SM" 2>&1)"; rc=$?
    [ $rc -ne 0 ] && [ "$(cat "$CRON_FILE")" = "$SNAP" ] \
        && ok "start-monitor.sh exits non-zero and leaves crontab unchanged on '%'" \
        || bad "start-monitor.sh with '%' (rc=$rc): $out"
fi
}

for i in "${!MODULE_NAMES[@]}"; do
    name="${MODULE_NAMES[$i]}"
    util="${MODULE_UTILS[$i]}"
    if [ ! -f "$util" ]; then
        skip "$name: util.sh not found at $util"
        continue
    fi
    echo "---- module: $name ($util) ----"
    run_suite "$name" "$util"
done

# ---------------------------------------------------------------------------
echo
echo "Shells exercised: $SHELLS"
command -v dash >/dev/null 2>&1 || echo "NOTE: dash not installed here; run on Debian/Ubuntu/CI to cover it."
echo "Passed: $PASS  Failed: $FAIL  Skipped: $SKIP"
[ "$FAIL" -eq 0 ]
