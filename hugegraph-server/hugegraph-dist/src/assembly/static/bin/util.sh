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

function record_jvm_startup_diagnostics() {
    JVM_STARTUP_TIME=$(date -u +'%Y-%m-%d %H:%M:%S.%N UTC')
    JVM_STARTUP_LOG_OFFSET=$(stat -c %s ./logs/hugegraph-server.log 2>/dev/null || echo 0)
    JVM_STARTUP_STDOUT_OFFSET=$(stat -c %s ./logs/hugegraph-server-stdout.log 2>/dev/null || echo 0)
}

function print_jvm_thread_hint() {
    local kind
    kind=$(awk '
        /pthread_create.*\(EPERM\)|pthread_create.*Operation not permitted/ { denied = 1 }
        /Cannot create worker GC thread|pthread_create.*\(EAGAIN\)|pthread_create.*Resource temporarily unavailable/ { resources = 1 }
        END { if (denied) print "denied"; else if (resources) print "resources" }
    ')
    case "$kind" in
        denied)
            echo 'ERROR: JVM thread creation was denied (EPERM). Check the Docker host seccomp profile and security policy.' >&2
            echo 'To diagnose seccomp restrictions, retry with --security-opt seccomp=unconfined; use a compatible host/runtime profile for normal operation.' >&2
            ;;
        resources)
            echo 'ERROR: JVM could not create a thread. Possible causes include seccomp denial, insufficient memory, or process/thread limits.' >&2
            echo 'Look for pthread_create errors (EPERM/EAGAIN) in the JVM output: the container log, or logs/hugegraph-server-stdout.log with STDOUT_MODE=false.' >&2
            echo 'To diagnose seccomp restrictions, retry with --security-opt seccomp=unconfined; use a compatible host/runtime profile for normal operation.' >&2
            echo 'If the process limit is too low, set --ulimit nproc=65535:65535.' >&2
            ;;
        *) return 1 ;;
    esac
}

function diagnose_jvm_startup_failure() {
    local crash size offset
    if [[ -r ./logs/hugegraph-server-stdout.log ]]; then
        size=$(stat -c %s ./logs/hugegraph-server-stdout.log 2>/dev/null || echo 0)
        offset=$JVM_STARTUP_STDOUT_OFFSET
        [[ "$size" -ge "$offset" ]] || offset=0
        if tail -c +$((offset + 1)) ./logs/hugegraph-server-stdout.log | print_jvm_thread_hint; then
            return 0
        fi
    fi
    while IFS= read -r -d '' crash; do
        if [[ -r "$crash" ]] && print_jvm_thread_hint < "$crash"; then
            return 0
        fi
    done < <(find -H . ./logs -maxdepth 1 -type f -name 'hs_err_pid*.log' \
                 -newermt "$JVM_STARTUP_TIME" -print0 2>/dev/null)
    if [[ -r ./logs/hugegraph-server.log ]]; then
        size=$(stat -c %s ./logs/hugegraph-server.log 2>/dev/null || echo 0)
        offset=$JVM_STARTUP_LOG_OFFSET
        [[ "$size" -ge "$offset" ]] || offset=0
        tail -c +$((offset + 1)) ./logs/hugegraph-server.log | print_jvm_thread_hint || true
    fi
    return 0
}

function command_available() {
    local cmd=$1
    if command -v "$cmd" >/dev/null 2>&1; then
        return 0
    fi
    return 1
}

function configure_riscv64_libatomic() {
    local error_handler="${1:-}"
    if [[ "$(uname -s)" != "Linux" || "$(uname -m)" != "riscv64" ]]; then
        return 0
    fi

    if [[ "${LD_PRELOAD:-}" == *"libatomic.so.1"* ]]; then
        return 0
    fi

    local libatomic=""
    if command_available "ldconfig"; then
        libatomic=$(ldconfig -p 2>/dev/null | \
                    awk '/libatomic\.so\.1 .*=>/ && !path {path=$NF}
                         END {if (path) print path}')
    fi

    if [[ -z "$libatomic" ]]; then
        local candidate
        for candidate in /lib/riscv64-linux-gnu/libatomic.so.1 \
                         /usr/lib/riscv64-linux-gnu/libatomic.so.1 \
                         /lib64/lp64d/libatomic.so.1 \
                         /usr/lib64/lp64d/libatomic.so.1 \
                         /lib64/libatomic.so.1 \
                         /usr/lib64/libatomic.so.1; do
            if [[ -r "$candidate" ]]; then
                libatomic="$candidate"
                break
            fi
        done
    fi

    if [[ -z "$libatomic" ]]; then
        local message="RISC-V RocksDB requires libatomic.so.1; install libatomic1"
        if [[ -n "$error_handler" ]]; then
            "$error_handler" "$message"
        else
            echo "$message" >&2
        fi
        return 1
    fi

    export LD_PRELOAD="${LD_PRELOAD:+${LD_PRELOAD}:}${libatomic}"
}

# read a property from .properties file
function read_property() {
    # file path
    local file_name
    local property_name
    file_name=$1
    # replace "." to "\."
    property_name=$(echo "$2" | sed 's/\./\\\./g')
    cat "$file_name" | sed -n -e "s/^[ ]*//g;/^#/d;s/^$property_name[ ]*=[ ]*//p" | tail -1
}

function write_property() {
    local file=$1
    local key=$2
    local value=$3

    local os=$(uname)
    case $os in
        # Note: in mac os should use sed -i '' "xxx" to replace string,
        # otherwise prompt 'command c expects \ followed by text'.
        # See http://www.cnblogs.com/greedy-day/p/5952899.html
        Darwin) sed -i '' "s!$key=.*!$key=$value!g" "$file" ;;
        *) sed -i "s!$key=.*!$key=$value!g" "$file" ;;
    esac
}

function parse_yaml() {
    local file=$1
    local version=$2
    local module=$3

    cat "$file" | tr -d '\n {}'| awk -F',+|:' '''{
        pre="";
        for(i=1; i<=NF; ) {
            if(match($i, /version/)) {
                pre=$i;
                i+=1
            } else {
                result[pre"-"$i] = $(i+1);
                i+=2
            }
        }
    } END {for(e in result) {print e": "result[e]}}''' \
    | grep "$version-$module" | awk -F':' '{print $2}' | tr -d ' ' && echo
}

function process_num() {
    num=$(ps -ef | grep "$1" | grep -v grep | wc -l)
    return "$num"
}

function process_id() {
    pid=$(ps -ef | grep "$1" | grep -v grep | awk '{print $2}')
    return "$pid"
}

# Extract a validated TCP port from a configured server URL.
# Echoes the port on success.  Returns 1 when the value carries no usable port
# or is ambiguous, in which case the caller skips the preflight.
function parse_port_from_url() {
    local url="$1"

    # ServerOptions tolerates surrounding whitespace, so strip it first.
    url="${url#"${url%%[![:space:]]*}"}"
    url="${url%"${url##*[![:space:]]}"}"
    [[ -z "$url" ]] && return 1

    # The scheme is optional and case-insensitive.
    local scheme="" rest="$url"
    if [[ "$url" == *"://"* ]]; then
        scheme=$(echo "${url%%://*}" | tr '[:upper:]' '[:lower:]')
        rest="${url#*://}"
    fi

    # The authority ends at the first '/', '?' or '#'.
    local authority="${rest%%[/?#]*}"
    [[ -z "$authority" ]] && return 1

    # Drop any userinfo prefix; its colon would otherwise look like an
    # unbracketed IPv6 separator.
    authority="${authority##*@}"
    [[ -z "$authority" ]] && return 1

    local port=""
    if [[ "$authority" =~ ^\[[^]]*\](:([0-9]+))?$ ]]; then
        # Bracketed IPv6, with or without a port: [::1] or [::1]:8080
        port="${BASH_REMATCH[2]}"
    elif [[ "$authority" == *:*:* ]]; then
        # Unbracketed IPv6 is ambiguous: in "::1:8080" the trailing group may
        # be a port or another hextet.  Refuse to guess.
        # TODO(check_port): no preflight runs at all for this form.  If
        # ServerOptions ever guarantees a normalized bracketed value here, this
        # branch can resolve the port instead of skipping the check.
        echo "WARN: ambiguous IPv6 authority '$authority' in server URL;" \
             "use bracket notation such as [::1]:8080." >&2
        return 1
    elif [[ "$authority" == *:* ]]; then
        port="${authority##*:}"
    fi

    # Fall back to the scheme's default port.
    # TODO(check_port): a scheme-less value with no explicit port (e.g. plain
    # "127.0.0.1") has no derivable port, so it is skipped rather than guessed.
    # Reading the configured default from ServerOptions would close this gap.
    if [[ -z "$port" ]]; then
        case "$scheme" in
            http)  port="80" ;;
            https) port="443" ;;
            *)     return 1 ;;
        esac
    fi

    [[ "$port" =~ ^[0-9]+$ ]] || return 1
    # Normalise leading-zero forms textually; Java reads 08080 as decimal 8080.
    # Arithmetic conversion must not happen before the value is bounded: Bash
    # evaluates in 64-bit and wraps silently, so 18446744073709559616 would
    # otherwise pass the range check as port 8000.
    port="${port#"${port%%[!0]*}"}"
    [[ -z "$port" ]] && return 1
    (( ${#port} <= 5 )) || return 1
    (( port >= 1 && port <= 65535 )) || return 1

    echo "$port"
}

# Echo "busy", "free" or "unknown" for the given TCP port.
#
# The port is compared as text against the listener table, so the argument must
# already be normalised - parse_port_from_url() strips leading zeroes for this
# reason, and "08080" passed directly here would not match a listener on 8080.
#
# Detection is deliberately port-only, matching the conservative behaviour of
# the `lsof -i :PORT` call this replaces.  Reproducing kernel socket semantics
# in Bash - dual-stack IPV6_V6ONLY, wildcard versus specific binds, address
# canonicalisation - produced more wrong answers than it prevented, so we only
# ask "is anything already listening on this port?".
#
# Only LISTEN rows and only the local-address column are inspected, so an
# unrelated outbound connection to the same port number is never mistaken for
# a local listener.  A tool that is missing, fails, or yields no recognisable
# listener row reports "unknown" rather than "free", and the next probe is
# tried; the sole exception is `ss -H` succeeding with no output at all, which
# says positively that the host has no TCP listeners.
#
# TODO(check_port): port-only matching ignores the listener's address, so a
# listener bound to one local address (127.0.0.1:8080) reports the port busy
# even when the server would bind a different one (192.168.1.5:8080).  This is
# deliberate - it is what `lsof -i :PORT` did, and it fails safe - but it can
# refuse a bind that would have succeeded.  If that is reported in practice,
# revisit by comparing the local-address column instead of only its port.
#
# TODO(check_port): only the `ss` branch can tell "no listeners at all" from
# "table unreadable", because -H removes the header and leaves a zero exit with
# empty output as a positive signal.  Both netstat branches print headers that
# the parser drops, so an empty result there stays "unknown" and warns.
function port_listen_state() {
    local port="$1"
    local out
    local state
    local os
    os=$(uname)

    # $4 is the local address for both `ss -ltn` and BSD `netstat -an`.
    # Splitting on the last separator keeps IPv6 hextets (for example
    # [2001:db8::80]:443) from being misread as the port.
    local parser='
        NF >= 4 && (!want_listen || $NF == "LISTEN") {
            addr = $4
            cut = 0
            for (k = length(addr); k > 0; k--) {
                if (substr(addr, k, 1) == sep) { cut = k; break }
            }
            if (cut == 0) next
            rows++
            if (substr(addr, cut + 1) == port) { found = 1; exit }
        }
        END {
            if (found) print "busy"
            else if (rows > 0) print "free"
            else print "unknown"
        }'

    # Each probe answers only when it produced a usable listener table; an
    # inconclusive one falls through to the next rather than ending the search.
    if [[ "$os" == "Darwin" || "$os" == *BSD* ]]; then
        if command_available "netstat" && out=$(netstat -an -p tcp 2>/dev/null) \
           && [[ -n "$out" ]]; then
            state=$(echo "$out" | awk -v port="$port" -v sep="." -v want_listen=1 "$parser")
            case "$state" in
                busy|free) echo "$state"; return 0 ;;
            esac
        fi
    else
        # `ss -H -ltn` already restricts output to listening sockets, and -H
        # drops the header, so a zero exit with no output means "nothing is
        # listening" - the one case where empty is an answer, not a failure.
        if command_available "ss" && out=$(ss -H -ltn 2>/dev/null); then
            if [[ -z "$out" ]]; then
                echo "free"
                return 0
            fi
            state=$(echo "$out" | awk -v port="$port" -v sep=":" -v want_listen=0 "$parser")
            case "$state" in
                busy|free) echo "$state"; return 0 ;;
            esac
        fi
        if command_available "netstat" && out=$(netstat -ltn 2>/dev/null) \
           && [[ -n "$out" ]]; then
            state=$(echo "$out" | awk -v port="$port" -v sep=":" -v want_listen=1 "$parser")
            case "$state" in
                busy|free) echo "$state"; return 0 ;;
            esac
        fi
    fi

    # TODO(check_port): with neither ss nor netstat present there is no probe
    # left, so the preflight is permanently "unknown" and never detects a busy
    # port.  The published server images carry iproute2 for this reason, but a
    # hand-built minimal image can still ship neither.  A dependency-free
    # fallback would need a bounded connect, which was deliberately removed
    # here; adding one back means re-solving the hang this PR fixes.
    echo "unknown"
}

# Best-effort startup preflight.  Exits 1 when the configured port is already
# in use.  The server's own bind stays authoritative, so an inconclusive
# result only warns and lets startup proceed.
function check_port() {
    local url="$1"
    local port
    local state

    port=$(parse_port_from_url "$url") || return 0

    state=$(port_listen_state "$port")
    case "$state" in
        busy)
            echo "The port $port has already been used"
            exit 1
            ;;
        unknown)
            echo "WARN: could not determine whether port $port is free;" \
                 "continuing and letting the server bind decide." >&2
            ;;
    esac

    return 0
}

# Emit $1 as ONE complete POSIX shell word, INCLUDING the surrounding quotes.
# Callers should NOT add another pair of quotes:
#     /data/team's-logs  ->  '/data/team'\''s-logs'
#
function shell_quote() {
    local sq="'" repl="'\\''"
    printf "'%s'" "${1//$sq/$repl}"
}

# Validate a path-like value. $1=value  $2=label for the error  $3=crlf|cron|classpath
#   crlf      : reject CR/LF. Call on the RAW value (e.g. $OPTARG) BEFORE
#               canonicalize_dir/canonicalize_file.
#   cron      : crlf + reject '%'.
#   classpath : crlf + reject ':' and ';'. For a directory whose contents are
#               joined into a ':'-separated CLASSPATH (the plugins dir), where
#               a ':' in the path itself would split one entry into two bogus
#               ones. On Cygwin, hugegraph-server.sh converts that classpath
#               with 'cygpath -p -w', which re-delimits it on ';' instead, so a
#               ';' in the path would do the same splitting there.
function reject_unsafe_path() {
    case "$1" in
        *[$'\n\r']*)
            echo "ERROR: $2 must not contain CR/LF characters" >&2
            return 1 ;;
    esac

    case "$3" in
        cron)
            case "$1" in
                *%*)
                    echo "ERROR: $2 must not contain '%' (reserved by cron)" >&2
                    return 1 ;;
            esac ;;
        classpath)
            case "$1" in
                *:*)
                    echo "ERROR: $2 must not contain ':' (CLASSPATH separator)" >&2
                    return 1 ;;
                *';'*)
                    echo "ERROR: $2 must not contain ';' (CLASSPATH separator on Cygwin)" >&2
                    return 1 ;;
            esac ;;
    esac
    return 0
}

# Validate (cron rules) then quote. $1=value  $2=label. Prints the quoted word.
function cron_quote() {
    reject_unsafe_path "$1" "$2" cron || return 1
    shell_quote "$1"
}

# Fail fast when a required config file is missing or unreadable.
# read_property() returns an empty string in that case, which otherwise looks
# exactly like "the property is not set" and lets startup continue with silent
# defaults.
#   $1 = file   $2 = for error message
function ensure_file_readable() {
    local file="$1" description="$2"
    if [ ! -f "$file" ]; then
        echo "ERROR: missing $description: '$file'" >&2
        if [ -n "${CONF_OVERRIDE:-}" ]; then
            echo "       The conf dir passed with -c must contain the same files" >&2
            echo "       as the packaged conf directory." >&2
        fi
        return 1
    fi
    if [ ! -r "$file" ]; then
        echo "ERROR: unreadable $description: '$file'" >&2
        echo "       Check the file's ownership and permissions." >&2
        return 1
    fi
    return 0
}

# A relative path inside a config file is resolved by the JVM against the
# working directory, which the start scripts set to $TOP -- not against the
# directory the config file itself lives in. So when -c points at an external
# conf dir, a value such as 'graphs=./conf/graphs' still loads
# $TOP/conf/graphs and the operator's copy is ignored with no message at all.
# Refuse to start in such case when -c is set and say exactly what to change.
#   $1 = value read from the config   $2 = property name   $3 = config file
function reject_relative_conf_path() {
    local value="$1" property="$2" file="$3"
    # Only an overridden conf dir can disagree with the working directory.
    [ -z "${CONF_OVERRIDE:-}" ] && return 0
    [ -z "$value" ] && return 0
    case "$value" in
        /*) return 0 ;;
    esac
    # Build the suggestion: the stock values are written relative to $TOP (e.g.
    # './conf/graphs'), while $CONF_OVERRIDE already IS the conf dir, so drop a
    # leading './' and a leading 'conf/' to avoid suggesting '.../conf/conf/...'.
    local suggestion="${value#./}"
    suggestion="${suggestion#conf/}"
    echo "ERROR: '$property' is the relative path '$value' in $file." >&2
    echo "       Relative paths resolve against the working directory, so with" >&2
    echo "       -c '$CONF_OVERRIDE' this would silently keep using the packaged" >&2
    echo "       directory instead of your copy. Set '$property' to an absolute" >&2
    echo "       path (for example '$CONF_OVERRIDE/$suggestion')." >&2
    return 1
}

# Serialize concurrent cron edits (across both processes and scripts: start,
# stop and restart can all touch the crontab around the same time). Uses
# flock(1) when available; falls back to an atomic mkdir-based lock with a
# stale-lock timeout on systems without flock (e.g. stock macOS).
# NOTE: neither path is reentrant. A process that already holds this lock
# must not call crontab_lock_acquire (directly, or via crontab_append /
# crontab_remove) again before releasing it: flock(1) keys locks off the open
# file description, not the pid, so a second acquire from the SAME process
# blocks on itself for the full CRONTAB_LOCK_TIMEOUT_S and then fails.
# The lock file is keyed to the calling user's uid: a single shared name
# under /tmp would be created and owned by whichever user got there first,
# so every other account could then fail to open it (wrong owner, or a
# hardened fs.protected_regular sysctl, which blocks even root) with no
# obvious cause.
CRONTAB_LOCK_FILE="${TMPDIR:-/tmp}/.hugegraph-crontab-$(id -u).lock"
CRONTAB_LOCK_FD=9
CRONTAB_LOCK_TIMEOUT_S=30

function crontab_lock_acquire() {
    if command_available flock; then
        local open_err_file
        open_err_file=$(mktemp "${TMPDIR:-/tmp}/.hugegraph-crontab-lock-err.XXXXXX") || {
            echo "ERROR: cannot create temp file to open crontab lock" >&2
            return 1
        }
        if ! eval "exec ${CRONTAB_LOCK_FD}>\"\$CRONTAB_LOCK_FILE\"" 2>"$open_err_file"; then
            echo "ERROR: cannot open crontab lock file '$CRONTAB_LOCK_FILE': $(cat "$open_err_file")" >&2
            rm -f "$open_err_file"
            return 1
        fi
        rm -f "$open_err_file"
        if ! flock -w "$CRONTAB_LOCK_TIMEOUT_S" "$CRONTAB_LOCK_FD"; then
            eval "exec ${CRONTAB_LOCK_FD}>&-" 2>/dev/null
            echo "ERROR: timed out waiting for the crontab lock" >&2
            return 1
        fi
        return 0
    fi
    local lockdir="${CRONTAB_LOCK_FILE}.d" waited=0
    while ! mkdir -- "$lockdir" 2>/dev/null; do
        # If mtime can't be determined (stat lacks -c/-f, or the holder
        # removed lockdir in the gap between our failed mkdir and this stat),
        # do NOT assume epoch 0 / "infinitely old": that would make a
        # perfectly live, just-created lock look stale and get stolen.
        # Skip the staleness check instead and just retry after the sleep below.
        local mtime
        mtime=$(stat -c %Y "$lockdir" 2>/dev/null || stat -f %m "$lockdir" 2>/dev/null) || mtime=""
        if [ -n "$mtime" ]; then
            local age=$(( $(date +%s) - mtime ))
            if [ "$age" -gt "$CRONTAB_LOCK_TIMEOUT_S" ]; then
                rmdir -- "$lockdir" 2>/dev/null   # stale lock from a killed process
                continue
            fi
        fi
        sleep 1
        waited=$((waited + 1))
        if [ "$waited" -ge "$CRONTAB_LOCK_TIMEOUT_S" ]; then
            echo "ERROR: timed out waiting for the crontab lock" >&2
            return 1
        fi
    done
    return 0
}

function crontab_lock_release() {
    if command_available flock; then
        eval "exec ${CRONTAB_LOCK_FD}>&-" 2>/dev/null
    else
        rmdir -- "${CRONTAB_LOCK_FILE}.d" 2>/dev/null
    fi
}

# Print the current crontab to stdout. Returns 0 = table read (possibly
# empty), 1 = user has no crontab (not an error), 2 = read failure.
# A failure MUST NOT be confused with "empty": writing back an empty table
# that was really a read error would destroy every job the user has.
function crontab_list() {
    local err out
    err="$(mktemp -- "${TMPDIR:-/tmp}/cron-err.XXXXXX")" || return 2
    out="$(mktemp -- "${TMPDIR:-/tmp}/cron-out.XXXXXX")" || { rm -f -- "$err"; return 2; }
    chmod 600 -- "$err" "$out" 2>/dev/null
    if crontab -l >"$out" 2>"$err"; then
        cat -- "$out"
        rm -f -- "$err" "$out"
        return 0
    fi
    # "no crontab for <user>" on otherwise-empty stdout is simply an empty
    # table, not a failure.
    if [ ! -s "$out" ] && grep -qi 'no crontab' -- "$err"; then
        rm -f -- "$err" "$out"
        return 1
    fi
    echo "ERROR: cannot read the crontab: $(cat -- "$err")" >&2
    rm -f -- "$err" "$out"
    return 2
}

# Match only the command layout emitted by start-monitor.sh. Paths in
# an unrelated cron job's inline comment are not monitor commands.
function crontab_monitor_pattern() {
    local escaped word overrides schedule
    case "$1" in *[$'\n\r']*) return 1 ;; esac
    escaped="$(printf '%s' "${1#&& }" | sed 's/[][\\.^$*+?(){}|]/\\&/g')" || return 1
    word="('[^']*'([\\\\]''[^']*')*|[^[:blank:]';&|<>]+)"
    overrides="([[:blank:]]*&&[[:blank:]]*export[[:blank:]]+(CONF|LOGS|PID_FILE|PLUGINS)_OVERRIDE=$word)*"
    schedule='(([^#[:blank:]]+[[:blank:]]+){5}|@(reboot|annually|yearly|monthly|weekly|daily|midnight|hourly)[[:blank:]]+)'
    printf '^[[:blank:]]*%sexport[[:blank:]]+JAVA_HOME=%s%s[[:blank:]]*&&[[:blank:]]*%s[[:blank:]]*$\n' \
        "$schedule" "$word" "$overrides" "$escaped"
}

# crontab_append <line> [--monitor] [key ...]   keys default to <line>
# 0 = installed.  1 = a key already present (nothing written).
# 2 = crontab could not be read, locked or written.
#
# The crontab is kept in a temp FILE, not a shell variable, because command
# substitution strips trailing newlines, which can silently desync line-count
# reasoning. A trap guarantees the temp file and the lock are released even
# if the script is interrupted (Ctrl-C) mid-edit.
function crontab_append() {
    local job="${1:-}"; shift || true
    local keys=()
    if [ $# -gt 0 ]; then keys=("$@"); else keys=("$job"); fi
    local grep_mode=-F args=() k
    if [ "${keys[0]:-}" = "--monitor" ]; then
        grep_mode=-E
        keys=("${keys[@]:1}")
    fi
    for k in "${keys[@]}"; do
        if [ "$grep_mode" = -E ]; then
            k="$(crontab_monitor_pattern "$k")" || return 2
        fi
        args+=(-e "$k")
    done

    local table lock_held=0 prev_exit_trap
    table="$(mktemp -- "${TMPDIR:-/tmp}/cron-cur.XXXXXX")" || return 2
    chmod 600 -- "$table" 2>/dev/null
    # RETURN is this call's own cleanup; EXIT is process-global, so save any
    # trap the caller already had and chain it after ours. The handler clears
    # both traps once it runs so it cannot fire again on a later, unrelated
    # function return and reference locals that no longer exist.
    prev_exit_trap="$(trap -p EXIT)"
    trap '
        rm -f -- "$table" 2>/dev/null
        [ "$lock_held" -eq 1 ] && crontab_lock_release
        trap - RETURN EXIT
        eval "$prev_exit_trap"
    ' RETURN EXIT

    crontab_lock_acquire || return 2
    lock_held=1

    crontab_list >"$table"
    local rc=$?
    if [ "$rc" -eq 2 ]; then return 2; fi
    [ "$rc" -eq 1 ] && : >"$table"   # no crontab yet: start from an empty file

    if [ -s "$table" ] && grep "$grep_mode" "${args[@]}" -- "$table" >/dev/null 2>&1; then
        return 1
    fi

    # printf, not echo: a line starting with -n/-e or containing backslashes
    # must be written verbatim.
    printf '%s\n' "$job" >>"$table" || return 2
    if ! crontab -- "$table"; then
        return 2
    fi
    return 0
}

# crontab_remove [--monitor] <key> [key ...]
# Keys are literal substrings by default. --monitor matches a generated
# monitor command with one of the literal suffixes. Steps: lock -> read the table into a file -> if no key is present,
# return early without writing -> filter out matching lines into a second
# file -> install it with 'crontab' (or 'crontab -r' if nothing is left) ->
# re-read the table and confirm no key remains.
# 0 = removed, or nothing to remove to begin with.
# 1 = failed before any write was attempted (table verifiably untouched).
# 2 = a write was attempted but could not be confirmed (the install reported
#     an error, or the post-write verify failed/still shows a key) - the
#     caller should re-check manually rather than assume nothing happened.
#
# Same file-based read/filter/verify flow and the same interrupt-safe
# trap/lock pattern as crontab_append.
function crontab_remove() {
    local grep_mode=-F args=() k
    if [ "${1:-}" = "--monitor" ]; then
        grep_mode=-E
        shift
    fi
    [ $# -eq 0 ] && return 0
    for k in "$@"; do
        if [ "$grep_mode" = -E ]; then
            k="$(crontab_monitor_pattern "$k")" || return 1
        fi
        args+=(-e "$k")
    done

    local table kept lock_held=0 prev_exit_trap
    table="$(mktemp -- "${TMPDIR:-/tmp}/cron-cur.XXXXXX")" || return 1
    kept="$(mktemp -- "${TMPDIR:-/tmp}/cron-new.XXXXXX")" || { rm -f -- "$table"; return 1; }
    chmod 600 -- "$table" "$kept" 2>/dev/null
    prev_exit_trap="$(trap -p EXIT)"
    trap '
        rm -f -- "$table" "$kept" 2>/dev/null
        [ "$lock_held" -eq 1 ] && crontab_lock_release
        trap - RETURN EXIT
        eval "$prev_exit_trap"
    ' RETURN EXIT

    crontab_lock_acquire || return 1
    lock_held=1

    crontab_list >"$table"
    local rc=$?
    [ "$rc" -eq 1 ] && return 0   # no crontab at all -> nothing to remove
    [ "$rc" -ne 0 ] && return 1   # real read failure -> never write

    if [ ! -s "$table" ] || ! grep "$grep_mode" "${args[@]}" -- "$table" >/dev/null 2>&1; then
        return 0   # key not present -> nothing to remove
    fi

    grep "$grep_mode" -v "${args[@]}" -- "$table" >"$kept"
    local grep_rc=$?
    # 0 = some lines kept, 1 = all lines matched (an empty result is correct
    # here), anything else is a grep failure and must not reach crontab. No
    # write has happened yet, so this is still return 1.
    if [ "$grep_rc" -gt 1 ]; then
        echo "ERROR: failed to filter the crontab; leaving it unchanged" >&2
        return 1
    fi

    # From here on a write is attempted: any failure past this point is a
    # return 2 (unconfirmed), never a return 1 (table verifiably untouched).
    if [ -s "$kept" ]; then
        if ! crontab -- "$kept"; then
            echo "ERROR: failed to install the new crontab; state unconfirmed" >&2
            return 2
        fi
    else
        # Removing the last line. Portable way to clear a table; 'crontab -'
        # with empty stdin is implementation-defined.
        crontab -r 2>/dev/null || true
    fi

    # Verify against a fresh read. The install above already happened, so any
    # failure here can only report "unconfirmed", not "unchanged".
    crontab_list >"$table"
    rc=$?
    [ "$rc" -eq 1 ] && return 0
    if [ "$rc" -ne 0 ]; then
        echo "ERROR: could not verify the crontab after removal" >&2
        return 2
    fi
    if [ -s "$table" ] && grep "$grep_mode" "${args[@]}" -- "$table" >/dev/null 2>&1; then
        echo "ERROR: key still present in the crontab after removal" >&2
        return 2
    fi
    return 0
}

# wait_for_startup friendly_name host port timeout_s
function wait_for_startup() {
    local pid="$1"
    local server_name="$2"
    local server_url="$3"
    local timeout_s="$4"

    local now_s
    now_s=$(date '+%s')
    local stop_s=$((now_s + timeout_s))

    local status
    # Use a mktemp path: the caller's cwd (e.g. a read-only install root) may
    # not be writable, which would make curl itself fail before probing.
    local error_file_name=$(mktemp "${TMPDIR:-/tmp}/hugegraph_startup_error.XXXXXX") || return 1

    echo -n "Connecting to $server_name ($server_url)"
    while [ "$now_s" -lt "$stop_s" ]; do
        echo -n .
        process_status "$server_name" "$pid" >/dev/null
        if [ $? -eq 1 ]; then
            echo "Starting $server_name failed"
            if [ -e "$error_file_name" ]; then
                rm "$error_file_name"
            fi
            return 1
        fi

        # Bound each probe by the time left in the overall deadline: without
        # --max-time a single blackholed request blocks past ${timeout_s}s.
        # Refresh the clock after the process check and immediately before the
        # probe.  A stale loop-entry time must not grant curl a new one-second
        # budget when the overall deadline has already been reached.
        now_s=$(date '+%s')
        local remain_s=$((stop_s - now_s))
        [ "$remain_s" -le 0 ] && break
        local connect_s=$((remain_s < 5 ? remain_s : 5))
        status=$(curl -I -sS -k --connect-timeout "$connect_s" --max-time "$remain_s" \
                      -w "%{http_code}" -o /dev/null "$server_url" 2> "$error_file_name")
        if [[ "$status" -eq 200 || "$status" -eq 401 || "$status" -eq 403 ]]; then
            echo "OK"
            echo "Started [pid $pid]"
            if [ -e "$error_file_name" ]; then
                rm "$error_file_name"
            fi
            return 0
        fi

        # Pause for the retry interval, but never past the deadline: sleeping a
        # fixed 2s and only then re-reading the clock made a 1s timeout take 2s.
        # Nothing left to wait for means the deadline is spent, so stop here
        # rather than spin until the clock ticks past it.
        now_s=$(date '+%s')
        local sleep_s=$((stop_s - now_s))
        [ "$sleep_s" -le 0 ] && break
        [ "$sleep_s" -gt 2 ] && sleep_s=2
        sleep "$sleep_s"
        now_s=$(date '+%s')
    done

    echo ""
    if [ -e "$error_file_name" ]; then
        cat "$error_file_name"
        rm "$error_file_name"
    fi
    echo "The operation timed out(${timeout_s}s) when attempting to connect to $server_url" >&2
    return 1
}

# Return the remaining memory (MiB) under visible cgroup hard limits. Keep
# missing/unlimited controllers empty so ordinary host sizing stays unchanged.
function cgroup_free_memory() {
    local root="${1:-/sys/fs/cgroup}"
    local membership="${2:-/proc/self/cgroup}"
    local mountinfo="${3:-/proc/self/mountinfo}"
    local base="" path="" limit_file="" usage_file=""
    local version=""
    local id controllers member
    if [[ -r "$membership" ]]; then
        while IFS=: read -r id controllers member; do
            if [[ ",$controllers," == *,memory,* ]]; then
                base="$root/memory"
                path="$member"
                limit_file="memory.limit_in_bytes"
                usage_file="memory.usage_in_bytes"
                version="cgroup"
                break
            elif [[ "$id" == 0 && -z "$controllers" ]]; then
                base="$root"
                path="$member"
                limit_file="memory.max"
                usage_file="memory.current"
                version="cgroup2"
            fi
        done < "$membership"
    fi
    [[ -n "$base" ]] || return 0

    # Mount points and exposed roots need not use the conventional hierarchy.
    # The kernel escapes whitespace/backslashes in mountinfo path fields.
    local mount_root="" mountpoint="" mapped_path=""
    local fallback_base="" selected_root="" selected_path=""
    if [[ -r "$mountinfo" ]]; then
        while read -r mount_root mountpoint; do
            printf -v mountpoint '%b' "$mountpoint"
            printf -v mount_root '%b' "$mount_root"
            if [[ -z "$fallback_base" ]]; then
                fallback_base="$mountpoint"
            fi
            if [[ "$mount_root" == / ]]; then
                mapped_path="$path"
            elif [[ "$path" == "$mount_root" ]]; then
                mapped_path=/
            elif [[ "$path" == "$mount_root/"* ]]; then
                mapped_path="${path#"$mount_root"}"
            else
                continue
            fi
            [[ -d "$mountpoint$mapped_path" ]] || continue
            # Prefer the widest visible hierarchy so a delegated bind mount
            # cannot hide a tighter ancestor exposed by another matching mount.
            [[ -z "$selected_root" || ${#mount_root} -lt ${#selected_root} ]] || continue
            base="$mountpoint"
            selected_root="$mount_root"
            selected_path="$mapped_path"
        done < <(awk -v version="$version" '
            {
                split($0, parts, " - ");
                split(parts[2], tail, " ");
                if (tail[1] == version && (version == "cgroup2" ||
                    index("," tail[3] ",", ",memory,") > 0)) {
                    print $4, $5;
                }
            }' "$mountinfo")
        # Only use a namespace root after all membership mappings were tried.
        if [[ -n "$selected_root" ]]; then
            path="$selected_path"
        elif [[ -n "$fallback_base" ]]; then
            base="$fallback_base"
            path=/
        fi
    fi

    # A cgroup namespace can expose its own root while /proc still names a
    # host-relative membership. Fall back to the visible mount root in that
    # case; never follow a membership path out of the controller mount.
    local dir="$base"
    if [[ "$path" == /* && "$path" != *"/../"* && "$path" != */.. &&
          -d "$base$path" ]]; then
        dir="$base$path"
        dir="${dir%/}"
    fi
    local limit usage inactive available smallest=""
    local child child_min
    local cache_key=inactive_file
    local unlimited="" kernel_machine="" page_size=""
    if [[ "$version" == cgroup ]]; then
        cache_key=total_inactive_file
        # v1 exposes PAGE_COUNTER_MAX * PAGE_SIZE instead of "max".
        # LONG_BIT describes userspace, not the kernel. Personality can also
        # mask uname as 32-bit, so infer unlimited only from known 64-bit names.
        kernel_machine=$(uname -m 2>/dev/null) || true
        page_size=$(getconf PAGESIZE 2>/dev/null) || true
        if [[ "$page_size" =~ ^[1-9][0-9]*$ ]]; then
            case "$kernel_machine" in
                x86_64|aarch64|riscv64)
                    unlimited=$((9223372036854775807 / page_size * page_size)) ;;
            esac
        fi
    fi
    while :; do
        limit=""
        usage=""
        [[ ! -r "$dir/$limit_file" ]] || read -r limit < "$dir/$limit_file" || true
        if [[ -n "$unlimited" && "$limit" =~ ^[0-9]+$ ]] &&
                awk -v limit="$limit" -v unlimited="$unlimited" 'BEGIN {exit !(limit >= unlimited)}'; then
            limit=""
        fi
        if [[ "$limit" =~ ^[0-9]+$ ]]; then
            # Unknown usage under a known limit must not fall back to host memory.
            if [[ ! -r "$dir/$usage_file" ]] || ! read -r usage < "$dir/$usage_file" ||
                    [[ ! "$usage" =~ ^[0-9]+$ ]]; then
                echo 0
                return 0
            fi
            # Inactive file cache can be reclaimed on a warm restart. For v1,
            # use the hierarchical total so ancestor budgets include children.
            inactive=0
            if [[ -r "$dir/memory.stat" ]]; then
                inactive=$(awk -v key="$cache_key" '$1 == key {print $2; exit}' "$dir/memory.stat")
            fi
            [[ "$inactive" =~ ^[0-9]+$ ]] || inactive=0
            if [[ "$version" == cgroup2 && "$inactive" != 0 ]]; then
                # A child's protected cache cannot be reclaimed by this limit.
                # The target's own memory.min does not protect against its own reclaim.
                if [[ ! -r "$dir" || ! -x "$dir" ]]; then
                    # Known files can be readable while child enumeration is denied.
                    inactive=0
                else
                    for child in "$dir"/* "$dir"/.[!.]* "$dir"/..?*; do
                        [[ -d "$child" ]] || continue
                        # An unsearchable directory can hide a protected cgroup.
                        if [[ ! -x "$child" ]]; then
                            inactive=0
                            break
                        fi
                        [[ -e "$child/memory.current" && -e "$child/memory.max" ]] || continue
                        child_min=""
                        [[ ! -r "$child/memory.min" ]] || read -r child_min < "$child/memory.min" || true
                        if [[ "$child_min" != 0 ]]; then
                            inactive=0
                            break
                        fi
                    done
                fi
            fi
            # Inconsistent snapshots receive no cache credit. awk also avoids
            # shell integer overflow for v1's unlimited sentinel.
            available=$(awk -v limit="$limit" -v usage="$usage" -v inactive="$inactive" 'BEGIN {
                if (inactive > usage) inactive = 0;
                remaining = limit - (usage - inactive);
                printf "%.0f\n", (remaining > 0 ? int(remaining / 1048576) : 0);
            }')
            if [[ -z "$smallest" ]] || awk -v a="$available" -v b="$smallest" \
                    'BEGIN {exit !(a < b)}'; then
                smallest="$available"
            fi
        fi
        [[ "$dir" != "$base" && "$dir" == "$base/"* ]] || break
        dir="${dir%/*}"
    done
    [[ -z "$smallest" ]] || echo "$smallest"
    return 0
}

function free_memory() {
    local free=""
    local os=$(uname)
    if [ "$os" == "Linux" ]; then
        local mem_free=$(cat /proc/meminfo | grep -w "MemFree" | awk '{print $2}')
        local mem_buffer=$(cat /proc/meminfo | grep -w "Buffers" | awk '{print $2}')
        local mem_cached=$(cat /proc/meminfo | grep -w "Cached" | awk '{print $2}')
        if [[ "$mem_free" == "" || "$mem_buffer" == "" || "$mem_cached" == "" ]]; then
            echo "Failed to get free memory"
            exit 1
        fi
        free=$(expr "$mem_free" + "$mem_buffer" + "$mem_cached")
        free=$(expr "$free" / 1024)
        local cgroup_free=$(cgroup_free_memory)
        if [[ -n "$cgroup_free" ]] && awk -v a="$cgroup_free" -v b="$free" \
                'BEGIN {exit !(a < b)}'; then
            free="$cgroup_free"
        fi
    elif [ "$os" == "Darwin" ]; then
        local pages_free=$(vm_stat | awk '/Pages free/{print $0}' | awk -F'[:.]+' '{print $2}' | tr -d " ")
        local pages_inactive=$(vm_stat | awk '/Pages inactive/{print $0}' | awk -F'[:.]+' '{print $2}' | tr -d " ")
        local pages_available=$(expr "$pages_free" + "$pages_inactive")
        free=$(expr "$pages_available" \* 4096 / 1024 / 1024)
    else
        echo "Unsupported operating system $os"
        exit 1
    fi
    echo "$free"
}

function calc_xmx() {
    local min_mem=$1
    local max_mem=$2
    # Get machine available memory
    local free=$(free_memory)
    local half_free=$((free/2))

    local xmx=$min_mem
    if [[ "$free" -lt "$min_mem" ]]; then
        exit 1
    elif [[ "$half_free" -ge "$max_mem" ]]; then
        xmx=$max_mem
    elif [[ "$half_free" -lt "$min_mem" ]]; then
        xmx=$min_mem
    else
        xmx=$half_free
    fi
    echo $xmx
}

function remove_with_prompt() {
    local path=$1
    local tips=""

    if [ -d "$path" ]; then
        tips="Remove directory '$path' and all sub files [y/n]?"
    elif [ -f "$path" ]; then
        tips="Remove file '$path' [y/n]?"
    else
        return 0
    fi

    read -p "$tips " yn
    case $yn in
        [Yy]* ) rm -rf "$path";;
        * ) ;;
    esac
}

function ensure_path_writable() {
    local path=$1
    local error_handler="${2:-}"
    # Ensure input path exist
    if [ ! -d "${path}" ]; then
        mkdir -p "${path}"
    fi
    # Check for write permission
    if [ ! -w "${path}" ]; then
        local message="No write permission on directory ${path}"
        if [ -n "${error_handler}" ]; then
            "${error_handler}" "${message}"
        else
            echo "${message}"
        fi
        exit 1
    fi
}

# Canonicalize a (possibly relative) directory override into an absolute path.
#   $1 = path, $2 = mode (optional)
#   default    : create the directory if missing. -l and -o name directories the
#                scripts write into, so creating them is the expected setup step.
#   "nocreate" : resolve only. The directory is never created, and a missing one
#                is an error. Used for -c: a conf dir is only ever READ, so a
#                typo such as '-c /dat/conf' must fail here naming the wrong
#                directory, instead of silently creating an empty one and
#                failing later on a file missing inside it.
function canonicalize_dir() {
    local path="$1"
    local mode="${2:-create}"
    [ -z "$path" ] && return 0
    if [ "$mode" != "nocreate" ]; then
        mkdir -p "$path" 2>/dev/null
    elif [ ! -d "$path" ]; then
        echo "Error: no such directory '$path'" >&2
        exit 1
    fi
    (cd "$path" 2>/dev/null && pwd) || {
        echo "Error: cannot resolve path '$path'" >&2
        exit 1
    }
}

# Canonicalize a (possibly relative) file override (e.g. the pid file) into an
# absolute path.
#   $1 = path, $2 = mode (optional)
#   default    : create the parent directory if missing (start/restart scripts,
#                which have to be able to write the pid file afterwards).
#   "nocreate" : resolve only. The parent is never created, and a missing one
#                is an error. The stop scripts only ever READ the pid file, so
#                they must not leave an empty directory tree behind for a typo
#                such as '-i /var/run/hugegraf/server.pid'.
function canonicalize_file() {
    local path="$1"
    local mode="${2:-create}"
    [ -z "$path" ] && return 0
    local dir file abs_dir
    dir="$(dirname "$path")"
    file="$(basename "$path")"
    # In "nocreate" mode the parent is never created; a missing one then makes
    # the cd below fail, which reports the error and exits.
    if [ "$mode" != "nocreate" ]; then
        mkdir -p "$dir" 2>/dev/null
    fi
    abs_dir="$(cd "$dir" 2>/dev/null && pwd)" || {
        echo "Error: cannot resolve path '$path'" >&2
        exit 1
    }
    echo "$abs_dir/$file"
}

function get_ip() {
    local os=$(uname)
    local loopback="127.0.0.1"
    local ip=""
    case $os in
        Linux)
            if command_available "ifconfig"; then
                ip=$(ifconfig | grep 'inet addr:' | grep -v "$loopback" | cut -d: -f2 | awk '{ print $1}')
            elif command_available "ip"; then
                ip=$(ip addr | grep 'state UP' -A2 | tail -n1 | awk '{print $2}' | awk -F"/" '{print $1}')
            else
                ip=$loopback
            fi
            ;;
        FreeBSD|OpenBSD|Darwin)
            if command_available "ifconfig"; then
                ip=$(ifconfig | grep -E 'inet.[0-9]' | grep -v "$loopback" | awk '{ print $2}')
            else
                ip=$loopback
            fi
            ;;
        SunOS)
            if command_available "ifconfig"; then
                ip=$(ifconfig -a | grep inet | grep -v "$loopback" | awk '{ print $2} ')
            else
                ip=$loopback
            fi
            ;;
        *) ip=$loopback;;
    esac
    echo $ip
}

function download() {
    local path=$1
    local download_url=$2

    if [ ! -d "$path" ]; then
        mkdir -p "$path" || {
            echo "Failed to create directory: $path"
            exit 1
        }
    fi

    # Strip query/fragment so the on-disk name matches the server-side artifact.
    local filename tmp
    filename=$(basename "${download_url%%[?#]*}")
    local dest="${path}/${filename}"
    # mktemp, not $$: a PID is shared by concurrent background subshells.
    tmp=$(mktemp -- "${path}/.${filename}.XXXXXX") || {
        echo "Failed to create a temporary file in $path"
        return 1
    }

    if command_available "curl"; then
        # -o must appear before -- so it is parsed as an option, not an extra URL.
        if curl -fL -o "$tmp" -- "${download_url}"; then
            mv -f -- "$tmp" "$dest" || { rm -f -- "$tmp"; return 1; }
        else
            rm -f -- "$tmp"
            return 1
        fi
    elif command_available "wget"; then
        local -a progress_opt=()
        if wget --help 2>&1 | grep -q -- '--show-progress'; then
            progress_opt=(-q --show-progress)
        fi
        if wget ${progress_opt[@]+"${progress_opt[@]}"} -O "$tmp" -- "${download_url}"; then
            mv -f -- "$tmp" "$dest" || { rm -f -- "$tmp"; return 1; }
        else
            rm -f -- "$tmp"
            return 1
        fi
    else
        echo "Required curl or wget but they are unavailable"
        exit 1
    fi
}

function ensure_package_exist() {
    local path=$1
    local dir=$2
    local tar=$3
    local link=$4

    if [ ! -d "${path}/${dir}" ]; then
        if [ ! -f "${path}/${tar}" ]; then
            echo "Downloading the compressed package '${tar}'"
            if ! download "${path}" "${link}"; then
                echo "Failed to download, please ensure the network is available and link is valid"
                exit 1
            fi
            echo "[OK] Finished download"
        fi
        echo "Unzip the compressed package '$tar'"
        if ! tar -zxvf "${path}/${tar}" -C "${path}" >/dev/null 2>&1; then
            echo "Failed to unzip, please check the compressed package"
            exit 1
        fi
        echo "[OK] Finished unzip"
    fi
}

###########################################################################

# TODO(wait_for_shutdown): this loop has the same fixed-2s-then-check-the-clock
# shape wait_for_startup had, so it can also overrun its timeout by roughly one
# sleep interval.  Left alone here to keep this PR to the port preflight; the
# fix is the same remaining-deadline cap used above.
function wait_for_shutdown() {
    local process_name="$1"
    local pid="$2"
    local timeout_s="$3"

    local now_s=$(date '+%s')
    local stop_s=$((now_s + timeout_s))

    echo -n "Killing $process_name(pid $pid)" >&2
    while [ "$now_s" -le $stop_s ]; do
        echo -n .
        process_status "$process_name" "$pid" >/dev/null
        if [ $? -eq 1 ]; then
            echo "OK"
            return 0
        fi
        sleep 2
        now_s=$(date '+%s')
    done
    echo "$process_name shutdown timeout(exceeded $timeout_s seconds)" >&2
    return 1
}

function process_status() {
    local process_name="$1"
    local pid="$2"

    ps -p "$pid"
    if [ $? -eq 0 ]; then
        echo "$process_name is running with pid $pid"
        return 0
    else
        echo "The process $process_name does not exist"
        return 1
    fi
}

function kill_process() {
    local process_name="$1"
    local pid="$2"

    if [ -z "$pid" ]; then
        echo "The process $pid does not exist"
        return 0
    fi

    case "$(uname)" in
        CYGWIN*) taskkill /F /PID "$pid" ;;
        *)       kill "$pid" ;;
    esac
}

function kill_process_and_wait() {
    local process_name="$1"
    local pid="$2"
    local timeout_s="$3"

    kill_process "$process_name" "$pid"
    wait_for_shutdown "$process_name" "$pid" "$timeout_s"
}

function exit_with_usage_help(){
    echo "USAGE: $0 [-d true|false] [-g g1|G1|zgc|ZGC] [-m true|false] [-p true|false]" \
         "[-s true|false] [-j java_options] [-t timeout] [-y true|false]" \
         "[-c conf_dir] [-l logs_dir] [-o plugins_dir] [-i pid_file]"
    echo "Groovy policies are enabled by default. -s false does not disable script policies."
    echo "Without -g, JVM/caller collector selection applies. -j applies when JAVA_OPTIONS is empty."
    echo "Default/G1 tuning precedes caller options, so caller tuning values win."
    echo "Do not combine -g with a different collector in JAVA_OPTIONS or -j."
    exit 1
}
