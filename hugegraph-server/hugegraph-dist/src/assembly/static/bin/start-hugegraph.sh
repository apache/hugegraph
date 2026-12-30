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

OPEN_MONITOR="false"
OPEN_SECURITY_CHECK="true"
# change to "true" to enable telemetry(Trace) by default
OPEN_TELEMETRY="false"
DAEMON="true"
#VERBOSE=""
GC_OPTION=""
USER_OPTION=""
SERVER_STARTUP_TIMEOUT_S=30

# TODO: move abs_path function to shell like util.sh
function abs_path() {
    local CDPATH=
    SOURCE="${BASH_SOURCE[0]}"
    while [[ -h "$SOURCE" ]]; do
        DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
        SOURCE="$(readlink "$SOURCE")"
        [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
    done
    cd -P "$(dirname "$SOURCE")" && pwd
}

BIN=$(abs_path)
TOP="$(cd "$BIN"/../ && pwd)"
CONF="$TOP/conf"
LOGS="$TOP/logs"
SCRIPTS="$TOP/scripts"
PID_FILE="$BIN/pid"

. "$BIN"/util.sh

# Note: keep ':' in the end of the string to indicate the option needs a value
while getopts "d:g:m:p:s:j:t:y:" arg; do
    case ${arg} in
        d) DAEMON="$OPTARG" ;;
        g) GC_OPTION="$OPTARG" ;;
        m) OPEN_MONITOR="$OPTARG" ;;
        p) PRELOAD="$OPTARG" ;;
        s) OPEN_SECURITY_CHECK="$OPTARG" ;;
        j) USER_OPTION="$OPTARG" ;;
        t) SERVER_STARTUP_TIMEOUT_S="$OPTARG" ;;
        # Telemetry is used to collect metrics, traces and logs
        y) OPEN_TELEMETRY="$OPTARG" ;;
        # Note: update usage info when the params changed
        ?) exit_with_usage_help ;;
    esac
done

if [[ "$OPEN_MONITOR" != "true" && "$OPEN_MONITOR" != "false" ]]; then
    exit_with_usage_help
fi

if [[ "$OPEN_SECURITY_CHECK" != "true" && "$OPEN_SECURITY_CHECK" != "false" ]]; then
    exit_with_usage_help
fi

GREMLIN_SERVER_URL=$(read_property "$CONF/rest-server.properties" "gremlinserver.url")
if [ -z "$GREMLIN_SERVER_URL" ]; then
    GREMLIN_SERVER_URL="http://127.0.0.1:8182"
fi
REST_SERVER_URL=$(read_property "$CONF/rest-server.properties" "restserver.url")

check_port "$GREMLIN_SERVER_URL"
check_port "$REST_SERVER_URL"

# Note: Only download hugegraph-server.keystore when we config https (check the conf file)
if [[ $REST_SERVER_URL == https* && ! -e "${CONF}/hugegraph-server.keystore" ]]; then
    download "${CONF}" "https://github.com/apache/hugegraph-doc/raw/binary-1.5/dist/server/hugegraph-server.keystore"
fi

if [ ! -d "$LOGS" ]; then
    mkdir -p "$LOGS"
fi

GREMLIN_SERVER_CONF="gremlin-server.yaml"
if [[ $PRELOAD == "true" ]]; then
    GREMLIN_SERVER_CONF="gremlin-server-preload.yaml"
    EXAMPLE_SCRIPT="example-preload.groovy"
    cp -f "${CONF}"/gremlin-server.yaml "${CONF}/${GREMLIN_SERVER_CONF}" || exit 1
    cp -f "${SCRIPTS}"/example.groovy "${SCRIPTS}/${EXAMPLE_SCRIPT}" || exit 1
    sed -i -e "s/empty-sample.groovy/$EXAMPLE_SCRIPT/g" "${CONF}/${GREMLIN_SERVER_CONF}" || exit 1
    sed -i -e '/registerBackends/d; /serverStarted/d' "${SCRIPTS}/${EXAMPLE_SCRIPT}" || exit 1
fi

function forward_signal_and_wait() {
    local signal="$1"
    local exit_code="$2"

    # A process-group signal and the entrypoint's forwarding can arrive twice.
    # Keep the wrapper alive until it has reaped its child in either case.
    trap '' SIGHUP SIGINT SIGQUIT SIGTERM
    if kill -0 "$PID" 2>/dev/null; then
        kill "-$signal" "$PID" 2>/dev/null || true
        # The foreground wait is interrupted before the trap runs, so retry
        # until the child has exited and been reaped.
        while kill -0 "$PID" 2>/dev/null; do
            wait "$PID" 2>/dev/null || true
        done
    fi
    exit "$exit_code"
}

if [[ $DAEMON == "true" ]]; then
    echo "Starting HugeGraphServer in daemon mode..."
    "${BIN}"/hugegraph-server.sh "${CONF}/${GREMLIN_SERVER_CONF}" "${CONF}"/rest-server.properties \
    "${OPEN_SECURITY_CHECK}" "${USER_OPTION}" "${GC_OPTION}" "${OPEN_TELEMETRY}" &

    PID="$!"
    # Write pid to file
    echo "$PID" > "$PID_FILE"

    trap 'kill $PID; exit' SIGHUP SIGINT SIGQUIT SIGTERM

    wait_for_startup ${PID} 'HugeGraphServer' "$REST_SERVER_URL/graphs" "${SERVER_STARTUP_TIMEOUT_S}" || {
        if [[ "${STDOUT_MODE:-false}" == "true" ]]; then
            echo "See the container logs ('docker logs' or 'kubectl logs') for HugeGraphServer log output." >&2
        else
            echo "See $LOGS/hugegraph-server.log for HugeGraphServer log output." >&2
        fi
        exit 1
    }
    disown

    if [ "$OPEN_MONITOR" == "true" ]; then
        if ! "$BIN"/start-monitor.sh; then
            echo "Failed to open monitor, please start it manually"
        fi
        echo "An HugeGraphServer monitor task has been append to crontab"
    fi
else
    echo "Starting HugeGraphServer in foreground mode..."
    "${BIN}"/hugegraph-server.sh "${CONF}/${GREMLIN_SERVER_CONF}" "${CONF}"/rest-server.properties \
    "${OPEN_SECURITY_CHECK}" "${USER_OPTION}" "${GC_OPTION}" "${OPEN_TELEMETRY}" &
    PID="$!"
    # Write pid to file
    echo "$PID" > "$PID_FILE"
    trap 'forward_signal_and_wait HUP 129' SIGHUP
    # The background JVM can inherit an ignored SIGINT disposition, so use
    # SIGTERM to guarantee that Ctrl-C shuts it down while retaining exit 130.
    trap 'forward_signal_and_wait TERM 130' SIGINT
    # Forward TERM instead of QUIT: the JVM only dumps threads on SIGQUIT
    # and keeps running, which would leave the wait loop below stuck.
    trap 'forward_signal_and_wait TERM 131' SIGQUIT
    trap 'forward_signal_and_wait TERM 143' SIGTERM
    wait $PID
    exit $?
fi
