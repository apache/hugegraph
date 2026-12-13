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
CLOSE_MONITOR="true"

while getopts "i:m:" arg; do
    case ${arg} in
        i) PID_FILE_OVERRIDE="$OPTARG" ;;
        m) CLOSE_MONITOR="$OPTARG" ;;
        ?) echo "USAGE: $0 [-i pid_file] [-m true|false]" && exit 1 ;;
    esac
done

if [[ "$CLOSE_MONITOR" != "true" && "$CLOSE_MONITOR" != "false" ]]; then
    echo "USAGE: $0 [-i pid_file] [-m true|false]"
    exit 1
fi

abs_path() {
    SOURCE="${BASH_SOURCE[0]}"
    while [ -h "$SOURCE" ]; do
        DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
        SOURCE="$(readlink "$SOURCE")"
        [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
    done
    echo "$( cd -P "$( dirname "$SOURCE" )" && pwd )"
}

BIN=$(abs_path)
TOP="$(cd "$BIN"/../ && pwd)"

. "$BIN"/util.sh

reject_unsafe_path "$PID_FILE_OVERRIDE" "-i pid file" crlf || exit 1

# Resolve to the same absolute path start-hugegraph.sh wrote. "nocreate":
# stop only reads the pid file
PID_FILE_OVERRIDE="$(canonicalize_file "$PID_FILE_OVERRIDE" nocreate)" || exit 1

PID_FILE="${PID_FILE_OVERRIDE:-$BIN/pid}"
SERVER_SHUTDOWN_TIMEOUT_S=10

export PID_FILE_OVERRIDE

if [ "$CLOSE_MONITOR" == "true" ]; then
    if ! "$BIN"/stop-monitor.sh; then
        # TODO: If remove monitor failed, should continue kill process?
        echo "Failed to close monitor, please stop it manually via crontab -e"
    else
        echo "The HugeGraphServer monitor has been closed"
    fi
fi

if [ ! -f "${PID_FILE}" ]; then
    echo "The pid file $PID_FILE doesn't exist"
    exit 1
fi

PID=$(cat "$PID_FILE")

if ! kill_process_and_wait "HugeGraphServer" "$PID" "$SERVER_SHUTDOWN_TIMEOUT_S"; then
    exit 1
fi

rm "$PID_FILE"
