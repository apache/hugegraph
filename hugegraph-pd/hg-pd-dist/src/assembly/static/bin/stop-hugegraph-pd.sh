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

abs_path() {
    SOURCE="${BASH_SOURCE[0]}"
    while [ -h "$SOURCE" ]; do
        DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
        SOURCE="$(readlink "$SOURCE")"
        [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
    done
    echo "$( cd -P "$( dirname "$SOURCE" )" && pwd )"
}

while getopts "i:" arg; do
    case ${arg} in
        i) PID_FILE_OVERRIDE="$OPTARG" ;;
        ?) echo "USAGE: $0 [-i pid_file]" && exit 1 ;;
    esac
done

BIN=$(abs_path)
TOP="$(cd "$BIN"/../ && pwd)"

. "$BIN"/util.sh

reject_unsafe_path "$PID_FILE_OVERRIDE" "-i pid file" crlf || exit 1

# Resolve to the same absolute path start-hugegraph-pd.sh wrote. "nocreate":
# stop only reads the pid file
PID_FILE_OVERRIDE="$(canonicalize_file "$PID_FILE_OVERRIDE" nocreate)" || exit 1

PID_FILE="${PID_FILE_OVERRIDE:-$BIN/pid}"
SERVER_SHUTDOWN_TIMEOUT_S=30

if [ ! -f "${PID_FILE}" ]; then
    echo "The pid file $PID_FILE doesn't exist"
    exit 0
fi

PID=$(cat "$PID_FILE")
# An unchecked call would let the script fall off the end with status 0, so a
# shutdown that timed out with the JVM still alive would be reported as success.
if kill_process_and_wait "HugeGraphPDServer" "$PID" "$SERVER_SHUTDOWN_TIMEOUT_S"; then
    rm "$PID_FILE"
else
    exit 1
fi
