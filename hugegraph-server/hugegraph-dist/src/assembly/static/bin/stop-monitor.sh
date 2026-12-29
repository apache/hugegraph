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
function abs_path() {
    SOURCE="${BASH_SOURCE[0]}"
    while [ -h "$SOURCE" ]; do
        DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
        SOURCE="$(readlink "$SOURCE")"
        [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
    done
    echo "$( cd -P "$( dirname "$SOURCE" )" && pwd )"
}

BIN="$(abs_path)"
TOP="$(cd "$BIN"/../ && pwd)"

. "$BIN"/util.sh

# Must match the serialized form start-monitor.sh saves (one quoted shell word).
# shell_quote (not cron_quote) so removal is not blocked by validation.
MONITOR_RAW="$TOP/bin/monitor-hugegraph.sh"
MONITOR_Q="$(shell_quote "$MONITOR_RAW")"

# Match a complete command suffix so a legacy default job cannot match an
# explicit pidfile, another install, or a commented-out job.
PID_TAG="default"
if [ -n "$PID_FILE_OVERRIDE" ]; then
    PID_TAG="$(shell_quote "$PID_FILE_OVERRIDE")"
fi
MONITOR_KEYS=("&& $MONITOR_Q # pidfile:$PID_TAG")
if [ -n "$PID_FILE_OVERRIDE" ]; then
    MONITOR_KEYS+=("&& $MONITOR_RAW # pidfile:$PID_FILE_OVERRIDE")
else
    MONITOR_KEYS+=("&& $MONITOR_RAW" "&& $MONITOR_RAW # pidfile:default")
fi
crontab_remove --monitor "${MONITOR_KEYS[@]}"
