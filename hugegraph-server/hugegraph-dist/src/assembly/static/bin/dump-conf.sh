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
set -e

abs_path() {
    local source="${BASH_SOURCE[0]}" dir
    while [[ -L "$source" ]]; do
        dir=$(cd -P "$(dirname "$source")" && pwd) || return
        source=$(readlink "$source") || return
        [[ "$source" = /* ]] || source="$dir/$source"
    done
    cd -P "$(dirname "$source")" && pwd
}

BIN=$(abs_path)
TOP=$(cd "$BIN/.." && pwd)
JAVA=${JAVA_HOME:+$JAVA_HOME/bin/}java

if [[ "$#" -gt 1 ]]; then
    echo "Usage: dump-conf.sh [config-file]" >&2
    exit 2
fi

if [[ "$#" -eq 0 ]]; then
    set -- "$TOP/conf/graphs/hugegraph.properties"
elif [[ "$1" != /* ]]; then
    set -- "$PWD/$1"
fi

cd "$TOP"
exec "$JAVA" @"$BIN/jvm-module.options" \
    -Dlog4j.configurationFile=classpath:log4j2-dump-conf.xml -cp "$TOP/lib/*" \
    org.apache.hugegraph.cmd.ConfDumper "$1"
