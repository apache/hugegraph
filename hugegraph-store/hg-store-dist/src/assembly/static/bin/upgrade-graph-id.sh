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

set -euo pipefail
umask 077

usage() {
    cat <<'USAGE'
Usage: upgrade-graph-id.sh --check|--stage VERIFIED_GRAPH STORE_ROOT [STORE_ROOT ...]
  --check   Inspect all stopped 1.7 Store roots on this host. No output directories.
  --stage   Repeat the checks and build a sibling .graphid-1.8 for each root.
Only for a single proven historical owner with aligned snapshots and a cold backup.
Keep all services stopped. Do not start any output unless the entire command succeeds.
USAGE
}

if [[ ${1:-} == --help ]]; then
    usage
    exit 0
fi
if [[ $# -lt 3 || ( $1 != --check && $1 != --stage ) || -z $2 ]]; then
    usage >&2
    exit 2
fi
if [[ $1 == --stage ]] && ! cp --version 2>/dev/null | grep -q 'GNU coreutils'; then
    echo "Staging requires GNU cp for sparse Raft segments." >&2
    exit 2
fi

home=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
shopt -s nullglob
jars=("$home"/lib/hg-store-node-*.jar)
if [[ ${#jars[@]} -ne 1 ]]; then
    echo "Expected one hg-store-node distribution jar under $home/lib" >&2
    exit 2
fi

exec "${JAVA_HOME:+$JAVA_HOME/bin/}java" \
    -Dloader.main=org.apache.hugegraph.store.upgrade.GraphIdUpgrade \
    -cp "${jars[0]}" org.springframework.boot.loader.PropertiesLauncher "$@"
