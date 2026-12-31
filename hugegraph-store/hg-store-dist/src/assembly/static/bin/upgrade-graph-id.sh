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
Usage: upgrade-graph-id.sh COMMAND VERIFIED_GRAPH PATHS...
  --check       GRAPH ROOT... [--pd PD_DB...]     Check all cold Store roots together.
  --stage       GRAPH ROOT... [--pd PD_DB...]     Produce sibling .graphid-1.8 roots.
  --report      GRAPH ROOT REPORT                 Inspect one Store without staging.
  --plan        GRAPH PLAN REPORT... [--pd PD_DB...]  Check all reports on one host.
  --stage-local GRAPH ROOT PLAN RECEIPT           Recheck and stage only this Store.
  --verify      GRAPH PLAN RECEIPT...             Require one receipt per planned Store.

Only for a stopped 1.7 cluster with a cold backup and one proven historical owner.
PD_DB is a cold pd_data/rocksdb directory. Supply all PD copies for a missing local
registration. PD records show current placement and cannot prove historical ownership.
Use new report, plan and receipt paths outside all data directories. Keep all services
stopped through coordinated cutover. No command activates the staged directories.
USAGE
}

if [[ ${1:-} == --help ]]; then
    usage
    exit 0
fi
case ${1:-} in
    --check|--stage|--report|--plan|--stage-local|--verify) ;;
    *) usage >&2; exit 2 ;;
esac
if [[ $# -lt 3 || -z $2 ]]; then
    usage >&2
    exit 2
fi
if [[ $1 == --stage || $1 == --stage-local ]] && ! cp --version 2>/dev/null | grep -q 'GNU coreutils'; then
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
