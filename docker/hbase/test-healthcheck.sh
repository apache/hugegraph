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

set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
sandbox=$(mktemp -d)
trap 'rm -r "$sandbox"' EXIT

cat > "$sandbox/nc" <<'SH'
#!/bin/bash
[[ "${*: -1}" != "${CLOSED_PORT:-}" ]]
SH

cat > "$sandbox/curl" <<'SH'
#!/bin/bash
[[ "${JMX_AVAILABLE:-yes}" == yes ]] || exit 22
printf '{"tag.isActiveMaster":"%s","numRegionServers":%s}' "${ACTIVE_MASTER:-true}" "${REGION_SERVERS:-1}"
SH

cat > "$sandbox/timeout" <<'SH'
#!/bin/bash
[[ "$*" == "--kill-after=2s 12s hbase shell -n" ]] || exit 3
[[ "$(cat)" == "describe_namespace 'default'" ]] || exit 4
exit "${RPC_EXIT:-0}"
SH

chmod +x "$sandbox/nc" "$sandbox/curl" "$sandbox/timeout"

expect_probe_status() {
    local expected=$1 status=0
    shift
    env PATH="$sandbox:$PATH" "$@" bash "$script_dir/healthcheck.sh" || status=$?
    if [[ "$status" != "$expected" ]]; then
        printf 'HBase probe returned %s, expected %s for %s\n' "$status" "$expected" "$*" >&2
        return 1
    fi
}

expect_probe_status 0
expect_probe_status 1 CLOSED_PORT=2181
expect_probe_status 1 CLOSED_PORT=16000
expect_probe_status 1 CLOSED_PORT=16020
expect_probe_status 22 JMX_AVAILABLE=no
expect_probe_status 1 ACTIVE_MASTER=false
expect_probe_status 1 REGION_SERVERS=0
expect_probe_status 124 RPC_EXIT=124

docker compose -f "$script_dir/docker-compose.hbase.yml" config --format json |
    jq -e --arg source "$script_dir/healthcheck.sh" '
        .services.hbase as $hbase |
        $hbase.healthcheck.test == ["CMD", "bash", "/healthcheck.sh"] and
        $hbase.healthcheck.interval == "30s" and $hbase.healthcheck.retries == 5 and
        any($hbase.volumes[]; .source == $source and .target == "/healthcheck.sh" and .read_only == true)
    ' >/dev/null

echo "PASS: HBase readiness probe and Compose contract"
