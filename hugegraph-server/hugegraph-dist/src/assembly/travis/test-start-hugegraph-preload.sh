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

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
mkdir -p "$root/bin" "$root/conf" "$root/scripts"
cp "${1:?Expected path to start-hugegraph.sh}" "$root/bin/start-hugegraph.sh"
cd "$root"
root=$(pwd -P)

cat > bin/util.sh <<'STUB'
read_property() { echo http://127.0.0.1:8080; }
check_port() { :; }
wait_for_startup() { wait "$1"; }
sed() {
    if [[ "${!#}" == "$FAIL_SED" ]]; then
        return 1
    fi
    command sed "$@"
}
STUB
cat > bin/hugegraph-server.sh <<'STUB'
#!/bin/bash
echo "$1" > launched
STUB
chmod +x bin/hugegraph-server.sh

yaml="$root/conf/gremlin-server-preload.yaml"
groovy="$root/scripts/example-preload.groovy"
failures=0
prepare_case() {
    local scenario=$1
    echo 'files: [scripts/empty-sample.groovy]' > conf/gremlin-server.yaml
    printf '%s\n' 'registerBackends()' 'load()' 'serverStarted()' > scripts/example.groovy
    echo stale > "$yaml"
    echo stale > "$groovy"
    export FAIL_SED=""
    case "$scenario" in
        copy-yaml) rm conf/gremlin-server.yaml ;;
        copy-groovy) rm scripts/example.groovy ;;
        edit-yaml) FAIL_SED="$yaml" ;;
        edit-groovy) FAIL_SED="$groovy" ;;
    esac
}

run_case() {
    local scenario=$1 daemon=$2 status=0
    rm -f launched bin/pid
    bash bin/start-hugegraph.sh -d "$daemon" -p true || status=$?
    if [[ "$scenario" == success || "$scenario" == restart ]]; then
        if [[ $status == 0 && -s bin/pid && $(cat launched) == "$yaml" &&
              $(cat "$yaml") == 'files: [scripts/example-preload.groovy]' && $(cat "$groovy") == 'load()' ]]; then
            echo "PASS: $scenario (daemon=$daemon)"
            return 0
        fi
    elif [[ $status != 0 && ! -e launched && ! -e bin/pid ]]; then
        echo "PASS: $scenario (daemon=$daemon)"
        return 0
    fi
    echo "FAIL: $scenario (daemon=$daemon, exit $status)" >&2
    failures=$((failures + 1))
}

for scenario in copy-yaml copy-groovy edit-yaml edit-groovy; do
    for daemon in false true; do
        prepare_case "$scenario"
        run_case "$scenario" "$daemon"
    done
done
prepare_case success
rm -f "$yaml" "$groovy"
chmod 0444 conf/gremlin-server.yaml scripts/example.groovy
run_case success false
run_case restart true
exit "$failures"
