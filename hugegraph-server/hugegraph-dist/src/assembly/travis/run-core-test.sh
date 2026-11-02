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
set -ev

BACKEND=$1

# Scope the mode to Surefire. Independent cold-start JVMs exercise the deployment default.
options=()
if [[ -n "${SCRIPT_SECURITY_MODE:-}" ]]; then
    options+=("-Dhugegraph.script.security.mode=$SCRIPT_SECURITY_MODE")
fi

# The dist tests run in the reactor before hugegraph-test. Require fresh
# evidence for both authenticated routes in the RocksDB policy lane.
report=""
if [[ "$BACKEND" == rocksdb && "${SCRIPT_SECURITY_MODE:-}" == policy ]]; then
    report_dir=hugegraph-server/hugegraph-dist/target/surefire-reports
    report="$report_dir/TEST-org.apache.hugegraph.dist.ColdGremlinQueryTest.xml"
    rm -f "$report"
fi
mvn test -pl hugegraph-server/hugegraph-test -am -P "core-test,$BACKEND" "${options[@]}"

if [[ -n "$report" ]]; then
    python3 - "$report" <<'PYTHON'
import sys
import xml.etree.ElementTree as ET

suite = ET.parse(sys.argv[1])
for name in ("testAuthenticatedDefaultPolicy", "testAuthenticatedForwardedPolicy"):
    case = suite.find(f".//testcase[@name='{name}']")
    if case is None or any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
        sys.exit(f"Missing or unsuccessful authenticated policy test: {name}")
PYTHON
fi
