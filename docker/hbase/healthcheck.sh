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

# Require local listeners as well as an initialized Master with a live RegionServer.
for port in 2181 16000 16020; do
    nc -z -w 2 127.0.0.1 "$port"
done

master="$(curl --fail --silent --noproxy 127.0.0.1 --max-time 3 --get \
    --data-urlencode 'qry=Hadoop:service=HBase,name=Master,sub=Server' \
    'http://127.0.0.1:16010/jmx')"
grep -Eq '"tag.isActiveMaster"[[:space:]]*:[[:space:]]*"true"' <<< "$master"
grep -Eq '"numRegionServers"[[:space:]]*:[[:space:]]*[1-9][0-9]*[[:space:]]*[,}]' <<< "$master"

# The initialized Master check is performed by HBase's namespace descriptor RPC.
# A Master can be active and have a RegionServer before it accepts that RPC.
timeout --kill-after=2s 12s hbase shell -n >/dev/null <<'HBASE_COMMAND'
describe_namespace 'default'
HBASE_COMMAND
