#!/usr/bin/env bash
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

package_script="$(cd "$(dirname "$0")/.." && pwd)/package-dist.sh"
fixture=$(mktemp -d "${TMPDIR:-/tmp}/hugegraph release.XXXXXX")
trap 'rm -rf -- "$fixture"' EXIT
cd "$fixture"

version=0.0.0-fixture
name="apache-hugegraph-$version"
archive="target/$name.tar.gz"
for component in pd store server; do
    mkdir -p "hugegraph-$component/apache-hugegraph-$component-$version"
done
mkdir -p install-dist/release-docs
server="hugegraph-server/apache-hugegraph-server-$version"
touch "$server/obsolete.jar" install-dist/release-docs/LICENSE
bash "$package_script" "$name" "$version"
tar -tzf "$archive" > members
grep -qF '/obsolete.jar' members

rm "$server/obsolete.jar"
touch "$server/current.jar" "$name/local-runtime.txt"
bash "$package_script" "$name" "$version"
tar -tzf "$archive" > members
grep -qF '/current.jar' members
if grep -Eq '/(obsolete\.jar|local-runtime\.txt)$' members; then
    echo 'Archive contains a file from the previous build or local run' >&2
    exit 1
fi
test -f "$name/local-runtime.txt"

cp "$archive" previous.tar.gz
mkdir bin
cat > bin/tar <<'SH'
#!/bin/sh
printf '%s\n' partial > "$2"
exit 1
SH
chmod +x bin/tar
if PATH="$fixture/bin:$PATH" bash "$package_script" "$name" "$version"; then
    echo 'Packaging succeeded after tar failed' >&2
    exit 1
fi
cmp "$archive" previous.tar.gz
printf '%s\n' 'Repeat packaging and archive replacement checks passed.'
