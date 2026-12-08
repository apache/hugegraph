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

install_dist="$(cd "$(dirname "$0")/.." && pwd)"
package_script="$install_dist/package-dist.sh"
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
mkdir -p install-dist/release-docs/licenses
touch install-dist/release-docs/licenses/obsolete.txt
bash "$package_script" "$name" "$version"
tar -tzf "$archive" > members
grep -qF '/obsolete.jar' members
grep -qF '/licenses/obsolete.txt' members

rm "$server/obsolete.jar" install-dist/release-docs/licenses/obsolete.txt
touch "$server/current.jar" "$name/local-runtime.txt"
bash "$package_script" "$name" "$version"
tar -tzf "$archive" > members
grep -qF '/current.jar' members
if grep -Eq '/(obsolete\.jar|local-runtime\.txt|licenses/obsolete\.txt)$' members; then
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

mv "$name" checkout-copy
printf '%s\n' 'not a distribution directory' > "$name"
if bash "$package_script" "$name" "$version"; then
    echo 'Packaging accepted a non-directory checkout path' >&2
    exit 1
fi
test "$(cat "$name")" = 'not a distribution directory'
cmp "$archive" previous.tar.gz
release="$fixture/install-dist/scripts/apache-release.sh"
sentinel="$fixture/install-dist/scripts/dist/apache-hugegraph/previous-release.asc"
mkdir -p "$(dirname "$sentinel")"
cp "$install_dist/scripts/apache-release.sh" "$release"
printf '%s
' 'previous release' > "$sentinel"
for command in gpg shasum svn; do
    cat > "bin/$command" <<'SH'
#!/bin/sh
touch "$RELEASE_FIXTURE_MARKER"
exit 99
SH
    chmod +x "bin/$command"
done
cat > bin/git <<'SH'
#!/bin/sh
if [ "$1" = rev-parse ] && [ "$2" = --verify ] && [ "$3" = --quiet ]; then
    exit 1
fi
touch "$RELEASE_FIXTURE_MARKER"
exit 99
SH
chmod +x bin/git
export RELEASE_FIXTURE_MARKER="$fixture/unexpected-release-command"

mv "$archive" saved.tar.gz
if PATH="$fixture/bin:$PATH" bash "$release" "$version" > release-error 2>&1; then
    echo 'Release accepted missing binary input' >&2
    exit 1
fi
grep -qF 'Required HugeGraph binary archive is missing or unreadable' release-error
test "$(cat "$sentinel")" = 'previous release'
mv saved.tar.gz "$archive"
if PATH="$fixture/bin:$PATH" bash "$release" "$version" > release-error 2>&1; then
    echo 'Release accepted a missing source ref' >&2
    exit 1
fi
grep -qF "Unable to resolve local release branch 'release-$version'" release-error
test "$(cat "$sentinel")" = 'previous release'
cmp "$archive" previous.tar.gz
test ! -e "$RELEASE_FIXTURE_MARKER"
printf '%s
' 'Repeat packaging, archive replacement, checkout path, and release preflight checks passed.'
