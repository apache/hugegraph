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

install_dist=$(cd "$(dirname "$0")/.." && pwd)
fixture=$(mktemp -d "${TMPDIR:-/tmp}/hugegraph release.XXXXXX")
trap 'rm -rf -- "$fixture"' EXIT
cd "$fixture"

expect_failure() {
    if "$@"; then
        printf 'Unexpected success: %s\n' "$*" >&2
        return 1
    fi
}

version=0.0.0-fixture
name="apache-hugegraph-$version"
archive="target/$name.tar.gz"
package=(bash "$install_dist/package-dist.sh" "$name" "$version")
for component in pd store server; do
    mkdir -p "hugegraph-$component/apache-hugegraph-$component-$version"
done
server="hugegraph-server/apache-hugegraph-server-$version"
licenses=install-dist/release-docs/licenses
mkdir -p "$licenses"
touch "$server/obsolete.jar" "$licenses/obsolete.txt"
"${package[@]}"
tar -tzf "$archive" > members
grep -qF '/obsolete.jar' members
grep -qF '/licenses/obsolete.txt' members

# Local runs may use an existing directory on a different volume.
mv "$name" runtime
ln -s runtime "$name"
rm "$server/obsolete.jar" "$licenses/obsolete.txt"
touch "$server/current.jar" runtime/local-runtime.txt
if [[ "$(uname -s)" == Darwin ]]; then
    xattr -w com.example.packaging-fixture metadata "$server/current.jar"
fi
"${package[@]}"
tar -tzf "$archive" > members
grep -qF '/current.jar' members
if [[ "$(uname -s)" == Darwin ]]; then
    # The macOS tar listing hides AppleDouble members from the archive listing.
    python3 - "$archive" <<'PY'
import sys
import tarfile

with tarfile.open(sys.argv[1]) as archive:
    for member in archive:
        if member.name.endswith("/._current.jar"):
            raise SystemExit(f"Unexpected AppleDouble archive member: {member.name}")
PY
fi
if grep -E '/(obsolete\.jar|local-runtime\.txt|licenses/obsolete\.txt)$' members; then
    exit 1
fi
test -L "$name"
test -f runtime/local-runtime.txt
test -f "runtime/${server##*/}/current.jar"

mkdir -p clean-run/install-dist
cp "$install_dist/../pom.xml" clean-run/
cp "$install_dist/pom.xml" clean-run/install-dist/
ln -s ../runtime "clean-run/$name"
mvn -B -ntp -f clean-run/install-dist/pom.xml -Drevision="$version" clean
test ! -L "clean-run/$name"
test -f runtime/local-runtime.txt

cp "$archive" previous.tar.gz
mkdir bin
cat > bin/tar <<'SH'
#!/bin/sh
printf '%s\n' partial > "$2"
exit 1
SH
chmod +x bin/tar
expect_failure env PATH="$fixture/bin:$PATH" "${package[@]}"
cmp "$archive" previous.tar.gz

mv "$name" runtime-link
touch "$name"
expect_failure "${package[@]}"
test -f "$name"
cmp "$archive" previous.tar.gz

release="$fixture/install-dist/scripts/apache-release.sh"
sentinel="$fixture/install-dist/scripts/dist/apache-hugegraph/previous-release.asc"
mkdir -p "$(dirname "$sentinel")"
cp "$install_dist/scripts/apache-release.sh" "$release"
touch "$sentinel"
export RELEASE_FIXTURE_MARKER="$fixture/unexpected-release-command"
for command in gpg shasum svn; do
    cat > "bin/$command" <<'SH'
#!/bin/sh
touch "$RELEASE_FIXTURE_MARKER"
exit 99
SH
    chmod +x "bin/$command"
done
git init --quiet

mv "$archive" saved.tar.gz
expect_failure env PATH="$fixture/bin:$PATH" bash "$release" "$version" > release-error 2>&1
grep -qF 'Required HugeGraph binary archive is missing or unreadable' release-error
test -f "$sentinel"
mv saved.tar.gz "$archive"
expect_failure env PATH="$fixture/bin:$PATH" bash "$release" "$version" > release-error 2>&1
grep -qF "Unable to resolve local release branch 'release-$version'" release-error
test -f "$sentinel"
cmp "$archive" previous.tar.gz
test ! -e "$RELEASE_FIXTURE_MARKER"
printf '%s\n' 'Release packaging regression checks passed.'
