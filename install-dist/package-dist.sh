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

set -e

name=$1
version=$2
output="$PWD/target"
archive="$output/$name.tar.gz"

if [[ ! -d "$name" && ( -e "$name" || -L "$name" ) ]]; then
    printf 'Checkout distribution path must resolve to a directory: %s\n' "$PWD/$name" >&2
    exit 1
fi
if [[ -d "$archive" ]]; then
    printf 'Archive path names a directory: %s\n' "$archive" >&2
    exit 1
fi

mkdir -p "$output"
stage=$(mktemp -d "$output/.$name.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir "$stage/$name"
for component in pd store server; do
    cp -r "hugegraph-$component/apache-hugegraph-$component-$version" "$stage/$name/"
done
cp -r install-dist/release-docs/* "$stage/$name/"
COPYFILE_DISABLE=1 tar zcf "$stage/$name.tar.gz" -C "$stage" "./$name"

# The checkout copy is for local runs and may contain runtime files.
if [[ -d "$name" ]]; then
    cp -r "$stage/$name/." "$name/"
else
    mv "$stage/$name" .
fi
mv -f "$stage/$name.tar.gz" "$archive"
md5sum "$archive" || true
printf 'hugegraph tar.gz available at: %s\n' "$archive"
