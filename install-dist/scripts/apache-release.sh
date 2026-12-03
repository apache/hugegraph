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
#

GROUP="hugegraph"
# current repository name
REPO="${GROUP}"
# release version (input by committer)
RELEASE_VERSION=${1:-}
USERNAME=${2:-}
PASSWORD=${3:-}
# git release branch (check it carefully)
GIT_BRANCH="release-${RELEASE_VERSION}"

if [[ -z "${RELEASE_VERSION}" ]]; then
  printf 'Usage: %s RELEASE_VERSION [SVN_USERNAME [SVN_PASSWORD]]\n' "${0##*/}" >&2
  exit 2
fi

WORK_DIR=$(
  cd "$(dirname "$0")" || exit
  pwd
)
cd "${WORK_DIR}" || exit
echo "Current work dir: $(pwd)"

BINARY_ARCHIVE="../../target/apache-${REPO}-${RELEASE_VERSION}.tar.gz"
if [[ ! -f "${BINARY_ARCHIVE}" || ! -r "${BINARY_ARCHIVE}" ]]; then
  printf 'Required HugeGraph binary archive is missing or unreadable: %s\n' "${BINARY_ARCHIVE}" >&2
  printf 'Build the matching binary distribution before running this release script.\n' >&2
  exit 1
fi
if ! RELEASE_COMMIT=$(git rev-parse --verify --quiet "${GIT_BRANCH}^{commit}"); then
  printf "Unable to resolve local release branch '%s'.\n" "${GIT_BRANCH}" >&2
  exit 1
fi

# clean old dir then build a new one
rm -rf dist && mkdir -p dist/apache-${REPO}

# step1: package the source code
cd ../../ && echo "Package source in: $(pwd)"
git archive --format=tar.gz \
  --output="install-dist/scripts/dist/apache-${REPO}/apache-${REPO}-${RELEASE_VERSION}-src.tar.gz" \
  --prefix=apache-${REPO}-"${RELEASE_VERSION}"-src/ "${RELEASE_COMMIT}" || exit
cd - || exit

# step2: copy the matching convenience binary for this release workflow
cp -v "${BINARY_ARCHIVE}" "dist/apache-${REPO}" || exit

# step3: sign + hash
##### 3.1 sign in source & binary package
gpg --version 1>/dev/null || exit
cd ./dist/apache-${REPO} || exit
for i in *.tar.gz; do
  echo "$i" && eval gpg "${GPG_OPT}" --armor --output "$i".asc --detach-sig "$i"
done

##### 3.2 generate SHA512 file
shasum --version 1>/dev/null || exit
for i in *.tar.gz; do
  echo "$i" && shasum -a 512 "$i" >"$i".sha512
done

#### 3.3 check signature & sha512
for i in *.tar.gz; do
  echo "$i"
  eval gpg "${GPG_OPT}" --verify "$i".asc "$i" || exit
done

for i in *.tar.gz; do
  echo "$i"
  shasum -a 512 --check "$i".sha512 || exit
done

# step4: upload to Apache-SVN
##### 4.1 download apache-SVN
SVN_DIR="${GROUP}-svn-dev"
cd ../
rm -rfv ${SVN_DIR}

svn co "https://dist.apache.org/repos/dist/dev/${GROUP}" ${SVN_DIR}

##### 4.2 copy new release package to svn directory
mkdir -p ${SVN_DIR}/"${RELEASE_VERSION}"
cp -v apache-${REPO}/*tar.gz* "${SVN_DIR}/${RELEASE_VERSION}"
cd ${SVN_DIR} || exit

##### 4.3 check status & add files
svn status
svn add --parents "${RELEASE_VERSION}"/apache-${REPO}-"${RELEASE_VERSION}"*
## check status again
svn status

##### 4.4 commit & push files
if [ "$USERNAME" = "" ]; then
  svn commit -m "submit files for ${REPO} ${RELEASE_VERSION}" || exit
else
  svn commit -m "submit files for ${REPO} ${RELEASE_VERSION}" --username "${USERNAME}" \
    --password "${PASSWORD}" || exit
fi

echo "Finished all, please check all steps in script manually again!"
