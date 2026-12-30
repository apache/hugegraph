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

set -Eeuo pipefail
trap 'echo "FAILED at ${BASH_SOURCE[0]}:${LINENO}: ${BASH_COMMAND}" >&2' ERR

DIST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/test-swagger-ui.XXXXXX")"
trap 'rm -rf -- "${WORK}"' EXIT
VERSION="$(sed -n 's/^VERSION=//p' "${DIST_DIR}/download_swagger_ui.sh")"
ARCHIVE="v${VERSION}.tar.gz"
SOURCE_DIR="swagger-ui-${VERSION}/dist"
mkdir -p "${WORK}/source/${SOURCE_DIR}" "${WORK}/bin"
for asset in index.html index.css swagger-ui.css swagger-ui-bundle.js swagger-ui-standalone-preset.js; do
    printf 'fixture asset %s\n' "${asset}" > "${WORK}/source/${SOURCE_DIR}/${asset}"
done
tar -czf "${WORK}/good.tar.gz" -C "${WORK}/source" "${SOURCE_DIR}"
mv "${WORK}/source/${SOURCE_DIR}/index.css" "${WORK}/omitted.css"
tar -czf "${WORK}/incomplete.tar.gz" -C "${WORK}/source" "${SOURCE_DIR}"

cat > "${WORK}/bin/curl" <<'EOF'
#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> "${FIXTURE_CASE}/curl.log"
[[ "$1" == --fail ]]
while [[ "$1" != --output ]]; do
    shift
done
if [[ "${FIXTURE_NETWORK}" == unavailable ]]; then
    printf 'partial download\n' > "$2"
    exit 7
fi
cp -- "${FIXTURE_ARCHIVE}" "$2"
EOF
chmod +x "${WORK}/bin/curl"

for fixture in cached corrupt incomplete download; do
    mkdir "${WORK}/${fixture}"
    cp "${DIST_DIR}/download_swagger_ui.sh" "${WORK}/${fixture}/"
done

run_download() {
    local fixture="$1" network="$2"
    PATH="${WORK}/bin:${PATH}" FIXTURE_CASE="${WORK}/${fixture}" \
        FIXTURE_NETWORK="${network}" FIXTURE_ARCHIVE="${WORK}/good.tar.gz" \
        bash "${WORK}/${fixture}/download_swagger_ui.sh" > "${WORK}/${fixture}/build.log" 2>&1
}

expect_failure() {
    local fixture="$1" message="$2"
    if run_download "${fixture}" unavailable; then
        echo "Swagger UI unexpectedly prepared for ${fixture}" >&2
        return 1
    fi
    grep -Fq "${message}" "${WORK}/${fixture}/build.log"
    [[ ! -e "${WORK}/${fixture}/swagger-ui" ]]
}

cp "${WORK}/good.tar.gz" "${WORK}/cached/${ARCHIVE}"
mkdir -p "${WORK}/cached/swagger-ui/dist"
printf 'stale asset\n' > "${WORK}/cached/swagger-ui/dist/index.html"
run_download cached unavailable
[[ ! -e "${WORK}/cached/curl.log" ]]
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${WORK}/cached/swagger-ui/dist/index.html"
grep -Fq "url:'/openapi.json'" "${WORK}/cached/swagger-ui/dist/swagger-initializer.js"

printf 'corrupt archive\n' > "${WORK}/corrupt/${ARCHIVE}"
expect_failure corrupt 'Invalid Swagger UI'
grep -Fxq 'corrupt archive' "${WORK}/corrupt/${ARCHIVE}"
[[ ! -e "${WORK}/corrupt/curl.log" ]]

cp "${WORK}/incomplete.tar.gz" "${WORK}/incomplete/${ARCHIVE}"
expect_failure incomplete 'Swagger UI archive lacks index.css'

expect_failure download 'Could not download Swagger UI'
[[ ! -e "${WORK}/download/${ARCHIVE}" ]]
run_download download available
cmp "${WORK}/good.tar.gz" "${WORK}/download/${ARCHIVE}"
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${WORK}/download/swagger-ui/dist/index.html"

cat > "${WORK}/bin/cp" <<'EOF'
#!/bin/bash
set -euo pipefail
if [[ "${FIXTURE_FAILURE}" == copy ]]; then
    mkdir -p "$3"
    printf 'partial new UI\n' > "$3/index.html"
    exit 7
fi
exec "${FIXTURE_REAL_CP}" "$@"
EOF
cat > "${WORK}/bin/mv" <<'EOF'
#!/bin/bash
set -euo pipefail
case "${FIXTURE_FAILURE}:$2" in
    publish:*/next|rollback:*/next|rollback:*/previous) exit 8 ;;
esac
exec "${FIXTURE_REAL_MV}" "$@"
EOF
chmod +x "${WORK}/bin/cp" "${WORK}/bin/mv"
release="${WORK}/release"
installed="${release}/swagger-ui"
mkdir -p "${installed}"
printf 'previous UI\n' > "${installed}/index.html"
printf 'previous-only asset\n' > "${installed}/previous.js"

run_install() {
    FIXTURE_REAL_CP="$(command -v cp)" FIXTURE_REAL_MV="$(command -v mv)" \
        PATH="${WORK}/bin:${PATH}" FIXTURE_FAILURE="$1" \
        bash "${WORK}/download/download_swagger_ui.sh" --install "${release}" > "${WORK}/install.log" 2>&1
}

for failure in copy publish; do
    if run_install "${failure}"; then
        echo "Swagger UI installation unexpectedly succeeded during ${failure} failure" >&2
        exit 1
    fi
    grep -Fxq 'previous UI' "${installed}/index.html"
    grep -Fxq 'previous-only asset' "${installed}/previous.js"
done

run_install none
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${installed}/index.html"
[[ ! -e "${installed}/previous.js" ]]
[[ -z "$(find "${WORK}" -maxdepth 1 -name 'release.swagger-ui.*' -print)" ]]

if run_install rollback; then
    echo 'Swagger UI installation unexpectedly succeeded while rollback was unavailable' >&2
    exit 1
fi
backups=("${release}".swagger-ui.*/previous)
[[ "${#backups[@]}" == 1 && -d "${backups[0]}" && ! -e "${installed}" ]]
backup_dir="$(cd -- "${backups[0]}" && pwd -P)"
grep -Fqx "ERROR: Previous Swagger UI retained at ${backup_dir}" "${WORK}/install.log"
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${backups[0]}/index.html"
# The backup is still present after a later successful installation.
run_install none
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${backups[0]}/index.html"

echo 'Swagger UI download and installation fixtures passed'
