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
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

install_swagger_ui() (
    device_id() {
        stat -c %d -- "$1" 2>/dev/null || stat -f %d -- "$1"
    }

    distribution="$(cd -- "$1" && pwd -P)"
    distribution_device="$(device_id "$distribution")"
    parent_device="$(device_id "$distribution/..")"
    if [[ "$distribution_device" != "$parent_device" ]]; then
        echo "ERROR: Server distribution and its parent must be on the same filesystem: $distribution" >&2
        exit 1
    fi
    destination="$distribution/swagger-ui"
    # Stage beside the distribution so neither archive can include the backup.
    install_dir="$(mktemp -d "${distribution}.swagger-ui.XXXXXX")"
    previous="${install_dir}/previous"
    published=false
    cleanup_install() {
        if [[ "${published}" == false && ( -e "${previous}" || -L "${previous}" ) ]]; then
            if [[ -e "${destination}" || -L "${destination}" ]] ||
                ! mv -- "${previous}" "${destination}"; then
                echo "ERROR: Previous Swagger UI retained at ${previous}" >&2
                return 1
            fi
        fi
        rm -rf -- "${install_dir}"
    }
    trap cleanup_install EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM

    if ! cp -R swagger-ui/dist/. "${install_dir}/next"; then
        echo "ERROR: Could not stage Swagger UI for ${destination}" >&2
        exit 1
    fi
    if [[ -e "${destination}" || -L "${destination}" ]]; then
        mv -- "${destination}" "${previous}"
    fi
    if ! mv -- "${install_dir}/next" "${destination}"; then
        echo "ERROR: Could not install Swagger UI at ${destination}" >&2
        exit 1
    fi
    published=true
)

if [[ "${1:-}" == --install ]]; then
    install_swagger_ui "${2:?Specify the Server distribution directory}"
    exit
fi

VERSION=4.15.5
cache="${PWD}/v${VERSION}.tar.gz"
work_dir="$(mktemp -d "${PWD}/.swagger-ui.XXXXXX")"
trap 'rm -rf -- "${work_dir}"' EXIT
archive="${cache}"
if [[ ! -f "${cache}" ]]; then
    if [[ -e "${cache}" ]]; then
        echo "ERROR: Swagger UI cache is not a regular file: ${cache}" >&2
        exit 1
    fi
    if ! command -v curl >/dev/null 2>&1; then
        echo "ERROR: Install curl or supply the Swagger UI archive at ${cache}" >&2
        exit 1
    fi
    archive="${work_dir}/v${VERSION}.tar.gz"
    if ! curl --fail --silent --show-error --location --output "${archive}" \
        "https://github.com/swagger-api/swagger-ui/archive/refs/tags/v${VERSION}.tar.gz"; then
        echo "ERROR: Could not download Swagger UI ${VERSION}. Supply the archive at ${cache}" >&2
        exit 1
    fi
fi

source_dir="swagger-ui-${VERSION}"
if ! tar -xzf "${archive}" -C "${work_dir}" "${source_dir}/dist"; then
    echo "ERROR: Invalid Swagger UI ${VERSION} archive. Replace ${cache} and retry" >&2
    exit 1
fi
dist="${work_dir}/${source_dir}/dist"
for asset in index.html index.css swagger-ui.css swagger-ui-bundle.js swagger-ui-standalone-preset.js; do
    if [[ ! -f "${dist}/${asset}" || ! -s "${dist}/${asset}" ]]; then
        echo "ERROR: Swagger UI archive lacks ${asset}. Replace ${cache} and retry" >&2
        exit 1
    fi
done

cat > "${dist}/swagger-initializer.js" <<'EOF'
window.onload = function() { window.ui = SwaggerUIBundle({
url:'/openapi.json',dom_id:'#swagger-ui',deepLinking:true,layout:'StandaloneLayout',
presets:[SwaggerUIBundle.presets.apis, SwaggerUIStandalonePreset ],
plugins:[SwaggerUIBundle.plugins.DownloadUrl]});};
EOF

if [[ "${archive}" != "${cache}" ]]; then
    mv -- "${archive}" "${cache}"
fi
rm -rf -- swagger-ui
mv -- "${work_dir}/${source_dir}" swagger-ui
echo "INFO: Prepared Swagger UI ${VERSION}"
