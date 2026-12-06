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
[[ -z "$(find "${release}" -name '.swagger-ui.*' -print)" ]]

if run_install rollback; then
    echo 'Swagger UI installation unexpectedly succeeded while rollback was unavailable' >&2
    exit 1
fi
backups=("${release}"/.swagger-ui.*/previous)
[[ "${#backups[@]}" == 1 && -d "${backups[0]}" && ! -e "${installed}" ]]
grep -Fqx "ERROR: Previous Swagger UI retained at ${backups[0]}" "${WORK}/install.log"
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${backups[0]}/index.html"
# The backup is still present after a later successful installation.
run_install none
cmp "${WORK}/source/${SOURCE_DIR}/index.html" "${backups[0]}/index.html"

# Exercise both archive definitions against the retained backup and live UI.
python3 - "${DIST_DIR}" "${WORK}" "${release}" "${backups[0]}" <<'PYTHON'
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import tarfile
import xml.etree.ElementTree as ET

dist, work, release, backup = map(Path, sys.argv[1:])
def check_archive(path, component):
    with tarfile.open(path) as archive:
        paths = {PurePosixPath(name).as_posix() for name in archive.getnames()}
    assert f"{component}/swagger-ui/index.html" in paths, f"{path.name} lost the live UI"
    assert f"{component}/conf/.swagger-ui.control/marker.txt" in paths, (
        f"{path.name} omitted an unrelated nested directory"
    )
    assert not any(name.startswith(f"{component}/.swagger-ui.") for name in paths), (
        f"{path.name} included retained Swagger UI staging"
    )


nested = release / "conf/.swagger-ui.control"
nested.mkdir(parents=True)
(nested / "marker.txt").write_text("unrelated nested fixture\n")

# Reuse the Server's actual Ant execution without resolving its reactor dependencies.
namespace = "http://maven.apache.org/POM/4.0.0"
ns = {"m": namespace}
ET.register_namespace("", namespace)
server_pom = ET.parse(dist / "pom.xml")
for source_plugin in server_pom.findall(".//m:plugin[m:artifactId='maven-antrun-plugin']", ns):
    execution = source_plugin.find("m:executions/m:execution[m:id='tar-package']", ns)
    if execution is not None:
        break
else:
    raise AssertionError("Standalone Server archive execution is missing")


def element(parent, tag):
    return ET.SubElement(parent, f"{{{namespace}}}{tag}")


project = ET.Element(f"{{{namespace}}}project")
for tag, value in (("modelVersion", "4.0.0"), ("groupId", "org.apache.hugegraph"),
                   ("artifactId", "swagger-archive-fixture"), ("version", "1")):
    element(project, tag).text = value
plugin = element(element(element(project, "build"), "plugins"), "plugin")
for tag in ("groupId", "artifactId", "version"):
    element(plugin, tag).text = source_plugin.findtext(f"m:{tag}", namespaces=ns)
element(plugin, "executions").append(execution)
pom = work / "pom.xml"
ET.ElementTree(project).write(pom, encoding="utf-8", xml_declaration=True)
standalone_archive = work / "standalone.tar.gz"
maven = ["mvn", "-o", "-q", "-ntp", "-f"]
antrun = ":".join(source_plugin.findtext(f"m:{tag}", namespaces=ns)
                  for tag in ("groupId", "artifactId", "version"))
subprocess.run([*maven, str(pom), f"{antrun}:run@tar-package",
                f"-Dtop.level.dir={work}", f"-Dfinal.name={release.name}",
                f"-Dfinal.destfile={standalone_archive}"], check=True)
check_archive(standalone_archive, release.name)

repository = dist.parents[1]
combined = work / "combined"
component = "apache-hugegraph-server-fixture"
shutil.copytree(release, combined / "hugegraph-server" / component)
for module in ("pd", "store"):
    (combined / f"hugegraph-{module}" / f"apache-hugegraph-{module}-fixture").mkdir(parents=True)
(combined / "install-dist/release-docs").mkdir(parents=True)
(combined / "target").mkdir()
for file in ("pom.xml", "install-dist/pom.xml"):
    shutil.copy2(repository / file, combined / file)
shutil.copyfile(repository / "LICENSE", combined / "install-dist/release-docs/LICENSE")
subprocess.run([*maven, str(combined / "install-dist/pom.xml"), f"{antrun}:run@default",
                "-Drevision=fixture"], check=True)
name = "apache-hugegraph-fixture"
check_archive(combined / "target" / f"{name}.tar.gz", f"{name}/{component}")
assert (backup / "index.html").is_file(), "Archive check removed the retained backup"
PYTHON
echo 'Swagger UI download, installation and archive fixtures passed'
