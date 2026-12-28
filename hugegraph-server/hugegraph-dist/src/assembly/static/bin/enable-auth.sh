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

function abs_path() {
    SOURCE="${BASH_SOURCE[0]}"
    while [[ -h "$SOURCE" ]]; do
        DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
        SOURCE="$(readlink "$SOURCE")"
        [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
    done
    cd -P "$(dirname "$SOURCE")" && pwd
}

BIN=$(abs_path)
TOP="$(cd "${BIN}"/../ && pwd)"
CONF="$TOP/conf"

GREMLIN_SERVER_CONF="gremlin-server.yaml"
REST_SERVER_CONF="rest-server.properties"
GRAPH_CONF="hugegraph.properties"

fail() {
    echo "enable-auth.sh: $*" >&2
    exit 1
}

# AuthConfigTool reads and writes the auth properties with the server's own
# parsers (HugeConfig, Settings.read), so this script sees what the server sees.
AUTH_CONFIG="${BIN}/auth-config.sh"
[[ -x "${AUTH_CONFIG}" ]] || fail "auth-config.sh not found beside this script"

# Any nonzero status is an error: exit 2 means the file could not be read,
# which must not be mistaken for an absent key and answered with a write.
props_get() {
    local status=0 value
    value=$("${AUTH_CONFIG}" get "$2" "$1") || status=$?
    if (( status > 0 )); then
        fail "cannot read $2"
    fi
    printf '%s' "${value}"
}

# Java class names need no properties escaping; anything else is refused
# before it reaches a config file.
check_class_name() {
    case "$1" in
        *[!A-Za-z0-9_\.\$]*) fail "refusing to write an unescaped value: $1" ;;
    esac
}

props_set() {
    check_class_name "$2"
    "${AUTH_CONFIG}" set "$3" "$1" "$2" || fail "cannot update $3"
}

# Give key `$1` its default `$2` in file `$3` unless it already has a value.
# The helper applies set-if-empty and collapses duplicates keep-first;
# strict refuses conflicting duplicates for keys the yaml side also reads.
ensure_rest_prop() {
    if [[ "${4:-}" == "1" ]]; then
        "${AUTH_CONFIG}" ensure "$3" "$1" "$2" strict || \
            fail "cannot update $3"
    else
        "${AUTH_CONFIG}" ensure "$3" "$1" "$2" || fail "cannot update $3"
    fi
}

# make a backup
BAK_CONF="$TOP/conf-bak"
if [ ! -d "$BAK_CONF" ]; then
    mkdir -p "$BAK_CONF" || fail "cannot create ${BAK_CONF}"
    cp "${CONF}/${GREMLIN_SERVER_CONF}" "${BAK_CONF}/${GREMLIN_SERVER_CONF}.bak" ||
        fail "cannot back up ${GREMLIN_SERVER_CONF}"
    cp "${CONF}/${REST_SERVER_CONF}" "${BAK_CONF}/${REST_SERVER_CONF}.bak" ||
        fail "cannot back up ${REST_SERVER_CONF}"
    cp "${CONF}/graphs/${GRAPH_CONF}" "${BAK_CONF}/${GRAPH_CONF}.bak" ||
        fail "cannot back up ${GRAPH_CONF}"
fi

# Append with >> so a missing trailing newline is added and a failed write
# (read-only mount) fails the script instead of leaving a half-updated tree.
append_lines() {
    local file="$1"
    shift
    if [[ ! -w "${file}" ]]; then
        fail "cannot append to ${file}: not writable"
    fi
    if [[ -s "${file}" && -n "$(tail -c 1 "${file}")" ]]; then
        printf '\n' >> "${file}" || fail "cannot append to ${file}"
    fi
    printf '%s\n' "$@" >> "${file}" || fail "cannot append to ${file}"
}

AUTHENTICATOR_CLASS="${AUTHENTICATOR_CLASS:-org.apache.hugegraph.auth.StandardAuthenticator}"

# Refused before any write: a bad class name must not reach gremlin-server.yaml
# while REST keeps its old value.
check_class_name "${AUTHENTICATOR_CLASS}"

# What the top-level `authentication` mapping of gremlin-server.yaml says:
#   none          no mapping, so the default block below is ours to append;
#   named         the mapping names a different class;
#   matching      its class matches AUTHENTICATOR_CLASS;
#   nameless      a mapping that names none, or a document the reader refuses
#                 -- check_auth_sides stops the boot on those.
gremlin_auth_state() {
    local file="$1"
    GREMLIN_AUTH="none"
    [[ -f "${file}" ]] || return 0
    GREMLIN_AUTH=$("${AUTH_CONFIG}" yaml-auth "${file}" \
        "${AUTHENTICATOR_CLASS}") || fail "cannot read ${file}"
}

# A mapping that names no authenticator would leave Gremlin on AllowAll beside
# an enforcing REST, so refuse to write the REST side beside it.
gremlin_auth_state "${CONF}/${GREMLIN_SERVER_CONF}"

if [[ "${GREMLIN_AUTH}" == "nameless" ]]; then
    fail "${GREMLIN_SERVER_CONF} carries an authentication mapping that names no authenticator, or a shape the reader refuses; writing ${REST_SERVER_CONF} beside it would enforce on REST and leave Gremlin on its default. Name authentication.authenticator in that mapping, or drop the mapping and let this script write both sides."
fi

# Read every value before the first write so an unreadable config cannot leave
# one auth side written.
REST_AUTHENTICATOR=$(props_get "auth.authenticator" "${CONF}/${REST_SERVER_CONF}")
REST_GRAPH_STORE=$(props_get "auth.graph_store" "${CONF}/${REST_SERVER_CONF}")
GRAPH_FACTORY=$(props_get "gremlin.graph" "${CONF}/graphs/${GRAPH_CONF}")

# The server right-trims property values before resolving the class, so a
# trailing-blank HugeFactory still opens the plain factory and needs wrapping.
while [[ "${GRAPH_FACTORY}" =~ [[:space:]]$ ]]; do
    GRAPH_FACTORY="${GRAPH_FACTORY%?}"
done

# Refuse a config this run owes a write to but cannot write, before touching
# the yaml. `-w` asks the shell because root can write a 0444 file.
if [[ -z "${REST_AUTHENTICATOR}" || -z "${REST_GRAPH_STORE}" ]] &&
    ! [[ -w "${CONF}/${REST_SERVER_CONF}" ]]; then
    fail "${REST_SERVER_CONF} is not writable and does not answer auth.authenticator and auth.graph_store, so this run owes it a write it cannot make; nothing was written"
fi
if [[ "${GRAPH_FACTORY}" == "org.apache.hugegraph.HugeFactory" ]] &&
    ! [[ -w "${CONF}/graphs/${GRAPH_CONF}" ]]; then
    fail "graphs/${GRAPH_CONF} is not writable and gremlin.graph is the plain HugeFactory, so this run owes it a write it cannot make; nothing was written"
fi

if [[ "${GREMLIN_AUTH}" == "named" ]] && [[ -z "${REST_AUTHENTICATOR}" ]]; then
    fail "${GREMLIN_SERVER_CONF} names an authenticator while ${REST_SERVER_CONF} names none. Configure both files consistently before restarting."
fi

# Appending AUTHENTICATOR_CLASS beside a different REST class would leave the
# two servers authenticating to different classes.
if [[ "${GREMLIN_AUTH}" == "none" ]] && [[ -n "${REST_AUTHENTICATOR}" ]] &&
    [[ "${REST_AUTHENTICATOR}" != "${AUTHENTICATOR_CLASS}" ]]; then
    fail "${REST_SERVER_CONF} names ${REST_AUTHENTICATOR} while ${GREMLIN_SERVER_CONF} has no authentication mapping. Set AUTHENTICATOR_CLASS=${REST_AUTHENTICATOR} to write that class to ${GREMLIN_SERVER_CONF}, or add the mapping yourself."
fi

if [[ "${GREMLIN_AUTH}" == "none" ]]; then
    append_lines "${CONF}/${GREMLIN_SERVER_CONF}" \
        'authentication: {' \
        "  authenticator: ${AUTHENTICATOR_CLASS}," \
        '  authenticationHandler: org.apache.hugegraph.auth.WsAndHttpBasicAuthHandler,' \
        '  config: {tokens: conf/rest-server.properties}' \
        '}'
fi

ensure_rest_prop "auth.authenticator" "${AUTHENTICATOR_CLASS}" \
    "${CONF}/${REST_SERVER_CONF}" 1
ensure_rest_prop "auth.graph_store" "hugegraph" \
    "${CONF}/${REST_SERVER_CONF}"

if [[ "${GRAPH_FACTORY}" == "org.apache.hugegraph.HugeFactory" ]]; then
    props_set "gremlin.graph" "org.apache.hugegraph.auth.HugeFactoryAuthProxy" \
        "${CONF}/graphs/${GRAPH_CONF}"
fi
