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

# Authentication properties are read and written by AuthConfigTool, the
# small Java helper shipped in bin/ next to this script. It uses the same
# parsers as the server (HugeConfig for .properties, Settings.read() plus
# the SnakeYAML node tree for gremlin-server.yaml), so what this script
# sees is what the server will read. Layouts without the helper are
# refused rather than guessed at with grep.
AUTH_CONFIG="${BIN}/auth-config.sh"
[[ -x "${AUTH_CONFIG}" ]] || fail "auth-config.sh not found beside this script"

# props_get is the only reader used here, and it treats any nonzero status from
# AuthConfigTool as an error: 2 means the file could not be read at all, which must
# not be mistaken for "the key is not there" and answered with a write.
props_get() {
    local status=0 value
    value=$("${AUTH_CONFIG}" get "$2" "$1") || status=$?
    if (( status > 0 )); then
        fail "cannot read $2"
    fi
    printf '%s' "${value}"
}

# Duplicate counting, conflict detection and keep-first collapsing now
# live in AuthConfigTool ensure.

# The character check for every class this script writes.  Java class names need
# no properties escaping; anything else would have to go through the entrypoint's
# encoder first.  It is one function rather than a pattern at each call site so
# the early refusal below and the write cannot drift apart.
check_class_name() {
    case "$1" in
        *[!A-Za-z0-9_\.\$]*) fail "refusing to write an unescaped value: $1" ;;
    esac
}

props_set() {
    check_class_name "$2"
    "${AUTH_CONFIG}" set "$3" "$1" "$2" || fail "cannot update $3"
}

# Give `$3` its default `$2` for key `$1`, in place, unless it already has a
# value.  Guarding on the key being present and appending was not the same
# question:
# `auth.authenticator=` and a bare `auth.authenticator` line both parse to the
# empty string (measured against java.util.Properties, which also strips the
# trailing blanks of `auth.authenticator=   `), so a presence check reported
# them as
# answered and the append was skipped -- while the entrypoint's
# check_auth_sides, which asks for the value rather than the key, counted the
# same file as unconfigured.  `loadAuthenticator("")` returns null, so REST then
# served without authentication next to a Gremlin that required it.
#
# props_set covers both shapes the guard had to split: with a definition
# present it replaces the first one where it stands (no duplicate for
# first-definition-wins to bury), with none present it appends.
#
# `$4` is the key's current value, read before the first write.  Reading it
# here instead -- `[[ -n "$(props_get "$1" "$3")" ]]` -- discarded the status of
# the command substitution, because `[[` only looks at the text, so props_get's
# refusal of a file AuthConfigTool cannot read (an `include` directive) exited the
# subshell, the guard saw an empty string, and props_set then tried to write
# that same unreadable file.
ensure_rest_prop() {
    # $4 (the pre-read current value) is no longer needed: the helper reads
    # the file itself and applies the same set-if-empty and
    # collapse-duplicates rules, refusing conflicting duplicates when $5
    # marks the key the yaml side also reads.
    if [[ "${5:-}" == "1" ]]; then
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

# Both writes skip a side that already carries a real value: re-runs are no-ops and
# no duplicate definitions are created (properties takes the first, YAML the last).
# Append with >> so GNU sed's $ address cannot fail on an empty file and so a
# missing trailing newline is added.
#
# Every write here has to be seen to succeed.  The docker entrypoint runs this
# script and trusts its exit status, and a partially updated tree -- REST
# configured, yaml append refused by a read-only mounted file -- is exactly the
# one-sided state the entrypoint refuses to start with.  Without errexit and
# these checks the script exited 0 on that half-done job.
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

# Refused here, before the first write, rather than at props_set's check when the
# value reaches rest-server.properties.  That check ran one statement after the
# yaml block below carried the same class into gremlin-server.yaml, so a value
# with a space in it left the yaml naming a class no server can load beside an
# untouched REST config -- the one-sided tree the entrypoint's check_auth_sides
# then stops the next boot on.  It did not self-repair either: once the yaml
# reads as `named` the append is skipped, so re-running with the variable fixed
# or unset wrote the default to REST only, exited 0, and left the two servers
# authenticating to different classes.
check_class_name "${AUTHENTICATOR_CLASS}"

# Does the Gremlin config carry a top-level `authentication` mapping, and does
# that mapping name an authenticator?  This is the same question
# check_auth_sides answers, so it has to go to the same reader: a mapping is
# the server's only at column 0, comment text is not content, and the key may
# be quoted.  grep asks it differently -- it sees only the bare spelling, so an
# operator's `"authentication":` block read as absent and a second default
# block was appended beside it, after which the two servers can resolve the key
# in opposite directions while REST keeps its existing authenticator.
#
# The answer lands in GREMLIN_AUTH: whether a mapping exists says nothing
# about whether it names a class, and only the second one decides what is
# safe to write.
#   none          no mapping, so the default block below is ours to append;
#   named         the operator's mapping names a different class;
#   matching      its class matches the class this script configures for REST;
#   nameless      a mapping that names none, or a document the reader refuses
#                 rather than guess about -- check_auth_sides stops the boot
#                 on those.
gremlin_auth_state() {
    local file="$1"
    GREMLIN_AUTH="none"
    [[ -f "${file}" ]] || return 0
    GREMLIN_AUTH=$("${AUTH_CONFIG}" yaml-auth "${file}" \
        "${AUTHENTICATOR_CLASS}") || fail "cannot read ${file}"
}

# Writing `auth.authenticator` is the one-way door: REST starts enforcing on
# the next boot, and TinkerPop 3.5.1 resolves a mapping that names no
# authenticator to AllowAllAuthenticator, so Gremlin keeps answering without
# credentials.  That is the same one-sided state this script exists to avoid,
# arrived at by a route the entrypoint does not guard -- enable-auth.sh ships
# in the release tarball, where nothing calls check_auth_sides first, so the
# refusal has to live here rather than lean on the caller.
gremlin_auth_state "${CONF}/${GREMLIN_SERVER_CONF}"

if [[ "${GREMLIN_AUTH}" == "nameless" ]]; then
    fail "${GREMLIN_SERVER_CONF} carries an authentication mapping that names no authenticator, or a shape the reader refuses; writing ${REST_SERVER_CONF} beside it would enforce on REST and leave Gremlin on its default. Name authentication.authenticator in that mapping, or drop the mapping and let this script write both sides."
fi

# Read every value before the first write: plain assignments make read failures
# fatal under errexit, so an unreadable config cannot leave one auth side written.
REST_AUTHENTICATOR=$(props_get "auth.authenticator" "${CONF}/${REST_SERVER_CONF}")
REST_GRAPH_STORE=$(props_get "auth.graph_store" "${CONF}/${REST_SERVER_CONF}")
GRAPH_FACTORY=$(props_get "gremlin.graph" "${CONF}/graphs/${GRAPH_CONF}")

# Wrap the graph factory only when it really is the plain HugeFactory, which is
# a question about the decoded value, so it goes through the same reader.
#
# The trailing blanks come off before the comparison because the server reads
# the trimmed line: commons-configuration right-trims a property line before it
# resolves the class, so a mounted `gremlin.graph=org.apache.hugegraph.HugeFactory  `
# opens the graph through the plain factory exactly as if it carried no blanks.
# java.util.Properties by itself keeps them (measured against JDK 17), which is
# why the reader hands the value back verbatim.  Comparing the untrimmed bytes
# left such a config unwrapped: authentication on both servers, and no
# HugeFactoryAuthProxy in front of the graph, which GraphManager only warns
# about.  A factory that is not HugeFactory stays untouched either way.
#
# The trim happens here rather than next to the write below because the
# writability guard under it asks the same question, and two copies of it would
# be free to disagree.
while [[ "${GRAPH_FACTORY}" =~ [[:space:]]$ ]]; do
    GRAPH_FACTORY="${GRAPH_FACTORY%?}"
done

# A config the script can read but not write has to be refused here, before the
# yaml block below, for the same reason the reads moved up.  `append_lines`
# guards only the file it appends to, so with a read-only rest-server.properties
# the yaml gained the authentication mapping, props_set then failed on the REST
# side, and the run exited 1 leaving the one-sided tree the comment above
# `append_lines` says must not happen -- and in the release tarball it does not
# repair itself: the appended block reads as a mapping, so the rerun after the
# operator restores write access stops on the unverifiable branch and the yaml
# has to be edited by hand.  Only a file this run actually owes a write to is
# guarded, so a read-only config that already answers every key still passes.
# `-w` asks the shell rather than reading the mode because root can write a 0444
# file, and refusing that would break the image it is meant to protect.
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

# The append below writes AUTHENTICATOR_CLASS into a yaml that has no
# mapping yet.  When REST already names a different class, that append pairs
# StandardAuthenticator on Gremlin with the operator's class on REST, and
# ensure_rest_prop keeps the REST value it found.  Refuse instead of writing
# an inconsistent tree.
if [[ "${GREMLIN_AUTH}" == "none" ]] && [[ -n "${REST_AUTHENTICATOR}" ]] &&
    [[ "${REST_AUTHENTICATOR}" != "${AUTHENTICATOR_CLASS}" ]]; then
    fail "${REST_SERVER_CONF} names ${REST_AUTHENTICATOR} while ${GREMLIN_SERVER_CONF} has no authentication mapping. Set AUTHENTICATOR_CLASS=${REST_AUTHENTICATOR} to write that class to ${GREMLIN_SERVER_CONF}, or add the mapping yourself."
fi

# Only a column-0 `authentication` mapping is the Gremlin server's, which is the
# rule the yaml reader applies to decide the same thing for check_auth_sides.  With
# a guard that disagreed on nesting, the entrypoint read the file as `none`, so
# parity held and it called this script, but the guard saw the nested key and
# skipped the append, writing the REST side only -- StandardAuthenticator on
# REST, TinkerPop's AllowAllAuthenticator on Gremlin.
if [[ "${GREMLIN_AUTH}" == "none" ]]; then
    append_lines "${CONF}/${GREMLIN_SERVER_CONF}" \
        'authentication: {' \
        "  authenticator: ${AUTHENTICATOR_CLASS}," \
        '  authenticationHandler: org.apache.hugegraph.auth.WsAndHttpBasicAuthHandler,' \
        '  config: {tokens: conf/rest-server.properties}' \
        '}'
fi

ensure_rest_prop "auth.authenticator" "${AUTHENTICATOR_CLASS}" \
    "${CONF}/${REST_SERVER_CONF}" "${REST_AUTHENTICATOR}" 1
ensure_rest_prop "auth.graph_store" "hugegraph" \
    "${CONF}/${REST_SERVER_CONF}" "${REST_GRAPH_STORE}"

# The value was trimmed, and the writability of this file was refused before the
# yaml append, both next to the reads that decided them.
if [[ "${GRAPH_FACTORY}" == "org.apache.hugegraph.HugeFactory" ]]; then
    props_set "gremlin.graph" "org.apache.hugegraph.auth.HugeFactoryAuthProxy" \
        "${CONF}/graphs/${GRAPH_CONF}"
fi
