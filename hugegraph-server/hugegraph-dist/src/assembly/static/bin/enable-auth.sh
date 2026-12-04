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

# Reading and writing .properties files goes through props.awk, the same helper
# the docker entrypoint uses, because the keys below can be spelled in every way
# java.util.Properties accepts: `=`/`:`/bare-whitespace separators, a form feed
# as whitespace, `\.` or `\u002e` for the dots, and LF, CRLF or CR line
# terminators.  grep and sed see a different file.  A legal
# `gremlin\u002egraph=org.apache.hugegraph.HugeFactory` matched no pattern at
# all, so the factory was never wrapped for auth even though both servers were
# told authentication was on -- and the CR byte that the previous pattern had
# to be handed a carriage return for is now handled by the reader itself.
#
# props.awk is packaged in this same bin/ directory by the release assembly, so
# it is present in the tarball and in the image.  PROPS_AWK lets a caller point
# at a different copy; the entrypoint reads that same variable for itself.
for candidate in "${PROPS_AWK:-}" "${BIN}/props.awk" "${TOP}/props.awk"; do
    if [[ -n "${candidate}" && -f "${candidate}" ]]; then
        PROPS_AWK="${candidate}"
        break
    fi
done
[[ -n "${PROPS_AWK:-}" ]] || fail "props.awk not found beside this script"

# Use the same Gremlin configuration reader as the entrypoint. Current
# distributions ship it in bin/; older images placed it in the install home.
YAMLSCAN=""
for candidate in "${YAMLSCAN_AWK:-}" "${BIN}/yamlscan.awk" "${TOP}/yamlscan.awk"; do
    if [[ -n "${candidate}" && -f "${candidate}" ]]; then
        YAMLSCAN="${candidate}"
        break
    fi
done

# props_get is the only reader used here, and it treats any nonzero status from
# props.awk as an error: 2 means the file could not be read at all, which must
# not be mistaken for "the key is not there" and answered with a write.
props_get() {
    local status=0 value
    value=$(PROPS_MODE=get PROPS_DECODED=1 PROPS_KEY="$1" PROPS_FILE="$2" \
        awk -f "${PROPS_AWK}" /dev/null) || status=$?
    if (( status > 0 )); then
        fail "cannot read $2"
    fi
    printf '%s' "${value}"
}

# How many logical definitions a key carries, `0` when it has none.  Like
# props_get, a nonzero status means the file could not be read rather than the
# key being absent, so the status has to survive to the caller instead of
# collapsing into an empty string that reads as "nothing there".
props_count() {
    local status=0 value
    value=$(PROPS_MODE=count PROPS_KEY="$1" PROPS_FILE="$2" \
        awk -f "${PROPS_AWK}" /dev/null) || status=$?
    if (( status > 0 )); then
        return "${status}"
    fi
    printf '%s' "${value}"
}

# Whether a key's repeated definitions disagree on a non-empty value.  `count`
# cannot tell an older image's identical leftovers from two different classes,
# and that difference decides between collapsing and refusing.
props_conflict() {
    local status=0 value
    value=$(PROPS_MODE=conflict PROPS_KEY="$1" PROPS_FILE="$2" \
        awk -f "${PROPS_AWK}" /dev/null) || status=$?
    if (( status > 0 )); then
        fail "cannot read $2"
    fi
    printf '%s' "${value}"
}

# Collapse a key to its first definition, dropping the rest, keeping the bytes
# the server has already been reading.  Going through props_set with a value
# from props_get is not the same thing: props_get decodes, and a decoded value
# containing `=`, `:` or a leading blank does not come back off the encoder
# byte-identical.
props_keep_first() {
    PROPS_MODE=set PROPS_KEEP_FIRST=1 PROPS_KEY="$1" PROPS_FILE="$2" \
        awk -f "${PROPS_AWK}" /dev/null || fail "cannot update $2"
}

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
    PROPS_MODE=set PROPS_KEY="$1" PROPS_VALUE_ENCODED="$2" PROPS_FILE="$3" \
        awk -f "${PROPS_AWK}" /dev/null || fail "cannot update $3"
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
# refusal of a file props.awk cannot read (an `include` directive) exited the
# subshell, the guard saw an empty string, and props_set then tried to write
# that same unreadable file.
ensure_rest_prop() {
    if [[ -z "$4" ]]; then
        props_set "$1" "$2" "$3"
        return 0
    fi
    # `$4` non-empty only ever spoke about the FIRST definition, so an older
    # image that appended on every restart left the key defined two or three
    # times and this guard let all of them stand.  HugeConfig then reads the key
    # as a list, `InitStore` fails with "Invalid value for key
    # 'auth.authenticator'", and the upgraded container never boots.  Collapsing
    # to the first definition is the answer that changes nothing the server has
    # already been reading.
    local definitions
    definitions=$(props_count "$1" "$3") || fail "cannot read $3"
    if (( definitions > 1 )); then
        # `$5` marks the key the yaml side also reads.  Only there is a repeated
        # definition with different values something other than a legacy
        # duplicate: this reader keeps the first and the yaml reader keeps the
        # last, so the two servers would enforce different authenticators and
        # neither file looks wrong on its own.  No collapse keeps what the
        # operator configured, so refuse and name the file.  A key only this
        # file carries, like auth.graph_store, has one reader and collapses.
        if [[ "${5:-}" == "1" && "$(props_conflict "$1" "$3")" == "1" ]]; then
            fail "$3 defines $1 more than once with different values; the" \
                "properties reader keeps the first and gremlin-server.yaml keeps" \
                "the last. Keep the intended definition and remove any" \
                "extra authentication mapping appended to ${GREMLIN_SERVER_CONF}"
        fi
        props_keep_first "$1" "$3"
    fi
    return 0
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

# Both writes below skip a side that already carries a real value, so they are
# no-ops on a mounted config or a re-run.  Appending unconditionally used to
# create duplicate definitions that the properties parser (first definition
# wins) and the yaml parser (last wins) resolved in opposite directions, leaving
# Gremlin and REST on different authenticators.  That is why the REST side goes
# through ensure_rest_prop rather than a presence guard plus an append: a
# presence guard also lets a defined-but-empty key count as answered, and the
# appended default would then be the definition the server never reads.
#
# Appended with `>>` rather than `sed -i '$a\...'`: GNU sed's `$` address never
# matches when the file has no lines, so on an empty mounted config every append
# silently did nothing.  `sed -i '$a'` also closed the previous last line for us,
# which `>>` does not, so a file without a trailing newline gets one first.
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
# The answer lands in GREMLIN_AUTH, and there are three of them because two
# were not enough: whether a mapping exists says nothing about whether it
# names a class, and only the second one decides what is safe to write.
#   none          no mapping, so the default block below is ours to append;
#   named         the operator's mapping names a different class;
#   matching      its class matches the class this script configures for REST;
#   nameless      a mapping that names none, or a document the reader refuses
#                 rather than guess about -- yamlscan.awk reports both as
#                 nameless and check_auth_sides stops the boot on them.
#   unverifiable  only the fallback for older installations can produce this: grep saw the key
#                 but has no reader to tell the three cases apart.
GREMLIN_AUTH=""
gremlin_auth_state() {
    local file="$1"
    GREMLIN_AUTH="none"
    [[ -f "${file}" ]] || return 0
    if [[ -n "${YAMLSCAN}" ]]; then
        GREMLIN_AUTH=$(awk -v expected_class="${AUTHENTICATOR_CLASS}" \
            -f "${YAMLSCAN}" "${file}") || fail "cannot read ${file}"
        return 0
    fi
    # No parser in this older layout.  Match what grep can
    # honestly answer here: a column-0 key in either quote style or none.  The
    # nested-mapping and comment cases are the ones that need the real reader,
    # and the image, where the entrypoint runs this script, always has it.
    if grep -Eq "^[\"']?authentication[\"']?[[:blank:]]*:" "${file}"; then
        GREMLIN_AUTH="unverifiable"
    fi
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

# Every value the decisions below act on is read here, before the first write.
# A plain assignment is what makes the read fatal: errexit sees the status of a
# command substitution on an assignment statement, while `[[ -n "$(props_get
# ...)" ]]` looked only at the text and discarded it.  Reading rest-server.properties
# from ensure_rest_prop instead discovered an unreadable file one statement after
# the yaml block had been appended, leaving the yaml naming StandardAuthenticator
# beside a REST config with no `auth.authenticator` -- the one-sided tree this
# script exists to prevent. Older installations without a reader then refused to
# repair themselves: the appended block reads as a mapping, so a rerun after the operator
# fixes the include line stops on the unverifiable branch below.
# graphs/hugegraph.properties was read last of all, so an unreadable graph config
# let the run write both auth sides and leave the factory unwrapped.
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
    scanner_match=$(printf '%s\n' "authentication: {authenticator: ${AUTHENTICATOR_CLASS}}" | \
        awk -v expected_class="${AUTHENTICATOR_CLASS}" -f "${YAMLSCAN}") || scanner_match=""
    if [[ "${scanner_match}" != "matching" ]]; then
        fail "The installed yamlscan.awk cannot verify the Gremlin class. Use bin/yamlscan.awk from the current distribution or configure the matching auth.authenticator in ${REST_SERVER_CONF}."
    fi
    fail "${GREMLIN_SERVER_CONF} names an authenticator while ${REST_SERVER_CONF} names none. Configure both files consistently before restarting."
fi

if [[ "${GREMLIN_AUTH}" == "unverifiable" ]] && [[ -z "${REST_AUTHENTICATOR}" ]]; then
    # The operator already naming a class on the REST side is the one answer
    # this layout can act on without a reader: ensure_rest_prop then has
    # nothing to write, so both sides stay as the operator left them.
    fail "${GREMLIN_SERVER_CONF} has a top-level authentication mapping and this layout has no yaml reader to tell whether it names an authenticator, while ${REST_SERVER_CONF} names none. Set auth.authenticator there yourself, or run this from the server image, which ships the reader."
fi

# Only a column-0 `authentication` mapping is the Gremlin server's, which is the
# rule yamlscan.awk applies to decide the same thing for check_auth_sides.  With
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
