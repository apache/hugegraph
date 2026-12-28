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
# Test stand-in for bin/auth-config.sh (org.apache.hugegraph.cmd.AuthConfigTool).
# The Java helper is not built in the shell harnesses, so this implements its
# subcommand contract with the python3 interpreter the CI runners provide:
#   get <properties-file> <key>
#   set <properties-file> <key> <value>
#   set-from-env <properties-file> <key> <env-var>
#   ensure <properties-file> <key> <value> [strict]
#   yaml-auth <gremlin-server.yaml> <expected-class>
# It is a test fixture only and is never shipped.

set -u

exec python3 - "$@" <<'PY'
import os
import sys


def decode(raw):
    out = []
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch != "\\" or i + 1 >= n:
            out.append(ch)
            i += 1
            continue
        nxt = raw[i + 1]
        if nxt == "u" and i + 5 < n + 1:
            try:
                code = int(raw[i + 2:i + 6], 16)
                if 0xD800 <= code <= 0xDBFF and raw[i + 6:i + 8] == "\\u":
                    low = int(raw[i + 8:i + 12], 16)
                    if 0xDC00 <= low <= 0xDFFF:
                        code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00)
                        out.append(chr(code))
                        i += 12
                        continue
                out.append(chr(code))
                i += 6
                continue
            except ValueError:
                pass
        out.append({"t": "\t", "n": "\n", "r": "\r", "f": "\f"}.get(nxt, nxt))
        i += 2
    return "".join(out)


def encode(value):
    out = []
    for ch in value:
        if ch == "\\":
            out.append("\\\\")
        elif ch == " ":
            out.append("\\u0020")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\f":
            out.append("\\f")
        elif 32 <= ord(ch) <= 126:
            out.append(ch)
        elif ord(ch) <= 0xFFFF:
            out.append("\\u%04x" % ord(ch))
        else:
            cp = ord(ch) - 0x10000
            out.append("\\u%04x\\u%04x" % (0xD800 + (cp >> 10), 0xDC00 + (cp & 0x3FF)))
    return "".join(out)


def parse(line):
    """Split one properties line into (key, raw_value); None for comments/blank."""
    line = line.rstrip("\r\n")
    stripped = line.strip()
    if not stripped or stripped[0] in "#!":
        return None
    i = 0
    key = []
    while i < len(line):
        ch = line[i]
        if ch == "\\" and i + 1 < len(line):
            key.append(line[i:i + 2])
            i += 2
            continue
        if ch in "=: \t":
            break
        key.append(ch)
        i += 1
    while i < len(line) and line[i] in " \t":
        i += 1
    if i < len(line) and line[i] in "=:":
        i += 1
        while i < len(line) and line[i] in " \t":
            i += 1
    return decode("".join(key)), line[i:].rstrip("\r\n").rstrip()


def read_entries(path):
    entries = []
    if not os.path.isfile(path):
        return entries
    with open(path, "r", encoding="utf-8", errors="surrogateescape") as handle:
        for line in handle:
            parsed = parse(line)
            if parsed is not None:
                entries.append(parsed)
    return entries


def write_entries(path, entries):
    with open(path, "w", encoding="utf-8", errors="surrogateescape") as handle:
        for key, raw in entries:
            handle.write("%s=%s\n" % (key, raw))


def values_for(entries, key):
    return [decode(raw) for k, raw in entries if k == key]


def cmd_get(path, key):
    values = values_for(read_entries(path), key)
    sys.stdout.write((values[0] if values else "") + "\n")


def cmd_set(path, key, value):
    entries = read_entries(path)
    encoded = encode(value)
    kept, replaced = [], False
    for k, raw in entries:
        if k == key:
            if not replaced:
                kept.append((key, encoded))
                replaced = True
            continue
        kept.append((k, raw))
    if not replaced:
        kept.append((key, encoded))
    write_entries(path, kept)


def cmd_ensure(path, key, value, strict):
    entries = read_entries(path)
    values = values_for(entries, key)
    if not values or values[0] == "":
        cmd_set(path, key, value)
        return 0
    distinct = {v for v in values if v}
    if len(values) > 1:
        if strict and len(distinct) > 1:
            sys.stderr.write(
                "AuthConfigTool: %s defines %s more than once with different "
                "values; keep the intended definition and remove the extras\n"
                % (path, key))
            return 3
        cmd_set(path, key, values[0])
    return 0


def cmd_yaml_auth(path, expected):
    if not os.path.isfile(path):
        print("none")
        return 0
    found = None
    in_auth = False
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                indent = len(line) - len(line.lstrip())
                if indent == 0:
                    in_auth = line.split(":", 1)[0].strip() == "authentication"
                    continue
                if in_auth and line.split(":", 1)[0].strip() == "authenticator":
                    found = line.split(":", 1)[1].strip().strip("'\"")
    except OSError:
        print("nameless")
        return 0
    if found is None:
        print("none" if not in_auth else "nameless")
        return 0
    if not found:
        print("nameless")
        return 0
    print("matching" if found == expected else "named")
    return 0


args = sys.argv[1:]
if not args:
    sys.exit(1)
command = args[0]
if command == "get" and len(args) == 3:
    cmd_get(args[1], args[2])
elif command == "set" and len(args) == 4:
    cmd_set(args[1], args[2], args[3])
elif command == "set-from-env" and len(args) == 4:
    raw = os.environb.get(args[3].encode())
    if raw is None:
        sys.stderr.write(
            "AuthConfigTool: environment variable %s is not set\n" % args[3])
        sys.exit(1)
    # Match AuthConfigTool's System.getenv(): the JVM decodes environment
    # bytes as UTF-8 and replaces malformed sequences with U+FFFD.
    value = raw.decode("utf-8", "replace")
    cmd_set(args[1], args[2], value)
elif command == "ensure" and len(args) in (4, 5):
    strict = len(args) == 5 and args[4] == "strict"
    sys.exit(cmd_ensure(args[1], args[2], args[3], strict))
elif command == "yaml-auth" and len(args) == 3:
    sys.exit(cmd_yaml_auth(args[1], args[2]))
else:
    sys.stderr.write("AuthConfigTool fixture: bad usage: %s\n" % " ".join(args))
    sys.exit(1)
PY
