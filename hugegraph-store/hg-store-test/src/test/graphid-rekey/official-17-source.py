#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Generate a stopped single-owner 1.7 HStore fixture for upgrade testing."""

import gzip
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
import uuid
from urllib.request import Request, urlopen

GRAPH = "/graphs/hugegraph"
ALIASES = {"graph": "DEFAULT-hugegraph", "g": "__g_DEFAULT-hugegraph"}
COMPOSE_FILE = Path(__file__).with_name("compose-17.yml")
COMPOSE = ["docker", "compose", "-p", f"graphid-upgrade-{uuid.uuid4().hex[:12]}", "-f", str(COMPOSE_FILE)]


def compose(*args, output=subprocess.PIPE, timeout=60):
    return subprocess.run([*COMPOSE, *args], check=True, timeout=timeout, stdout=output).stdout


def wait_for_indexes(url):
    # Index creation is asynchronous. Fail if a background task did not finish.
    expected = {"personByCity", "personByAge", "softwareByDesc", "knowsByWeight"}
    deadline = time.monotonic() + 90
    while True:
        response = request(url, GRAPH + "/schema/indexlabels")
        labels = response["indexlabels"] if isinstance(response, dict) else response
        states = {item["name"]: item["status"] for item in labels}
        if all(states.get(name) == "CREATED" for name in expected):
            return
        if time.monotonic() >= deadline or any(states.get(name) not in (None, "CREATING", "CREATED")
                                               for name in expected):
            raise RuntimeError(f"Fixture indexes not ready: {states}")
        time.sleep(1)


def request(url, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    query = Request(url + path, data=data, headers={"Content-Type": "application/json"})
    with urlopen(query, timeout=60) as response:
        body = response.read()
        # The 1.7 Gremlin endpoint can compress responses unconditionally.
        if response.headers.get("Content-Encoding", "").lower() == "gzip":
            body = gzip.decompress(body)
        return json.loads(body)


def create_fixture(url):
    """Build one graph using the same batch APIs that wrote legacy keys."""
    schema = GRAPH + "/schema/"
    properties = {
        "name": "TEXT", "age": "INT", "city": "TEXT", "score": "DOUBLE",
        "ratio": "FLOAT", "big": "LONG", "ok": "BOOLEAN", "born": "DATE",
        "tags": "TEXT", "flags": "INT", "description": "TEXT", "weight": "DOUBLE",
    }
    for name, kind in properties.items():
        cardinality = {"tags": "LIST", "flags": "SET"}.get(name, "SINGLE")
        request(url, schema + "propertykeys",
                {"name": name, "data_type": kind, "cardinality": cardinality})
    people = []
    for i in range(20):
        people.append({"name": f"p{i}", "age": 20 + i, "city": "Krakow" if i % 2 else "Paris",
                       "score": i * 1.5, "ratio": i / 4, "big": 1000000000000 + i,
                       "ok": i % 3 == 0, "born": f"{1990 + i}-01-{i + 1:02d} 00:00:00.000",
                       "tags": [f"t{i}", f"u{i}"], "flags": [i, i + 100]})
    for label, fields in (("person", list(people[0])), ("software", ["name", "description"])):
        request(url, schema + "vertexlabels", {"name": label, "properties": fields,
                "id_strategy": "PRIMARY_KEY", "primary_keys": ["name"]})
    request(url, schema + "vertexlabels",
            {"name": "custom", "properties": ["name"], "id_strategy": "CUSTOMIZE_STRING"})
    for label, source, target in (("knows", "person", "person"), ("created", "person", "software"),
                                  ("uses", "custom", "software")):
        request(url, schema + "edgelabels", {"name": label, "source_label": source,
                "target_label": target, "properties": ["weight"], "frequency": "SINGLE"})
    vertices = [{"label": "person", "properties": p} for p in people]
    vertices += [{"label": "software", "properties": {"name": f"s{i}", "description": "tool"}}
                 for i in range(5)]
    vertices += [{"label": "custom", "id": f"c{i}", "properties": {"name": f"c{i}"}}
                 for i in range(4)]
    ids = request(url, GRAPH + "/graph/vertices/batch", vertices)
    if len(ids) != len(vertices) or len(set(ids)) != len(vertices):
        raise RuntimeError("Unexpected vertex IDs")

    def edge(label, start, end, weight):
        return {"label": label, "outV": ids[start], "inV": ids[end],
                "outVLabel": vertices[start]["label"], "inVLabel": vertices[end]["label"],
                "properties": {"weight": float(weight)}}

    edges = [edge("knows", i, (i + k + 1) % 20, 2 * i + k) for i in range(20) for k in (0, 1)]
    edges += [edge("created", i, 20 + i % 5, i) for i in range(20)]
    edges += [edge("uses", 25 + i, 20 + i, i) for i in range(3)]
    if len(request(url, GRAPH + "/graph/edges/batch", edges)) != len(edges):
        raise RuntimeError("Unexpected edge count")
    for name, label, field, kind in (("personByCity", "person", "city", "SECONDARY"),
                                      ("personByAge", "person", "age", "RANGE"),
                                      ("softwareByDesc", "software", "description", "SECONDARY"),
                                      ("knowsByWeight", "knows", "weight", "RANGE")):
        request(url, schema + "indexlabels", {"name": name, "base_value": label,
                "base_type": "EDGE_LABEL" if label == "knows" else "VERTEX_LABEL",
                "index_type": kind, "fields": [field]})


def verify_fixture(url, evidence):
    person = {"id": "1:p7", "label": "person", "name": ["p7"], "age": [27], "city": ["Krakow"],
              "score": [10.5], "ratio": [1.75], "big": [1000000000007], "ok": [False],
              "born": ["1997-01-08 00:00:00.000"], "tags": [["t7", "u7"]], "flags": [[7, 107]]}
    props = [["t3", "u3"], [3, 103], "1993-01-04 00:00:00.000", 1000000000003, True, 0.75, 4.5]
    queries = [
        ("g.V().count()", [29]), ("g.E().count()", [63]),
        ("g.V().hasLabel('person').count()", [20]), ("g.V().hasLabel('software').count()", [5]),
        ("g.V().hasLabel('custom').count()", [4]), ("g.E().hasLabel('knows').count()", [40]),
        ("g.E().hasLabel('created').count()", [20]), ("g.E().hasLabel('uses').count()", [3]),
        ("g.V('1:p7').valueMap(true)", [person]),
        ("g.V().has('person','city','Krakow').count()", [10]),
        ("g.V().has('person','age',gte(30)).count()", [10]),
        ("g.V().has('software','description','tool').count()", [5]),
        ("g.E().has('knows','weight',gte(18.0d)).count()", [22]),
        ("g.V('1:p7').out('knows').values('name').order().tail(1)", ["p9"]),
        ("g.V('1:p6').out('created').values('name')", ["s1"]),
        ("g.V('1:p3').values('tags','flags','born','big','ok','ratio','score')", props),
    ]
    results = {}
    for query, expected in queries:
        reply = request(url, "/gremlin", {"gremlin": query, "aliases": ALIASES,
                                          "language": "gremlin-groovy", "bindings": {}})
        if reply["status"]["code"] != 200:
            raise RuntimeError(f"Gremlin query failed: {query}")
        actual = reply["result"]["data"]
        # SET and the values() stream are unordered. Do not sort a LIST.
        if expected == [person]:
            actual[0]["flags"][0].sort()
        if expected is props:
            for value in actual:
                if isinstance(value, list) and all(type(v) is int for v in value):
                    value.sort()
            actual = sorted(actual, key=json.dumps)
            expected = sorted(expected, key=json.dumps)
        if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
            raise RuntimeError(f"Unexpected result for {query}: {actual!r}, expected {expected!r}")
        results[query] = actual
    (evidence / "fixture-read.json").write_text(json.dumps(results, indent=2))


def snapshots():
    # A checkpoint can exist before JRaft publishes snapshot_<index>.
    paths = compose("exec", "-T", "store", "bash", "-ec", """
        cd storage
        test "$(ls -1 db)" = $'00000\\n00001'
        test "$(ls -1 raft)" = $'00000\\n00001'
        for dir in raft/*/snapshot/snapshot_*; do
            if [[ -s "$dir/__raft_snapshot_meta" && -s "$dir/data/CURRENT" && -f "$dir/should_not_load" ]]; then
                echo "$dir"
            fi
        done
    """).decode().splitlines()
    found = {}
    for path in paths:
        _, group, _, name = path.split("/")
        if group in found:
            return {}
        found[group] = int(name.removeprefix("snapshot_"))
    return found


def snapshot(evidence):
    before = snapshots()
    result = compose("exec", "-T", "store", "curl", "-fsS", "http://127.0.0.1:8520/test/snapshot")
    (evidence / "snapshot-response.json").write_bytes(result)
    deadline = time.monotonic() + 120
    while True:
        current = snapshots()
        if all(current.get(g, 0) > before.get(g, 0) for g in ("00000", "00001")):
            return current
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Incomplete snapshot set: previous={before}, observed={current}")
        time.sleep(1)


def stop(role):
    # 1.7 images tail /dev/null. Wait for the actual JVM, including slow Store shutdown.
    compose("exec", "-T", role, "bash", "-ec", """
        pid=$(cat bin/pid)
        test "$(cat /proc/$pid/comm)" = java
        kill -TERM "$pid"
        timeout 270 tail --pid="$pid" -f /dev/null
    """, timeout=285)


def collect(evidence, stopped):
    errors = []
    for role, data in (("server", []), ("store", ["storage"]), ("pd", ["pd_data"])):
        if role not in stopped:
            try:
                stop(role)
            except (OSError, subprocess.SubprocessError) as error:
                errors.append(f"{role} shutdown: {error}")
        try:
            # Ordinary copies can expand sparse JRaft segments to GiB.
            target = evidence / f"{role}-data.tar.gz"
            partial = target.with_suffix(".gz.part")
            with partial.open("wb") as archive:
                compose("exec", "-T", role, "tar", "--sparse", "-czf", "-", "conf", "logs", *data,
                        output=archive)
            partial.rename(target)
        except (OSError, subprocess.SubprocessError) as error:
            errors.append(f"{role} archive: {error}")
    try:
        with (evidence / "compose.log").open("wb") as log:
            compose("logs", "--no-color", output=log)
    except (OSError, subprocess.SubprocessError) as error:
        errors.append(f"compose logs: {error}")
    if errors:
        for error in errors:
            print(f"Fixture collection failed: {error}", file=sys.stderr)
        project = shlex.join(COMPOSE)
        print(f"Retaining failed fixture. Inspect with {project} ps -a. "
              "Use docker cp on stopped containers and allow for sparse files to expand. "
              f"After recovery, remove with {project} down --volumes.", file=sys.stderr)
        compose("stop", "--timeout", "3")
    else:
        compose("down", "--volumes", "--timeout", "3")
    return errors


def main():
    if len(sys.argv) != 2:
        raise SystemExit("Usage: official-17-source.py NEW_OUTPUT_DIRECTORY")
    root = Path(sys.argv[1]).resolve()
    evidence = root / "evidence"
    evidence.mkdir(parents=True, exist_ok=False)
    (evidence / "compose-17.yml").write_bytes(COMPOSE_FILE.read_bytes())
    stopped = set()
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "240", timeout=480)
        url = "http://" + compose("port", "server", "8080").decode().strip()
        create_fixture(url)
        wait_for_indexes(url)
        verify_fixture(url, evidence)
        stop("server")
        stopped.add("server")
        published = snapshot(evidence)
        stop("store")
        stopped.add("store")
        if snapshots() != published:
            raise RuntimeError("Published snapshots changed during shutdown")
    finally:
        errors = collect(evidence, stopped)
    if errors:
        raise RuntimeError("Unclean shutdown or incomplete evidence")

    (evidence / "SOURCE_GENERATED_NOT_UPGRADED.json").write_text(json.dumps({
        "vertices": 29, "edges": 63, "gremlin_requests": 16, "snapshots": published,
        "warning": "Source generation only. No conversion or upgrade tested."
    }, indent=2))
    print("PASS: official 1.7 HStore source created, 29 V / 63 E and 16 verified queries. No upgrade tested.")


if __name__ == "__main__":
    main()
