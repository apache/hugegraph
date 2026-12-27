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

import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
import uuid

FIXTURE_SHA = "52c52778263e4ba81686a86de8eac2cf4b0df7ae"
FIXTURE_DIGEST = "1471ef5c7d70b6e51c4c0bc69f8ce956d14131e3675d6e9826e7a52685ebfc9a"
FIXTURE = (f"https://raw.githubusercontent.com/SebastianGruza/hugegraph-validation/{FIXTURE_SHA}/"
           "results/upgrade-170-to-master/scripts/hg_data.py")
COMPOSE_FILE = Path(__file__).with_name("compose-17.yml")
COMPOSE = ["docker", "compose", "-p", f"hg18-graphid-{uuid.uuid4().hex[:12]}", "-f", str(COMPOSE_FILE)]


def compose(*args, output=subprocess.PIPE, timeout=60):
    return subprocess.run([*COMPOSE, *args], check=True, timeout=timeout, stdout=output).stdout


def wait_for_indexes(url):
    # Index creation is asynchronous. Fail if a background task did not finish.
    expected = {"personByCity", "personByAge", "softwareByDesc", "knowsByWeight"}
    deadline = time.monotonic() + 90
    while True:
        response = json.loads(subprocess.check_output(["curl", "--compressed", "-fsS", "--max-time", "10",
                                                       url + "/graphs/hugegraph/schema/indexlabels"]))
        labels = response["indexlabels"] if isinstance(response, dict) else response
        states = {item["name"]: item["status"] for item in labels}
        if all(states.get(name) == "CREATED" for name in expected):
            return
        if time.monotonic() >= deadline or any(states.get(name) not in (None, "CREATING", "CREATED")
                                               for name in expected):
            raise RuntimeError(f"Fixture indexes not ready: {states}")
        time.sleep(1)


def check_queries(baseline):
    checks = [entry for entry in baseline if entry["step"].startswith("gremlin ")]
    if len(checks) != 16 or len({q["step"] for q in checks}) != 16 or any(q["status"] != 200 for q in checks):
        raise RuntimeError("Expected 16 distinct successful fixture queries")
    # The order and constants are fixed by FIXTURE_DIGEST. Keep LIST order and
    # numeric/boolean types. Only the SET and the values() stream are unordered.
    person = {"id": "1:p7", "label": "person", "name": ["p7"], "age": [27], "city": ["Krakow"],
              "score": [10.5], "ratio": [1.75], "big": [1000000000007], "ok": [False],
              "born": ["1997-01-08 00:00:00.000"], "tags": [["t7", "u7"]], "flags": [[7, 107]]}
    props = [["t3", "u3"], [3, 103], "1993-01-04 00:00:00.000", 1000000000003, True, 0.75, 4.5]
    expected = [[29], [63], [20], [5], [4], [40], [20], [3], [person], [10], [10], [5], [22], ["p9"], ["s1"], props]
    for i, (check, wanted) in enumerate(zip(checks, expected)):
        actual = check["data"]
        if i == 8:
            actual[0]["flags"][0].sort()
        if i == 15:
            for value in actual:
                if isinstance(value, list) and all(type(v) is int for v in value):
                    value.sort()
            actual = sorted(actual, key=json.dumps)
            wanted = sorted(wanted, key=json.dumps)
        if json.dumps(actual, sort_keys=True) != json.dumps(wanted, sort_keys=True):
            raise RuntimeError(f"Unexpected result for {check['step']}: {actual!r}, expected {wanted!r}")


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
    root = Path(sys.argv[1]).resolve()
    evidence = root / "evidence"
    evidence.mkdir(parents=True, exist_ok=False)
    (evidence / "compose-17.yml").write_bytes(COMPOSE_FILE.read_bytes())
    fixture = root / "hg_data.py"
    subprocess.run(["curl", "-fsSL", "--retry", "3", "--max-time", "40", FIXTURE, "-o", str(fixture)],
                   check=True, timeout=200)
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != FIXTURE_DIGEST:
        raise RuntimeError("Unexpected fixture digest")

    stopped = set()
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "240", timeout=480)
        url = "http://" + compose("port", "server", "8080").decode().strip()
        for mode in ("write", "read"):
            if mode == "read":
                wait_for_indexes(url)
            with (evidence / f"fixture-{mode}.log").open("wb") as output:
                subprocess.run([sys.executable, str(fixture), mode, url, str(evidence / f"fixture-{mode}.json")],
                               stdout=output, stderr=subprocess.STDOUT, check=True, timeout=180)
        check_queries(json.loads((evidence / "fixture-read.json").read_text()))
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
        "fixture_revision": FIXTURE_SHA, "fixture_script_sha256": FIXTURE_DIGEST,
        "vertices": 29, "edges": 63, "gremlin_requests": 16, "snapshots": published,
        "warning": "Source generation only. No conversion or upgrade tested."
    }, indent=2))
    print("PASS: official 1.7 HStore source created, 29 V / 63 E and 16 verified queries. No upgrade tested.")


if __name__ == "__main__":
    main()
