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
"""Generate a bounded, fresh official 1.7 HStore source; NOT an upgrade test."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request

RELEASE = "https://github.com/apache/hugegraph/releases/download/1.7.0/apache-hugegraph-incubating-1.7.0.tar.gz"
RELEASE_SHA = "e9b95b5afac156f251a12134a03a27579cca9ed7cca7e42ad0529e639b1cde1e"
FIXTURE_SHA = "52c52778263e4ba81686a86de8eac2cf4b0df7ae"
FIXTURE_DIGEST = "1471ef5c7d70b6e51c4c0bc69f8ce956d14131e3675d6e9826e7a52685ebfc9a"
FIXTURE = f"https://raw.githubusercontent.com/SebastianGruza/hugegraph-validation/{FIXTURE_SHA}/results/upgrade-170-to-master/scripts/hg_data.py"


def http(path, body=None):
    payload = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(path, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as reply:
        raw = reply.read()
        if raw.startswith(b"\x1f\x8b"):
            raw = gzip.decompress(raw)
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw.decode()


def download(url, target, expected):
    # Release and fixture downloads occasionally return HTTP 503. Retry only
    # transient responses and keep the original digest pin on every attempt.
    with target.open("xb") as output:
        for attempt in range(3):
            try:
                with urllib.request.urlopen(url, timeout=120) as response:
                    h = hashlib.sha256()
                    output.seek(0)
                    output.truncate()
                    while chunk := response.read(1024 * 1024):
                        h.update(chunk)
                        output.write(chunk)
                break
            except urllib.error.HTTPError as error:
                error.close()
                if attempt == 2 or error.code not in (429, 500, 502, 503, 504):
                    raise
                print(f"HTTP {error.code} fetching {target.name}, retrying", flush=True)
                time.sleep(5 * (attempt + 1))
    digest = h.hexdigest()
    if digest != expected:
        raise RuntimeError(f"Checksum mismatch for {url}: {digest}")
    return digest


def property_file(path, updates):
    lines = path.read_text().splitlines()
    lines = [line for line in lines if line.partition("=")[0].strip() not in updates]
    path.write_text("\n".join(lines + [f"{k}={v}" for k, v in updates.items()]) + "\n")


def wait_for_indexes():
    # Schema creation is asynchronous in 1.7. A fixed delay in the upstream
    # write fixture can expire while the index still rejects queries.
    expected = {"personByCity", "personByAge", "softwareByDesc", "knowsByWeight"}
    deadline = time.monotonic() + 120
    while True:
        response = http("http://127.0.0.1:8080/graphs/hugegraph/schema/indexlabels")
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


def snapshot_indexes(raft):
    # JRaft publishes snapshot_<index> after registration and writer.close().
    # The checkpoint CURRENT file alone is created before that step.
    completed = {}
    for group in raft.iterdir():
        directories = list((group / "snapshot").glob("snapshot_*"))
        if len(directories) != 1:
            continue
        path = directories[0]
        index = path.name.removeprefix("snapshot_")
        if not index.isdecimal() or int(index) <= 0:
            continue
        try:
            if ((path / "__raft_snapshot_meta").stat().st_size > 0 and
                    (path / "data/CURRENT").stat().st_size > 0 and
                    (path / "should_not_load").is_file()):
                completed[group.name] = int(index)
        except FileNotFoundError:
            # A newer snapshot may have replaced this directory while listing.
            continue
    return completed


def main():
    root = Path(sys.argv[1]).resolve()
    root.mkdir(parents=True, exist_ok=False)
    evidence = root / "evidence"
    evidence.mkdir()
    processes = []
    handles = []
    components = {}
    forced_stops = []

    def launch(name, command, cwd):
        log = (evidence / f"{name}.log").open("wb")
        handles.append(log)
        process = subprocess.Popen(command, cwd=cwd, stdin=subprocess.DEVNULL, stdout=log,
                                   stderr=subprocess.STDOUT)
        processes.append((name, process))
        return process

    def wait_port(process, port):
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline and process.poll() is None:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    return
            except OSError:
                time.sleep(1)
        raise RuntimeError(f"Service did not listen on {port}; exit={process.poll()}")

    def stop(process):
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=240)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
            forced_stops.append(process.pid)
            print("Stopped a stuck old-version process with SIGKILL; retain Raft for validation", flush=True)

    try:
        archive = root / "release.tar.gz"
        download(RELEASE, archive, RELEASE_SHA)
        with tarfile.open(archive) as tar:
            members = [entry for entry in tar.getmembers() if not Path(entry.name).name.startswith("._")]
            (evidence / "excluded-appledouble.txt").write_text("\n".join(
                entry.name for entry in tar.getmembers() if Path(entry.name).name.startswith("._")))
            tar.extractall(root / "release", members=members, filter="data")
        for name in ("pd", "store", "server"):
            matches = list((root / "release").glob(f"**/apache-hugegraph-{name}-incubating-1.7.0"))
            if len(matches) != 1:
                raise RuntimeError(f"Expected one {name} distribution, found {matches}")
            components[name] = matches[0]
        pd, store, server = (components[name] for name in ("pd", "store", "server"))
        config = pd / "conf/application.yml"
        config.write_text(config.read_text().replace("store-max-shard-count: 12", "store-max-shard-count: 2"))
        property_file(server / "conf/rest-server.properties", {
            "usePD": "true", "pd.peers": "127.0.0.1:8686", "memory_monitor.threshold": "1",
            "batch.max_write_threads": "2"})
        property_file(server / "conf/graphs/hugegraph.properties", {
            "backend": "hstore", "pd.peers": "127.0.0.1:8686", "vertex.cache_capacity": "1000",
            "edge.cache_capacity": "1000"})
        java17 = str(Path(os.environ["JAVA_HOME_17_X64"]) / "bin/java")
        java11 = str(Path(os.environ["JAVA_HOME_11_X64"]) / "bin/java")
        jvm = ["-Xms128m", "-Xmx768m", "-XX:ActiveProcessorCount=2",
               "--add-opens=java.base/java.lang=ALL-UNNAMED",
               "--add-opens=java.base/java.nio=ALL-UNNAMED",
               "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
               "--add-exports=java.base/jdk.internal.reflect=ALL-UNNAMED"]
        for name, component, pattern, port in (("pd", pd, "hg-pd-service-*.jar", 8686),
                                               ("store", store, "hg-store-node-*.jar", 8500)):
            jars = list((component / "lib").glob(pattern))
            if len(jars) != 1:
                raise RuntimeError(f"Ambiguous {name} executable: {jars}")
            process = launch(name, [java17, *jvm, f"-Dspring.config.location={component}/conf/application.yml",
                                    "-jar", str(jars[0])], component)
            wait_port(process, port)
        store_process = processes[-1][1]
        jars = sorted((server / "lib").rglob("*.jar"))
        # Prefer released modular Netty classes over an older bundled fat netty-all.
        modular_netty = [p for p in jars if p.name.startswith("netty-") and not p.name.startswith("netty-all-")]
        hugegraph = [p for p in jars if p.name.startswith("hugegraph")]
        ordered = list(dict.fromkeys(modular_netty + hugegraph + jars))
        ordered += sorted((server / "ext").rglob("*.jar")) + sorted((server / "plugins").rglob("*.jar"))
        classpath = os.pathsep.join(map(str, ordered))
        (evidence / "server-classpath.txt").write_text("\n".join(p.name for p in ordered))
        for attempt in range(3):
            with (evidence / f"init-{attempt}.log").open("wb") as output:
                result = subprocess.run([java11, *jvm, "-cp", classpath, "org.apache.hugegraph.cmd.InitStore",
                                         "conf/rest-server.properties"], cwd=server, input=b"\n",
                                        stdout=output, stderr=subprocess.STDOUT, timeout=120)
            if result.returncode == 0:
                break
            time.sleep(3)
        else:
            raise RuntimeError("Official 1.7 InitStore failed")
        sv = launch("server", [java11, *jvm, "-Dlog4j.configurationFile=conf/log4j2.xml", "-cp", classpath,
                               "org.apache.hugegraph.dist.HugeGraphServer", "conf/gremlin-server.yaml",
                               "conf/rest-server.properties"], server)
        wait_port(sv, 8080)
        deadline = time.monotonic() + 90
        while True:
            try:
                http("http://127.0.0.1:8080/graphs")
                break
            except Exception:
                if sv.poll() is not None or time.monotonic() > deadline:
                    raise
                time.sleep(1)
        fixture = root / "hg_data.py"
        fixture_digest = download(FIXTURE, fixture, FIXTURE_DIGEST)
        for mode in ("write", "read"):
            if mode == "read":
                wait_for_indexes()
            with (evidence / f"fixture-{mode}.log").open("wb") as output:
                subprocess.run([sys.executable, str(fixture), mode, "http://127.0.0.1:8080",
                                str(evidence / f"fixture-{mode}.json")], stdout=output, stderr=subprocess.STDOUT,
                               check=True, timeout=180)
        baseline = json.loads((evidence / "fixture-read.json").read_text())
        check_queries(baseline)
        for graph in ("hugegraph", "~sys_graph"):
            query = "['~variables','~task','~server'].collectEntries { n -> [(n): graph.existsVertexLabel(n) ? [id:graph.vertexLabel(n).id().asLong(),name:n] : null] }"
            try:
                result = http("http://127.0.0.1:8080/gremlin", {
                    "gremlin": query, "language": "gremlin-groovy", "bindings": {},
                    "aliases": {"graph": "DEFAULT-" + graph, "g": "__g_DEFAULT-" + graph}})
            except Exception as error:
                result = {"error": str(error)}
            (evidence / f"hidden-labels-{graph}.json").write_text(json.dumps(result, default=str))
        stop(sv)
        storage = store / "storage"
        raft = storage / "raft"
        expected = {"00000", "00001"}
        for root in (storage / "db", raft):
            if {path.name for path in root.iterdir()} != expected:
                raise RuntimeError(f"Expected both configured partitions in {root}")
        previous = snapshot_indexes(raft)
        snapshot_response = http("http://127.0.0.1:8520/test/snapshot")
        (evidence / "snapshot-response.json").write_text(json.dumps(snapshot_response))
        deadline = time.monotonic() + 120
        while True:
            snapshots = snapshot_indexes(raft)
            if store_process.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"Incomplete snapshot set: previous={previous}, observed={snapshots}")
            if all(snapshots.get(group, 0) > previous.get(group, 0) for group in expected):
                break
            time.sleep(1)
        stop(store_process)
        if snapshot_indexes(raft) != snapshots:
            raise RuntimeError("Published snapshots changed during shutdown")
        stop(processes[0][1])
        if forced_stops:
            raise RuntimeError(f"Unclean shutdown of fixture processes: {forced_stops}")
        (evidence / "SOURCE_GENERATED_NOT_UPGRADED.json").write_text(json.dumps({
            "release_sha256": RELEASE_SHA, "fixture_revision": FIXTURE_SHA,
            "fixture_script_sha256": fixture_digest, "vertices": 29, "edges": 63,
            "gremlin_requests": 16, "snapshots_found": len(snapshots), "snapshots": snapshots,
            "forced_stops": forced_stops,
            "warning": "Source generation only; no conversion, no version upgrade tested"}, indent=2))
        print("PASS: official 1.7 source created, 29 V / 63 E, 16 successful Gremlin requests; NOT UPGRADED", flush=True)
    finally:
        for _, process in reversed(processes):
            if process.poll() is None:
                try:
                    stop(process)
                except Exception as error:
                    print(f"Cleanup: {error}", flush=True)
        for name, component in components.items():
            for folder in ("conf", "logs"):
                if (component / folder).exists():
                    shutil.copytree(component / folder, evidence / name / folder, dirs_exist_ok=True)
        # Keep failed runs for diagnosis too. A plain copytree can expand every
        # sparse JRaft segment to GiB, even on a tiny synthetic graph.
        for name, folder in (("store", "storage"), ("pd", "pd_data")):
            if name in components and (components[name] / folder).exists():
                subprocess.run(["tar", "--sparse", "-czf", str(evidence / f"{name}-data.tar.gz"),
                                "-C", str(components[name]), folder], check=True)
        for handle in handles:
            handle.close()


if __name__ == "__main__":
    main()
