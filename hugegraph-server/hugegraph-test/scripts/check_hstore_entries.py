#!/usr/bin/env python3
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
#/

"""Check a small frozen HStore fixture through each Server before resuming writes.

Use a full, uncompressed Tools backup with vertices, edges and a single-field
secondary vertex index. Choose a SINGLE property for the equality lookup.
Other properties may be SET or LIST. Pass the known index value as JSON.
Supply a direct REST URL for each Server after all partitions and leaders
are ready. Both REST and Gremlin target the DEFAULT graph space.

python3 check_hstore_entries.py backup hugegraph byZone '"west"' responses.jsonl \
    http://127.0.0.1:8080 http://127.0.0.1:8081

Keep the log with the fixture. A failed round stops the check. Confirm a fresh
write from each Server through the other entries separately after this passes.
"""

import argparse
import gzip
import ipaddress
import json
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPErrorProcessor, Request, build_opener

from check_hstore_restore import canonical, canonical_data, snapshot, unique_fields


class FirstResponse(HTTPErrorProcessor):

    def http_response(self, request, response):
        return response

    https_response = http_response


urlopen = build_opener(FirstResponse).open


def request(log, url, query=None):
    data = None if query is None else json.dumps(query).encode()
    req = Request(url, data, {"Content-Type": "application/json", "Accept-Encoding": "identity"})
    try:
        response = urlopen(req, timeout=30)
    except HTTPError as error:
        response = error
    with response:
        raw = response.read()
        if raw.startswith(b"\x1f\x8b"):
            raw = gzip.decompress(raw)
        log.write(json.dumps({"time": time.time(), "url": url, "query": query, "status": response.status,
                              "response_url": response.geturl(), "body": raw.decode(errors="replace")}) + "\n")
        log.flush()
        if response.geturl() != url:
            raise ValueError(f"Unexpected redirect from {url} to {response.geturl()}")
        if response.status != 200:
            raise ValueError(f"{url}: HTTP {response.status}")
        return json.loads(raw, object_pairs_hook=unique_fields)


def check_rows(kind, expected, rows, sets):
    found = {row["id"]: canonical_data(row, sets) for row in rows}
    if len(found) != len(rows) or found != expected:
        raise ValueError(f"{kind}: expected {len(expected)} records, got {len(rows)}, "
                         f"matching {sum(expected.get(k) == v for k, v in found.items())}")


def check_server(log, server, graph, source, index, value, matches, sets):
    graphspace = "DEFAULT"
    base = f"{server}/graphspaces/{graphspace}/graphs/{quote(graph, safe='')}"
    label = index["base_value"]
    field, = index["fields"]
    current = request(log, base + "/schema/indexlabels/" + quote(index["name"], safe=""))
    schema = request(log, base + "/schema/vertexlabels/" + quote(label, safe=""))
    for key in ("id", "name", "base_type", "base_value", "index_type", "fields", "status"):
        if canonical(current[key]) != canonical(index[key]):
            raise ValueError(f"Unexpected index {key}: {current[key]}")
    original, = [v for v in map(json.loads, source["vertexlabels"].values()) if v["name"] == label]
    if schema["name"] != label or canonical(schema["id"]) != canonical(original["id"]):
        raise ValueError(f"Unexpected vertex label for {label}")
    for vertex_label in (original, schema):
        if vertex_label["status"] != "CREATED":
            raise ValueError(f"Vertex label {label} is not ready")
        labels = vertex_label["index_labels"]
        if not isinstance(labels, list) or index["name"] not in labels:
            raise ValueError(f"Detached index {index['name']}")

    for key, row in source["vertices"].items():
        vertex = request(log, base + "/graph/vertices/" + quote(canonical(key), safe=""))
        check_rows(f"vertex {key}", {key: row}, [vertex], sets)
    for kind in ("vertices", "edges"):
        expected = source[kind]
        page = request(log, f"{base}/graph/{kind}?limit={len(expected) + 1}")
        check_rows(kind, expected, page[kind], sets)
    params = {"label": label, "properties": canonical({field: value}), "limit": len(matches) + 1}
    if isinstance(value, str) and value.startswith("P."):
        params["keep_start_p"] = "true"
    page = request(log, base + "/graph/vertices?" + urlencode(params))
    check_rows(index["name"], matches, page["vertices"], sets)

    alias = f"{graphspace}-{graph}"
    for traversal, expected in (("g.V().id()", source["vertices"]), ("g.E().id()", source["edges"]),
                                ("g.V().hasLabel(vLabel).has(prop, wanted).id()", matches)):
        payload = {"gremlin": traversal, "language": "gremlin-groovy",
                   "bindings": {"vLabel": label, "prop": field, "wanted": value},
                   "aliases": {"graph": alias, "g": f"__g_{alias}"}}
        response = request(log, server + "/gremlin", payload)
        ids = response["result"]["data"]
        if (response["status"]["code"] != 200 or not isinstance(ids, list) or
                sorted(map(canonical, ids)) != sorted(map(canonical, expected))):
            raise ValueError(f"Unexpected Gremlin result for {traversal}")


def endpoint(url):
    parsed = urlsplit(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or
            parsed.path or parsed.query or parsed.fragment):
        raise ValueError("Expected a direct Server URL such as http://localhost:8080")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    host = parsed.hostname.rstrip(".")
    try:
        host = str(ipaddress.ip_address(host))
    except ValueError:
        pass
    return host, port


def verify(source, graph, name, value, servers, log):
    entries = [url.rstrip("/") for url in servers]
    if len(entries) < 2 or len(set(map(endpoint, entries))) != len(entries):
        raise ValueError("Supply at least two distinct Server URLs")
    index, = [i for i in map(json.loads, source["indexlabels"].values()) if i["name"] == name]
    if (index["base_type"] != "VERTEX_LABEL" or index["index_type"] != "SECONDARY" or
            index["status"] != "CREATED" or len(index["fields"]) != 1):
        raise ValueError("Expected a ready single-field secondary vertex index")
    field, = index["fields"]
    properties = list(map(json.loads, source["propertykeys"].values()))
    indexed = [p for p in properties if p["name"] == field]
    if len(indexed) != 1 or indexed[0]["cardinality"] != "SINGLE":
        raise ValueError(f"Expected a SINGLE property for index field {field}")
    sets = {p["name"] for p in properties if p["cardinality"] == "SET"}
    matches = {}
    for key, row in source["vertices"].items():
        vertex = json.loads(row)
        if (vertex["label"] == index["base_value"] and field in vertex["properties"] and
                canonical(vertex["properties"][field]) == canonical(value)):
            matches[key] = row
    if not matches:
        raise ValueError("Use a known nonempty index result from the source")
    for iteration in range(1, 4):
        for server in entries:
            print(f"Round {iteration}: {server}", flush=True)
            check_server(log, server, graph, source, index, value, matches, sets)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("backup", type=Path)
    parser.add_argument("graph")
    parser.add_argument("index")
    parser.add_argument("value", type=json.loads, help="JSON value to look up")
    parser.add_argument("log", type=Path, help="New JSONL file for all responses")
    parser.add_argument("servers", nargs="+")
    args = parser.parse_args()
    try:
        fixture = snapshot(args.backup)
        with args.log.open("x", encoding="utf-8") as output:
            verify(fixture, args.graph, args.index, args.value, args.servers, output)
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print("Verified three consecutive rounds on all Servers")
