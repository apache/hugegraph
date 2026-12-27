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

"""Compare two small, full HugeGraph-Tools JSON backups for HStore upgrade tests.

Run backup --compress false on a frozen source and again after RESTORING
into an empty target, before the first write. Pass the two backup directories
in that order. Use a fixture with all four schema types, vertices and edges.
For isolation tests, pass --second-graph with another source and target.
Use overlapping vertex and edge IDs with different properties in each graph.
This checks visible records only. Independently verify the source fixture.
"""

import argparse
import json
import re
from pathlib import Path

SCHEMA = ("propertykeys", "vertexlabels", "edgelabels", "indexlabels")


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False)


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Duplicate JSON field in backup")
    return obj


def records(directory, kind):
    pattern = kind if kind in SCHEMA else kind + r"[0-9]+"
    rows = {}
    for path in directory.glob(kind + "*"):
        if not re.fullmatch(pattern, path.name):
            raise ValueError(f"Unexpected backup file {path}")
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                page = json.loads(line, object_pairs_hook=unique_fields)
                if set(page) != {kind} or not isinstance(page[kind], list):
                    raise ValueError(f"Invalid {kind} page in {path}")
                for row in page[kind]:
                    key = row["id"]
                    if type(key) not in (int, str) or key in rows:
                        raise ValueError(f"Invalid or duplicate {kind} ID in {path}")
                    rows[key] = row
    if not rows:
        raise ValueError(f"Missing or empty {kind} in {directory}")
    return rows


def canonical_data(row, sets):
    for name, value in row["properties"].items():
        if name in sets:
            value.sort(key=canonical)
    return canonical(row)


def snapshot(directory):
    result = {}
    sets = set()
    for kind in (*SCHEMA, "vertices", "edges"):
        rows = records(directory, kind)
        if kind not in SCHEMA:
            result[kind] = {key: canonical_data(row, sets) for key, row in rows.items()}
            continue
        for row in rows.values():
            row.pop("check_exist", None)
            if kind == "indexlabels":
                row.pop("rebuild", None)
            if kind == "propertykeys" and row["cardinality"] == "SET":
                sets.add(row["name"])
            for field in ("properties", "nullable_keys", "index_labels", "links"):
                if field in row:
                    row[field].sort(key=canonical)
        result[kind] = {key: canonical(row) for key, row in rows.items()}
    return result


def verified_snapshot(source, target):
    if source.samefile(target):
        raise ValueError("Source and target must be different backup directories")
    expected = snapshot(source)
    actual = snapshot(target)
    differences = []
    for kind, rows in expected.items():
        found = actual[kind]
        changed = sum(rows[key] != found[key] for key in rows.keys() & found.keys())
        missing = len(rows.keys() - found.keys())
        extra = len(found.keys() - rows.keys())
        if missing or extra or changed:
            differences.append(f"{kind}: missing={missing} extra={extra} changed={changed}")
    if differences:
        raise ValueError("\n".join(differences))
    return expected


def compare(source, target, second_graph=None):
    first = verified_snapshot(source, target)
    if second_graph is None:
        return {kind: len(rows) for kind, rows in first.items()}

    other_source, other_target = second_graph
    if target.samefile(other_target):
        raise ValueError("Expected separate target exports for the two graphs")
    second = verified_snapshot(other_source, other_target)
    distinct = {}
    for kind in ("vertices", "edges"):
        left, right = first[kind], second[kind]
        distinct[kind] = sum(
            canonical(json.loads(left[key])["properties"]) !=
            canonical(json.loads(right[key])["properties"])
            for key in left.keys() & right.keys()
        )
        if not distinct[kind]:
            raise ValueError(f"No shared IDs with different properties in {kind}")
    return {"shared_ids_with_distinct_properties": distinct}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    parser.add_argument("--second-graph", nargs=2, type=Path, metavar=("SOURCE", "TARGET"))
    args = parser.parse_args()
    try:
        print(compare(args.source, args.target, args.second_graph))
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        parser.exit(1, f"{error}\n")
