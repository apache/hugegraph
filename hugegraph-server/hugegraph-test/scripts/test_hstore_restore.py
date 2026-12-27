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

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from check_hstore_restore import compare


def write(directory, name, rows):
    kind = name.rstrip("0123456789")
    (directory / name).write_text(json.dumps({kind: rows}) + "\n", encoding="utf-8")


class HStoreRestoreTest(unittest.TestCase):

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.source = Path(tmp.name) / "source"
        self.target = Path(tmp.name) / "target"
        self.vertex = {"id": 1, "label": "person", "properties": {"flags": [1, 2], "tags": ["a", "b"]}}
        self.edge = {"id": "e", "label": "knows", "outV": 1, "inV": "b", "properties": {}}
        for path in (self.source, self.target):
            path.mkdir()
            write(path, "propertykeys", [{"id": 1, "name": "flags", "cardinality": "SET"},
                                         {"id": 2, "name": "tags", "cardinality": "LIST"}])
            write(path, "vertexlabels", [{"id": 1, "name": "person", "properties": ["flags", "tags"]}])
            write(path, "edgelabels", [{"id": 2, "name": "knows"}])
            write(path, "indexlabels", [{"id": 3, "name": "byFlags", "fields": ["flags"]}])
            write(path, "vertices0", [self.vertex])
            write(path, "vertices1", [{"id": "b", "label": "person", "properties": {}}])
            write(path, "edges0", [self.edge])

    def test_reordered_sets_and_different_shards(self):
        self.vertex["properties"]["flags"].reverse()
        write(self.target, "vertices2", [self.vertex])
        (self.target / "vertices0").unlink()
        write(self.target, "vertexlabels", [{"id": 1, "name": "person", "check_exist": True,
                                             "properties": ["tags", "flags"]}])
        self.assertEqual(compare(self.source, self.target)["vertices"], 2)

    def test_ordered_property_changed(self):
        self.vertex["properties"]["tags"].reverse()
        write(self.target, "vertices0", [self.vertex])
        with self.assertRaisesRegex(ValueError, "vertices: .*changed=1"):
            compare(self.source, self.target)

    def test_endpoint_changed(self):
        write(self.target, "edges0", [dict(self.edge, inV=1, outV="b")])
        with self.assertRaisesRegex(ValueError, "edges: .*changed=1"):
            compare(self.source, self.target)

    def test_id_type_changed(self):
        write(self.target, "vertices0", [dict(self.vertex, id="1")])
        with self.assertRaisesRegex(ValueError, "vertices: missing=1 extra=1"):
            compare(self.source, self.target)

    def test_duplicate_across_shards(self):
        write(self.source, "vertices1", [self.vertex])
        with self.assertRaisesRegex(ValueError, "duplicate vertices"):
            compare(self.source, self.target)

    def test_incomplete_backups(self):
        for path in (self.source, self.target):
            (path / "indexlabels").unlink()
        with self.assertRaisesRegex(ValueError, "Missing or empty indexlabels"):
            compare(self.source, self.target)

    def test_same_backup(self):
        with self.assertRaisesRegex(ValueError, "different backup directories"):
            compare(self.source, self.source)

    def test_duplicate_json_field(self):
        path = self.target / "vertices0"
        data = path.read_text(encoding="utf-8").replace('"id": 1', '"id": 2, "id": 1')
        path.write_text(data, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Duplicate JSON field"):
            compare(self.source, self.target)

    def second_graph(self):
        other = self.source.parent / "other"
        restored = self.source.parent / "restored"
        shutil.copytree(self.source, other)
        write(other, "vertices0", [dict(self.vertex, properties={"tags": ["other"]})])
        write(other, "edges0", [dict(self.edge, properties={"tags": ["other"]})])
        shutil.copytree(other, restored)
        return other, restored

    def test_two_graphs_with_shared_ids(self):
        result = compare(self.source, self.target, self.second_graph())
        self.assertEqual(result["shared_ids_with_distinct_properties"], {"vertices": 1, "edges": 1})

    def test_cross_graph_overwrite_preserves_counts(self):
        other, restored = self.second_graph()
        write(restored, "edges0", [self.edge])
        with self.assertRaisesRegex(ValueError, "edges: .*changed=1"):
            compare(self.source, self.target, (other, restored))

    def test_indistinguishable_edge_data(self):
        other, restored = self.second_graph()
        for path in (other, restored):
            write(path, "edges0", [self.edge])
        with self.assertRaisesRegex(ValueError, "No shared IDs .* in edges"):
            compare(self.source, self.target, (other, restored))

    def test_reused_target_export(self):
        other, _ = self.second_graph()
        with self.assertRaisesRegex(ValueError, "separate target exports"):
            compare(self.source, self.target, (other, self.target))
