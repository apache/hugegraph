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

import io
import json
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from urllib.response import addinfourl

import check_hstore_entries as entries


class HStoreEntriesTest(unittest.TestCase):

    def setUp(self):
        self.index = dict(id=2, name="byZone", base_type="VERTEX_LABEL", base_value="city",
                          index_type="SECONDARY", fields=["zone"], status="CREATED")
        self.label = dict(id=1, name="city", status="CREATED", index_labels=["byZone"])
        self.vertex = dict(id="a/b", label="city", properties={"zone": "west", "codes": [1, 2], "ranks": [1, 2]})
        self.edge = dict(id="e", label="next", outV="a/b", inV="a/b", properties={"distance": 5})
        rows = dict(indexlabels=self.index, vertexlabels=self.label, vertices=self.vertex, edges=self.edge)
        self.source = {kind: {row["id"]: entries.canonical(row)} for kind, row in rows.items()}
        self.source["propertykeys"] = {
            1: entries.canonical(dict(name="zone", id=1, cardinality="SINGLE")),
            2: entries.canonical(dict(name="codes", id=2, cardinality="SET")),
            3: entries.canonical(dict(name="ranks", id=3, cardinality="LIST"))
        }
        self.servers = ["http://localhost:8080", "http://localhost:8081"]
        self.log = io.StringIO()

    def responses(self):
        vertex_ids = {"status": {"code": 200}, "result": {"data": ["a/b"]}}
        edge_ids = {"status": {"code": 200}, "result": {"data": ["e"]}}
        return [self.index, self.label, self.vertex, {"vertices": [self.vertex]}, {"edges": [self.edge]},
                {"vertices": [self.vertex]}, vertex_ids, edge_ids, vertex_ids]

    def run_check(self, value="west"):
        entries.verify(self.source, "hugegraph", "byZone", value, self.servers, self.log)

    def test_three_rounds_on_each_server(self):
        self.vertex["properties"]["codes"].reverse()
        with patch.object(entries, "request", side_effect=self.responses() * 6) as send:
            self.run_check()
        urls = [c.args[1] for c in send.call_args_list]
        path = "/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices/%22a%2Fb%22"
        self.assertEqual([s + path for s in self.servers] * 3, [u for u in urls if "%22a%2Fb%22" in u])

    def test_rest_and_gremlin_use_the_same_default_graph(self):
        with patch.object(entries, "request", side_effect=self.responses() * 6) as send:
            entries.verify(self.source, "atlas", "byZone", "west", self.servers, self.log)
        for call in send.call_args_list:
            path = urlsplit(call.args[1]).path
            if len(call.args) == 2:
                self.assertTrue(path.startswith("/graphspaces/DEFAULT/graphs/atlas/"), path)
            else:
                self.assertEqual("/gremlin", path)
                self.assertEqual({"graph": "DEFAULT-atlas", "g": "__g_DEFAULT-atlas"}, call.args[2]["aliases"])

    def test_literal_index_value(self):
        cases = [("west", None), (7, None), ("P.west", ["true"]), ("P.gt(18)", ["true"])]
        for value, keep_start_p in cases:
            with self.subTest(value=value):
                self.vertex["properties"]["zone"] = value
                self.source["vertices"][self.vertex["id"]] = entries.canonical(self.vertex)
                with patch.object(entries, "request", side_effect=self.responses() * 6) as send:
                    self.run_check(value)
                urls = [call.args[1] for call in send.call_args_list if "properties=" in call.args[1]]
                self.assertEqual(6, len(urls))
                for url in urls:
                    query = parse_qs(urlsplit(url).query)
                    self.assertEqual({"zone": value}, json.loads(query["properties"][0]))
                    self.assertEqual(keep_start_p, query.get("keep_start_p"))
                payloads = [call.args[2] for call in send.call_args_list if call.args[1].endswith("/gremlin")]
                self.assertEqual([value] * 6, [p["bindings"]["wanted"] for p in payloads if "has(" in p["gremlin"]])

    def test_reject_collection_index_before_requests(self):
        with patch.object(entries, "request") as send:
            for field in ("codes", "ranks"):
                with self.subTest(field=field):
                    index = dict(self.index, fields=[field])
                    self.source["indexlabels"][index["id"]] = entries.canonical(index)
                    with self.assertRaisesRegex(ValueError, "SINGLE"):
                        self.run_check(1)
            send.assert_not_called()

    def test_nonindexed_list_order_matters(self):
        self.vertex["properties"]["ranks"].reverse()
        with patch.object(entries, "request", side_effect=self.responses()):
            with self.assertRaisesRegex(ValueError, "vertex a/b"):
                self.run_check()

    def test_empty_result_stops_second_server_without_retry(self):
        responses = self.responses() * 6
        responses[14] = {"vertices": []}
        with patch.object(entries, "request", side_effect=responses) as send:
            with self.assertRaisesRegex(ValueError, "byZone"):
                self.run_check()
        self.assertEqual(15, send.call_count)

    def test_reject_inconsistent_reads(self):
        cases = [
            (0, dict(self.index, status="CREATING")),
            (0, dict(self.index, fields=["other"])),
            (1, dict(self.label, id=4)),
            (1, dict(self.label, status="DELETING")),
            (1, dict(self.label, name="country")),
            (1, dict(self.label, index_labels="byZoneWrong")),
            (1, dict(self.label, index_labels=[])),
            (2, dict(self.vertex, properties={"zone": "east"})),
            (3, {"vertices": [self.vertex, self.vertex]}),
            (4, {"edges": [dict(self.edge, inV="unknown")]}),
            (5, {"vertices": [dict(self.vertex, id="wrong")]}),
            (6, {"status": {"code": 200}, "result": {"data": []}}),
            (7, {"status": {"code": 500}, "result": {"data": ["e"]}}),
            (8, {"status": {"code": 200}, "result": {"data": ["different"]}})
        ]
        for offset, change in cases:
            with self.subTest(change=change):
                responses = self.responses() * 6
                responses[offset] = change
                with patch.object(entries, "request", side_effect=responses):
                    with self.assertRaises(ValueError):
                        self.run_check()

    def test_reject_empty_baseline_and_duplicate_server(self):
        with patch.object(entries, "request") as send:
            with self.assertRaisesRegex(ValueError, "nonempty"):
                self.run_check("east")
            self.servers[1] = self.servers[0] + "/"
            with self.assertRaisesRegex(ValueError, "distinct"):
                self.run_check()
            self.servers[1] = "http://LOCALHOST:8080/"
            with self.assertRaisesRegex(ValueError, "distinct"):
                self.run_check()
            self.servers = ["http://[::1]:8080", "http://[0:0:0:0:0:0:0:1]:8080"]
            with self.assertRaisesRegex(ValueError, "distinct"):
                self.run_check()
            send.assert_not_called()

    def test_redirect_cannot_count_as_a_different_entry(self):
        redirected = addinfourl(io.BytesIO(b"{}"), {}, self.servers[0], 200)
        with patch.object(entries, "urlopen", return_value=redirected):
            with self.assertRaisesRegex(ValueError, "redirect"):
                entries.request(self.log, self.servers[1])
        for server in self.servers:
            self.assertIn(server, self.log.getvalue())

    def test_redirect_preserves_first_response(self):
        url = self.servers[0] + "/graphs"
        for location in (self.servers[1], "http://[broken"):
            with self.subTest(location=location):
                log = io.StringIO()
                redirect = addinfourl(io.BytesIO(b"Moved"), {"location": location}, url, 302)
                redirect.msg = "Found"
                final = addinfourl(io.BytesIO(b"{}"), {}, self.servers[1], 200)
                final.msg = "OK"
                with patch("urllib.request.HTTPHandler.http_open", side_effect=[redirect, final]) as send:
                    with self.assertRaisesRegex(ValueError, "302"):
                        entries.request(log, url)
                send.assert_called_once()
                row = json.loads(log.getvalue())
                self.assertEqual(302, row["status"])
                self.assertEqual(url, row["response_url"])
                self.assertEqual("Moved", row["body"])

    def test_http_error_preserves_first_body(self):
        url = self.servers[0]
        response = addinfourl(io.BytesIO(b"Restoring"), {}, url, 503)
        with patch("urllib.request.HTTPHandler.http_open", return_value=response) as send:
            with self.assertRaisesRegex(ValueError, "503"):
                entries.request(self.log, url)
        send.assert_called_once()
        row = json.loads(self.log.getvalue())
        self.assertEqual(503, row["status"])
        self.assertEqual("Restoring", row["body"])


if __name__ == "__main__":
    unittest.main()
