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

import unittest

from check_hstore_replicas import verify


def capture(index, owner=1):
    endpoints = [{"ip": "127.0.0.1", "port": port} for port in (1, 2, 3)]
    stores = {}
    for port in (1, 2, 3):
        leader = port == owner
        stores[f"127.0.0.1:{port}"] = [{
            "groupId": 0,
            "role": "STATE_LEADER" if leader else "STATE_FOLLOWER",
            "leader": endpoints[owner - 1].copy(),
            "peers": [{"endpoint": peer} for peer in endpoints] if leader else None,
            "learners": [] if leader else None,
            "logIndex": index
        }]
    return stores


class HStoreReplicaTest(unittest.TestCase):

    def test_leadership_can_move_after_restart(self):
        verify(capture(30), capture(42), capture(42, owner=3), 1)

    def test_new_group_can_start_at_zero(self):
        verify(capture(0), capture(1), capture(1, owner=2), 1)
        with self.assertRaisesRegex(ValueError, "no progress"):
            verify(capture(0), capture(0), capture(1), 1)
        with self.assertRaisesRegex(ValueError, "regressed"):
            verify(capture(0), capture(1), capture(0), 1)

    def test_reject_invalid_starting_index(self):
        for index in (-1, False, 0.0):
            with self.subTest(index=index):
                with self.assertRaisesRegex(ValueError, "index"):
                    verify(capture(index), capture(1), capture(1), 1)

    def test_missing_and_duplicate_groups(self):
        for count in (0, 2):
            with self.subTest(count=count):
                after = capture(42)
                after["127.0.0.1:2"] *= count
                with self.assertRaises(ValueError):
                    verify(capture(30), after, capture(42), 1)
        with self.assertRaises(ValueError):
            verify(capture(30), capture(42), capture(42), 2)

    def test_invalid_follower(self):
        for key, value in (("role", "STATE_LEADER"), ("logIndex", 41),
                           ("leader", {"ip": "127.0.0.1", "port": 3})):
            with self.subTest(key=key):
                after = capture(42)
                after["127.0.0.1:2"][0][key] = value
                with self.assertRaises(ValueError):
                    verify(capture(30), after, capture(42), 1)

    def test_repeated_voter(self):
        after = capture(42)
        peers = after["127.0.0.1:1"][0]["peers"]
        peers[2] = peers[1]
        with self.assertRaisesRegex(ValueError, "membership"):
            verify(capture(30), after, capture(42), 1)

    def test_all_replicas_can_agree_on_stale_data(self):
        with self.assertRaisesRegex(ValueError, "no progress"):
            verify(capture(30), capture(30), capture(42), 1)
        with self.assertRaisesRegex(ValueError, "regressed"):
            verify(capture(30), capture(42), capture(41), 1)

    def test_leader_must_report_an_empty_learner_list(self):
        for learners in (None, [{"ip": "127.0.0.1", "port": 4}]):
            with self.subTest(learners=learners):
                after = capture(42)
                after["127.0.0.1:1"][0]["learners"] = learners
                with self.assertRaisesRegex(ValueError, "membership"):
                    verify(capture(30), after, capture(42), 1)
