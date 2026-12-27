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

"""Check a three-Store HStore restore rehearsal with writes to every group.

Capture one JSON object per checkpoint mapping each Store's Raft address
(host:port) to the partitions array from /v1/partitions. Use the same three voters before
writes, after the offline Store catches up and after a full restart.
A group can start at index zero. Every group must advance after writes
and retain at least that index after restart.
Check exported records separately with check_hstore_restore.py.
"""

import argparse
import json
from itertools import combinations
from pathlib import Path

from check_hstore_restore import unique_fields


def address(endpoint):
    return f"{endpoint['ip']}:{endpoint['port']}"


def checkpoint(stores, group_count):
    if len(stores) != 3 or group_count <= 0:
        raise ValueError("Expected three Stores and a positive partition count")
    groups = {group: {} for group in range(group_count)}
    for store, partitions in stores.items():
        for row in partitions:
            group = row["groupId"]
            if type(group) is not int or group not in groups or store in groups[group]:
                raise ValueError(f"{store}: unexpected or duplicate group {group}")
            groups[group][store] = row

    indexes = {}
    for group, replicas in groups.items():
        roles = sorted(row["role"] for row in replicas.values())
        if roles != ["STATE_FOLLOWER", "STATE_FOLLOWER", "STATE_LEADER"]:
            raise ValueError(f"Group {group}: missing replica or unsettled election")
        owner = next(s for s, row in replicas.items() if row["role"] == "STATE_LEADER")
        leader = replicas[owner]
        voters = [address(peer["endpoint"]) for peer in leader["peers"]]
        if sorted(voters) != sorted(stores) or leader["learners"] != []:
            raise ValueError(f"Group {group}: unexpected membership")
        for store, row in replicas.items():
            if address(row["leader"]) != owner:
                raise ValueError(f"Group {group}: {store} disagrees on leader")
            index = row["logIndex"]
            if type(index) is not int or index < 0 or index != leader["logIndex"]:
                raise ValueError(f"Group {group}: {store} has inconsistent applied index {index}")
        indexes[group] = leader["logIndex"]
    return indexes


def verify(before, caught_up, restarted, group_count):
    if before.keys() != caught_up.keys() or before.keys() != restarted.keys():
        raise ValueError("Store addresses changed across checkpoints")
    initial, written, final = (checkpoint(stage, group_count)
                               for stage in (before, caught_up, restarted))
    for group in initial:
        if written[group] <= initial[group]:
            raise ValueError(f"Group {group}: no progress after writes")
        if final[group] < written[group]:
            raise ValueError(f"Group {group}: applied index regressed after restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partitions", type=int, required=True)
    for name in ("before", "caught_up", "restarted"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        paths = (args.before, args.caught_up, args.restarted)
        if any(a.samefile(b) for a, b in combinations(paths, 2)):
            raise ValueError("Supply three separate checkpoint files")
        stages = [json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)
                  for path in paths]
        verify(*stages, args.partitions)
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as error:
        parser.error(str(error))
    print(f"Verified three voters across {args.partitions} groups at all three checkpoints")
