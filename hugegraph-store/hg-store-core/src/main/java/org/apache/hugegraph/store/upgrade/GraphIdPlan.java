/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hugegraph.store.upgrade;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import org.apache.hugegraph.pd.common.PartitionUtils;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.Digest;

import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.google.protobuf.MessageLite;

/**
 * The same checks apply to co-mounted roots and exchanged inventories. Never open a path
 * from another host. Carry the serialized partition and checkpoint to preserve all fields.
 */
record GraphIdPlan(String attempt, String owner, List<Store> stores, Map<Integer, Placement> pd) {

    record Store(String owner, long id, String address, String metadata, Map<Integer, Image> images) {
    }

    record Image(String database, String registration, String checkpoint, Set<Long> shards,
                 String source, int prefix, Long cursor, Digest data) {

        boolean legacy() {
            return this.prefix == GraphIdMigrationPlan.LEGACY_ID && this.data.records() != 0;
        }
    }

    record Placement(long start, long end, Map<Long, String> voters) {
    }

    private record Voter(long id, String address, Image image, boolean knowsGraph) {
    }

    static String encode(MessageLite value) {
        return value == null ? null : Base64.getEncoder().encodeToString(value.toByteArray());
    }

    static Set<Long> members(int id, Metapb.ShardGroup group) throws IOException {
        Set<Long> members = new HashSet<>();
        require(group.getId() == id, "Wrong shard group for partition " + id);
        for (var shard : group.getShardsList()) {
            require((shard.getRole() == Metapb.ShardRole.Leader || shard.getRole() == Metapb.ShardRole.Follower) &&
                    members.add(shard.getStoreId()), "Invalid or duplicate member in partition " + id);
        }
        require(!members.isEmpty(), "Empty shard group in partition " + id);
        return members;
    }

    boolean verify() throws IOException {
        require(this.attempt != null && !this.attempt.isBlank() && !this.stores.isEmpty(), "Empty upgrade plan");
        Map<Integer, List<Voter>> groups = new TreeMap<>();
        Set<String> addresses = new HashSet<>();
        Set<Long> ids = new HashSet<>();
        for (Store store : this.stores) {
            require(this.owner.equals(store.owner()) && !store.images().isEmpty(), "Wrong graph or empty Store");
            require(store.id() != 0 && !store.address().isBlank() &&
                    ids.add(store.id()) && addresses.add(store.address()), "Duplicate or invalid Store " + store.id());
            boolean knowsGraph = store.images().values().stream().anyMatch(i -> i.registration() != null);
            store.images().forEach((id, image) -> groups.computeIfAbsent(id, k -> new ArrayList<>())
                                                       .add(new Voter(store.id(), store.address(), image, knowsGraph)));
        }
        Map<Integer, Metapb.Partition> partitions = new TreeMap<>();
        boolean legacy = false;
        for (var entry : groups.entrySet()) {
            int id = entry.getKey();
            var voters = entry.getValue();
            var partition = this.verifyGroup(id, voters);
            if (partition != null) {
                partitions.put(id, partition);
            }
            legacy |= voters.get(0).image().legacy();
        }
        require(this.pd.isEmpty() || this.pd.keySet().equals(partitions.keySet()),
                "PD partition inventory differs from the registered partitions");
        verifyRanges(groups.keySet(), partitions);
        return legacy;
    }

    private Metapb.Partition verifyGroup(int id, List<Voter> voters) throws IOException {
        Image first = voters.get(0).image();
        var meta = SnapshotMeta.parseFrom(Base64.getDecoder().decode(first.checkpoint()));
        Map<Long, String> members = new TreeMap<>();
        Metapb.Partition partition = null;
        for (Voter voter : voters) {
            members.put(voter.id(), voter.address());
            if (voter.image().registration() != null) {
                var current = Metapb.Partition.parseFrom(Base64.getDecoder().decode(voter.image().registration()));
                require(current.getId() == id && this.owner.equals(current.getGraphName()) &&
                        current.getState() == Metapb.PartitionState.PState_Normal &&
                        (partition == null || partition.equals(current)), "Partition mismatch in " + id);
                partition = current;
            }
        }
        require(GraphIdSnapshot.voters(meta).equals(new HashSet<>(members.values())),
                "Missing or extra voter in partition " + id);
        if (this.pd.containsKey(id)) {
            require(partition != null && this.pd.get(id).equals(
                    new Placement(partition.getStartKey(), partition.getEndKey(), members)),
                    "PD range or membership mismatch in partition " + id);
        }
        for (Voter voter : voters) {
            Image image = voter.image();
            String where = " in partition " + id + ", Store " + voter.id();
            require(first.checkpoint().equals(image.checkpoint()), "Snapshot boundary mismatch" + where);
            require(first.prefix() == image.prefix() && Objects.equals(first.cursor(), image.cursor()),
                    "GraphID mapping or cursor mismatch" + where);
            require(image.shards() == null || image.shards().equals(members.keySet()),
                    "Shard group disagrees with voters" + where);
            require(first.data().equals(image.data()), "Replica data mismatch" + where);
            if (image.registration() == null && (image.data().records() != 0 || partition != null)) {
                // On real PD startup, syncPartitionsFromPD can add a missing partition of a
                // locally known graph. Do not invent or write its registration in a converter.
                require(image.data().records() > 0 && voters.size() > 1 && partition != null &&
                        voter.knowsGraph() && this.pd.containsKey(id),
                        "Missing owner for a nonempty partition" + where +
                        ". Need a registered peer, the graph on this Store and matching cold PD metadata");
                System.out.println("Verified missing local registration against PD and all voters" + where +
                                   ". Check PD synchronization after startup.");
            }
        }
        if (first.prefix() != GraphIdMigrationPlan.LEGACY_ID) {
            System.out.printf("Partition %d already uses GraphID %d. Stop if its 1.7 origin is unproven.%n",
                              id, first.prefix());
        }
        String range = partition == null ? "empty unregistered group" :
                       "range [" + partition.getStartKey() + ", " + partition.getEndKey() + ")";
        System.out.printf("Partition %d placement: %s, voters (Store ID=Raft address) %s%n", id, range, members);
        var target = first.legacy() ? Map.of(this.owner, GraphIdMigrationPlan.TARGET_ID) : Map.of();
        System.out.printf("Partition %d, %d voters, snapshot %d/%d, target %s, " +
                          "%d keys, %d logical bytes per voter, data %s%n", id, voters.size(),
                          meta.getLastIncludedIndex(), meta.getLastIncludedTerm(), target,
                          first.data().records(), first.data().bytes(), first.data().hash());
        return partition;
    }

    private static void verifyRanges(Set<Integer> ids, Map<Integer, Metapb.Partition> partitions)
            throws IOException {
        require(!partitions.isEmpty(), "No partition for the verified graph");
        if (partitions.size() < ids.size()) {
            // 1.7 starts untouched groups eagerly. Only accept its original unsplit layout.
            long width = (PartitionUtils.MAX_VALUE + ids.size() - 1L) / ids.size();
            for (int id : ids) {
                var part = partitions.get(id);
                require(id >= 0 && id < ids.size() && width * id < PartitionUtils.MAX_VALUE &&
                        (part == null || (part.getStartKey() == width * id && part.getEndKey() == width * (id + 1))),
                        "Incomplete or nonstandard sparse layout at partition " + id);
            }
            return;
        }
        Map<Long, Long> ranges = new TreeMap<>();
        for (var part : partitions.values()) {
            require(ranges.put(part.getStartKey(), part.getEndKey()) == null, "Duplicate partition range");
        }
        long cursor = 0;
        for (var range : ranges.entrySet()) {
            require(cursor < PartitionUtils.MAX_VALUE && range.getKey() == cursor && range.getValue() > cursor,
                    "Invalid or missing partition range");
            cursor = range.getValue();
        }
        // The exclusive end is 65535 with three partitions and rounds up to 65544 with twelve.
        require(cursor >= PartitionUtils.MAX_VALUE, "Incomplete partition key space");
    }

    static void require(boolean ok, String reason) throws IOException {
        if (!ok) {
            throw new IOException(reason);
        }
    }
}
