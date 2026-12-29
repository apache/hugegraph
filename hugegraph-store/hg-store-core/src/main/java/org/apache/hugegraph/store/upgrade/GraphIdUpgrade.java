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
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.apache.hugegraph.pd.common.PartitionUtils;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.constant.HugeServerTables;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.Database;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.SourceLock;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;

import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.google.protobuf.Int64Value;

/**
 * Cold upgrade of one historical Graph on a complete set of 1.7 Store roots.
 * The owner is an external assertion. Local membership can disprove it, never
 * prove it. This program stages sibling roots and does not activate them.
 */
public final class GraphIdUpgrade implements AutoCloseable {

    private static final int HSTORE_17_DATA_VERSION = 1;
    private static final byte[] LEGACY_PREFIX = {(byte) 0xFF, (byte) 0xFE};
    private static final String STORE_META = "hgstore-metadata";
    private static final String INCOMPLETE = "INCOMPLETE";

    private final ColumnFamilyOptions options = new ColumnFamilyOptions()
            .setNumLevels(8).setMergeOperatorName("uint64add");
    private final List<SourceLock> locks = new ArrayList<>();
    private final Map<Path, Metapb.Store> stores = new TreeMap<>();
    private final Map<Integer, List<Replica>> groups = new TreeMap<>();
    private final String owner;

    private record Replica(Path root, Path active, Path raft, Metapb.Partition partition,
                           GraphIdSnapshot snapshot, String digest, Allocation allocation,
                           GraphIdRewriter.Digest data, GraphIdMigrationPlan plan) {
        SnapshotMeta meta() {
            return this.snapshot.meta();
        }
    }

    private record Allocation(int prefix, Long cursor) {
    }

    private GraphIdUpgrade(String owner) {
        this.owner = owner;
    }

    public static void main(String[] args) {
        try {
            execute(args);
        } catch (Exception failure) {
            System.err.println("GraphID upgrade stopped. Do not activate any outputs. " + failure);
            System.exit(1);
        }
    }

    static void execute(String[] args) throws Exception {
        if (args.length < 3 || !Set.of("--check", "--stage").contains(args[0]) || args[1].isBlank()) {
            throw new IllegalArgumentException("Usage: --check|--stage VERIFIED_GRAPH STORE_ROOT [STORE_ROOT ...]");
        }
        RocksDB.loadLibrary();
        try (GraphIdUpgrade tool = new GraphIdUpgrade(args[1])) {
            for (int i = 2; i < args.length; i++) {
                Path source = Path.of(args[i]);
                Path root = source.toRealPath();
                require(root.equals(source.toAbsolutePath().normalize()), "Use the real Store path " + source);
                tool.inspectStore(root);
            }
            tool.verifyGroups();
            GraphIdRewriter.checkInterrupted();
            if (tool.groups.values().stream().noneMatch(g -> g.get(0).plan() != null)) {
                System.out.println("No legacy graph keys found. Nothing staged.");
                return;
            }
            for (var group : tool.groups.entrySet()) {
                int id = group.getValue().get(0).allocation().prefix();
                if (id != GraphIdMigrationPlan.LEGACY_ID) {
                    System.out.printf("Partition %d already uses GraphID %d. Stop if its 1.7 origin is unproven.%n",
                                      group.getKey(), id);
                }
            }
            for (Path source : tool.stores.keySet()) {
                require(!Files.exists(output(source), LinkOption.NOFOLLOW_LINKS),
                        "Output exists. Inspect or move it before retrying " + output(source));
            }
            if ("--stage".equals(args[0])) {
                tool.stage();
            } else {
                System.out.println("Ready to stage only for an untouched 1.7 source with one proven owner. " +
                                   "Confirm the history, free space and cold backup first.");
            }
        }
    }

    private void inspectStore(Path root) throws Exception {
        require(!this.stores.containsKey(root), "Duplicate root " + root);
        require(root.getParent() != null && Files.getFileStore(root).equals(Files.getFileStore(root.getParent())),
                "Mount the parent directory so staging and cutover stay on the Store volume " + root);
        try (var files = Files.walk(root)) {
            var entries = files.iterator();
            while (entries.hasNext()) {
                GraphIdRewriter.checkInterrupted();
                Path file = entries.next();
                require(!Files.isSymbolicLink(file) && (Files.isDirectory(file) || Files.isRegularFile(file)),
                        "Unsupported file " + file);
            }
        }
        require(names(root).equals(Set.of("db", "raft", STORE_META)), "Unsupported Store layout " + root);
        Path metadata = root.resolve(STORE_META);
        this.locks.add(new SourceLock(metadata));
        Set<String> databases = names(root.resolve("db"));
        Set<String> groups = new HashSet<>(names(root.resolve("raft")));
        require(!databases.isEmpty() && databases.size() == groups.size(),
                "DB and Raft directories disagree in " + root);
        try (Database database = new Database(metadata, this.options, true)) {
            byte[] identity = database.db.get(MetadataKeyHelper.getStoreKey());
            require(identity != null, "Missing Store metadata in " + root);
            Metapb.Store store = Metapb.Store.parseFrom(identity);
            require(store.getDataVersion() == HSTORE_17_DATA_VERSION, "Unsupported Store format in " + root);
            require(store.getId() != 0 && !store.getRaftAddress().isBlank(), "No Store identity in " + root);
            for (Metapb.Store other : this.stores.values()) {
                require(other.getId() != store.getId() &&
                        !other.getRaftAddress().equals(store.getRaftAddress()), "Duplicate Store " + root);
            }
            this.stores.put(root, store);
            System.out.printf("Store %d (%s), %s, usable bytes on staging volume %d%n", store.getId(),
                              store.getRaftAddress(), root, Files.getFileStore(root.getParent()).getUsableSpace());
            // Store startup replays these deletions against the original paths after cutover.
            require(count(database, MetadataKeyHelper.getDeletedFilePrefix()) == 0,
                    "Pending file deletion in " + root + ". Do not start this Store. Check its paths offline.");
            require(count(database, MetadataKeyHelper.getPartitionStorePrefix()) == databases.size() &&
                    count(database, MetadataKeyHelper.getPartitionRaftPrefix()) == databases.size(),
                    "Incomplete partition inventory in " + root);
            String location = null;
            for (String name : databases) {
                GraphIdRewriter.checkInterrupted();
                // A 1.7 snapshot install can leave db/00000_<index> with raft/00000.
                // Accept one canonical DB only. Never select or clean up old versions.
                String group = name.split("_", 2)[0];
                require(name.matches("[0-9]{5}(_[1-9][0-9]*)?") && groups.remove(group),
                        "DB and Raft directories disagree at " + name);
                int id = Integer.parseInt(group);
                String current = this.location(database, id, root);
                require(location == null || location.equals(current), "Split Store locations in " + root);
                location = current;
                Replica replica = this.inspect(root, name, group, id);
                if (!name.equals(group)) {
                    require(Long.parseLong(name.substring(group.length() + 1)) <= replica.meta().getLastIncludedIndex(),
                            "DB version ahead of installed snapshot in " + root);
                }
                this.groups.computeIfAbsent(id, key -> new ArrayList<>()).add(replica);
            }
        }
    }

    private String location(Database database, int id, Path root) throws Exception {
        byte[] db = database.db.get(MetadataKeyHelper.getPartitionStoreKey(id));
        byte[] raft = database.db.get(MetadataKeyHelper.getPartitionRaftKey(id));
        require(db != null && raft != null, "Missing location for partition " + id + " in " + root);
        Metapb.PartitionStore data = Metapb.PartitionStore.parseFrom(db);
        Metapb.PartitionRaft log = Metapb.PartitionRaft.parseFrom(raft);
        String path = data.getStoreLocation();
        // The maintenance mount may differ from the path recorded on the host.
        require(data.getPartitionId() == id && log.getPartitionId() == id && !path.isBlank() &&
                path.equals(log.getRaftLocation()) &&
                (data.getGraphName().isEmpty() || this.owner.equals(data.getGraphName())) &&
                (log.getGraphName().isEmpty() || this.owner.equals(log.getGraphName())),
                "Conflicting partition locations for " + id + " in " + root);
        return path;
    }

    private Replica inspect(Path root, String name, String group, int id) throws Exception {
        Path active = root.resolve("db").resolve(name);
        Path raft = root.resolve("raft").resolve(group);
        require(names(raft).equals(Set.of("log", "meta", "snapshot")) &&
                Files.isRegularFile(raft.resolve("meta/raft_meta")), "Incomplete Raft state " + raft);
        Metapb.Partition partition;
        GraphIdRewriter.Digest data;
        String digest;
        Allocation allocation;
        GraphIdSnapshot snapshot;
        Set<String> tables = new HashSet<>();
        try (SourceLock ignored = new SourceLock(active);
             Database db = new Database(active, this.options, true)) {
            byte[] key = MetadataKeyHelper.getPartitionKey(this.owner, id);
            byte[] raw = db.db.get(key);
            partition = raw == null ? null : Metapb.Partition.parseFrom(raw);
            require(count(db, MetadataKeyHelper.getPartitionPrefixKey()) == (partition == null ? 0 : 1),
                    "Missing owner or another graph is registered in " + active);
            if (partition != null) {
                require(id == partition.getId() && this.owner.equals(partition.getGraphName()) &&
                        partition.getState() == Metapb.PartitionState.PState_Normal,
                        "Unexpected partition, owner or state " + active);
            }
            for (String table : db.families.keySet()) {
                if (!"default".equals(table)) {
                    require(HugeServerTables.TABLES_MAP.getOrDefault(table, 0) > 0, "Unknown table " + table);
                    tables.add(table);
                }
            }
            // The converter preserves metadata, but startup rejects 0xFFFE in any column family.
            require(count(db, LEGACY_PREFIX) == 0,
                    "Reserved prefix 0xFFFE in the default column family of " + active);
            allocation = this.allocation(db, active);
            data = GraphIdRewriter.digest(db, allocation.prefix());
            if (partition == null) {
                // 1.7 starts all Raft groups eagerly. A snapshot can open an
                // untouched DB with only the local shard group in its default CF.
                int local = db.db.get(MetadataKeyHelper.getShardGroupKey(id)) == null ? 0 : 1;
                require(data.records() == 0 && count(db, new byte[0]) == local,
                        "Missing owner for a nonempty partition " + active);
            }
            digest = GraphIdRewriter.digest(db);
            snapshot = GraphIdSnapshot.inspect(raft, this.options, db, digest);
        }
        int prefix = allocation.prefix();
        boolean legacy = prefix == GraphIdMigrationPlan.LEGACY_ID && data.records() != 0;
        GraphIdMigrationPlan plan = legacy ? new GraphIdMigrationPlan(digest, this.owner, tables) : null;
        return new Replica(root, active, raft, partition, snapshot, digest, allocation, data, plan);
    }

    // Even a partition without legacy rows will be copied alongside affected
    // partitions. Verify that its current records are reachable and cannot be
    // acquired by an unrelated graph after the switch.
    private Allocation allocation(Database db, Path active) throws Exception {
        byte[] mapping = db.db.get(MetadataKeyHelper.getGraphIDKey(this.owner));
        byte[] cursor = db.db.get(MetadataKeyHelper.getCidKey("@GRAPH_ID@"));
        int mappings = count(db, MetadataKeyHelper.getGraphIDKey(""));
        int slots = count(db, MetadataKeyHelper.getCidSlotKeyPrefix("@GRAPH_ID@"));
        if (mapping == null) {
            require(mappings == 0 && slots == 0 && cursor == null,
                    "Unknown owner or prior GraphID allocation in " + active);
            return new Allocation(GraphIdMigrationPlan.LEGACY_ID, null);
        }
        long id = Int64Value.parseFrom(mapping).getValue();
        require(mappings == 1 && slots == 1 && id >= 0 && id < GraphIdMigrationPlan.LEGACY_ID,
                "Ambiguous or incomplete prior GraphID allocation in " + active);
        byte[] slot = db.db.get(GraphIdRewriter.slotKey((int) id));
        require(slot != null && Int64Value.parseFrom(slot).getValue() == id,
                "Missing or conflicting GraphID slot in " + active);
        Long next = cursor == null ? null : Int64Value.parseFrom(cursor).getValue();
        if (next != null) {
            require(next >= 0 && next <= GraphIdMigrationPlan.LEGACY_ID, "Invalid GraphID cursor in " + active);
        }
        return new Allocation((int) id, next);
    }

    private void verifyGroups() throws Exception {
        Map<Long, Long> ranges = new TreeMap<>();
        for (var group : this.groups.entrySet()) {
            Replica first = group.getValue().get(0);
            Set<String> voters = GraphIdSnapshot.voters(first.meta());
            Set<String> actual = new HashSet<>();
            Set<Long> members = new HashSet<>();
            for (Replica replica : group.getValue()) {
                Metapb.Store store = this.stores.get(replica.root());
                actual.add(store.getRaftAddress());
                members.add(store.getId());
            }
            require(voters.equals(actual), "Missing or extra voter in partition " + group.getKey());
            for (Replica replica : group.getValue()) {
                require(Objects.equals(first.partition(), replica.partition()),
                        "Partition mismatch in " + replica.active());
                require(first.meta().equals(replica.meta()), "Snapshot boundary mismatch in " + replica.raft());
                require(first.allocation().equals(replica.allocation()),
                        "GraphID mapping or cursor mismatch in " + replica.active());
                checkMembers(group.getKey(), replica, members);
                require(first.data().equals(replica.data()), "Replica data mismatch in " + replica.active());
                require(targets(first).equals(targets(replica)), "GraphID target mismatch in " + replica.active());
            }
            if (first.partition() != null) {
                require(ranges.put(first.partition().getStartKey(), first.partition().getEndKey()) == null,
                        "Duplicate partition range");
            }
            System.out.printf("Partition %d, %d voters, snapshot %d/%d, target %s, " +
                              "%d keys, %d logical bytes per voter, data %s%n",
                              group.getKey(), actual.size(), first.meta().getLastIncludedIndex(),
                              first.meta().getLastIncludedTerm(), targets(first),
                              first.data().records(), first.data().bytes(), first.data().hash());
        }
        if (ranges.size() < this.groups.size()) {
            require(!ranges.isEmpty(), "No partition for the verified graph");
            this.verifySparseLayout();
            return;
        }
        long cursor = 0;
        for (var range : ranges.entrySet()) {
            require(cursor < PartitionUtils.MAX_VALUE && range.getKey() == cursor && range.getValue() > cursor,
                    "Invalid or missing partition range");
            cursor = range.getValue();
        }
        // Codes stop at 65534. The exclusive end is 65535 with three
        // partitions and rounds up to 65544 with twelve in 1.7 PD.
        require(cursor >= PartitionUtils.MAX_VALUE, "Incomplete partition key space");
    }

    private void verifySparseLayout() throws IOException {
        // Only accept 1.7 PartitionService.newPartition's original layout.
        // An absent directory, missing voter or mismatched range is never an empty group.
        int count = this.groups.size();
        long width = (PartitionUtils.MAX_VALUE + count - 1L) / count;
        for (var entry : this.groups.entrySet()) {
            int id = entry.getKey();
            var partition = entry.getValue().get(0).partition();
            require(id < count && width * id < PartitionUtils.MAX_VALUE &&
                    (partition == null || (partition.getStartKey() == width * id &&
                                           partition.getEndKey() == width * (id + 1))),
                    "Incomplete or nonstandard sparse layout at partition " + id);
        }
    }

    private static void checkMembers(int id, Replica replica, Set<Long> members) throws IOException {
        var group = replica.snapshot().live();
        if (group == null) {
            return; // 1.7 may not have cached a local shard group yet.
        }
        Set<Long> actual = new HashSet<>();
        for (var shard : group.getShardsList()) {
            require((shard.getRole() == Metapb.ShardRole.Leader || shard.getRole() == Metapb.ShardRole.Follower) &&
                    actual.add(shard.getStoreId()), "Invalid or duplicate member in " + replica.active());
        }
        require(group.getId() == id && actual.equals(members),
                "Shard group disagrees with voters in " + replica.active());
    }

    private void stage() throws Exception {
        List<String> sync = new ArrayList<>(List.of("sync", "-f", "--"));
        for (Path source : this.stores.keySet()) {
            GraphIdRewriter.checkInterrupted();
            Path out = GraphIdRewriter.createPrivateDirectory(output(source));
            Files.createFile(out.resolve(INCOMPLETE));
            sync.add(out.toString());
        }
        // Persist the markers before creating any usable Store files.
        String[] flushVolumes = sync.toArray(String[]::new);
        run(flushVolumes);
        for (Path source : this.stores.keySet()) {
            Path out = output(source);
            Files.createDirectory(out.resolve("db"));
            Files.createDirectory(out.resolve("raft"));
            Path from = source.resolve(STORE_META);
            Path to = out.resolve(STORE_META);
            copy(from, to);
            try (Database original = new Database(from, this.options, true);
                 Database staged = new Database(to, this.options, true)) {
                require(GraphIdRewriter.digest(original).equals(GraphIdRewriter.digest(staged)),
                        "Staged Store metadata mismatch in " + to);
            }
        }
        for (List<Replica> replicas : this.groups.values()) {
            for (Replica replica : replicas) {
                GraphIdRewriter.checkInterrupted();
                this.stageReplica(replica);
            }
        }
        // DB flushes do not cover copied Raft files, snapshot metadata or directory entries.
        // Make every volume durable before clearing the first marker.
        run(flushVolumes);
        for (Path source : this.stores.keySet()) {
            GraphIdRewriter.checkInterrupted();
            Files.delete(output(source).resolve(INCOMPLETE));
        }
        run(flushVolumes);
        GraphIdRewriter.checkInterrupted();
        System.out.println("All roots staged. Sources unchanged. Keep traffic fenced during cutover.");
    }

    private void stageReplica(Replica replica) throws Exception {
        Path out = output(replica.root());
        Path db = out.resolve("db").resolve(replica.active().getFileName());
        Path raft = out.resolve("raft").resolve(replica.raft().getFileName());
        if (replica.plan() == null) {
            copy(replica.active(), db);
            copy(replica.raft(), raft);
            try (Database staged = new Database(db, this.options, true)) {
                require(replica.digest().equals(GraphIdRewriter.digest(staged)) &&
                        replica.snapshot().equals(GraphIdSnapshot.inspect(raft, this.options, staged,
                                                                         replica.digest())),
                        "Copied partition mismatch in " + db);
            }
            return;
        }
        Files.createDirectory(raft);
        copy(replica.raft().resolve("meta"), raft.resolve("meta"));
        copy(replica.raft().resolve("log"), raft.resolve("log"));
        Path scratch = out.resolve("work");
        var result = GraphIdRewriter.convert(replica.active(), scratch, this.options, replica.plan());
        replica.snapshot().write(replica.raft(), raft, result, this.options);
        Files.move(result.database(), db);
        Files.delete(scratch.resolve("DB_VERIFIED_NOT_CLUSTER_READY"));
        Files.delete(scratch);
        System.out.printf("Staged %s, converted %d keys, digest %s%n", db, result.converted(), result.targetDigest());
    }

    private static Map<String, Integer> targets(Replica replica) {
        return replica.plan() == null ? Map.of() :
               Map.of(replica.plan().graph(), GraphIdMigrationPlan.TARGET_ID);
    }

    private static Set<String> names(Path directory) throws IOException {
        try (var entries = Files.list(directory)) {
            return entries.map(p -> p.getFileName().toString()).collect(Collectors.toSet());
        }
    }

    private static Path output(Path root) {
        return root.resolveSibling(root.getFileName() + ".graphid-1.8");
    }

    private static void copy(Path source, Path target) throws Exception {
        // File copies that materialize sparse JRaft segments can consume GiB per partition.
        run("cp", "-a", "--sparse=always", "--reflink=auto", "--", source.toString(), target.toString());
    }

    private static void run(String... command) throws IOException, InterruptedException {
        GraphIdRewriter.checkInterrupted();
        Process process = new ProcessBuilder(command).inheritIO().start();
        try {
            require(process.waitFor() == 0, "Command failed: " + String.join(" ", command));
        } catch (InterruptedException interrupted) {
            process.destroyForcibly().waitFor();
            throw interrupted;
        }
    }

    private static int count(Database database, byte[] prefix) throws Exception {
        int n = 0;
        try (RocksIterator it = database.db.newIterator()) {
            for (it.seek(prefix); it.isValid(); it.next()) {
                byte[] key = it.key();
                if (key.length < prefix.length || !Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length)) {
                    break;
                }
                n++;
            }
            it.status();
        }
        return n;
    }

    private static void require(boolean ok, String reason) throws IOException {
        if (!ok) {
            throw new IOException(reason);
        }
    }

    @Override
    public void close() throws IOException {
        this.options.close();
        IOException failure = null;
        for (SourceLock lock : this.locks) {
            try {
                lock.close();
            } catch (IOException error) {
                if (failure == null) {
                    failure = error;
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
