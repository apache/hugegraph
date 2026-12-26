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
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.constant.HugeServerTables;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.Database;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.SourceLock;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;

import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;

/**
 * Cold upgrade of one historical Graph on a complete set of 1.7 Store roots.
 * The owner is an external assertion. Local membership can disprove it, never
 * prove it. This program stages sibling roots and does not activate them.
 */
public final class GraphIdUpgrade implements AutoCloseable {

    private static final String STORE_META = "hgstore-metadata";
    private static final String INCOMPLETE = "INCOMPLETE";

    private final ColumnFamilyOptions options = new ColumnFamilyOptions()
            .setNumLevels(8).setMergeOperatorName("uint64add");
    private final List<SourceLock> locks = new ArrayList<>();
    private final Map<Path, Metapb.Store> stores = new TreeMap<>();
    private final Map<Integer, List<Replica>> groups = new TreeMap<>();
    private final String owner;

    private record Replica(Path root, Path active, Path raft, Metapb.Partition partition,
                           SnapshotMeta meta, String digest, String data, GraphIdMigrationPlan plan) {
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
                tool.inspectStore(Path.of(args[i]).toRealPath());
            }
            tool.verifyGroups();
            GraphIdRewriter.checkInterrupted();
            if (tool.groups.values().stream().noneMatch(g -> g.get(0).plan() != null)) {
                System.out.println("No legacy graph keys found. Nothing staged.");
            } else if ("--stage".equals(args[0])) {
                tool.stage();
            } else {
                System.out.println("Ready to stage after verifying historical ownership and a complete cold backup.");
            }
        }
    }

    private void inspectStore(Path root) throws Exception {
        require(!this.stores.containsKey(root), "Duplicate root " + root);
        try (var files = Files.walk(root)) {
            for (Path file : files.toList()) {
                require(!Files.isSymbolicLink(file) && (Files.isDirectory(file) || Files.isRegularFile(file)),
                        "Unsupported file " + file);
            }
        }
        require(names(root).equals(Set.of("db", "raft", STORE_META)), "Unsupported Store layout " + root);
        Path metadata = root.resolve(STORE_META);
        this.locks.add(new SourceLock(metadata));
        Set<String> ids = names(root.resolve("db"));
        require(!ids.isEmpty() && ids.equals(names(root.resolve("raft"))),
                "DB and Raft directories disagree in " + root);
        try (Database database = new Database(metadata, this.options, true)) {
            byte[] identity = database.db.get(MetadataKeyHelper.getStoreKey());
            require(identity != null, "Missing Store metadata in " + root);
            Metapb.Store store = Metapb.Store.parseFrom(identity);
            require(store.getId() != 0 && !store.getRaftAddress().isBlank(), "No Store identity in " + root);
            for (Metapb.Store other : this.stores.values()) {
                require(other.getId() != store.getId() &&
                        !other.getRaftAddress().equals(store.getRaftAddress()), "Duplicate Store " + root);
            }
            this.stores.put(root, store);
            require(count(database, MetadataKeyHelper.getPartitionStorePrefix()) == ids.size() &&
                    count(database, MetadataKeyHelper.getPartitionRaftPrefix()) == ids.size(),
                    "Incomplete partition inventory in " + root);
            for (String name : ids) {
                GraphIdRewriter.checkInterrupted();
                require(name.matches("[0-9]{5}"), "Unsupported DB version or directory " + name);
                int id = Integer.parseInt(name);
                require(database.db.get(MetadataKeyHelper.getPartitionStoreKey(id)) != null &&
                        database.db.get(MetadataKeyHelper.getPartitionRaftKey(id)) != null,
                        "No partition location for " + name);
                Replica replica = this.inspect(root, name, id);
                this.groups.computeIfAbsent(id, key -> new ArrayList<>()).add(replica);
            }
        }
    }

    private Replica inspect(Path root, String name, int id) throws Exception {
        Path active = root.resolve("db").resolve(name);
        Path raft = root.resolve("raft").resolve(name);
        require(names(raft).equals(Set.of("log", "meta", "snapshot")) &&
                Files.isRegularFile(raft.resolve("meta/raft_meta")), "Incomplete Raft state " + raft);
        Metapb.Partition partition;
        String data;
        String digest;
        boolean legacy = false;
        List<GraphIdMigrationPlan.Rule> rules = new ArrayList<>();
        try (SourceLock ignored = new SourceLock(active);
             Database db = new Database(active, this.options, true)) {
            byte[] key = MetadataKeyHelper.getPartitionKey(this.owner, id);
            byte[] raw = db.db.get(key);
            require(raw != null && count(db, MetadataKeyHelper.getPartitionPrefixKey()) == 1,
                    "Missing owner or another graph is registered in " + active);
            partition = Metapb.Partition.parseFrom(raw);
            require(id == partition.getId() && this.owner.equals(partition.getGraphName()) &&
                    partition.getState() == Metapb.PartitionState.PState_Normal,
                    "Unexpected partition or state " + active);
            boolean other = false;
            for (var cf : db.families.entrySet()) {
                String table = cf.getKey();
                if ("default".equals(table)) {
                    continue;
                }
                require(HugeServerTables.TABLES_MAP.getOrDefault(table, 0) > 0, "Unknown table " + table);
                rules.add(new GraphIdMigrationPlan.Rule(table, "", this.owner));
                try (RocksIterator it = db.db.newIterator(cf.getValue())) {
                    it.seekToLast();
                    require(!it.isValid() || it.key().length >= 4 && (it.key()[0] != -1 || it.key()[1] != -1),
                            "Malformed or reserved graph key in " + active);
                    it.status();
                    it.seek(new byte[]{-1, -2});
                    legacy |= it.isValid() && GraphIdMigrationPlan.isLegacy(it.key());
                    it.status();
                    it.seekToFirst();
                    other |= it.isValid() && !GraphIdMigrationPlan.isLegacy(it.key());
                    it.status();
                }
            }
            if (legacy) {
                require(!other && count(db, MetadataKeyHelper.getGraphIDKey("")) == 0 &&
                        count(db, MetadataKeyHelper.getCidSlotKeyPrefix("@GRAPH_ID@")) == 0 &&
                        db.db.get(MetadataKeyHelper.getCidKey("@GRAPH_ID@")) == null,
                        "Mixed prefixes or prior GraphID allocation in " + active);
            }
            digest = GraphIdRewriter.digest(db);
            data = GraphIdRewriter.digest(db, false);
        }
        SnapshotMeta meta = GraphIdSnapshot.inspect(raft, this.options, digest);
        GraphIdMigrationPlan plan = legacy ? GraphIdRewriter.plan(active, this.options, rules) : null;
        require(plan == null || plan.sourceDigest().equals(digest), "Input changed " + active);
        return new Replica(root, active, raft, partition, meta, digest, data, plan);
    }

    private void verifyGroups() throws Exception {
        Map<Long, Long> ranges = new TreeMap<>();
        for (var group : this.groups.entrySet()) {
            Replica first = group.getValue().get(0);
            Set<String> voters = GraphIdSnapshot.voters(first.meta());
            Set<String> actual = new HashSet<>();
            for (Replica replica : group.getValue()) {
                actual.add(this.stores.get(replica.root()).getRaftAddress());
                require(first.partition().equals(replica.partition()), "Partition mismatch in " + replica.active());
                require(first.meta().equals(replica.meta()), "Snapshot boundary mismatch in " + replica.raft());
                require(first.data().equals(replica.data()), "Replica data mismatch in " + replica.active());
                require(targets(first).equals(targets(replica)), "GraphID target mismatch in " + replica.active());
            }
            require(voters.equals(actual), "Missing or extra voter in partition " + group.getKey());
            require(ranges.put(first.partition().getStartKey(), first.partition().getEndKey()) == null,
                    "Duplicate partition range");
            System.out.printf("Partition %d, %d voters, snapshot %d/%d, target %s, data %s%n",
                              group.getKey(), actual.size(), first.meta().getLastIncludedIndex(),
                              first.meta().getLastIncludedTerm(), targets(first), first.data());
        }
        long cursor = 0;
        for (var range : ranges.entrySet()) {
            require(cursor < 65536 && range.getKey() == cursor && range.getValue() > cursor,
                    "Invalid or missing partition range");
            cursor = range.getValue();
        }
        // 1.7 PD rounds up the partition width. With 12 groups the last end is 65544.
        require(cursor >= 65536, "Incomplete partition key space");
    }

    private void stage() throws Exception {
        for (Path source : this.stores.keySet()) {
            require(!Files.exists(output(source), LinkOption.NOFOLLOW_LINKS),
                    "Output exists. Inspect or move it before retrying " + output(source));
        }
        for (Path source : this.stores.keySet()) {
            GraphIdRewriter.checkInterrupted();
            Path out = Files.createDirectory(output(source));
            Files.createFile(out.resolve(INCOMPLETE));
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
        for (Path source : this.stores.keySet()) {
            GraphIdRewriter.checkInterrupted();
            Files.delete(output(source).resolve(INCOMPLETE));
        }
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
                        replica.meta().equals(GraphIdSnapshot.inspect(raft, this.options, replica.digest())),
                        "Copied partition mismatch in " + db);
            }
            return;
        }
        Files.createDirectory(raft);
        copy(replica.raft().resolve("meta"), raft.resolve("meta"));
        copy(replica.raft().resolve("log"), raft.resolve("log"));
        Path scratch = out.resolve("work");
        var result = GraphIdRewriter.convert(replica.active(), scratch, this.options, replica.plan());
        GraphIdSnapshot.write(replica.raft(), raft, replica.meta(), result, this.options);
        Files.move(result.database(), db);
        Files.delete(scratch.resolve("DB_VERIFIED_NOT_CLUSTER_READY"));
        Files.delete(scratch);
        System.out.printf("Staged %s, converted %d keys, digest %s%n", db, result.converted(), result.targetDigest());
    }

    private static Map<String, Integer> targets(Replica replica) {
        return replica.plan() == null ? Map.of() : replica.plan().targets();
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
        Process cp = new ProcessBuilder("cp", "-a", "--sparse=always", "--reflink=auto",
                                        "--", source.toString(), target.toString()).inheritIO().start();
        try {
            require(cp.waitFor() == 0, "Cannot copy " + source);
        } catch (InterruptedException interrupted) {
            cp.destroyForcibly().waitFor();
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
