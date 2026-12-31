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

import static org.apache.hugegraph.store.upgrade.GraphIdPlan.require;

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
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Image;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Store;
import org.apache.hugegraph.store.upgrade.GraphIdReports.Receipt;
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
    private final Set<Path> roots = new HashSet<>();
    private final List<Replica> replicas = new ArrayList<>();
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
        if (args.length < 3 || args[1].isBlank()) {
            throw new IllegalArgumentException("Expected a command, verified owner and paths. See --help.");
        }
        RocksDB.loadLibrary();
        try (var tool = new GraphIdUpgrade(args[1])) {
            List<String> paths = Arrays.asList(args).subList(2, args.length);
            int split = paths.indexOf("--pd");
            var pd = new ArrayList<Path>();
            if (split >= 0) {
                require(Set.of("--check", "--stage", "--plan").contains(args[0]) && split + 1 < paths.size(),
                        "Use --pd with cold PD metadata directories after all Store roots or reports");
                for (String path : paths.subList(split + 1, paths.size())) {
                    pd.add(Path.of(path));
                }
                paths = paths.subList(0, split);
            }
            tool.execute(args[0], paths.stream().map(Path::of).toList(), pd);
        }
    }

    private void execute(String command, List<Path> paths, List<Path> pd) throws Exception {
        require(!paths.isEmpty(), "Missing Store or report paths");
        switch (command) {
            case "--check", "--stage" -> {
                List<Store> stores = new ArrayList<>();
                for (Path source : paths) {
                    stores.add(this.inspectStore(source, !pd.isEmpty()));
                }
                if (this.needsStaging(GraphIdReports.plan(this.owner, stores, pd, this.options))) {
                    this.checkOutputs();
                    if ("--stage".equals(command)) {
                        this.stage();
                        System.out.println("All roots staged. Sources unchanged. Keep traffic fenced during cutover.");
                    } else {
                        System.out.println("Ready to stage only for an untouched 1.7 source with one proven owner. " +
                                           "Confirm the history, free space and cold backup first.");
                    }
                }
            }
            case "--report" -> {
                require(paths.size() == 2, "Usage: --report GRAPH STORE_ROOT REPORT");
                var report = GraphIdReports.destination(paths.get(1), paths.get(0).toRealPath());
                Store store = this.inspectStore(paths.get(0), true);
                GraphIdReports.write(report, store);
                System.out.println("Local inventory only. Collect every Store report before planning.");
            }
            case "--plan" -> {
                require(paths.size() >= 2, "Usage: --plan GRAPH PLAN REPORT... [--pd PD_DB...]");
                Path dest = paths.get(0);
                require(!Files.exists(dest, LinkOption.NOFOLLOW_LINKS), "Plan file already exists: " + dest);
                for (Path source : pd) {
                    GraphIdReports.destination(dest, source.toRealPath());
                }
                List<Store> stores = new ArrayList<>();
                for (Path path : paths.subList(1, paths.size())) {
                    stores.add(GraphIdReports.read(path, Store.class));
                }
                var plan = GraphIdReports.plan(this.owner, stores, pd, this.options);
                if (this.needsStaging(plan)) {
                    GraphIdReports.write(dest, plan);
                    System.out.printf("Plan %s for %d Stores. Distribute this exact file.%n",
                                      plan.attempt(), stores.size());
                }
            }
            case "--stage-local" -> {
                require(paths.size() == 3, "Usage: --stage-local GRAPH STORE_ROOT PLAN RECEIPT");
                var checked = GraphIdReports.load(this.owner, paths.get(1));
                Path receipt = GraphIdReports.destination(paths.get(2), paths.get(0).toRealPath());
                Store store = this.inspectStore(paths.get(0), !checked.plan().pd().isEmpty());
                require(checked.plan().stores().contains(store), "Local source differs from plan: " + store.id());
                this.checkOutputs();
                this.stage();
                GraphIdReports.write(receipt, new Receipt(checked.hash(), store.id(), store.metadata()));
                System.out.println("Local staging only. Do not switch any root before --verify.");
            }
            case "--verify" -> {
                require(paths.size() >= 2, "Usage: --verify GRAPH PLAN RECEIPT...");
                var checked = GraphIdReports.load(this.owner, paths.get(0));
                checked.verifyReceipts(paths.subList(1, paths.size()));
                System.out.println("All Store receipts match the plan. Check staged paths and run Store preflight.");
            }
            default -> throw new IllegalArgumentException("Unknown GraphID upgrade command. See --help.");
        }
    }

    private boolean needsStaging(GraphIdPlan plan) throws IOException, InterruptedException {
        boolean legacy = plan.verify();
        GraphIdRewriter.checkInterrupted();
        if (!legacy) {
            System.out.println("No legacy graph keys found. Nothing staged.");
        }
        return legacy;
    }

    private void checkOutputs() throws IOException {
        for (Path source : this.roots) {
            require(!Files.exists(output(source), LinkOption.NOFOLLOW_LINKS),
                    "Output exists. Inspect or move it before retrying " + output(source));
        }
    }

    private Store inspectStore(Path source, boolean checkPlacement) throws Exception {
        Path root = source.toRealPath();
        require(root.equals(source.toAbsolutePath().normalize()), "Use the real Store path " + source);
        require(this.roots.add(root), "Duplicate root " + root);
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
            Map<Integer, Image> images = new TreeMap<>();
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
                Replica replica = this.inspect(root, name, group, id, checkPlacement);
                if (!name.equals(group)) {
                    require(Long.parseLong(name.substring(group.length() + 1)) <= replica.meta().getLastIncludedIndex(),
                            "DB version ahead of installed snapshot in " + root);
                }
                this.replicas.add(replica);
                var live = replica.snapshot().live();
                var image = new Image(name, GraphIdPlan.encode(replica.partition()), GraphIdPlan.encode(replica.meta()),
                                      live == null ? null : GraphIdPlan.members(id, live), replica.digest(),
                                      replica.allocation().prefix(), replica.allocation().cursor(), replica.data());
                images.put(id, image);
            }
            return new Store(this.owner, store.getId(), store.getRaftAddress(),
                             GraphIdRewriter.digest(database), images);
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

    private Replica inspect(Path root, String name, String group, int id, boolean checkPlacement)
            throws Exception {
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
            int registrations = count(db, MetadataKeyHelper.getPartitionPrefixKey());
            if (partition == null) {
                require(registrations == 0, "Requested owner registration for partition " + id +
                                            " is absent, partition records: " + registrations + " in " + active);
            } else {
                require(registrations == 1, "Requested owner registration for partition " + id +
                                            " is present, partition records: " + registrations + " in " + active);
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
                if (data.records() != 0) {
                    require(checkPlacement, "Missing owner for a nonempty partition " + active +
                                            ". Keep the cold backup. Verify PD placement and all voters.");
                    // A staged image can also carry the two allocation records added by this command.
                    if (allocation.prefix() == GraphIdMigrationPlan.TARGET_ID && allocation.cursor() == null) {
                        local += 2;
                    }
                    System.out.println("Missing registration in " + active + ". PD comparison required.");
                }
                require(count(db, new byte[0]) == local, "Unaccounted metadata without a registration in " + active);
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

    private void stage() throws Exception {
        List<String> sync = new ArrayList<>(List.of("sync", "-f", "--"));
        for (Path source : this.roots) {
            GraphIdRewriter.checkInterrupted();
            Path out = GraphIdRewriter.createPrivateDirectory(output(source));
            Files.createFile(out.resolve(INCOMPLETE));
            sync.add(out.toString());
        }
        // Persist the markers before creating any usable Store files.
        String[] flushVolumes = sync.toArray(String[]::new);
        run(flushVolumes);
        for (Path source : this.roots) {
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
        for (Replica replica : this.replicas) {
            GraphIdRewriter.checkInterrupted();
            this.stageReplica(replica);
        }
        // DB flushes do not cover copied Raft files, snapshot metadata or directory entries.
        // Make every volume durable before clearing the first marker.
        run(flushVolumes);
        for (Path source : this.roots) {
            GraphIdRewriter.checkInterrupted();
            Files.delete(output(source).resolve(INCOMPLETE));
        }
        run(flushVolumes);
        GraphIdRewriter.checkInterrupted();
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
