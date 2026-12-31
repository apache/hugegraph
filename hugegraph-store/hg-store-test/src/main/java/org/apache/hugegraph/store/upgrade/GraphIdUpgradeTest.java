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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.meta.GraphIdManager;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.snapshot.SnapshotHandler;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Image;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Placement;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Store;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import com.alipay.sofa.jraft.entity.EnumOutter.EntryType;
import com.alipay.sofa.jraft.entity.LocalFileMetaOutter.LocalFileMeta;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.LogId;
import com.alipay.sofa.jraft.entity.LocalStorageOutter.StablePBMeta;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.entity.codec.v2.V2Encoder;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.storage.io.ProtoBufFile;
import com.alipay.sofa.jraft.storage.log.SegmentFile;
import com.alipay.sofa.jraft.storage.snapshot.local.LocalSnapshotMetaTable;
import com.alipay.sofa.jraft.util.Bits;
import com.google.protobuf.Int64Value;

public class GraphIdUpgradeTest {

    private static final String GRAPH = "DEFAULT/test/g";
    private static final String VOTER = "127.0.0.1:8510";
    private static final byte[] LEGACY = {-1, -2, 0, -1, 0, -2, -1};
    private static final byte[] METADATA = {-1, -3, 0, -1, 0, -2, -1};
    private static final byte[] VALUE = {-1, -2, 0, 1};

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Path source;
    private Path snapshot;
    private Path output;

    @Before
    public void setUp() throws Exception {
        RocksDB.loadLibrary();
        this.source = this.tmp.newFolder("storage").toPath();
        this.output = this.source.resolveSibling("storage.graphid-1.8");
        this.snapshot = this.createGroup(0, 65535);
    }

    private Path createGroup(int id, long end) throws Exception {
        return this.createGroup(id, end, true);
    }

    private Path createGroup(int id, long end, boolean localRecord) throws Exception {
        return this.createGroup(id, 0, end, localRecord, GraphIdMigrationPlan.LEGACY_ID);
    }

    private Path createGroup(int id, long start, long end, boolean localRecord, int prefix) throws Exception {
        return this.createGroup(id, start, end, localRecord, prefix, METADATA);
    }

    private Path createGroup(int id, long start, long end, boolean localRecord, int prefix,
                             byte[] metadataKey) throws Exception {
        return createGroup(new Voter(this.source, 1, List.of(VOTER), true, LEGACY),
                           id, start, end, localRecord, prefix, metadataKey);
    }

    private record Voter(Path root, int id, List<String> peers, boolean registered, byte[] key) {
    }

    private static Path createGroup(Voter voter, int id, long start, long end, boolean localRecord,
                                    int prefix, byte[] metadataKey) throws Exception {
        String name = String.format(Locale.ROOT, "%05d", id);
        Path active = Files.createDirectories(voter.root().resolve("db").resolve(name));
        Path raft = Files.createDirectories(voter.root().resolve("raft").resolve(name));
        Files.createDirectory(raft.resolve("meta"));
        persistVote(raft, 2);
        Path snapshot = Files.createDirectories(raft.resolve("snapshot/snapshot_12"));

        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB metadata = RocksDB.open(options, voter.root().resolve("hgstore-metadata").toString());
             RocksDB db = RocksDB.open(options, active.toString());
             ColumnFamilyOptions cf = new ColumnFamilyOptions();
             ColumnFamilyHandle table = db.createColumnFamily(
                     new ColumnFamilyDescriptor(new byte[]{'g', '+', 'v'}, cf));
             FlushOptions flush = new FlushOptions().setWaitForFlush(true);
             Checkpoint checkpoint = Checkpoint.create(db)) {
            var store = Metapb.Store.newBuilder().setDataVersion(1).setId(voter.id())
                              .setRaftAddress(voter.peers().get(voter.id() - 1));
            var data = Metapb.PartitionStore.newBuilder().setStoreLocation("./storage");
            var log = Metapb.PartitionRaft.newBuilder().setRaftLocation("./storage");
            metadata.put(MetadataKeyHelper.getStoreKey(), store.build().toByteArray());
            metadata.put(MetadataKeyHelper.getPartitionStoreKey(id),
                         data.setPartitionId(id).build().toByteArray());
            metadata.put(MetadataKeyHelper.getPartitionRaftKey(id),
                         log.setPartitionId(id).build().toByteArray());
            if (localRecord) {
                db.put(MetadataKeyHelper.getShardGroupKey(id), group(id, 1, 2, voter.peers().size()));
            }
            if (end > 0) {
                var partition = Metapb.Partition.newBuilder().setId(id).setGraphName(GRAPH)
                                                .setStartKey(start).setEndKey(end)
                                                .setState(Metapb.PartitionState.PState_Normal).build();
                if (voter.registered()) {
                    db.put(MetadataKeyHelper.getPartitionKey(GRAPH, id), partition.toByteArray());
                    db.put(metadataKey, VALUE);
                }
                byte[] row = voter.key().clone();
                if (prefix != GraphIdMigrationPlan.LEGACY_ID) {
                    ByteBuffer.wrap(row).putShort((short) prefix);
                    byte[] mapping = Int64Value.of(prefix).toByteArray();
                    db.put(MetadataKeyHelper.getGraphIDKey(GRAPH), mapping);
                    db.put(GraphIdRewriter.slotKey(prefix), mapping);
                    db.put(MetadataKeyHelper.getCidKey("@GRAPH_ID@"), Int64Value.of(prefix + 1).toByteArray());
                }
                db.put(table, row, VALUE);
            }
            db.flush(flush, table);
            db.flush(flush);
            checkpoint.createCheckpoint(snapshot.resolve("data").toString());
        }
        LocalSnapshotMetaTable files = new LocalSnapshotMetaTable(new RaftOptions());
        files.setMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(12).setLastIncludedTerm(1)
                                  .addAllPeers(voter.peers()).build());
        try (var paths = Files.list(snapshot.resolve("data"))) {
            for (Path file : paths.toList()) {
                var meta = LocalFileMeta.newBuilder();
                String checksum = SnapshotHandler.calculateChecksum(file.toString());
                if (!checksum.isEmpty()) {
                    meta.setChecksum(checksum);
                }
                assertTrue(files.addFile("data/" + file.getFileName(), meta.build()));
            }
        }
        assertTrue(files.saveToFile(snapshot.resolve("__raft_snapshot_meta").toString()));
        Files.createFile(snapshot.resolve("should_not_load"));
        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB log = RocksDB.open(options, raft.resolve("log").toString());
             ColumnFamilyHandle configuration = log.createColumnFamily(
                     new ColumnFamilyDescriptor("Configuration".getBytes(StandardCharsets.UTF_8)))) {
            assertArrayEquals("Configuration".getBytes(StandardCharsets.UTF_8), configuration.getName());
        }
        append(raft, EntryType.ENTRY_TYPE_CONFIGURATION, voter.peers());
        return snapshot;
    }

    private static void persistVote(Path raft, long term) throws IOException {
        var vote = new ProtoBufFile(raft.resolve("meta/raft_meta").toString());
        assertTrue(vote.save(StablePBMeta.newBuilder().setTerm(term).setVotedfor(VOTER).build(), true));
    }

    private GraphIdRewriter.Database log(ColumnFamilyOptions options) throws Exception {
        return new GraphIdRewriter.Database(this.source.resolve("raft/00000/log"), options, false);
    }

    private static byte[] key(long index) {
        byte[] key = new byte[Long.BYTES];
        Bits.putLong(key, 0, index);
        return key;
    }

    private static void append(Path raft, EntryType type, List<String> peers) throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = new GraphIdRewriter.Database(raft.resolve("log"), options, false)) {
            LogEntry entry = new LogEntry(type);
            entry.setId(new LogId(13, 2));
            if (type == EntryType.ENTRY_TYPE_CONFIGURATION) {
                entry.setPeers(peers.stream().map(PeerId::parsePeer).toList());
                log.db.put(log.families.get("Configuration"), key(13), V2Encoder.INSTANCE.encode(entry));
            } else {
                log.db.delete(log.families.get("Configuration"), key(13));
            }
            log.db.put(key(13), V2Encoder.INSTANCE.encode(entry));
        }
    }

    private void run(String operation) throws Exception {
        GraphIdUpgrade.execute(new String[]{operation, GRAPH, this.source.toString()});
    }

    private static byte[] group(int id, long store, long counter) {
        return group(id, store, counter, 1);
    }

    private static byte[] group(int id, long store, long counter, int count) {
        var group = Metapb.ShardGroup.newBuilder().setId(id).setConfVer(counter);
        for (int i = 0; i < count; i++) {
            group.addShards(Metapb.Shard.newBuilder().setStoreId(store + i)
                                  .setRole(i == 0 ? Metapb.ShardRole.Leader : Metapb.ShardRole.Follower));
        }
        return group.build().toByteArray();
    }

    private void replaceGroup(long store, long counter) throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(this.source.resolve("db/00000"), options, false)) {
            db.db.put(MetadataKeyHelper.getShardGroupKey(0), group(0, store, counter));
        }
    }

    private static void command(String... args) throws Exception {
        GraphIdUpgrade.execute(args);
    }

    @Test
    public void stageFromReportAndCheckTheExactReceiptSet() throws Exception {
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        String root = this.source.toString();
        String report = this.source.resolveSibling("store.json").toString();
        String first = this.source.resolveSibling("first.json").toString();
        String second = this.source.resolveSibling("second.json").toString();
        String receipt = this.source.resolveSibling("ready.json").toString();
        command("--report", GRAPH, root, report);
        assertFalse(Files.exists(this.output));
        assertThrows(IOException.class, () -> command("--report", GRAPH, root, report));
        assertThrows(IOException.class, () -> command("--plan", GRAPH, first, report, report));
        command("--plan", GRAPH, first, report);
        command("--plan", GRAPH, second, report);
        assertThrows(IOException.class, () -> command("--stage-local", "other", root, first, receipt));
        command("--stage-local", GRAPH, root, first, receipt);
        this.verify(this.source.resolve("db/00000"), false);
        this.verify(this.output.resolve("db/00000"), true);
        this.verify(this.output.resolve("raft/00000/snapshot/snapshot_12/data"), true);
        command("--verify", GRAPH, first, receipt);
        assertThrows(IOException.class, () -> command("--verify", GRAPH, second, receipt));
        assertThrows(IOException.class, () -> command("--verify", GRAPH, first, receipt, receipt));
        assertThrows(IOException.class, () -> command("--verify", GRAPH, first, report));
        assertThrows(IOException.class, () -> command("--verify", GRAPH, first));
    }

    @Test
    public void doNotWriteReportsIntoSourcesOrStageChangedSources() throws Exception {
        String root = this.source.toString();
        Path report = this.source.resolveSibling("report.json");
        Path receipt = this.source.resolveSibling("receipt.json");
        String plan = this.source.resolveSibling("plan.json").toString();
        assertThrows(IOException.class, () -> command("--report", GRAPH, root, root + "/inventory"));
        assertFalse(Files.exists(this.source.resolve("inventory")));
        command("--report", GRAPH, root, report.toString());
        command("--plan", GRAPH, plan, report.toString());
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, this.source.resolve("hgstore-metadata").toString())) {
            db.put(METADATA, VALUE);
        }
        IOException e = assertThrows(IOException.class,
                                     () -> command("--stage-local", GRAPH, root, plan, receipt.toString()));
        assertTrue(e.toString(), e.getMessage().contains("differs from plan"));
        assertFalse(Files.exists(this.output));
        assertFalse(Files.exists(receipt));
    }

    private Path createPdBackup(String name, String endpoint) throws Exception {
        Path path = this.tmp.newFolder(name).toPath();
        var part = Metapb.Partition.newBuilder().setId(0).setGraphName(GRAPH).setEndKey(65535)
                         .setState(Metapb.PartitionState.PState_Normal).build();
        var store = Metapb.Store.newBuilder().setId(1).setRaftAddress(endpoint).build();
        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB db = RocksDB.open(options, path.toString())) {
            db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getPartitionKey(GRAPH, 0), part.toByteArray());
            db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getShardGroupKey(0), group(0, 1, 1));
            db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getStoreInfoKey(1), store.toByteArray());
        }
        return path;
    }

    @Test
    public void compareAllSuppliedPdBackupsWithTheActualVoters() throws Exception {
        String root = this.source.toString();
        String good = this.createPdBackup("matches", VOTER).toString();
        String other = this.createPdBackup("elsewhere", "127.0.0.1:8511").toString();
        command("--check", GRAPH, root, "--pd", good);
        assertThrows(IOException.class, () -> command("--check", GRAPH, root, "--pd"));
        assertThrows(IOException.class, () -> command("--check", GRAPH, root, "--pd", good, good));
        IOException conflict = assertThrows(IOException.class,
                                            () -> command("--stage", GRAPH, root, "--pd", good, other));
        assertTrue(conflict.toString(), conflict.getMessage().contains("PD copies disagree"));
        IOException mismatch = assertThrows(IOException.class,
                                            () -> command("--stage", GRAPH, root, "--pd", other));
        assertTrue(mismatch.toString(), mismatch.getMessage().contains("PD range or membership mismatch"));
        assertFalse(Files.exists(this.output));
    }

    private static Image image(int id, long start, long end, boolean registered, String hash) {
        var part = Metapb.Partition.newBuilder().setId(id).setGraphName(GRAPH)
                         .setStartKey(start).setEndKey(end).setState(Metapb.PartitionState.PState_Normal).build();
        var cut = SnapshotMeta.newBuilder().setLastIncludedIndex(12).setLastIncludedTerm(1)
                              .addPeers(VOTER).addPeers("127.0.0.1:8511").addPeers("127.0.0.1:8512").build();
        return new Image(String.valueOf(id), registered ? GraphIdPlan.encode(part) : null,
                         GraphIdPlan.encode(cut), Set.of(1L, 2L, 3L), hash, GraphIdMigrationPlan.LEGACY_ID,
                         null, new GraphIdRewriter.Digest(hash, 7, 92));
    }

    @Test
    public void requirePeerAndPdAgreementForAMissingLocalRegistration() throws Exception {
        Image common = image(0, 0, 32768, true, "a");
        Image local = image(1, 32768, 65536, true, "b");
        Image missing = image(1, 32768, 65536, false, "b");
        var peers = Map.of(1L, VOTER, 2L, "127.0.0.1:8511", 3L, "127.0.0.1:8512");
        var pd = Map.of(0, new Placement(0, 32768, peers), 1, new Placement(32768, 65536, peers));
        Store a = new Store(GRAPH, 1L, VOTER, "1", Map.of(0, common, 1, local));
        Store b = new Store(GRAPH, 2L, peers.get(2L), "2", Map.of(0, common, 1, missing));
        Store c = new Store(GRAPH, 3L, peers.get(3L), "3", Map.of(0, common, 1, missing));
        assertTrue(new GraphIdPlan("run", GRAPH, List.of(b, c, a), pd).verify());
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(a, b, c), Map.of()).verify());
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(a, b), pd).verify());
        Store orphan = new Store(GRAPH, 1L, VOTER, "1", b.images());
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(orphan, b, c), pd).verify());
        Store stale = new Store(GRAPH, 2L, peers.get(2L), "2",
                                Map.of(0, common, 1, image(1, 32768, 65536, false, "other")));
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(a, stale, c), pd).verify());
        Store unknown = new Store(GRAPH, 2L, peers.get(2L), "2",
                                  Map.of(0, image(0, 0, 32768, false, "a"), 1, missing));
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(a, unknown, c), pd).verify());
        var wrong = Map.of(0, pd.get(0), 1, new Placement(32768, 65535, peers));
        assertThrows(IOException.class, () -> new GraphIdPlan("run", GRAPH, List.of(a, b, c), wrong).verify());
    }

    @Test
    public void stageAllVotersWithoutInventingMissingRegistrations() throws Exception {
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        var peers = List.of(VOTER, "127.0.0.1:8511", "127.0.0.1:8512");
        var dir = this.tmp.newFolder("cluster").toPath();
        var pd = dir.resolve("pd");
        String plan = dir.resolve("plan.json").toString();
        byte[] low = LEGACY.clone();
        ByteBuffer.wrap(low).putShort(low.length - Short.BYTES, (short) 1);
        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB db = RocksDB.open(options, pd.toString())) {
            for (int id = 0; id < 2; id++) {
                var part = Metapb.Partition.newBuilder().setId(id).setGraphName(GRAPH)
                                 .setStartKey(id * 32768L).setEndKey((id + 1) * 32768L)
                                 .setState(Metapb.PartitionState.PState_Normal).build();
                db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getPartitionKey(GRAPH, id), part.toByteArray());
                db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getShardGroupKey(id), group(id, 1, 2, 3));
            }
            for (int i = 1; i <= 3; i++) {
                var store = Metapb.Store.newBuilder().setId(i).setRaftAddress(peers.get(i - 1)).build();
                db.put(org.apache.hugegraph.pd.meta.MetadataKeyHelper.getStoreInfoKey(i), store.toByteArray());
            }
        }

        String[] reports = new String[3];
        String[] receipts = new String[3];
        for (int i = 1; i <= 3; i++) {
            Path root = dir.resolve("store" + i);
            createGroup(new Voter(root, i, peers, true, low), 0, 0, 32768, true,
                        GraphIdMigrationPlan.LEGACY_ID, METADATA);
            createGroup(new Voter(root, i, peers, i == 1, LEGACY), 1, 32768, 65536, true,
                        GraphIdMigrationPlan.LEGACY_ID, METADATA);
            reports[i - 1] = dir.resolve(i + ".json").toString();
            receipts[i - 1] = dir.resolve(i + ".ready").toString();
            command("--report", GRAPH, root.toString(), reports[i - 1]);
        }
        assertThrows(IOException.class, () -> command("--plan", GRAPH, plan, reports[0], reports[1], reports[2]));
        assertFalse(Files.exists(Path.of(plan)));
        command("--plan", GRAPH, plan, reports[0], reports[1], reports[2], "--pd", pd.toString());
        for (int i = 1; i <= 3; i++) {
            command("--stage-local", GRAPH, dir.resolve("store" + i).toString(), plan, receipts[i - 1]);
        }
        command("--verify", GRAPH, plan, receipts[0], receipts[1], receipts[2]);

        for (int i = 1; i <= 3; i++) {
            for (String relative : List.of("db/00001", "raft/00001/snapshot/snapshot_12/data")) {
                Path original = dir.resolve("store" + i).resolve(relative);
                Path staged = dir.resolve("store" + i + ".graphid-1.8").resolve(relative);
                verifyVoter(original, false, i == 1);
                verifyVoter(staged, true, i == 1);
            }
        }
    }

    private static void verifyVoter(Path path, boolean converted, boolean registered) throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(path, options, true)) {
            assertEquals(registered, db.db.get(MetadataKeyHelper.getPartitionKey(GRAPH, 1)) != null);
            var table = db.families.get("g+v");
            byte[] rewritten = LEGACY.clone();
            rewritten[0] = rewritten[1] = 0;
            assertArrayEquals(VALUE, db.db.get(table, converted ? rewritten : LEGACY));
            assertNull(db.db.get(table, converted ? LEGACY : rewritten));
            byte[] mapping = db.db.get(MetadataKeyHelper.getGraphIDKey(GRAPH));
            assertArrayEquals(converted ? Int64Value.of(0).toByteArray() : null, mapping);
            assertArrayEquals(mapping, db.db.get(GraphIdRewriter.slotKey(0)));
        }
    }

    @Test
    public void copyUntouchedGroupWithoutAssigningAnOwner() throws Exception {
        this.source = this.tmp.newFolder("sparse").toPath();
        this.createGroup(0, 32768);
        this.createGroup(1, 0);
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        Path staged = this.source.resolveSibling("sparse.graphid-1.8");
        this.verify(staged.resolve("db/00000"), true);
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(staged.resolve("db/00001"), options, true)) {
            assertNull(db.db.get(MetadataKeyHelper.getGraphIDKey(GRAPH)));
            assertNull(db.db.get(MetadataKeyHelper.getPartitionKey(GRAPH, 1)));
            assertArrayEquals(group(1, 1, 2), db.db.get(MetadataKeyHelper.getShardGroupKey(1)));
        }
    }

    @Test
    public void keepMappedPartitionAlongsideLegacyPartition() throws Exception {
        this.source = this.tmp.newFolder("separate").toPath();
        this.createGroup(0, 32768);
        // Simulate a pre-existing, independently verified mapping in this partition only.
        this.createGroup(1, 32768, 65536, true, 7);
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        Path staged = this.source.resolveSibling("separate.graphid-1.8");
        this.verify(staged.resolve("db/00000"), true);
        this.verify(staged.resolve("raft/00000/snapshot/snapshot_12/data"), true);
        for (String path : List.of("db/00001", "raft/00001/snapshot/snapshot_12/data")) {
            try (ColumnFamilyOptions options = new ColumnFamilyOptions();
                 var before = new GraphIdRewriter.Database(this.source.resolve(path), options, true);
                 var after = new GraphIdRewriter.Database(staged.resolve(path), options, true)) {
                assertEquals(GraphIdRewriter.digest(before), GraphIdRewriter.digest(after));
                assertArrayEquals(Int64Value.of(7).toByteArray(), after.db.get(MetadataKeyHelper.getGraphIDKey(GRAPH)));
            }
        }
    }

    @Test
    public void rejectAnUnaccountedRangeOrOrphanData() throws Exception {
        this.createGroup(1, 0); // Partition zero already covers the entire space.
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("sparse layout"));
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(this.source.resolve("db/00001"), options, false)) {
            db.db.put(db.families.get("g+v"), LEGACY, VALUE);
        }
        failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("Missing owner for a nonempty partition"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void preserveFirstLeaderRecordCreatedAfterSnapshot() throws Exception {
        this.source = this.tmp.newFolder("new-leader").toPath();
        this.createGroup(0, 65535, false);
        this.replaceGroup(9, 1);
        assertThrows(IOException.class, () -> this.run("--stage"));
        this.replaceGroup(1, 1);
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        Path staged = this.source.resolveSibling("new-leader.graphid-1.8");
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var active = new GraphIdRewriter.Database(staged.resolve("db/00000"), options, true);
             var saved = new GraphIdRewriter.Database(staged.resolve("raft/00000/snapshot/snapshot_12/data"),
                                                       options, true)) {
            assertArrayEquals(group(0, 1, 1), active.db.get(MetadataKeyHelper.getShardGroupKey(0)));
            assertNull(saved.db.get(MetadataKeyHelper.getShardGroupKey(0)));
        }
    }

    @Test
    public void keepOneInstalledDbVersionAndRefuseAmbiguity() throws Exception {
        Path db = this.source.resolve("db/00000");
        Path version = Files.move(db, db.resolveSibling("00000_13"));
        assertThrows(IOException.class, () -> this.run("--stage"));
        version = Files.move(version, db.resolveSibling("00000_12"));
        Files.createDirectory(db);
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
        Files.delete(db);
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        this.verify(version, false);
        this.verify(this.output.resolve("db/00000_12"), true);
    }

    @Test
    public void keepLocalCountersAtTheirOriginalBoundaries() throws Exception {
        this.replaceGroup(1, 3);
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        for (Path root : List.of(this.source, this.output)) {
            try (ColumnFamilyOptions options = new ColumnFamilyOptions();
                 var active = new GraphIdRewriter.Database(root.resolve("db/00000"), options, true);
                 var saved = new GraphIdRewriter.Database(root.resolve("raft/00000/snapshot/snapshot_12/data"),
                                                           options, true)) {
                assertArrayEquals(group(0, 1, 3), active.db.get(MetadataKeyHelper.getShardGroupKey(0)));
                assertArrayEquals(group(0, 1, 2), saved.db.get(MetadataKeyHelper.getShardGroupKey(0)));
            }
        }
    }

    @Test
    public void rejectLegacyPrefixInDefaultFamilyBeforeStaging() throws Exception {
        this.source = this.tmp.newFolder("reserved").toPath();
        this.createGroup(0, 0, 65535, true, GraphIdMigrationPlan.LEGACY_ID, LEGACY);
        for (String operation : List.of("--check", "--stage")) {
            IOException error = assertThrows(IOException.class, () -> this.run(operation));
            assertTrue(error.getMessage(), error.getMessage().contains("0xFFFE in the default column family"));
            assertFalse(Files.exists(this.source.resolveSibling("reserved.graphid-1.8")));
        }
        for (String path : List.of("db/00000", "raft/00000/snapshot/snapshot_12/data")) {
            try (ColumnFamilyOptions options = new ColumnFamilyOptions();
                 var db = new GraphIdRewriter.Database(this.source.resolve(path), options, true)) {
                assertArrayEquals(VALUE, db.db.get(LEGACY));
                assertArrayEquals(VALUE, db.db.get(db.families.get("g+v"), LEGACY));
            }
        }
    }

    @Test
    public void rejectShardChangesAndOtherMetadataDrift() throws Exception {
        this.replaceGroup(2, 3);
        assertThrows(IOException.class, () -> this.run("--stage"));
        this.replaceGroup(1, 1);
        assertThrows(IOException.class, () -> this.run("--stage"));
        this.replaceGroup(1, 3);
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(this.source.resolve("db/00000"), options, false)) {
            db.db.delete(METADATA); // Unrelated key in the default CF.
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("Snapshot differs"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void checkAndStage() throws Exception {
        this.run("--check");
        assertFalse(Files.exists(this.output));
        assertFalse(Files.exists(this.snapshot.resolve("data/LOCK")));
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        assertFalse(Files.exists(this.output.resolve("INCOMPLETE")));
        var config = LegacyGraphIdChecker.configuration(Map.of("rocksdb.optimize_mode", false));
        var inspected = LegacyGraphIdChecker.checkOffline(this.output.toString(), config);
        assertEquals(1, inspected.databases());
        assertEquals(1, inspected.snapshots());
        assertTrue(inspected.metadata());
        LegacyGraphIdChecker.checkStore(this.output.toString(), config);
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertThrows(IOException.class, () -> this.run("--check"));
        this.verify(this.source.resolve("db/00000"), false);
        this.verify(this.snapshot.resolve("data"), false);
        assertEquals(PosixFilePermissions.fromString("rwx------"), Files.getPosixFilePermissions(this.output));
        this.verify(this.output.resolve("db/00000"), true);
        this.verify(this.output.resolve("raft/00000/snapshot/snapshot_12/data"), true);
        GraphIdUpgrade.execute(new String[]{"--stage", GRAPH, this.output.toString()});
        assertFalse(Files.exists(this.output.resolveSibling("storage.graphid-1.8.graphid-1.8")));
    }

    private void verify(Path path, boolean converted) throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(path, options, true)) {
            ColumnFamilyHandle cf = db.families.get("g+v");
            byte[] rewritten = LEGACY.clone();
            rewritten[0] = rewritten[1] = 0;
            assertArrayEquals(VALUE, db.db.get(METADATA));
            assertArrayEquals(VALUE, db.db.get(cf, converted ? rewritten : LEGACY));
            assertNull(db.db.get(cf, converted ? LEGACY : rewritten));
            byte[] mapping = db.db.get(MetadataKeyHelper.getGraphIDKey(GRAPH));
            if (converted) {
                assertNotNull(mapping);
                assertEquals(0L, Int64Value.parseFrom(mapping).getValue());
                var manager = new GraphIdManager(null, 0);
                assertArrayEquals(mapping, db.db.get(manager.genCIDSlotKey("@GRAPH_ID@", 0)));
            } else {
                assertNull(mapping);
            }
        }
    }

    @Test
    public void compareRecordsAcrossVotersButEntireLayoutLocally() throws Exception {
        Path active = this.source.resolve("db/00000");
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var peer = new GraphIdRewriter.Database(this.snapshot.resolve("data"), options, true)) {
            try (var db = new GraphIdRewriter.Database(active, options, false);
                 var ignored = db.db.createColumnFamily(new ColumnFamilyDescriptor(new byte[]{'g', '+', 'o', 'e'}))) {
                // Empty, lazy CF found only on the leader in the 34/63 fixture.
            }
            try (var db = new GraphIdRewriter.Database(active, options, false)) {
                assertNotEquals(GraphIdRewriter.digest(peer), GraphIdRewriter.digest(db));
                assertEquals(GraphIdRewriter.digest(peer, 65534), GraphIdRewriter.digest(db, 65534));
                db.db.put(db.families.get("g+oe"), LEGACY, VALUE);
                assertNotEquals(GraphIdRewriter.digest(peer, 65534), GraphIdRewriter.digest(db, 65534));
            }
        }
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectPendingFileDeletionBeforeStaging() throws Exception {
        String active = this.source.resolve("db/00000").toString();
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, this.source.resolve("hgstore-metadata").toString())) {
            db.put(MetadataKeyHelper.getDeletedFileKey(active), active.getBytes(StandardCharsets.UTF_8));
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--check"));
        assertTrue(failure.getMessage().contains("Pending file deletion"));
        // Starting a Store on this root, 1.7 included, can delete the listed paths.
        assertTrue(failure.getMessage().contains("Do not start this Store"));
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));

        // The maintenance host sees a different mount point until cutover.
        Path mounted = Files.move(this.source, this.tmp.newFolder("maintenance").toPath().resolve("storage"));
        assertFalse(Files.exists(Path.of(active)));
        IOException moved = assertThrows(IOException.class, () ->
                GraphIdUpgrade.execute(new String[]{"--stage", GRAPH, mounted.toString()}));
        assertTrue(moved.getMessage().contains("Pending file deletion"));
        assertTrue(moved.getMessage().contains("Do not start this Store"));
        assertFalse(Files.exists(mounted.resolveSibling("storage.graphid-1.8")));
    }

    @Test
    public void rejectWrongStoreLocation() throws Exception {
        try (Options options = new Options();
             RocksDB db = RocksDB.open(options, this.source.resolve("hgstore-metadata").toString())) {
            var data = Metapb.PartitionStore.newBuilder().setPartitionId(1).setStoreLocation("./storage");
            db.put(MetadataKeyHelper.getPartitionStoreKey(0), data.build().toByteArray());
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("partition locations"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void verifySegmentedBoundaryWithoutOpeningTheLogForWrites() throws Exception {
        Path segments = Files.createDirectory(this.source.resolve("raft/00000/log/segments"));
        Path path = segments.resolve("0000000000000000000.s");
        byte[] magic = SegmentFile.RECORD_MAGIC_BYTES;
        byte[] pointer = ByteBuffer.allocate(16).put(magic).putShort((short) 0).putLong(9)
                                   .putInt(SegmentFile.HEADER_SIZE).array();
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            log.db.put(key(12), pointer);
        }
        assertThrows(IOException.class, () -> this.run("--stage"));
        LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_DATA);
        entry.setId(new LogId(12, 1));
        entry.setData(ByteBuffer.allocate(8192));
        byte[] bytes = V2Encoder.INSTANCE.encode(entry);
        ByteBuffer segment = ByteBuffer.allocate(SegmentFile.HEADER_SIZE + magic.length + Integer.BYTES + bytes.length)
                                       .putShort((short) 0x2020).putLong(9).putLong(0).put(magic);
        Files.write(path, segment.putInt(Integer.MAX_VALUE).array());
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
        segment.position(SegmentFile.HEADER_SIZE + magic.length);
        Files.write(path, segment.putInt(bytes.length).put(bytes).array());
        this.run("--check");
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        assertArrayEquals(segment.array(), Files.readAllBytes(path));
        assertArrayEquals(segment.array(), Files.readAllBytes(this.output.resolve(this.source.relativize(path))));
    }

    @Test
    public void rejectUnverifiableSnapshotBoundaryBeforeStaging() throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            log.db.put(key(12), new byte[16]);
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("Keep the stopped copy"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectSnapshotWithConflictingLogTerm() throws Exception {
        // The installed checkpoint is at index 12, term 1. A current term of
        // 2 alone cannot establish the term of the entry at that boundary.
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_DATA);
            entry.setId(new LogId(12, 2));
            log.db.put(key(12), V2Encoder.INSTANCE.encode(entry));
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("Snapshot boundary"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectConflictingRaftConfiguration() throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_CONFIGURATION);
            entry.setId(new LogId(13, 2));
            entry.setPeers(List.of(PeerId.parsePeer("127.0.0.2:8510")));
            log.db.put(log.families.get("Configuration"), key(13), V2Encoder.INSTANCE.encode(entry));
        }
        IOException conflict = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(conflict.getMessage().contains("Conflicting Raft configuration"));
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            log.db.delete(log.families.get("Configuration"), key(13));
        }
        IOException missing = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(missing.getMessage().contains("Log tail"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void verifyLatestConfigurationAtSnapshot() throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            var family = log.families.get("Configuration");
            log.db.delete(key(13));
            log.db.delete(family, key(13));
            LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_CONFIGURATION);
            entry.setId(new LogId(11, 1));
            entry.setPeers(List.of(PeerId.parsePeer("127.0.0.2:8510")));
            log.db.put(family, key(11), V2Encoder.INSTANCE.encode(entry));
            log.db.put(key(11), V2Encoder.INSTANCE.encode(entry));
            LogEntry data = new LogEntry(EntryType.ENTRY_TYPE_DATA);
            data.setId(new LogId(12, 1));
            log.db.put(key(12), V2Encoder.INSTANCE.encode(data));
        }
        IOException conflict = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(conflict.getMessage().contains("Retained Raft configuration"));
        assertFalse(Files.exists(this.output));

        // An older membership is harmless once superseded at the boundary.
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_CONFIGURATION);
            entry.setId(new LogId(12, 1));
            entry.setPeers(List.of(PeerId.parsePeer(VOTER)));
            log.db.put(log.families.get("Configuration"), key(12), V2Encoder.INSTANCE.encode(entry));
            log.db.put(key(12), V2Encoder.INSTANCE.encode(entry));
        }
        this.run("--check");
    }

    @Test
    public void rejectBoundaryConfigurationMissingFromFamily() throws Exception {
        // JRaft loads the startup voters from the Configuration family, but
        // replicates a retained entry to a lagging peer from the default family.
        for (String voter : List.of("127.0.0.2:8510", VOTER)) {
            try (ColumnFamilyOptions options = new ColumnFamilyOptions();
                 var log = this.log(options)) {
                LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_CONFIGURATION);
                entry.setId(new LogId(12, 1));
                entry.setPeers(List.of(PeerId.parsePeer(voter)));
                log.db.put(key(12), V2Encoder.INSTANCE.encode(entry));
            }
            for (String operation : List.of("--check", "--stage")) {
                IOException missing = assertThrows(voter, IOException.class, () -> this.run(operation));
                assertTrue(missing.getMessage().contains("Snapshot boundary configuration"));
                assertFalse(Files.exists(this.output));
            }
        }
    }

    @Test
    public void acceptInstalledSnapshotWithoutRetainedLog() throws Exception {
        // A lagging replica that installed the snapshot drops the whole log
        // prefix, including the boundary entry. Only the first index remains.
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            var family = log.families.get("Configuration");
            log.db.delete(key(13));
            log.db.delete(family, key(13));
            log.db.put(family, "meta/firstLogIndex".getBytes(StandardCharsets.UTF_8), key(13));
        }
        this.run("--check");
    }

    @Test
    public void rejectLogGapAfterSnapshot() throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            log.db.put(log.families.get("Configuration"), "meta/firstLogIndex".getBytes(StandardCharsets.UTF_8),
                       key(14));
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("first log index"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectUnreachableRowsEvenWithoutLegacyKeys() throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(this.source.resolve("db/00000"), options, false)) {
            var vertices = db.families.get("g+v");
            db.db.delete(vertices, LEGACY);
            db.db.put(vertices, new byte[]{0, 7, 1, 2, 3}, VALUE);
            db.db.put(MetadataKeyHelper.getGraphIDKey(GRAPH), Int64Value.of(0).toByteArray());
            db.db.put(GraphIdRewriter.slotKey(0), Int64Value.of(0).toByteArray());
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--check"));
        assertTrue(failure.getMessage().contains("Mixed prefixes"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectVoteOlderThanLog() throws Exception {
        persistVote(this.source.resolve("raft/00000"), 1);
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectMixedPrefixesAndPriorAllocation() throws Exception {
        Path active = this.source.resolve("db/00000");
        byte[] current = {0, 0, 1, 2, 3};
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(active, options, false)) {
            db.db.put(db.families.get("g+v"), current, VALUE);
        }
        IOException mixed = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(mixed.getMessage().contains("Mixed prefixes"));
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(active, options, false)) {
            db.db.delete(db.families.get("g+v"), current);
            db.db.put(MetadataKeyHelper.getGraphIDKey(GRAPH), Int64Value.of(0).toByteArray());
        }
        IOException mapped = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(mapped.getMessage().contains("prior GraphID allocation"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectSystemGraphSharingAnUnmappedPartition() throws Exception {
        String other = "DEFAULT/~sys_graph/g";
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(this.source.resolve("db/00000"), options, false)) {
            var system = Metapb.Partition.newBuilder().setGraphName(other).setId(0).setEndKey(65535);
            db.db.put(MetadataKeyHelper.getPartitionKey(other, 0), system.build().toByteArray());
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains(
                "Requested owner registration for partition 0 is present, partition records: 2 in "));
        assertFalse(failure.getMessage().contains(other));
        assertFalse(failure.getMessage().contains(GRAPH));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectDataAfterSnapshot() throws Exception {
        append(this.source.resolve("raft/00000"), EntryType.ENTRY_TYPE_DATA, List.of(VOTER));
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.toString(), failure.getMessage().contains("Log tail"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void keepPendingDeletionArtifactsOnTheColdSource() throws Exception {
        Path pending = this.source.resolve("db/00000/000123.sst.trash");
        Files.write(pending, VALUE);
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.getMessage().contains("Pending RocksDB cleanup"));
        assertArrayEquals(VALUE, Files.readAllBytes(pending));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectUnregisteredOwner() throws Exception {
        String requested = "DEFAULT/else/g";
        IOException failure = assertThrows(IOException.class, () -> GraphIdUpgrade.execute(
                new String[]{"--stage", requested, this.source.toString()}));
        assertTrue(failure.getMessage().contains(
                "Requested owner registration for partition 0 is absent, partition records: 1 in "));
        assertFalse(failure.getMessage().contains(requested));
        assertFalse(failure.getMessage().contains(GRAPH));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectOwnerRegisteredForDifferentPartition() throws Exception {
        Path active = this.source.resolve("db/00000");
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var db = new GraphIdRewriter.Database(active, options, false)) {
            byte[] expected = MetadataKeyHelper.getPartitionKey(GRAPH, 0);
            var misplaced = Metapb.Partition.parseFrom(db.db.get(expected)).toBuilder().setId(1).build();
            db.db.delete(expected);
            db.db.put(MetadataKeyHelper.getPartitionKey(GRAPH, 1), misplaced.toByteArray());
        }
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
        assertEquals("Requested owner registration for partition 0 is absent, partition records: 1 in " +
                     active, failure.getMessage());
    }

    @Test
    public void rejectMissingFile() throws Exception {
        Files.delete(this.snapshot.resolve("data/CURRENT"));
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
    }
}
