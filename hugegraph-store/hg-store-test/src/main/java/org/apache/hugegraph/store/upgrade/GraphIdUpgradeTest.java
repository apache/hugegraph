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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.snapshot.SnapshotHandler;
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
import com.alipay.sofa.jraft.storage.snapshot.local.LocalSnapshotMetaTable;
import com.alipay.sofa.jraft.util.Bits;
import com.google.protobuf.Int64Value;

public class GraphIdUpgradeTest {

    private static final String GRAPH = "DEFAULT/test/g";
    private static final String VOTER = "127.0.0.1:8510";
    private static final byte[] LEGACY = {-1, -2, 0, -1, 0, -2, -1};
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
        Path active = Files.createDirectories(this.source.resolve("db/00000"));
        Path raft = Files.createDirectories(this.source.resolve("raft/00000"));
        Files.createDirectory(raft.resolve("meta"));
        this.persistVote(2);
        this.snapshot = Files.createDirectories(raft.resolve("snapshot/snapshot_12"));

        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB metadata = RocksDB.open(options, this.source.resolve("hgstore-metadata").toString());
             RocksDB db = RocksDB.open(options, active.toString());
             ColumnFamilyOptions cf = new ColumnFamilyOptions();
             ColumnFamilyHandle table = db.createColumnFamily(
                     new ColumnFamilyDescriptor(new byte[]{'g', '+', 'v'}, cf));
             FlushOptions flush = new FlushOptions().setWaitForFlush(true);
             Checkpoint checkpoint = Checkpoint.create(db)) {
            var store = Metapb.Store.newBuilder().setDataVersion(1).setId(1).setRaftAddress(VOTER);
            var data = Metapb.PartitionStore.newBuilder().setStoreLocation("./storage");
            var log = Metapb.PartitionRaft.newBuilder().setRaftLocation("./storage");
            metadata.put(MetadataKeyHelper.getStoreKey(), store.build().toByteArray());
            metadata.put(MetadataKeyHelper.getPartitionStoreKey(0), data.build().toByteArray());
            metadata.put(MetadataKeyHelper.getPartitionRaftKey(0), log.build().toByteArray());
            var partition = Metapb.Partition.newBuilder().setGraphName(GRAPH).setEndKey(65535)
                                            .setState(Metapb.PartitionState.PState_Normal).build();
            db.put(MetadataKeyHelper.getPartitionKey(GRAPH, 0), partition.toByteArray());
            db.put(LEGACY, VALUE); // Same bytes in the default CF are opaque metadata.
            db.put(table, LEGACY, VALUE);
            db.flush(flush, table);
            db.flush(flush);
            checkpoint.createCheckpoint(this.snapshot.resolve("data").toString());
        }
        LocalSnapshotMetaTable files = new LocalSnapshotMetaTable(new RaftOptions());
        files.setMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(12).setLastIncludedTerm(1)
                                  .addPeers(VOTER).build());
        try (var paths = Files.list(this.snapshot.resolve("data"))) {
            for (Path file : paths.toList()) {
                var meta = LocalFileMeta.newBuilder();
                String checksum = SnapshotHandler.calculateChecksum(file.toString());
                if (!checksum.isEmpty()) {
                    meta.setChecksum(checksum);
                }
                assertTrue(files.addFile("data/" + file.getFileName(), meta.build()));
            }
        }
        assertTrue(files.saveToFile(this.snapshot.resolve("__raft_snapshot_meta").toString()));
        Files.createFile(this.snapshot.resolve("should_not_load"));
        try (Options options = new Options().setCreateIfMissing(true);
             RocksDB log = RocksDB.open(options, raft.resolve("log").toString());
             ColumnFamilyHandle configuration = log.createColumnFamily(
                     new ColumnFamilyDescriptor("Configuration".getBytes(StandardCharsets.UTF_8)))) {
            assertArrayEquals("Configuration".getBytes(StandardCharsets.UTF_8), configuration.getName());
        }
        this.append(EntryType.ENTRY_TYPE_CONFIGURATION);
    }

    private void persistVote(long term) throws IOException {
        var vote = new ProtoBufFile(this.source.resolve("raft/00000/meta/raft_meta").toString());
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

    private void append(EntryType type) throws Exception {
        try (ColumnFamilyOptions options = new ColumnFamilyOptions();
             var log = this.log(options)) {
            LogEntry entry = new LogEntry(type);
            entry.setId(new LogId(13, 2));
            if (type == EntryType.ENTRY_TYPE_CONFIGURATION) {
                entry.setPeers(List.of(PeerId.parsePeer(VOTER)));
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

    @Test
    public void checkAndStage() throws Exception {
        this.run("--check");
        assertFalse(Files.exists(this.output));
        assertFalse(Files.exists(this.snapshot.resolve("data/LOCK")));
        Assume.assumeTrue(System.getProperty("os.name").equals("Linux"));
        this.run("--stage");
        assertFalse(Files.exists(this.output.resolve("INCOMPLETE")));
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertThrows(IOException.class, () -> this.run("--check"));
        this.verify(this.source.resolve("db/00000"), false);
        this.verify(this.snapshot.resolve("data"), false);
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
            assertArrayEquals(VALUE, db.db.get(LEGACY));
            assertArrayEquals(VALUE, db.db.get(cf, converted ? rewritten : LEGACY));
            assertNull(db.db.get(cf, converted ? LEGACY : rewritten));
            byte[] mapping = db.db.get(MetadataKeyHelper.getGraphIDKey(GRAPH));
            if (converted) {
                assertNotNull(mapping);
                assertEquals(0L, Int64Value.parseFrom(mapping).getValue());
                assertArrayEquals(mapping, db.db.get(GraphIdRewriter.slotKey(0)));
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
        this.persistVote(1);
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
    public void rejectDataAfterSnapshot() throws Exception {
        this.append(EntryType.ENTRY_TYPE_DATA);
        IOException failure = assertThrows(IOException.class, () -> this.run("--stage"));
        assertTrue(failure.toString(), failure.getMessage().contains("Log tail"));
        assertFalse(Files.exists(this.output));
    }

    @Test
    public void rejectMissingFileAndUnprovenOwner() throws Exception {
        assertThrows(IOException.class, () -> GraphIdUpgrade.execute(
                new String[]{"--stage", "DEFAULT/else/g", this.source.toString()}));
        Files.delete(this.snapshot.resolve("data/CURRENT"));
        assertThrows(IOException.class, () -> this.run("--stage"));
        assertFalse(Files.exists(this.output));
    }
}
