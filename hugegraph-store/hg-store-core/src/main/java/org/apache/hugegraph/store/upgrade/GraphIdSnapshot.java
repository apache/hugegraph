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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.apache.hugegraph.store.snapshot.SnapshotHandler;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.Database;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.RocksIterator;

import com.alipay.sofa.jraft.entity.EnumOutter.EntryType;
import com.alipay.sofa.jraft.entity.LocalFileMetaOutter.LocalFileMeta;
import com.alipay.sofa.jraft.entity.LocalStorageOutter.StablePBMeta;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.entity.codec.v2.V2Decoder;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.storage.io.ProtoBufFile;
import com.alipay.sofa.jraft.storage.snapshot.local.LocalSnapshotMetaTable;
import com.alipay.sofa.jraft.util.Bits;

/**
 * One frozen, installed snapshot. Its payload must already equal the live DB.
 * Never assign the state at a later index to an earlier snapshot.
 */
final class GraphIdSnapshot {

    private static final String META = "__raft_snapshot_meta";
    private static final String CONFIGURATION = "Configuration";
    private static final byte[] FIRST_INDEX = "meta/firstLogIndex".getBytes(StandardCharsets.UTF_8);
    private static final String LOCAL_MARKER = "should_not_load";

    private GraphIdSnapshot() {
    }

    static SnapshotMeta inspect(Path raft, ColumnFamilyOptions options,
                                String expectedDigest) throws Exception {
        Path snapshot;
        try (var list = Files.list(raft.resolve("snapshot"))) {
            var snapshots = list.toList();
            require(snapshots.size() == 1, "Need exactly one completed snapshot", raft);
            snapshot = snapshots.get(0);
        }
        LocalSnapshotMetaTable table = load(snapshot);
        SnapshotMeta meta = table.getMeta();
        require(meta.getPeersCount() > 0 && meta.getLearnersCount() == 0 &&
                meta.getOldPeersCount() == 0 && meta.getOldLearnersCount() == 0,
                "Unsupported membership change or learner", snapshot);
        try (Database db = new Database(snapshot.resolve("data"), options, true)) {
            require(expectedDigest.equals(GraphIdRewriter.digest(db)),
                    "Snapshot differs from active DB. Quiesce 1.7 and snapshot again", snapshot);
        }
        StablePBMeta stable = new ProtoBufFile(raft.resolve("meta/raft_meta").toString()).load();
        require(stable != null && stable.getTerm() >= meta.getLastIncludedTerm() &&
                PeerId.parsePeer(stable.getVotedfor()) != null, "Invalid persistent Raft vote or term", raft);
        Path log = raft.resolve("log");
        try (var lock = new GraphIdRewriter.SourceLock(log);
             Database db = new Database(log, options, true);
             RocksIterator it = db.db.newIterator()) {
            // Elections during a coordinated shutdown can append the unchanged
            // configuration. Only accept that suffix, never assume a data
            // operation (in particular a MERGE) is safe to apply twice.
            long index = meta.getLastIncludedIndex();
            long term = meta.getLastIncludedTerm();
            checkConfiguration(db, log, index);
            it.seekToLast();
            if (it.isValid()) {
                require(it.key().length == Long.BYTES && Bits.getLong(it.key(), 0) >= index,
                        "Log ends before snapshot", log);
            }
            it.status();
            byte[] start = new byte[Long.BYTES];
            Bits.putLong(start, 0, index);
            byte[] boundary = db.db.get(start);
            if (boundary != null) {
                var anchor = V2Decoder.INSTANCE.decode(boundary);
                require(anchor != null && anchor.getId().getIndex() == index && anchor.getId().getTerm() == term,
                        "Snapshot boundary does not match the retained log", log);
            }
            Bits.putLong(start, 0, index + 1);
            for (it.seek(start); it.isValid(); it.next()) {
                byte[] raw = it.value();
                var entry = V2Decoder.INSTANCE.decode(raw);
                index++;
                require(it.key().length == Long.BYTES && Bits.getLong(it.key(), 0) == index &&
                        entry != null && entry.getId().getIndex() == index &&
                        entry.getId().getTerm() >= term && entry.getId().getTerm() <= stable.getTerm() &&
                        entry.getType() == EntryType.ENTRY_TYPE_CONFIGURATION &&
                        Arrays.equals(raw, db.db.get(db.families.get(CONFIGURATION), it.key())) &&
                        entry.getOldPeers() == null && entry.getLearners() == null &&
                        entry.getOldLearners() == null && entry.getPeers() != null &&
                        entry.getPeers().stream().map(Object::toString).toList().equals(meta.getPeersList()),
                        "Log tail needs replay and a fresh snapshot on 1.7", log);
                term = entry.getId().getTerm();
            }
            it.status();
        }
        return meta;
    }

    // JRaft initializes its configuration manager from a separate column
    // family. A valid default log alone does not establish the startup voters.
    private static void checkConfiguration(Database db, Path log, long snapshot) throws Exception {
        var family = db.families.get(CONFIGURATION);
        require(family != null, "Missing Raft configuration", log);
        try (RocksIterator it = db.db.newIterator(family)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                byte[] key = it.key();
                byte[] value = it.value();
                if (Arrays.equals(key, FIRST_INDEX)) {
                    require(value.length == Long.BYTES && Bits.getLong(value, 0) > 0 &&
                            Bits.getLong(value, 0) <= snapshot + 1, "Invalid first log index", log);
                    continue;
                }
                var entry = V2Decoder.INSTANCE.decode(value);
                require(key.length == Long.BYTES && entry != null &&
                        entry.getType() == EntryType.ENTRY_TYPE_CONFIGURATION &&
                        entry.getId().getIndex() == Bits.getLong(key, 0) &&
                        Arrays.equals(value, db.db.get(key)), "Conflicting Raft configuration", log);
            }
            it.status();
        }
    }

    static Set<String> voters(SnapshotMeta meta) throws IOException {
        Set<String> result = new HashSet<>();
        for (String name : meta.getPeersList()) {
            PeerId peer = PeerId.parsePeer(name);
            if (peer == null || peer.getIdx() != 0 || !result.add(peer.getEndpoint().toString())) {
                throw new IOException("Unsupported or duplicate Raft peer " + name);
            }
        }
        return result;
    }

    static void write(Path input, Path raft, SnapshotMeta original,
                      GraphIdRewriter.Result converted, ColumnFamilyOptions options) throws Exception {
        String name = "snapshot_" + original.getLastIncludedIndex();
        Path staged = Files.createDirectories(raft.resolve("snapshot").resolve(name));
        Path data = staged.resolve("data");
        try (Database db = new Database(converted.database(), options, false);
             Checkpoint checkpoint = Checkpoint.create(db.db)) {
            checkpoint.createCheckpoint(data.toString());
        }
        LocalSnapshotMetaTable table = new LocalSnapshotMetaTable(new RaftOptions());
        table.setMeta(original);
        try (var files = Files.list(data)) {
            for (Path file : files.toList()) {
                require(table.addFile("data/" + file.getFileName(), fileMeta(file)),
                        "Failed to add checkpoint file", file);
            }
        }
        require(table.saveToFile(staged.resolve(META).toString()), "Writing snapshot failed", staged);
        // Local restart may skip loading the DB. A remote peer must install it.
        Files.copy(input.resolve("snapshot").resolve(name).resolve(LOCAL_MARKER),
                   staged.resolve(LOCAL_MARKER));
        require(original.equals(inspect(raft, options, converted.targetDigest())),
                "Snapshot metadata changed", staged);
    }

    private static LocalSnapshotMetaTable load(Path snapshot) throws Exception {
        LocalSnapshotMetaTable table = new LocalSnapshotMetaTable(new RaftOptions());
        require(Files.isRegularFile(snapshot.resolve(LOCAL_MARKER)) &&
                table.loadFromFile(snapshot.resolve(META).toString()) && table.hasMeta(),
                "Missing installed snapshot or local marker", snapshot);
        SnapshotMeta meta = table.getMeta();
        require(meta.getLastIncludedTerm() > 0 && meta.getLastIncludedIndex() > 0 &&
                snapshot.getFileName().toString().equals("snapshot_" + meta.getLastIncludedIndex()),
                "Invalid snapshot boundary", snapshot);
        Set<String> names = new HashSet<>();
        try (var files = Files.list(snapshot.resolve("data"))) {
            for (Path file : files.toList()) {
                String name = "data/" + file.getFileName();
                require(fileMeta(file).equals(table.getFileMeta(name)), "File metadata mismatch", file);
                names.add(name);
            }
        }
        require(names.equals(table.listFiles()), "Incomplete snapshot file list", snapshot);
        return table;
    }

    private static LocalFileMeta fileMeta(Path file) throws IOException {
        require(Files.isRegularFile(file), "Expected a regular file", file);
        String path = file.toString();
        if (path.endsWith(".sst") || path.endsWith(".log")) {
            String checksum = SnapshotHandler.calculateChecksum(path);
            require(!checksum.isEmpty(), "Cannot checksum file", file);
            return LocalFileMeta.newBuilder().setChecksum(checksum).build();
        }
        return LocalFileMeta.getDefaultInstance();
    }

    private static void require(boolean condition, String reason, Path file) throws IOException {
        if (!condition) {
            throw new IOException(reason + " [" + file + "]");
        }
    }
}
