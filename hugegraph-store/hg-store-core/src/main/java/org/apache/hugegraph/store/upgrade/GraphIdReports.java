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
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Placement;
import org.apache.hugegraph.store.upgrade.GraphIdPlan.Store;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.Database;
import org.apache.hugegraph.store.upgrade.GraphIdRewriter.SourceLock;
import org.apache.tinkerpop.shaded.jackson.core.JsonParser;
import org.apache.tinkerpop.shaded.jackson.databind.DeserializationFeature;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.RocksIterator;

/** Offline files exchanged by the operator. A receipt binds a Store to one exact plan, not to a path. */
final class GraphIdReports {

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);

    private GraphIdReports() {
    }

    record Receipt(String planHash, long storeId, String metadata) {
    }

    record CheckedPlan(GraphIdPlan plan, String hash) {

        void verifyReceipts(List<Path> files) throws IOException {
            Map<Long, String> pending = new TreeMap<>();
            this.plan.stores().forEach(s -> pending.put(s.id(), s.metadata()));
            for (Path file : files) {
                var receipt = read(file, Receipt.class);
                require(this.hash.equals(receipt.planHash()), "Receipt for another plan: " + file);
                require(pending.remove(receipt.storeId(), receipt.metadata()),
                        "Duplicate, mismatched or unknown Store receipt: " + file);
            }
            require(pending.isEmpty(), "Missing staged Store receipts: " + pending.keySet());
        }
    }

    static CheckedPlan load(String owner, Path path) throws Exception {
        byte[] bytes = contents(path);
        var plan = JSON.readValue(bytes, GraphIdPlan.class);
        require(owner.equals(plan.owner()) && plan.verify(), "Wrong plan owner or no legacy rows");
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        System.out.printf("Plan %s, %d Stores, SHA-256 %s%n", plan.attempt(), plan.stores().size(), hash);
        return new CheckedPlan(plan, hash);
    }

    static <T> T read(Path path, Class<T> type) throws IOException {
        return JSON.readValue(contents(path), type);
    }

    private static byte[] contents(Path path) throws IOException {
        require(Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && Files.size(path) <= (64L << 20),
                "Expected a regular report up to 64 MiB: " + path);
        return Files.readAllBytes(path);
    }

    static Path destination(Path path, Path source) throws IOException {
        Path parent = path.toAbsolutePath().getParent().toRealPath();
        require(!parent.startsWith(source) && !Files.exists(path, LinkOption.NOFOLLOW_LINKS),
                "Use a new report file outside the Store: " + path);
        return parent.resolve(path.getFileName());
    }

    static void write(Path path, Object report) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(report);
        require(bytes.length <= (64L << 20), "Report exceeds 64 MiB");
        Files.write(path, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }

    static GraphIdPlan plan(String owner, List<Store> stores, List<Path> pd, ColumnFamilyOptions options)
            throws Exception {
        Map<Integer, Placement> layout = Map.of();
        var seen = new HashSet<Path>();
        for (Path path : pd) {
            Path db = path.toRealPath();
            require(seen.add(db), "Duplicate PD metadata directory " + db);
            var next = pdLayout(owner, db, options);
            require(layout.isEmpty() || layout.equals(next), "PD copies disagree on partition placement: " + db);
            layout = next;
        }
        return new GraphIdPlan(UUID.randomUUID().toString(), owner, stores, layout);
    }

    // PD identifies current placement, never who wrote the old keys. Only inspect a cold copy.
    private static Map<Integer, Placement> pdLayout(String owner, Path path, ColumnFamilyOptions options)
            throws Exception {
        byte[] prefix = MetadataKeyHelper.getPartitionPrefix(owner);
        Map<Integer, Placement> result = new TreeMap<>();
        try (SourceLock ignored = new SourceLock(path);
             Database db = new Database(path, options, true);
             RocksIterator iterator = db.db.newIterator()) {
            for (iterator.seek(prefix); iterator.isValid(); iterator.next()) {
                GraphIdRewriter.checkInterrupted();
                byte[] key = iterator.key();
                if (key.length < prefix.length || !Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length)) {
                    break;
                }
                var part = Metapb.Partition.parseFrom(iterator.value());
                int id = part.getId();
                require(Arrays.equals(key, MetadataKeyHelper.getPartitionKey(owner, id)) &&
                        owner.equals(part.getGraphName()) && part.getState() == Metapb.PartitionState.PState_Normal,
                        "Unexpected PD partition " + id + " in " + path);
                var group = Metapb.ShardGroup.parseFrom(get(db, MetadataKeyHelper.getShardGroupKey(id), path));
                Map<Long, String> members = new TreeMap<>();
                for (long storeId : GraphIdPlan.members(id, group)) {
                    var store = Metapb.Store.parseFrom(get(db, MetadataKeyHelper.getStoreInfoKey(storeId), path));
                    require(store.getId() == storeId && !store.getRaftAddress().isBlank(),
                            "Invalid PD Store " + storeId + " in " + path);
                    members.put(storeId, store.getRaftAddress());
                }
                result.put(id, new Placement(part.getStartKey(), part.getEndKey(), members));
            }
            iterator.status();
        }
        require(!result.isEmpty(), "Missing PD partitions for " + owner + " in " + path);
        return result;
    }

    private static byte[] get(Database db, byte[] key, Path path) throws Exception {
        byte[] value = db.db.get(key);
        require(value != null, "Incomplete PD metadata in " + path);
        return value;
    }
}
