/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.store.core.store.meta;

import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.core.State;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.rocksdb.access.RocksDBFactory;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class PartitionEngineLifecycleTest {

    private static final byte[] KEY = {1, 2};
    private static final byte[] VALUE = {3, 4};

    @ClassRule
    public static TemporaryFolder storage = new TemporaryFolder();

    private static HgStoreEngine store;

    @BeforeClass
    public static void startStore() throws IOException {
        store = IsolatedStoreEngine.start(storage, 6);
    }

    @AfterClass
    public static void stopStore() throws IOException {
        if (store != null) {
            IsolatedStoreEngine.stop(store);
        }
    }

    @Test(timeout = 20000)
    public void connectsToLostPeerMuchFasterThanElectionsAreSpread() throws Exception {
        var options = create("engine-leader", 0).getRaftNode().getOptions();

        // While a candidate waits for a lost peer, the other living peer must not start its own
        // election, otherwise both vote for themselves and neither becomes the leader
        int connect = options.getRpcConnectTimeoutMs();
        int spread = options.getRaftOptions().getMaxElectionDelayMs();
        assertTrue(connect + " ms to connect, elections spread over " + spread + " ms",
                   connect * 5 <= spread);
    }

    @Test(timeout = 20000)
    public void reportsElectedLeaderAndItsLiveStore() throws Exception {
        int group = 0;
        String graph = "engine-leader";
        PartitionEngine engine = create(graph, group);

        assertEquals(group, engine.getGroupId().intValue());
        assertNotNull(engine.getRaftNode());
        assertTrue(engine.hasPartition(graph));
        assertEquals(Set.of(graph), engine.getPartitions().keySet());
        assertEquals(group, engine.getPartition(graph).getId());
        assertTrue(engine.isLeader());
        assertEquals(engine.getOptions().getRaftAddress(), engine.getLeader().toString());
        await(() -> engine.getLeaderTerm() > 0, "state machine did not observe leader election");

        long localStore = store.getPartitionManager().getStore().getId();
        var peers = engine.getAlivePeers();
        assertEquals(Set.of(localStore), peers.keySet());
        assertEquals(engine.getLeader(), peers.get(localStore).getEndpoint());
        assertEquals(List.of(Metapb.Shard.newBuilder().setStoreId(localStore)
                                         .setRole(Metapb.ShardRole.Leader).build()),
                     engine.getShardGroup().getMetaPbShard());

        var reportedStore = store.getHgCmdClient().getStoreInfo(engine.getLeader().toString());
        assertNotNull(reportedStore);
        assertEquals(localStore, reportedStore.getId());
        assertEquals(engine.getOptions().getRaftAddress(), reportedStore.getRaftAddress());
    }

    @Test(timeout = 20000)
    public void advancesCommitIndexAndPersistsAppliedPartitionRange() throws Exception {
        int group = 1;
        String graph = "engine-commit";
        PartitionManager manager = store.getPartitionManager();
        PartitionEngine engine = create(graph, group);
        long before = engine.getCommittedIndex();

        var partition = engine.getPartition(graph).getProtoObj();
        int start = Math.toIntExact(partition.getStartKey()) + 5;
        int end = Math.toIntExact(partition.getEndKey()) - 5;
        var response = manager.updateRange(partition, start, end);
        assertTrue(response.getStatus().toString(), response.getStatus().isOK());
        await(() -> engine.getCommittedIndex() > before, "Raft commit index did not advance");

        var cached = engine.getPartition(graph).getProtoObj();
        var key = MetadataKeyHelper.getPartitionKey(graph, group);
        var persisted = manager.getWrapper().get(group, key, Metapb.Partition.parser());
        assertEquals(start, cached.getStartKey());
        assertEquals(end, cached.getEndKey());
        assertEquals(cached, persisted);
    }

    @Test(timeout = 20000)
    public void removesOneGraphWithoutClosingTheSharedRaftGroup() throws Exception {
        int group = 2;
        String leaving = "engine-leaving";
        String remaining = "engine-remaining";
        PartitionEngine engine = create(leaving, group);
        assertSame(engine, create(remaining, group));
        assertEquals(Set.of(leaving, remaining), engine.getPartitions().keySet());

        int code = (int) engine.getPartition(remaining).getStartKey() + 1;
        var handler = (BusinessHandlerImpl) store.getBusinessHandler();
        handler.createTable(leaving, group, VERTEX_TABLE);
        handler.createTable(remaining, group, VERTEX_TABLE);
        for (String graph : Set.of(leaving, remaining)) {
            handler.txBuilder(graph, group).put(code, VERTEX_TABLE, KEY, VALUE).build().commit();
        }
        byte[] leavingKey = handler.getKeyCreator().getKey(group, leaving, code, KEY);
        byte[] remainingKey = handler.getKeyCreator().getKey(group, remaining, code, KEY);

        store.deletePartition(group, leaving);

        assertFalse(engine.hasPartition(leaving));
        assertTrue(engine.hasPartition(remaining));
        assertSame(engine, store.getPartitionEngine(group));
        assertTrue(engine.isLeader());
        try (RocksDBSession session = handler.getSession(group)) {
            assertNull(session.sessionOp().get(VERTEX_TABLE, leavingKey));
            assertArrayEquals(VALUE, session.sessionOp().get(VERTEX_TABLE, remainingKey));
        }
    }

    @Test(timeout = 20000)
    public void destroysTheGroupAndItsStorageWhenItsLastGraphIsRemoved() throws Exception {
        int group = 3;
        String graph = "engine-destroy";
        PartitionEngine engine = create(graph, group);
        var handler = (BusinessHandlerImpl) store.getBusinessHandler();
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 1;
        handler.createTable(graph, group, VERTEX_TABLE);
        handler.txBuilder(graph, group).put(code, VERTEX_TABLE, KEY, VALUE).build().commit();

        Path raftPath = Path.of(engine.getOptions().getRaftDataPath());
        Path snapshotPath = Path.of(engine.getOptions().getRaftSnapShotPath());
        assertTrue(Files.isDirectory(raftPath));
        String dbName;
        String dbPath;
        byte[] storedKey = handler.getKeyCreator().getKey(group, graph, code, KEY);
        handler.closeDB(group);
        try (RocksDBSession session = handler.getSession(group)) {
            dbPath = session.getDbPath();
            dbName = session.getGraphName();
            assertArrayEquals(VALUE, session.sessionOp().get(VERTEX_TABLE, storedKey));
        }
        assertTrue(Files.isDirectory(Path.of(dbPath)));
        var metadata = store.getPartitionManager().getStoreMetadata();
        assertNotNull(metadata.getPartitionStore(group));

        var node = engine.getRaftNode();
        long before = node.getLastAppliedLogIndex();
        engine.addBlankRaftTask();
        await(() -> node.getLastAppliedLogIndex() > before, "Raft snapshot entry was not applied");
        CompletableFuture<Status> saved = new CompletableFuture<>();
        node.snapshot(saved::complete);
        Status status = saved.get(5, TimeUnit.SECONDS);
        assertTrue(status.toString(), status.isOk());
        try (var snapshots = Files.list(snapshotPath.resolve("snapshot"))) {
            assertTrue("Raft did not persist a snapshot",
                       snapshots.anyMatch(path -> Files.isDirectory(path) &&
                                                  path.getFileName().toString().startsWith("snapshot_")));
        }

        store.destroyPartitionEngine(group, List.of(graph));

        assertNull(store.getPartitionEngine(group));
        assertFalse(engine.hasPartition(graph));
        assertNull(metadata.getPartitionStore(group));
        assertEquals(State.STATE_SHUTDOWN, node.getNodeState());
        assertFalse(Files.exists(raftPath));
        assertFalse(Files.exists(snapshotPath));
        RocksDBFactory factory = RocksDBFactory.getInstance();
        assertFalse(factory.getGraphNames().contains(dbName));
        assertTrue(factory.findPathInRemovedList(dbPath) || Files.notExists(Path.of(dbPath)));

        // Repeated retirement must leave the group's cleared registrations unchanged.
        store.destroyPartitionEngine(group, List.of(graph));
        assertNull(store.getPartitionEngine(group));
        assertNull(metadata.getPartitionStore(group));
    }

    @Test(timeout = 20000)
    public void restoresBothGraphsWithoutChangingTheNeighboringPartition() throws Exception {
        int group = 4;
        int neighborGroup = 5;
        String first = "checkpoint-first";
        String second = "checkpoint-second";
        PartitionEngine engine = create(first, group);
        assertSame(engine, create(second, group));
        PartitionEngine neighbor = create(first, neighborGroup);
        var handler = store.getBusinessHandler();
        int code = Math.toIntExact(engine.getPartition(first).getStartKey()) + 1;
        int neighborCode = Math.toIntExact(neighbor.getPartition(first).getStartKey()) + 1;
        byte[] secondValue = {5, 6};
        byte[] replacement = {7, 8};
        byte[] laterKey = {9, 10};
        handler.createTable(first, group, VERTEX_TABLE);
        handler.createTable(second, group, VERTEX_TABLE);
        handler.createTable(first, neighborGroup, VERTEX_TABLE);
        handler.doPut(first, code, VERTEX_TABLE, KEY, VALUE);
        handler.doPut(second, code, VERTEX_TABLE, KEY, secondValue);
        handler.doPut(first, neighborCode, VERTEX_TABLE, KEY, VALUE);

        Path snapshot = storage.newFolder().toPath().resolve("checkpoint");
        handler.saveSnapshot(snapshot.toString(), first, group);
        assertTrue(Files.isRegularFile(snapshot.resolve("CURRENT")));

        handler.doPut(first, code, VERTEX_TABLE, KEY, replacement);
        handler.doPut(second, code, VERTEX_TABLE, KEY, replacement);
        handler.doPut(second, code, VERTEX_TABLE, laterKey, replacement);
        handler.doPut(first, neighborCode, VERTEX_TABLE, KEY, replacement);
        assertArrayEquals(replacement, handler.doGet(first, code, VERTEX_TABLE, KEY));
        assertArrayEquals(replacement, handler.doGet(second, code, VERTEX_TABLE, KEY));
        assertArrayEquals(replacement, handler.doGet(second, code, VERTEX_TABLE, laterKey));

        var node = engine.getRaftNode();
        long before = node.getLastAppliedLogIndex();
        engine.addBlankRaftTask();
        await(() -> node.getLastAppliedLogIndex() > before, "Raft index did not advance");
        handler.loadSnapshot(snapshot.toString(), first, group, node.getLastAppliedLogIndex());

        assertArrayEquals(VALUE, handler.doGet(first, code, VERTEX_TABLE, KEY));
        assertArrayEquals(secondValue, handler.doGet(second, code, VERTEX_TABLE, KEY));
        assertNull(handler.doGet(second, code, VERTEX_TABLE, laterKey));
        assertArrayEquals(replacement, handler.doGet(first, neighborCode, VERTEX_TABLE, KEY));
    }

    private static PartitionEngine create(String graph, int group) throws Exception {
        var manager = store.getPartitionManager();
        var pd = manager.getPdProvider();
        manager.updateShardGroup(ShardGroup.from(pd.getShardGroup(group)));
        PartitionEngine engine = store.createPartitionEngine(pd.getPartitionByID(graph, group));
        assertNotNull(engine);
        assertNotNull(engine.waitForLeader(5000));
        return engine;
    }

    private static void await(BooleanSupplier reached, String failure) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!reached.getAsBoolean() && System.nanoTime() < end) {
            Thread.sleep(10);
        }
        assertTrue(failure, reached.getAsBoolean());
    }
}
