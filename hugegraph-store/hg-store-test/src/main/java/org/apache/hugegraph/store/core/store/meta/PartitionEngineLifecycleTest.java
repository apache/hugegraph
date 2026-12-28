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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.core.State;
import com.google.protobuf.ByteString;
import com.google.protobuf.GeneratedMessageV3;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.rocksdb.access.RocksDBFactory;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.cmd.request.UpdatePartitionRequest;
import org.apache.hugegraph.store.grpc.common.GraphMethod;
import org.apache.hugegraph.store.grpc.common.Header;
import org.apache.hugegraph.store.grpc.common.Key;
import org.apache.hugegraph.store.grpc.common.OpType;
import org.apache.hugegraph.store.grpc.session.BatchEntry;
import org.apache.hugegraph.store.grpc.session.BatchReq;
import org.apache.hugegraph.store.grpc.session.BatchWriteReq;
import org.apache.hugegraph.store.grpc.session.FeedbackRes;
import org.apache.hugegraph.store.grpc.session.GraphReq;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.node.AppConfig;
import org.apache.hugegraph.store.node.grpc.GrpcClosure;
import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.apache.hugegraph.store.node.grpc.HgStoreSessionImpl;
import org.apache.hugegraph.store.node.grpc.HgStoreWrapperEx;
import org.apache.hugegraph.store.pd.PdProvider;
import org.apache.hugegraph.store.raft.RaftOperation;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.stubbing.Answer;

public class PartitionEngineLifecycleTest {

    private static final byte[] KEY = {1, 2};
    private static final byte[] VALUE = {3, 4};

    @ClassRule
    public static TemporaryFolder storage = new TemporaryFolder();

    private static HgStoreEngine store;

    @BeforeClass
    public static void startStore() throws IOException {
        store = IsolatedStoreEngine.start(storage, 8);
    }

    @AfterClass
    public static void stopStore() throws IOException {
        if (store != null) {
            IsolatedStoreEngine.stop(store);
        }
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
    public void keepsAGraphCreatedAgainWhenTheLogIsAppliedAgain() throws Exception {
        int group = 4;
        String graph = "engine-again";
        PartitionManager manager = store.getPartitionManager();
        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);
        useNodeService();
        PartitionEngine engine = create(graph, group);
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);

        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        assertFalse(engine.hasPartition(graph));
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        assertTrue(engine.hasPartition(graph));

        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        restartAndCheck(engine, whole, pd, code, write);

        // The entries of a split: offline, online, a smaller range
        for (var state : List.of(Metapb.PartitionState.PState_Offline,
                                 Metapb.PartitionState.PState_Normal)) {
            assertTrue(manager.updateState(whole, state).getStatus().isOK());
        }
        Metapb.Partition half = whole.toBuilder().setStartKey(whole.getStartKey() + 1)
                                     .setEndKey(whole.getEndKey() - 1).build();
        manager.updatePartition(half, true);
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        restartAndCheck(engine, half, pd, code, write);
    }

    private static void restartAndCheck(PartitionEngine engine, Metapb.Partition expected,
                                        PdProvider pd, int code, BatchReq write)
            throws Exception {
        int group = expected.getId();
        String graph = expected.getGraphName();
        long last = engine.getRaftNode().getLastLogIndex();
        engine.restartRaftNode();
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");

        assertTrue(engine.hasPartition(graph));
        assertEquals(List.of(group), store.getPartitionManager().getLeaderPartitionIds(graph));
        assertEquals(expected, engine.getPartition(graph).getProtoObj());
        assertArrayEquals(VALUE, store.getBusinessHandler().doGet(graph, code, VERTEX_TABLE, KEY));
        // PD heard of the drop once, when it happened
        verify(pd, times(1)).delPartition(graph, group);
        // The log got the entry of the new term and this write, no old partition once more
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        assertEquals(last + 2, engine.getRaftNode().getLastLogIndex());
    }

    @Test(timeout = 20000)
    public void keepsAGraphCreatedAgainWhileTheLogIsAppliedAgain() throws Exception {
        int group = 5;
        String graph = "engine-while";
        AtomicBoolean[] hold = holdLog(group);
        PartitionEngine engine = create(graph, group);
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));

        hold[0].set(true);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        assertFalse(engine.getLeaderTerm() > 0);
        CompletableFuture<Status> applied = propose(graph, group, HgStoreNodeService.BATCH_OP,
                                                    write);
        // The range changes too, before the old drop is applied again
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setStartKey(whole.getStartKey() + 1)
                                     .setEndKey(whole.getEndKey() - 1).build();
        store.getPartitionManager().updatePartition(half, true);
        hold[0].set(false);

        assertTrue(applied.get(5, TimeUnit.SECONDS).isOk());
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        assertEquals(half, engine.getPartition(graph).getProtoObj());
        assertArrayEquals(VALUE, store.getBusinessHandler().doGet(graph, code, VERTEX_TABLE, KEY));
    }

    @Test(timeout = 20000)
    public void keepsTheLastChangeOfALeaderThatStarts() throws Exception {
        int group = 7;
        PartitionManager manager = store.getPartitionManager();
        AtomicBoolean[] hold = holdLog(group);
        String dropped = "engine-first";
        String changed = "engine-second";
        PartitionEngine engine = create(dropped, group);
        int code = Math.toIntExact(engine.getPartition(dropped).getStartKey()) + 5;
        apply(dropped, group, HgStoreNodeService.BATCH_OP, write(dropped, code));
        apply(changed, group, HgStoreNodeService.BATCH_OP, write(changed, code));

        hold[0].set(true);
        hold[1].set(true);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        assertFalse(engine.getLeaderTerm() > 0);
        CompletableFuture<Status> applied = propose(dropped, group, HgStoreNodeService.GRAPH_OP,
                                                    drop(dropped));
        Metapb.Partition whole = engine.getPartition(changed).getProtoObj();
        manager.updatePartition(engine.getPartition(dropped).getProtoObj(), true);
        manager.updatePartition(whole, true);
        // The started leader saves a newer range before its own older entries are applied
        hold[0].set(false);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition half = whole.toBuilder().setStartKey(whole.getStartKey() + 1)
                                     .setEndKey(whole.getEndKey() - 1).build();
        manager.updatePartition(half, true);
        hold[1].set(false);

        assertTrue(applied.get(5, TimeUnit.SECONDS).isOk());
        applyBlank(engine);
        assertFalse(engine.hasPartition(dropped));
        assertEquals(half, engine.getPartition(changed).getProtoObj());
    }

    @Test(timeout = 20000)
    public void doesNotAddADroppedGraphAgain() throws Exception {
        int group = 6;
        String graph = "engine-dropped";
        PartitionManager manager = store.getPartitionManager();
        AtomicBoolean[] hold = holdLog(group);
        PartitionEngine engine = create(graph, group);
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");

        // The drop is in the log before the change of the state is applied
        hold[1].set(true);
        propose(graph, group, HgStoreNodeService.BATCH_OP, write);
        CompletableFuture<Status> changed = new CompletableFuture<>();
        UpdatePartitionRequest change = new UpdatePartitionRequest();
        change.setGraphName(graph);
        change.setPartitionId(group);
        change.setWorkState(Metapb.PartitionState.PState_Normal);
        store.addRaftTask(graph, group,
                          RaftOperation.create(RaftOperation.RAFT_UPDATE_PARTITION, change),
                          changed::complete);
        CompletableFuture<Status> dropped = propose(graph, group, HgStoreNodeService.GRAPH_OP,
                                                    drop(graph));
        hold[1].set(false);
        assertTrue(changed.get(5, TimeUnit.SECONDS).isOk());
        assertTrue(dropped.get(5, TimeUnit.SECONDS).isOk());
        applyBlank(engine);
        assertFalse(engine.hasPartition(graph));

        // PD doesn't know the graph any more when the change is applied again
        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);
        doReturn(null).when(pd).getPartitionByID(graph, group);
        engine.restartRaftNode();
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
    }

    /** Entries of the group wait while the value is true: old ones [0], own ones [1]. */
    private static AtomicBoolean[] holdLog(int group) throws Exception {
        AtomicBoolean[] hold = {new AtomicBoolean(), new AtomicBoolean()};
        HgStoreNodeService service = spy(useNodeService());
        store.getOption().setTaskHandler(service);
        doAnswer(call -> {
            await(() -> !hold[0].get(), "the log is still on hold");
            return call.callRealMethod();
        }).when(service).invoke(eq(group), any(byte[].class), any());
        doAnswer(call -> {
            await(() -> call.getArgument(3) == null || !hold[1].get(), "still on hold");
            return call.callRealMethod();
        }).when(service).invoke(eq(group), anyByte(), any(), any());
        return hold;
    }

    private static void applyBlank(PartitionEngine engine) throws Exception {
        CompletableFuture<Status> applied = new CompletableFuture<>();
        engine.addRaftTask(RaftOperation.create(RaftOperation.BLANK_TASK), applied::complete);
        assertTrue(applied.get(5, TimeUnit.SECONDS).isOk());
    }

    private static BatchReq write(String graph, int code) {
        return BatchReq.newBuilder().setHeader(Header.newBuilder().setGraph(graph))
                       .setBatchId("write").setWriteReq(BatchWriteReq.newBuilder().addEntry(
                        BatchEntry.newBuilder().setOpType(OpType.OP_TYPE_PUT).setTable(1)
                                  .setStartKey(Key.newBuilder().setCode(code)
                                                  .setKey(ByteString.copyFrom(KEY)))
                                  .setValue(ByteString.copyFrom(VALUE)))).build();
    }

    private static GraphReq drop(String graph) {
        return GraphReq.newBuilder().setHeader(Header.newBuilder().setGraph(graph))
                       .setGraphName(graph).setMethod(GraphMethod.GRAPH_METHOD_DELETE).build();
    }

    private static HgStoreNodeService useNodeService() {
        HgStoreSessionImpl session = new HgStoreSessionImpl();
        Whitebox.setInternalState(session, "wrapper",
                                  new HgStoreWrapperEx(store.getBusinessHandler()));
        HgStoreNodeService service = new HgStoreNodeService(new AppConfig());
        Whitebox.setInternalState(service, "hgStoreSession", session);
        Whitebox.setInternalState(service, "storeEngine", store);
        store.getOption().setTaskHandler(service);
        return service;
    }

    private static void apply(String graph, int group, byte op, GeneratedMessageV3 request)
            throws Exception {
        Status status = propose(graph, group, op, request).get(5, TimeUnit.SECONDS);
        assertTrue(status.toString(), status.isOk());
    }

    private static CompletableFuture<Status> propose(String graph, int group, byte op,
                                                     GeneratedMessageV3 request)
            throws Exception {
        CompletableFuture<Status> applied = new CompletableFuture<>();
        store.addRaftTask(graph, group, RaftOperation.create(op, request),
                          new GrpcClosure<FeedbackRes>() {
                              @Override
                              public void run(Status status) {
                                  applied.complete(status);
                              }
                          });
        return applied;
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
