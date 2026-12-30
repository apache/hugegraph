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
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.core.State;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.google.protobuf.ByteString;
import com.google.protobuf.GeneratedMessageV3;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.pulse.CleanType;
import org.apache.hugegraph.rocksdb.access.RocksDBFactory;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.business.DataManagerImpl;
import org.apache.hugegraph.store.cmd.request.CleanDataRequest;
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
import org.apache.hugegraph.store.snapshot.SnapshotHandler;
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
        store = IsolatedStoreEngine.start(storage, 25);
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
    public void directDeletionAfterBlankDoesNotMarkTheBlank() throws Exception {
        int group = 22;
        String graph = "engine-direct";
        PartitionEngine engine = create(graph, group);
        PartitionManager manager = store.getPartitionManager();
        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);
        applyBlank(engine);
        long marker = manager.getPartitionLogIndex(group);
        store.deletePartition(group, graph);
        assertFalse(engine.hasPartition(graph));
        verify(pd).delPartition(graph, group);
        assertEquals(marker, manager.getPartitionLogIndex(group).longValue());
    }

    @Test(timeout = 20000)
    public void appliesOneSidedRangesAndStateThroughRaft() throws Exception {
        int group = 20;
        String graph = "engine-range";
        PartitionEngine engine = create(graph, group);
        PartitionManager manager = store.getPartitionManager();
        await(engine::isStartedLeader, "no started leader");
        var original = engine.getPartition(graph).getProtoObj();
        int start = (int) original.getStartKey();
        int end = (int) original.getEndKey();
        var expected = original.toBuilder();
        for (int[] bounds : new int[][]{{start, end - 1}, {start + 1, end - 1},
                                        {start + 1, end - 1}, {start, end}, {end, start},
                                        {end, end}, {0, 0}}) {
            UpdatePartitionRequest change = new UpdatePartitionRequest();
            change.setGraphName(graph);
            change.setPartitionId(group);
            change.setStartKey(bounds[0]);
            change.setEndKey(bounds[1]);
            if (bounds[1] == 0) {
                change.setWorkState(Metapb.PartitionState.PState_Offline);
                expected.setState(change.getWorkState());
            } else if (bounds[1] > bounds[0]) {
                expected.setStartKey(bounds[0]).setEndKey(bounds[1]);
            }
            long before = manager.getPartitionLogIndex(group);
            assertTrue(propose(graph, group, RaftOperation.create(RaftOperation.RAFT_UPDATE_PARTITION, change))
                               .get(5, TimeUnit.SECONDS).isOk());
            assertTrue(manager.getPartitionLogIndex(group) > before);
            assertEquals(expected.build(), engine.getPartition(graph).getProtoObj());
            assertEquals(List.of(expected.build()), manager.loadPartitionsFromDb(group));
        }
    }

    @Test(timeout = 20000)
    public void replaysUnmarkedAndReplacementLogSuffixes() throws Exception {
        int group = 21;
        String graph = "engine-legacy";
        PartitionEngine engine = create(graph, group);
        PartitionManager manager = store.getPartitionManager();
        await(engine::isStartedLeader, "no started leader");
        for (int i = 0; i < 2; i++) {
            var whole = engine.getPartition(graph).getProtoObj();
            var half = whole.toBuilder().setEndKey(whole.getEndKey() - 1).build();
            assertTrue(propose(graph, group, RaftOperation.create(RaftOperation.SYNC_PARTITION, half))
                               .get(5, TimeUnit.SECONDS).isOk());
            assertEquals(whole, engine.getPartition(graph).getProtoObj());
            if (i == 0) {
                manager.getWrapper().delete(group, MetadataKeyHelper.getPartitionLogIndexKey());
            } else {
                manager.savePartitionLogIndex(group, engine.getRaftNode().getLastLogIndex() + 100);
            }
            engine.restartRaftNode();
            await(engine::isStartedLeader, "no started leader");
            assertEquals(half, engine.getPartition(graph).getProtoObj());
            assertEquals(List.of(half), manager.loadPartitionsFromDb(group));
        }
    }

    @Test(timeout = 20000)
    public void aLateRangeSyncCannotRestoreADroppedGraphOnUpgrade() throws Exception {
        int group = 23;
        String graph = "engine-dropped-before-upgrade";
        String sibling = "engine-present-after-upgrade";
        useNodeService();
        PartitionManager manager = store.getPartitionManager();
        PartitionEngine engine = create(graph, group);
        assertSame(engine, create(sibling, group));
        await(engine::isStartedLeader, "no started leader");
        var old = engine.getPartition(graph).getProtoObj();
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        // A range notification queued before the drop may finish after it. Its
        // leader has already saved the range and does not apply it a second time.
        CompletableFuture<Status> synced = new CompletableFuture<>();
        engine.addRaftTask(RaftOperation.create(RaftOperation.SYNC_PARTITION, old),
                           synced::complete);
        assertTrue(synced.get(5, TimeUnit.SECONDS).isOk());
        applyBlank(engine);
        assertFalse(engine.hasPartition(graph));
        manager.getWrapper().delete(group, MetadataKeyHelper.getPartitionLogIndexKey());

        engine.restartRaftNode();
        await(engine::isStartedLeader, "no started leader");
        applyBlank(engine);
        assertTrue(engine.hasPartition(sibling));
        assertFalse(engine.hasPartition(graph));
        assertEquals(List.of(engine.getPartition(sibling).getProtoObj()), manager.loadPartitionsFromDb(group));
    }

    @Test(timeout = 20000)
    public void firstSyncForAnotherGraphIsNotADelayedUpdateAfterADrop() throws Exception {
        int group = 24;
        String sibling = "engine-existing";
        String graph = "engine-added";
        PartitionEngine engine = create(sibling, group);
        PartitionManager manager = store.getPartitionManager();
        await(engine::isStartedLeader, "no started leader");
        var incoming = engine.getPartition(sibling).getProtoObj().toBuilder().setGraphName(graph).build();
        CompletableFuture<Status> synced = new CompletableFuture<>();
        engine.addRaftTask(RaftOperation.create(RaftOperation.SYNC_PARTITION, incoming),
                           synced::complete);
        assertTrue(synced.get(5, TimeUnit.SECONDS).isOk());
        applyBlank(engine);
        // A peer can have an unapplied creation in the suffix with no local row yet.
        assertFalse(engine.hasPartition(graph));
        manager.getWrapper().delete(group, MetadataKeyHelper.getPartitionLogIndexKey());
        engine.restartRaftNode();
        await(engine::isStartedLeader, "no started leader");
        applyBlank(engine);
        assertTrue(engine.hasPartition(sibling));
        assertTrue(engine.hasPartition(graph));
        assertEquals(incoming, engine.getPartition(graph).getProtoObj());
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

        await(engine::isStartedLeader, "no started leader");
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
        // As at the first start after an upgrade
        manager.getWrapper().delete(group, MetadataKeyHelper.getPartitionLogIndexKey());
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
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        int code = Math.toIntExact(whole.getStartKey()) + 5;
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
    public void startsTheLeaderWhenAPartitionCannotBeSaved() throws Exception {
        int group = 8;
        String graph = "engine-unsaved";
        PartitionManager manager = store.getPartitionManager();
        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);
        AtomicBoolean[] hold = holdLog(group);
        PartitionEngine engine = create(graph, group);
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));

        hold[0].set(true);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        assertFalse(engine.getLeaderTerm() > 0);
        manager.updatePartition(whole, true);
        AtomicBoolean failed = new AtomicBoolean();
        doAnswer(call -> {
            if (failed.compareAndSet(false, true)) {
                throw new IllegalStateException("the partition cannot be saved");
            }
            return call.callRealMethod();
        }).when(pd).updatePartitionCache(any(), any());
        hold[0].set(false);

        applyBlank(engine);
        assertTrue(failed.get());
        assertTrue(engine.hasPartition(graph));
        // The old drop was not applied once more by the started leader
        verify(pd, times(1)).delPartition(graph, group);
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
        // PD changes the key range while the drop waits
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        manager.updatePartition(whole.toBuilder().setEndKey(whole.getEndKey() - 10).build(), true);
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
        applyBlank(engine);
        assertFalse(engine.hasPartition(graph));
        assertEquals(List.of(), manager.getLeaderPartitionIds(graph));
        assertNull(manager.getWrapper().get(group, MetadataKeyHelper.getPartitionKey(graph, group),
                                            Metapb.Partition.parser()));
    }

    @Test(timeout = 20000)
    public void keepsOldKeyRangesOutOfThePdCache() throws Exception {
        int group = 9;
        String graph = "engine-split";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setEndKey(whole.getEndKey() - 10).build();
        manager.updatePartition(whole, true);
        assertTrue(manager.updateState(whole, Metapb.PartitionState.PState_Normal).getStatus()
                          .isOK());
        manager.updatePartition(half, true);
        applyBlank(engine);

        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);
        engine.restartRaftNode();
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
        applyBlank(engine);
        assertEquals(half, engine.getPartition(graph).getProtoObj());
        // Writes are routed by this cache, also while the old entries are applied
        verify(pd, never()).updatePartitionCache(any(), any());
    }

    @Test(timeout = 20000)
    public void changesNoPartitionWhileTheLogIsAppliedAgain() throws Exception {
        int group = 10;
        String graph = "engine-steps";
        PartitionManager manager = store.getPartitionManager();
        Semaphore entries = new Semaphore(1000);
        AtomicInteger applied = countLog(group, entries);
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setEndKey(whole.getEndKey() - 10).build();
        manager.updatePartition(whole, true);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        manager.updatePartition(whole, true);
        manager.updatePartition(half, true);
        applyBlank(engine);

        entries.drainPermits();
        applied.set(0);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        for (int i = 1; i <= 4; i++) {
            entries.release();
            int count = i;
            await(() -> applied.get() == count, "the entry was not applied again");
            assertEquals(half, engine.getPartition(graph).getProtoObj());
        }
        // A drop at this time finds the graph
        CompletableFuture<Status> dropped = propose(graph, group, HgStoreNodeService.GRAPH_OP,
                                                    drop(graph));
        entries.release(1000);
        assertTrue(dropped.get(5, TimeUnit.SECONDS).isOk());
        assertFalse(engine.hasPartition(graph));
    }

    @Test(timeout = 20000)
    public void appliesAKeyRangeThatIsOnlyInTheLog() throws Exception {
        int group = 11;
        String graph = "engine-boot";
        PartitionManager manager = store.getPartitionManager();
        AtomicBoolean[] hold = holdLog(group);
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setEndKey(whole.getEndKey() - 10).build();
        applyBlank(engine);
        long last = manager.getPartitionLogIndex(group);
        // As on a Store that was killed before it applied the new key range
        CompletableFuture<Status> applied = new CompletableFuture<>();
        engine.addRaftTask(RaftOperation.create(RaftOperation.SYNC_PARTITION, half),
                           applied::complete);
        assertTrue(applied.get(5, TimeUnit.SECONDS).isOk());
        assertTrue(manager.getPartitionLogIndex(group) > last);
        manager.savePartitionLogIndex(group, last);
        assertEquals(whole, engine.getPartition(graph).getProtoObj());
        PdProvider pd = spy(manager.getPdProvider());
        Whitebox.setInternalState(manager, "pdProvider", pd);

        hold[0].set(true);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        assertFalse(engine.getLeaderTerm() > 0);
        store.restoreLocalPartitionEngine();
        hold[0].set(false);
        applyBlank(engine);
        assertEquals(half, engine.getPartition(graph).getProtoObj());
        verify(pd).updatePartitionCache(argThat(p -> p.getEndKey() == half.getEndKey()), any());
    }

    @Test(timeout = 20000)
    public void keepsAGraphCreatedAgainBeforeItsOldDropIsApplied() throws Exception {
        int group = 12;
        String graph = "engine-before";
        Semaphore entries = new Semaphore(1000);
        AtomicInteger applied = countLog(group, entries);
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);
        store.getPartitionManager().updatePartition(engine.getPartition(graph).getProtoObj(), true);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        assertFalse(engine.hasPartition(graph));

        // The old partition was written before the drop, it must not come back for a moment
        entries.drainPermits();
        applied.set(0);
        engine.restartRaftNode();
        await(engine::isLeader, "no leader");
        entries.release();
        await(() -> applied.get() == 1, "the entry was not applied again");
        assertFalse(engine.hasPartition(graph));
        CompletableFuture<Status> written = propose(graph, group, HgStoreNodeService.BATCH_OP,
                                                    write);
        entries.release(1000);

        assertTrue(written.get(5, TimeUnit.SECONDS).isOk());
        assertTrue(engine.hasPartition(graph));
        assertArrayEquals(VALUE, store.getBusinessHandler().doGet(graph, code, VERTEX_TABLE, KEY));
    }

    @Test(timeout = 20000)
    public void keepsAGraphCreatedAgainWhileItsDropEnds() throws Exception {
        int group = 13;
        String graph = "engine-ends";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);
        PdProvider real = manager.getPdProvider();
        PdProvider pd = spy(real);
        CompletableFuture<Status> written = new CompletableFuture<>();
        doAnswer(call -> {
            // The partition is removed, but the drop is not answered yet
            propose(graph, group, HgStoreNodeService.BATCH_OP, write).thenAccept(written::complete);
            return call.callRealMethod();
        }).when(pd).delPartition(graph, group);
        Whitebox.setInternalState(manager, "pdProvider", pd);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        assertTrue(written.get(5, TimeUnit.SECONDS).isOk());
        assertTrue(engine.hasPartition(graph));

        engine.restartRaftNode();
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
        assertTrue(engine.hasPartition(graph));
        assertArrayEquals(VALUE, store.getBusinessHandler().doGet(graph, code, VERTEX_TABLE, KEY));
    }

    @Test(timeout = 20000)
    public void appliesTheChangesThatAKillLost() throws Exception {
        int group = 14;
        String graph = "engine-killed";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setEndKey(whole.getEndKey() - 10).build();
        manager.updatePartition(half, true);
        applyBlank(engine);
        restartAfterAKill(engine);
        assertEquals(List.of(half), manager.loadPartitionsFromDb(group));

        try (RocksDBSession session = store.getBusinessHandler().getSession(group)) {
            session.flush(true);
        }
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        restartAfterAKill(engine);
        assertEquals(List.of(), manager.loadPartitionsFromDb(group));
    }

    @Test(timeout = 20000)
    public void keepsAGraphCreatedAgainAfterAKill() throws Exception {
        int group = 15;
        String graph = "engine-reborn";
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        int code = Math.toIntExact(engine.getPartition(graph).getStartKey()) + 5;
        BatchReq write = write(graph, code);
        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        kill(engine);
        // A Store starts no group without partitions, only the new graph starts this one
        assertEquals(List.of(), store.getPartitionManager().loadPartitionsFromDb(group));
        store.getPartitionEngines().remove(group);

        apply(graph, group, HgStoreNodeService.BATCH_OP, write);
        PartitionEngine again = store.getPartitionEngine(group);
        applyBlank(again);
        assertTrue(again.hasPartition(graph));
        assertArrayEquals(VALUE, store.getBusinessHandler().doGet(graph, code, VERTEX_TABLE, KEY));
    }

    @Test(timeout = 20000)
    public void appliesTheEntriesOfANewLog() throws Exception {
        int group = 16;
        String graph = "engine-newlog";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        for (int i = 0; i < 10; i++) {
            manager.updatePartition(whole, true);
        }
        applyBlank(engine);
        assertTrue(manager.getPartitionLogIndex(group) > 10);
        engine.shutdown();
        FileUtils.deleteDirectory(new File(engine.getOptions().getRaftDataPath()));
        engine.init(engine.getOptions());
        await(() -> engine.getLeaderTerm() > 0, "no started leader");

        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        assertFalse(engine.hasPartition(graph));
    }

    @Test(timeout = 20000)
    public void appliesTheEntriesAfterASnapshotWithoutAnIndex() throws Exception {
        int group = 17;
        String graph = "engine-snapshot";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        Metapb.Partition half = whole.toBuilder().setEndKey(whole.getEndKey() - 10).build();
        // As a snapshot of an older version
        manager.getWrapper().delete(group, MetadataKeyHelper.getPartitionLogIndexKey());
        applyBlank(engine);
        long index = engine.getRaftNode().getLastAppliedLogIndex();
        CompletableFuture<Status> saved = new CompletableFuture<>();
        engine.getRaftNode().snapshot(saved::complete);
        assertTrue(saved.get(5, TimeUnit.SECONDS).isOk());
        manager.updatePartition(half, true);
        applyBlank(engine);
        engine.shutdown();

        // A follower has loaded it, and stops before it applies the next entries
        Path snapshot;
        try (var files = Files.walk(Path.of(engine.getOptions().getRaftSnapShotPath()))) {
            snapshot = files.filter(f -> f.getFileName().toString().startsWith("snapshot_"))
                            .findFirst().get();
        }
        try (var files = Files.walk(snapshot)) {
            for (Path file : files.filter(f -> f.endsWith("should_not_load")).toList()) {
                Files.delete(file);
            }
        }
        SnapshotReader reader = mock(SnapshotReader.class);
        doReturn(snapshot.toString()).when(reader).getPath();
        new SnapshotHandler(engine).onSnapshotLoad(reader, index);
        assertEquals(List.of(whole), manager.loadPartitionsFromDb(group));
        engine.init(engine.getOptions());
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
        applyBlank(engine);
        assertEquals(half, engine.getPartition(graph).getProtoObj());
    }

    @Test(timeout = 20000)
    public void deletesTheRowsOfARemovedPartitionAgain() throws Exception {
        verifyRemovedPartitionRows(18, false);
    }

    @Test(timeout = 20000)
    public void deletesReplayedRowsWithoutAnInitialMembershipSync() throws Exception {
        verifyRemovedPartitionRows(25, true);
    }

    private void verifyRemovedPartitionRows(int group, boolean firstMember) throws Exception {
        String graph = "engine-merged-" + group;
        String sibling = "engine-other-" + group;
        var handler = (BusinessHandlerImpl) store.getBusinessHandler();
        DataManagerImpl data = new DataManagerImpl();
        data.setBusinessHandler(handler);
        data.setMetaManager(store.getPartitionManager());
        Whitebox.setInternalState(store, "dataManager", data);
        useNodeService();
        // The first member predates the engine, so its creation has no sync in the log.
        PartitionEngine engine = create(firstMember ? graph : sibling, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        create(firstMember ? sibling : graph, group);
        applyBlank(engine);
        Metapb.Partition whole = engine.getPartition(graph).getProtoObj();
        apply(graph, group, HgStoreNodeService.BATCH_OP,
              write(graph, Math.toIntExact(whole.getStartKey()) + 5));
        // The last step of a merge
        CleanDataRequest clean = new CleanDataRequest();
        clean.setGraphName(graph);
        clean.setPartitionId(group);
        clean.setKeyStart(whole.getStartKey());
        clean.setKeyEnd(whole.getEndKey());
        clean.setCleanType(CleanType.CLEAN_TYPE_EXCLUDE_RANGE);
        clean.setDeletePartition(true);
        // No snapshot, so the entries stay in the log
        assertTrue(handler.tryLockCompactionRange(group));
        try {
            assertTrue(propose(graph, group, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean))
                               .get(5, TimeUnit.SECONDS).isOk());
            assertFalse(engine.hasPartition(graph));
            // Covered clean, first upgrade without a marker, then a second restart
            // with the marker left by replay of the sibling's sync.
            for (int restart = 0; restart < 3; restart++) {
                if (restart == 1) {
                    var wrapper = store.getPartitionManager().getWrapper();
                    wrapper.delete(group, MetadataKeyHelper.getPartitionLogIndexKey());
                }
                engine.restartRaftNode();
                await(engine::isStartedLeader, "the log was not applied again");
                applyBlank(engine);
                assertFalse(engine.hasPartition(graph));
                assertTrue(engine.hasPartition(sibling));
                try (RocksDBSession session = handler.getSession(group);
                     var rows = session.sessionOp().scan(VERTEX_TABLE)) {
                    assertFalse("replayed rows after restart " + restart, rows.hasNext());
                }
            }
        } finally {
            handler.unlockCompactionRange(group);
        }
    }

    @Test(timeout = 20000)
    public void forgetsAStalePartitionWhenReplayingADrop() throws Exception {
        int group = 19;
        String graph = "engine-stale";
        PartitionManager manager = store.getPartitionManager();
        useNodeService();
        PartitionEngine engine = create(graph, group);
        await(() -> engine.getLeaderTerm() > 0, "no started leader");
        var partition = engine.getPartition(graph);
        apply(graph, group, HgStoreNodeService.GRAPH_OP, drop(graph));
        applyBlank(engine);

        // A follower installed a checkpoint that already contains the drop. Its in-memory
        // partition still describes the graph from before the snapshot.
        manager.getPartitions().get(graph).put(group, partition);
        engine.restartRaftNode();
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
        applyBlank(engine);
        assertFalse(engine.hasPartition(graph));
        apply(graph, group, HgStoreNodeService.BATCH_OP,
              write(graph, Math.toIntExact(partition.getStartKey()) + 5));
        applyBlank(engine);
        assertEquals(List.of(engine.getPartition(graph).getProtoObj()),
                     manager.loadPartitionsFromDb(group));
    }

    private static void restartAfterAKill(PartitionEngine engine) throws Exception {
        kill(engine);
        engine.init(engine.getOptions());
        await(() -> engine.getLeaderTerm() > 0, "the log was not applied again");
        applyBlank(engine);
    }

    /** The RocksDB of a group has no write log, so a kill loses all that is not flushed yet. */
    private static void kill(PartitionEngine engine) throws Exception {
        int group = engine.getGroupId();
        File copy = storage.newFolder();
        File data;
        try (RocksDBSession session = store.getBusinessHandler().getSession(group)) {
            data = new File(session.getDbPath());
        }
        FileUtils.copyDirectory(data, copy);
        engine.shutdown();
        store.getBusinessHandler().closeDB(group);
        FileUtils.deleteDirectory(data);
        FileUtils.moveDirectory(copy, data);
    }

    /** Each old entry of the group takes a permit. Returns the number of applied ones. */
    private static AtomicInteger countLog(int group, Semaphore entries) throws Exception {
        AtomicInteger applied = new AtomicInteger();
        HgStoreNodeService service = spy(useNodeService());
        store.getOption().setTaskHandler(service);
        doAnswer(call -> {
            entries.acquire();
            Object result = call.callRealMethod();
            applied.incrementAndGet();
            return result;
        }).when(service).invoke(eq(group), any(byte[].class), any());
        return applied;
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
        return propose(graph, group, RaftOperation.create(op, request));
    }

    private static CompletableFuture<Status> propose(String graph, int group,
                                                     RaftOperation operation) {
        CompletableFuture<Status> applied = new CompletableFuture<>();
        store.addRaftTask(graph, group, operation, completes(applied));
        return applied;
    }

    private static GrpcClosure<FeedbackRes> completes(CompletableFuture<Status> applied) {
        return new GrpcClosure<>() {
            @Override
            public void run(Status status) {
                applied.complete(status);
            }
        };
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
