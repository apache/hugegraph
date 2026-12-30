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

package org.apache.hugegraph.store;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.hugegraph.pd.client.PDClient;
import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.grpc.pulse.CleanType;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.business.DataManager;
import org.apache.hugegraph.store.cmd.request.CleanDataRequest;
import org.apache.hugegraph.store.cmd.request.UpdatePartitionRequest;
import org.apache.hugegraph.store.meta.GraphManager;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.meta.Partition;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.meta.Store;
import org.apache.hugegraph.store.meta.StoreMetadata;
import org.apache.hugegraph.store.meta.TaskManager;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.PartitionEngineOptions;
import org.apache.hugegraph.store.pd.DefaultPdProvider;
import org.apache.hugegraph.store.pd.PdProvider;
import org.apache.hugegraph.store.raft.DefaultRaftClosure;
import org.apache.hugegraph.store.raft.PartitionStateMachine;
import org.apache.hugegraph.store.raft.RaftOperation;
import org.apache.hugegraph.store.snapshot.SnapshotHandler;
import org.apache.hugegraph.store.util.PartitionMetaStoreWrapper;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.JRaftUtils;
import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.conf.ConfigurationManager;
import com.alipay.sofa.jraft.core.NodeImpl;
import com.alipay.sofa.jraft.entity.EnumOutter.EntryType;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.LogId;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.RaftOutter;
import com.alipay.sofa.jraft.entity.Task;
import com.alipay.sofa.jraft.entity.codec.v2.LogEntryV2CodecFactory;
import com.alipay.sofa.jraft.option.LogStorageOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.rpc.RpcServer;
import com.alipay.sofa.jraft.storage.LogStorage;
import com.alipay.sofa.jraft.storage.impl.RocksDBLogStorage;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;

public class PartitionRecoveryMembershipTest {

    private static final int GROUP = 0;
    private static final long SELF = 3L;
    private static final String SELF_ADDRESS = "127.0.0.1:18539";
    private static final String OTHER_ADDRESS = "127.0.0.1:18538";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final HgStoreEngine engine = HgStoreEngine.getInstance();
    private final Map<String, Object> originalFields = new HashMap<>();
    private PdProvider pd;
    private PartitionManager manager;
    private PartitionMetaStoreWrapper wrapper;
    private StoreMetadata metadata;
    private HgStoreEngineOptions options;
    private List<Metapb.Partition> persisted;
    private AtomicReference<Metapb.ShardGroup> localGroup;
    private Metapb.ShardGroup directGroup;
    private Path data;
    private Map<Integer, PartitionEngine> engines;
    private HeartbeatService heartbeat;
    private CountDownLatch leaderPublication;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception {
        data = folder.newFolder().toPath();
        Files.createDirectories(data.resolve("db/00000"));
        Files.createDirectories(data.resolve("raft/00000/log"));
        options = new HgStoreEngineOptions();
        options.setDataPath(data.toString());
        options.setRaftPath(data.toString());
        options.setRaftAddress(SELF_ADDRESS);
        options.getRaftOptions().setUseRocksDBSegmentLogStorage(false);
        options.getRaftOptions().setSnapshotIntervalSecs(0);
        pd = mock(PdProvider.class);
        manager = new PartitionManager(pd, options);
        wrapper = mock(PartitionMetaStoreWrapper.class);
        metadata = mock(StoreMetadata.class);
        setField(manager, "wrapper", wrapper);
        setField(manager, "storeMetadata", metadata);
        setField(manager, "graphManager", mock(GraphManager.class));
        persisted = new ArrayList<>(List.of(partition("graph")));
        localGroup = new AtomicReference<>(group(1L));
        directGroup = group(SELF, 1L);
        Store self = store(SELF, SELF_ADDRESS);
        when(metadata.getStore()).thenReturn(self);
        when(metadata.getPartitionStore(GROUP)).thenReturn(Metapb.PartitionStore.newBuilder()
                .setPartitionId(GROUP).setStoreLocation(data.toString()).build());
        when(metadata.getPartitionRaft(GROUP)).thenReturn(Metapb.PartitionRaft.newBuilder()
                .setPartitionId(GROUP).setRaftLocation(data.toString()).build());
        when(metadata.getPartitionRaftLocation(GROUP)).thenReturn(data.toString());
        when(metadata.getPartitionStoreLocation(eq(GROUP), anyString())).thenReturn(data.toString());
        when(metadata.getPartitionStores()).thenAnswer(call -> List.of(metadata.getPartitionStore(GROUP)));
        when(wrapper.scan(eq(GROUP), eq(Metapb.Partition.parser()), any(byte[].class)))
                .thenAnswer(call -> new ArrayList<>(persisted));
        when(wrapper.get(eq(GROUP), any(byte[].class), eq(Metapb.ShardGroup.parser())))
                .thenAnswer(call -> localGroup.get());
        doAnswer(call -> {
            byte[] key = call.getArgument(1);
            if (Arrays.equals(key, MetadataKeyHelper.getShardGroupKey(GROUP))) {
                localGroup.set(Metapb.ShardGroup.parseFrom((byte[]) call.getArgument(2)));
            }
            return null;
        }).when(wrapper).put(eq(GROUP), any(byte[].class), any(byte[].class));
        when(pd.getShardGroupDirect(GROUP)).thenAnswer(call -> directGroup);
        when(pd.getShardGroup(GROUP)).thenAnswer(call -> directGroup);
        leaderPublication = new CountDownLatch(1);
        doAnswer(call -> {
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                if (frame.getClassName().equals(PartitionEngine.class.getName()) &&
                    frame.getMethodName().equals("onLeaderStart")) {
                    leaderPublication.countDown();
                }
            }
            return null;
        }).when(pd).updateShardGroup(any(Metapb.ShardGroup.class));
        when(pd.getPartitionByIDForRecovery(anyString(), eq(GROUP)))
                .thenAnswer(call -> new Partition(partition(call.getArgument(0))));
        when(pd.getPartitionsByStore(SELF)).thenAnswer(call -> {
            List<Partition> parts = new ArrayList<>();
            persisted.forEach(p -> parts.add(new Partition(p)));
            return parts;
        });
        when(pd.getStoreByID(anyLong())).thenAnswer(call -> {
            long id = call.getArgument(0);
            return id == SELF ? self : store(id, OTHER_ADDRESS);
        });
        Field map = HgStoreEngine.class.getDeclaredField("partitionEngines");
        map.setAccessible(true);
        engines = (Map<Integer, PartitionEngine>) map.get(engine);
        assertTrue("Recovery tests require an isolated Store", engines.isEmpty());
        replaceEngineField("partitionManager", manager);
        replaceEngineField("options", options);
        replaceEngineField("pdProvider", pd);
        BusinessHandler handler = mock(BusinessHandler.class);
        when(handler.getSession(GROUP)).thenReturn(mock(RocksDBSession.class));
        replaceEngineField("businessHandler", handler);
        heartbeat = mock(HeartbeatService.class);
        replaceEngineField("heartbeatService", heartbeat);
        RpcServer rpc = mock(RpcServer.class);
        when(rpc.boundPort()).thenReturn(18539);
        replaceEngineField("rpcServer", rpc);
    }

    @After
    public void tearDown() throws Exception {
        if (engines == null) {
            return;
        }
        for (PartitionEngine partition : engines.values()) {
            if (!org.mockito.Mockito.mockingDetails(partition).isMock()) {
                partition.shutdown();
            }
        }
        engines.clear();
        for (Map.Entry<String, Object> field : originalFields.entrySet()) {
            setField(engine, field.getKey(), field.getValue());
        }
    }

    @Test
    public void testPartitionsDoNotShareLeaderNotifications() throws Exception {
        PartitionEngine first = new PartitionEngine(engine, mock(ShardGroup.class));
        PartitionEngine second = new PartitionEngine(engine, mock(ShardGroup.class));
        assertNotSame(leaderChangedEvent(first), leaderChangedEvent(second));
    }

    @Test
    public void testFollowerWakesLeaderWaiterWithoutListingPeers() throws Exception {
        PartitionEngine partition = new PartitionEngine(engine, mock(ShardGroup.class));
        Node node = mock(Node.class);
        setField(partition, "raftNode", node);
        setField(partition, "options", new PartitionEngineOptions());
        Object event = leaderChangedEvent(partition);
        var leader = JRaftUtils.getPeerId(OTHER_ADDRESS);
        var currentLeader = new AtomicReference<PeerId>();
        CountDownLatch checkedUnderLock = new CountDownLatch(2);
        when(node.getLeaderId()).thenAnswer(invocation -> {
            PeerId observed = currentLeader.get();
            if (Thread.holdsLock(event)) {
                checkedUnderLock.countDown();
            }
            return observed;
        });
        when(node.listPeers()).thenThrow(new IllegalStateException("Not leader"));

        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> partition.waitForLeader(30000));
            var second = executor.submit(() -> partition.waitForLeader(30000));
            assertTrue(checkedUnderLock.await(5, TimeUnit.SECONDS));
            currentLeader.set(leader);
            partition.onStartFollowing(leader, 1L);
            assertEquals(leader.getEndpoint(), first.get(5, TimeUnit.SECONDS));
            assertEquals(leader.getEndpoint(), second.get(5, TimeUnit.SECONDS));
            verify(node, never()).listPeers();
            verify(node, never()).listLearners();
        } finally {
            currentLeader.set(leader);
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testRestoresStaleDerivedGroupWithoutReplacingDurableRaftConfiguration()
            throws Exception {
        writeDurableSelfConfiguration();

        manager.loadPartition();
        assertTrue(localGroup.get().getShardsList().stream().anyMatch(s -> s.getStoreId() == SELF));
        engine.restoreLocalPartitionEngine();

        PartitionEngine restored = engine.getPartitionEngine(GROUP);
        assertNotNull("Stale metadata must not filter out the persisted group", restored);
        assertNotNull(restored.waitForLeader(5000));
        awaitLeaderPublication();
        // PD's bootstrap includes another peer; JRaft must retain its durable one-voter config.
        assertEquals(List.of(JRaftUtils.getPeerId(SELF_ADDRESS)), restored.getRaftNode().listPeers());
        assertTrue(manager.hasPartition("graph", GROUP));
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
    }

    @Test
    public void testSharedGroupRefreshesOnce() throws Exception {
        persisted.add(partition("other-graph"));

        manager.loadPartition();
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError("A current member must not be removed");
        });

        assertTrue(manager.hasPartition("graph", GROUP));
        assertTrue(manager.hasPartition("other-graph", GROUP));
        verify(pd, times(1)).getShardGroupDirect(GROUP);
        verify(wrapper, times(1)).put(eq(GROUP), eq(MetadataKeyHelper.getShardGroupKey(GROUP)),
                                    any(byte[].class));
    }

    @Test
    public void testPartitionThatPdDoesNotListIsKept() throws Exception {
        // PD was restarted and has no entry of the graph, as after an upgrade from 1.7.0
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of());

        manager.loadPartition();
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError("PD still has this partition");
        });

        assertTrue(manager.hasPartition("graph", GROUP));
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
    }

    @Test
    public void testAmbiguousOmissionDoesNotRetirePartition() throws Exception {
        manager.loadPartition();
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of());
        Partition local = manager.getPartition("graph", GROUP);
        when(pd.getPartitionByIDForRecovery("graph", GROUP))
                .thenReturn(null)
                .thenReturn(new Partition(partition("other")))
                .thenReturn(new Partition(partition("graph").toBuilder().setId(1).build()))
                .thenThrow(new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE, "unreachable"))
                .thenThrow(new IllegalStateException("unavailable"));
        for (int i = 0; i < 5; i++) {
            manager.syncPartitionsFromPD(p -> {
                throw new AssertionError("Only an exact NOT_FOUND proves absence");
            });
            assertSame(local, manager.getPartition("graph", GROUP));
        }
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
    }

    @Test
    public void testOmissionLookupCostAndLockScope() throws Exception {
        persisted.add(partition("second"));
        persisted.add(partition("listed"));
        manager.loadPartition();
        Field field = PartitionManager.class.getDeclaredField("readWriteLock");
        field.setAccessible(true);
        var lock = (ReentrantReadWriteLock) field.get(manager);
        AtomicInteger locked = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        doAnswer(call -> {
            calls.incrementAndGet();
            if (lock.isWriteLockedByCurrentThread()) {
                locked.incrementAndGet();
            }
            return new Partition(partition(call.getArgument(0)));
        }).when(pd).getPartitionByIDForRecovery(anyString(), eq(GROUP));
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError(p);
        });
        assertEquals(0, calls.get());
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of(new Partition(partition("listed"))));
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError(p);
        });
        assertEquals(2, calls.get());
        assertEquals(0, locked.get());
    }

    @Test
    public void testOmissionCannotDeleteConcurrentReplacement() throws Exception {
        manager.loadPartition();
        Partition replacement = new Partition(partition("graph"));
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of());
        doAnswer(call -> {
            manager.updatePartition(replacement, true);
            throw new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "old graph");
        }).when(pd).getPartitionByIDForRecovery("graph", GROUP);
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError("Graph was recreated");
        });
        assertSame(replacement, manager.getPartition("graph", GROUP));

        doAnswer(call -> {
            manager.changeKeyRange(replacement, 1, 100);
            throw new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "stale response");
        }).when(pd).getPartitionByIDForRecovery("graph", GROUP);
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError("Partition changed in place");
        });
        assertEquals(100, manager.getPartition("graph", GROUP).getEndKey());
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
    }

    @Test
    public void testFailedPartitionWriteDoesNotPublishNewPartition() throws Exception {
        manager.loadPartition();
        var broken = new Partition(partition("broken"));
        var added = new Partition(partition("added"));
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of(broken, added));
        doThrow(new IllegalStateException("write failed")).when(wrapper)
                .put(eq(GROUP), eq(MetadataKeyHelper.getPartitionKey("broken", GROUP)), any(byte[].class));
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError(p);
        });
        assertFalse(manager.hasPartition("broken", GROUP));
        verify(pd, never()).updatePartitionCache(eq(broken), any());
        assertSame(added, manager.getPartition("added", GROUP));
        verify(pd).updatePartitionCache(eq(added), eq(true));
    }

    @Test
    public void testColdRecoveryPreservesAppliedStateRangeAndVersion() throws Exception {
        var local = partition("graph").toBuilder().setState(Metapb.PartitionState.PState_Offline)
                                     .setVersion(5).setEndKey(50).build();
        persisted.set(0, local);
        var other = partition("other");
        persisted.add(other);
        manager.loadPartition();
        var offline = other.toBuilder().setState(Metapb.PartitionState.PState_Offline).build();
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of(new Partition(partition("graph")),
                                                               new Partition(offline)));
        manager.syncPartitionsFromPD(p -> {
            throw new AssertionError(p);
        });
        assertEquals(local, manager.getPartition("graph", GROUP).getProtoObj());
        verify(wrapper).put(GROUP, MetadataKeyHelper.getPartitionKey("graph", GROUP), local.toByteArray());
        verify(pd).updatePartitionCache(new Partition(local), true);
        assertEquals(other, manager.getPartition("other", GROUP).getProtoObj());
        verify(wrapper).put(GROUP, MetadataKeyHelper.getPartitionKey("other", GROUP), other.toByteArray());
        verify(pd).updatePartitionCache(new Partition(other), true);
    }

    private PartitionEngine groupEngine(PartitionStateMachine machine) throws Exception {
        PartitionEngine group = new PartitionEngine(engine, ShardGroup.from(directGroup));
        PartitionEngineOptions opts = new PartitionEngineOptions();
        opts.setGroupId(GROUP);
        setField(group, "options", opts);
        setField(group, "stateMachine", machine);
        machine.addTaskHandler(group.new TaskHandler());
        engines.put(GROUP, group);
        return group;
    }

    @Test
    public void testDirectDeleteBeforeApplyDoesNotUseRecoveryMarker() throws Exception {
        manager.loadPartition();
        groupEngine(new PartitionStateMachine(GROUP, null));
        engine.deletePartition(GROUP, "graph", true);
        assertFalse(manager.hasPartition("graph", GROUP));
        verify(pd).delPartition("graph", GROUP);
        verify(engine.getBusinessHandler()).deletePartition("graph", GROUP);
        verify(wrapper, never()).put(eq(GROUP), eq(MetadataKeyHelper.getPartitionLogIndexKey()), any());
    }

    private void installSnapshot(PartitionEngine target) throws Exception {
        Path snapshot = folder.newFolder().toPath();
        Files.createDirectory(snapshot.resolve("data"));
        SnapshotReader reader = mock(SnapshotReader.class);
        when(reader.getPath()).thenReturn(snapshot.toString());
        when(wrapper.get(GROUP, MetadataKeyHelper.getPartitionLogIndexKey()))
                .thenReturn(indexBytes(7));
        setField(target, "taskManager", mock(TaskManager.class));
        new SnapshotHandler(target).onSnapshotLoad(reader, 7);
    }

    @Test
    public void snapshotReplacesOnlyItsOwnGroupMembership() throws Exception {
        manager.loadPartition();
        PartitionEngine group = groupEngine(new PartitionStateMachine(GROUP, null));
        Partition sibling = new Partition(partition("graph").toBuilder().setId(GROUP + 1).build());
        manager.getPartitions().get("graph").put(GROUP + 1, sibling);
        persisted.clear();
        persisted.add(partition("survivor"));
        installSnapshot(group);
        assertFalse(manager.hasPartition("graph", GROUP));
        assertSame(sibling, manager.getPartition("graph", GROUP + 1));
        assertTrue(manager.hasPartition("survivor", GROUP));
        verify(pd).invalidPartitionCache("graph", GROUP);
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
        verify(pd, never()).delPartition(anyString(), anyInt());
        verify(engine.getBusinessHandler(), never()).deletePartition(anyString(), anyInt());
    }

    @Test
    public void malformedSnapshotCannotEvictCurrentMembers() throws Exception {
        manager.loadPartition();
        PartitionEngine group = groupEngine(new PartitionStateMachine(GROUP, null));
        persisted.clear();
        persisted.add(partition("survivor"));
        persisted.add(partition("foreign").toBuilder().setId(GROUP + 1).build());
        assertThrows(IllegalStateException.class, () -> installSnapshot(group));
        assertTrue(manager.hasPartition("graph", GROUP));
        assertFalse(manager.hasPartition("survivor", GROUP));
        assertFalse(manager.hasPartition("foreign", GROUP + 1));
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
    }

    @Test
    public void rejectedSnapshotDoesNotAdvanceTheCommittedIndex() throws Exception {
        manager.loadPartition();
        PartitionEngine group = groupEngine(new PartitionStateMachine(GROUP, null));
        setField(group, "taskManager", mock(TaskManager.class));
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, new SnapshotHandler(group));
        Path snapshot = folder.newFolder().toPath();
        Files.createDirectory(snapshot.resolve("data"));
        SnapshotReader reader = mock(SnapshotReader.class);
        when(reader.getPath()).thenReturn(snapshot.toString());
        when(reader.load()).thenReturn(RaftOutter.SnapshotMeta.newBuilder()
                                                 .setLastIncludedIndex(7).setLastIncludedTerm(1).build());
        persisted.clear();
        persisted.add(partition("foreign").toBuilder().setId(GROUP + 1).build());
        assertFalse(machine.onSnapshotLoad(reader));
        assertEquals(0L, machine.getCommittedIndex());
        assertTrue(manager.hasPartition("graph", GROUP));
        persisted.clear();
        persisted.add(partition("survivor"));
        when(wrapper.get(GROUP, MetadataKeyHelper.getPartitionLogIndexKey())).thenReturn(indexBytes(7));
        assertTrue(machine.onSnapshotLoad(reader));
        assertEquals(7L, machine.getCommittedIndex());
        assertTrue(manager.hasPartition("survivor", GROUP));
    }

    @Test
    public void appliedRangeCannotQueueARegistrationBehindADrop() throws Exception {
        manager.loadPartition();
        manager.addPartitionChangedListener(engine);
        PartitionStateMachine leader = new PartitionStateMachine(GROUP, null);
        PartitionEngine group = groupEngine(leader);
        Node node = mock(Node.class);
        when(node.isLeader(false)).thenReturn(true);
        setField(group, "raftNode", node);
        leader.onLeaderStart(1);
        List<RaftOperation> queued = new ArrayList<>();
        doAnswer(call -> {
            Task task = call.getArgument(0);
            queued.add(((DefaultRaftClosure) task.getDone()).getOperation());
            return null;
        }).when(node).apply(any());

        // A local registration must still propose a sync.
        manager.updatePartition(partition("graph"), true);
        assertEquals(RaftOperation.SYNC_PARTITION, queued.remove(0).getOp());
        UpdatePartitionRequest change = new UpdatePartitionRequest();
        change.setGraphName("graph");
        change.setPartitionId(GROUP);
        change.setEndKey(50);
        apply(leader, 6, RaftOperation.create(RaftOperation.RAFT_UPDATE_PARTITION, change));
        var changed = manager.getPartition("graph", GROUP).getProtoObj();
        assertEquals(50, changed.getEndKey());
        verify(wrapper).put(GROUP, MetadataKeyHelper.getPartitionLogIndexKey(), indexBytes(6));

        // The drop was already queued at 7. A follower installs that checkpoint
        // and receives whatever the leader proposed while applying entry 6.
        PartitionStateMachine follower = new PartitionStateMachine(GROUP, null);
        persisted.clear();
        persisted.add(partition("survivor"));
        installSnapshot(groupEngine(follower));
        assertFalse(manager.hasPartition("graph", GROUP));
        long index = 7;
        for (RaftOperation operation : queued) {
            apply(follower, ++index, operation);
        }
        assertFalse("late proposals after drop: " + queued.size(), manager.hasPartition("graph", GROUP));
        assertTrue(queued.isEmpty());

        // Recreating the graph can legitimately send exactly the same metadata.
        apply(follower, 8, RaftOperation.create(RaftOperation.SYNC_PARTITION, changed));
        apply(follower, 9, RaftOperation.create(RaftOperation.SYNC_PARTITION, partition("new")));
        assertEquals(changed, manager.getPartition("graph", GROUP).getProtoObj());
        assertTrue(manager.hasPartition("new", GROUP));
        assertTrue(manager.hasPartition("survivor", GROUP));
    }

    @Test
    public void testSnapshotMarkerCannotCoverLaterEntries() throws Exception {
        PartitionEngine group = groupEngine(new PartitionStateMachine(GROUP, null));
        byte[] key = MetadataKeyHelper.getPartitionLogIndexKey();
        when(wrapper.get(GROUP, key)).thenReturn(indexBytes(3), indexBytes(12));
        group.onPartitionsLoaded(7);
        verify(wrapper, never()).put(eq(GROUP), eq(key), any());
        group.onPartitionsLoaded(7);
        verify(wrapper).put(GROUP, key, indexBytes(7));
    }

    private static byte[] indexBytes(long index) {
        return ByteBuffer.allocate(Long.BYTES).putLong(index).array();
    }

    @Test
    public void testReplayedRangeCleanWithMissingPartitionDoesNotDropRows() throws Exception {
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, null);
        PartitionEngine group = groupEngine(machine);
        when(wrapper.get(GROUP, MetadataKeyHelper.getPartitionLogIndexKey())).thenReturn(indexBytes(7));
        group.onPartitionsLoaded(7);
        CleanDataRequest clean = new CleanDataRequest();
        clean.setGraphName("graph");
        clean.setPartitionId(GROUP);
        clean.setCleanType(CleanType.CLEAN_TYPE_EXCLUDE_RANGE);
        clean.setKeyEnd(10);
        apply(machine, 5, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        verify(engine.getBusinessHandler(), never()).deletePartition("graph", GROUP);
        clean.setDeletePartition(true);
        apply(machine, 6, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        verify(engine.getBusinessHandler()).deletePartition("graph", GROUP);
        verify(pd, never()).delPartition(anyString(), anyInt());
    }

    @Test
    public void missingMemberDoesNotAuthorizeAnUnrelatedClean() throws Exception {
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, null);
        PartitionEngine group = groupEngine(machine);
        setField(group, "startupLogEnd", 7L);
        CleanDataRequest clean = new CleanDataRequest();
        clean.setGraphName("graph");
        clean.setPartitionId(GROUP);
        clean.setKeyEnd(50);
        clean.setCleanType(CleanType.CLEAN_TYPE_EXCLUDE_RANGE);
        apply(machine, 5, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        clean.setDeletePartition(true);
        clean.setCleanType(CleanType.CLEAN_TYPE_KEEP_RANGE);
        apply(machine, 6, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        clean.setCleanType(CleanType.CLEAN_TYPE_EXCLUDE_RANGE);
        byte[] key = MetadataKeyHelper.getPartitionKey("graph", GROUP);
        when(wrapper.get(GROUP, key)).thenReturn(partition("graph").toByteArray()).thenReturn(null);
        apply(machine, 7, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        apply(machine, 8, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        verify(wrapper).get(GROUP, key);
        verify(engine.getBusinessHandler(), never()).deletePartition(anyString(), anyInt());
        verify(wrapper, never()).put(eq(GROUP), eq(MetadataKeyHelper.getPartitionLogIndexKey()), any());
    }

    @Test
    public void testCatchingUpLeaderDoesNotSendOldCleanToPd() throws Exception {
        persisted.add(partition("other"));
        manager.loadPartition();
        replaceEngineField("dataManager", mock(DataManager.class));
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, null);
        PartitionEngine group = groupEngine(machine);
        Node node = mock(Node.class);
        when(node.isLeader(false)).thenReturn(true);
        setField(group, "raftNode", node);
        CleanDataRequest clean = new CleanDataRequest();
        clean.setGraphName("graph");
        clean.setPartitionId(GROUP);
        clean.setCleanType(CleanType.CLEAN_TYPE_EXCLUDE_RANGE);
        clean.setKeyEnd(partition("graph").getEndKey());
        clean.setDeletePartition(true);
        apply(machine, 5, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        assertFalse(group.hasPartition("graph"));
        assertTrue(group.hasPartition("other"));
        verify(pd, never()).delPartition("graph", GROUP);
        verify(pd, never()).reportTask(any());

        machine.onLeaderStart(2);
        manager.applyPartition(partition("graph"));
        apply(machine, 6, RaftOperation.create(RaftOperation.IN_CLEAN_OP, clean));
        verify(pd).delPartition("graph", GROUP);
        verify(pd).reportTask(any());
    }

    @Test
    public void testRejectedSubmissionIsNotRetainedForLeaderStart() throws Exception {
        PartitionEngine group = groupEngine(new PartitionStateMachine(GROUP, null));
        Node node = mock(Node.class);
        when(node.isLeader(false)).thenReturn(true);
        setField(group, "raftNode", node);
        doThrow(new IllegalStateException("submission failed")).when(node).apply(any());
        assertThrows(IllegalStateException.class, () -> engine.onChanged(new Partition(partition("graph"))));
        Field pending = PartitionEngine.class.getDeclaredField("savedBeforeStart");
        pending.setAccessible(true);
        assertTrue(((Map<?, ?>) pending.get(group)).isEmpty());
    }

    @Test
    public void testFailedRangeSaveRetainsOldRangeAndProgress() throws Exception {
        manager.loadPartition();
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, null);
        groupEngine(machine);
        UpdatePartitionRequest request = new UpdatePartitionRequest();
        request.setGraphName("graph");
        request.setPartitionId(GROUP);
        request.setEndKey(50);
        request.setWorkState(Metapb.PartitionState.PState_Offline);
        byte[] key = MetadataKeyHelper.getPartitionKey("graph", GROUP);
        doThrow(new IllegalStateException("write failed")).doNothing()
                .when(wrapper).put(eq(GROUP), eq(key), any(byte[].class));
        var operation = RaftOperation.create(RaftOperation.RAFT_UPDATE_PARTITION, request);
        Iterator iterator = entry(5, operation);
        machine.onApply(iterator);
        verify(iterator).setErrorAndRollback(eq(1L), any());
        assertEquals(0, machine.getApplyingIndex());
        assertEquals(0, machine.getCommittedIndex());
        assertEquals(partition("graph"), manager.getPartition("graph", GROUP).getProtoObj());
        verify(wrapper, never()).put(eq(GROUP), eq(MetadataKeyHelper.getPartitionLogIndexKey()), any());
        var updated = partition("graph").toBuilder().setEndKey(50).setState(request.getWorkState()).build();
        verify(wrapper).put(GROUP, key, updated.toByteArray());
        verify(pd, never()).updatePartitionCache(any(), any());
        apply(machine, 5, operation);
        verify(wrapper, times(2)).put(GROUP, key, updated.toByteArray());
        verify(pd).updatePartitionCache(new Partition(updated), false);
        verify(wrapper).put(GROUP, MetadataKeyHelper.getPartitionLogIndexKey(), indexBytes(5));
    }

    private static void apply(PartitionStateMachine machine, long index, RaftOperation operation) {
        machine.onApply(entry(index, operation));
        assertEquals(index, machine.getCommittedIndex());
    }

    private static Iterator entry(long index, RaftOperation operation) {
        Iterator iterator = mock(Iterator.class);
        when(iterator.hasNext()).thenReturn(true, false);
        when(iterator.getIndex()).thenReturn(index);
        when(iterator.getData()).thenReturn(ByteBuffer.wrap(operation.getValues()));
        return iterator;
    }

    @Test
    public void testAppliedMarkerIsScopedToHandlersAndSuppressesDuplicate() throws Exception {
        PartitionStateMachine machine = new PartitionStateMachine(GROUP, null);
        PartitionEngine group = groupEngine(machine);
        var sync = RaftOperation.create(RaftOperation.SYNC_PARTITION, partition("graph"));
        var caller = Executors.newSingleThreadExecutor();
        try {
            doAnswer(call -> {
                assertEquals(8, machine.getApplyingIndex());
                assertEquals(0L, caller.submit(machine::getApplyingIndex).get(3, TimeUnit.SECONDS).longValue());
                return null;
            }).when(pd).updatePartitionCache(any(), eq(true));
            apply(machine, 8, sync);
            apply(machine, 8, sync);
        } finally {
            caller.shutdownNow();
        }
        verify(pd, times(1)).updatePartitionCache(any(), eq(true));
        verify(wrapper).put(GROUP, MetadataKeyHelper.getPartitionLogIndexKey(), indexBytes(8));
        assertFalse(group.isAppliedAgain());
        assertEquals(0, machine.getApplyingIndex());
    }

    @Test
    public void testPartitionDroppedDuringRecoveryIsRemoved() throws Exception {
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of());
        manager.loadPartition();
        doThrow(new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "Graph was dropped"))
                .when(pd).getPartitionByIDForRecovery("graph", GROUP);
        List<Partition> removed = new ArrayList<>();

        manager.syncPartitionsFromPD(removed::add);

        assertEquals(1, removed.size());
        assertFalse(manager.hasPartition("graph", GROUP));
        verify(wrapper).delete(GROUP, MetadataKeyHelper.getPartitionKey("graph", GROUP));
    }

    @Test
    public void testNullDirectGroupPreservesMetadata() {
        directGroup = null;
        assertRecoveryBlocked();
    }

    @Test
    public void testPdFailurePreservesMetadata() {
        when(pd.getShardGroupDirect(GROUP)).thenThrow(new IllegalStateException("PD unavailable"));
        assertRecoveryBlocked();
    }

    @Test
    public void testCorruptDirectGroupsPreserveMetadata() {
        for (Metapb.ShardGroup corrupt : List.of(group(SELF).toBuilder().setId(1).build(),
                group(), group(0L), group(SELF, SELF), group(SELF).toBuilder()
                .setShards(0, Metapb.Shard.newBuilder().setStoreId(SELF)
                                          .setRole(Metapb.ShardRole.None)).build())) {
            directGroup = corrupt;
            assertRecoveryBlocked();
        }
    }

    @Test
    public void testMissingOrMismatchedPdPartitionPreservesMetadata() throws Exception {
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenReturn(null);
        assertRecoveryBlocked();
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenReturn(new Partition(partition("wrong")));
        assertRecoveryBlocked();
    }

    @Test
    public void testPdPartitionFailurePreservesMetadata() throws Exception {
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenThrow(new IllegalStateException("PD unavailable"));
        assertRecoveryBlocked();
    }

    @Test
    public void testRunningEngineIsNotOverwritten() {
        PartitionEngine running = mock(PartitionEngine.class);
        ShardGroup observed = ShardGroup.from(group(SELF));
        when(running.getShardGroup()).thenReturn(observed);
        engines.put(GROUP, running);
        Metapb.ShardGroup original = localGroup.get();

        manager.loadPartition();

        assertSame(original, localGroup.get());
        assertSame(observed, running.getShardGroup());
        verify(wrapper, never()).put(eq(GROUP), eq(MetadataKeyHelper.getShardGroupKey(GROUP)),
                                    any(byte[].class));
    }

    @Test
    public void testPdExclusionBlocksRecoveryWithoutRetiringData() {
        directGroup = group(1L);
        assertRecoveryBlocked();
        assertFalse(manager.hasPartition("graph", GROUP));
    }

    @Test
    public void testNoPersistentPartitionDoesNotRefreshGroup() {
        persisted.clear();
        manager.loadPartition();
        verify(pd, never()).getShardGroupDirect(GROUP);
        verify(wrapper, never()).put(anyInt(), any(byte[].class), any(byte[].class));
    }

    @Test
    public void testLearnerWithoutLeaderCanRecoverStartupMetadata() {
        directGroup = group(SELF).toBuilder().setShards(0, Metapb.Shard.newBuilder()
                .setStoreId(SELF).setRole(Metapb.ShardRole.Learner)).build();
        manager.loadPartition();
        assertEquals(directGroup, localGroup.get());

        List<String> peers = manager.getPartitionPeers(ShardGroup.from(directGroup));
        assertEquals(List.of(SELF_ADDRESS + "::100/learner"), peers);
        com.alipay.sofa.jraft.conf.Configuration initial =
                new com.alipay.sofa.jraft.conf.Configuration();
        assertTrue(initial.parse(String.join(",", peers)));
        assertTrue(initial.listPeers().isEmpty());
        assertEquals(SELF_ADDRESS, initial.listLearners().get(0).getEndpoint().toString());
    }

    @Test
    public void testDefaultProviderPreservesRecoveryLookupErrors() throws Exception {
        PDClient client = mock(PDClient.class);
        DefaultPdProvider provider = mock(DefaultPdProvider.class, CALLS_REAL_METHODS);
        Field clientField = DefaultPdProvider.class.getDeclaredField("pdClient");
        clientField.setAccessible(true);
        clientField.set(provider, client);
        PDException missing = new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "Graph was dropped");
        when(client.getPartitionByIdDirect("graph", GROUP)).thenThrow(missing);
        assertSame(missing, assertThrows(PDException.class,
                                        () -> provider.getPartitionByIDForRecovery("graph", GROUP)));
        PDException failed = new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE, "RPC failed");
        doThrow(failed).when(client).getPartitionByIdDirect("graph", GROUP);
        assertSame(failed, assertThrows(PDException.class,
                                       () -> provider.getPartitionByIDForRecovery("graph", GROUP)));
        doReturn(new KVPair<>(partition("graph"), Metapb.Shard.getDefaultInstance()))
                .when(client).getPartitionByIdDirect("graph", GROUP);
        assertEquals("graph", provider.getPartitionByIDForRecovery("graph", GROUP).getGraphName());
    }

    @Test
    public void testDroppedGraphDoesNotBlockOtherGraphRecovery() throws Exception {
        persisted.add(partition("other-graph"));
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenThrow(
                new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "Graph was dropped"));
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of(new Partition(partition("other-graph"))));
        writeDurableSelfConfiguration();
        engine.stateChanged(metadata.getStore(), Metapb.StoreState.Offline, Metapb.StoreState.Up);
        assertNotNull(engine.getPartitionEngine(GROUP));
        assertNotNull(engine.getPartitionEngine(GROUP).waitForLeader(5000));
        awaitLeaderPublication();
        verify(heartbeat, never()).requestExit(anyInt());
        assertFalse(manager.hasPartition("graph", GROUP));
        assertTrue(manager.hasPartition("other-graph", GROUP));
        assertEquals(List.of(JRaftUtils.getPeerId(SELF_ADDRESS)),
                     engine.getPartitionEngine(GROUP).getRaftNode().listPeers());
        assertEquals(SELF, localGroup.get().getShards(0).getStoreId());
        assertEquals(1, localGroup.get().getShardsCount());
        assertEquals(2, persisted.size());
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
        verify(metadata, never()).removePartitionStore(anyInt());
    }

    @Test
    public void testAllDroppedGraphsKeepPathsWithoutStartingEngineOrExitingStore() throws Exception {
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenThrow(
                new PDException(Pdpb.ErrorType.NOT_FOUND_VALUE, "Graph was dropped"));
        when(pd.getPartitionsByStore(SELF)).thenReturn(List.of());
        Metapb.ShardGroup original = localGroup.get();
        engine.stateChanged(metadata.getStore(), Metapb.StoreState.Offline, Metapb.StoreState.Up);
        assertFalse(manager.hasPartition("graph", GROUP));
        assertTrue(engines.isEmpty());
        assertSame(original, localGroup.get());
        assertEquals(1, persisted.size());
        verify(heartbeat, never()).requestExit(anyInt());
        verify(wrapper, never()).put(anyInt(), any(byte[].class), any(byte[].class));
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
        verify(metadata, never()).removePartitionStore(anyInt());
        assertTrue(Files.isDirectory(data.resolve("raft/00000/log")));
    }

    @Test
    public void testFailedPdLookupDoesNotBecomeDroppedGraph() throws Exception {
        when(pd.getPartitionByIDForRecovery("graph", GROUP)).thenThrow(
                new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE, "RPC failed"));
        assertRecoveryBlocked();
    }

    @Test
    public void testBlockedRecoveryLogsItsReasonBeforeStoreExits() {
        IllegalStateException cause = new IllegalStateException("PD is unavailable");
        doThrow(cause).when(pd).getShardGroupDirect(GROUP);
        List<Throwable> errors = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("recovery-exit", null, null, true,
                                                         Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel() == Level.ERROR) {
                    errors.add(event.getThrown());
                }
            }
        };
        Logger logger = (Logger) LogManager.getLogger(HgStoreEngine.class);
        appender.start();
        logger.addAppender(appender);
        try {
            engine.stateChanged(metadata.getStore(), Metapb.StoreState.Offline,
                                Metapb.StoreState.Up);
        } finally {
            logger.removeAppender(appender);
            appender.stop();
        }
        verify(heartbeat).requestExit(0);
        assertEquals(1, errors.size());
        assertTrue(errors.get(0) instanceof PartitionManager.InvalidShardException);
        assertSame(cause, errors.get(0).getCause());
    }

    @Test
    public void testEmptyRaftLogPreservesLearnerRoleWhenStartingNode() throws Exception {
        directGroup = group(1L, SELF).toBuilder().setShards(1, Metapb.Shard.newBuilder()
                .setStoreId(SELF).setRole(Metapb.ShardRole.Learner)).build();
        try (var logs = Files.list(data.resolve("raft/00000/log"))) {
            assertEquals(0L, logs.count());
        }
        manager.loadPartition();
        engine.restoreLocalPartitionEngine();
        PartitionEngine restored = engine.getPartitionEngine(GROUP);
        assertNotNull("A persisted learner must use the normal recovery startup path", restored);
        Configuration observed = ((NodeImpl) restored.getRaftNode()).getCurrentConf();
        assertFalse(observed.getPeers().contains(JRaftUtils.getPeerId(SELF_ADDRESS)));
        assertEquals(List.of(JRaftUtils.getPeerId(OTHER_ADDRESS)), observed.listPeers());
        assertEquals(List.of(JRaftUtils.getPeerId(SELF_ADDRESS)), observed.listLearners());
        assertFalse(restored.getRaftNode().isLeader());
    }

    private void awaitLeaderPublication() throws InterruptedException {
        // waitForLeader can return before the asynchronously dispatched onLeaderStart callback.
        // Let its configuration publication pass the last Node access before tearing down the node.
        assertTrue("Leader callback must publish its configuration before shutdown",
                   leaderPublication.await(5, TimeUnit.SECONDS));
    }

    private void writeDurableSelfConfiguration() throws Exception {
        LogStorage storage = new RocksDBLogStorage(data.resolve("raft/00000/log").toString(), new RaftOptions());
        LogStorageOptions logOptions = new LogStorageOptions();
        logOptions.setGroupId("hg_0");
        logOptions.setConfigurationManager(new ConfigurationManager());
        logOptions.setLogEntryCodecFactory(LogEntryV2CodecFactory.getInstance());
        assertTrue(storage.init(logOptions));
        try {
            LogEntry conf = new LogEntry(EntryType.ENTRY_TYPE_CONFIGURATION);
            conf.setId(new LogId(1, 1));
            conf.setPeers(List.of(JRaftUtils.getPeerId(SELF_ADDRESS)));
            assertTrue(storage.appendEntry(conf));
        } finally {
            storage.shutdown();
        }
    }

    private void assertRecoveryBlocked() {
        Metapb.ShardGroup original = localGroup.get();
        assertThrows(PartitionManager.InvalidShardException.class, manager::loadPartition);
        assertSame(original, localGroup.get());
        assertEquals(1, persisted.size());
        verify(wrapper, never()).put(anyInt(), any(byte[].class), any(byte[].class));
        verify(wrapper, never()).delete(anyInt(), any(byte[].class));
        verify(metadata, never()).removePartitionStore(anyInt());
    }

    private void replaceEngineField(String name, Object value) throws Exception {
        Field field = HgStoreEngine.class.getDeclaredField(name);
        field.setAccessible(true);
        originalFields.put(name, field.get(engine));
        field.set(engine, value);
    }

    private static Object leaderChangedEvent(PartitionEngine partition) throws Exception {
        Field event = PartitionEngine.class.getDeclaredField("leaderChangedEvent");
        event.setAccessible(true);
        return event.get(partition);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Metapb.Partition partition(String graph) {
        return Metapb.Partition.newBuilder().setId(GROUP).setGraphName(graph)
                               .setEndKey(65535).setState(Metapb.PartitionState.PState_Normal).build();
    }

    private static Metapb.ShardGroup group(long... stores) {
        Metapb.ShardGroup.Builder group = Metapb.ShardGroup.newBuilder().setId(GROUP);
        for (long id : stores) {
            group.addShards(Metapb.Shard.newBuilder().setStoreId(id)
                                  .setRole(Metapb.ShardRole.Follower));
        }
        return group.build();
    }

    private static Store store(long id, String address) {
        Store store = new Store();
        store.setId(id);
        store.setRaftAddress(address);
        return store;
    }
}
