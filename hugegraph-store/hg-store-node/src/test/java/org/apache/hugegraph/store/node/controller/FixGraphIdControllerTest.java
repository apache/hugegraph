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

package org.apache.hugegraph.store.node.controller;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.rocksdb.access.RocksDBOptions;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.rocksdb.access.SessionOperator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.business.InnerKeyCreator;
import org.apache.hugegraph.store.meta.GraphIdManager;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.meta.Partition;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.StoreMetadata;
import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.apache.hugegraph.store.util.HgStoreException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.rocksdb.RocksDB;
import org.springframework.beans.BeanUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

import com.google.protobuf.Int64Value;
import com.google.protobuf.InvalidProtocolBufferException;

public class FixGraphIdControllerTest {

    private static final int PARTITION_ID = 1;
    private static final int GRAPH_ID = 5;
    private static final String GRAPH = "graph-a";

    private enum Repair {
        DELETE, MAPPING, NEXT_ID
    }

    private FixGraphIdController controller;
    private HgStoreEngine storeEngine;
    private BusinessHandlerImpl handler;
    private RocksDBSession session;
    private SessionOperator operator;

    @BeforeEach
    public void setUp() {
        this.session = mock(RocksDBSession.class);
        this.operator = mock(SessionOperator.class);
        when(this.session.sessionOp()).thenReturn(this.operator);

        this.handler = mock(BusinessHandlerImpl.class);
        when(this.handler.getSession(PARTITION_ID)).thenReturn(this.session);
        this.storeEngine = BeanUtils.instantiateClass(HgStoreEngine.class);
        ReflectionTestUtils.setField(this.storeEngine, "businessHandler", this.handler);
        this.storeEngine.getPartitionEngines().put(PARTITION_ID, mock(PartitionEngine.class));
        HgStoreNodeService nodeService = mock(HgStoreNodeService.class);
        when(nodeService.getStoreEngine()).thenReturn(this.storeEngine);
        this.controller = new FixGraphIdController();
        ReflectionTestUtils.setField(this.controller, "nodeService", nodeService);
    }

    @ParameterizedTest
    @ValueSource(ints = {GRAPH_ID, 65534})
    public void testDeleteGraphIdCommitsAndReturnsBorrowedSession(int id, @TempDir Path tempDir) {
        byte[] target = new byte[]{(byte) (id >> Byte.SIZE), (byte) id, 1};
        int nextId = id + 1;
        byte[] neighbor = new byte[]{(byte) (nextId >> Byte.SIZE), (byte) nextId, 1};
        byte[] value = new byte[]{7};

        try (var owner = repairDb(tempDir);
             var borrowed = owner.clone()) {
            when(this.handler.getSession(PARTITION_ID)).thenReturn(borrowed);
            owner.checkTable("g+v");
            owner.checkTable("g+oe");
            var seed = owner.sessionOp();
            seed.prepare();
            for (String table : new String[]{"g+v", "g+oe"}) {
                seed.put(table, target, value);
                seed.put(table, neighbor, value);
            }
            seed.commit();

            Assertions.assertEquals("OK", this.controller.deleteGraphId(PARTITION_ID, id));

            for (String table : new String[]{"g+v", "g+oe"}) {
                Assertions.assertNull(seed.get(table, target));
                Assertions.assertArrayEquals(value, seed.get(table, neighbor));
            }
            Assertions.assertFalse(owner.tableIsExist("g+index"));
            Assertions.assertEquals(1, owner.getRefCount());
        }
    }

    @Test
    public void testDeleteGraphIdRollsBackNativeBatchAfterCommitFailure(@TempDir Path tempDir) {
        byte[] key = new byte[]{0, GRAPH_ID, 1};
        byte[] value = new byte[]{7};
        try (var owner = repairDb(tempDir); var borrowed = spy(owner.clone())) {
            owner.checkTable("g+v");
            owner.checkTable("g+oe");
            var seed = owner.sessionOp();
            seed.prepare();
            seed.put("g+v", key, value);
            seed.put("g+oe", key, value);
            seed.commit();

            var operator = spy(borrowed.sessionOp());
            doReturn(operator).when(borrowed).sessionOp();
            IllegalStateException failure = new IllegalStateException("write failed");
            doThrow(failure).when(operator).commit();
            when(this.handler.getSession(PARTITION_ID)).thenReturn(borrowed);

            Assertions.assertSame(failure, Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID)));

            Assertions.assertArrayEquals(value, seed.get("g+v", key));
            Assertions.assertArrayEquals(value, seed.get("g+oe", key));
            Assertions.assertEquals(1, owner.getRefCount());
            var lock = (ReentrantReadWriteLock) ReflectionTestUtils.getField(owner, "cfHandleLock");
            Assertions.assertEquals(0, lock.getReadHoldCount());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 65535, 65536})
    public void testDeleteGraphIdRejectsUnboundedOrTruncatedPrefixes(int id) throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(this.controller).build();

        mvc.perform(get("/fix/delete_graph_id/{partition}/{graph_id}", PARTITION_ID, id))
           .andExpect(status().isBadRequest());
        verify(this.handler, never()).getSession(PARTITION_ID);
    }

    @Test
    public void testGraphIdRepairsRejectMissingLocalPartition() throws Exception {
        int missingPartition = PARTITION_ID + 1;
        MockMvc mvc = MockMvcBuilders.standaloneSetup(this.controller).build();

        mvc.perform(get("/fix/delete_graph_id/{partition}/{graph_id}", missingPartition, GRAPH_ID))
           .andExpect(status().isNotFound());
        mvc.perform(post("/fix/update_graph_id/{partition_id}", missingPartition)
                            .contentType(MediaType.APPLICATION_JSON).content("{\"graph-a\":5}"))
           .andExpect(status().isNotFound());
        mvc.perform(put("/fix/update_next_id/{partition_id}/{graph_id}", missingPartition, GRAPH_ID))
           .andExpect(status().isNotFound());
        verify(this.handler, never()).getSession(anyInt());
        verify(this.handler, never()).getKeyCreator();
    }

    private String runRepair(Repair repair) throws IOException {
        return switch (repair) {
            case DELETE -> this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID);
            case MAPPING -> this.controller.updateGraphId(PARTITION_ID, Map.of(GRAPH, (long) GRAPH_ID));
            case NEXT_ID -> this.controller.updateMaxGraphId(PARTITION_ID, Long.MAX_VALUE);
        };
    }

    @ParameterizedTest
    @CsvSource({"DELETE,false", "DELETE,true", "MAPPING,false", "MAPPING,true",
                "NEXT_ID,false", "NEXT_ID,true"})
    public void testRepairRejectsPartitionRemovedBeforeBorrow(Repair operation, boolean replaced)
            throws Exception {
        PartitionEngine partition = this.partitionForRemoval();
        var repair = new FutureTask<>(() -> Assertions.assertThrows(
                ResponseStatusException.class, () -> this.runRepair(operation)));
        doAnswer(invocation -> {
            // The engine is still visible until destroy() returns.
            startAndAwaitBlocked(repair);
            verify(this.handler, never()).getSession(anyInt());
            return null;
        }).when(partition).destroy();
        if (replaced) {
            doAnswer(invocation -> {
                this.storeEngine.getPartitionEngines().put(PARTITION_ID, mock(PartitionEngine.class));
                return null;
            }).when(this.handler).destroyGraphDB(GRAPH, PARTITION_ID);
        }

        this.storeEngine.destroyPartitionEngine(PARTITION_ID, List.of(GRAPH));
        Assertions.assertEquals(HttpStatus.NOT_FOUND, repair.get(5, TimeUnit.SECONDS).getStatus());
        verify(this.handler, never()).getSession(anyInt());
        verify(this.handler, never()).getKeyCreator();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDeleteGraphIdBlocksRemovalThroughSessionClose(boolean failCommit)
            throws Exception {
        PartitionEngine partition = this.partitionForRemoval();
        var removal = this.removal(PARTITION_ID);
        when(this.session.tableIsExist("g+v")).thenReturn(true);

        if (failCommit) {
            doAnswer(invocation -> {
                startAndAwaitBlocked(removal);
                return null;
            }).when(this.session).close();
            var failure = new IllegalStateException("write failed");
            doThrow(failure).when(this.operator).commit();
            Assertions.assertSame(failure, Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID)));
        } else {
            doAnswer(invocation -> {
                startAndAwaitBlocked(removal);
                return this.session;
            }).when(this.handler).getSession(PARTITION_ID);
            Assertions.assertEquals("OK", this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID));
        }
        removal.get(5, TimeUnit.SECONDS);
        InOrder order = inOrder(this.operator, this.session, partition);
        order.verify(this.operator).commit();
        if (failCommit) {
            order.verify(this.operator).rollback();
        }
        order.verify(this.session).close();
        order.verify(partition).removePartition(GRAPH);
        order.verify(partition).destroy();
    }

    @Test
    public void testDeleteGraphIdProceedsDuringUnrelatedRemoval() {
        PartitionEngine partition = this.partitionForRemoval();
        int other = PARTITION_ID + 1;
        this.storeEngine.getPartitionEngines().put(other, mock(PartitionEngine.class));
        when(this.handler.getSession(other)).thenReturn(this.session);
        doAnswer(invocation -> {
            var repair = new FutureTask<>(() -> this.controller.deleteGraphId(other, GRAPH_ID));
            daemonWorker(repair, "unrelated-partition-repair").start();
            Assertions.assertEquals("OK", repair.get(5, TimeUnit.SECONDS));
            return null;
        }).when(partition).destroy();

        this.storeEngine.destroyPartitionEngine(PARTITION_ID, List.of(GRAPH));
        verify(this.handler).getSession(other);
        verify(this.session).close();
    }

    @Test
    public void testWaitingRemovalDoesNotBlockAnotherPartitionRemoval() throws Exception {
        PartitionEngine partition = this.partitionForRemoval();
        int other = PARTITION_ID + 1;
        PartitionEngine unrelated = mock(PartitionEngine.class);
        this.storeEngine.getPartitionEngines().put(other, unrelated);
        var waiting = this.removal(PARTITION_ID);
        var independent = this.removal(other);
        Thread first = daemonWorker(waiting, "waiting-partition-removal");
        Thread second = daemonWorker(independent, "independent-partition-removal");
        doAnswer(invocation -> {
            // Removal must wait for this repair before taking the store monitor.
            startAndAwaitBlocked(first);
            second.start();
            independent.get(5, TimeUnit.SECONDS);
            verify(unrelated).destroy();
            verify(partition, never()).removePartition(GRAPH);
            return this.session;
        }).when(this.handler).getSession(PARTITION_ID);

        try {
            Assertions.assertEquals("OK", this.runRepair(Repair.DELETE));
            waiting.get(5, TimeUnit.SECONDS);
            verify(partition).destroy();
        } finally {
            first.join(5000);
            second.join(5000);
            Assertions.assertFalse(first.isAlive() || second.isAlive());
        }
    }

    @Test
    public void testWaitingShardRemovalLeavesReplacementUntouched() throws Exception {
        PartitionEngine original = this.partitionForRemoval();
        PartitionEngine replacement = mock(PartitionEngine.class);
        var metadata = this.storeEngine.getPartitionManager().getStoreMetadata();
        var staleRemoval = new FutureTask<>(() -> this.storeEngine.handleShardGroupOp(
                PARTITION_ID, List.of()), null);
        doAnswer(invocation -> {
            startAndAwaitBlocked(staleRemoval);
            verify(original, never()).getPartitions();
            return null;
        }).when(original).removePartition(GRAPH);
        doAnswer(invocation -> {
            this.storeEngine.getPartitionEngines().put(PARTITION_ID, replacement);
            return null;
        }).when(metadata).removePartitionStore(PARTITION_ID);

        this.storeEngine.destroyPartitionEngine(PARTITION_ID, List.of(GRAPH));
        staleRemoval.get(5, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, this.storeEngine.getPartitionEngine(PARTITION_ID));
        verifyNoInteractions(replacement);
        verify(original).getPartitions();
        verify(original, never()).shutdown();
        verify(metadata).removePartitionStore(PARTITION_ID);
        verify(this.handler).destroyGraphDB(GRAPH, PARTITION_ID);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testShardRemovalDestroysGroupWithOrWithoutGraphs(boolean hasGraph) {
        PartitionEngine partition = this.partitionForRemoval();
        if (hasGraph) {
            when(partition.getPartitions()).thenReturn(Map.of(GRAPH, mock(Partition.class)))
                                           .thenReturn(Map.of());
        }

        this.storeEngine.handleShardGroupOp(PARTITION_ID, List.of());
        Assertions.assertNull(this.storeEngine.getPartitionEngine(PARTITION_ID));
        verify(partition).destroy();
        verify(partition, never()).shutdown();
        verify(this.handler).destroyGraphDB(hasGraph ? GRAPH : "", PARTITION_ID);
        verify(this.storeEngine.getPartitionManager().getStoreMetadata()).removePartitionStore(PARTITION_ID);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEmptyShardDepartureHandlesSyncDuringDestroy(boolean replaced) {
        PartitionEngine original = this.partitionForRemoval();
        PartitionEngine replacement = mock(PartitionEngine.class);
        var metadata = this.storeEngine.getPartitionManager().getStoreMetadata();
        Map<String, Partition> graphs = new LinkedHashMap<>();
        when(original.getPartitions()).thenAnswer(invocation -> new LinkedHashMap<>(graphs));
        doAnswer(invocation -> {
            // The empty check has already selected destroy(), which joins the follower.
            Assertions.assertTrue(graphs.isEmpty());
            graphs.put("during-destroy", mock(Partition.class));
            if (replaced) {
                this.storeEngine.getPartitionEngines().put(PARTITION_ID, replacement);
            }
            return null;
        }).when(original).destroy();
        doAnswer(invocation -> {
            Assertions.assertSame(original, this.storeEngine.getPartitionEngine(PARTITION_ID));
            graphs.remove("during-destroy");
            return null;
        }).when(original).removePartition("during-destroy");

        this.storeEngine.handleShardGroupOp(PARTITION_ID, List.of());
        verify(original).destroy();
        verify(this.handler, never()).deletePartition(anyString(), anyInt());
        if (replaced) {
            Assertions.assertSame(replacement, this.storeEngine.getPartitionEngine(PARTITION_ID));
            verifyNoInteractions(replacement);
            verify(original, times(2)).getPartitions();
            Assertions.assertTrue(graphs.containsKey("during-destroy"));
            verify(this.handler, never()).destroyGraphDB(anyString(), anyInt());
            verify(metadata, never()).removePartitionStore(PARTITION_ID);
        } else {
            Assertions.assertTrue(graphs.isEmpty());
            Assertions.assertNull(this.storeEngine.getPartitionEngine(PARTITION_ID));
            InOrder order = inOrder(original, this.handler, metadata);
            order.verify(original).destroy();
            order.verify(original).removePartition("during-destroy");
            order.verify(this.handler).destroyGraphDB("", PARTITION_ID);
            order.verify(metadata).removePartitionStore(PARTITION_ID);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testShardDepartureDrainsLateGraphsOnlyOnCurrentEngine(boolean replaced) {
        PartitionEngine original = this.partitionForRemoval();
        PartitionEngine replacement = mock(PartitionEngine.class);
        Map<String, Partition> graphs = new LinkedHashMap<>();
        var row = mock(Partition.class);
        graphs.put(GRAPH, row);
        when(original.getPartitions()).thenAnswer(invocation -> new LinkedHashMap<>(graphs));
        doAnswer(invocation -> {
            String graph = invocation.getArgument(0);
            graphs.remove(graph);
            if (GRAPH.equals(graph)) {
                graphs.put("late", row);
            }
            return null;
        }).when(original).removePartition(anyString());
        doAnswer(invocation -> {
            graphs.put("during-drain", row);
            if (replaced) {
                this.storeEngine.getPartitionEngines().put(PARTITION_ID, replacement);
            }
            return null;
        }).when(original).shutdown();

        this.storeEngine.handleShardGroupOp(PARTITION_ID, List.of());
        verify(original).shutdown();
        verify(this.handler).dbCompaction(GRAPH, PARTITION_ID);
        verify(this.handler, never()).destroyGraphDB(anyString(), anyInt());
        if (replaced) {
            Assertions.assertSame(replacement, this.storeEngine.getPartitionEngine(PARTITION_ID));
            verifyNoInteractions(replacement);
            verify(original, times(2)).getPartitions();
            Assertions.assertEquals(List.of("late", "during-drain"), List.copyOf(graphs.keySet()));
        } else {
            Assertions.assertTrue(graphs.isEmpty());
            Assertions.assertNull(this.storeEngine.getPartitionEngine(PARTITION_ID));
            var failure = Assertions.assertThrows(ResponseStatusException.class,
                                                  () -> this.runRepair(Repair.MAPPING));
            Assertions.assertEquals(HttpStatus.NOT_FOUND, failure.getStatus());
            verify(this.handler, never()).getSession(anyInt());
        }
    }

    private FutureTask<Void> removal(int pid) {
        return new FutureTask<>(() -> this.storeEngine.destroyPartitionEngine(pid, List.of(GRAPH)),
                                null);
    }

    private PartitionEngine partitionForRemoval() {
        var manager = mock(PartitionManager.class);
        when(manager.getStoreMetadata()).thenReturn(mock(StoreMetadata.class));
        this.storeEngine.setPartitionManager(manager);
        return this.storeEngine.getPartitionEngine(PARTITION_ID);
    }

    private static Thread daemonWorker(Runnable task, String name) {
        Thread worker = new Thread(task, name);
        worker.setDaemon(true);
        return worker;
    }

    private static void startAndAwaitBlocked(FutureTask<?> task) {
        startAndAwaitBlocked(daemonWorker(task, "partition-lifecycle-contender"));
    }

    private static void startAndAwaitBlocked(Thread contender) {
        contender.start();
        var threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (contender.isAlive() && System.nanoTime() < deadline) {
            var info = threads.getThreadInfo(contender.getId());
            if (info != null && info.getThreadState() == Thread.State.BLOCKED &&
                info.getLockOwnerId() == Thread.currentThread().getId()) {
                return;
            }
            Thread.yield();
        }
        Assertions.fail("Expected the competing operation to wait for this partition");
    }

    @Test
    public void testDeleteGraphIdReleasesSessionWithoutCreatingMissingTables() {
        Assertions.assertEquals("OK", this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID));

        InOrder order = inOrder(this.operator, this.session);
        order.verify(this.operator).prepare();
        order.verify(this.operator).rollback();
        order.verify(this.session).close();
        verify(this.operator, never()).commit();
    }

    private static RocksDBSession repairDb(Path directory) {
        RocksDB.loadLibrary();
        OptionSpace.register("org/apache/hugegraph/store/rocksdb",
                             RocksDBOptions.class.getName());
        return new RocksDBSession(new HugeConfig(Map.of()), directory.toString(),
                                  "diagnostic", 0);
    }

    @Test
    public void testDeleteGraphIdRollsBackWhenEnqueueFails() {
        byte[] prefix = FixGraphIdController.getShortBytes(GRAPH_ID);
        IllegalStateException failure = new IllegalStateException("column family failure");
        when(this.session.tableIsExist("g+v")).thenReturn(true);
        when(this.session.tableIsExist("g+ie")).thenReturn(true);
        doThrow(failure).when(this.operator).deletePrefix("g+ie", prefix);

        Assertions.assertSame(failure, Assertions.assertThrows(
                IllegalStateException.class,
                () -> this.controller.deleteGraphId(PARTITION_ID, GRAPH_ID)));

        InOrder order = inOrder(this.operator, this.session);
        order.verify(this.operator).prepare();
        order.verify(this.operator).deletePrefix("g+v", prefix);
        order.verify(this.operator).deletePrefix("g+ie", prefix);
        order.verify(this.operator).rollback();
        order.verify(this.session).close();
        verify(this.operator, never()).commit();
    }

    @Test
    public void testMetadataRepairsPersistAndReturnBorrowedSessions(@TempDir Path tempDir)
            throws IOException {
        var keyCreator = mock(InnerKeyCreator.class);
        when(this.handler.getKeyCreator()).thenReturn(keyCreator);
        try (var owner = repairDb(tempDir)) {
            when(this.handler.getSession(PARTITION_ID)).thenAnswer(invocation -> owner.clone());
            var op = owner.sessionOp();
            Assertions.assertEquals("OK", this.runRepair(Repair.MAPPING));
            Assertions.assertArrayEquals(Int64Value.of(GRAPH_ID).toByteArray(),
                                         op.get(GraphIdManager.DEFAULT_CF_NAME,
                                                MetadataKeyHelper.getGraphIDKey(GRAPH)));
            verify(this.handler, times(3)).getSession(PARTITION_ID);
            Assertions.assertEquals(1, owner.getRefCount());

            Assertions.assertEquals("OK", this.runRepair(Repair.NEXT_ID));
            Assertions.assertArrayEquals(Int64Value.of(Long.MAX_VALUE).toByteArray(),
                                         op.get(GraphIdManager.DEFAULT_CF_NAME,
                                                MetadataKeyHelper.getCidKey("@GRAPH_ID@")));
            verify(this.handler, times(5)).getSession(PARTITION_ID);
            verify(keyCreator).clearCache(PARTITION_ID);
            Assertions.assertEquals(1, owner.getRefCount());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Repair.class, names = {"MAPPING", "NEXT_ID"})
    public void testMetadataRepairBlocksRemovalThroughCleanup(Repair repair) throws Exception {
        PartitionEngine partition = this.partitionForRemoval();
        var removal = this.removal(PARTITION_ID);
        var keyCreator = mock(InnerKeyCreator.class);
        when(this.handler.getKeyCreator()).thenReturn(keyCreator);
        if (repair == Repair.MAPPING) {
            when(this.operator.scan(GraphIdManager.DEFAULT_CF_NAME, MetadataKeyHelper.getGraphIDKey("")))
                    .thenReturn(mock(ScanIterator.class));
            doAnswer(invocation -> {
                startAndAwaitBlocked(removal);
                return null;
            }).when(keyCreator).clearCache(PARTITION_ID);
        } else {
            doAnswer(invocation -> {
                startAndAwaitBlocked(removal);
                return null;
            }).when(this.session).flush(true);
        }

        Assertions.assertEquals("OK", this.runRepair(repair));
        removal.get(5, TimeUnit.SECONDS);
        InOrder order = inOrder(this.operator, this.session, keyCreator, partition);
        order.verify(this.operator).commit();
        order.verify(this.session).flush(true);
        order.verify(this.session).close();
        if (repair == Repair.MAPPING) {
            order.verify(keyCreator).clearCache(PARTITION_ID);
        }
        order.verify(partition).removePartition(GRAPH);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testUpdateGraphIdInvalidatesCommittedMappingOnFlushFailure(boolean failClose) {
        when(this.operator.scan(GraphIdManager.DEFAULT_CF_NAME, MetadataKeyHelper.getGraphIDKey("")))
                .thenReturn(mock(ScanIterator.class));
        var keyCreator = mock(InnerKeyCreator.class);
        when(this.handler.getKeyCreator()).thenReturn(keyCreator);
        var failure = new IllegalStateException("flush or close failed");
        var cacheFailure = new IllegalStateException("cache invalidation failed");
        if (failClose) {
            doNothing().doNothing().doThrow(failure).when(this.session).close();
        } else {
            doThrow(failure).when(this.session).flush(true);
            doThrow(cacheFailure).when(keyCreator).clearCache(PARTITION_ID);
        }

        Assertions.assertSame(failure, Assertions.assertThrows(
                IllegalStateException.class, () -> this.runRepair(Repair.MAPPING)));
        InOrder order = inOrder(this.operator, this.session, keyCreator);
        order.verify(this.operator).commit();
        order.verify(this.session).flush(true);
        order.verify(this.session).close();
        order.verify(keyCreator).clearCache(PARTITION_ID);
        if (!failClose) {
            Assertions.assertArrayEquals(new Throwable[]{cacheFailure}, failure.getSuppressed());
        }
    }

    @Test
    public void testUpdateGraphIdKeepsCacheOnCommitFailure() {
        when(this.operator.scan(GraphIdManager.DEFAULT_CF_NAME, MetadataKeyHelper.getGraphIDKey("")))
                .thenReturn(mock(ScanIterator.class));
        var failure = new IllegalStateException("commit failed");
        doThrow(failure).when(this.operator).commit();

        Assertions.assertSame(failure, Assertions.assertThrows(
                IllegalStateException.class, () -> this.runRepair(Repair.MAPPING)));
        verify(this.operator).rollback();
        verify(this.session, never()).flush(true);
        verify(this.handler, never()).getKeyCreator();
    }

    @Test
    public void testUpdateGraphIdRejectsNullBeforePartitionLookup() {
        var failure = Assertions.assertThrows(HgStoreException.class, () ->
                this.controller.updateGraphId(PARTITION_ID + 1, Collections.singletonMap(GRAPH, null)));
        Assertions.assertTrue(failure.getMessage().contains("Invalid null graph ID"));
        verify(this.handler, never()).getSession(anyInt());
    }

    @Test
    public void testUpdateGraphIdRejectsIdsOutsideAllocatableDomain() {
        FixGraphIdController controller = new FixGraphIdController();
        long[] invalidGraphIds = {-1L, 65534L, 65536L};

        for (long graphId : invalidGraphIds) {
            String graphName = "invalid-" + graphId;
            Map<String, Long> graphIds =
                    Collections.singletonMap(graphName, graphId);

            HgStoreException exception = Assertions.assertThrows(
                    HgStoreException.class,
                    () -> controller.updateGraphId(0, graphIds));
            Assertions.assertTrue(exception.getMessage().contains("Invalid graph ID"));
            Assertions.assertTrue(exception.getMessage().contains(String.valueOf(graphId)));
            Assertions.assertTrue(exception.getMessage().contains(graphName));
        }
    }

    @Test
    public void testUpdateGraphIdRejectsDuplicateIds() {
        FixGraphIdController controller = new FixGraphIdController();
        Map<String, Long> graphIds = new LinkedHashMap<>();
        graphIds.put("graph-a", 5L);
        graphIds.put("graph-b", 5L);

        HgStoreException exception = Assertions.assertThrows(
                HgStoreException.class,
                () -> controller.updateGraphId(0, graphIds));
        Assertions.assertTrue(exception.getMessage().contains("graph-a"));
        Assertions.assertTrue(exception.getMessage().contains("graph-b"));
        Assertions.assertTrue(exception.getMessage().contains("5"));
    }

    @Test
    public void testGetNextIdClosesSessionAfterReadingValue() throws IOException {
        when(this.operator.get(GraphIdManager.DEFAULT_CF_NAME,
                               MetadataKeyHelper.getCidKey("@GRAPH_ID@")))
                .thenReturn(Int64Value.of(GRAPH_ID).toByteArray());

        Assertions.assertEquals("5", this.controller.getNextId(PARTITION_ID));
        verify(this.session).close();
    }

    @Test
    public void testGetNextIdClosesSessionWhenValueIsMissing() throws IOException {
        Assertions.assertEquals("NOT_FOUND", this.controller.getNextId(PARTITION_ID));
        verify(this.session).close();
    }

    @Test
    public void testGetNextIdClosesSessionWhenValueIsMalformed() {
        when(this.operator.get(GraphIdManager.DEFAULT_CF_NAME,
                               MetadataKeyHelper.getCidKey("@GRAPH_ID@")))
                .thenReturn(new byte[]{8, (byte) 0x80});

        Assertions.assertThrows(InvalidProtocolBufferException.class,
                                () -> this.controller.getNextId(PARTITION_ID));
        verify(this.session).close();
    }

    @Test
    public void testAllGraphIdsClosesSessionAfterReadingGraphAndSlot() {
        ScanIterator graphIds = this.graphIds();
        ScanIterator slots = mock(ScanIterator.class);
        when(this.operator.scan(GraphIdManager.DEFAULT_CF_NAME,
                                MetadataKeyHelper.getCidSlotKeyPrefix("@GRAPH_ID@")))
                .thenReturn(slots);
        when(slots.hasNext()).thenReturn(true, false);
        when(slots.next()).thenReturn(RocksDBSession.BackendColumn.of(
                new byte[]{0}, Int64Value.of(GRAPH_ID).toByteArray()));
        byte[] start = FixGraphIdController.getShortBytes(GRAPH_ID);
        byte[] end = FixGraphIdController.getShortBytes(GRAPH_ID + 1);
        when(this.session.getApproximateDataSize(start, end)).thenReturn(120L);
        when(this.operator.keyCount(start, end, "g+v")).thenReturn(3L);

        Assertions.assertEquals(Map.of(GRAPH_ID, Map.of("size", "120", "graph", GRAPH,
                                                       "count", "3", "has_slot_id", "true")),
                                this.controller.allGraphIds(PARTITION_ID));

        InOrder order = inOrder(graphIds, slots, this.session);
        order.verify(graphIds).close();
        order.verify(slots).close();
        order.verify(this.session).close();
        verify(this.session).close();
    }

    @Test
    public void testAllGraphIdsClosesSessionWhenMetadataReadFails() {
        ScanIterator graphIds = this.graphIds();
        IllegalStateException failure = new IllegalStateException("metadata read failed");
        when(graphIds.hasNext()).thenThrow(failure);

        Assertions.assertSame(failure, Assertions.assertThrows(
                IllegalStateException.class, () -> this.controller.allGraphIds(PARTITION_ID)));

        InOrder order = inOrder(graphIds, this.session);
        order.verify(graphIds).close();
        order.verify(this.session).close();
        verify(this.session).close();
    }

    @Test
    public void testCheckGraphIdClosesSessionAfterReadingSamples() {
        ScanIterator graphIds = this.graphIds();
        ScanIterator vertices = mock(ScanIterator.class);
        ScanIterator edges = mock(ScanIterator.class);
        byte[] start = FixGraphIdController.getShortBytes(GRAPH_ID);
        byte[] end = FixGraphIdController.getShortBytes(GRAPH_ID + 1);
        when(this.session.getApproximateDataSize(start, end)).thenReturn(120L);
        when(this.operator.scan("g+v", start, end, ScanIterator.Trait.SCAN_LT_END))
                .thenReturn(vertices);
        when(this.operator.scan("g+ie", start, end, ScanIterator.Trait.SCAN_LT_END))
                .thenReturn(edges);
        when(vertices.hasNext()).thenReturn(true, false);
        byte[] label = new BytesBuffer().writeId(IdGenerator.of(7L)).bytes();
        when(vertices.next()).thenReturn(RocksDBSession.BackendColumn.of(
                new byte[]{0, GRAPH_ID, 1, 0, 0}, label));

        var result = this.controller.checkGraphId(PARTITION_ID);

        Assertions.assertEquals(Map.of(GRAPH_ID, Map.of("size", "120", "vertex count", "1",
                                                       "in edge count", "0", "graph id", GRAPH,
                                                       "vLabels", "7", "eLabels", "",
                                                       "graphs", "", "samples", "\n")),
                                result);
        InOrder order = inOrder(graphIds, vertices, edges, this.session);
        order.verify(graphIds).close();
        order.verify(vertices).close();
        order.verify(edges).close();
        order.verify(this.session).close();
        verify(this.session).close();
    }

    @Test
    public void testCheckGraphIdPreservesReadErrorWhenSessionCloseFails() {
        this.graphIds();
        ScanIterator vertices = mock(ScanIterator.class);
        byte[] start = FixGraphIdController.getShortBytes(GRAPH_ID);
        byte[] end = FixGraphIdController.getShortBytes(GRAPH_ID + 1);
        when(this.session.getApproximateDataSize(start, end)).thenReturn(120L);
        when(this.operator.scan("g+v", start, end, ScanIterator.Trait.SCAN_LT_END))
                .thenReturn(vertices);
        IllegalStateException readFailure = new IllegalStateException("vertex read failed");
        IllegalStateException closeFailure = new IllegalStateException("session close failed");
        when(vertices.hasNext()).thenThrow(readFailure);
        doThrow(closeFailure).when(this.session).close();

        Assertions.assertSame(readFailure, Assertions.assertThrows(
                IllegalStateException.class, () -> this.controller.checkGraphId(PARTITION_ID)));
        Assertions.assertArrayEquals(new Throwable[]{closeFailure}, readFailure.getSuppressed());

        InOrder order = inOrder(vertices, this.session);
        order.verify(vertices).close();
        order.verify(this.session).close();
        verify(this.session).close();
    }

    private ScanIterator graphIds() {
        ScanIterator graphIds = mock(ScanIterator.class);
        when(this.operator.scan(GraphIdManager.DEFAULT_CF_NAME, MetadataKeyHelper.getGraphIDKey("")))
                .thenReturn(graphIds);
        when(graphIds.hasNext()).thenReturn(true, false);
        when(graphIds.next()).thenReturn(RocksDBSession.BackendColumn.of(
                MetadataKeyHelper.getGraphIDKey(GRAPH), Int64Value.of(GRAPH_ID).toByteArray()));
        return graphIds;
    }
}
