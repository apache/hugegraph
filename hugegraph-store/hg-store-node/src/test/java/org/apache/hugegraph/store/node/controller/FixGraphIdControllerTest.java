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

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.rocksdb.access.SessionOperator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.meta.GraphIdManager;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.apache.hugegraph.store.util.HgStoreException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.test.util.ReflectionTestUtils;

import com.google.protobuf.Int64Value;
import com.google.protobuf.InvalidProtocolBufferException;

public class FixGraphIdControllerTest {

    private static final int PARTITION_ID = 1;
    private static final int GRAPH_ID = 5;
    private static final String GRAPH = "graph-a";

    private FixGraphIdController controller;
    private RocksDBSession session;
    private SessionOperator operator;

    @BeforeEach
    public void setUp() {
        this.session = mock(RocksDBSession.class);
        this.operator = mock(SessionOperator.class);
        when(this.session.sessionOp()).thenReturn(this.operator);

        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class);
        when(handler.getSession(PARTITION_ID)).thenReturn(this.session);
        HgStoreEngine storeEngine = mock(HgStoreEngine.class);
        when(storeEngine.getBusinessHandler()).thenReturn(handler);
        HgStoreNodeService nodeService = mock(HgStoreNodeService.class);
        when(nodeService.getStoreEngine()).thenReturn(storeEngine);
        this.controller = new FixGraphIdController();
        ReflectionTestUtils.setField(this.controller, "nodeService", nodeService);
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
