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

package org.apache.hugegraph.store.client;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgKvOrderedIterator;
import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgScanQuery;
import org.apache.hugegraph.store.HgStoreSession;
import org.apache.hugegraph.store.client.grpc.KvPageScannerTestSupport;
import org.apache.hugegraph.store.client.util.HgStoreClientConst;
import org.apache.hugegraph.store.grpc.common.Kv;
import org.apache.hugegraph.store.grpc.common.ScanMethod;
import org.apache.hugegraph.store.grpc.common.ScanOrderType;
import org.apache.hugegraph.store.grpc.stream.KvPageRes;
import org.apache.hugegraph.store.grpc.stream.ScanStreamReq;
import org.apache.hugegraph.store.grpc.stream.ScanStreamReq.Builder;
import org.apache.hugegraph.store.grpc.stream.ScanStreamVersion;
import org.junit.Assert;
import org.junit.Test;

import com.google.protobuf.ByteString;

import io.grpc.stub.StreamObserver;

public class NodeTxSessionProxyTest {

    @Test
    public void testBatchQueryRejectsOrderByKey() {
        HgOwnerKey start = HgOwnerKey.of(keyBytes(9), keyBytes(1));
        HgOwnerKey end = HgOwnerKey.of(keyBytes(9), keyBytes(5));
        HgScanQuery.ScanBuilder builder = HgScanQuery.ScanBuilder.rangeOf(
                "table", Collections.singletonList(start),
                Collections.singletonList(end));

        IllegalArgumentException error = Assert.assertThrows(
                IllegalArgumentException.class,
                () -> builder.setOrderType(ScanOrderType.ORDER_BY_KEY));
        Assert.assertTrue(error.getMessage().contains("batch scan"));

        HgScanQuery query = builder.setOrderType(ScanOrderType.ORDER_STRICT)
                                   .build();
        Assert.assertEquals(ScanOrderType.ORDER_STRICT, query.getOrderType());
    }

    @Test
    public void testNodeTkvDoesNotMutateSharedOwnerKeys() {
        HgOwnerKey start = HgOwnerKey.of(keyBytes(9), keyBytes(1));
        HgOwnerKey end = HgOwnerKey.of(keyBytes(9), keyBytes(5));
        start.setSerialNo(7);
        end.setSerialNo(8);

        NodeTkv first = new NodeTkv(HgNodePartition.of(1L, 0, 10, 20),
                                    "g+index", start, end);
        NodeTkv second = new NodeTkv(HgNodePartition.of(2L, 0, 30, 40),
                                     "g+index", start, end);

        Assert.assertEquals(0, start.getKeyCode());
        Assert.assertEquals(0, end.getKeyCode());
        Assert.assertEquals(10, first.getKey().getKeyCode());
        Assert.assertEquals(20, first.getEndKey().getKeyCode());
        Assert.assertEquals(30, second.getKey().getKeyCode());
        Assert.assertEquals(40, second.getEndKey().getKeyCode());
        Assert.assertEquals(7, first.getKey().getSerialNo());
        Assert.assertEquals(8, first.getEndKey().getSerialNo());
    }

    @Test
    public void testScanIteratorOrderedUsesOneStreamPerStoreLazily()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        RecordingPartitioner partitioner =
                new RecordingPartitioner(firstNodeId, secondNodeId);
        TestIterator firstIterator = new TestIterator(3, 4);
        TestIterator secondIterator = new TestIterator(1, 2);
        RecordingSession firstSession = new RecordingSession(firstIterator);
        RecordingSession secondSession = new RecordingSession(secondIterator);
        String graph = "graph-" + firstNodeId;
        manager.addNode(graph, new RecordingStoreNode(firstNodeId,
                                                      firstSession.proxy()));
        manager.addNode(graph, new RecordingStoreNode(secondNodeId,
                                                      secondSession.proxy()));
        manager.setNodePartitioner(partitioner);
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);
            HgKvIterator<HgKvEntry> iterator = proxy.scanIteratorOrdered(
                    "table", HgOwnerKey.of(keyBytes(9), keyBytes(1)),
                    HgOwnerKey.of(keyBytes(9), keyBytes(5)), 5L, 123,
                    keyBytes(7));

            Assert.assertEquals(1, firstSession.builders.size());
            Assert.assertEquals(1, secondSession.builders.size());
            Assert.assertEquals(1, partitioner.ownerRangeCalls);
            Assert.assertEquals(0, partitioner.codeRangeCalls);
            Assert.assertEquals(0, firstSession.rangeScanCalls);
            Assert.assertEquals(0, secondSession.rangeScanCalls);
            Assert.assertEquals(0, firstIterator.nextCalls);
            Assert.assertEquals(0, secondIterator.nextCalls);
            assertOrderedRangeBuilder(firstSession.builders.get(0), 5L,
                                      123, keyBytes(7));
            assertOrderedRangeBuilder(secondSession.builders.get(0), 5L,
                                      123, keyBytes(7));

            Assert.assertEquals(1, key(iterator.next()));
            Assert.assertEquals(2, key(iterator.next()));
            Assert.assertEquals(3, key(iterator.next()));
            Assert.assertEquals(4, key(iterator.next()));
            Assert.assertFalse(iterator.hasNext());
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testScanIteratorOrderedClosesOpenedIteratorsOnOpenFailure()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        RecordingPartitioner partitioner =
                new RecordingPartitioner(firstNodeId, secondNodeId);
        CountDownLatch firstOpened = new CountDownLatch(1);
        TestIterator firstIterator = new TestIterator(1);
        RecordingSession firstSession = new RecordingSession(
                firstIterator, firstOpened, null, false);
        RecordingSession secondSession = new RecordingSession(
                new TestIterator(2), null, firstOpened, true);
        String graph = "graph-open-failure-" + firstNodeId;
        manager.addNode(graph, new RecordingStoreNode(firstNodeId,
                                                      firstSession.proxy()));
        manager.addNode(graph, new RecordingStoreNode(secondNodeId,
                                                      secondSession.proxy()));
        manager.setNodePartitioner(partitioner);
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);

            Assert.assertThrows(RuntimeException.class,
                                () -> proxy.scanIteratorOrdered(
                                        "table",
                                        HgOwnerKey.of(keyBytes(9), keyBytes(1)),
                                        HgOwnerKey.of(keyBytes(9), keyBytes(5)),
                                        5L, 123, keyBytes(7)));
            Assert.assertTrue(firstIterator.closed);
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testOrderedScanMergesPagedStoresWithLimitAndCursor()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        String graph = "graph-paged-" + firstNodeId;
        PagedStream firstStream = new PagedStream(Arrays.asList(
                range(0, 128, 2), Collections.singletonList(128)), -1);
        PagedStream secondStream = new PagedStream(Arrays.asList(
                range(1, 129, 2), Collections.singletonList(129)), -1);
        addPagedNode(manager, graph, firstNodeId, firstStream);
        addPagedNode(manager, graph, secondNodeId, secondStream);
        manager.setNodePartitioner(new RecordingPartitioner(firstNodeId,
                                                             secondNodeId));
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);
            HgKvIterator<HgKvEntry> iterator = proxy.scanIteratorOrdered(
                    "table", HgOwnerKey.of(keyBytes(9), keyBytes(0)),
                    HgOwnerKey.of(keyBytes(9), keyBytes(130)), 129L, 123,
                    keyBytes(7));

            List<Integer> actual = keys(iterator);
            Assert.assertEquals(range(0, 129, 1), actual);
            Assert.assertArrayEquals(keyBytes(128), iterator.position());
            Assert.assertEquals(2, firstStream.dataRequests);
            Assert.assertEquals(2, secondStream.dataRequests);
            assertOrderedPageRequests(firstStream.requests, 129L);
            assertOrderedPageRequests(secondStream.requests, 129L);
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testOrderedScanHandlesEmptyStoreAndEarlyClose()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        String graph = "graph-empty-" + firstNodeId;
        PagedStream emptyStream = new PagedStream(
                Collections.singletonList(Collections.emptyList()), -1);
        PagedStream activeStream = new PagedStream(Arrays.asList(
                Arrays.asList(1, 2), Collections.singletonList(3)), -1);
        addPagedNode(manager, graph, firstNodeId, emptyStream);
        addPagedNode(manager, graph, secondNodeId, activeStream);
        manager.setNodePartitioner(new RecordingPartitioner(firstNodeId,
                                                             secondNodeId));
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);
            HgKvIterator<HgKvEntry> iterator = proxy.scanIteratorOrdered(
                    "table", HgOwnerKey.of(keyBytes(9), keyBytes(0)),
                    HgOwnerKey.of(keyBytes(9), keyBytes(4)), 0L, 123,
                    keyBytes(7));

            Assert.assertEquals(1, key(iterator.next()));
            iterator.close();

            Assert.assertEquals(1, emptyStream.dataRequests);
            Assert.assertTrue(emptyStream.clientCompleted);
            Assert.assertEquals(1, activeStream.dataRequests);
            Assert.assertEquals(1, activeStream.closeRequests);
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testOrderedScanClosesOtherStoreOnPagedFailure()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        String graph = "graph-page-failure-" + firstNodeId;
        PagedStream failedStream = new PagedStream(
                Collections.singletonList(Collections.singletonList(0)), 1);
        PagedStream activeStream = new PagedStream(Arrays.asList(
                Collections.singletonList(1),
                Collections.singletonList(3)), -1);
        addPagedNode(manager, graph, firstNodeId, failedStream);
        addPagedNode(manager, graph, secondNodeId, activeStream);
        manager.setNodePartitioner(new RecordingPartitioner(firstNodeId,
                                                             secondNodeId));
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);
            HgKvIterator<HgKvEntry> iterator = proxy.scanIteratorOrdered(
                    "table", HgOwnerKey.of(keyBytes(9), keyBytes(0)),
                    HgOwnerKey.of(keyBytes(9), keyBytes(4)), 0L, 123,
                    keyBytes(7));

            Assert.assertThrows(RuntimeException.class, iterator::next);
            Assert.assertTrue(failedStream.clientCompleted);
            Assert.assertEquals(1, activeStream.closeRequests);
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testOrderedScanRejectsMixedStoreVersionsAndClosesAll()
            throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long firstNodeId = System.nanoTime();
        long secondNodeId = firstNodeId + 1L;
        String graph = "graph-mixed-version-" + firstNodeId;
        PagedStream currentStream = new PagedStream(Arrays.asList(
                Collections.singletonList(1),
                Collections.singletonList(3)), -1);
        PagedStream oldStream = new PagedStream(
                Collections.singletonList(Collections.singletonList(2)),
                -1, 0);
        addPagedNode(manager, graph, firstNodeId, currentStream);
        addPagedNode(manager, graph, secondNodeId, oldStream);
        manager.setNodePartitioner(new RecordingPartitioner(firstNodeId,
                                                             secondNodeId));
        try {
            HgStoreSession proxy = new NodeTxSessionProxy(graph, manager);
            HgKvIterator<HgKvEntry> iterator = proxy.scanIteratorOrdered(
                    "table", HgOwnerKey.of(keyBytes(9), keyBytes(0)),
                    HgOwnerKey.of(keyBytes(9), keyBytes(4)), 0L, 123,
                    keyBytes(7));

            Assert.assertThrows(RuntimeException.class, iterator::hasNext);
            Assert.assertTrue(oldStream.clientCompleted);
            Assert.assertEquals(1, currentStream.closeRequests);
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testTableScanPreservesStoreOrderAndLimit() throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        when(first.scanIterator("table", 3L)).thenReturn(new TestIterator(1, 3));
        when(second.scanIterator("table", 3L)).thenReturn(new TestIterator(2, 4));

        try (var scan = twoStores(first, second).scanIterator("table", 3L)) {
            Assert.assertEquals(List.of(1, 2, 3), keys(scan));
        }
    }

    @Test
    public void testFilteredScansCloseBothStoresAtSharedLimit() throws Exception {
        HgOwnerKey start = HgOwnerKey.of(keyBytes(9), keyBytes(1));
        HgOwnerKey end = HgOwnerKey.of(keyBytes(9), keyBytes(5));
        byte[] query = keyBytes(7);

        assertSharedLimit(session -> session.scanIterator("table", 3L, query),
                          session -> session.scanIterator("table", HgStoreClientConst.ALL_PARTITION_OWNER_KEY,
                                                          3L, query));
        assertSharedLimit(session -> session.scanIterator("table", start, 3L));
        assertSharedLimit(session -> session.scanIterator("table", start, 3L, query));
        assertSharedLimit(session -> session.scanIterator("table", start, end, 3L));
        assertSharedLimit(session -> session.scanIterator("table", start, end, 3L, query));
        assertSharedLimit(session -> session.scanIterator("table", start, end, 3L, 123, query));
    }

    private static void assertSharedLimit(
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> scan) throws Exception {
        assertSharedLimit(scan, scan);
    }

    private static void assertSharedLimit(
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> scan,
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> storeScan) throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        var left = new TestIterator(1, 3);
        var right = new TestIterator(2, 4);
        when(storeScan.apply(first)).thenReturn(left);
        when(storeScan.apply(second)).thenReturn(right);

        try (var rows = scan.apply(twoStores(first, second))) {
            Assert.assertEquals(List.of(1, 2, 3), keys(rows));
            Assert.assertTrue(left.closed);
            Assert.assertTrue(right.closed);
            Assert.assertEquals(1, right.nextCalls);
        }
    }

    @Test
    public void testCodeScanKeepsBothPartitionsOnTheSameStore() throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        byte[] query = keyBytes(7);
        when(first.scanIterator("table", 10, 20, 123, query)).thenReturn(new TestIterator(10, 11));
        when(first.scanIterator("table", 20, 30, 123, query)).thenReturn(new TestIterator(20));
        when(second.scanIterator("table", 30, 40, 123, query)).thenReturn(new TestIterator(30));

        try (var rows = twoStores(first, second).scanIterator("table", 10, 40, 123, query)) {
            Assert.assertEquals(List.of(10, 20, 30, 11), keys(rows));
        }
    }

    @Test
    public void testParallelOpenRetainsBothStoreFailures() throws Exception {
        var left = new IllegalStateException("left");
        var right = new IllegalStateException("right");
        var failure = failBothStores(left, right);

        Assert.assertEquals(1, failure.getSuppressed().length);
        Assert.assertEquals(Set.of(left, right), Set.of(failure, failure.getSuppressed()[0]));
    }

    @Test
    public void testParallelOpenAvoidsSelfSuppression() throws Exception {
        var shared = new IllegalStateException("shared");
        Assert.assertSame(shared, failBothStores(shared, shared));
        Assert.assertEquals(0, shared.getSuppressed().length);
    }

    private static IllegalStateException failBothStores(IllegalStateException left,
                                                        IllegalStateException right) throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        when(first.scanIterator("table", 3L)).thenThrow(left);
        when(second.scanIterator("table", 3L)).thenThrow(right);

        var proxy = twoStores(first, second);
        var failure = Assert.assertThrows(IllegalStateException.class, () -> proxy.scanIterator("table", 3L));
        verify(first).scanIterator("table", 3L);
        verify(second).scanIterator("table", 3L);
        return failure;
    }

    @Test
    public void testTableScanClosesSourceOnOpenFailure() throws Exception {
        assertScanClosesSource(session -> session.scanIterator("table", 5L));
        byte[] query = keyBytes(7);
        assertScanClosesSource(session -> session.scanIterator("table", 5L, query),
                               session -> session.scanIterator("table", HgStoreClientConst.ALL_PARTITION_OWNER_KEY,
                                                               5L, query));
    }

    @Test
    public void testPrefixScanClosesSourceOnOpenFailure() throws Exception {
        HgOwnerKey prefix = HgOwnerKey.of(keyBytes(9), keyBytes(1));
        assertScanClosesSource(session -> session.scanIterator("table", prefix, 5L));
        assertScanClosesSource(session -> session.scanIterator("table", prefix, 5L, keyBytes(7)));
    }

    @Test
    public void testRangeScanClosesSourceOnOpenFailure() throws Exception {
        HgOwnerKey start = HgOwnerKey.of(keyBytes(9), keyBytes(1));
        HgOwnerKey end = HgOwnerKey.of(keyBytes(9), keyBytes(5));
        assertScanClosesSource(session -> session.scanIterator("table", start, end, 5L));
        assertScanClosesSource(session -> session.scanIterator("table", start, end, 5L, keyBytes(7)));
        assertScanClosesSource(session -> session.scanIterator("table", start, end, 5L, 123, keyBytes(7)));
    }

    private static void assertScanClosesSource(
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> scan) throws Exception {
        assertScanClosesSource(scan, scan);
    }

    private static void assertScanClosesSource(
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> scan,
            Function<HgStoreSession, HgKvIterator<HgKvEntry>> storeScan) throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        HgKvIterator<HgKvEntry> source = mock(HgKvIterator.class);
        RuntimeException failure = new IllegalStateException("open");
        when(storeScan.apply(first)).thenReturn(source);
        when(storeScan.apply(second)).thenThrow(failure);

        var proxy = twoStores(first, second);
        Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, () -> scan.apply(proxy)));
        verify(source).close();
        assertPartitionCodes(first);
        assertPartitionCodes(second);
    }

    private static void assertPartitionCodes(HgStoreSession store) {
        var calls = mockingDetails(store).getInvocations();
        Assert.assertEquals(1, calls.size());
        for (Object argument : calls.iterator().next().getArguments()) {
            if (argument instanceof HgOwnerKey key) {
                Assert.assertEquals(-1, key.getKeyCode());
            }
        }
    }

    @Test
    public void testCodeScanClosesEachOpenedPartitionOnFailure() throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        HgKvIterator<HgKvEntry> left = mock(HgKvIterator.class);
        HgKvIterator<HgKvEntry> middle = mock(HgKvIterator.class);
        byte[] query = keyBytes(7);
        RuntimeException failure = new IllegalStateException("open");
        when(first.scanIterator("table", 10, 20, 123, query)).thenReturn(left);
        when(first.scanIterator("table", 20, 30, 123, query)).thenReturn(middle);
        when(second.scanIterator("table", 30, 40, 123, query)).thenThrow(failure);

        var proxy = twoStores(first, second);
        Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class,
                () -> proxy.scanIterator("table", 10, 40, 123, query)));
        verify(left).close();
        verify(middle).close();
    }

    @Test
    public void testFailedBuilderScanWaitsForSlowStoreAndClosesIt() throws Exception {
        HgStoreSession slow = mock(HgStoreSession.class);
        HgStoreSession failing = mock(HgStoreSession.class);
        HgKvIterator<HgKvEntry> source = mock(HgKvIterator.class);
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch failed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RuntimeException failure = new IllegalStateException("open");
        RuntimeException cleanup = new IllegalStateException("close");
        doThrow(cleanup).when(source).close();
        when(slow.scanIterator(any(Builder.class))).thenAnswer(call -> {
            opening.countDown();
            Assert.assertTrue(release.await(5, TimeUnit.SECONDS));
            return source;
        });
        when(failing.scanIterator(any(Builder.class))).thenAnswer(call -> {
            Assert.assertTrue(opening.await(5, TimeUnit.SECONDS));
            failed.countDown();
            throw failure;
        });

        var session = twoStores(slow, failing);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var result = executor.submit(() -> Assert.assertThrows(IllegalStateException.class,
                    () -> session.scanIterator(ScanStreamReq.newBuilder().setTable("table"))));
            Assert.assertTrue(failed.await(5, TimeUnit.SECONDS));
            Assert.assertThrows(TimeoutException.class, () -> result.get(200, TimeUnit.MILLISECONDS));
            release.countDown();
            Assert.assertSame(failure, result.get(5, TimeUnit.SECONDS));
            Assert.assertArrayEquals(new Throwable[]{cleanup}, failure.getSuppressed());
            verify(source).close();
        } finally {
            release.countDown();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testBuilderScanClosesEarlierStoreWithoutMaskingOpenError() throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        HgKvIterator<HgKvEntry> source = mock(HgKvIterator.class);
        CountDownLatch opened = new CountDownLatch(1);
        Error failure = new AssertionError("open");
        doThrow(failure).when(source).close();
        when(first.scanIterator(any(Builder.class))).thenAnswer(call -> {
            opened.countDown();
            return source;
        });
        when(second.scanIterator(any(Builder.class))).thenAnswer(call -> {
            Assert.assertTrue(opened.await(5, TimeUnit.SECONDS));
            throw failure;
        });
        var session = twoStores(first, second);
        Assert.assertSame(failure, Assert.assertThrows(AssertionError.class,
                () -> session.scanIterator(ScanStreamReq.newBuilder().setTable("table"))));
        verify(source).close();
    }

    @Test
    public void testBuilderScanPreservesStoreOrderWhenSecondOpensFirst() throws Exception {
        HgStoreSession first = mock(HgStoreSession.class);
        HgStoreSession second = mock(HgStoreSession.class);
        CountDownLatch secondOpened = new CountDownLatch(1);
        when(first.scanIterator(any(Builder.class))).thenAnswer(call -> {
            Assert.assertTrue(secondOpened.await(5, TimeUnit.SECONDS));
            return new TestIterator(1, 3);
        });
        when(second.scanIterator(any(Builder.class))).thenAnswer(call -> {
            secondOpened.countDown();
            return new TestIterator(2, 4);
        });
        try (var scan = twoStores(first, second).scanIterator(ScanStreamReq.newBuilder().setTable("table"))) {
            Assert.assertEquals(List.of(1, 2, 3, 4), keys(scan));
        }
    }

    private static NodeTxSessionProxy twoStores(HgStoreSession first, HgStoreSession second) throws Exception {
        var constructor = HgStoreNodeManager.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        HgStoreNodeManager manager = constructor.newInstance();
        manager.addNode("graph", new RecordingStoreNode(1L, first));
        manager.addNode("graph", new RecordingStoreNode(2L, second));
        manager.setNodePartitioner(new RecordingPartitioner(1L, 2L));
        return new NodeTxSessionProxy("graph", manager);
    }

    @Test
    public void testSeekPastFirstStoreKeepsSecondScanOpen() throws Exception {
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodePartitioner oldPartitioner = manager.getNodePartitioner();
        long first = System.nanoTime();
        long second = first + 1;
        String graph = "graph-resume-" + first;
        PagedStream skipped = new PagedStream(List.of(List.of(1)), -1);
        PagedStream resumed = new PagedStream(List.of(List.of(3)), -1);
        addPagedNode(manager, graph, first, skipped);
        addPagedNode(manager, graph, second, resumed);
        manager.setNodePartitioner(new RecordingPartitioner(first, second));
        Builder request = ScanStreamReq.newBuilder().setTable("table").setMethod(ScanMethod.ALL);
        ScanStreamReq original = request.build();
        byte[] position = ByteBuffer.allocate(Long.BYTES + Integer.BYTES + 1)
                                    .putLong(second).putInt(0).put((byte) 2).array();
        try (var scan = new NodeTxSessionProxy(graph, manager).scanIterator(request)) {
            scan.seek(position);
            Assert.assertEquals(List.of(3), keys(scan));
            Assert.assertEquals(0, skipped.dataRequests);
            Assert.assertEquals(1, skipped.closeRequests);
            Assert.assertEquals(1, resumed.dataRequests);
            Assert.assertEquals(0, resumed.closeRequests);
            Assert.assertArrayEquals(Arrays.copyOfRange(position, Long.BYTES, position.length),
                                     resumed.requests.get(0).getPosition().toByteArray());
            Assert.assertEquals(original, request.build());
        } finally {
            restoreNodePartitioner(manager, oldPartitioner);
        }
    }

    @Test
    public void testSequencedLimitClosesAtPageBoundary() {
        PagedStream stream = new PagedStream(List.of(List.of(1), List.of(2)), -1);
        var source = pagedSource(stream);
        var scan = new SequencedIterator(new ArrayList<>(List.of(source)), 1);
        assertStopsAfterFirstPage(scan, stream);
        Assert.assertArrayEquals(source.position(), scan.position());
    }

    @Test
    public void testRoundRobinLimitClosesAtPageBoundary() {
        PagedStream stream = new PagedStream(List.of(List.of(1), List.of(2)), -1);
        var scan = new TopWorkIteratorProxy(List.of(pagedSource(stream)), 1);
        assertStopsAfterFirstPage(scan, stream);
    }

    @Test
    public void testCloseCancelsSequencedLimitRow() throws Exception {
        var source = mock(HgKvOrderedIterator.class);
        assertCloseCancelsLimitRow(new SequencedIterator(List.of(source), 2), source);
    }

    @Test
    public void testCloseCancelsRoundRobinLimitRow() throws Exception {
        var source = mock(HgKvIterator.class);
        assertCloseCancelsLimitRow(new TopWorkIteratorProxy(List.of(source), 2), source);
    }

    private static void assertCloseCancelsLimitRow(HgKvIterator<?> scan, HgKvIterator source) throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch releaseClose = new CountDownLatch(1);
        RuntimeException failure = new IllegalStateException("close");
        HgKvEntry first = new TestEntry(keyBytes(1));
        when(source.hasNext()).thenReturn(true);
        when(source.position()).thenReturn(keyBytes(3), keyBytes(4));
        when(source.next()).thenReturn(first).thenAnswer(call -> {
            reading.countDown();
            Assert.assertTrue(closing.await(5, TimeUnit.SECONDS));
            return new TestEntry(keyBytes(2));
        });
        doAnswer(call -> {
            closing.countDown();
            Assert.assertTrue(releaseClose.await(5, TimeUnit.SECONDS));
            throw failure;
        }).when(source).close();

        Assert.assertSame(first, scan.next());
        byte[] position = scan.position();
        var executor = Executors.newFixedThreadPool(2);
        try {
            var read = executor.submit(() -> Assert.assertThrows(NoSuchElementException.class, scan::next));
            Assert.assertTrue(reading.await(5, TimeUnit.SECONDS));
            var close = executor.submit(() -> Assert.assertThrows(IllegalStateException.class, scan::close));
            read.get(5, TimeUnit.SECONDS);
            Assert.assertArrayEquals(first.key(), scan.key());
            Assert.assertArrayEquals(first.value(), scan.value());
            Assert.assertArrayEquals(position, scan.position());
            releaseClose.countDown();
            Assert.assertSame(failure, close.get(5, TimeUnit.SECONDS));
            Assert.assertFalse(scan.hasNext());
            scan.close();
            verify(source).close();
        } finally {
            releaseClose.countDown();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testConcurrentCloseDoesNotInterruptLimitCleanup() throws Exception {
        for (boolean sequenced : List.of(true, false)) {
            var source = mock(HgKvOrderedIterator.class);
            HgKvIterator<?> scan = sequenced ? new SequencedIterator(List.of(source), 1) :
                                   new TopWorkIteratorProxy(List.of(source), 1);
            CountDownLatch closing = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            HgKvEntry row = new TestEntry(keyBytes(1));
            when(source.hasNext()).thenReturn(true);
            when(source.next()).thenReturn(row);
            when(source.position()).thenReturn(keyBytes(2));
            doAnswer(call -> {
                closing.countDown();
                Assert.assertTrue(release.await(5, TimeUnit.SECONDS));
                return null;
            }).when(source).close();

            var executor = Executors.newFixedThreadPool(2);
            try {
                var read = executor.submit(scan::next);
                Assert.assertTrue(closing.await(5, TimeUnit.SECONDS));
                executor.submit(scan::close).get(5, TimeUnit.SECONDS);
                Assert.assertNull(scan.key());
                Assert.assertNull(scan.value());
                Assert.assertArrayEquals(new byte[0], scan.position());
                release.countDown();
                Assert.assertSame(row, read.get(5, TimeUnit.SECONDS));
                Assert.assertFalse(scan.hasNext());
                verify(source).close();
            } finally {
                release.countDown();
                executor.shutdownNow();
                Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void testSequencedLimitFailureKeepsLastDeliveredRowAndPosition() {
        for (int limit : List.of(1, 2)) {
            PagedStream stream = new PagedStream(List.of(List.of(1), List.of(2), List.of(3)), -1);
            var scan = new SequencedIterator(List.of(pagedSource(stream)), limit);
            assertFailedLimit(scan, stream, limit);
        }
    }

    @Test
    public void testRoundRobinLimitFailureKeepsLastDeliveredRow() {
        for (int limit : List.of(1, 2)) {
            PagedStream stream = new PagedStream(List.of(List.of(1), List.of(2), List.of(3)), -1);
            var scan = new TopWorkIteratorProxy(List.of(pagedSource(stream)), limit);
            assertFailedLimit(scan, stream, limit);
        }
    }

    private static void assertFailedLimit(HgKvIterator<HgKvEntry> scan, PagedStream stream, int limit) {
        stream.closeFailure = new UnsupportedOperationException("stop");
        if (limit == 2) {
            Assert.assertEquals(1, key(scan.next()));
        }
        byte[] position = scan.position();
        byte[] delivered = limit == 1 ? null : keyBytes(1);
        Assert.assertSame(stream.closeFailure, Assert.assertThrows(UnsupportedOperationException.class, scan::next));
        Assert.assertArrayEquals(delivered, scan.key());
        Assert.assertArrayEquals(delivered, scan.value());
        Assert.assertArrayEquals(position, scan.position());
        Assert.assertFalse(scan.hasNext());
        scan.close();
        Assert.assertEquals(limit, stream.dataRequests);
        Assert.assertEquals(1, stream.closeRequests);
    }

    private static HgKvOrderedIterator<HgKvEntry> pagedSource(PagedStream stream) {
        HgStoreNodeSession session = new PagedRecordingSession("graph", 1L, stream).proxy();
        return (HgKvOrderedIterator<HgKvEntry>) session.scanIterator(
                ScanStreamReq.newBuilder().setTable("table").setMethod(ScanMethod.ALL).setPageSize(1));
    }

    private static void assertStopsAfterFirstPage(HgKvIterator<HgKvEntry> scan, PagedStream stream) {
        try (scan) {
            Assert.assertTrue(scan.hasNext());
            Assert.assertEquals(1, key(scan.next()));
            Assert.assertEquals(1, stream.dataRequests);
            Assert.assertEquals(1, stream.closeRequests);
            Assert.assertFalse(scan.hasNext());
        }
        Assert.assertEquals(1, stream.dataRequests);
        Assert.assertEquals(1, stream.closeRequests);
    }

    private static void assertOrderedRangeBuilder(Builder builder, long limit,
                                                  int scanType,
                                                  byte[] query) {
        Assert.assertEquals(ScanMethod.RANGE, builder.getMethod());
        Assert.assertEquals("table", builder.getTable());
        Assert.assertEquals(limit, builder.getLimit());
        Assert.assertEquals(scanType, builder.getScanType());
        Assert.assertEquals(-1, builder.getCode());
        Assert.assertEquals(64, builder.getPageSize());
        Assert.assertEquals(ScanOrderType.ORDER_BY_KEY,
                            builder.getOrderType());
        Assert.assertArrayEquals(keyBytes(1), builder.getStart().toByteArray());
        Assert.assertArrayEquals(keyBytes(5), builder.getEnd().toByteArray());
        Assert.assertArrayEquals(query, builder.getQuery().toByteArray());
    }

    private static void assertOrderedPageRequests(
            List<ScanStreamReq> requests, long limit) {
        for (ScanStreamReq request : requests) {
            Assert.assertEquals(ScanMethod.RANGE, request.getMethod());
            Assert.assertEquals(ScanOrderType.ORDER_BY_KEY,
                                request.getOrderType());
            Assert.assertEquals(64, request.getPageSize());
            Assert.assertEquals(limit, request.getLimit());
        }
    }

    private static void addPagedNode(HgStoreNodeManager manager, String graph,
                                     long nodeId, PagedStream stream) {
        PagedRecordingSession handler = new PagedRecordingSession(
                graph, nodeId, stream);
        HgStoreNodeSession session = handler.proxy();
        manager.addNode(graph, new RecordingStoreNode(nodeId, session));
    }

    private static void restoreNodePartitioner(HgStoreNodeManager manager,
                                               HgStoreNodePartitioner old)
            throws Exception {
        Field field = HgStoreNodeManager.class.getDeclaredField(
                "nodePartitioner");
        field.setAccessible(true);
        field.set(manager, old);
    }

    private static int key(HgKvEntry entry) {
        return entry.key()[0] & 0xff;
    }

    private static List<Integer> keys(HgKvIterator<HgKvEntry> iterator) {
        List<Integer> keys = new ArrayList<>();
        while (iterator.hasNext()) {
            keys.add(key(iterator.next()));
        }
        return keys;
    }

    private static List<Integer> range(int start, int end, int step) {
        List<Integer> keys = new ArrayList<>();
        for (int key = start; key < end; key += step) {
            keys.add(key);
        }
        return keys;
    }

    private static byte[] keyBytes(int key) {
        return new byte[]{(byte) key};
    }

    private static final class TestIterator implements HgKvIterator<HgKvEntry> {

        private final List<Integer> keys;
        private int offset;
        private int nextCalls;
        private HgKvEntry current;
        private boolean closed;

        private TestIterator(Integer... keys) {
            this.keys = Arrays.asList(keys);
            this.offset = 0;
            this.nextCalls = 0;
            this.current = null;
            this.closed = false;
        }

        @Override
        public boolean hasNext() {
            return this.offset < this.keys.size();
        }

        @Override
        public HgKvEntry next() {
            if (!this.hasNext()) {
                throw new NoSuchElementException();
            }
            this.nextCalls++;
            this.current = new TestEntry(keyBytes(this.keys.get(this.offset++)));
            return this.current;
        }

        @Override
        public byte[] key() {
            return this.current == null ? null : this.current.key();
        }

        @Override
        public byte[] value() {
            return this.current == null ? null : this.current.value();
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }

    private static final class TestEntry implements HgKvEntry {

        private final byte[] key;

        private TestEntry(byte[] key) {
            this.key = key;
        }

        @Override
        public byte[] key() {
            return this.key;
        }

        @Override
        public byte[] value() {
            return this.key;
        }
    }

    private static final class RecordingPartitioner
            implements HgStoreNodePartitioner {

        private final long firstNodeId;
        private final long secondNodeId;
        private int ownerRangeCalls;
        private int codeRangeCalls;
        private int startCode;
        private int endCode;

        private RecordingPartitioner(long firstNodeId, long secondNodeId) {
            this.firstNodeId = firstNodeId;
            this.secondNodeId = secondNodeId;
            this.ownerRangeCalls = 0;
            this.codeRangeCalls = 0;
            this.startCode = -1;
            this.endCode = -1;
        }

        @Override
        public int partition(HgNodePartitionerBuilder builder,
                             String graphName, byte[] startKey,
                             byte[] endKey) {
            this.ownerRangeCalls++;
            Set<HgNodePartition> stores = new LinkedHashSet<>();
            stores.add(HgNodePartition.of(this.firstNodeId, -1));
            stores.add(HgNodePartition.of(this.secondNodeId, -1));
            builder.setPartitions(stores);
            return 0;
        }

        @Override
        public int partition(HgNodePartitionerBuilder builder,
                             String graphName, int startCode,
                             int endCode) {
            this.codeRangeCalls++;
            this.startCode = startCode;
            this.endCode = endCode;
            return this.setPartitions(builder);
        }

        private int setPartitions(HgNodePartitionerBuilder builder) {
            Set<HgNodePartition> partitions = new LinkedHashSet<>();
            partitions.add(HgNodePartition.of(this.firstNodeId, 10, 10, 20));
            partitions.add(HgNodePartition.of(this.firstNodeId, 20, 20, 30));
            partitions.add(HgNodePartition.of(this.secondNodeId, 30, 30, 40));
            builder.setPartitions(partitions);
            return 0;
        }
    }

    private static final class RecordingStoreNode implements HgStoreNode {

        private final Long nodeId;
        private final HgStoreSession session;

        private RecordingStoreNode(Long nodeId, HgStoreSession session) {
            this.nodeId = nodeId;
            this.session = session;
        }

        @Override
        public Long getNodeId() {
            return this.nodeId;
        }

        @Override
        public String getAddress() {
            return "127.0.0.1:" + this.nodeId;
        }

        @Override
        public HgStoreSession openSession(String graphName) {
            return this.session;
        }
    }

    private static final class RecordingSession implements InvocationHandler {

        private final List<Builder> builders;
        private final TestIterator iterator;
        private final CountDownLatch opened;
        private final CountDownLatch waitBeforeFailure;
        private final boolean failOnBuilder;
        private int rangeScanCalls;

        private RecordingSession(TestIterator iterator) {
            this(iterator, null, null, false);
        }

        private RecordingSession(TestIterator iterator,
                                 CountDownLatch opened,
                                 CountDownLatch waitBeforeFailure,
                                 boolean failOnBuilder) {
            this.builders = Collections.synchronizedList(new ArrayList<>());
            this.iterator = iterator;
            this.opened = opened;
            this.waitBeforeFailure = waitBeforeFailure;
            this.failOnBuilder = failOnBuilder;
            this.rangeScanCalls = 0;
        }

        private HgStoreSession proxy() {
            return (HgStoreSession) Proxy.newProxyInstance(
                    HgStoreSession.class.getClassLoader(),
                    new Class[]{HgStoreSession.class}, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            if ("scanIterator".equals(method.getName())) {
                if (args != null && args.length == 1 &&
                    args[0] instanceof Builder) {
                    if (this.waitBeforeFailure != null) {
                        try {
                            if (!this.waitBeforeFailure.await(5L,
                                                              TimeUnit.SECONDS)) {
                                throw new IllegalStateException(
                                        "Timed out waiting for first iterator");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    }
                    if (this.failOnBuilder) {
                        throw new IllegalStateException("injected failure");
                    }
                    this.builders.add(((Builder) args[0]).clone());
                    if (this.opened != null) {
                        this.opened.countDown();
                    }
                    return this.iterator;
                }
                this.rangeScanCalls++;
                return this.iterator;
            }
            if ("isTx".equals(method.getName())) {
                return false;
            }
            if ("toString".equals(method.getName())) {
                return "RecordingSession";
            }
            throw new UnsupportedOperationException(method.toString());
        }
    }

    private static final class PagedRecordingSession
            implements InvocationHandler {

        private final String graph;
        private final long nodeId;
        private final PagedStream stream;

        private PagedRecordingSession(String graph, long nodeId,
                                      PagedStream stream) {
            this.graph = graph;
            this.nodeId = nodeId;
            this.stream = stream;
        }

        private HgStoreNodeSession proxy() {
            return (HgStoreNodeSession) Proxy.newProxyInstance(
                    HgStoreNodeSession.class.getClassLoader(),
                    new Class[]{HgStoreNodeSession.class}, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            if ("scanIterator".equals(method.getName()) &&
                args != null && args.length == 1 &&
                args[0] instanceof Builder) {
                return KvPageScannerTestSupport.iterator(
                        (HgStoreNodeSession) proxy,
                        (Builder) args[0], this.stream::open);
            }
            if ("getGraphName".equals(method.getName())) {
                return this.graph;
            }
            if ("getStoreNode".equals(method.getName())) {
                return new RecordingStoreNode(
                        this.nodeId, (HgStoreSession) proxy);
            }
            if ("isTx".equals(method.getName())) {
                return false;
            }
            if ("toString".equals(method.getName())) {
                return "PagedRecordingSession";
            }
            throw new UnsupportedOperationException(method.toString());
        }
    }

    private static final class PagedStream {

        private static final int ORDERED_SCAN_VERSION =
                ScanStreamVersion.SCAN_STREAM_VERSION_ORDERED_BY_KEY_VALUE;

        private final List<List<Integer>> pages;
        private final int failPage;
        private final int responseVersion;
        private final List<ScanStreamReq> requests;
        private int page;
        private int dataRequests;
        private int closeRequests;
        private RuntimeException closeFailure;
        private boolean clientCompleted;

        private PagedStream(List<List<Integer>> pages, int failPage) {
            this(pages, failPage, ORDERED_SCAN_VERSION);
        }

        private PagedStream(List<List<Integer>> pages, int failPage,
                            int responseVersion) {
            this.pages = pages;
            this.failPage = failPage;
            this.responseVersion = responseVersion;
            this.requests = new ArrayList<>();
            this.page = 0;
            this.dataRequests = 0;
            this.closeRequests = 0;
            this.clientCompleted = false;
        }

        private StreamObserver<ScanStreamReq> open(
                StreamObserver<KvPageRes> response) {
            return new StreamObserver<ScanStreamReq>() {
                @Override
                public void onNext(ScanStreamReq request) {
                    if (request.getCloseFlag() != 0) {
                        closeRequests++;
                        if (closeFailure != null) {
                            throw closeFailure;
                        }
                        response.onCompleted();
                        return;
                    }
                    requests.add(request);
                    dataRequests++;
                    if (page == failPage) {
                        response.onError(new IllegalStateException(
                                "injected page failure"));
                        return;
                    }
                    List<Integer> keys = pages.get(page++);
                    KvPageRes.Builder result = KvPageRes.newBuilder()
                                                       .setVersion(responseVersion)
                                                       .setOver(page ==
                                                                pages.size() &&
                                                                failPage < 0);
                    for (int key : keys) {
                        ByteString bytes = ByteString.copyFrom(keyBytes(key));
                        result.addData(Kv.newBuilder()
                                         .setKey(bytes)
                                         .setValue(bytes));
                    }
                    response.onNext(result.build());
                }

                @Override
                public void onError(Throwable throwable) {
                    clientCompleted = true;
                }

                @Override
                public void onCompleted() {
                    clientCompleted = true;
                }
            };
        }
    }
}
