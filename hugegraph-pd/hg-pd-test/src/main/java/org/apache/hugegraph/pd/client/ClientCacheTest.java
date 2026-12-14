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

package org.apache.hugegraph.pd.client;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.hugegraph.pd.common.GraphCache;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Metapb.Partition;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.junit.Test;

import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;

import io.grpc.Status;

public class ClientCacheTest {

    private static final String GRAPH = "cached-graph";
    private static final Partition FIRST = partition(1, 0, 10);
    private static final Partition SECOND = partition(2, 0, 10);

    @Test
    public void testRemovingOldPartitionPreservesReplacementRoute() throws Exception {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        graph.updatePartition(FIRST);

        FutureTask<Partition> removal = new FutureTask<>(() -> graph.removePartition(1));
        Thread worker = new Thread(removal, "remove-old-range");
        ReentrantReadWriteLock lock = graph.getLock();
        lock.writeLock().lock();
        try {
            worker.start();
            awaitQueued(lock, worker, removal);
            graph.updatePartition(SECOND);
        } finally {
            lock.writeLock().unlock();
        }

        assertEquals(FIRST, removal.get(5, TimeUnit.SECONDS));
        assertEquals(Integer.valueOf(2), graph.getRange().get(0L));
        assertEquals(Integer.valueOf(2), graph.getRange().get(9L));
        assertNull(graph.getRange().get(10L));
    }

    @Test
    public void testMovingPartitionReplacesItsOldRangeAndKeepsNeighbour() {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        Partition neighbour = partition(2, 10, 20);
        Partition moved = partition(1, 5, 15);
        graph.init(List.of(FIRST, neighbour));

        graph.updatePartition(moved);

        assertNull(graph.getPartitionByCode(4));
        assertEquals(moved, graph.getPartitionByCode(5));
        assertEquals(moved, graph.getPartitionByCode(14));
        assertEquals(neighbour, graph.getPartitionByCode(15));
    }

    @Test
    public void testRemovalKeepsSlicesAlreadyTakenByAnotherPartition() {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        Partition replacement = partition(2, 3, 7);
        graph.init(List.of(FIRST, replacement));
        // An older move can leave fragments outside the bounds in partition metadata.
        Partition moved = partition(1, 10, 20);
        graph.getPartitions().put(FIRST.getId(), moved);
        graph.removePartition(FIRST.getId());
        graph.updatePartition(moved);

        assertNull(graph.getPartitionByCode(2));
        assertEquals(replacement, graph.getPartitionByCode(3));
        assertEquals(replacement, graph.getPartitionByCode(6));
        assertNull(graph.getPartitionByCode(7));
    }

    @Test
    public void testMetadataOnlyUpdateDoesNotReclaimSplitRange() {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        Partition split = partition(2, 3, 7);
        Partition updated = FIRST.toBuilder().setVersion(1).build();
        graph.init(List.of(FIRST, split));

        graph.updatePartition(updated);

        assertEquals(updated, graph.getPartitionByCode(2));
        assertEquals(split, graph.getPartitionByCode(3));
        assertEquals(split, graph.getPartitionByCode(6));
        assertEquals(updated, graph.getPartitionByCode(7));
    }

    @Test
    public void testInvalidFullRefreshKeepsPublishedRoutes() {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        Partition neighbour = partition(2, 10, 20);
        graph.refreshIfUnchanged(graph.routingRevision(), List.of(FIRST, neighbour));
        long revision = graph.routingRevision();

        assertThrows(IllegalArgumentException.class, () -> graph.refreshIfUnchanged(
                revision, List.of(SECOND, partition(3, 30, 20), neighbour)));
        assertEquals(revision, graph.routingRevision());
        assertTrue(graph.getInitialized().get());
        assertEquals(FIRST, graph.getPartitionByCode(5));
        assertEquals(neighbour, graph.getPartitionByCode(15));

        graph.refreshIfUnchanged(revision, List.of());
        assertNull(graph.getPartitionByCode(5));
        assertTrue(graph.getInitialized().get());
    }

    @Test
    public void testInvalidPartitionMetadataCannotKeepDeletedRoute() {
        GraphCache graph = new GraphCache(Metapb.Graph.newBuilder().setGraphName(GRAPH).build());
        Partition replacement = partition(2, 3, 7);
        Partition invalid = partition(1, 10, 5);
        graph.init(List.of(FIRST, replacement));

        assertFalse(graph.updatePartition(invalid));
        assertEquals(FIRST, graph.getPartitionByCode(2));

        graph.getPartitions().put(FIRST.getId(), invalid);
        graph.removePartition(FIRST.getId());
        assertNull(graph.getPartitionByCode(2));
        assertEquals(replacement, graph.getPartitionByCode(5));
    }

    @Test
    public void testCacheHitUsesOnlyPublishedRoutes() throws Exception {
        PDClient pd = mockPd();
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST));
        ClientCache cache = new ClientCache(pd);
        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 5).getKey());

        GraphCache graph = graphFrom(cache);
        ReentrantReadWriteLock lock = graph.getLock();
        FutureTask<Partition> lookup = new FutureTask<>(() ->
                cache.getPartitionByCode(GRAPH, 5).getKey());
        Thread worker = new Thread(lookup, "look-up-cached-range");
        lock.writeLock().lock();
        try {
            // Change the writer's range map without publishing a matching partition yet.
            graph.getRange().put(Range.closedOpen(0L, 10L), SECOND.getId());
            worker.start();
            assertEquals(FIRST, lookup.get(2, TimeUnit.SECONDS));
            graph.updatePartition(SECOND);
        } finally {
            lock.writeLock().unlock();
        }

        assertEquals(SECOND, cache.getPartitionByCode(GRAPH, 5).getKey());
    }

    @Test
    public void testSlowRefreshPreservesCacheHitsAndConcurrentUpdates() throws Exception {
        PDClient pd = mockPd();
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch refreshAllowed = new CountDownLatch(1);
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST))
                                        .thenAnswer(call -> {
                                            refreshStarted.countDown();
                                            assertTrue(refreshAllowed.await(10, TimeUnit.SECONDS));
                                            return partitionCache(FIRST);
                                        });
        ClientCache cache = new ClientCache(pd);
        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 5).getKey());

        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            var miss = workers.submit(() -> cache.getPartitionByCode(GRAPH, 35));
            assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
            var hit = workers.submit(() -> cache.getPartitionByCode(GRAPH, 5).getKey());
            assertEquals(FIRST, hit.get(2, TimeUnit.SECONDS));
            var update = workers.submit(() -> cache.update(GRAPH, SECOND.getId(), SECOND));
            assertTrue(update.get(2, TimeUnit.SECONDS));
            refreshAllowed.countDown();
            assertNull(miss.get(5, TimeUnit.SECONDS));
            assertEquals(SECOND, cache.getPartitionByCode(GRAPH, 5).getKey());
        } finally {
            refreshAllowed.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    public void testRefreshPopulatesAdjacentRange() throws Exception {
        PDClient pd = mockPd();
        Partition adjacent = partition(2, 10, 20);
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST))
                                        .thenReturn(Pdpb.CachePartitionResponse.newBuilder()
                                                .addPartitions(FIRST).addPartitions(adjacent).build());
        ClientCache cache = new ClientCache(pd);

        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 9).getKey());
        assertEquals(adjacent, cache.getPartitionByCode(GRAPH, 10).getKey());
        assertEquals(adjacent, cache.getPartitionByCode(GRAPH, 19).getKey());
        verify(pd, times(2)).getPartitionCache(GRAPH);
    }

    @Test
    public void testRefreshCannotReuseRevisionFromIncompleteWrite() throws Exception {
        PDClient pd = mockPd();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch sendResponse = new CountDownLatch(1);
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST))
                                        .thenAnswer(call -> {
                                            loading.countDown();
                                            assertTrue(sendResponse.await(5, TimeUnit.SECONDS));
                                            return partitionCache(FIRST);
                                        });
        ClientCache cache = new ClientCache(pd);
        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 5).getKey());
        GraphCache graph = graphFrom(cache);
        RangeMap<Long, Integer> delegate = graph.getRange();
        @SuppressWarnings("unchecked")
        RangeMap<Long, Integer> pausedRange = mock(RangeMap.class, delegatesTo(delegate));
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch finishWrite = new CountDownLatch(1);
        Range<Long> span = Range.closedOpen(0L, 10L);
        doAnswer(call -> {
            writing.countDown();
            assertTrue(finishWrite.await(5, TimeUnit.SECONDS));
            delegate.put(span, SECOND.getId());
            return null;
        }).when(pausedRange).put(span, SECOND.getId());
        graph.setRange(pausedRange);

        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            var update = workers.submit(() -> cache.update(GRAPH, SECOND.getId(), SECOND));
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            var miss = workers.submit(() -> cache.getPartitionByCode(GRAPH, 35));
            assertTrue(loading.await(5, TimeUnit.SECONDS));

            finishWrite.countDown();
            assertTrue(update.get(5, TimeUnit.SECONDS));
            sendResponse.countDown();
            assertNull(miss.get(5, TimeUnit.SECONDS));
            assertEquals(SECOND, cache.getPartitionByCode(GRAPH, 5).getKey());
        } finally {
            finishWrite.countDown();
            sendResponse.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    public void testIdenticalUpdateInvalidatesStaleRefresh() throws Exception {
        PDClient pd = mockPd();
        Partition adjacent = partition(2, 10, 20);
        assertStaleRefreshIgnored(pd, partitionCache(adjacent),
                                  cache -> assertFalse(cache.update(GRAPH, FIRST.getId(), FIRST)));
    }

    @Test
    public void testUncachedPartitionInvalidationInvalidatesStaleRefresh() throws Exception {
        PDClient pd = mockPd();
        Partition adjacent = partition(2, 10, 20);
        doCallRealMethod().when(pd).invalidPartitionCache(GRAPH, adjacent.getId());
        Field field = PDClient.class.getDeclaredField("cache");
        field.setAccessible(true);
        assertStaleRefreshIgnored(pd, partitionCache(adjacent), cache -> {
            field.set(pd, cache);
            pd.invalidPartitionCache(GRAPH, adjacent.getId());
        });
    }

    @Test
    public void testFailedRefreshLeavesMissingRouteForRpcFallback() throws Exception {
        PDClient pd = mockPd();
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST))
                                        .thenThrow(Status.UNAVAILABLE.asRuntimeException());
        ClientCache cache = new ClientCache(pd);

        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 4).getKey());
        assertNull(cache.getPartitionByCode(GRAPH, 11));
        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 4).getKey());
    }

    private static void assertStaleRefreshIgnored(PDClient pd,
                                                  Pdpb.CachePartitionResponse stale,
                                                  CacheChange action) throws Exception {
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch refreshAllowed = new CountDownLatch(1);
        when(pd.getPartitionCache(GRAPH)).thenReturn(partitionCache(FIRST))
                                        .thenAnswer(call -> {
                                            refreshStarted.countDown();
                                            assertTrue(refreshAllowed.await(5, TimeUnit.SECONDS));
                                            return stale;
                                        });
        ClientCache cache = new ClientCache(pd);
        assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 5).getKey());
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            var miss = worker.submit(() -> cache.getPartitionByCode(GRAPH, 15));
            assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
            action.apply(cache);
            refreshAllowed.countDown();
            assertNull(miss.get(5, TimeUnit.SECONDS));
            assertEquals(FIRST, cache.getPartitionByCode(GRAPH, 5).getKey());
        } finally {
            refreshAllowed.countDown();
            worker.shutdownNow();
        }
    }

    @FunctionalInterface
    private interface CacheChange {

        void apply(ClientCache cache) throws Exception;
    }

    private static void awaitQueued(ReentrantReadWriteLock lock, Thread worker, FutureTask<?> task)
                                    throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!lock.hasQueuedThread(worker) && !task.isDone() && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertTrue("the cache operation must acquire the graph lock", lock.hasQueuedThread(worker));
    }

    private static GraphCache graphFrom(ClientCache cache) throws ReflectiveOperationException {
        Field caches = ClientCache.class.getDeclaredField("caches");
        caches.setAccessible(true);
        return (GraphCache) ((Map<?, ?>) caches.get(cache)).get(GRAPH);
    }

    private static Partition partition(int id, long begin, long end) {
        return Partition.newBuilder().setGraphName(GRAPH).setId(id)
                        .setStartKey(begin).setEndKey(end).build();
    }

    private static Pdpb.CachePartitionResponse partitionCache(Partition partition) {
        return Pdpb.CachePartitionResponse.newBuilder().addPartitions(partition).build();
    }

    private static PDClient mockPd() throws Exception {
        PDClient pd = mock(PDClient.class);
        Metapb.Shard leader = Metapb.Shard.newBuilder().setStoreId(123)
                                         .setRole(Metapb.ShardRole.Leader).build();
        when(pd.getClientCache()).thenReturn(Pdpb.CacheResponse.newBuilder()
                .addShards(Metapb.ShardGroup.newBuilder().setId(1).addShards(leader))
                .addShards(Metapb.ShardGroup.newBuilder().setId(2).addShards(leader))
                .build());
        return pd;
    }
}
