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
import static org.junit.Assert.assertTrue;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import org.apache.hugegraph.pd.common.GraphCache;
import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.junit.After;
import org.junit.Test;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;

public class PDClientFallbackTest {

    private static final String GRAPH = "fallback-graph";
    private static final Metapb.Partition FIRST = partition(1, 0, 10);
    private static final Metapb.Partition ADJACENT = partition(2, 10, 20);
    private static final Metapb.Partition OLD = ADJACENT.toBuilder().setVersion(1).build();
    private static final Metapb.Shard LEADER = Metapb.Shard.newBuilder()
                                                        .setRole(Metapb.ShardRole.Leader)
                                                        .setStoreId(17)
                                                        .build();

    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final List<Gate> gates = new ArrayList<>();

    @After
    public void stopWorkers() throws InterruptedException {
        this.gates.forEach(gate -> gate.open.countDown());
        this.workers.shutdownNow();
        assertTrue(this.workers.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    public void testByCodeFallsBackAfterUnavailableFullRefreshAndCachesResult() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByCodeMethod());
        channel.failRefresh = true;
        PDClient client = newClient(channel);

        assertEquals(FIRST, client.getPartitionByCode(GRAPH, 5).getKey());
        assertAdjacent(client.getPartitionByCode(GRAPH, 15));
        assertEquals(2, channel.fullRefreshes.get());
        assertAdjacent(client.getPartitionByCode(GRAPH, 15));
        assertEquals(1, channel.fallbackCalls.get());
        assertEquals(2, channel.fullRefreshes.get());
    }

    @Test
    public void testByCodeFallbackAfterDetachedRefreshAndInvalidation() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByCodeMethod());
        Gate refresh = gate();
        channel.fallback = gate();
        channel.fullSnapshot = call -> call == 2 ? refresh.deliver(snapshot(OLD)) : snapshot(FIRST);
        PDClient client = newClient(channel);
        assertFirst(client);

        var lookup = this.workers.submit(() -> client.getPartitionByCode(GRAPH, 15));
        await(refresh.entered);
        replaceGraph(client);
        refresh.open.countDown();
        await(channel.fallback.entered);
        client.invalidPartitionCache(GRAPH, ADJACENT.getId());
        channel.fallback.open.countDown();

        assertAdjacent(lookup.get(5, TimeUnit.SECONDS));
        assertNull(client.getCache().getPartitionById(GRAPH, ADJACENT.getId()));
        assertEquals(3, channel.fullRefreshes.get());
    }

    @Test
    public void testByIdFallbackAfterDetachedInitialLoadAndFullInvalidation() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByIDMethod());
        Gate initial = gate();
        channel.fallback = gate();
        channel.fullSnapshot = call -> call == 1 ? initial.deliver(snapshot(OLD)) : snapshot(FIRST);
        PDClient client = newClient(channel);

        var lookup = this.workers.submit(() -> client.getPartitionById(GRAPH, ADJACENT.getId()));
        await(initial.entered);
        replaceGraph(client);
        initial.open.countDown();
        await(channel.fallback.entered);
        // Warm the replacement to the same revision so identity still matters for the fallback.
        replaceGraph(client);
        channel.fallback.open.countDown();

        assertAdjacent(lookup.get(5, TimeUnit.SECONDS));
        assertNull(client.getCache().getPartitionById(GRAPH, ADJACENT.getId()));
        assertEquals(3, channel.fullRefreshes.get());
    }

    @Test
    public void testByKeyDoesNotOverwriteNewerPartition() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionMethod());
        channel.fallback = gate();
        PDClient client = newClient(channel);
        assertFirst(client);

        var lookup = this.workers.submit(() -> client.getPartition(GRAPH, new byte[]{1}, 15));
        await(channel.fallback.entered);
        Metapb.Partition replacement = ADJACENT.toBuilder().setStartKey(12).build();
        client.updatePartitionCache(replacement, LEADER);
        channel.fallback.open.countDown();

        assertAdjacent(lookup.get(5, TimeUnit.SECONDS));
        assertEquals(replacement,
                     client.getCache().getPartitionById(GRAPH, ADJACENT.getId()).getKey());
    }

    @Test
    public void testByCodeFallsBackWhenRejectedInitializationCannotReload() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByCodeMethod());
        Gate initial = gate();
        Pdpb.ResponseHeader error = Pdpb.ResponseHeader.newBuilder()
                .setError(Pdpb.Error.newBuilder().setType(Pdpb.ErrorType.NOT_FOUND)).build();
        channel.fullSnapshot = call -> call == 1 ? initial.deliver(snapshot(FIRST)) :
                Pdpb.CachePartitionResponse.newBuilder().setHeader(error).build();
        PDClient client = newClient(channel);
        var load = this.workers.submit(() -> client.getCache().getPartitionById(GRAPH, FIRST.getId()));
        await(initial.entered);
        client.updatePartitionCache(OLD, LEADER);
        initial.open.countDown();
        assertNull(load.get(5, TimeUnit.SECONDS));

        assertAdjacent(client.getPartitionByCode(GRAPH, 15));
        var graph = client.getCache().routeRevision(GRAPH).graph();
        assertFalse(graph.getInitialized().get());
        assertEquals(OLD, graph.getPartition(ADJACENT.getId()));
        assertEquals(2, channel.fullRefreshes.get());
        assertEquals(1, channel.fallbackCalls.get());
    }

    @Test
    public void testByCodeMakesOneFullRequestPerLookupDuringRepeatedInvalidation() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByCodeMethod());
        PDClient client = newClient(channel);
        channel.fullSnapshot = call -> {
            client.invalidPartitionCache(GRAPH, ADJACENT.getId());
            return snapshot(ADJACENT);
        };
        int count = 32;
        Gate start = gate();
        CountDownLatch arrived = new CountDownLatch(count);
        List<Future<KVPair<Metapb.Partition, Metapb.Shard>>> lookups = new ArrayList<>();
        for (int caller = 0; caller < count; caller++) {
            lookups.add(this.workers.submit(() -> {
                arrived.countDown();
                await(start.open);
                return client.getPartitionByCode(GRAPH, 15);
            }));
        }
        await(arrived);
        start.open.countDown();

        for (var lookup : lookups) {
            assertAdjacent(lookup.get(5, TimeUnit.SECONDS));
        }
        assertEquals(count, channel.fullRefreshes.get());
        assertEquals(count, channel.fallbackCalls.get());
    }

    @Test
    public void testQueuedIdLookupsShareLoadAfterRejectedInitialization() throws Exception {
        FallbackChannel channel = new FallbackChannel(PDGrpc.getGetPartitionByIDMethod());
        Gate first = gate();
        Gate second = gate();
        channel.fallback = gate();
        channel.fullSnapshot = call -> switch (call) {
            case 1 -> first.deliver(snapshot(FIRST, ADJACENT));
            case 2 -> second.deliver(snapshot(FIRST, ADJACENT));
            default -> snapshot(FIRST, ADJACENT);
        };
        PDClient client = newClient(channel);
        var initial = this.workers.submit(() -> client.getPartitionById(GRAPH, ADJACENT.getId()));
        await(first.entered);

        Collection<Thread> callers = new ConcurrentLinkedQueue<>();
        List<Future<KVPair<Metapb.Partition, Metapb.Shard>>> queued = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            queued.add(this.workers.submit(() -> {
                callers.add(Thread.currentThread());
                return client.getPartitionById(GRAPH, FIRST.getId());
            }));
        }
        GraphCache graph = client.getCache().routeRevision(GRAPH).graph();
        awaitGraphWaiters(callers, graph, 3);
        client.invalidPartitionCache(GRAPH, ADJACENT.getId());
        first.open.countDown();
        await(channel.fallback.entered);
        await(second.entered);

        channel.fallback.open.countDown();
        assertAdjacent(initial.get(5, TimeUnit.SECONDS));
        awaitGraphWaiters(callers, graph, 2);
        second.open.countDown();
        for (var lookup : queued) {
            assertEquals(FIRST, lookup.get(5, TimeUnit.SECONDS).getKey());
        }
        assertEquals(2, channel.fullRefreshes.get());
        assertEquals(1, channel.fallbackCalls.get());
    }

    private static void awaitGraphWaiters(Collection<Thread> callers, GraphCache graph, int count)
                                          throws InterruptedException {
        var threads = ManagementFactory.getThreadMXBean();
        int monitor = System.identityHashCode(graph);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            long waiting = callers.stream().map(thread -> threads.getThreadInfo(thread.getId()))
                                  .filter(info -> info != null &&
                                                  info.getThreadState() == Thread.State.BLOCKED &&
                                                  info.getLockInfo() != null)
                                  .filter(info -> info.getLockInfo().getIdentityHashCode() == monitor &&
                                                  info.getLockInfo().getClassName()
                                                      .equals(GraphCache.class.getName()))
                                  .count();
            if (waiting == count) {
                return;
            }
            Thread.sleep(1);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("expected " + count + " callers blocked on the graph monitor");
    }

    private static void replaceGraph(PDClient client) {
        client.invalidPartitionCache();
        assertFirst(client);
    }

    private static void assertFirst(PDClient client) {
        assertEquals(FIRST, client.getCache().getPartitionById(GRAPH, FIRST.getId()).getKey());
    }

    private static void assertAdjacent(KVPair<Metapb.Partition, Metapb.Shard> result) {
        assertEquals(ADJACENT, result.getKey());
        assertEquals(LEADER, result.getValue());
    }

    private static Pdpb.CachePartitionResponse snapshot(Metapb.Partition... partitions) {
        return Pdpb.CachePartitionResponse.newBuilder().addAllPartitions(List.of(partitions)).build();
    }

    private Gate gate() {
        Gate gate = new Gate(new CountDownLatch(1), new CountDownLatch(1));
        this.gates.add(gate);
        return gate;
    }

    private record Gate(CountDownLatch entered, CountDownLatch open) {

        void pause() {
            entered.countDown();
            await(open);
        }

        <T> T deliver(T response) {
            pause();
            return response;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static PDClient newClient(Channel channel) throws ReflectiveOperationException {
        PDClient client = PDClient.create(PDConfig.of("test:8686").setEnableCache(true));
        Field field = PDClient.class.getDeclaredField("proxy");
        field.setAccessible(true);
        ((StubProxy) field.get(client)).set(PDGrpc.newBlockingStub(channel));
        return client;
    }

    private static Metapb.Partition partition(int id, long start, long end) {
        return Metapb.Partition.newBuilder().setGraphName(GRAPH).setId(id)
                               .setStartKey(start).setEndKey(end).build();
    }

    private static final class FallbackChannel extends Channel {

        private final String fallbackMethod;
        private final AtomicInteger fullRefreshes = new AtomicInteger();
        private final AtomicInteger fallbackCalls = new AtomicInteger();
        private Gate fallback;
        private boolean failRefresh;
        private IntFunction<Pdpb.CachePartitionResponse> fullSnapshot = call -> snapshot(FIRST);

        private FallbackChannel(MethodDescriptor<?, Pdpb.GetPartitionResponse> fallbackMethod) {
            this.fallbackMethod = fallbackMethod.getFullMethodName();
        }

        @Override
        public String authority() {
            return "test";
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions options) {
            return new ClientCall<>() {

                private Listener<RespT> listener;
                private ReqT request;

                @Override
                public void start(Listener<RespT> listener, Metadata headers) {
                    this.listener = listener;
                }

                @Override
                public void request(int numMessages) {
                }

                @Override
                public void cancel(String message, Throwable cause) {
                }

                @Override
                public void sendMessage(ReqT message) {
                    this.request = message;
                    if (message instanceof Pdpb.GetPartitionByCodeRequest request) {
                        assertEquals(GRAPH, request.getGraphName());
                        assertEquals(15, request.getCode());
                    }
                }

                @Override
                @SuppressWarnings("unchecked")
                public void halfClose() {
                    Object response;
                    String name = method.getFullMethodName();
                    if (name.equals(PDGrpc.getGetCacheMethod().getFullMethodName())) {
                        response = Pdpb.CacheResponse.newBuilder()
                                .addShards(group(FIRST.getId())).addShards(group(ADJACENT.getId()))
                                .build();
                    } else if (name.equals(PDGrpc.getGetPartitionsMethod().getFullMethodName())) {
                        int count = fullRefreshes.incrementAndGet();
                        if (failRefresh && count > 1) {
                            this.listener.onClose(Status.UNAVAILABLE, new Metadata());
                            return;
                        }
                        response = fullSnapshot.apply(count);
                    } else {
                        assertEquals(fallbackMethod, name);
                        fallbackCalls.incrementAndGet();
                        if (fallback != null) {
                            fallback.pause();
                        }
                        Metapb.Partition partition = ADJACENT;
                        if (this.request instanceof Pdpb.GetPartitionByIDRequest byId &&
                            byId.getPartitionId() == FIRST.getId()) {
                            partition = FIRST;
                        }
                        response = Pdpb.GetPartitionResponse.newBuilder()
                                                           .setPartition(partition).setLeader(LEADER)
                                                           .build();
                    }
                    this.listener.onMessage((RespT) response);
                    this.listener.onClose(Status.OK, new Metadata());
                }
            };
        }

        private static Metapb.ShardGroup group(int id) {
            return Metapb.ShardGroup.newBuilder().setId(id).addShards(LEADER).build();
        }
    }
}
