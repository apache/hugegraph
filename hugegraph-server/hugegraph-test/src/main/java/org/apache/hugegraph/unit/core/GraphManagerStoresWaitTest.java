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

package org.apache.hugegraph.unit.core;

import java.lang.reflect.Constructor;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import org.apache.hugegraph.api.filter.AuthenticationFilter;
import org.apache.hugegraph.api.profile.ReadinessAPI;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.store.grpc.state.HgStoreStateGrpc;
import org.apache.hugegraph.store.grpc.state.ScanState;
import org.apache.hugegraph.store.grpc.state.SubStateReq;
import org.mockito.Mockito;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.UriInfo;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.core.GraphManager.Readiness;
import org.apache.hugegraph.pd.client.PDConfig;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.junit.Test;

/**
 * The startup wait for a PD cluster (issue #3203): poll a readiness probe
 * until the cluster is ready, bounded by pd.stores_wait_timeout, with every
 * call's deadline bounded by the remaining budget.
 */
public class GraphManagerStoresWaitTest extends BaseUnitTest {

    @Test
    public void readinessIsAnonymousAndRevealsOnlyStatus() {
        var request = Mockito.mock(ContainerRequestContext.class);
        UriInfo uri = Mockito.mock(UriInfo.class);
        Mockito.when(request.getUriInfo()).thenReturn(uri);
        Mockito.when(uri.getPath()).thenReturn("readiness", "readiness/private");
        Assert.assertTrue(AuthenticationFilter.isWhiteAPI(request));
        Assert.assertFalse(AuthenticationFilter.isWhiteAPI(request));
        GraphManager manager = Mockito.mock(GraphManager.class);
        Mockito.when(manager.storageReady()).thenReturn(false, true);
        ReadinessAPI api = new ReadinessAPI();
        var unavailable = api.readiness(manager);
        Assert.assertEquals(503, unavailable.getStatus());
        Assert.assertFalse(unavailable.hasEntity());
        Assert.assertEquals(200, api.readiness(manager).getStatus());
    }

    @Test
    public void servingNeedsLiveStoreEvenWhenPdReportsHealthy() throws Exception {
        Server store = ServerBuilder.forPort(0).addService(new HgStoreStateGrpc.HgStoreStateImplBase() {
            @Override
            public void getScanState(SubStateReq request, StreamObserver<ScanState> observer) {
                observer.onNext(ScanState.getDefaultInstance());
                observer.onCompleted();
            }
        }).build().start();
        var active = Metapb.Store.newBuilder().setAddress("127.0.0.1:" + store.getPort())
                           .setState(Metapb.StoreState.Up).build();
        Server pd = ServerBuilder.forPort(0).addService(new PDGrpc.PDImplBase() {
            @Override
            public void getClusterStats(Pdpb.GetClusterStatsRequest request,
                                        StreamObserver<Pdpb.GetClusterStatsResponse> observer) {
                observer.onNext(Pdpb.GetClusterStatsResponse.newBuilder()
                        .setCluster(Metapb.ClusterStats.getDefaultInstance()).build());
                observer.onCompleted();
            }

            @Override
            public void getAllStores(Pdpb.GetAllStoresRequest request,
                                     StreamObserver<Pdpb.GetAllStoresResponse> observer) {
                observer.onNext(Pdpb.GetAllStoresResponse.newBuilder().addStores(active).build());
                observer.onCompleted();
            }
        }).build().start();
        try {
            Class<?> clazz = Class.forName("org.apache.hugegraph.core.GraphManager$PdReadinessProbe");
            var constructor = clazz.getDeclaredConstructor(PDConfig.class);
            constructor.setAccessible(true);
            var serving = clazz.getDeclaredMethod("serving");
            serving.setAccessible(true);
            try (var probe = (AutoCloseable) constructor.newInstance(
                    PDConfig.of("127.0.0.1:" + pd.getPort()))) {
                Assert.assertTrue((boolean) serving.invoke(probe));
                var field = clazz.getDeclaredField("channels");
                field.setAccessible(true);
                var channels = (Map<?, ?>) field.get(probe);
                var original = Map.copyOf(channels);
                Assert.assertEquals(2, original.size());
                Assert.assertTrue((boolean) serving.invoke(probe));
                Assert.assertEquals(original, channels);
                store.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                Assert.assertFalse((boolean) serving.invoke(probe));
                Assert.assertTrue(((ManagedChannel) original.get(active.getAddress())).isShutdown());
                Assert.assertEquals(1, channels.size());
            }
        } finally {
            pd.shutdownNow();
            store.shutdownNow();
        }
    }

    private static Map.Entry<Readiness, String> answer(Readiness r, String m) {
        return new AbstractMap.SimpleImmutableEntry<>(r, m);
    }

    @Test
    public void testProbeAcceptsLargePartitionResponse() throws Exception {
        Metapb.Partition partition = Metapb.Partition.newBuilder()
                .setGraphName("graph-" + "x".repeat(120)).build();
        Pdpb.QueryPartitionsResponse response =
                Pdpb.QueryPartitionsResponse.newBuilder()
                    .addAllPartitions(Collections.nCopies(40000, partition))
                    .build();
        Assert.assertTrue(response.getSerializedSize() > 4 * 1024 * 1024);
        Server server = ServerBuilder.forPort(0)
                .addService(new PDGrpc.PDImplBase() {
                    @Override
                    public void queryPartitions(Pdpb.QueryPartitionsRequest request,
                                                StreamObserver<Pdpb.QueryPartitionsResponse> observer) {
                        observer.onNext(response);
                        observer.onCompleted();
                    }
                }).build().start();
        try {
            Class<?> clazz = Class.forName(
                    "org.apache.hugegraph.core.GraphManager$PdReadinessProbe");
            Constructor<?> constructor = clazz.getDeclaredConstructor(PDConfig.class);
            constructor.setAccessible(true);
            Object probe = constructor.newInstance(
                    PDConfig.of("127.0.0.1:" + server.getPort()));
            try (AutoCloseable closeable = (AutoCloseable) probe) {
                Map.Entry<Readiness, String> result =
                        ((GraphManager.ReadinessProbe) probe).probe(10000);
                Assert.assertEquals(result.getValue(), Readiness.READY, result.getKey());
            }
        } finally {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testInitialisedClusterIsNotWaitedFor() {
        // a restart with one store down: partitions exist, PD may even say
        // Cluster_Not_Ready, the server must not wait
        AtomicInteger calls = new AtomicInteger();
        long waited = GraphManager.waitForCluster(deadline -> {
            calls.incrementAndGet();
            return answer(Readiness.READY, "cluster already has 12 partition(s)");
        }, 300, 5);
        Assert.assertEquals(0L, waited);
        Assert.assertEquals(1, calls.get());
    }

    @Test
    public void testColdStartWaitsUntilPdReportsOk() {
        // first boot: stores register over time, PD flips to Cluster_OK on
        // the fourth poll; one unreachable answer in between is retried
        List<Map.Entry<Readiness, String>> answers = new ArrayList<>();
        answers.add(answer(Readiness.NOT_READY, "Cluster_Not_Ready: 0 stores"));
        answers.add(answer(Readiness.UNREACHABLE, "pd-1:8686: UNAVAILABLE"));
        answers.add(answer(Readiness.NOT_READY, "Cluster_Not_Ready: 1 store"));
        answers.add(answer(Readiness.READY, "PD reports Cluster_OK"));
        AtomicInteger calls = new AtomicInteger();
        long waited = GraphManager.waitForCluster(deadline -> {
            int i = Math.min(calls.getAndIncrement(), answers.size() - 1);
            return answers.get(i);
        }, 60, 1);
        Assert.assertEquals(4, calls.get());
        Assert.assertTrue("waited " + waited, waited >= 2 && waited <= 5);
    }

    @Test
    public void testBlackholedPdStaysWithinTheBudget() {
        // every call hangs for its whole deadline (a black-holed PD): the
        // deadline handed to the probe must shrink with the budget, and the
        // total wait must not exceed the timeout by more than one poll
        List<Long> deadlines = new ArrayList<>();
        long start = System.currentTimeMillis();
        Assert.assertThrows(HugeException.class, () -> {
            GraphManager.waitForCluster(deadline -> {
                deadlines.add(deadline);
                try {
                    Thread.sleep(deadline);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return answer(Readiness.UNREACHABLE, "pd:8686: DEADLINE_EXCEEDED");
            }, 3, 1);
        }, e -> {
            Assert.assertContains("Timed out after 3s", e.getMessage());
            Assert.assertContains("DEADLINE_EXCEEDED", e.getMessage());
            Assert.assertContains("pd.stores_wait_timeout", e.getMessage());
        });
        long elapsed = System.currentTimeMillis() - start;
        Assert.assertTrue("elapsed " + elapsed, elapsed < 5000);
        Assert.assertFalse(deadlines.isEmpty());
        for (long d : deadlines) {
            Assert.assertTrue("deadline " + d, d > 0 && d <= 1000);
        }
    }

    @Test
    public void testTimeoutKeepsPdsLastMessage() {
        Assert.assertThrows(HugeException.class, () -> {
            GraphManager.waitForCluster(deadline -> answer(
                    Readiness.NOT_READY,
                    "Cluster_Not_Ready: The number of active stores is 1, " +
                    "less than pd.initial-store-count:3"), 2, 1);
        }, e -> {
            Assert.assertContains("less than pd.initial-store-count:3",
                                  e.getMessage());
            Assert.assertContains("pd.stores_wait_timeout", e.getMessage());
        });
    }
}
