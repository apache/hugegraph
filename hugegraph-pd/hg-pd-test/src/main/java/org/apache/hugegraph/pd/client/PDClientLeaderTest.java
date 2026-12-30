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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.common.PdChannels;
import org.apache.hugegraph.pd.grpc.MetaTask;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.mockito.Mockito;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

public class PDClientLeaderTest {

    private final String prefix = "pd-leader-test-" + UUID.randomUUID();
    private final List<TestChannel> peers = new ArrayList<>();
    private ConcurrentMap<String, ManagedChannel> channels;
    private ManagedChannel previousChannel;

    @SuppressWarnings("unchecked")
    @Before
    public void setUp() throws Exception {
        this.channels = (ConcurrentMap<String, ManagedChannel>) field("channels").get(null);
        this.previousChannel = (ManagedChannel) field("channel").get(null);
    }

    @After
    public void tearDown() throws Exception {
        for (TestChannel peer : this.peers) {
            this.channels.remove(peer.address, peer);
            peer.shutdownNow();
        }
        field("channel").set(null, this.previousChannel);
    }

    @Test
    public void testRegistrationUsesDiscoveredLeader() throws Exception {
        TestChannel leader = addPeer("leader");
        TestChannel follower = addPeer("follower");
        follower.leaderAddress = leader.address;
        PDClient client = newClient(follower.address, leader.address);

        Assert.assertEquals(17L, client.registerStore(Metapb.Store.getDefaultInstance()));

        Assert.assertEquals(1, follower.discoveryCalls);
        Assert.assertEquals(0, follower.registrationCalls);
        Assert.assertEquals(1, leader.registrationCalls);
    }

    @Test
    public void testRegistrationReusesPeerWhenAlreadyLeader() throws Exception {
        TestChannel leader = addPeer("leader");
        PDClient client = newClient(leader.address, leader.address);

        Assert.assertEquals(17L, client.registerStore(Metapb.Store.getDefaultInstance()));

        Assert.assertEquals(1, leader.discoveryCalls);
        Assert.assertEquals(1, leader.registrationCalls);
    }

    @Test
    public void testDiscoveryFailureTriesNextPeer() throws Exception {
        TestChannel unavailable = addPeer("unavailable");
        unavailable.failDiscovery = true;
        TestChannel leader = addPeer("leader");
        PDClient client = newClient(unavailable.address + "," + leader.address, leader.address);

        Assert.assertEquals(17L, client.registerStore(Metapb.Store.getDefaultInstance()));

        Assert.assertEquals(1, unavailable.discoveryCalls);
        Assert.assertEquals(0, unavailable.registrationCalls);
        Assert.assertEquals(1, leader.discoveryCalls);
        Assert.assertEquals(1, leader.registrationCalls);
    }

    @Test
    public void testStoreStatusPreservesOfflineFilterAtLeader() throws Exception {
        TestChannel leader = addPeer("leader");
        TestChannel follower = addPeer("follower");
        follower.leaderAddress = leader.address;
        PDClient client = newClient(follower.address, leader.address);
        Metapb.Store active = Metapb.Store.newBuilder().setId(17).setState(Metapb.StoreState.Up)
                                         .build();
        Metapb.Store offline = active.toBuilder().setId(18).setState(Metapb.StoreState.Offline)
                                     .build();
        leader.storeStatuses = List.of(
                Pdpb.GetAllStoresResponse.newBuilder().addStores(active).addStores(offline)
                                         .build(),
                Pdpb.GetAllStoresResponse.newBuilder().addStores(active).build());

        Assert.assertEquals(List.of(active, offline), client.getStoreStatus(false));
        Assert.assertEquals(List.of(active), client.getStoreStatus(true));
        Assert.assertEquals(List.of(false, true), leader.offlineFilters);
        Assert.assertTrue(follower.offlineFilters.isEmpty());
    }

    @Test
    public void testPartitionLookupPreservesStoreIdAtLeader() throws Exception {
        TestChannel leader = addPeer("leader");
        TestChannel follower = addPeer("follower");
        follower.leaderAddress = leader.address;
        PDClient client = newClient(follower.address, leader.address);
        var first = Metapb.Partition.newBuilder().setGraphName("graph").setId(0).build();
        var second = first.toBuilder().setId(1).build();
        leader.partitionResults = List.of(
                Pdpb.QueryPartitionsResponse.newBuilder().addPartitions(first)
                                             .addPartitions(second).build(),
                Pdpb.QueryPartitionsResponse.getDefaultInstance());

        Assert.assertEquals(List.of(first, second), client.getPartitionsByStore(17L));
        Assert.assertTrue(client.getPartitionsByStore(18L).isEmpty());
        Assert.assertEquals(List.of(Metapb.PartitionQuery.newBuilder().setStoreId(17L).build(),
                                    Metapb.PartitionQuery.newBuilder().setStoreId(18L).build()),
                            leader.partitionQueries);
        Assert.assertTrue(follower.partitionQueries.isEmpty());
    }

    @Test
    public void testAdministrativeRequestsReachLeader() throws Exception {
        TestChannel leader = addPeer("leader");
        TestChannel follower = addPeer("follower");
        follower.leaderAddress = leader.address;
        PDClient client = newClient(follower.address, leader.address);
        leader.administrativeResponses.put(PDGrpc.getDbCompactionMethod(),
                                           Pdpb.DbCompactionResponse.getDefaultInstance());
        leader.administrativeResponses.put(PDGrpc.getMovePartitionMethod(),
                                           Pdpb.MovePartitionResponse.getDefaultInstance());
        leader.administrativeResponses.put(PDGrpc.getBalanceLeadersMethod(),
                                           Pdpb.BalanceLeadersResponse.getDefaultInstance());
        leader.administrativeResponses.put(PDGrpc.getReportTaskMethod(),
                                           Pdpb.ReportTaskResponse.getDefaultInstance());
        follower.administrativeResponses.putAll(leader.administrativeResponses);
        var move = Pdpb.MovePartitionParam.newBuilder().setPartitionId(3)
                                          .setSrcStoreId(17).setDstStoreId(18).build();
        var task = MetaTask.Task.newBuilder().setId(7)
                           .setType(MetaTask.TaskType.Move_Partition)
                           .setState(MetaTask.TaskState.Task_Success).build();

        client.dbCompaction();
        client.dbCompaction("graph+v");
        client.balancePartition();
        client.movePartition(Pdpb.OperationMode.Expert, List.of(move));
        client.balanceLeaders();
        client.reportTask(task);

        var header = Pdpb.RequestHeader.getDefaultInstance();
        Assert.assertEquals(List.of(
                Pdpb.DbCompactionRequest.newBuilder().setHeader(header).build(),
                Pdpb.DbCompactionRequest.newBuilder().setHeader(header).setTableName("graph+v").build(),
                Pdpb.MovePartitionRequest.newBuilder().setHeader(header).setMode(Pdpb.OperationMode.Auto).build(),
                Pdpb.MovePartitionRequest.newBuilder().setHeader(header).setMode(Pdpb.OperationMode.Expert)
                                         .addParam(move).build(),
                Pdpb.BalanceLeadersRequest.newBuilder().setHeader(header).build(),
                Pdpb.ReportTaskRequest.newBuilder().setHeader(header).setTask(task).build()),
                            leader.administrativeRequests);
        Assert.assertTrue(follower.administrativeRequests.isEmpty());
    }

    @Test
    public void testAdministrativeErrorsReachCaller() throws Exception {
        TestChannel leader = addPeer("leader");
        PDClient client = newClient(leader.address, leader.address);
        var error = Pdpb.ResponseHeader.newBuilder().setError(
                Pdpb.Error.newBuilder().setType(Pdpb.ErrorType.NO_ACTIVE_STORE)
                          .setMessage("No active Store")).build();
        leader.administrativeResponses.put(PDGrpc.getDbCompactionMethod(),
                                           Pdpb.DbCompactionResponse.newBuilder().setHeader(error).build());
        leader.administrativeResponses.put(PDGrpc.getMovePartitionMethod(),
                                           Pdpb.MovePartitionResponse.newBuilder().setHeader(error).build());
        leader.administrativeResponses.put(PDGrpc.getBalanceLeadersMethod(),
                                           Pdpb.BalanceLeadersResponse.newBuilder().setHeader(error).build());
        leader.administrativeResponses.put(PDGrpc.getReportTaskMethod(),
                                           Pdpb.ReportTaskResponse.newBuilder().setHeader(error).build());

        assertNoActiveStore(client::dbCompaction);
        assertNoActiveStore(() -> client.dbCompaction("graph+v"));
        assertNoActiveStore(client::balancePartition);
        assertNoActiveStore(() -> client.movePartition(Pdpb.OperationMode.Expert, List.of()));
        assertNoActiveStore(client::balanceLeaders);
        assertNoActiveStore(() -> client.reportTask(MetaTask.Task.getDefaultInstance()));
    }

    private static void assertNoActiveStore(ThrowingRunnable call) {
        PDException error = Assert.assertThrows(PDException.class, call);
        Assert.assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
    }

    @Test
    public void testPartitionAndStoreCacheOperationsUseRequestedIds() throws Exception {
        PDClient client = PDClient.create(PDConfig.of("127.0.0.1:1").setEnableCache(true));
        ClientCache cache = Mockito.mock(ClientCache.class);
        field("cache").set(client, cache);
        var partition = Metapb.Partition.newBuilder().setGraphName("graph").setId(3).build();
        var leader = Metapb.Shard.newBuilder().setStoreId(17).setRole(Metapb.ShardRole.Leader).build();
        var follower = Metapb.Shard.newBuilder().setStoreId(18)
                                   .setRole(Metapb.ShardRole.Follower).build();
        Mockito.when(cache.getPartitionById("graph", 3)).thenReturn(new KVPair<>(partition, leader));
        Mockito.when(cache.getShardGroup(3)).thenReturn(Metapb.ShardGroup.newBuilder().setId(3)
                                                            .addShards(leader).addShards(follower).build());

        client.updatePartitionCache(partition, leader);
        client.updatePartitionLeader("graph", 3, 18);
        client.invalidPartitionCache();
        client.invalidStoreCache(17);

        Mockito.verify(cache).update("graph", 3, partition);
        Mockito.verify(cache).updateLeader(3, leader);
        Mockito.verify(cache).updateLeader(3, follower);
        Mockito.verify(cache).removePartitions();
        Mockito.verify(cache).removeStore(17L);
    }

    @Test
    public void rediscoverAfterEveryCachedEndpointFails() throws Exception {
        AtomicInteger probes = new AtomicInteger();
        List<String> addresses = new ArrayList<>();
        List<Server> servers = new ArrayList<>();
        List<ManagedChannel> stale = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                Server server = ServerBuilder.forPort(0).addService(new PDGrpc.PDImplBase() {
                    @Override
                    public void getMembers(Pdpb.GetMembersRequest request,
                                           StreamObserver<Pdpb.GetMembersResponse> observer) {
                        if (!request.getLeaderOnly() || probes.incrementAndGet() <= 3) {
                            observer.onError(Status.UNAVAILABLE.asRuntimeException());
                            return;
                        }
                        observer.onNext(Pdpb.GetMembersResponse.newBuilder()
                                .setLeader(Metapb.Member.newBuilder().setGrpcUrl(addresses.get(0)))
                                .build());
                        observer.onCompleted();
                    }
                }).build().start();
                servers.add(server);
                String address = "127.0.0.1:" + server.getPort();
                addresses.add(address);
                ManagedChannel channel = PdChannels.open(address, PDConfig.getInboundMessageSize());
                stale.add(channel);
                this.channels.put(address, channel);
            }
            PDClient client = newClient(String.join(",", addresses), addresses.get(0));
            Assert.assertEquals(addresses.get(0), client.getLeaderIp());
            Assert.assertTrue(stale.stream().allMatch(ManagedChannel::isShutdown));
            Assert.assertNotSame(stale.get(0), this.channels.get(addresses.get(0)));
        } finally {
            addresses.forEach(address -> this.channels.remove(address).shutdownNow());
            servers.forEach(Server::shutdownNow);
        }
    }

    @Test
    public void aDeadlineOnAReadyConnectionDoesNotEvictOtherCallers() throws Exception {
        Server server = ServerBuilder.forPort(0).addService(new PDGrpc.PDImplBase() {
            @Override
            public void getMembers(Pdpb.GetMembersRequest request,
                                   StreamObserver<Pdpb.GetMembersResponse> observer) {
                observer.onNext(Pdpb.GetMembersResponse.getDefaultInstance());
                observer.onCompleted();
            }
        }).build().start();
        String address = "127.0.0.1:" + server.getPort();
        ManagedChannel channel = Channels.getChannel(address);
        try {
            var stub = PDGrpc.newBlockingStub(channel);
            var request = Pdpb.GetMembersRequest.getDefaultInstance();
            stub.withDeadlineAfter(5, TimeUnit.SECONDS).getMembers(request);
            var error = Assert.assertThrows(StatusRuntimeException.class,
                    () -> stub.withDeadlineAfter(0, TimeUnit.SECONDS).getMembers(request));
            Assert.assertEquals(Status.Code.DEADLINE_EXCEEDED, error.getStatus().getCode());
            Assert.assertSame(channel, Channels.getChannel(address));
            stub.withDeadlineAfter(5, TimeUnit.SECONDS).getMembers(request);
        } finally {
            channel.shutdownNow();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void transportFailuresRetireOnlyTheFailedGeneration() throws Exception {
        Server server = ServerBuilder.forPort(0).addService(new PDGrpc.PDImplBase() {
            @Override
            public void getMembers(Pdpb.GetMembersRequest request,
                                   StreamObserver<Pdpb.GetMembersResponse> observer) {
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
            }
        }).build().start();
        String address = "127.0.0.1:" + server.getPort();
        try {
            ManagedChannel first = Channels.getChannel(address);
            PDWatchImpl watch = new PDWatchImpl(address, PDConfig.of(address));
            Assert.assertSame(first, Channels.getChannel(address));
            StatusRuntimeException error = Assert.assertThrows(StatusRuntimeException.class,
                    () -> PDGrpc.newBlockingStub(first).withDeadlineAfter(5, TimeUnit.SECONDS)
                                .getMembers(Pdpb.GetMembersRequest.getDefaultInstance()));
            Assert.assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode());
            Assert.assertTrue(first.isShutdown());
            ManagedChannel second = Channels.getChannel(address);
            Assert.assertNotSame(first, second);
            Assert.assertFalse(watch.checkChannel());
            error = Assert.assertThrows(StatusRuntimeException.class,
                    () -> PDGrpc.newBlockingStub(second).withDeadlineAfter(0, TimeUnit.SECONDS)
                                .getMembers(Pdpb.GetMembersRequest.getDefaultInstance()));
            Assert.assertEquals(Status.Code.DEADLINE_EXCEEDED, error.getStatus().getCode());
            Assert.assertTrue(second.isShutdown());
            Assert.assertNotSame(second, Channels.getChannel(address));
        } finally {
            Channels.getChannel(address).shutdownNow();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private TestChannel addPeer(String name) {
        TestChannel channel = new TestChannel(this.prefix + "-" + name + ":8686");
        Assert.assertNull(this.channels.putIfAbsent(channel.address, channel));
        this.peers.add(channel);
        return channel;
    }

    private PDClient newClient(String hosts, String leader) throws Exception {
        PDClient client = PDClient.create(PDConfig.of(hosts).setAuthority("store", "secret"));
        // Isolate unrelated watch streams; discovery and registration still use the real client path.
        PDWatch watch = Mockito.mock(PDWatch.class);
        Mockito.when(watch.getCurrentHost()).thenReturn(leader);
        Mockito.when(watch.checkChannel()).thenReturn(true);
        field("pdWatch").set(client, watch);
        return client;
    }

    private static Field field(String name) throws NoSuchFieldException {
        Field field = PDClient.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static class TestChannel extends ManagedChannel {

        private final String address;
        private String leaderAddress;
        private boolean failDiscovery;
        private boolean shutdown;
        private int discoveryCalls;
        private int registrationCalls;
        private final List<Boolean> offlineFilters = new ArrayList<>();
        private List<Pdpb.GetAllStoresResponse> storeStatuses = List.of();
        private final List<Metapb.PartitionQuery> partitionQueries = new ArrayList<>();
        private List<Pdpb.QueryPartitionsResponse> partitionResults = List.of();
        private final List<Object> administrativeRequests = new ArrayList<>();
        private final Map<MethodDescriptor<?, ?>, Object> administrativeResponses = new HashMap<>();

        TestChannel(String address) {
            this.address = address;
            this.leaderAddress = address;
        }

        @Override
        public ManagedChannel shutdown() {
            this.shutdown = true;
            return this;
        }

        @Override
        public ManagedChannel shutdownNow() {
            return shutdown();
        }

        @Override
        public boolean isShutdown() {
            return this.shutdown;
        }

        @Override
        public boolean isTerminated() {
            return this.shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return this.shutdown;
        }

        @Override
        public String authority() {
            return this.address;
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions) {
            return new ClientCall<>() {

                private Listener<RespT> listener;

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

                @SuppressWarnings("unchecked")
                @Override
                public void halfClose() {
                    Object response = administrativeResponses.get(method);
                    if (method.getFullMethodName().equals(PDGrpc.getGetMembersMethod().getFullMethodName())) {
                        discoveryCalls++;
                        if (failDiscovery) {
                            this.listener.onClose(Status.UNAVAILABLE, new Metadata());
                            return;
                        }
                        response = Pdpb.GetMembersResponse.newBuilder()
                                                         .setLeader(Metapb.Member.newBuilder()
                                                                                .setGrpcUrl(leaderAddress))
                                                         .build();
                    } else if (method == PDGrpc.getGetStoreStatusMethod()) {
                        response = storeStatuses.get(offlineFilters.size() - 1);
                    } else if (method == PDGrpc.getQueryPartitionsMethod()) {
                        response = partitionResults.get(partitionQueries.size() - 1);
                    } else if (response == null) {
                        Assert.assertEquals(PDGrpc.getRegisterStoreMethod().getFullMethodName(),
                                            method.getFullMethodName());
                        registrationCalls++;
                        response = Pdpb.RegisterStoreResponse.newBuilder().setStoreId(17L).build();
                    }
                    this.listener.onMessage((RespT) response);
                    this.listener.onClose(Status.OK, new Metadata());
                }

                @Override
                public void sendMessage(ReqT message) {
                    if (method == PDGrpc.getGetStoreStatusMethod()) {
                        var request = (Pdpb.GetAllStoresRequest) message;
                        offlineFilters.add(request.getExcludeOfflineStores());
                    } else if (method == PDGrpc.getQueryPartitionsMethod()) {
                        var request = (Pdpb.QueryPartitionsRequest) message;
                        partitionQueries.add(request.getQuery());
                    } else if (administrativeResponses.containsKey(method)) {
                        administrativeRequests.add(message);
                    }
                }
            };
        }
    }
}
