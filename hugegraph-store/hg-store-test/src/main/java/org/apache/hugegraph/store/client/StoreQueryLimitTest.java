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

import static org.apache.hugegraph.store.client.NodeTxSessionProxyTest.restoreNodePartitioner;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.pd.client.ClientCache;
import org.apache.hugegraph.pd.client.PDClient;
import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgStoreSession;
import org.apache.hugegraph.store.client.query.QueryExecutor;
import org.apache.hugegraph.store.client.query.QueryV2Client;
import org.apache.hugegraph.store.grpc.common.Kv;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.grpc.query.QueryServiceGrpc;
import org.apache.hugegraph.store.grpc.query.ScanTypeParam;
import org.apache.hugegraph.store.query.KvSerializer;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.apache.hugegraph.store.query.StoreQueryParam;
import org.apache.hugegraph.store.query.StoreQueryType;
import org.apache.hugegraph.store.query.func.AggregationFunctionParam;
import org.apache.hugegraph.structure.BaseElement;
import org.apache.hugegraph.structure.KvElement;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.google.protobuf.ByteString;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

public class StoreQueryLimitTest {

    private static final String GRAPH = "query-limit";
    private static final int PARTITION_CODE = 12;
    private final BlockingQueue<Integer> limits = new LinkedBlockingQueue<>();
    private final BlockingQueue<List<ByteString>> scannedKeys = new LinkedBlockingQueue<>();
    private ManagedChannel channel;
    private Server server;
    private HgStoreSession session;
    private HgStoreNodePartitioner originalPartitioner;
    private HgStoreNodeManager manager;
    private HgStoreNodePartitioner partitioner;
    private String address;
    private volatile int responseRows = 3;
    /**
     * Keys of the groups that every Store returns, each counted once.
     */
    private volatile List<List<Object>> responseGroups = List.of();

    @Before
    public void startQueryService() throws Exception {
        this.address = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(this.address)
                                            .directExecutor()
                                            .addService(new RecordingQueryService())
                                            .build()
                                            .start();
        this.channel = InProcessChannelBuilder.forName(this.address).directExecutor().build();
        QueryV2Client.setTestChannel(this.channel);

        this.partitioner = mock(HgStoreNodePartitioner.class);
        when(this.partitioner.getStores(GRAPH)).thenReturn(List.of(this.address));
        this.manager = HgStoreNodeManager.getInstance();
        this.originalPartitioner = this.manager.getNodePartitioner();
        this.manager.setNodePartitioner(this.partitioner);
        this.session = new NodeTxSessionProxy(GRAPH, this.manager);
    }

    @After
    public void stopQueryService() throws Exception {
        QueryV2Client.setTestChannel(null);
        if (this.channel != null) {
            this.channel.shutdownNow();
        }
        if (this.server != null) {
            this.server.shutdownNow();
        }
        if (this.manager != null) {
            restoreNodePartitioner(this.manager, this.originalPartitioner);
        }
    }

    @Test(timeout = 5000)
    public void testDefaultLimitReachesQueryService() throws Exception {
        this.assertQueryLimit(query(), 0, List.of(1L, 2L, 3L));
    }

    @Test(timeout = 5000)
    public void testDefaultLimitAllowsDirectNext() throws Exception {
        List<HgKvIterator<BaseElement>> results =
                this.session.query(query(), mock(HugeGraphSupplier.class));
        assertEquals(1, results.size());
        try (HgKvIterator<BaseElement> result = results.get(0)) {
            assertEquals(1L, result.next().id().asLong());
            assertEquals(2L, result.next().id().asLong());
            assertEquals(3L, result.next().id().asLong());
            assertThrows(NoSuchElementException.class, result::next);
        }
        assertEquals(List.of(0), List.copyOf(this.limits));
    }

    @Test(timeout = 5000)
    public void testExplicitZeroIsUnlimited() throws Exception {
        StoreQueryParam query = query();
        query.setLimit(0);

        this.assertQueryLimit(query, 0, List.of(1L, 2L, 3L));
    }

    @Test(timeout = 5000)
    public void testPositiveLimitCapsResults() throws Exception {
        StoreQueryParam query = query();
        query.setLimit(2);

        this.assertQueryLimit(query, 2, List.of(1L, 2L));
    }

    @Test(timeout = 5000)
    public void testNextStartsAndSwitchesStreamsWithPositiveLimit() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(
                List.of(this.address, this.address + "-second"));
        StoreQueryParam query = query();
        query.setLimit(4);
        List<HgKvIterator<BaseElement>> results =
                this.session.query(query, mock(HugeGraphSupplier.class));
        assertEquals(1, results.size());
        try (HgKvIterator<BaseElement> result = results.get(0)) {
            assertEquals(1L, result.next().id().asLong());
            assertEquals(2L, result.next().id().asLong());
            assertEquals(3L, result.next().id().asLong());
            assertEquals(1L, result.next().id().asLong());
            assertThrows(NoSuchElementException.class, result::next);
        }
        assertEquals(List.of(4, 4), List.copyOf(this.limits));
    }

    @Test
    public void testSortedQueryWithoutStoresReportsRoutingFailure() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(List.of());
        StoreQueryParam query = query();
        query.setLimit(2);
        query.setOrderBy(List.of(IdGenerator.of(1L)));

        PDException error = assertThrows(PDException.class, () -> this.session.query(query, null));
        assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
        assertTrue(this.limits.isEmpty());
    }

    @Test(timeout = 5000)
    public void testExplicitPartitionWithoutAddressReportsRoutingFailure() throws Exception {
        when(this.partitioner.partition(GRAPH, PARTITION_CODE)).thenReturn(null, " ");

        this.assertNoRoute(primaryQuery(PARTITION_CODE));
        this.assertNoRoute(primaryQuery(PARTITION_CODE));
        assertTrue(this.limits.isEmpty());
    }

    @Test(timeout = 5000)
    public void testStreamingExplicitPartitionDoesNotRequireBroadcastStores() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(List.of());
        when(this.partitioner.partition(GRAPH, PARTITION_CODE)).thenReturn(this.address);
        StoreQueryParam query = primaryQuery(PARTITION_CODE);
        query.setLimit(1);

        this.assertQueryLimit(query, 1, List.of(1L));
        verify(this.partitioner).partition(GRAPH, PARTITION_CODE);
        verify(this.partitioner, never()).getStores(GRAPH);
    }

    @Test(timeout = 5000)
    public void testDefaultLimitExplicitPartitionDoesNotRequireBroadcastStores() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(List.of());
        when(this.partitioner.partition(GRAPH, PARTITION_CODE)).thenReturn(this.address);

        this.assertQueryLimit(primaryQuery(PARTITION_CODE), 0, List.of(1L, 2L, 3L));
        verify(this.partitioner).partition(GRAPH, PARTITION_CODE);
        verify(this.partitioner, never()).getStores(GRAPH);
    }

    @Test(timeout = 5000)
    public void testBroadcastPrimaryQueryUsesActiveStores() throws Exception {
        this.assertQueryLimit(primaryQuery(-1), 0, List.of(1L, 2L, 3L));
        verify(this.partitioner).getStores(GRAPH);
        verify(this.partitioner, never()).partition(GRAPH, -1);
    }

    @Test(timeout = 5000)
    public void testMixedPrimaryQueryRequiresBroadcastStores() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(null);
        this.assertNoRoute(primaryQuery(PARTITION_CODE, -1));
        assertTrue(this.limits.isEmpty());
    }

    @Test(timeout = 5000)
    public void testBroadcastWithAnInvalidAddressStartsNoRequests() throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(List.of(this.address, " "));

        this.assertNoRoute(primaryQuery(-1));
        assertTrue(this.limits.isEmpty());
    }

    @Test(timeout = 5000)
    public void testExplicitPartitionPreservesPdError() throws Exception {
        PDException failure = new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE,
                                              "PD leadership changed");
        when(this.partitioner.partition(GRAPH, PARTITION_CODE)).thenThrow(failure);

        assertSame(failure, assertThrows(PDException.class,
                                       () -> this.session.query(primaryQuery(PARTITION_CODE), null)));
        assertTrue(this.limits.isEmpty());
    }

    @Test(timeout = 5000)
    public void testExplicitPartitionPreservesColdCachePdError() throws Exception {
        PDClient pd = mock(PDClient.class);
        var cacheField = PDClient.class.getDeclaredField("cache");
        cacheField.setAccessible(true);
        cacheField.set(pd, new ClientCache(pd));
        PDException failure = new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE,
                                              "PD leadership changed during cache initialization");
        when(pd.getClientCache()).thenThrow(failure);
        when(pd.getPartitionByCode(GRAPH, PARTITION_CODE)).thenCallRealMethod();
        this.manager.setNodePartitioner(new HgStoreNodePartitionerImpl(pd, this.manager));
        HgStoreSession directSession = new NodeTxSessionProxy(GRAPH, this.manager);

        for (int limit : List.of(0, 1)) {
            StoreQueryParam query = primaryQuery(PARTITION_CODE);
            query.setLimit(limit);
            assertSame(failure, assertThrows(PDException.class,
                                            () -> directSession.query(query, null)));
        }
        verify(pd, times(2)).getClientCache();
        assertTrue(this.limits.isEmpty());
    }

    @Test
    public void testPdPartitionWithoutLeaderReportsRoutingFailure() throws Exception {
        PDClient pd = mock(PDClient.class);
        when(pd.getPartitionByCode(GRAPH, PARTITION_CODE))
                .thenReturn(new KVPair<>(Metapb.Partition.getDefaultInstance(), null));
        var partitioner = new HgStoreNodePartitionerImpl(pd, this.manager);

        PDException error = assertThrows(PDException.class,
                                         () -> partitioner.partition(GRAPH, PARTITION_CODE));
        assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
    }

    @Test(timeout = 5000)
    public void testMixedPrimaryQuerySendsDirectKeyOnlyToItsStore() throws Exception {
        when(this.partitioner.getStores(GRAPH))
                .thenReturn(List.of(this.address, this.address + "-second"));
        when(this.partitioner.partition(GRAPH, PARTITION_CODE)).thenReturn(this.address);
        StoreQueryParam query = primaryQuery(PARTITION_CODE, -1);
        query.setLimit(6);

        this.assertQueryLimit(query, 6, List.of(1L, 2L, 3L, 1L, 2L, 3L), List.of(6, 6));
        var requests = List.copyOf(this.scannedKeys);
        assertEquals(2, requests.size());
        var directKey = QueryExecutor.idToBytes(IdGenerator.of(1L));
        var broadcastKey = QueryExecutor.idToBytes(IdGenerator.of(2L));
        assertTrue(requests.contains(List.of(directKey, broadcastKey)));
        assertTrue(requests.contains(List.of(broadcastKey)));
        verify(this.partitioner).getStores(GRAPH);
        verify(this.partitioner).partition(GRAPH, PARTITION_CODE);
    }

    @Test
    public void testPdBroadcastUsesWarmCacheWithoutDiscovery() throws Exception {
        PDClient pd = mock(PDClient.class);
        ClientCache cache = mock(ClientCache.class);
        when(pd.getCache()).thenReturn(cache);
        when(cache.getLeaderStoreAddresses()).thenReturn(List.of(this.address));
        var partitioner = new HgStoreNodePartitionerImpl(pd, this.manager);

        assertEquals(List.of(this.address), partitioner.getStores(GRAPH));
        verify(pd, never()).getActiveStores(GRAPH);
        verify(pd, never()).getPartitionCache(GRAPH);
    }

    @Test(timeout = 5000)
    public void testStoreReturningNoRowsIsAnEmptyResult() throws Exception {
        this.responseRows = 0;
        this.assertQueryLimit(query(), 0, List.of());
    }

    @Test(timeout = 5000)
    public void testOrderedGroupsAreMergedAcrossStores() throws Exception {
        // Stores sort by the second group key, so (2, 1) comes before (1, 2).
        this.responseGroups = List.of(List.of(2, 1), List.of(1, 2), List.of(3, 2));

        assertEquals(List.of("[2, 1]=[2]", "[1, 2]=[2]", "[3, 2]=[2]"),
                     this.countOnTwoStores(countQuery(List.of(1L, 2L), List.of(2L))));
        StoreQueryParam limited = countQuery(List.of(1L, 2L), List.of(2L));
        limited.setLimit(2);
        assertEquals(List.of("[2, 1]=[2]", "[1, 2]=[2]"), this.countOnTwoStores(limited));
    }

    @Test(timeout = 5000)
    public void testOrderedCountWithoutGroupsIsMergedAcrossStores() throws Exception {
        this.responseGroups = List.of(List.of());

        assertEquals(List.of("[]=[2]"), this.countOnTwoStores(countQuery(null, List.of(2L))));
    }

    @Test(timeout = 5000)
    public void testDefaultLimitAllowsDirectNextOnSortedAndCountedResults() throws Exception {
        StoreQueryParam sorted = query();
        sorted.setOrderBy(List.of(IdGenerator.of(1L)));
        try (HgKvIterator<BaseElement> result =
                     this.session.query(sorted, mock(HugeGraphSupplier.class)).get(0)) {
            assertEquals(1L, result.next().id().asLong());
            assertEquals(2L, result.next().id().asLong());
            assertEquals(3L, result.next().id().asLong());
            assertThrows(NoSuchElementException.class, result::next);
        }

        this.responseGroups = List.of(List.of(1), List.of(2));
        try (HgKvIterator<BaseElement> result =
                     this.session.query(countQuery(List.of(1L), null), null).get(0)) {
            assertEquals("[1]=[1]", describe(result.next()));
            assertEquals("[2]=[1]", describe(result.next()));
            assertThrows(NoSuchElementException.class, result::next);
        }
    }

    @Test
    public void testInvalidLimitsNeverReachStore() {
        StoreQueryParam query = query();
        query.setLimit(-1);
        assertThrows(IllegalArgumentException.class, () -> this.session.query(query, null));
        query.setLimit(null);
        assertThrows(IllegalArgumentException.class, () -> this.session.query(query, null));
        assertTrue(this.limits.isEmpty());
    }

    private void assertQueryLimit(StoreQueryParam query, int expectedLimit,
                                  List<Long> expectedIds) throws Exception {
        this.assertQueryLimit(query, expectedLimit, expectedIds, List.of(expectedLimit));
    }

    private void assertQueryLimit(StoreQueryParam query, int expectedLimit, List<Long> expectedIds,
                                  List<Integer> requestLimits) throws Exception {
        HugeGraphSupplier schema = mock(HugeGraphSupplier.class);
        List<HgKvIterator<BaseElement>> results = this.session.query(query, schema);
        assertEquals(1, results.size());
        List<Long> ids = new ArrayList<>();
        try (HgKvIterator<BaseElement> result = results.get(0)) {
            result.forEachRemaining(vertex -> ids.add(vertex.id().asLong()));
            if (expectedLimit > 0) {
                assertThrows(NoSuchElementException.class, result::next);
            }
        }
        assertEquals(expectedIds, ids);
        assertEquals(requestLimits, List.copyOf(this.limits));
    }

    private List<String> countOnTwoStores(StoreQueryParam query) throws Exception {
        when(this.partitioner.getStores(GRAPH)).thenReturn(
                List.of(this.address, this.address + "-second"));
        List<String> groups = new ArrayList<>();
        try (HgKvIterator<BaseElement> result = this.session.query(query, null).get(0)) {
            result.forEachRemaining(group -> groups.add(describe(group)));
        }
        return groups;
    }

    private static String describe(BaseElement group) {
        KvElement element = (KvElement) group;
        return element.getKeys() + "=" + element.getValues();
    }

    private void assertNoRoute(StoreQueryParam query) {
        PDException error = assertThrows(PDException.class,
                                         () -> this.session.query(query, null));
        assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
    }

    private static StoreQueryParam query() {
        StoreQueryParam query = new StoreQueryParam();
        query.setQueryId("limit-test");
        query.setGraph(GRAPH);
        query.setTable("g+v");
        query.setQueryType(StoreQueryType.TABLE_SCAN);
        return query;
    }

    private static StoreQueryParam countQuery(List<Long> groupBy, List<Long> orderBy) {
        StoreQueryParam query = query();
        query.setFuncList(List.of(AggregationFunctionParam.ofCount()));
        query.setGroupBy(groupBy == null ? null : groupBy.stream().map(IdGenerator::of).toList());
        query.setOrderBy(orderBy == null ? null : orderBy.stream().map(IdGenerator::of).toList());
        return query;
    }

    private static StoreQueryParam primaryQuery(int... codes) {
        StoreQueryParam query = query();
        query.setQueryType(StoreQueryType.PRIMARY_SCAN);
        List<QueryTypeParam> params = new ArrayList<>();
        for (int i = 0; i < codes.length; i++) {
            byte[] key = QueryExecutor.idToBytes(IdGenerator.of(i + 1L)).toByteArray();
            params.add(QueryTypeParam.ofIdScanParam(key, codes[i]));
        }
        query.setQueryParam(params);
        return query;
    }

    private class RecordingQueryService extends QueryServiceGrpc.QueryServiceImplBase {

        @Override
        public void query0(QueryRequest request, StreamObserver<QueryResponse> response) {
            response.onNext(this.reply(request));
            response.onCompleted();
        }

        private QueryResponse reply(QueryRequest request) {
            StoreQueryLimitTest.this.limits.add(request.getLimit());
            var keys = request.getScanTypeParamList().stream()
                              .map(ScanTypeParam::getKeyStart).toList();
            StoreQueryLimitTest.this.scannedKeys.add(keys);
            QueryResponse.Builder response = QueryResponse.newBuilder()
                                                          .setQueryId(request.getQueryId())
                                                          .setIsOk(true)
                                                          .setIsFinished(true);
            if (request.getFunctionsCount() > 0) {
                for (List<Object> group : StoreQueryLimitTest.this.responseGroups) {
                    byte[] count = KvSerializer.toBytes(List.of(new AtomicLong(1L)));
                    response.addData(Kv.newBuilder()
                                       .setKey(ByteString.copyFrom(KvSerializer.toBytes(group)))
                                       .setValue(ByteString.copyFrom(count)));
                }
                return response.build();
            }
            for (long id = 1; id <= StoreQueryLimitTest.this.responseRows; id++) {
                response.addData(Kv.newBuilder()
                                   .setKey(QueryExecutor.idToBytes(IdGenerator.of(id))));
            }
            return response.build();
        }

        @Override
        public StreamObserver<QueryRequest> query(StreamObserver<QueryResponse> response) {
            return new StreamObserver<>() {
                @Override
                public void onNext(QueryRequest request) {
                    response.onNext(reply(request));
                    response.onCompleted();
                }

                @Override
                public void onError(Throwable error) {
                    // The client may close its iterator before it consumes a response.
                }

                @Override
                public void onCompleted() {
                    // The terminal response has already been sent.
                }
            };
        }
    }
}
