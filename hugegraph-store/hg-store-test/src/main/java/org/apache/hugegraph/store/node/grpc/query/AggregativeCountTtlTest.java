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

package org.apache.hugegraph.store.node.grpc.query;

import static org.apache.hugegraph.store.constant.HugeServerTables.INDEX_TABLE;
import static org.apache.hugegraph.store.constant.HugeServerTables.OUT_EDGE_TABLE;
import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.File;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.backend.BackendColumn;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.id.EdgeId;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.rocksdb.access.RocksDBOptions;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.serializer.BinaryElementSerializer;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.grpc.common.Kv;
import org.apache.hugegraph.store.grpc.query.AggregateFunc;
import org.apache.hugegraph.store.grpc.query.AggregationType;
import org.apache.hugegraph.store.grpc.query.DeDupOption;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.grpc.query.QueryServiceGrpc;
import org.apache.hugegraph.store.grpc.query.ScanType;
import org.apache.hugegraph.store.grpc.query.ScanTypeParam;
import org.apache.hugegraph.store.query.KvSerializer;
import org.apache.hugegraph.store.util.HgStoreException;
import org.apache.hugegraph.store.util.SortShuffle;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.BaseEdge;
import org.apache.hugegraph.structure.BaseVertex;
import org.apache.hugegraph.structure.Index;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.DataType;
import org.apache.hugegraph.type.define.Directions;
import org.apache.hugegraph.type.define.IndexType;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.RocksDB;

import com.google.protobuf.ByteString;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;

public class AggregativeCountTtlTest extends AggregativeQueryTestSupport {

    private static final String GRAPH = "tests/count-ttl";
    private static final long EXPIRED = 1L;
    private static final long LIVE = Long.MAX_VALUE;
    private static final long NO_TTL = 0L;
    private static final long TTL = TimeUnit.DAYS.toMillis(1);
    private static final int TIMEOUT_SECONDS = 10;

    @Rule
    public TemporaryFolder directory = new TemporaryFolder();

    private final BinaryElementSerializer serializer = new BinaryElementSerializer();

    private RocksDBSession rows;
    private HugeGraphSupplier schema;
    private VertexLabel timedVertex;
    private IndexLabel timedIndex;
    private IndexLabel untimedIndex;
    private Field handlerSlot;
    private BusinessHandler previousHandler;
    private HugeGraphSupplier previousSupplier;
    private String previousSortDirectory;
    private AggregativeQueryService service;
    private Server server;
    private ManagedChannel channel;

    @BeforeClass
    public static void initRocksDB() {
        RocksDB.loadLibrary();
        OptionSpace.register("rocksdb", RocksDBOptions.class.getName());
        RocksDBOptions.instance();
    }

    @Before
    public void setUp() throws Exception {
        HugeConfig config = new HugeConfig(Map.of("rocksdb.write_buffer_size", "1048576"));
        this.rows = new RocksDBSession(config, this.directory.newFolder("rows").getAbsolutePath(),
                                       "stored-rows", 0L);
        this.rows.checkTable(VERTEX_TABLE);
        this.rows.checkTable(OUT_EDGE_TABLE);
        this.rows.checkTable(INDEX_TABLE);

        this.schema = mock(HugeGraphSupplier.class);
        this.timedVertex = vertexLabel(this.schema, 1, TTL);
        VertexLabel untimedVertex = vertexLabel(this.schema, 2, NO_TTL);
        EdgeLabel timedEdge = edgeLabel(this.schema, 3, TTL, this.timedVertex.id());
        EdgeLabel untimedEdge = edgeLabel(this.schema, 4, NO_TTL, this.timedVertex.id());
        this.timedIndex = indexLabel(this.schema, 5, this.timedVertex.id());
        this.untimedIndex = indexLabel(this.schema, 6, untimedVertex.id());

        this.put(VERTEX_TABLE, this.vertex(10, this.timedVertex, EXPIRED));
        this.put(VERTEX_TABLE, this.vertex(11, this.timedVertex, LIVE));
        this.put(VERTEX_TABLE, this.vertex(12, untimedVertex, NO_TTL));
        this.put(OUT_EDGE_TABLE, this.edge(10, timedEdge, EXPIRED));
        this.put(OUT_EDGE_TABLE, this.edge(11, timedEdge, LIVE));
        this.put(OUT_EDGE_TABLE, this.edge(12, untimedEdge, NO_TTL));
        this.put(INDEX_TABLE, this.index(10, this.timedIndex, EXPIRED));
        this.put(INDEX_TABLE, this.index(11, this.timedIndex, LIVE));
        this.put(INDEX_TABLE, this.index(12, this.untimedIndex, NO_TTL));

        BusinessHandler handler = mock(BusinessHandler.class);
        for (String table : List.of(VERTEX_TABLE, OUT_EDGE_TABLE)) {
            when(handler.scanAll(GRAPH, table)).thenAnswer(call -> this.rows.sessionOp().scan(table));
        }
        when(handler.scanIndex(eq(GRAPH), anyList(), eq(DeDupOption.NONE), eq(false), anyBoolean()))
                .thenAnswer(call -> this.rows.sessionOp().scan(INDEX_TABLE));
        Field supplier = staticField(BusinessHandlerImpl.class, "mockGraphSupplier");
        this.previousSupplier = (HugeGraphSupplier) supplier.get(null);
        Field handlerField = staticField(QueryUtil.class, "handler");
        this.previousHandler = (BusinessHandler) handlerField.get(null);
        this.handlerSlot = handlerField;
        this.handlerSlot.set(null, handler);
        BusinessHandlerImpl.setMockGraphSupplier(this.schema);

        this.previousSortDirectory = SortShuffle.getBasePath();
        SortShuffle.setBasePath(this.directory.newFolder("aggregation").getAbsolutePath() + File.separator);

        this.service = new AggregativeQueryService(pool(2), TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS), 10);
        String name = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(name).directExecutor()
                                            .addService(this.service).build().start();
        this.channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (this.channel != null) {
                this.channel.shutdownNow();
            }
            if (this.server != null) {
                this.server.shutdownNow();
            }
            if (this.service != null) {
                this.service.shutdownQueries();
            }
            if (this.channel != null) {
                assertTrue(this.channel.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
            if (this.server != null) {
                assertTrue(this.server.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
        } finally {
            if (this.rows != null) {
                this.rows.close();
            }
            if (this.handlerSlot != null) {
                this.handlerSlot.set(null, this.previousHandler);
                BusinessHandlerImpl.setMockGraphSupplier(this.previousSupplier);
            }
            if (this.previousSortDirectory != null) {
                SortShuffle.setBasePath(this.previousSortDirectory);
            }
        }
    }

    @Test
    public void testStreamCountsVisibleVertices() throws InterruptedException {
        this.assertStreamCounts(VERTEX_TABLE);
    }

    @Test
    public void testStreamCountsVisibleEdges() throws InterruptedException {
        this.assertStreamCounts(OUT_EDGE_TABLE);
    }

    @Test
    public void testStreamCountsLiveAndUntimedRawIndexRows() throws InterruptedException {
        QueryRequest indexCount = request(VERTEX_TABLE, false).toBuilder()
                                                             .setScanType(ScanType.NO_SCAN)
                                                             .addIndexes(indexPrefix(this.timedIndex))
                                                             .addIndexes(indexPrefix(this.untimedIndex))
                                                             .build();
        assertCount(3L, this.stream(indexCount));
        assertCount(2L, this.stream(indexCount.toBuilder().setCheckTtl(true).build()));
    }

    @Test
    public void testCountReportsSchemaReadFailureInsteadOfPartialSuccess() throws InterruptedException {
        when(this.schema.vertexLabelOrNone(this.timedVertex.id()))
                .thenThrow(new IllegalStateException("schema lookup failed in test"));

        QueryRequest count = request(VERTEX_TABLE, true);
        assertEquals(1, this.stream(count.toBuilder().clearFunctions().build()).size());

        ResponseRecorder recorder = this.exchange(count);
        assertEquals(1, recorder.responses.size());
        QueryResponse response = recorder.responses.get(0);
        assertEquals(count.getQueryId(), response.getQueryId());
        assertFalse(response.getIsOk());
        assertFalse(response.getIsFinished());
        assertEquals(0, response.getDataCount());
    }

    @Test
    public void testMixedIndexCountReportsPrimarySchemaFailure() throws Exception {
        this.useMixedIndexHandler();
        QueryRequest count = mixedIndexCount();
        assertCount(2L, this.stream(count));

        when(this.schema.vertexLabelOrNone(this.timedVertex.id()))
                .thenThrow(new IllegalStateException("primary schema lookup failed in test"));
        assertCount(1L, this.stream(count.toBuilder().setCheckTtl(false).build()));
        this.assertMixedIndexCountFailure(count);
    }

    @Test
    public void testMixedIndexCountReportsPrimaryFailureOnPreciseDedupRescan() throws Exception {
        this.useMixedIndexHandler();
        when(this.schema.vertexLabelOrNone(this.timedVertex.id()))
                .thenReturn(this.timedVertex)
                .thenThrow(new IllegalStateException("primary schema lookup failed during rescan"));
        QueryRequest count = mixedIndexCount().toBuilder().setDedupOption(DeDupOption.PRECISE_DEDUP)
                                              .build();
        Field threshold = staticField(BusinessHandlerImpl.class, "indexDataSize");
        Object originalThreshold = threshold.get(null);
        try {
            // Force two passes even though the fixture deliberately uses very small data.
            threshold.set(null, 0L);
            this.assertMixedIndexCountFailure(count);
        } finally {
            threshold.set(null, originalThreshold);
        }
    }

    @Test
    public void testPreciseDedupPrepassDoesNotReleaseQueryOnCleanupFailure() throws Exception {
        BusinessHandlerImpl handler = this.useMixedIndexHandler();
        IllegalStateException readFailure = new IllegalStateException("primary read failed");
        AtomicReference<IllegalStateException> closeFailure = new AtomicReference<>();
        AtomicBoolean primaryFailed = new AtomicBoolean();
        when(this.schema.vertexLabelOrNone(this.timedVertex.id())).thenAnswer(call -> {
            primaryFailed.set(true);
            throw readFailure;
        });
        doAnswer(call -> {
            ScanIterator secondary = this.rows.sessionOp().scan(INDEX_TABLE, call.getArgument(3),
                                                               call.getArgument(4));
            ScanIterator iterator = spy(secondary);
            doAnswer(close -> {
                secondary.close();
                if (primaryFailed.get()) {
                    var failure = new IllegalStateException("secondary close failed");
                    closeFailure.set(failure);
                    throw failure;
                }
                return null;
            }).when(iterator).close();
            return iterator;
        }).when(handler).scanPrefix(eq(GRAPH), anyInt(), eq(INDEX_TABLE), any(byte[].class), anyInt());
        AtomicBoolean released = new AtomicBoolean();
        var observer = new AggregativeQueryObserver(new ResponseRecorder(),
                                                   this.service.getThreadPool(),
                                                   TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS), 10,
                                                   ignored -> released.set(true));
        var count = mixedIndexCount().toBuilder().setDedupOption(DeDupOption.PRECISE_DEDUP).build();
        Field threshold = staticField(BusinessHandlerImpl.class, "indexDataSize");
        Object originalThreshold = threshold.get(null);
        try {
            threshold.set(null, 0L);
            HgStoreException failure = assertThrows(HgStoreException.class,
                                                   () -> observer.onNext(count));
            assertSame(readFailure, failure.getCause());
            assertEquals(1, failure.getSuppressed().length);
            assertSame(closeFailure.get(), failure.getSuppressed()[0]);
            assertFalse("failed cleanup must keep the query registered", released.get());
        } finally {
            threshold.set(null, originalThreshold);
        }
    }

    private BusinessHandlerImpl useMixedIndexHandler() throws ReflectiveOperationException {
        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class, CALLS_REAL_METHODS);
        Field serializerField = BusinessHandlerImpl.class.getDeclaredField("serializer");
        serializerField.setAccessible(true);
        serializerField.set(handler, this.serializer);
        doAnswer(call -> this.rows.sessionOp().get(VERTEX_TABLE, call.getArgument(3)))
                .when(handler).doGet(eq(GRAPH), anyInt(), eq(VERTEX_TABLE), any(byte[].class));
        doAnswer(call -> this.rows.sessionOp().scan(INDEX_TABLE, call.getArgument(3),
                                                  call.getArgument(4)))
                .when(handler).scanPrefix(eq(GRAPH), anyInt(), eq(INDEX_TABLE),
                                         any(byte[].class), anyInt());
        doAnswer(call -> List.of()).when(handler).getLeaderPartitionIds(GRAPH);
        this.handlerSlot.set(null, handler);
        return handler;
    }

    private QueryRequest mixedIndexCount() {
        return request(VERTEX_TABLE, true).toBuilder()
                .setScanType(ScanType.INDEX_SCAN)
                .addIndexes(org.apache.hugegraph.store.grpc.query.Index.newBuilder()
                        .addParams(ScanTypeParam.newBuilder().setKeyStart(ByteString.copyFrom(vertexKey(11)))))
                .addIndexes(indexPrefix(this.untimedIndex))
                .build();
    }

    private void assertMixedIndexCountFailure(QueryRequest count) throws InterruptedException {
        ResponseRecorder recorder = this.exchange(count);
        assertEquals(1, recorder.responses.size());
        QueryResponse response = recorder.responses.get(0);
        assertEquals(count.getQueryId(), response.getQueryId());
        assertFalse("must reject the partial count", response.getIsOk());
        assertEquals(0, response.getDataCount());
    }

    @Test
    public void testEmptyAndAllExpiredStreamsKeepTheSameWireShape() throws InterruptedException {
        this.delete(VERTEX_TABLE, vertexKey(11));
        this.delete(VERTEX_TABLE, vertexKey(12));
        List<Kv> expired = this.stream(request(VERTEX_TABLE, true));
        this.delete(VERTEX_TABLE, vertexKey(10));

        assertEquals(this.stream(request(VERTEX_TABLE, true)), expired);
        assertTrue(expired.isEmpty());
    }

    @Test
    public void testUnaryCountKeepsCountingPhysicalRows() {
        for (String table : List.of(VERTEX_TABLE, OUT_EDGE_TABLE)) {
            QueryRequest request = request(table, true);
            QueryResponse response = QueryServiceGrpc.newBlockingStub(this.channel)
                                                     .withDeadlineAfter(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                                     .count(request);
            assertSuccessfulResponse(request, response);
            assertTrue(response.getIsFinished());
            assertCount(3L, response.getDataList());
        }
    }

    @Test
    public void testOrderedQueryKeepsResultsWithLargeLimit() throws InterruptedException {
        this.assertOrderedVertices(5, 10_000);
    }

    @Test
    public void testUnlimitedOrderResumesAfterFirstBatch() throws InterruptedException {
        this.assertOrderedVertices(13, 0);
    }

    private void assertOrderedVertices(int size, int limit) throws InterruptedException {
        for (long id : new long[]{10, 11, 12}) {
            this.delete(VERTEX_TABLE, vertexKey(id));
        }
        PropertyKey score = new PropertyKey(this.schema, IdGenerator.of(20), "score");
        score.dataType(DataType.INT);
        when(this.schema.propertyKey(score.id())).thenReturn(score);
        VertexLabel label = vertexLabel(this.schema, 7, NO_TTL);
        label.properties(Set.of(score.id()));
        long lastId = 100L + size;
        for (long id = 101; id <= lastId; id++) {
            BaseVertex vertex = new BaseVertex(IdGenerator.of(id), label);
            vertex.addProperty(score, (int) (lastId - id));
            this.put(VERTEX_TABLE, BackendColumn.of(vertexKey(id),
                     this.serializer.formatSchemaVertexValue(vertex)));
        }
        QueryRequest request = QueryRequest.newBuilder().setQueryId("ordered-vertices-" + limit)
                .setGraph(GRAPH).setTable(VERTEX_TABLE).setScanType(ScanType.TABLE_SCAN)
                .setSampleFactor(1.0).setSortOrder(true).setLimit(limit)
                .addOrderBy(ByteString.copyFrom(BytesBuffer.allocate(8).writeId(score.id()).bytes()))
                .build();
        List<Long> expected = LongStream.iterate(lastId, id -> id - 1).limit(size).boxed().toList();
        assertEquals(expected, this.stream(request).stream()
                                   .map(row -> BytesBuffer.wrap(row.getKey().toByteArray())
                                                          .readId().asLong())
                                   .toList());
    }

    private void assertStreamCounts(String table) throws InterruptedException {
        assertCount(3L, this.stream(request(table, false)));
        assertCount(2L, this.stream(request(table, true)));
    }

    private ResponseRecorder exchange(QueryRequest request) throws InterruptedException {
        ResponseRecorder recorder = new ResponseRecorder();
        var inbound = QueryServiceGrpc.newStub(this.channel)
                                      .withDeadlineAfter(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                      .query(recorder);
        inbound.onNext(request);
        inbound.onCompleted();

        assertTrue(recorder.finished.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(0, recorder.errors.get());
        assertEquals(1, recorder.completed.get());
        return recorder;
    }

    private List<Kv> stream(QueryRequest request) throws InterruptedException {
        ResponseRecorder recorder = this.exchange(request);
        for (QueryResponse response : recorder.responses) {
            assertSuccessfulResponse(request, response);
        }
        assertEquals(1, recorder.responses.stream().filter(QueryResponse::getIsFinished).count());
        return recorder.responses.stream().flatMap(response -> response.getDataList().stream())
                                 .collect(Collectors.toList());
    }

    private static void assertSuccessfulResponse(QueryRequest request, QueryResponse response) {
        assertEquals(request.getQueryId(), response.getQueryId());
        assertTrue(response.getMessage(), response.getIsOk());
    }

    private static QueryRequest request(String table, boolean checkTtl) {
        AggregateFunc count = AggregateFunc.newBuilder().setFuncType(AggregationType.COUNT).build();
        return QueryRequest.newBuilder().setQueryId(table + "-" + checkTtl)
                           .setGraph(GRAPH).setTable(table).setScanType(ScanType.TABLE_SCAN)
                           .setCheckTtl(checkTtl).setSampleFactor(1.0)
                           .addFunctions(count).addFunctions(count).build();
    }

    private static void assertCount(long expected, List<Kv> data) {
        assertEquals(1, data.size());
        Kv row = data.get(0);
        assertTrue(KvSerializer.fromObjectBytes(row.getKey().toByteArray()).isEmpty());
        List<Object> counts = KvSerializer.fromObjectBytes(row.getValue().toByteArray());
        assertEquals(2, counts.size());
        for (Object count : counts) {
            assertEquals(expected, ((AtomicLong) count).get());
        }
    }

    private static Field staticField(Class<?> type, String name) throws ReflectiveOperationException {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static VertexLabel vertexLabel(HugeGraphSupplier schema, long id, long ttl) {
        VertexLabel label = new VertexLabel(schema, IdGenerator.of(id), "vertex-" + id);
        label.ttl(ttl);
        when(schema.vertexLabelOrNone(label.id())).thenReturn(label);
        when(schema.vertexLabel(label.id())).thenReturn(label);
        return label;
    }

    private static EdgeLabel edgeLabel(HugeGraphSupplier schema, long id, long ttl, Id endpoint) {
        EdgeLabel label = new EdgeLabel(schema, IdGenerator.of(id), "edge-" + id);
        label.sourceLabel(endpoint);
        label.targetLabel(endpoint);
        label.ttl(ttl);
        when(schema.edgeLabelOrNone(label.id())).thenReturn(label);
        return label;
    }

    private static IndexLabel indexLabel(HugeGraphSupplier schema, long id, Id baseLabel) {
        IndexLabel label = new IndexLabel(schema, IdGenerator.of(id), "index-" + id);
        label.baseType(HugeType.VERTEX_LABEL);
        label.baseValue(baseLabel);
        label.indexType(IndexType.SECONDARY);
        label.indexFields(IdGenerator.of(8));
        when(schema.indexLabel(label.id())).thenReturn(label);
        return label;
    }

    private static org.apache.hugegraph.store.grpc.query.Index indexPrefix(IndexLabel label) {
        Id id = BinaryElementSerializer.schemaIndexId(HugeType.SECONDARY_INDEX, label.id(), "member");
        byte[] prefix = BytesBuffer.allocate(32).writeIndexId(id, HugeType.SECONDARY_INDEX).bytes();
        return org.apache.hugegraph.store.grpc.query.Index.newBuilder()
                .addParams(ScanTypeParam.newBuilder().setKeyStart(ByteString.copyFrom(prefix))
                                        .setIsPrefix(true).setIsSecondaryIndex(true))
                .build();
    }

    private BackendColumn index(long element, IndexLabel label, long expiry) {
        Index index = new Index(this.schema, label, true);
        index.fieldValues("member");
        index.elementIds(IdGenerator.of(element), expiry);
        return this.serializer.writeSchemaIndex(index);
    }

    private static byte[] vertexKey(long id) {
        return BytesBuffer.allocate(8).writeId(IdGenerator.of(id)).bytes();
    }

    private BackendColumn vertex(long id, VertexLabel label, long expiry) {
        BaseVertex vertex = new BaseVertex(IdGenerator.of(id), label);
        vertex.expiredTime(expiry);
        return BackendColumn.of(vertexKey(id),
                                this.serializer.formatSchemaVertexValue(vertex));
    }

    private BackendColumn edge(long owner, EdgeLabel label, long expiry) {
        EdgeId id = new EdgeId(IdGenerator.of(owner), Directions.OUT, label.id(), label.id(), "",
                               IdGenerator.of(20));
        BaseEdge edge = new BaseEdge(id, label);
        edge.isOutEdge(true);
        edge.expiredTime(expiry);
        return BackendColumn.of(this.serializer.formatEdgeName(edge),
                                this.serializer.formatSchemaEdgeValue(edge));
    }

    private void put(String table, BackendColumn row) {
        var operation = this.rows.sessionOp();
        operation.prepare();
        operation.put(table, row.name, row.value);
        operation.commit();
    }

    private void delete(String table, byte[] key) {
        var operation = this.rows.sessionOp();
        operation.prepare();
        operation.delete(table, key);
        operation.commit();
    }
}
