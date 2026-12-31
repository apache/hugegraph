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


package org.apache.hugegraph.store.client.query;

import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.client.HgStoreNodePartitioner;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.grpc.common.Kv;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.grpc.query.QueryServiceGrpc;
import org.apache.hugegraph.store.query.KvSerializer;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.apache.hugegraph.store.query.StoreQueryParam;
import org.apache.hugegraph.store.query.StoreQueryType;
import org.apache.hugegraph.store.query.func.AggregationFunctionParam;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaElement;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.BaseElement;
import org.apache.hugegraph.structure.KvElement;
import org.apache.hugegraph.type.define.Cardinality;
import org.apache.hugegraph.type.define.DataType;
import org.junit.After;
import org.junit.Test;

import com.google.protobuf.ByteString;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

public class StoreQueryDecodeTest {

    private static final String GRAPH = "decode-fixture";
    private static final String FIRST_STORE = "store-a";
    private static final String SECOND_STORE = "store-b";
    private static final String THIRD_STORE = "store-c";
    private static final Id ORDER_PROPERTY = IdGenerator.of(1);
    private static final HexFormat HEX = HexFormat.of();
    // Legacy COUNT rows use an INT grouping key and an AtomicLong accumulator.
    private static final String NO_GROUP_KEY = "00000000";
    private static final String GROUP_KEY = "000000010000000001";
    private static final String COUNT_TWO = "00000001080000000000000002";

    private Server server;
    private ManagedChannel channel;

    @After
    public void stop() throws InterruptedException {
        QueryV2Client.setTestChannel(null);
        if (this.channel != null) {
            this.channel.shutdownNow();
            assertTrue(this.channel.awaitTermination(5, TimeUnit.SECONDS));
        }
        if (this.server != null) {
            this.server.shutdownNow();
            assertTrue(this.server.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void healthyPartialPagesAndReleasedCountEncodingStillDecode() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(false, vertex(10)), page(false),
                                                      page(true, vertex(12))),
                                              List.of(page(true, aggregate(GROUP_KEY)))),
                                      page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(tableScan()).get(0)) {
            assertTrue(rows.hasNext());
            assertEquals(10L, rows.next().id().asLong());
            assertTrue(rows.hasNext());
            assertEquals(12L, rows.next().id().asLong());
            assertFalse(rows.hasNext());
        }
        try (HgKvIterator<BaseElement> rows = executor.getIterators(groupedCount()).get(0)) {
            assertTrue(rows.hasNext());
            KvElement aggregate = (KvElement) rows.next();
            assertEquals(List.of(1), aggregate.getKeys());
            assertEquals(List.of(2L), aggregate.getValues());
            assertFalse(rows.hasNext());
        }
        assertEquals(2L, fixture.cancelled.getCount());
    }

    @Test
    public void failedStreamingDecodeIsVisibleAndCancelsAnOpenCall() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(false, vertex(10)),
                                                      page(false, Kv.getDefaultInstance(), vertex(12)))),
                                      page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(tableScan()).get(0)) {
            assertTrue(rows.hasNext());
            assertEquals(10L, rows.next().id().asLong());
            assertDecodeFailure(assertThrows(HgStoreClientException.class, () -> {
                assertTrue(rows.hasNext());
                rows.next();
            }));
            assertTrue("open call must be cancelled after decoding fails",
                       fixture.cancelled.await(5, TimeUnit.SECONDS));
            assertFalse(rows.hasNext());
        }
    }

    @Test
    public void failedUnaryDecodeDoesNotReturnNullOrYieldLaterRows() throws Exception {
        Fixture fixture = new Fixture(List.of(), page(true, vertex(10), Kv.getDefaultInstance(), vertex(12)));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        StoreQueryParam query = tableScan();
        query.setQueryType(StoreQueryType.PRIMARY_SCAN);
        query.setQueryParam(List.of(QueryTypeParam.ofIdScanParam(vertex(10).getKey().toByteArray(), 1),
                                    QueryTypeParam.ofIdScanParam(vertex(10).getKey().toByteArray(), 2)));
        var iterators = executor.getIterators(query);
        try (var rows = iterators.get(0); var sibling = iterators.get(1)) {
            assertTrue(sibling.hasNext());
            assertEquals(10L, rows.next().id().asLong());
            var failure = assertThrows(HgStoreClientException.class, rows::next);
            assertDecodeFailure(failure);
            assertSame(failure, assertThrows(HgStoreClientException.class, sibling::next));
            assertFalse(rows.hasNext());
            assertFalse(sibling.hasNext());
        }
    }

    @Test
    public void separateTableScanIteratorsSeeTheSameFailure() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(false, vertex(10), vertex(12))),
                                              List.of(page(false, Kv.getDefaultInstance()))),
                                      page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        var rows = executor.getIterators(tableScan());
        AtomicReference<HgKvIterator<BaseElement>> failed = new AtomicReference<>();
        try {
            for (var iterator : rows) {
                assertTrue(iterator.hasNext());
            }
            var failure = assertThrows(HgStoreClientException.class, () -> {
                for (var iterator : rows) {
                    try {
                        iterator.next();
                    } catch (HgStoreClientException decodeFailure) {
                        failed.set(iterator);
                        throw decodeFailure;
                    }
                }
            });
            assertDecodeFailure(failure);
            var sibling = rows.stream().filter(iterator -> iterator != failed.get()).findFirst().orElseThrow();
            assertSame(failure, assertThrows(HgStoreClientException.class, sibling::next));
            assertFalse(sibling.hasNext());
            assertTrue(fixture.cancelled.await(5, TimeUnit.SECONDS));
        } finally {
            rows.forEach(HgKvIterator::close);
        }
    }

    @Test
    public void oldUnaryCountEncodingStaysReadable() throws Exception {
        Fixture fixture = new Fixture(List.of(), page(true, aggregate(NO_GROUP_KEY)));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(count()).get(0)) {
            assertTrue(rows.hasNext());
            KvElement value = (KvElement) rows.next();
            assertTrue(value.getKeys().isEmpty());
            assertEquals(List.of(2L), value.getValues());
            assertFalse(rows.hasNext());
        }
        assertEquals(1, fixture.counts.get());
    }

    @Test
    public void nullListUnaryCountKeyStillDecodesAsNoGroup() throws Exception {
        Fixture fixture = new Fixture(List.of(), page(true, aggregate("ffffffff")));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(count()).get(0)) {
            assertTrue(rows.hasNext());
            KvElement value = (KvElement) rows.next();
            assertTrue(value.getKeys().isEmpty());
            assertEquals(List.of(2L), value.getValues());
            assertFalse(rows.hasNext());
        }
    }

    @Test
    public void invalidUnaryCountKeyDoesNotDecodeAsNoGroup() throws Exception {
        Fixture fixture = new Fixture(List.of(), page(true, aggregate("fffffffe")));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(count()).get(0)) {
            var failure = assertThrows(HgStoreClientException.class, rows::hasNext);
            assertDecodeFailure(failure);
            assertTrue(failure.getCause() instanceof IllegalArgumentException);
        }
    }

    @Test
    public void malformedUnaryCountReportsTheDecodeCause() throws Exception {
        Fixture fixture = new Fixture(List.of(), page(true, aggregate(NO_GROUP_KEY, "ffffffff")));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(count()).get(0)) {
            var failure = assertThrows(HgStoreClientException.class, rows::hasNext);
            assertDecodeFailure(failure);
            assertTrue(failure.getCause() instanceof IllegalArgumentException);
            assertFalse(rows.hasNext());
        }
        assertEquals(1, fixture.counts.get());
    }

    @Test
    public void groupedDecodeFailureCancelsBothOpenStores() throws Exception {
        this.assertGroupedFailureCancelsBothStores(aggregate("00000001"));
    }

    @Test
    public void invalidGroupingKeyCountCancelsBothOpenStores() throws Exception {
        var failure = this.assertGroupedFailureCancelsBothStores(aggregate("fffffffe"));
        assertTrue(failure.getCause() instanceof IllegalArgumentException);
    }

    @Test
    public void groupedRowWithNoKeyCancelsBothOpenStores() throws Exception {
        var failure = this.assertGroupedFailureCancelsBothStores(aggregate(NO_GROUP_KEY));
        assertTrue(failure.getCause() instanceof IllegalArgumentException);
    }

    @Test
    public void groupedRowWithMissingAccumulatorCancelsBothOpenStores() throws Exception {
        this.assertGroupedFailureCancelsBothStores(aggregate(GROUP_KEY, "00000000"));
    }

    @Test
    public void groupedRowWithWrongAccumulatorTypeCancelsBothOpenStores() throws Exception {
        var failure = this.assertGroupedFailureCancelsBothStores(aggregate(GROUP_KEY, "000000010000000002"));
        assertTrue(failure.getCause() instanceof ClassCastException);
    }

    @Test
    public void incompatibleGroupingKeyTypesCancelBothOpenStores() throws Exception {
        Kv stringKey = aggregate("00000001040000000161");
        Fixture fixture = new Fixture(List.of(List.of(page(false, aggregate(GROUP_KEY))),
                                             List.of(page(false, stringKey))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        try (var rows = executor.getIterators(groupedCount()).get(0)) {
            assertEquals(2, fixture.opened.get());
            var failure = assertThrows(HgStoreClientException.class, rows::hasNext);
            Throwable cause = failure;
            while (cause instanceof HgStoreClientException && cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertTrue(failure.toString(), failure.getMessage().contains("grouping keys"));
            assertTrue(cause.toString(), cause instanceof ClassCastException);
            assertTrue("all Stores must see transport cancellation before iterator close",
                       fixture.cancelled.await(5, TimeUnit.SECONDS));
            assertFalse(rows.hasNext());
        }
    }

    @Test
    public void metadataComparisonFailureCancelsAStoreStillWaitingForItsFirstPage() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(false, orderedVertex(10, DataType.INT, 1))),
                                              List.of(),
                                              List.of(page(false, orderedVertex(20, DataType.TEXT, "two")))),
                                      page(true));
        var query = orderedScan();
        query.setQueryType(StoreQueryType.PRIMARY_SCAN);
        query.setQueryParam(List.of(QueryTypeParam.ofIdScanParam(vertex(10).getKey().toByteArray(), 1),
                                    QueryTypeParam.ofIdScanParam(vertex(20).getKey().toByteArray(), 2),
                                    QueryTypeParam.ofIdScanParam(vertex(30).getKey().toByteArray(), 3)));
        var executor = this.orderedExecutor(fixture, List.of(FIRST_STORE, SECOND_STORE, THIRD_STORE), 30000L);
        var pool = new ForkJoinPool(3);
        try (var rows = executor.getIterators(query).get(0)) {
            assertEquals(3, fixture.opened.get());
            var read = pool.submit(rows::key);
            var failure = assertThrows(ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS)).getCause();
            assertTrue(failure.toString(), failure instanceof HgStoreClientException);
            assertOrderByFailure((HgStoreClientException) failure, fixture);
            assertFalse(rows.hasNext());
            assertThrows(NoSuchElementException.class, rows::next);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void firstReadErrorCancelsAStoreStillWaitingForItsFirstPage() throws Exception {
        var waitingForPage = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var slow = new StreamKvIterator<BaseElement>(ignored -> cancelled.countDown(), () -> {
            waitingForPage.countDown();
            try {
                cancelled.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return null;
        });
        var failed = new StreamKvIterator<BaseElement>(ignored -> { }, () -> {
            await(waitingForPage);
            return new ErrorMessageIterator<>("Store read failed");
        });
        var result = new QueryExecutor.QueryResultScope();
        result.add(slow);
        result.add(failed);
        // Use the slow reader on the invoking branch of parallel initialization.
        var merge = new StreamSortedIterator<>(List.of(failed, slow), (left, right) -> 0, failure -> {
            result.fail(failure);
            return failure;
        });
        var pool = new ForkJoinPool(2);
        try (var rows = result.guard(merge)) {
            var read = pool.submit(rows::hasNext);
            var failure = assertThrows(ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS)).getCause();
            assertTrue(failure.toString(), failure instanceof HgStoreClientException);
            assertTrue(failure.toString(), failure.getMessage().contains("Store read failed"));
            assertEquals(0L, cancelled.getCount());
            assertFalse(rows.hasNext());
        } finally {
            cancelled.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void incompatibleOrderByValuesCancelBothOpenStoresDuringMerge() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(false, orderedVertex(10, DataType.INT, 1),
                                                                 orderedVertex(12, DataType.TEXT, "three"))),
                                              List.of(page(false, orderedVertex(20, DataType.INT, 2)))),
                                      page(true));
        QueryExecutor executor = this.orderedExecutor(fixture, List.of(FIRST_STORE, SECOND_STORE), 3000L);
        try (var rows = executor.getIterators(orderedScan()).get(0)) {
            assertEquals(2, fixture.opened.get());
            assertTrue(rows.hasNext());
            assertOrderByFailure(assertThrows(HgStoreClientException.class, rows::next), fixture);
            assertFalse(rows.hasNext());
        }
    }

    @Test
    public void compatibleOrderByValuesStillMergeAcrossStores() throws Exception {
        Fixture fixture = new Fixture(List.of(List.of(page(true, orderedVertex(10, DataType.INT, 1),
                                                                orderedVertex(12, DataType.INT, 3))),
                                              List.of(page(true, orderedVertex(20, DataType.INT, 2)))),
                                      page(true));
        QueryExecutor executor = this.orderedExecutor(fixture, List.of(FIRST_STORE, SECOND_STORE), 3000L);
        try (var rows = executor.getIterators(orderedScan()).get(0)) {
            assertEquals(2, fixture.opened.get());
            var failure = assertThrows(HgStoreClientException.class, rows::key);
            assertTrue(failure.getMessage().contains("not supported"));
            for (long id : new long[]{10L, 20L, 12L}) {
                assertTrue(rows.hasNext());
                assertEquals(id, rows.next().id().asLong());
            }
            assertFalse(rows.hasNext());
        }
        assertEquals(2L, fixture.cancelled.getCount());
    }

    private static void assertOrderByFailure(HgStoreClientException failure, Fixture fixture)
            throws InterruptedException {
        Throwable cause = failure;
        while (cause instanceof HgStoreClientException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue(failure.toString(), failure.getMessage().contains("order-by values"));
        assertTrue(cause.toString(), cause instanceof ClassCastException);
        assertTrue("all Stores must see transport cancellation before iterator close",
                   fixture.cancelled.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void matchingGroupingKeysStillMergeAcrossStores() throws Exception {
        Kv row = aggregate(GROUP_KEY);
        Fixture fixture = new Fixture(List.of(List.of(page(true, row)), List.of(page(true, row))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        try (var rows = executor.getIterators(groupedCount()).get(0)) {
            assertEquals(2, fixture.opened.get());
            assertTrue(rows.hasNext());
            KvElement aggregate = (KvElement) rows.next();
            assertEquals(List.of(1), aggregate.getKeys());
            assertEquals(List.of(4L), aggregate.getValues());
            assertFalse(rows.hasNext());
        }
        assertEquals(2L, fixture.cancelled.getCount());
    }

    @Test
    public void schemaLabelGroupingExpectsOnlyTheLabelKey() throws Exception {
        Kv labelKey = aggregate(HEX.formatHex(KvSerializer.toBytes(List.of(1L))));
        Fixture fixture = new Fixture(List.of(List.of(page(true, labelKey)),
                                              List.of(page(true, aggregate(NO_GROUP_KEY)))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        StoreQueryParam query = new StoreQueryParam() {
            @Override
            public boolean isGroupBySchemaLabel() {
                return true;
            }
        };
        query.setQueryId("label-group");
        query.setGraph(GRAPH);
        query.setTable(VERTEX_TABLE);
        query.setQueryType(StoreQueryType.TABLE_SCAN);
        query.setFuncList(List.of(AggregationFunctionParam.ofCount()));
        query.setGroupBy(List.of(IdGenerator.of(1), IdGenerator.of(2)));
        try (var rows = executor.getIterators(query).get(0)) {
            assertTrue(rows.hasNext());
            assertEquals(List.of(1L), ((KvElement) rows.next()).getKeys());
            assertFalse(rows.hasNext());
        }
        try (var rows = executor.getIterators(query).get(0)) {
            assertDecodeFailure(assertThrows(HgStoreClientException.class, rows::hasNext));
        }
    }

    @Test
    public void propertyGroupingValidatesWidthAndKeepsNullMembers() throws Exception {
        Kv nullablePair = aggregate(HEX.formatHex(KvSerializer.toBytes(Arrays.asList(1, null))));
        Fixture fixture = new Fixture(List.of(List.of(page(true, nullablePair)),
                                              List.of(page(true, aggregate(GROUP_KEY)))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE));
        StoreQueryParam query = groupedCount();
        query.setGroupBy(List.of(IdGenerator.of(1), IdGenerator.of(2)));
        try (var rows = executor.getIterators(query).get(0)) {
            assertTrue(rows.hasNext());
            assertEquals(Arrays.asList(1, null), ((KvElement) rows.next()).getKeys());
            assertFalse(rows.hasNext());
        }
        try (var rows = executor.getIterators(query).get(0)) {
            assertDecodeFailure(assertThrows(HgStoreClientException.class, rows::hasNext));
        }
    }

    @Test
    public void nullableGroupingKeyStillWorksWithOneStoreResultStream() throws Exception {
        Kv known = aggregate(GROUP_KEY);
        Kv missing = aggregate("000000017f");
        Fixture fixture = new Fixture(List.of(List.of(page(true, known, missing))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        var query = groupedCount();
        query.setQueryType(StoreQueryType.PRIMARY_SCAN);
        query.setQueryParam(List.of(QueryTypeParam.ofIdScanParam(vertex(10).getKey().toByteArray(), 1)));
        try (var rows = executor.getIterators(query).get(0)) {
            assertEquals(1, fixture.opened.get());
            assertTrue(rows.hasNext());
            KvElement knownGroup = (KvElement) rows.next();
            assertEquals(List.of(1), knownGroup.getKeys());
            assertEquals(List.of(2L), knownGroup.getValues());
            assertTrue(rows.hasNext());
            KvElement missingGroup = (KvElement) rows.next();
            assertEquals(Collections.singletonList(null), missingGroup.getKeys());
            assertEquals(List.of(2L), missingGroup.getValues());
            assertFalse(rows.hasNext());
        }
    }

    @Test
    public void nullableGroupingKeyWorksWhenTheOtherStoreIsEmpty() throws Exception {
        Kv missing = aggregate("000000017f");
        Fixture fixture = new Fixture(List.of(List.of(page(true)), List.of(page(true, missing))),
                                      page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        try (var rows = executor.getIterators(groupedCount()).get(0)) {
            assertEquals(2, fixture.opened.get());
            assertTrue(rows.hasNext());
            KvElement result = (KvElement) rows.next();
            assertEquals(Collections.singletonList(null), result.getKeys());
            assertEquals(List.of(2L), result.getValues());
            assertFalse(rows.hasNext());
        }
    }

    private HgStoreClientException assertGroupedFailureCancelsBothStores(Kv badRow) throws Exception {
        // Sorted reads advance the selected stream before merging its current row.
        Kv nextGroup = aggregate("000000010000000002");
        Fixture fixture = new Fixture(List.of(List.of(page(false, badRow, nextGroup)),
                                              List.of(page(false, nextGroup))), page(true));
        QueryExecutor executor = this.executor(fixture, List.of(FIRST_STORE, SECOND_STORE));
        try (HgKvIterator<BaseElement> rows = executor.getIterators(groupedCount()).get(0)) {
            assertEquals(2, fixture.opened.get());
            var failure = assertThrows(HgStoreClientException.class, rows::hasNext);
            assertDecodeFailure(failure);
            assertTrue("all opened streams must be cancelled after one decode failure",
                       fixture.cancelled.await(5, TimeUnit.SECONDS));
            assertFalse(rows.hasNext());
            return failure;
        }
    }

    @Test
    public void lateStreamCloseDoesNotReplaceTheFirstFailure() {
        var result = new QueryExecutor.QueryResultScope();
        var primary = new HgStoreClientException("Query startup failed");
        var closeFailure = new IllegalStateException("Late stream failed to close");
        result.fail(primary);
        result.add(new StreamKvIterator<>(ignored -> { throw closeFailure; }, () -> null));
        assertEquals(List.of(closeFailure), List.of(primary.getSuppressed()));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void metadataCannotReadOrSeekAfterTheTerminalFailureHasBeenReported() {
        var result = new QueryExecutor.QueryResultScope();
        HgKvIterator<BaseElement> delegate = mock(HgKvIterator.class);
        var rows = result.guard(delegate);
        var failure = new HgStoreClientException("Query already failed");
        result.fail(failure);

        assertSame(failure, assertThrows(HgStoreClientException.class, rows::hasNext));
        assertSame(failure, assertThrows(HgStoreClientException.class, rows::key));
        assertSame(failure, assertThrows(HgStoreClientException.class, () -> rows.seek(new byte[0])));
        verifyNoInteractions(delegate);
    }

    @Test(timeout = 10000)
    @SuppressWarnings("unchecked")
    public void inFlightReadersPreserveFirstDecodeFailureAndCleanupCause() throws Exception {
        var result = new QueryExecutor.QueryResultScope();
        var primary = new HgStoreClientException("Failed to decode a Store query row");
        var cleanupFailure = new IllegalStateException("cancel failed");
        var readersEntered = new CountDownLatch(2);
        var releaseReaders = new CountDownLatch(1);
        var cleanupEntered = new CountDownLatch(1);
        var releaseCleanup = new CountDownLatch(1);
        result.add(new StreamKvIterator<>(ignored -> {
            cleanupEntered.countDown();
            await(releaseCleanup);
            throw cleanupFailure;
        }, () -> null));
        HgKvIterator<BaseElement> endedSibling = mock(HgKvIterator.class);
        when(endedSibling.hasNext()).thenAnswer(ignored -> {
            readersEntered.countDown();
            await(releaseReaders);
            throw new NoSuchElementException("sibling cancelled");
        });
        HgKvIterator<BaseElement> decodedSibling = mock(HgKvIterator.class);
        when(decodedSibling.next()).thenAnswer(ignored -> {
            readersEntered.countDown();
            await(releaseReaders);
            return mock(BaseElement.class);
        });
        var executor = Executors.newFixedThreadPool(3);
        try {
            var exhausted = executor.submit(result.guard(endedSibling)::hasNext);
            var decoded = executor.submit(result.guard(decodedSibling)::next);
            await(readersEntered);
            var fail = executor.submit(() -> result.fail(primary));
            await(cleanupEntered);
            releaseReaders.countDown();
            releaseCleanup.countDown();
            assertSame(primary, assertThrows(ExecutionException.class,
                                             () -> exhausted.get(5, TimeUnit.SECONDS)).getCause());
            assertSame(primary, assertThrows(ExecutionException.class,
                                             () -> decoded.get(5, TimeUnit.SECONDS)).getCause());
            fail.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(cleanupFailure), List.of(primary.getSuppressed()));
        } finally {
            releaseReaders.countDown();
            releaseCleanup.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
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

    private static void assertDecodeFailure(HgStoreClientException failure) {
        assertTrue(failure.getMessage(), failure.getMessage().contains("decode"));
        assertNotNull(failure.getCause());
    }

    private QueryExecutor orderedExecutor(Fixture fixture, List<String> stores, long timeout) throws Exception {
        HugeGraphSupplier supplier = mock(HugeGraphSupplier.class);
        when(supplier.vertexLabelOrNone(IdGenerator.of(1))).thenReturn(VertexLabel.NONE);
        when(supplier.propertyKey(ORDER_PROPERTY)).thenAnswer(
                ignored -> new PropertyKey(null, ORDER_PROPERTY, "order"));
        return this.executor(fixture, stores, supplier, timeout);
    }

    private QueryExecutor executor(Fixture fixture, List<String> stores) throws Exception {
        return this.executor(fixture, stores, mock(HugeGraphSupplier.class), 3000L);
    }

    private QueryExecutor executor(Fixture fixture, List<String> stores, HugeGraphSupplier supplier, long timeout)
            throws Exception {
        String address = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(address).directExecutor().addService(fixture).build().start();
        this.channel = InProcessChannelBuilder.forName(address).directExecutor().build();
        QueryV2Client.setTestChannel(this.channel);
        HgStoreNodePartitioner partitioner = mock(HgStoreNodePartitioner.class);
        when(partitioner.getStores(GRAPH)).thenReturn(stores);
        for (int i = 0; i < stores.size(); i++) {
            when(partitioner.partition(GRAPH, i + 1)).thenReturn(stores.get(i));
        }
        return new QueryExecutor(partitioner, supplier, timeout);
    }

    private static StoreQueryParam tableScan() {
        StoreQueryParam query = new StoreQueryParam();
        query.setQueryId("decode-test");
        query.setGraph(GRAPH);
        query.setTable(VERTEX_TABLE);
        query.setQueryType(StoreQueryType.TABLE_SCAN);
        return query;
    }

    private static StoreQueryParam orderedScan() {
        StoreQueryParam query = tableScan();
        query.setOrderBy(List.of(ORDER_PROPERTY));
        return query;
    }

    private static StoreQueryParam groupedCount() {
        StoreQueryParam query = count();
        query.setGroupBy(List.of(IdGenerator.of(1)));
        return query;
    }

    private static StoreQueryParam count() {
        StoreQueryParam query = tableScan();
        query.setFuncList(List.of(AggregationFunctionParam.ofCount()));
        return query;
    }

    private static Kv vertex(long id) {
        byte[] key = BytesBuffer.allocate(8).writeId(IdGenerator.of(id)).bytes();
        return Kv.newBuilder().setKey(ByteString.copyFrom(key)).build();
    }

    private static Kv orderedVertex(long id, DataType type, Object value) {
        byte[] taggedValue = BytesBuffer.allocate(32).writeId(IdGenerator.of(1))
                                        .writeVInt(1).writeVInt(SchemaElement.schemaId(ORDER_PROPERTY))
                                        .writeProperty(Cardinality.SINGLE, type, value).bytes();
        return vertex(id).toBuilder().setValue(ByteString.copyFrom(taggedValue)).build();
    }

    private static Kv aggregate(String key) {
        return aggregate(key, COUNT_TWO);
    }

    private static Kv aggregate(String key, String value) {
        return Kv.newBuilder().setKey(ByteString.copyFrom(HEX.parseHex(key)))
                 .setValue(ByteString.copyFrom(HEX.parseHex(value))).build();
    }

    private static QueryResponse page(boolean finished, Kv... rows) {
        return QueryResponse.newBuilder().setIsOk(true).setIsFinished(finished)
                            .addAllData(List.of(rows)).build();
    }

    private static final class Fixture extends QueryServiceGrpc.QueryServiceImplBase {

        private final List<List<QueryResponse>> pages;
        private final QueryResponse unary;
        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger counts = new AtomicInteger();
        private final CountDownLatch cancelled;

        private Fixture(List<List<QueryResponse>> pages, QueryResponse unary) {
            this.pages = pages;
            this.unary = unary;
            this.cancelled = new CountDownLatch(pages.size());
        }

        @Override
        public StreamObserver<QueryRequest> query(StreamObserver<QueryResponse> sender) {
            int openIndex = this.opened.getAndIncrement();
            ((ServerCallStreamObserver<QueryResponse>) sender).setOnCancelHandler(this.cancelled::countDown);
            return new StreamObserver<>() {
                private Iterator<QueryResponse> responses;

                @Override
                public void onNext(QueryRequest request) {
                    if (this.responses == null) {
                        // Routed scans use the partition code independently of parallel stream-open order.
                        int index = request.getScanTypeParamCount() == 0 ? openIndex :
                                    request.getScanTypeParam(0).getCode() - 1;
                        this.responses = Fixture.this.pages.get(index).iterator();
                    }
                    if (this.responses.hasNext()) {
                        sender.onNext(this.responses.next());
                    }
                }

                @Override
                public void onError(Throwable error) {
                }

                @Override
                public void onCompleted() {
                    sender.onCompleted();
                }
            };
        }

        @Override
        public void query0(QueryRequest request, StreamObserver<QueryResponse> sender) {
            sender.onNext(this.unary);
            sender.onCompleted();
        }

        @Override
        public void count(QueryRequest request, StreamObserver<QueryResponse> sender) {
            this.counts.incrementAndGet();
            sender.onNext(this.unary);
            sender.onCompleted();
        }
    }
}
