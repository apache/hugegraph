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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.business.itrv2.BatchGetIterator;
import org.apache.hugegraph.store.grpc.query.AggregateFunc;
import org.apache.hugegraph.store.grpc.query.AggregationType;
import org.apache.hugegraph.store.grpc.query.DeDupOption;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.grpc.query.ScanType;
import org.apache.hugegraph.store.grpc.query.ScanTypeParam;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.junit.Test;

import com.google.protobuf.ByteString;

import io.grpc.stub.StreamObserver;

/**
 * A client cancelling while a run of absent ids is being looked up must stop
 * the id lookups and must not be reported as a Store failure. A COUNT query
 * must time out on slow absent ids instead of reading all of them.
 *
 * The query starts through onNext() with the QueryUtil handler stubbed, so the
 * check the observer passes to getIterator() is the one the id lookups run.
 */
public class AggregativeQueryObserverCancelTest {

    private static QueryTypeParam idParam(int id) {
        return QueryTypeParam.ofIdScanParam(new byte[]{(byte) id}, -1);
    }

    private static QueryRequest.Builder idScanRequest(List<QueryTypeParam> ids) {
        QueryRequest.Builder builder = QueryRequest.newBuilder()
                                                   .setQueryId("id-scan-test")
                                                   .setGraph("graph")
                                                   .setTable("vertex")
                                                   .setScanType(ScanType.PRIMARY_SCAN)
                                                   .setDedupOption(DeDupOption.NONE)
                                                   .setSampleFactor(1.0);
        for (QueryTypeParam id : ids) {
            builder.addScanTypeParam(ScanTypeParam.newBuilder()
                                                  .setKeyStart(ByteString.copyFrom(id.getStart()))
                                                  .setCode(id.getCode())
                                                  .build());
        }
        return builder;
    }

    private static QueryRequest countRequest(List<QueryTypeParam> ids) {
        return idScanRequest(ids).addFunctions(AggregateFunc.newBuilder()
                                                             .setFuncType(AggregationType.COUNT)
                                                             .setType("")
                                                             .build())
                                 .build();
    }

    private static void setQueryUtilHandler(BusinessHandler handler) throws Exception {
        Field field = QueryUtil.class.getDeclaredField("handler");
        field.setAccessible(true);
        field.set(null, handler);
    }

    /**
     * A BusinessHandler whose id scan is a BatchGetIterator over {@code ids}
     * that runs the attemptCheck the query handed it.
     */
    private static BusinessHandler handlerFor(List<QueryTypeParam> ids,
                                              Function<QueryTypeParam, byte[]> lookup)
            throws Exception {
        BusinessHandler handler = mock(BusinessHandler.class);
        when(handler.scan(anyString(), anyString(), anyList(), any(DeDupOption.class),
                          any(Runnable.class)))
                .thenAnswer(invocation -> new BatchGetIterator(ids.iterator(), lookup,
                                                               invocation.getArgument(4)));
        return handler;
    }

    @Test(timeout = 10000)
    @SuppressWarnings("unchecked")
    public void testCancelDuringAbsentIdBatchStopsTheLookups() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            StreamObserver<QueryResponse> sender = mock(StreamObserver.class);
            CountDownLatch done = new CountDownLatch(1);
            AggregativeQueryObserver observer = new AggregativeQueryObserver(
                    sender, pool, 1000, 16, ignored -> done.countDown());

            List<QueryTypeParam> ids = new ArrayList<>();
            for (int i = 0; i < 1000; i++) {
                ids.add(idParam(i + 1));
            }
            AtomicInteger lookups = new AtomicInteger();
            setQueryUtilHandler(handlerFor(ids, param -> {
                if (lookups.incrementAndGet() == 3) {
                    // the client cancels while the batch of absent ids is still being read
                    observer.cancel();
                }
                return null;
            }));

            observer.onNext(idScanRequest(ids).build());

            assertTrue(done.await(5, TimeUnit.SECONDS));
            // the check between attempts aborts the batch, so the remaining
            // absent ids are never looked up
            assertEquals(3, lookups.get());
            // a cancel is not a store failure: no error response is sent
            verify(sender, never()).onNext(any());
        } finally {
            setQueryUtilHandler(null);
            pool.shutdownNow();
        }
    }

    @Test(timeout = 10000)
    @SuppressWarnings("unchecked")
    public void testCountQueryTimesOutOnSlowAbsentIds() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            StreamObserver<QueryResponse> sender = mock(StreamObserver.class);
            CountDownLatch done = new CountDownLatch(1);
            // the execution deadline is 100ms
            AggregativeQueryObserver observer = new AggregativeQueryObserver(
                    sender, pool, 100, 16, ignored -> done.countDown());

            List<QueryTypeParam> ids = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                ids.add(idParam(i + 1));
            }
            AtomicInteger lookups = new AtomicInteger();
            setQueryUtilHandler(handlerFor(ids, param -> {
                lookups.incrementAndGet();
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }));

            observer.onNext(countRequest(ids));

            assertTrue(done.await(5, TimeUnit.SECONDS));
            // the deadline stops the scan instead of reading every absent id
            assertTrue("looked up " + lookups.get() + " of " + ids.size(),
                       lookups.get() < ids.size());
            // the timeout is reported as a store error, not a successful count
            verify(sender, atLeastOnce()).onNext(argThat(response -> !response.getIsOk()));
        } finally {
            setQueryUtilHandler(null);
            pool.shutdownNow();
        }
    }
}
