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

package org.apache.hugegraph.store.node.grpc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgScanQuery;
import org.apache.hugegraph.store.buffer.KVByteBuffer;
import org.apache.hugegraph.store.client.grpc.KvBatchScanner;
import org.apache.hugegraph.store.client.grpc.KvBatchScannerMerger;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.grpc.common.Header;
import org.apache.hugegraph.store.grpc.common.ScanMethod;
import org.apache.hugegraph.store.grpc.common.ScanOrderType;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc;
import org.apache.hugegraph.store.grpc.stream.KvPageRes;
import org.apache.hugegraph.store.grpc.stream.KvStream;
import org.apache.hugegraph.store.grpc.stream.ScanCancelRequest;
import org.apache.hugegraph.store.grpc.stream.ScanQueryRequest;
import org.apache.hugegraph.store.grpc.stream.ScanStreamBatchReq;
import org.junit.Test;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

public class BatchScanHalfCloseTest {

    @Test(timeout = 5000)
    public void testQueuedQueryHalfCloseDeliversFinalPartialBatch() throws Exception {
        for (boolean encoded : new boolean[]{false, true}) {
            DeferredExecutor executor = new DeferredExecutor();
            ScanIterator source = rows(3);
            HgStoreWrapperEx wrapper = wrapper(source);
            Output output = new Output();
            StreamObserver<ScanStreamBatchReq> input = input(encoded, output, wrapper, executor);
            try {
                input.onNext(request(2));
                input.onCompleted();
                assertEquals("half-close must preserve the queued query", 0, output.completions);
                executor.runAll();
                assertEquals(3, output.rows);
                assertTrue(output.over);
                assertEquals(1, output.completions);
                assertEquals(null, output.error);
                verify(source).close();
                input.onCompleted();
                assertEquals(1, output.completions);
            } finally {
                input.onError(Status.CANCELLED.asRuntimeException());
                executor.runAll();
                executor.shutdownNow();
            }
        }
    }

    @Test(timeout = 5000)
    public void testHalfCloseWithExhaustedCreditFailsInsteadOfTruncating() throws Exception {
        for (boolean encoded : new boolean[]{false, true}) {
            DeferredExecutor executor = new DeferredExecutor();
            Output output = new Output();
            ScanIterator iterator;
            StreamObserver<ScanStreamBatchReq> input;
            if (encoded) {
                ScanBatchResponse response = new ScanBatchResponse(output.streams(), mock(HgStoreWrapperEx.class),
                                                                   executor);
                iterator = batches(20);
                set(response, "iterator", iterator);
                set(response, "limit", Long.MAX_VALUE);
                set(response, "queryReceived", true);
                input = response;
            } else {
                iterator = rows(21);
                input = input(false, output, wrapper(iterator), executor);
                input.onNext(request(1));
            }
            try {
                input.onCompleted();
                executor.runAll();
                assertTrue("granted batches must precede the credit failure", output.rows > 0);
                assertTrue("the full result exceeds granted credit", output.rows < 20);
                assertFalse(output.over);
                assertEquals(0, output.completions);
                assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(output.error).getCode());
                verify(iterator).close();
                input.onCompleted();
                assertEquals(1, output.errors);
            } finally {
                input.onError(Status.CANCELLED.asRuntimeException());
                executor.runAll();
                executor.shutdownNow();
            }
        }
    }

    @Test(timeout = 5000)
    public void testSatisfiedLimitDoesNotWaitForAnotherEncodedBatch() throws Exception {
        DeferredExecutor executor = new DeferredExecutor();
        Output output = new Output();
        ScanIterator iterator = batches(1);
        when(iterator.hasNext()).thenReturn(true)
                                .thenThrow(Status.DEADLINE_EXCEEDED.asRuntimeException());
        ScanBatchResponse response = new ScanBatchResponse(
                output.streams(), mock(HgStoreWrapperEx.class), executor);
        set(response, "iterator", iterator);
        set(response, "limit", 1L);
        set(response, "queryReceived", true);
        try {
            response.onCompleted();
            executor.runAll();
            assertEquals(1, output.rows);
            assertTrue(output.over);
            assertEquals(1, output.completions);
            assertEquals(0, output.errors);
            verify(iterator, times(1)).hasNext();
            verify(iterator).close();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(timeout = 5000)
    public void testEncodedStreamInactivityDistinguishesActiveAndFinishedScans() throws Exception {
        for (boolean completed : new boolean[]{false, true}) {
            DeferredExecutor executor = new DeferredExecutor();
            Output output = new Output();
            ScanBatchResponse response = new ScanBatchResponse(output.streams(), wrapper(rows(1)), executor);
            try {
                response.onNext(request(1));
                if (completed) {
                    executor.runAll();
                    assertTrue(output.over);
                    assertEquals(0, output.completions);
                }
                set(response, "activeTime", 0L);
                response.checkActiveTimeout();
                executor.runAll();
                if (completed) {
                    assertEquals(1, output.completions);
                    assertEquals(0, output.errors);
                } else {
                    assertFalse(output.over);
                    assertEquals(0, output.completions);
                    assertEquals(1, output.errors);
                    assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(output.error).getCode());
                }
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test(timeout = 5000)
    public void testInactivityPreservesAnEndMarkerAlreadyBeingSent() throws Exception {
        var threads = Executors.newFixedThreadPool(2);
        var markerEntered = new CountDownLatch(1);
        var releaseMarker = new CountDownLatch(1);
        DeferredExecutor executor = new DeferredExecutor();
        Output output = new Output();
        StreamObserver<KvStream> delegate = output.streams();
        ScanBatchResponse response = new ScanBatchResponse(new StreamObserver<>() {
            @Override
            public void onNext(KvStream value) {
                if (value.getOver()) {
                    markerEntered.countDown();
                    await(releaseMarker);
                }
                delegate.onNext(value);
            }

            @Override
            public void onError(Throwable failure) {
                delegate.onError(failure);
            }

            @Override
            public void onCompleted() {
                delegate.onCompleted();
            }
        }, wrapper(rows(1)), executor);
        Field cancellation = ScanBatchResponse.class.getDeclaredField("cancelled");
        cancellation.setAccessible(true);
        try {
            response.onNext(request(1));
            var sending = threads.submit(executor::runAll);
            await(markerEntered);
            set(response, "activeTime", 0L);
            var timeout = threads.submit(response::checkActiveTimeout);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            AtomicBoolean claimed = (AtomicBoolean) cancellation.get(response);
            while (!claimed.get() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(claimed.get());
            releaseMarker.countDown();
            sending.get(2, TimeUnit.SECONDS);
            timeout.get(2, TimeUnit.SECONDS);
            assertTrue(output.over);
            assertEquals(1, output.completions);
            assertEquals(0, output.errors);
        } finally {
            releaseMarker.countDown();
            executor.shutdownNow();
            threads.shutdownNow();
        }
    }

    @Test(timeout = 5000)
    public void testSlowBatchSendRefreshesInactivityAfterDelivery() throws Exception {
        var threads = Executors.newFixedThreadPool(2);
        var dataEntered = new CountDownLatch(1);
        var releaseData = new CountDownLatch(1);
        DeferredExecutor executor = new DeferredExecutor();
        Output output = new Output();
        StreamObserver<KvStream> delegate = output.streams();
        ScanBatchResponse response = new ScanBatchResponse(new StreamObserver<>() {
            @Override
            public void onNext(KvStream value) {
                if (!value.getOver()) {
                    dataEntered.countDown();
                    await(releaseData);
                }
                delegate.onNext(value);
            }

            @Override
            public void onError(Throwable failure) {
                delegate.onError(failure);
            }

            @Override
            public void onCompleted() {
                delegate.onCompleted();
            }
        }, wrapper(rows(1)), executor);
        Field activity = ScanBatchResponse.class.getDeclaredField("activeTime");
        activity.setAccessible(true);
        try {
            response.onNext(request(1));
            var sending = threads.submit(executor::runAll);
            await(dataEntered);
            activity.setLong(response, 0L);
            threads.submit(response::checkActiveTimeout).get(1, TimeUnit.SECONDS);
            releaseData.countDown();
            sending.get(2, TimeUnit.SECONDS);
            assertTrue(activity.getLong(response) > 0);
            response.checkActiveTimeout();
            assertEquals(1, output.rows);
            assertTrue(output.over);
            assertEquals(0, output.errors);
            assertEquals(0, output.completions);
        } finally {
            releaseData.countDown();
            response.onCompleted();
            executor.shutdownNow();
            threads.shutdownNow();
        }
        assertEquals(1, output.completions);
    }

    @Test(timeout = 5000)
    public void testInactivityRechecksNewActivityBeforeClosing() throws Exception {
        var thread = Executors.newSingleThreadExecutor();
        DeferredExecutor executor = new DeferredExecutor();
        Output output = new Output();
        ScanBatchResponse response = new ScanBatchResponse(output.streams(), mock(HgStoreWrapperEx.class),
                                                           executor);
        Field stateLock = ScanBatchResponse.class.getDeclaredField("stateLock");
        stateLock.setAccessible(true);
        var checking = new AtomicReference<Thread>();
        var started = new CountDownLatch(1);
        try {
            Future<?> check;
            synchronized (stateLock.get(response)) {
                set(response, "activeTime", 0L);
                check = thread.submit(() -> {
                    checking.set(Thread.currentThread());
                    started.countDown();
                    response.checkActiveTimeout();
                });
                await(started);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (checking.get().getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertEquals(Thread.State.BLOCKED, checking.get().getState());
                set(response, "activeTime", System.currentTimeMillis());
            }
            check.get(2, TimeUnit.SECONDS);
            assertEquals(0, output.completions);
            assertEquals(0, output.errors);
        } finally {
            response.onCompleted();
            executor.shutdownNow();
            thread.shutdownNow();
        }
    }

    @Test(timeout = 5000)
    public void testExplicitAndTransportCancellationWinBeforeFinalDelivery() throws Exception {
        for (boolean encoded : new boolean[]{false, true}) {
            for (boolean transport : new boolean[]{false, true}) {
                DeferredExecutor executor = new DeferredExecutor();
                Output output = new Output();
                AtomicReference<StreamObserver<ScanStreamBatchReq>> request = new AtomicReference<>();
                AtomicInteger checks = new AtomicInteger();
                ScanIterator source = rows(2);
                when(source.hasNext()).thenAnswer(ignored -> {
                    if (checks.getAndIncrement() == 0) {
                        if (transport) {
                            request.get().onError(Status.CANCELLED.asRuntimeException());
                        } else {
                            request.get().onNext(ScanStreamBatchReq.newBuilder().setCancelRequest(
                                    ScanCancelRequest.getDefaultInstance()).build());
                        }
                    }
                    return false;
                });
                StreamObserver<ScanStreamBatchReq> input;
                if (encoded) {
                    ScanBatchResponse response = new ScanBatchResponse(output.streams(), mock(HgStoreWrapperEx.class),
                                                                       executor);
                    set(response, "iterator", source);
                    set(response, "limit", Long.MAX_VALUE);
                    set(response, "queryReceived", true);
                    input = response;
                } else {
                    input = input(false, output, wrapper(source), executor);
                    input.onNext(request(1));
                }
                request.set(input);
                try {
                    input.onCompleted();
                    executor.runAll();
                    assertEquals(0, output.rows);
                    assertFalse(output.over);
                    assertEquals(0, output.completions);
                    assertEquals(1, output.errors);
                    assertEquals(Status.Code.CANCELLED, Status.fromThrowable(output.error).getCode());
                    input.onCompleted();
                    input.onError(Status.CANCELLED.asRuntimeException());
                    verify(source).close();
                    assertEquals(1, output.errors);
                } finally {
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test(timeout = 5000)
    public void testClientEarlyCloseSendsCancelButNormalFinishOnlyHalfCloses() throws Exception {
        List<ScanStreamBatchReq.QueryCase> commands = new ArrayList<>();
        AtomicInteger completions = new AtomicInteger();
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).directExecutor().addService(
                new HgStoreStreamGrpc.HgStoreStreamImplBase() {
                    @Override
                    public StreamObserver<ScanStreamBatchReq> scanBatch2(StreamObserver<KvStream> output) {
                        return new StreamObserver<ScanStreamBatchReq>() {
                            @Override
                            public void onNext(ScanStreamBatchReq value) {
                                commands.add(value.getQueryCase());
                            }

                            @Override
                            public void onError(Throwable error) {
                                throw new AssertionError(error);
                            }

                            @Override
                            public void onCompleted() {
                                completions.incrementAndGet();
                                output.onCompleted();
                            }
                        };
                    }
                }).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            KvBatchScanner early = new KvBatchScanner(HgStoreStreamGrpc.newStub(channel), "g", HgScanQuery.tableOf("t"),
                                                      mock(KvBatchScannerMerger.class));
            early.close();
            early.close();
            assertEquals(java.util.Arrays.asList(ScanStreamBatchReq.QueryCase.QUERY_REQUEST,
                                               ScanStreamBatchReq.QueryCase.CANCEL_REQUEST), commands);
            assertEquals(1, completions.get());
            commands.clear();
            KvBatchScanner normal = new KvBatchScanner(HgStoreStreamGrpc.newStub(channel), "g", HgScanQuery.tableOf("t"),
                                                       mock(KvBatchScannerMerger.class));
            normal.dataComplete();
            assertEquals(Collections.singletonList(ScanStreamBatchReq.QueryCase.QUERY_REQUEST), commands);
            assertEquals(2, completions.get());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test(timeout = 5000)
    public void testMergedEncodedScanReportsChildErrorAndCancelsOtherStream() throws Exception {
        for (ScanOrderType order : List.of(ScanOrderType.ORDER_NONE, ScanOrderType.ORDER_STRICT)) {
            try (MergedScanFixture scan = new MergedScanFixture(order)) {
                scan.offerRow(0, 1, (byte) 42);
                if (order == ScanOrderType.ORDER_STRICT) {
                    scan.offerRow(1, 2, (byte) 43);
                }
                assertTrue(scan.merger.hasNext());
                try (HgKvIterator<HgKvEntry> batch = scan.merger.next()) {
                    assertTrue(batch.hasNext());
                    assertEquals((byte) 42, batch.next().key()[0]);
                    scan.outputs.get(1).onError(
                            Status.UNAVAILABLE.withDescription("Child stream failed").asRuntimeException());
                    HgStoreClientException failure;
                    if (order == ScanOrderType.ORDER_STRICT) {
                        failure = assertThrows(HgStoreClientException.class, batch::hasNext);
                    } else {
                        failure = assertThrows(HgStoreClientException.class, scan.merger::hasNext);
                    }
                    assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(failure).getCode());
                    assertEquals("Child stream failed", Status.fromThrowable(failure).getDescription());
                    scan.awaitCancellation(1);
                    assertThrows(HgStoreClientException.class, scan.merger::hasNext);
                }
            }
        }
    }

    @Test(timeout = 5000)
    public void testMergedEncodedScanKeepsNormalCompletion() throws Exception {
        for (ScanOrderType order : List.of(ScanOrderType.ORDER_NONE, ScanOrderType.ORDER_STRICT)) {
            try (MergedScanFixture scan = new MergedScanFixture(order)) {
                scan.offerRow(0, 1, (byte) 42);
                scan.outputs.forEach(output -> {
                    output.onNext(KvStream.newBuilder().setOver(true).build());
                    output.onCompleted();
                });
                int rows = 0;
                while (scan.merger.hasNext()) {
                    try (HgKvIterator<HgKvEntry> batch = scan.merger.next()) {
                        while (batch.hasNext()) {
                            assertEquals((byte) 42, batch.next().key()[0]);
                            rows++;
                        }
                    }
                }
                assertEquals(1, rows);
                assertEquals(0, scan.cancellations.get());
            }
        }
    }

    @Test(timeout = 5000)
    public void testStrictMergerDoesNotRecreateRetiredScannerQueues() throws Exception {
        try (MergedScanFixture scan = new MergedScanFixture(ScanOrderType.ORDER_STRICT)) {
            Field field = scan.merger.getClass().getDeclaredField("scannerQueues");
            field.setAccessible(true);
            Map<?, ?> queues = (Map<?, ?>) field.get(scan.merger);
            List<?> scanners = new ArrayList<>(queues.keySet());
            assertEquals(2, scanners.size());
            scan.outputs.forEach(output -> {
                output.onNext(KvStream.newBuilder().setOver(true).build());
                output.onCompleted();
            });
            assertTrue(scan.merger.hasNext());
            try (HgKvIterator<HgKvEntry> batch = scan.merger.next()) {
                assertFalse(batch.hasNext());
            }
            assertTrue(queues.isEmpty());
            for (Object scanner : scanners) {
                ((KvBatchScanner) scanner).dataComplete();
            }
            assertTrue(queues.isEmpty());
            assertFalse(scan.merger.hasNext());
        }
    }

    @Test(timeout = 5000)
    public void testMergedEncodedScanReportsFailureBeforeFirstBatch() throws Exception {
        ManagedChannel channel = InProcessChannelBuilder.forName(InProcessServerBuilder.generateName())
                                                        .directExecutor().build();
        channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        HgScanQuery query = HgScanQuery.tableOf("t");
        try (KvBatchScannerMerger merger = (KvBatchScannerMerger) KvBatchScanner.ofMerger(
                query, (request, result) -> {
                    KvBatchScanner.scan(HgStoreStreamGrpc.newStub(channel), "g", request, result);
                    return true;
                })) {
            HgStoreClientException failure = assertThrows(HgStoreClientException.class, merger::hasNext);
            assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(failure).getCode());
            assertEquals(0, merger.getScannerCount());
        }
    }

    @Test(timeout = 5000)
    public void testMergedEncodedScanRejectsCompletionWithoutEndMarker() throws Exception {
        for (ScanOrderType order : List.of(ScanOrderType.ORDER_NONE, ScanOrderType.ORDER_STRICT)) {
            try (MergedScanFixture scan = new MergedScanFixture(order)) {
                scan.outputs.get(1).onCompleted();
                HgStoreClientException failure = assertThrows(HgStoreClientException.class, scan.merger::hasNext);
                assertEquals(Status.Code.DATA_LOSS, Status.fromThrowable(failure).getCode());
                scan.awaitCancellation(1);
            }
        }
    }

    @Test(timeout = 5000)
    public void testChildFailureCancelsSiblingBeforeNextConsumerRead() throws Exception {
        try (MergedScanFixture scan = new MergedScanFixture(ScanOrderType.ORDER_NONE)) {
            scan.outputs.get(1).onError(Status.UNAVAILABLE.asRuntimeException());
            scan.awaitCancellation(1);
            assertThrows(HgStoreClientException.class, scan.merger::hasNext);
        }
    }

    @Test(timeout = 5000)
    public void testConsumerFailureWaitsForScheduledStreamCleanup() throws Exception {
        var thread = Executors.newSingleThreadExecutor();
        var cancelEntered = new CountDownLatch(1);
        var releaseCancel = new CountDownLatch(1);
        try (MergedScanFixture scan = new MergedScanFixture(ScanOrderType.ORDER_NONE)) {
            scan.onCancel.set(() -> {
                cancelEntered.countDown();
                await(releaseCancel);
            });
            try {
                scan.outputs.get(1).onError(Status.UNAVAILABLE.asRuntimeException());
                await(cancelEntered);
                var consuming = new CountDownLatch(1);
                var read = thread.submit(() -> {
                    consuming.countDown();
                    return assertThrows(HgStoreClientException.class, scan.merger::hasNext);
                });
                await(consuming);
                assertThrows(TimeoutException.class, () -> read.get(150, TimeUnit.MILLISECONDS));
                releaseCancel.countDown();
                assertEquals(Status.Code.UNAVAILABLE,
                             Status.fromThrowable(read.get(2, TimeUnit.SECONDS)).getCode());
                scan.awaitCancellation(1);
            } finally {
                releaseCancel.countDown();
            }
        } finally {
            thread.shutdownNow();
        }
    }

    @Test(timeout = 5000)
    public void testReceiptRetryCanDeliverDataBeforeClientTimeout() throws Exception {
        Field waitCount = KvBatchScannerMerger.class.getDeclaredField("maxWaitCount");
        waitCount.setAccessible(true);
        int original = waitCount.getInt(null);
        var delivery = Executors.newSingleThreadScheduledExecutor();
        try (MergedScanFixture scan = new MergedScanFixture(ScanOrderType.ORDER_NONE)) {
            waitCount.setInt(null, 0);
            scan.onReceipt.set(() -> delivery.schedule(() -> scan.offerRow(0, 1, (byte) 42),
                                                       50, TimeUnit.MILLISECONDS));
            assertTrue(scan.merger.hasNext());
            try (HgKvIterator<HgKvEntry> batch = scan.merger.next()) {
                assertTrue(batch.hasNext());
                assertEquals((byte) 42, batch.next().key()[0]);
            }
        } finally {
            delivery.shutdownNow();
            waitCount.setInt(null, original);
        }
    }

    @Test(timeout = 10000)
    public void testMergedEncodedScanReportsClientWaitTimeout() throws Exception {
        Field waitCount = KvBatchScannerMerger.class.getDeclaredField("maxWaitCount");
        waitCount.setAccessible(true);
        int original = waitCount.getInt(null);
        try {
            waitCount.setInt(null, 1);
            for (ScanOrderType order : List.of(ScanOrderType.ORDER_NONE, ScanOrderType.ORDER_STRICT)) {
                try (MergedScanFixture scan = new MergedScanFixture(order)) {
                    HgStoreClientException failure;
                    if (order == ScanOrderType.ORDER_STRICT) {
                        assertTrue(scan.merger.hasNext());
                        try (HgKvIterator<HgKvEntry> batch = scan.merger.next()) {
                            failure = assertThrows(HgStoreClientException.class, batch::hasNext);
                        }
                    } else {
                        failure = assertThrows(HgStoreClientException.class, scan.merger::hasNext);
                    }
                    assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(failure).getCode());
                    scan.awaitCancellation(2);
                }
            }
        } finally {
            waitCount.setInt(null, original);
        }
    }

    @Test(timeout = 5000)
    public void testEncodedScanWaitFailuresDoNotSendSuccessfulEnd() throws Exception {
        for (boolean interrupt : new boolean[]{true, false}) {
            DeferredExecutor scanners = new DeferredExecutor();
            DeferredExecutor sender = new DeferredExecutor();
            Output output = new Output();
            ScanQueryRequest query = ScanQueryRequest.newBuilder()
                                                     .setOrderType(ScanOrderType.ORDER_STRICT).build();
            ParallelScanIterator iterator = ParallelScanIterator.of(
                    () -> new KVPair<>(null, null), () -> Long.MAX_VALUE, query, scanners);
            try {
                BlockingQueue<?> pending = mock(BlockingQueue.class);
                when(pending.poll(100, TimeUnit.MILLISECONDS))
                        .thenAnswer(ignored -> {
                            if (interrupt) {
                                throw new InterruptedException();
                            }
                            return null;
                        });
                set(iterator, "queue", pending);
                ScanBatchResponse response = new ScanBatchResponse(
                        output.streams(), mock(HgStoreWrapperEx.class), sender);
                set(response, "iterator", iterator);
                set(response, "limit", Long.MAX_VALUE);
                set(response, "queryReceived", true);
                response.onCompleted();
                sender.runAll();
                assertEquals(0, output.rows);
                assertFalse(output.over);
                assertEquals(0, output.completions);
                assertEquals(1, output.errors);
                assertEquals(interrupt ? Status.Code.CANCELLED : Status.Code.DEADLINE_EXCEEDED,
                             Status.fromThrowable(output.error).getCode());
                assertEquals(interrupt, Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
                iterator.close();
                sender.shutdownNow();
                scanners.shutdownNow();
            }
        }
    }

    @Test(timeout = 5000)
    public void testEncodedScanReportsLiveProducerInterrupt() throws Exception {
        for (ScanOrderType order : List.of(ScanOrderType.ORDER_NONE, ScanOrderType.ORDER_WITHIN_VERTEX)) {
            DeferredExecutor scanners = new DeferredExecutor();
            ScanIterator source = rows(1);
            AtomicInteger supplied = new AtomicInteger();
            ScanQueryRequest query = ScanQueryRequest.newBuilder().setOrderType(order).build();
            try (ParallelScanIterator iterator = ParallelScanIterator.of(
                    () -> new KVPair<>(null, supplied.getAndIncrement() == 0 ? source : null),
                    () -> Long.MAX_VALUE, query, scanners)) {
                BlockingQueue<?> pending = mock(BlockingQueue.class);
                when(pending.offer(any(), anyLong(), any(TimeUnit.class)))
                        .thenThrow(InterruptedException.class);
                set(iterator, "queue", pending);
                try {
                    scanners.runAll();
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
                RuntimeException failure = assertThrows(RuntimeException.class, iterator::hasNext);
                assertEquals(Status.Code.CANCELLED, Status.fromThrowable(failure).getCode());
                verify(source).close();
            } finally {
                scanners.shutdownNow();
            }
        }
    }

    private static final class MergedScanFixture implements AutoCloseable {

        private final Server server;
        private final ManagedChannel channel;
        private final KvBatchScannerMerger merger;
        private final ScanOrderType order;
        private final List<StreamObserver<KvStream>> outputs = new ArrayList<>();
        private final AtomicInteger cancellations = new AtomicInteger();
        private final AtomicReference<Runnable> onCancel = new AtomicReference<>();
        private final AtomicReference<Runnable> onReceipt = new AtomicReference<>();

        MergedScanFixture(ScanOrderType order) throws Exception {
            this.order = order;
            String name = InProcessServerBuilder.generateName();
            this.server = InProcessServerBuilder.forName(name).directExecutor().addService(
                    new HgStoreStreamGrpc.HgStoreStreamImplBase() {
                        @Override
                        public StreamObserver<ScanStreamBatchReq> scanBatch2(StreamObserver<KvStream> output) {
                            return new StreamObserver<>() {
                                @Override
                                public void onNext(ScanStreamBatchReq request) {
                                    if (request.hasQueryRequest()) {
                                        outputs.add(output);
                                    } else if (request.hasCancelRequest()) {
                                        Runnable cancel = onCancel.getAndSet(null);
                                        if (cancel != null) {
                                            cancel.run();
                                        }
                                        cancellations.incrementAndGet();
                                    } else if (request.hasReceiptRequest()) {
                                        Runnable receipt = onReceipt.getAndSet(null);
                                        if (receipt != null) {
                                            receipt.run();
                                        }
                                    }
                                }

                                @Override
                                public void onError(Throwable error) {
                                }

                                @Override
                                public void onCompleted() {
                                    output.onCompleted();
                                }
                            };
                        }
                    }).build().start();
            this.channel = InProcessChannelBuilder.forName(name).directExecutor().build();
            HgStoreStreamGrpc.HgStoreStreamStub stub = HgStoreStreamGrpc.newStub(this.channel);
            HgScanQuery query = HgScanQuery.ScanBuilder.tableOf("t").setOrderType(order).build();
            this.merger = (KvBatchScannerMerger) KvBatchScanner.ofMerger(query, (request, result) -> {
                KvBatchScanner.scan(stub, "healthy", request, result);
                KvBatchScanner.scan(stub, "second", request, result);
                return true;
            });
            assertEquals(2, this.outputs.size());
        }

        void offerRow(int stream, int serialNumber, byte key) {
            KVByteBuffer buffer = new KVByteBuffer(ByteBuffer.allocate(32));
            if (this.order == ScanOrderType.ORDER_STRICT) {
                buffer.putInt(serialNumber);
            }
            buffer.put(new byte[]{key});
            buffer.put(new byte[]{7});
            this.outputs.get(stream).onNext(KvStream.newBuilder().setSeqNo(1)
                                                    .setStream(buffer.flip().getBuffer()).build());
        }

        void awaitCancellation(int expected) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while ((this.cancellations.get() < expected || this.merger.getScannerCount() != 0) &&
                   System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(expected, this.cancellations.get());
            assertEquals(0, this.merger.getScannerCount());
        }

        @Override
        public void close() throws InterruptedException {
            this.merger.close();
            this.channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            this.server.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(2, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static StreamObserver<ScanStreamBatchReq> input(boolean encoded, Output output,
                                                            HgStoreWrapperEx wrapper, DeferredExecutor executor) {
        return encoded ? new ScanBatchResponse(output.streams(), wrapper, executor) :
               ScanBatchResponse3.of(output.pages(), wrapper, executor);
    }

    private static ScanStreamBatchReq request(int pageSize) {
        return ScanStreamBatchReq.newBuilder().setHeader(Header.newBuilder().setGraph("g"))
                .setQueryRequest(ScanQueryRequest.newBuilder().setMethod(ScanMethod.ALL).setTable("t")
                    .setLimit(Long.MAX_VALUE).setPerKeyMax(Long.MAX_VALUE).setPageSize(pageSize)).build();
    }

    private static HgStoreWrapperEx wrapper(ScanIterator source) {
        HgStoreWrapperEx wrapper = mock(HgStoreWrapperEx.class);
        when(wrapper.scanAll(anyString(), anyString(), any(byte[].class))).thenReturn(source);
        return wrapper;
    }

    private static ScanIterator rows(int size) {
        ScanIterator source = mock(ScanIterator.class);
        AtomicInteger read = new AtomicInteger();
        when(source.hasNext()).thenAnswer(ignored -> read.get() < size);
        when(source.next()).thenAnswer(ignored -> {
            read.incrementAndGet();
            return RocksDBSession.BackendColumn.of(new byte[4], new byte[4]);
        });
        when(source.position()).thenReturn(new byte[4]);
        return source;
    }

    private static ScanIterator batches(int size) {
        ScanIterator source = mock(ScanIterator.class);
        AtomicInteger read = new AtomicInteger();
        when(source.hasNext()).thenAnswer(ignored -> read.get() < size);
        when(source.next()).thenAnswer(ignored -> {
            read.incrementAndGet();
            return Collections.singletonList(ParallelScanIterator.KV.of(
                    RocksDBSession.BackendColumn.of(new byte[4], new byte[4])));
        });
        return source;
    }

    private static void set(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static final class DeferredExecutor extends ThreadPoolExecutor {

        private final Queue<Runnable> tasks = new ArrayDeque<>();

        DeferredExecutor() {
            super(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            this.tasks.add(task);
        }

        void runAll() {
            Runnable task;
            while ((task = this.tasks.poll()) != null) {
                task.run();
            }
        }
    }

    private static final class Output {

        int rows;
        int completions;
        int errors;
        boolean over;
        Throwable error;

        StreamObserver<KvPageRes> pages() {
            return new StreamObserver<KvPageRes>() {
                @Override
                public void onNext(KvPageRes value) {
                    rows += value.getDataCount();
                    over |= value.getOver();
                }

                @Override
                public void onError(Throwable failure) {
                    error = failure;
                    errors++;
                }

                @Override
                public void onCompleted() {
                    completions++;
                }
            };
        }

        StreamObserver<KvStream> streams() {
            return new StreamObserver<KvStream>() {
                @Override
                public void onNext(KvStream value) {
                    over |= value.getOver();
                    if (value.getStream() != null) {
                        KVByteBuffer buffer = new KVByteBuffer(value.getStream().duplicate());
                        while (buffer.hasRemaining()) {
                            buffer.getBytes();
                            buffer.getBytes();
                            rows++;
                        }
                    }
                }

                @Override
                public void onError(Throwable failure) {
                    error = failure;
                    errors++;
                }

                @Override
                public void onCompleted() {
                    completions++;
                }
            };
        }
    }
}
