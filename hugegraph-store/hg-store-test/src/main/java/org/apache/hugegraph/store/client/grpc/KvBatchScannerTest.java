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

package org.apache.hugegraph.store.client.grpc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgScanQuery;
import org.apache.hugegraph.store.buffer.KVByteBuffer;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.grpc.common.ScanOrderType;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc;
import org.apache.hugegraph.store.grpc.stream.KvStream;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.Test;

import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;

public class KvBatchScannerTest {

    private static final HgOwnerKey KEY = HgOwnerKey.of(1, "key".getBytes());

    private final List<Stream> streams = new ArrayList<>();
    private final List<KvBatchScanner> scanners = new ArrayList<>();
    private final List<Throwable> handled = new ArrayList<>();
    private int refusedStreams; // So many fail while they are opened

    @Test(timeout = 20000)
    public void testErrorArrivesWhileTheReaderLooksForRows() {
        KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_NONE, 1);
        Whitebox.setInternalState(scan, "queue", new LinkedBlockingQueue<Object>() {

            @Override
            public int size() {
                int size = super.size();
                // The reader saw this size, then the stream fails, then it looks at the streams
                streams.get(0).fail();
                return size;
            }
        });
        assertFails(scan);
    }

    @Test(timeout = 20000)
    public void testOneOfTwoStreamsFails() {
        KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_NONE, 2);
        this.streams.get(1).fail();
        assertFails(scan);
        this.assertClosed(scan);
    }

    @Test(timeout = 20000)
    public void testOrderedReaderWaitsForASilentStream() {
        KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_STRICT, 2);
        Stream silent = this.firstStreamOfTheReader(scan);
        this.failWhenTheReaderWaits(this.streams.get(silent == this.streams.get(0) ? 1 : 0));
        assertFails(scan);
        this.assertClosed(scan);
    }

    @Test(timeout = 20000)
    public void testOrderedReaderWaitsForTheNextRowOfASilentStream() {
        KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_STRICT, 2);
        this.streams.get(0).send(1);
        this.streams.get(1).send(2);
        // Row 1 is read, then the reader looks for more rows with this number in the same stream
        this.failWhenTheReaderWaits(this.streams.get(1));
        assertFails(scan);
        this.assertClosed(scan);
    }

    @Test(timeout = 20000)
    public void testOrderedSilentStreamIsOpenedAfterTheError() {
        this.refusedStreams = 1;
        KvBatchScannerMerger scan;
        do {
            this.streams.clear();
            this.scanners.clear();
            this.handled.clear();
            scan = this.scan(ScanOrderType.ORDER_STRICT, 2);
        } while (this.firstStreamOfTheReader(scan) == this.streams.get(0));
        assertFails(scan);
        this.assertClosed(scan);
    }

    @Test(timeout = 20000)
    public void testOrderedStreamsAreAllRefusedWhileTheyAreOpened() {
        this.refusedStreams = 2;
        KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_STRICT, 2);
        assertFails(scan);
        this.assertClosed(scan);
    }

    @Test(timeout = 20000)
    public void testStreamsThatFailTogetherGiveOneError() {
        for (int i = 0; i < 1000; i++) {
            KvBatchScannerMerger scan = this.scan(ScanOrderType.ORDER_STRICT, 2);
            assertTrue(scan.hasNext());
            HgKvIterator<HgKvEntry> rows = scan.next();
            AtomicInteger ready = new AtomicInteger();
            CompletableFuture<Void> other = CompletableFuture.runAsync(
                    () -> failTogether(scan, ready, Status.UNAVAILABLE));
            failTogether(scan, ready, Status.FAILED_PRECONDITION);
            other.join();

            // The reader may wait for any of these queues
            Queue<Supplier<?>> errors = Whitebox.getInternalState(scan, "queue");
            List<Supplier<?>> queued = new ArrayList<>(errors);
            Map<?, ?> queues = Whitebox.getInternalState(scan, "scannerQueues");
            for (Object queue : queues.values()) {
                errors = Whitebox.getInternalState(queue, "queue");
                queued.addAll(errors);
            }
            assertEquals(6, queued.size());

            Throwable cause = assertThrows(HgStoreClientException.class, rows::hasNext).getCause();
            for (Supplier<?> error : queued) {
                assertSame(cause, assertThrows(HgStoreClientException.class,
                                               error::get).getCause());
            }
        }
    }

    private static void failTogether(KvBatchScannerMerger scan, AtomicInteger ready,
                                     Status status) {
        Throwable error = status.asRuntimeException();
        ready.incrementAndGet();
        while (ready.get() < 2) {
            Thread.onSpinWait();
        }
        scan.fail(error);
    }

    /**
     * The merger asks its streams in the order of a hash map.
     */
    private Stream firstStreamOfTheReader(KvBatchScannerMerger scan) {
        Map<KvBatchScanner, ?> queues = Whitebox.getInternalState(scan, "scannerQueues");
        return this.streams.get(this.scanners.indexOf(queues.keySet().iterator().next()));
    }

    private void failWhenTheReaderWaits(Stream stream) {
        Thread reader = Thread.currentThread();
        Thread store = new Thread(() -> {
            while (reader.getState() != Thread.State.TIMED_WAITING) {
                Thread.yield();
            }
            stream.fail();
        });
        store.setDaemon(true);
        store.start();
    }

    private void assertClosed(KvBatchScannerMerger scan) {
        for (Stream stream : this.streams) {
            assertTrue("a stream is still open", stream.ended);
        }
        assertEquals(0, scan.getScannerCount());
        // This is where the client looks up the leaders again
        assertEquals(Math.max(1, this.refusedStreams), this.handled.size());
    }

    private KvBatchScannerMerger scan(ScanOrderType order, int stores) {
        Channel channel = mock(Channel.class);
        when(channel.newCall(any(), any())).thenAnswer(call -> {
            Stream stream = new Stream(this.streams.size() < this.refusedStreams);
            this.streams.add(stream);
            return stream;
        });
        return (KvBatchScannerMerger) KvBatchScanner.ofMerger(
                HgScanQuery.prefixOf("table", List.of(KEY), order), (query, merger) -> {
                    for (int i = 0; i < stores; i++) {
                        this.scanners.add(new KvBatchScanner(HgStoreStreamGrpc.newStub(channel),
                                                             "graph", query, merger,
                                                             this.handled::add));
                    }
                    return true;
                });
    }

    private static void assertFails(KvBatchScannerMerger scan) {
        HgStoreClientException e = assertThrows(HgStoreClientException.class, () -> {
            while (scan.hasNext()) {
                HgKvIterator<HgKvEntry> rows = scan.next();
                while (rows.hasNext()) {
                    rows.next();
                }
            }
        });
        assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(e).getCode());
    }

    /**
     * A stream that sends rows and fails only when the test wants it.
     */
    private static class Stream extends ClientCall<Object, Object> {

        private final boolean refused;
        private Listener<Object> listener;
        private volatile boolean ended;

        Stream(boolean refused) {
            this.refused = refused;
        }

        void send(int number) {
            KVByteBuffer row = new KVByteBuffer(64);
            row.putInt(number);
            row.put(KEY.getKey());
            row.put(KEY.getKey());
            this.listener.onMessage(KvStream.newBuilder().setSeqNo(1)
                                            .setStream(row.flip().getBuffer()).build());
        }

        void fail() {
            if (!this.ended) {
                this.ended = true;
                this.listener.onClose(Status.FAILED_PRECONDITION, new Metadata());
            }
        }

        @Override
        public void start(Listener<Object> listener, Metadata headers) {
            this.listener = listener;
            if (this.refused) {
                this.fail();
            }
        }

        @Override
        public void halfClose() {
            this.ended = true;
        }

        @Override
        public void cancel(String message, Throwable cause) {
            this.ended = true;
        }

        @Override
        public void request(int messages) {
        }

        @Override
        public void sendMessage(Object message) {
        }
    }
}
