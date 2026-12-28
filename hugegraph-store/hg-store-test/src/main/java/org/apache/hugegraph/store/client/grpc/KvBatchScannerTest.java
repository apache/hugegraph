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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgScanQuery;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.Test;

import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;

public class KvBatchScannerTest {

    private static final HgOwnerKey KEY = HgOwnerKey.of(1, "key".getBytes());

    private final List<Stream> streams = new ArrayList<>();

    @Test(timeout = 20000)
    public void testErrorArrivesWhileTheReaderLooksForRows() {
        KvBatchScannerMerger scan = this.scan(1);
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
        KvBatchScannerMerger scan = this.scan(2);
        this.streams.get(1).fail();
        assertFails(scan);
        assertTrue("the other stream is still open", this.streams.get(0).ended);
        assertEquals(0, scan.getScannerCount());
    }

    private KvBatchScannerMerger scan(int stores) {
        Channel channel = mock(Channel.class);
        when(channel.newCall(any(), any())).thenAnswer(call -> {
            this.streams.add(new Stream());
            return this.streams.get(this.streams.size() - 1);
        });
        return (KvBatchScannerMerger) KvBatchScanner.ofMerger(
                HgScanQuery.prefixOf("table", List.of(KEY)), (query, merger) -> {
                    for (int i = 0; i < stores; i++) {
                        KvBatchScanner.scan(HgStoreStreamGrpc.newStub(channel), "graph", query, merger);
                    }
                    return true;
                });
    }

    private static void assertFails(KvBatchScannerMerger scan) {
        HgStoreClientException e = assertThrows(HgStoreClientException.class, () -> {
            while (scan.hasNext()) {
                scan.next().hasNext();
            }
        });
        assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(e).getCode());
    }

    /**
     * A stream that sends no rows and fails when the test wants it.
     */
    private static class Stream extends ClientCall<Object, Object> {

        private Listener<Object> listener;
        private boolean ended;

        void fail() {
            if (!this.ended) {
                this.ended = true;
                this.listener.onClose(Status.FAILED_PRECONDITION, new Metadata());
            }
        }

        @Override
        public void start(Listener<Object> listener, Metadata headers) {
            this.listener = listener;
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
