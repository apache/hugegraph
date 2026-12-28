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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgScanQuery;
import org.apache.hugegraph.store.client.HgStoreNode;
import org.apache.hugegraph.store.client.HgStoreNodeManager;
import org.apache.hugegraph.store.client.HgStoreNodeNotifier;
import org.apache.hugegraph.store.client.HgStoreNodeSession;
import org.apache.hugegraph.store.client.type.HgNodeStatus;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.constant.GrpcTrailers;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc.HgStoreStreamBlockingStub;
import org.junit.Test;

import io.grpc.Channel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

public class NotifyingExecutorTest {

    @Test
    public void testRaftPendingKeepsRoutes() {
        Metadata trailers = new Metadata();
        trailers.put(Metadata.Key.of(GrpcTrailers.RAFT_PENDING,
                                     Metadata.ASCII_STRING_MARSHALLER), "true");
        assertEquals(List.of(), noticesAfter(Status.DEADLINE_EXCEEDED.asRuntimeException(trailers)));
    }

    @Test
    public void testSilentStoreDropsRoutes() {
        // The client gave up by itself, so the Store may be gone
        assertEquals(List.of(HgNodeStatus.NOT_WORK),
                     noticesAfter(Status.DEADLINE_EXCEEDED.asRuntimeException()));
    }

    @Test
    public void testNotReadablePartitionDropsRoutesButKeepsNode() {
        assertEquals(List.of(HgNodeStatus.UNKNOWN),
                     noticesAfter(Status.FAILED_PRECONDITION.asRuntimeException()));
    }

    @Test
    public void testNotReadableOneShotScansDropRoutes() {
        HgOwnerKey key = HgOwnerKey.of("owner".getBytes(), "key".getBytes());
        for (Status status : List.of(Status.FAILED_PRECONDITION, Status.INVALID_ARGUMENT)) {
            Channel channel = mock(Channel.class, call -> {
                throw status.asRuntimeException();
            });
            HgStoreStreamBlockingStub stub = HgStoreStreamGrpc.newBlockingStub(channel);
            List<HgNodeStatus> expected = status == Status.FAILED_PRECONDITION ?
                                          List.of(HgNodeStatus.UNKNOWN) : List.of();
            assertEquals(expected, noticesAfter(StatusRuntimeException.class, session ->
                    KvOneShotScanner.scanPrefix(session, stub, "table", key, 1, null).hasNext()));
            assertEquals(expected, noticesAfter(StatusRuntimeException.class, session ->
                    KvBatchOneShotScanner.scan(session, stub, HgScanQuery.prefixOf(
                            "table", List.of(key))).hasNext()));
        }
    }

    private static List<HgNodeStatus> noticesAfter(StatusRuntimeException failure) {
        return noticesAfter(HgStoreClientException.class, session ->
                new NotifyingExecutor("graph", HgStoreNodeManager.getInstance(), session)
                        .invoke(() -> {
                            throw failure;
                        }, response -> true));
    }

    private static List<HgNodeStatus> noticesAfter(Class<? extends Throwable> error,
                                                   Consumer<HgStoreNodeSession> read) {
        HgStoreNode node = mock(HgStoreNode.class);
        HgStoreNodeSession session = mock(HgStoreNodeSession.class);
        when(node.getNodeId()).thenReturn(1L);
        when(session.getStoreNode()).thenReturn(node);
        when(session.getGraphName()).thenReturn("graph");
        List<HgNodeStatus> notices = new ArrayList<>();
        HgStoreNodeManager manager = HgStoreNodeManager.getInstance();
        HgStoreNodeNotifier origin = manager.getNodeNotifier();
        manager.setNodeNotifier((graph, notice) -> {
            notices.add(notice.getNodeStatus());
            return 0;
        });
        try {
            assertThrows(error, () -> read.accept(session));
        } finally {
            manager.setNodeNotifier(origin != null ? origin : (graph, notice) -> 0);
        }
        return notices;
    }
}
