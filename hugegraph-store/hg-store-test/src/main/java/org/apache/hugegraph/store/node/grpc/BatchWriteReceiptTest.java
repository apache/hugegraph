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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.constant.GrpcTrailers;
import org.apache.hugegraph.store.grpc.common.Header;
import org.apache.hugegraph.store.grpc.common.Key;
import org.apache.hugegraph.store.grpc.common.OpType;
import org.apache.hugegraph.store.grpc.common.ResCode;
import org.apache.hugegraph.store.grpc.common.ResStatus;
import org.apache.hugegraph.store.grpc.session.BatchEntry;
import org.apache.hugegraph.store.grpc.session.BatchReq;
import org.apache.hugegraph.store.grpc.session.BatchWriteReq;
import org.apache.hugegraph.store.grpc.session.CleanReq;
import org.apache.hugegraph.store.grpc.session.FeedbackRes;
import org.apache.hugegraph.store.grpc.session.GraphReq;
import org.apache.hugegraph.store.grpc.session.HgStoreSessionGrpc;
import org.apache.hugegraph.store.grpc.session.PartitionFaultResponse;
import org.apache.hugegraph.store.grpc.session.PartitionFaultType;
import org.apache.hugegraph.store.grpc.session.TableReq;
import org.apache.hugegraph.store.meta.GraphManager;
import org.apache.hugegraph.store.node.AppConfig;
import org.apache.hugegraph.store.node.util.HgGrpc;
import org.apache.hugegraph.store.pd.PdProvider;
import org.apache.hugegraph.store.raft.RaftClosure;
import org.apache.hugegraph.store.util.HgRaftError;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.error.RaftError;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

public class BatchWriteReceiptTest {

    private static final String GRAPH = "receipt-test";
    private static final Header HEADER = Header.newBuilder().setGraph(GRAPH).build();
    private static final int FIRST = 31;
    private static final int SECOND = 64;

    private final Map<Integer, RaftClosure> callbacks = new ConcurrentHashMap<>();
    private HgStoreNodeService store;
    private AppConfig.Raft raft;
    private Server server;
    private ManagedChannel channel;
    private HgStoreSessionGrpc.HgStoreSessionBlockingStub client;

    @Before
    public void setup() throws Exception {
        this.store = mock(HgStoreNodeService.class);
        when(this.store.getGraphLeaderPartitionIds(GRAPH)).thenReturn(List.of(FIRST, SECOND));
        PdProvider pd = mock(PdProvider.class);
        when(pd.getGraphManager()).thenReturn(mock(GraphManager.class));
        // Use the key code as the partition id
        when(pd.getPartitionByCode(anyString(), anyInt())).thenAnswer(
                call -> Metapb.Partition.newBuilder().setId(call.getArgument(1)).build());

        AppConfig config = new AppConfig();
        this.raft = config.new Raft();
        this.raft.setRpcTimeOut(0);
        config.setRaft(this.raft);

        HgStoreSessionImpl service = new HgStoreSessionImpl();
        setField(service, "appConfig", config);
        setField(service, "storeService", this.store);
        setField(service, "pdProvider", pd);

        String name = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(name).directExecutor()
                                            .addService(service).build().start();
        this.channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        this.client = HgStoreSessionGrpc.newBlockingStub(this.channel);
    }

    @After
    public void teardown() throws InterruptedException {
        this.channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        this.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test(timeout = 30_000)
    public void testTimeoutReportsUnknownOutcome() {
        this.raft.setRpcTimeOut(50);
        this.onRaftTask((partition, done) -> {
            if (partition == FIRST) {
                complete(done, HgGrpc.success());
            }
        });

        assertUnknownOutcome(this::batch);
        assertUnknownOutcome(() -> this.client.table(
                TableReq.newBuilder().setHeader(HEADER).build()));
        assertUnknownOutcome(() -> this.client.graph(
                GraphReq.newBuilder().setHeader(HEADER).build()));
        assertUnknownOutcome(() -> this.client.clean(
                CleanReq.newBuilder().setHeader(HEADER).setPartition(SECOND).build()));
    }

    @Test(timeout = 30_000)
    public void testBatchWithoutGraphNameWaitsForRaft() {
        this.onRaftTask((partition, done) -> {
        });

        assertUnknownOutcome(() -> this.batchOf(""));
    }

    @Test(timeout = 30_000)
    public void testFailureWithPendingPartitionReportsUnknownOutcome() {
        this.onRaftTask((partition, done) -> {
            if (partition == FIRST) {
                // JRaft and addRaftTask() both run the callback when the node shuts down
                done.run(new Status(RaftError.ENODESHUTDOWN, "Node is shutting down."));
                done.run(HgRaftError.UNKNOWN.toStatus());
            }
        });

        assertUnknownOutcome(this::batch);
    }

    @Test(timeout = 30_000)
    public void testRepeatedCallbackDoesNotStandInForAnotherPartition() {
        this.onRaftTask((partition, done) -> {
            if (partition == FIRST) {
                complete(done, HgGrpc.success());
                complete(done, HgGrpc.success());
            }
        });

        assertUnknownOutcome(this::batch);
    }

    @Test(timeout = 30_000)
    public void testLeaderHintIsKept() {
        this.onRaftTask((partition, done) -> {
            if (partition == FIRST) {
                complete(done, HgGrpc.success());
            } else {
                done.onLeaderChanged(SECOND, 19L);
                done.run(HgRaftError.NOT_LEADER.toStatus());
            }
        });

        FeedbackRes response = this.batch();
        assertEquals(ResCode.RES_CODE_FAIL, response.getStatus().getCode());
        PartitionFaultResponse fault = response.getPartitionFaultResponse();
        assertEquals(PartitionFaultType.PARTITION_FAULT_TYPE_NOT_LEADER, fault.getFaultType());
        assertEquals(1, fault.getPartitionLeadersCount());
        assertEquals(SECOND, fault.getPartitionLeaders(0).getPartitionId());
        assertEquals(19L, fault.getPartitionLeaders(0).getLeaderId());
    }

    @Test(timeout = 30_000)
    public void testDelayedOutcomeIsReturned() throws Exception {
        this.raft.setRpcTimeOut(10_000);
        for (ResStatus expected : List.of(HgGrpc.success(), HgGrpc.fail("apply failed"))) {
            CountDownLatch submitted = new CountDownLatch(2);
            this.onRaftTask((partition, done) -> submitted.countDown());
            ExecutorService worker = Executors.newSingleThreadExecutor();
            try {
                Future<FeedbackRes> response = worker.submit(this::batch);
                await(submitted);
                complete(this.callbacks.get(FIRST), HgGrpc.success());
                complete(this.callbacks.get(SECOND), expected);

                assertEquals(expected, response.get(5, TimeUnit.SECONDS).getStatus());
            } finally {
                worker.shutdownNow();
            }
        }
    }

    @Test(timeout = 30_000)
    public void testOutcomeIsRecordedBeforeWaiterIsReleased() throws Exception {
        BatchGrpcClosure<FeedbackRes> batch = new BatchGrpcClosure<>(1);
        RaftClosure callback = batch.newRaftClosure();
        CountDownLatch recording = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Status failure = new Status(HgRaftError.NOT_LOCAL.getNumber(), "not local") {
            @Override
            public boolean isOk() {
                // Hold the callback just before it records the failure
                recording.countDown();
                await(resume);
                return false;
            }
        };
        ExecutorService raftThread = Executors.newSingleThreadExecutor();
        try {
            Future<?> completion = raftThread.submit(() -> callback.run(failure));
            await(recording);
            RecordingObserver early = new RecordingObserver();
            batch.waitFinish(early, batch::selectError, 0);
            assertNull("the failure is not recorded yet", early.response);
            early.assertFailed(io.grpc.Status.Code.DEADLINE_EXCEEDED);

            resume.countDown();
            completion.get(5, TimeUnit.SECONDS);
            RecordingObserver late = new RecordingObserver();
            batch.waitFinish(late, batch::selectError, 0);
            assertEquals(ResCode.RES_CODE_FAIL, late.response.getStatus().getCode());
            assertEquals(1, late.completed);
        } finally {
            resume.countDown();
            raftThread.shutdownNow();
        }
    }

    @Test(timeout = 30_000)
    public void testInterruptReportsUnknownOutcome() {
        BatchGrpcClosure<FeedbackRes> batch = new BatchGrpcClosure<>(1);
        RecordingObserver observer = new RecordingObserver();
        Thread.currentThread().interrupt();
        try {
            batch.waitFinish(observer, batch::selectError, 10_000);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertNull(observer.response);
        observer.assertFailed(io.grpc.Status.Code.CANCELLED);
    }

    private FeedbackRes batch() {
        return this.batchOf(GRAPH);
    }

    private FeedbackRes batchOf(String graph) {
        BatchWriteReq.Builder writes = BatchWriteReq.newBuilder();
        for (int code : new int[]{FIRST, SECOND}) {
            writes.addEntry(BatchEntry.newBuilder().setOpType(OpType.OP_TYPE_PUT)
                                      .setStartKey(Key.newBuilder().setCode(code)));
        }
        return this.client.batch(BatchReq.newBuilder()
                                         .setHeader(Header.newBuilder().setGraph(graph))
                                         .setWriteReq(writes).build());
    }

    private void onRaftTask(BiConsumer<Integer, RaftClosure> action) {
        doAnswer(call -> {
            int partition = call.getArgument(2);
            RaftClosure done = call.getArgument(4);
            this.callbacks.put(partition, done);
            action.accept(partition, done);
            return null;
        }).when(this.store).addRaftTask(anyByte(), anyString(), anyInt(), any(), any());
    }

    private static void complete(RaftClosure done, ResStatus status) {
        GrpcClosure.setResult(done, FeedbackRes.newBuilder().setStatus(status).build());
        done.run(Status.OK());
    }

    private static void assertUnknownOutcome(ThrowingRunnable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(io.grpc.Status.Code.DEADLINE_EXCEEDED, error.getStatus().getCode());
        assertTrue(error.getStatus().getDescription().contains("outcome is unknown"));
        assertTrue(error.getTrailers().containsKey(Metadata.Key.of(
                GrpcTrailers.RAFT_PENDING, Metadata.ASCII_STRING_MARSHALLER)));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static final class RecordingObserver implements StreamObserver<FeedbackRes> {

        private FeedbackRes response;
        private Throwable error;
        private int completed;

        @Override
        public void onNext(FeedbackRes value) {
            this.response = value;
        }

        @Override
        public void onError(Throwable failure) {
            this.error = failure;
        }

        @Override
        public void onCompleted() {
            this.completed++;
        }

        private void assertFailed(io.grpc.Status.Code code) {
            assertNotNull(this.error);
            assertEquals(code, io.grpc.Status.fromThrowable(this.error).getCode());
            assertEquals("onCompleted() must not follow onError()", 0, this.completed);
        }
    }
}
