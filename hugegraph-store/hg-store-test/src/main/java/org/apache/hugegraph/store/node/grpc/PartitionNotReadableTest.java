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
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.grpc.common.Header;
import org.apache.hugegraph.store.grpc.common.Key;
import org.apache.hugegraph.store.grpc.common.ScanMethod;
import org.apache.hugegraph.store.grpc.common.Tk;
import org.apache.hugegraph.store.grpc.session.BatchGetReq;
import org.apache.hugegraph.store.grpc.session.GetReq;
import org.apache.hugegraph.store.grpc.session.HgStoreSessionGrpc;
import org.apache.hugegraph.store.grpc.session.HgStoreSessionGrpc.HgStoreSessionBlockingStub;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc.HgStoreStreamBlockingStub;
import org.apache.hugegraph.store.grpc.stream.HgStoreStreamGrpc.HgStoreStreamStub;
import org.apache.hugegraph.store.grpc.stream.ScanCondition;
import org.apache.hugegraph.store.grpc.stream.ScanQueryRequest;
import org.apache.hugegraph.store.grpc.stream.ScanStreamBatchReq;
import org.apache.hugegraph.store.grpc.stream.ScanStreamReq;
import org.apache.hugegraph.store.node.AppConfig;
import org.apache.hugegraph.store.util.HgStoreException;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import com.google.protobuf.ByteString;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

/**
 * A client has to get an error, not an empty answer, if the store can't read the partition now.
 */
public class PartitionNotReadableTest {

    private static final Header HEADER = Header.newBuilder().setGraph("g").build();
    private static final ByteString KEY = ByteString.copyFromUtf8("key");

    private ThreadPoolExecutor scans;
    private Server server;
    private ManagedChannel channel;

    @Before
    public void startServer() throws Exception {
        BusinessHandler handler = mock(BusinessHandler.class, call -> {
            throw new HgStoreException(HgStoreException.EC_PARTITION_NOT_READABLE, "not readable");
        });
        HgStoreWrapperEx wrapper = new HgStoreWrapperEx(handler);
        this.scans = (ThreadPoolExecutor) Executors.newFixedThreadPool(2);
        HgStoreSessionImpl session = new HgStoreSessionImpl();
        Whitebox.setInternalState(session, "wrapper", wrapper);
        HgStoreStreamImpl stream = new HgStoreStreamImpl();
        Whitebox.setInternalState(stream, "wrapper", wrapper);
        Whitebox.setInternalState(stream, "executor", this.scans);
        AppConfig config = mock(AppConfig.class);
        when(config.getServerWaitTime()).thenReturn(5);
        Whitebox.setInternalState(stream, "appConfig", config);

        String name = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(name).addService(session).addService(stream)
                                            .build().start();
        this.channel = InProcessChannelBuilder.forName(name).build();
    }

    @After
    public void stopServer() throws InterruptedException {
        this.channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        this.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        this.scans.shutdownNow();
    }

    @Test(timeout = 20000)
    public void testReadsByKey() {
        HgStoreSessionBlockingStub stub = HgStoreSessionGrpc.newBlockingStub(this.channel);
        assertNotReadable(() -> stub.get2(
                GetReq.newBuilder().setHeader(HEADER)
                      .setTk(Tk.newBuilder().setTable("t").setKey(KEY).setCode(1)).build()));
        assertNotReadable(() -> stub.batchGet2(
                BatchGetReq.newBuilder().setHeader(HEADER).setTable("t")
                           .addKey(Key.newBuilder().setKey(KEY).setCode(1)).build()));
    }

    @Test(timeout = 20000)
    public void testOneShotScans() {
        HgStoreStreamBlockingStub stub = HgStoreStreamGrpc.newBlockingStub(this.channel);
        for (ScanMethod method : new ScanMethod[]{ScanMethod.PREFIX, ScanMethod.RANGE}) {
            assertNotReadable(() -> stub.scanOneShot(scan(method)));
        }
        assertNotReadable(() -> stub.scanBatchOneShot(batchScan()));
    }

    @Test(timeout = 20000)
    public void testStreamingScans() {
        HgStoreStreamStub stub = HgStoreStreamGrpc.newStub(this.channel);
        for (ScanMethod method : new ScanMethod[]{ScanMethod.PREFIX, ScanMethod.RANGE}) {
            assertNotReadable(() -> stream(stub::scan, scan(method)));
        }
        assertNotReadable(() -> stream(stub::scanBatch, batchScan()));
        assertNotReadable(() -> stream(stub::scanBatch2, batchScan()));
    }

    private static ScanStreamReq scan(ScanMethod method) {
        return ScanStreamReq.newBuilder().setHeader(HEADER).setTable("t").setMethod(method)
                            .setCode(1).setPrefix(KEY).setStart(KEY).setEnd(KEY).setLimit(10)
                            .setPageSize(10).build();
    }

    private static ScanStreamBatchReq batchScan() {
        ScanCondition condition = ScanCondition.newBuilder().setCode(1).setPrefix(KEY).build();
        ScanQueryRequest query = ScanQueryRequest.newBuilder().setTable("t")
                                                 .setMethod(ScanMethod.PREFIX)
                                                 .addCondition(condition).setLimit(10)
                                                 .setPerKeyLimit(10).setPerKeyMax(10)
                                                 .setPageSize(10).build();
        return ScanStreamBatchReq.newBuilder().setHeader(HEADER).setQueryRequest(query).build();
    }

    /**
     * Send the request and wait for the end of the answer.
     */
    private static <Q, R> void stream(Function<StreamObserver<R>, StreamObserver<Q>> method,
                                      Q request) throws Throwable {
        CompletableFuture<Void> ended = new CompletableFuture<>();
        StreamObserver<Q> requests = method.apply(new StreamObserver<R>() {
            @Override
            public void onNext(R answer) {
                // Only the end counts
            }

            @Override
            public void onError(Throwable failure) {
                ended.completeExceptionally(failure);
            }

            @Override
            public void onCompleted() {
                ended.complete(null);
            }
        });
        requests.onNext(request);
        try {
            ended.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw e.getCause();
        }
    }

    private static void assertNotReadable(ThrowingRunnable read) {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class, read);
        assertEquals(e.getStatus().toString(), Status.Code.FAILED_PRECONDITION,
                     e.getStatus().getCode());
    }
}
