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

import static org.apache.hugegraph.store.node.grpc.ScanUtil.getParallelIterator;

import java.util.List;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.buffer.ByteBufferAllocator;
import org.apache.hugegraph.store.buffer.KVByteBuffer;
import org.apache.hugegraph.store.grpc.stream.KvStream;
import org.apache.hugegraph.store.grpc.stream.ScanQueryRequest;
import org.apache.hugegraph.store.grpc.stream.ScanStreamBatchReq;
import org.apache.hugegraph.store.node.util.HgGrpc;
import org.apache.hugegraph.store.node.util.PropertyUtil;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;

/**
 * Batch query processor, batch query data, stream back data.
 * 1. Server-side streaming data to the client
 * 2. The client returns the batch number to the server after consuming each batch of data.
 * 3. The server decides how much data to send based on the batch number, ensuring the
 * uninterrupted transmission of data,
 */
@Slf4j
public class ScanBatchResponse implements StreamObserver<ScanStreamBatchReq> {

    static ByteBufferAllocator bfAllocator =
            new ByteBufferAllocator(ParallelScanIterator.maxBodySize * 3 / 2, 1000);
    static ByteBufferAllocator alloc =
            new ByteBufferAllocator(ParallelScanIterator.maxBodySize * 3 / 2, 1000);
    private final int maxInFlightCount = PropertyUtil.getInt("app.scan.stream.inflight", 16);
    private final StreamObserver<KvStream> sender;
    // unit: second
    private final int activeTimeout = PropertyUtil.getInt("app.scan.stream.timeout", 60);
    private final HgStoreWrapperEx wrapper;
    private final ThreadPoolExecutor executor;
    private final Object stateLock = new Object();
    private final Lock iteratorLock = new ReentrantLock();
    // Currently traversing iterator
    private volatile ScanIterator iterator;
    // Next send sequence number
    private volatile int seqNo;
    // Client consumed sequence number
    private volatile int clientSeqNo;
    // Number of entries sent
    private volatile long count;
    // Client requests the maximum number of entries to return
    private volatile long limit;
    private ScanQueryRequest query;
    // Last read data time
    private volatile long activeTime;
    private volatile State state;
    private volatile boolean endSent;
    private boolean sendingBatch;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final ScanLifecycle lifecycle;
    private boolean iteratorClosed;
    private volatile boolean inputCompleted;
    private boolean queryReceived;

    public ScanBatchResponse(StreamObserver<KvStream> response, HgStoreWrapperEx wrapper,
                             ThreadPoolExecutor executor) {
        this(response, wrapper, executor, new ScanLifecycle());
    }

    ScanBatchResponse(StreamObserver<KvStream> response, HgStoreWrapperEx wrapper,
                      ThreadPoolExecutor executor, ScanLifecycle lifecycle) {
        this.lifecycle = lifecycle;
        this.sender = lifecycle.response(response);
        this.wrapper = wrapper;
        this.executor = executor;
        this.iterator = null;
        this.seqNo = 1;
        this.state = State.IDLE;
        this.activeTime = System.currentTimeMillis();
    }

    /**
     * Receive messages sent by the client
     * Server starts a new thread to process messages, does not block the network.
     *
     * @param request
     */
    @Override
    public void onNext(ScanStreamBatchReq request) {
        if (this.cancelled.get()) {
            return;
        }
        switch (request.getQueryCase()) {
            case QUERY_REQUEST: // query conditions
                synchronized (this.stateLock) {
                    this.queryReceived = true;
                }
                submit(() -> {
                    startQuery(request.getHeader().getGraph(), request.getQueryRequest());
                });
                break;
            case RECEIPT_REQUEST:   // Message asynchronous response
                this.clientSeqNo = request.getReceiptRequest().getTimes();
                if (seqNo - clientSeqNo < maxInFlightCount) {
                    boolean send = false;
                    boolean done;
                    synchronized (stateLock) {
                        done = state == State.DONE;
                        if (state == State.IDLE) {
                            state = State.DOING;
                            send = true;
                        }
                    }
                    if (send) {
                        submit(this::sendEntries);
                    } else if (done) {
                        sendNoDataEntries();
                    }
                }
                break;
            case CANCEL_REQUEST: // close stream
                this.lifecycle.tryCancel();
                closeQuery(Status.CANCELLED.withDescription("Batch scan cancelled").asRuntimeException());
                break;
            default:
                closeQuery(HgGrpc.toErr("Unsupported sub-request: [ " + request + " ]"));
        }
    }

    @Override
    public void onError(Throwable t) {
        log.error("onError ", t);
        this.lifecycle.tryCancel();
        closeQuery(t);
    }

    @Override
    public void onCompleted() {
        boolean finish;
        boolean resume = false;
        synchronized (this.stateLock) {
            this.inputCompleted = true;
            finish = !this.queryReceived || this.state == State.DONE;
            if (!finish && this.state == State.IDLE && this.iterator != null) {
                this.state = State.DOING;
                resume = true;
            }
        }
        if (finish) {
            closeQuery();
        } else if (resume) {
            submit(this::sendEntries);
        }
    }

    /**
     * Generate iterator
     *
     * @param request
     */
    private void submit(Runnable task) {
        if (this.cancelled.get()) {
            return;
        }
        try {
            this.lifecycle.execute(this.executor, task);
        } catch (io.grpc.StatusRuntimeException e) {
            closeQuery(e);
        }
    }

    private void startQuery(String graphName, ScanQueryRequest request) {
        this.iteratorLock.lock();
        try {
            if (this.cancelled.get() || this.query != null) {
                return;
            }
            this.query = request;
            this.limit = request.getLimit();
            this.count = 0;
            this.iterator = getParallelIterator(graphName, request, this.wrapper, executor, this.lifecycle);
            if (this.cancelled.get()) {
                closeIter();
                return;
            }
            synchronized (stateLock) {
                if (state != State.IDLE) {
                    return;
                }
                state = State.DOING;
            }
            submit(this::sendEntries);
        } catch (RuntimeException e) {
            closeQuery(e);
            log.warn("Failed to start scan", e);
        } finally {
            this.iteratorLock.unlock();
        }
    }

    /**
     * Generate iterator
     */
    private void closeQuery() {
        closeQuery(null);
    }

    private void closeQuery(Throwable error) {
        closeQuery(error, false);
    }

    private void closeQuery(Throwable error, boolean inactive) {
        if (error instanceof java.util.concurrent.RejectedExecutionException) {
            error = ScanLifecycle.rejected(this.executor, error);
        }
        if (!this.claimClose(inactive)) {
            return;
        }
        setStateDone();
        ScanIterator current = this.iterator;
        if (current instanceof ParallelScanIterator parallelIterator) {
            parallelIterator.requestStop();
        }
        try {
            closeIter();
            if (inactive && !this.endSent) {
                error = Status.DEADLINE_EXCEEDED.withDescription("Batch scan stream inactive")
                                               .asRuntimeException();
            }
            if (this.lifecycle.cleanupFailure() != null) {
                error = Status.INTERNAL.withDescription("Failed to close batch scan iterator")
                                       .withCause(this.lifecycle.cleanupFailure()).asRuntimeException();
            }
            if (error == null) {
                this.sender.onCompleted();
            } else {
                this.sender.onError(error);
            }
        } catch (RuntimeException | Error e) {
            log.error("Failed to terminate batch scan response", e);
        } finally {
            int active = ScanBatchResponseFactory.getInstance().removeStreamObserver(this);
            log.info("ScanBatchResponse closeQuery, active count is {}", active);
        }
    }

    private void closeIter() {
        this.iteratorLock.lock();
        try {
            if (this.iterator != null && !this.iteratorClosed) {
                this.iteratorClosed = true;
                if (this.lifecycle.close(this.iterator)) {
                    this.iterator = null;
                }
            }
        } finally {
            this.iteratorLock.unlock();
        }
    }

    /**
     * Send data
     */
    private void sendEntries() {
        if (state == State.DONE || iterator == null) {
            setStateIdle();
            return;
        }
        iteratorLock.lock();
        try {
            if (state == State.DONE || iterator == null) {
                setStateIdle();
                return;
            }
            KvStream.Builder dataBuilder = KvStream.newBuilder().setVersion(1);
            while (state != State.DONE && this.count < limit && iterator.hasNext()
                   && (seqNo - clientSeqNo < maxInFlightCount)) {
                if (this.cancelled.get()) {
                    return;
                }
                KVByteBuffer buffer = new KVByteBuffer(alloc.get());
                List<ParallelScanIterator.KV> dataList = iterator.next();
                dataList.forEach(kv -> {
                    kv.write(buffer);
                    this.count++;
                });
                dataBuilder.setStream(buffer.flip().getBuffer());
                dataBuilder.setSeqNo(seqNo++);
                dataBuilder.complete(e -> alloc.release(buffer.getBuffer()));
                synchronized (this.stateLock) {
                    if (this.cancelled.get()) {
                        alloc.release(buffer.getBuffer());
                        return;
                    }
                    this.sendingBatch = true;
                }
                try {
                    this.sender.onNext(dataBuilder.build());
                } finally {
                    synchronized (this.stateLock) {
                        this.activeTime = System.currentTimeMillis();
                        this.sendingBatch = false;
                    }
                }
            }
            if (this.cancelled.get()) {
                return;
            }
            if (this.count >= limit || !iterator.hasNext()) {
                closeIter();
                if (this.lifecycle.cleanupFailure() != null) {
                    closeQuery(this.lifecycle.cleanupFailure());
                    return;
                }
                this.sender.onNext(KvStream.newBuilder().setOver(true).build());
                this.endSent = true;
                setStateDone();
                if (this.inputCompleted) {
                    closeQuery();
                }
            } else {
                boolean halfClosed;
                synchronized (this.stateLock) {
                    halfClosed = this.inputCompleted;
                    if (!halfClosed && this.state != State.DONE) {
                        this.state = State.IDLE;
                    }
                }
                if (halfClosed) {
                    closeQuery(Status.FAILED_PRECONDITION
                                     .withDescription("Batch scan half-closed before sufficient receipts")
                                     .asRuntimeException());
                }
            }
        } catch (Throwable e) {
            if (this.state != State.DONE) {
                log.error(" send data exception: ", e);
                closeQuery(e);
            }
        } finally {
            iteratorLock.unlock();
        }
    }

    private void sendNoDataEntries() {
        this.iteratorLock.lock();
        try {
            if (!this.cancelled.get()) {
                this.sender.onNext(KvStream.newBuilder().setOver(true).build());
            }
        } finally {
            this.iteratorLock.unlock();
        }
    }

    private State setStateDone() {
        synchronized (this.stateLock) {
            this.state = State.DONE;
        }
        return state;
    }

    private State setStateIdle() {
        synchronized (this.stateLock) {
            if (this.state != State.DONE) {
                this.state = State.IDLE;
            }
        }
        return state;
    }

    /**
     * Check for activity, if the client does not request data for a certain period of time, it
     * is considered inactive, close the connection to release resources.
     */
    public void checkActiveTimeout() {
        if (this.inactivityExpired()) {
            closeQuery(null, true);
        }
    }

    private boolean inactivityExpired() {
        return System.currentTimeMillis() - this.activeTime > activeTimeout * 1000L;
    }

    private boolean claimClose(boolean inactive) {
        if (!inactive) {
            return this.cancelled.compareAndSet(false, true);
        }
        synchronized (this.stateLock) {
            return !this.sendingBatch && this.inactivityExpired() &&
                   this.cancelled.compareAndSet(false, true);
        }
    }

    /**
     * Task Status
     */
    private enum State {
        IDLE,
        DOING,
        DONE,
        ERROR
    }
}
