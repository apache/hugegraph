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

package org.apache.hugegraph.pd.client;

import java.io.Closeable;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.grpc.kv.K;
import org.apache.hugegraph.pd.grpc.kv.KResponse;
import org.apache.hugegraph.pd.grpc.kv.Kv;
import org.apache.hugegraph.pd.grpc.kv.KvResponse;
import org.apache.hugegraph.pd.grpc.kv.KvServiceGrpc;
import org.apache.hugegraph.pd.grpc.kv.LockRequest;
import org.apache.hugegraph.pd.grpc.kv.LockResponse;
import org.apache.hugegraph.pd.grpc.kv.ScanPrefixResponse;
import org.apache.hugegraph.pd.grpc.kv.TTLRequest;
import org.apache.hugegraph.pd.grpc.kv.TTLResponse;
import org.apache.hugegraph.pd.grpc.kv.TxnRequest;
import org.apache.hugegraph.pd.grpc.kv.TxnResponse;
import org.apache.hugegraph.pd.grpc.kv.WatchEvent;
import org.apache.hugegraph.pd.grpc.kv.WatchKv;
import org.apache.hugegraph.pd.grpc.kv.WatchRequest;
import org.apache.hugegraph.pd.grpc.kv.WatchResponse;
import org.apache.hugegraph.pd.grpc.kv.WatchState;
import org.apache.hugegraph.pd.grpc.kv.WatchType;

import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractBlockingStub;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class KvClient<T extends WatchResponse> extends AbstractClient implements Closeable {

    private static final long RECONNECT_DELAY_MS = 1000L;
    private static final long WATCH_START_TIMEOUT_MS = 5000L;
    private static final int RECONNECT_WORKER_THREADS = 4;
    private static final Set<Status.Code> NON_RETRYABLE_WATCH_ERRORS =
            Set.of(Status.Code.INVALID_ARGUMENT,
                   Status.Code.NOT_FOUND,
                   Status.Code.ALREADY_EXISTS,
                   Status.Code.PERMISSION_DENIED,
                   Status.Code.FAILED_PRECONDITION,
                   Status.Code.OUT_OF_RANGE,
                   Status.Code.UNIMPLEMENTED,
                   Status.Code.DATA_LOSS,
                   Status.Code.UNAUTHENTICATED);

    private final AtomicLong lockClientId = new AtomicLong(0);
    private final Semaphore lockSemaphore = new Semaphore(1);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<WatchSubscription> subscriptions = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService reconnectScheduler;
    private final Executor reconnectExecutor;

    public KvClient(PDConfig pdConfig) {
        this(pdConfig, newReconnectScheduler(), newReconnectExecutor());
    }

    private static ScheduledExecutorService newReconnectScheduler() {
        return Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "pd-kv-watch-reconnect");
            thread.setDaemon(true);
            return thread;
        });
    }

    private static ExecutorService newReconnectExecutor() {
        AtomicLong threadId = new AtomicLong();
        return Executors.newFixedThreadPool(RECONNECT_WORKER_THREADS, runnable -> {
            Thread thread = new Thread(runnable,
                                       "pd-kv-watch-worker-" + threadId.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    KvClient(PDConfig pdConfig, ScheduledExecutorService reconnectScheduler) {
        this(pdConfig, reconnectScheduler, Runnable::run);
    }

    KvClient(PDConfig pdConfig, ScheduledExecutorService reconnectScheduler,
             Executor reconnectExecutor) {
        super(pdConfig);
        this.reconnectScheduler = reconnectScheduler;
        this.reconnectExecutor = reconnectExecutor;
    }

    @Override
    protected AbstractStub createStub() {
        return KvServiceGrpc.newStub(channel);
    }

    @Override
    protected AbstractBlockingStub createBlockingStub() {
        return KvServiceGrpc.newBlockingStub(channel);
    }

    @Override
    protected long asyncStubResetTimeoutMillis() {
        return Math.max(1L, Math.min(config.getGrpcTimeOut(), WATCH_START_TIMEOUT_MS));
    }

    @Override
    protected boolean isShutdown() {
        return closed.get();
    }

    public KvResponse put(String key, String value) throws PDException {
        Kv kv = Kv.newBuilder().setKey(key).setValue(value).build();
        KvResponse response = blockingUnaryCall(KvServiceGrpc.getPutMethod(), kv);
        handleErrors(response.getHeader());
        return response;
    }

    public KResponse get(String key) throws PDException {
        K k = K.newBuilder().setKey(key).build();
        KResponse response = blockingUnaryCall(KvServiceGrpc.getGetMethod(), k);
        handleErrors(response.getHeader());
        return response;
    }

    public KvResponse delete(String key) throws PDException {
        K k = K.newBuilder().setKey(key).build();
        KvResponse response = blockingUnaryCall(KvServiceGrpc.getDeleteMethod(), k);
        handleErrors(response.getHeader());
        return response;
    }

    public KvResponse deletePrefix(String prefix) throws PDException {
        K k = K.newBuilder().setKey(prefix).build();
        KvResponse response = blockingUnaryCall(KvServiceGrpc.getDeletePrefixMethod(), k);
        handleErrors(response.getHeader());
        return response;
    }

    public ScanPrefixResponse scanPrefix(String prefix) throws PDException {
        K k = K.newBuilder().setKey(prefix).build();
        ScanPrefixResponse response = blockingUnaryCall(KvServiceGrpc.getScanPrefixMethod(), k);
        handleErrors(response.getHeader());
        return response;
    }

    public TTLResponse keepTTLAlive(String key) throws PDException {
        TTLRequest request = TTLRequest.newBuilder().setKey(key).build();
        TTLResponse response = blockingUnaryCall(KvServiceGrpc.getKeepTTLAliveMethod(), request);
        handleErrors(response.getHeader());
        return response;
    }

    public TTLResponse putTTL(String key, String value, long ttl) throws PDException {
        TTLRequest request =
                TTLRequest.newBuilder().setKey(key).setValue(value).setTtl(ttl).build();
        TTLResponse response = blockingUnaryCall(KvServiceGrpc.getPutTTLMethod(), request);
        handleErrors(response.getHeader());
        return response;
    }

    /**
     * Atomic multi-key write. A failed compare or a rejected record is not an error: check
     * succeeded on the response. The call is sent once: a TXN applied twice is not always
     * harmless, a guarded CREATE fails its compare the second time. Only a call whose
     * connection was refused, so never sent, goes once more to the leader found again. When
     * no response arrives, or the PD that took the TXN lost the leadership before answering,
     * it throws.
     *
     * @throws PDException with an unknown outcome: PD may have applied the TXN, except with
     *                     error type TXN_NOT_PROPOSED, which PD answers before it proposes a
     *                     request it rejects (invalid, or a PD peer without the txn opcode), so
     *                     nothing was applied. A call PD answered with a gRPC status carries
     *                     that status in its message and as its cause (UNIMPLEMENTED: a PD
     *                     from before this RPC rejected it before any apply; UNAVAILABLE,
     *                     DEADLINE_EXCEEDED: the call was lost)
     */
    public TxnResponse txn(TxnRequest request) throws PDException {
        TxnResponse response = blockingUnaryCallOnce(KvServiceGrpc.getTxnMethod(), request);
        if (response == null) {
            throw new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE,
                                  "No response to a txn from PD, pd.peers=" +
                                  config.getServerHost());
        }
        handleErrors(response.getHeader());
        return response;
    }

    private void onEvent(WatchResponse value, Consumer<T> consumer) {
        log.debug("receive message for {},event Count:{}", value, value.getEventsCount());
        if (value.getEventsCount() != 0) {
            try {
                consumer.accept((T) value);
            } catch (Exception e) {
                log.info(
                        "an error occurred while executing the client callback method, which " +
                        "should not " +
                        "have happened.Please check the callback method of the client", e);
            }
        }
    }

    private StreamObserver<WatchResponse> getObserver(WatchSubscription subscription) {
        return new StreamObserver<WatchResponse>() {
            @Override
            public void onNext(WatchResponse value) {
                FrameOrder order = acceptFrame(subscription, this, value.getState());
                if (order == FrameOrder.STALE) {
                    return;
                }
                if (order == FrameOrder.FIRST) {
                    /*
                     * Starting/Started confirms registration. Alive may arrive
                     * before PD has registered the watch key. Anything committed
                     * while the watch was down was never delivered: tell the
                     * subscriber before any later frame is handled.
                     */
                    notifyWatchStarted(subscription);
                }
                switch (value.getState()) {
                    case Starting:
                        boolean b = subscription.clientId.compareAndSet(0, value.getClientId());
                        if (b) {
                            log.info("set watch client id to :{}", value.getClientId());
                        }
                        break;
                    case Started:
                        onEvent(value, subscription.consumer);
                        break;
                    case Leader_Changed:
                        requestReconnect(subscription, this, true);
                        break;
                    case Alive:
                        // only for check client is alive, do nothing
                        break;
                    default:
                        break;
                }
            }

            @Override
            public void onError(Throwable t) {
                if (isRetryableWatchError(t)) {
                    requestReconnect(subscription, this, shouldRotateWatchTransport(t));
                } else {
                    stopWatch(subscription, this, t);
                }
            }

            @Override
            public void onCompleted() {
                requestReconnect(subscription, this, false);
            }
        };
    }

    public void listen(String key, Consumer<T> consumer) throws PDException {
        listen(key, consumer, throwable -> { }, false);
    }

    public void listen(String key, Consumer<T> consumer,
                       Consumer<Throwable> errorConsumer) throws PDException {
        listen(key, consumer, errorConsumer, false);
    }

    /**
     * Watch a key and get told each time the watch becomes live.
     *
     * @param startedCallback runs on the watch thread when the watch starts and
     *                        every time it starts again after a disconnect or a
     *                        PD leader change. Events committed while the watch
     *                        was down are not replayed, so a subscriber that
     *                        keeps state derived from them must rebuild it here.
     *                        It runs before any event of the new watch is
     *                        delivered and must not block.
     */
    public void listen(String key, Consumer<T> consumer,
                       Consumer<Throwable> errorConsumer,
                       Runnable startedCallback) throws PDException {
        Objects.requireNonNull(startedCallback, "startedCallback");
        listen(key, consumer, errorConsumer, startedCallback, false);
    }

    public void listenPrefix(String prefix, Consumer<T> consumer) throws PDException {
        listen(prefix, consumer, throwable -> { }, true);
    }

    public void listenPrefix(String prefix, Consumer<T> consumer,
                             Consumer<Throwable> errorConsumer) throws PDException {
        listen(prefix, consumer, errorConsumer, true);
    }

    private void listen(String key, Consumer<T> consumer,
                        Consumer<Throwable> errorConsumer,
                        boolean prefix) throws PDException {
        listen(key, consumer, errorConsumer, null, prefix);
    }

    private void listen(String key, Consumer<T> consumer,
                        Consumer<Throwable> errorConsumer,
                        Runnable startedCallback,
                        boolean prefix) throws PDException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(errorConsumer, "errorConsumer");
        WatchSubscription subscription =
                new WatchSubscription(key, consumer, errorConsumer,
                                      startedCallback, prefix);
        subscriptions.add(subscription);
        try {
            if (!startWatch(subscription)) {
                throw new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE,
                                      "KvClient is closed");
            }
        } catch (PDException e) {
            cleanupFailedStart(subscription);
            subscriptions.remove(subscription);
            throw e;
        } catch (RuntimeException e) {
            cleanupFailedStart(subscription);
            subscriptions.remove(subscription);
            throw e;
        }
    }

    private void cleanupFailedStart(WatchSubscription subscription) {
        synchronized (subscription) {
            subscription.observer.set(null);
            cancelStartTimeout(subscription);
        }
    }

    private boolean startWatch(WatchSubscription subscription) throws PDException {
        if (closed.get() || !subscriptions.contains(subscription)) {
            return false;
        }

        WatchRequest request = WatchRequest.newBuilder()
                                           .setClientId(subscription.clientId.get())
                                           .setKey(subscription.key)
                                           .build();
        StreamObserver<WatchResponse> observer = getObserver(subscription);
        try {
            synchronized (subscription) {
                if (closed.get() || !subscriptions.contains(subscription)) {
                    return false;
                }
                if (subscription.observer.get() != null) {
                    return true;
                }
                subscription.firstFrameReceived = false;
                subscription.watchStarted = false;
                subscription.attemptChannel = null;
                subscription.observer.set(observer);
            }
            if (subscription.prefix) {
                streamingCall(KvServiceGrpc.getWatchPrefixMethod(), request, observer, 1,
                              channel -> recordAttemptChannel(subscription, observer, channel));
            } else {
                streamingCall(KvServiceGrpc.getWatchMethod(), request, observer, 1,
                              channel -> recordAttemptChannel(subscription, observer, channel));
            }
            if (closed.get()) {
                cleanupFailedStart(subscription);
                super.close();
                return false;
            }
            scheduleStartTimeout(subscription, observer);
            return true;
        } catch (Exception e) {
            if (closed.get()) {
                cleanupFailedStart(subscription);
                super.close();
                return false;
            }
            if (e instanceof PDException failure) {
                throw failure;
            }
            throw new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE, e);
        }
    }

    private void recordAttemptChannel(WatchSubscription subscription,
                                      StreamObserver<WatchResponse> sourceObserver,
                                      Channel channel) {
        synchronized (subscription) {
            if (subscription.observer.get() == sourceObserver) {
                subscription.attemptChannel = channel;
            }
        }
    }

    private FrameOrder acceptFrame(WatchSubscription subscription,
                                   StreamObserver<WatchResponse> sourceObserver,
                                   WatchState state) {
        synchronized (subscription) {
            if (subscription.observer.get() != sourceObserver) {
                return FrameOrder.STALE;
            }
            // For registration-aware watches, Alive does not prove readiness.
            if (subscription.startedCallback == null ||
                state == WatchState.Starting || state == WatchState.Started) {
                subscription.firstFrameReceived = true;
                cancelStartTimeout(subscription);
            }
            if (!subscription.watchStarted &&
                (state == WatchState.Starting || state == WatchState.Started)) {
                subscription.watchStarted = true;
                return FrameOrder.FIRST;
            }
            return FrameOrder.LATER;
        }
    }

    private void notifyWatchStarted(WatchSubscription subscription) {
        Runnable callback = subscription.startedCallback;
        if (callback == null) {
            return;
        }
        try {
            callback.run();
        } catch (RuntimeException e) {
            log.warn("The watch-started callback for key {} failed", subscription.key, e);
        }
    }

    private void scheduleStartTimeout(WatchSubscription subscription,
                                      StreamObserver<WatchResponse> sourceObserver)
            throws PDException {
        ScheduledFuture<?> timeout;
        try {
            timeout = reconnectScheduler.schedule(
                    () -> onStartTimeout(subscription, sourceObserver),
                    WATCH_START_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            throw new PDException(Pdpb.ErrorType.PD_UNREACHABLE_VALUE,
                                  "Failed to schedule watch start timeout", e);
        }
        synchronized (subscription) {
            if (closed.get() || subscription.observer.get() != sourceObserver ||
                subscription.firstFrameReceived) {
                timeout.cancel(false);
                return;
            }
            ScheduledFuture<?> previous = subscription.startTimeout.getAndSet(timeout);
            if (previous != null) {
                previous.cancel(false);
            }
        }
    }

    private void onStartTimeout(WatchSubscription subscription,
                                StreamObserver<WatchResponse> sourceObserver) {
        synchronized (subscription) {
            if (subscription.observer.get() != sourceObserver ||
                subscription.firstFrameReceived) {
                return;
            }
        }
        log.warn("Watch for key {} did not become ready in {} ms",
                 subscription.key, WATCH_START_TIMEOUT_MS);
        requestReconnect(subscription, sourceObserver, true, true);
    }

    private void requestReconnect(WatchSubscription subscription,
                                  StreamObserver<WatchResponse> sourceObserver,
                                  boolean rotateTransport) {
        requestReconnect(subscription, sourceObserver, rotateTransport, false);
    }

    private void requestReconnect(WatchSubscription subscription,
                                  StreamObserver<WatchResponse> sourceObserver,
                                  boolean rotateTransport,
                                  boolean requireMissingFirstFrame) {
        synchronized (subscription) {
            if (closed.get() || subscription.observer.get() != sourceObserver ||
                (requireMissingFirstFrame && subscription.firstFrameReceived)) {
                return;
            }
            subscription.observer.set(null);
            cancelStartTimeout(subscription);
            subscription.clientId.set(0L);
            if (rotateTransport) {
                subscription.rotateTransport = true;
                subscription.reconnectChannel = subscription.attemptChannel;
            }
        }
        scheduleReconnect(subscription);
    }

    private void invalidateAttemptStub(Channel attemptChannel) {
        if (attemptChannel != null) {
            invalidateAsyncStub(attemptChannel);
        }
    }

    private void cancelStartTimeout(WatchSubscription subscription) {
        ScheduledFuture<?> timeout = subscription.startTimeout.getAndSet(null);
        if (timeout != null) {
            timeout.cancel(false);
        }
    }

    private static boolean isRetryableWatchError(Throwable throwable) {
        Status.Code code = Status.fromThrowable(throwable).getCode();
        return !NON_RETRYABLE_WATCH_ERRORS.contains(code);
    }

    private static boolean shouldRotateWatchTransport(Throwable throwable) {
        Throwable cause = throwable;
        while (cause != null) {
            Status.Code code = null;
            if (cause instanceof StatusException failure) {
                code = failure.getStatus().getCode();
            } else if (cause instanceof StatusRuntimeException failure) {
                code = failure.getStatus().getCode();
            }
            if (code != null) {
                return code == Status.Code.UNAVAILABLE || code == Status.Code.UNKNOWN;
            }
            cause = cause.getCause();
        }
        return false;
    }

    private void stopWatch(WatchSubscription subscription,
                           StreamObserver<WatchResponse> sourceObserver,
                           Throwable throwable) {
        synchronized (subscription) {
            if (subscription.observer.get() != sourceObserver) {
                return;
            }
            subscription.observer.set(null);
            cancelStartTimeout(subscription);
        }
        subscriptions.remove(subscription);
        log.error("Watch for key {} stopped after a non-retryable error: {}",
                  subscription.key, Status.fromThrowable(throwable), throwable);
        notifyWatchStopped(subscription, unwrapWatchError(throwable));
    }

    private static Throwable unwrapWatchError(Throwable throwable) {
        Throwable result = throwable;
        while (result instanceof PDException && result.getCause() != null) {
            result = result.getCause();
        }
        return result;
    }

    private void notifyWatchStopped(WatchSubscription subscription, Throwable throwable) {
        if (!subscription.terminated.compareAndSet(false, true)) {
            return;
        }
        try {
            subscription.errorConsumer.accept(throwable);
        } catch (RuntimeException e) {
            log.warn("Failed to report stopped watch for key {}", subscription.key, e);
        }
    }

    private void scheduleReconnect(WatchSubscription subscription) {
        if (closed.get() || !subscriptions.contains(subscription) ||
            !subscription.reconnectScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            reconnectScheduler.schedule(() -> submitReconnect(subscription),
                                        RECONNECT_DELAY_MS, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            subscription.reconnectScheduled.set(false);
            if (!closed.get()) {
                log.warn("Failed to schedule watch reconnect for key {}", subscription.key, e);
                subscriptions.remove(subscription);
                notifyWatchStopped(subscription, e);
            }
        }
    }

    private void submitReconnect(WatchSubscription subscription) {
        if (closed.get() || !subscriptions.contains(subscription)) {
            subscription.reconnectScheduled.set(false);
            return;
        }
        try {
            reconnectExecutor.execute(() -> reconnect(subscription));
        } catch (RuntimeException e) {
            subscription.reconnectScheduled.set(false);
            if (!closed.get()) {
                log.warn("Failed to execute watch reconnect for key {}", subscription.key, e);
                subscriptions.remove(subscription);
                notifyWatchStopped(subscription, e);
            }
        }
    }

    private void reconnect(WatchSubscription subscription) {
        subscription.reconnectScheduled.set(false);
        if (closed.get() || !subscriptions.contains(subscription)) {
            return;
        }
        try {
            Channel reconnectChannel = null;
            synchronized (subscription) {
                if (subscription.rotateTransport) {
                    reconnectChannel = subscription.reconnectChannel;
                    subscription.rotateTransport = false;
                    subscription.reconnectChannel = null;
                }
            }
            if (reconnectChannel != null) {
                invalidateAttemptStub(reconnectChannel);
            }
            if (!startWatch(subscription)) {
                scheduleReconnect(subscription);
            }
        } catch (RuntimeException | PDException e) {
            StreamObserver<WatchResponse> observer = subscription.observer.get();
            if (!isRetryableWatchError(e)) {
                log.error("Watch reconnect for key {} failed permanently",
                          subscription.key, e);
                if (observer != null) {
                    stopWatch(subscription, observer, e);
                } else {
                    subscriptions.remove(subscription);
                    notifyWatchStopped(subscription, unwrapWatchError(e));
                }
            } else if (observer != null) {
                log.warn("Failed to reconnect watch for key {}", subscription.key, e);
                requestReconnect(subscription, observer, shouldRotateWatchTransport(e));
            } else {
                log.warn("Failed to reconnect watch for key {}", subscription.key, e);
                scheduleReconnect(subscription);
            }
        }
    }

    private void acquire(AtomicLong clientId, Semaphore semaphore) throws PDException {
        if (clientId.get() == 0L) {
            try {
                semaphore.acquire();
                if (clientId.get() != 0L) {
                    semaphore.release();
                }
                log.info("wait for client starting....");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new PDException(Pdpb.ErrorType.UNKNOWN_VALUE,
                                      "Interrupted while waiting for lock client initialization", e);
            }
        }
    }

    private void release(Semaphore semaphore) {
        try {
            if (semaphore.availablePermits() == 0) {
                semaphore.release();
            }
        } catch (Exception e) {
            log.warn("release failed:", e);
        }
    }

    public List<String> getWatchList(T response) {
        List<String> values = new LinkedList<>();
        List<WatchEvent> eventsList = response.getEventsList();
        for (WatchEvent event : eventsList) {
            if (event.getType() != WatchType.Put) {
                return null;
            }
            String value = event.getCurrent().getValue();
            values.add(value);
        }
        return values;
    }

    public Map<String, String> getWatchMap(T response) {
        Map<String, String> values = new HashMap<>();
        List<WatchEvent> eventsList = response.getEventsList();
        for (WatchEvent event : eventsList) {
            if (event.getType() != WatchType.Put) {
                return null;
            }
            WatchKv current = event.getCurrent();
            String key = current.getKey();
            String value = current.getValue();
            values.put(key, value);
        }
        return values;
    }

    public LockResponse lock(String key, long ttl) throws PDException {
        acquire(lockClientId, lockSemaphore);
        LockResponse response;
        try {
            LockRequest k =
                    LockRequest.newBuilder().setKey(key).setClientId(lockClientId.get()).setTtl(ttl)
                               .build();
            response = blockingUnaryCall(KvServiceGrpc.getLockMethod(), k);
            handleErrors(response.getHeader());
            lockClientId.compareAndSet(0, response.getClientId());
        } catch (Exception e) {
            throw e;
        } finally {
            release(lockSemaphore);
        }
        return response;
    }

    public LockResponse lockWithoutReentrant(String key, long ttl) throws PDException {
        acquire(lockClientId, lockSemaphore);
        LockResponse response;
        try {
            LockRequest k =
                    LockRequest.newBuilder().setKey(key).setClientId(lockClientId.get()).setTtl(ttl)
                               .build();
            response = blockingUnaryCall(KvServiceGrpc.getLockWithoutReentrantMethod(), k);
            handleErrors(response.getHeader());
            lockClientId.compareAndSet(0, response.getClientId());
        } catch (Exception e) {
            throw e;
        } finally {
            release(lockSemaphore);
        }
        return response;
    }

    public LockResponse isLocked(String key) throws PDException {
        LockRequest k =
                LockRequest.newBuilder().setKey(key).setClientId(lockClientId.get()).build();
        LockResponse response = blockingUnaryCall(KvServiceGrpc.getIsLockedMethod(), k);
        handleErrors(response.getHeader());
        return response;
    }

    public LockResponse unlock(String key) throws PDException {
        assert lockClientId.get() != 0;
        LockRequest k =
                LockRequest.newBuilder().setKey(key).setClientId(lockClientId.get()).build();
        LockResponse response = blockingUnaryCall(KvServiceGrpc.getUnlockMethod(), k);
        handleErrors(response.getHeader());
        lockClientId.compareAndSet(0L, response.getClientId());
        assert lockClientId.get() == response.getClientId();
        return response;
    }

    public LockResponse keepAlive(String key) throws PDException {
        assert lockClientId.get() != 0;
        LockRequest k =
                LockRequest.newBuilder().setKey(key).setClientId(lockClientId.get()).build();
        LockResponse response = blockingUnaryCall(KvServiceGrpc.getKeepAliveMethod(), k);
        handleErrors(response.getHeader());
        lockClientId.compareAndSet(0L, response.getClientId());
        assert lockClientId.get() == response.getClientId();
        return response;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        reconnectScheduler.shutdownNow();
        if (reconnectExecutor instanceof ExecutorService executor) {
            executor.shutdownNow();
        }
        release(lockSemaphore);
        for (WatchSubscription subscription : subscriptions) {
            try {
                StreamObserver<WatchResponse> observer;
                synchronized (subscription) {
                    observer = subscription.observer.getAndSet(null);
                    cancelStartTimeout(subscription);
                }
                if (observer != null) {
                    observer.onCompleted();
                }
            } catch (Exception e) {
                log.warn("Failed to close watch for key {}", subscription.key, e);
            }
        }
        subscriptions.clear();
        super.close();
    }

    /** FIRST is the first frame confirming registration, not a heartbeat. */
    private enum FrameOrder {
        STALE,
        FIRST,
        LATER
    }

    private final class WatchSubscription {

        private final String key;
        private final Consumer<T> consumer;
        private final Consumer<Throwable> errorConsumer;
        private final Runnable startedCallback;
        private final boolean prefix;
        private final AtomicReference<StreamObserver<WatchResponse>> observer;
        private final AtomicBoolean reconnectScheduled;
        private final AtomicBoolean terminated;
        private final AtomicLong clientId;
        private final AtomicReference<ScheduledFuture<?>> startTimeout;
        private boolean firstFrameReceived;
        private boolean watchStarted;
        private Channel attemptChannel;
        private boolean rotateTransport;
        private Channel reconnectChannel;

        private WatchSubscription(String key, Consumer<T> consumer,
                                  Consumer<Throwable> errorConsumer,
                                  Runnable startedCallback,
                                  boolean prefix) {
            this.key = key;
            this.consumer = consumer;
            this.errorConsumer = errorConsumer;
            this.startedCallback = startedCallback;
            this.prefix = prefix;
            this.observer = new AtomicReference<>();
            this.reconnectScheduled = new AtomicBoolean(false);
            this.terminated = new AtomicBoolean(false);
            this.clientId = new AtomicLong(0L);
            this.startTimeout = new AtomicReference<>();
        }
    }
}
