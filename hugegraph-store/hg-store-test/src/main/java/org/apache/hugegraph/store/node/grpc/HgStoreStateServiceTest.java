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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.apache.hugegraph.store.grpc.state.HgStoreStateGrpc;
import org.apache.hugegraph.store.grpc.state.NodeStateRes;
import org.apache.hugegraph.store.grpc.state.NodeStateType;
import org.apache.hugegraph.store.grpc.state.SubStateReq;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.google.protobuf.Empty;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

public class HgStoreStateServiceTest {

    private String serverName;
    private Server server;
    private ManagedChannel channel;
    private SubStateReq subscribedId;

    @Before
    public void startGrpc() throws Exception {
        this.serverName = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(this.serverName).directExecutor()
                                            .addService(new HgStoreStateService()).build().start();
        this.channel = InProcessChannelBuilder.forName(this.serverName).directExecutor().build();
        this.subscribedId = request();
    }

    @After
    public void stopGrpc() throws Exception {
        HgStoreStateSubject.removeObserver(this.subscribedId.getSubId());
        this.channel.shutdownNow();
        this.server.shutdownNow();
        assertTrue(this.channel.awaitTermination(5, TimeUnit.SECONDS));
        assertTrue(this.server.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    public void blankIdsAreRejectedByBothSubscriptionRpcs() {
        var stub = HgStoreStateGrpc.newBlockingStub(this.channel)
                                   .withDeadlineAfter(1, TimeUnit.SECONDS);
        for (String id : List.of("", " \t")) {
            var request = SubStateReq.newBuilder().setSubId(id).build();
            var subscribeError = assertThrows(StatusRuntimeException.class,
                                              () -> stub.subState(request).hasNext());
            assertEquals(Status.Code.INVALID_ARGUMENT, subscribeError.getStatus().getCode());
            var unsubscribeError = assertThrows(StatusRuntimeException.class,
                                                () -> stub.unsubState(request));
            assertEquals(Status.Code.INVALID_ARGUMENT, unsubscribeError.getStatus().getCode());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void publicationDropsAnAlreadyCancelledObserver() {
        String id = this.subscribedId.getSubId();
        ServerCallStreamObserver<NodeStateRes> observer = mock(ServerCallStreamObserver.class);
        HgStoreStateSubject.addObserver(id, observer);

        // The cancellation handler has not removed the observer yet.
        when(observer.isCancelled()).thenReturn(true);
        HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);

        verify(observer, never()).onNext(any());
        assertFalse(HgStoreStateSubject.subObserverHolder.containsKey(id));
    }

    @Test
    public void unsubscribeAcknowledgesAndCompletesTheMatchingStream() {
        Subscription subscription = this.subscribe(this.channel, this.subscribedId);
        HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);
        assertEquals(List.of(NodeStateType.ONLINE), subscription.states);

        this.assertUnsubscribeAcknowledged(this.subscribedId);
        assertTrue(subscription.completed);
        assertNull(subscription.error);
        this.assertUnsubscribeAcknowledged(this.subscribedId);

        HgStoreStateSubject.notifyAll(NodeStateType.STOPPING);
        assertEquals(List.of(NodeStateType.ONLINE), subscription.states);
    }

    @Test
    public void replacementCompletesPreviousStreamAndKeepsNewSubscription() throws Exception {
        ManagedChannel otherChannel = InProcessChannelBuilder.forName(this.serverName)
                                                             .directExecutor().build();
        try {
            Subscription previous = this.subscribe(this.channel, this.subscribedId);
            Subscription current = this.subscribe(otherChannel, this.subscribedId);
            assertTrue(previous.completed);
            assertNull(previous.error);
            previous.call.cancel("previous client is finished", null);

            HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);
            assertTrue(previous.states.isEmpty());
            assertEquals(List.of(NodeStateType.ONLINE), current.states);
            assertFalse(current.completed);
            this.assertUnsubscribeAcknowledged(this.subscribedId);
            assertTrue(current.completed);
        } finally {
            otherChannel.shutdownNow();
            assertTrue(otherChannel.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void clientCancellationReleasesObserverWhileOtherSubscriptionsKeepReceiving() {
        SubStateReq otherId = request();
        try {
            Subscription original = this.subscribe(this.channel, this.subscribedId);
            Subscription other = this.subscribe(this.channel, otherId);
            assertTrue(HgStoreStateSubject.subObserverHolder.containsKey(this.subscribedId.getSubId()));

            original.call.cancel("client disconnected", null);
            assertEquals(Status.Code.CANCELLED, Status.fromThrowable(original.error).getCode());
            assertFalse(HgStoreStateSubject.subObserverHolder.containsKey(this.subscribedId.getSubId()));
            assertTrue(HgStoreStateSubject.subObserverHolder.containsKey(otherId.getSubId()));

            Subscription reconnected = this.subscribe(this.channel, this.subscribedId);
            HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);
            assertTrue(original.states.isEmpty());
            assertEquals(List.of(NodeStateType.ONLINE), reconnected.states);
            assertEquals(List.of(NodeStateType.ONLINE), other.states);
        } finally {
            HgStoreStateSubject.removeObserver(otherId.getSubId());
        }
    }

    @Test(timeout = 15000)
    public void closingLoopbackChannelReleasesItsSubscription() throws Exception {
        String id = this.subscribedId.getSubId();
        InetAddress loopback = InetAddress.getLoopbackAddress();
        CountDownLatch registered = new CountDownLatch(1);
        Server loopbackServer = NettyServerBuilder.forAddress(new InetSocketAddress(loopback, 0))
                .addService(new HgStoreStateService() {
                    @Override
                    public void subState(SubStateReq request, StreamObserver<NodeStateRes> observer) {
                        super.subState(request, observer);
                        registered.countDown();
                    }
                }).build().start();
        ManagedChannel loopbackChannel = NettyChannelBuilder.forAddress(
                new InetSocketAddress(loopback, loopbackServer.getPort()))
                .proxyDetector(address -> null).usePlaintext().build();
        try {
            Subscription stream = this.subscribe(loopbackChannel, this.subscribedId);
            assertTrue("Loopback call did not register", registered.await(5, TimeUnit.SECONDS));
            assertTrue(HgStoreStateSubject.subObserverHolder.containsKey(id));
            HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);
            assertEquals(NodeStateType.ONLINE, stream.firstState.get(5, TimeUnit.SECONDS));
            loopbackChannel.shutdownNow();
            awaitState(() -> !HgStoreStateSubject.subObserverHolder.containsKey(id));
        } finally {
            loopbackChannel.shutdownNow();
            loopbackServer.shutdownNow();
            assertTrue(loopbackChannel.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(loopbackServer.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 10000)
    @SuppressWarnings("unchecked")
    public void callCancelledBeforeRegistrationKeepsPreviousStream() throws Exception {
        String id = this.subscribedId.getSubId();
        Subscription previous = this.subscribe(this.channel, this.subscribedId);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<Runnable> cancelHandler = new AtomicReference<>();
        AtomicReference<Thread> registerThread = new AtomicReference<>();
        ServerCallStreamObserver<NodeStateRes> replacement = mock(ServerCallStreamObserver.class);
        doAnswer(invocation -> {
            cancelHandler.set(invocation.getArgument(0));
            return null;
        }).when(replacement).setOnCancelHandler(any());
        when(replacement.isCancelled()).thenAnswer(invocation -> cancelled.get());

        CountDownLatch mappingLocked = new CountDownLatch(1);
        CountDownLatch releaseMapping = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            var activeMapping = executor.submit(() -> HgStoreStateSubject.subObserverHolder.compute(
                    id, (key, observer) -> {
                        mappingLocked.countDown();
                        awaitLatch(releaseMapping);
                        return observer;
                    }));
            assertTrue(mappingLocked.await(5, TimeUnit.SECONDS));
            var register = executor.submit(() -> {
                registerThread.set(Thread.currentThread());
                HgStoreStateSubject.addObserver(id, replacement);
            });
            awaitState(() -> cancelHandler.get() != null &&
                             registerThread.get().getState() == Thread.State.BLOCKED);
            cancelled.set(true);
            releaseMapping.countDown();
            activeMapping.get(5, TimeUnit.SECONDS);
            register.get(5, TimeUnit.SECONDS);
            cancelHandler.get().run();

            assertFalse(previous.completed);
            HgStoreStateSubject.notifyAll(NodeStateType.ONLINE);
            assertEquals(List.of(NodeStateType.ONLINE), previous.states);
            this.assertUnsubscribeAcknowledged(this.subscribedId);
            assertTrue(previous.completed);
        } finally {
            releaseMapping.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 10000)
    public void streamCompletionWaitsForAnInFlightNotification() throws Exception {
        String id = this.subscribedId.getSubId();
        PausedObserver observer = new PausedObserver(false);
        HgStoreStateSubject.addObserver(id, observer);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            var publication = executor.submit(() -> HgStoreStateSubject.notifyAll(NodeStateType.ONLINE));
            assertTrue(observer.entered.await(5, TimeUnit.SECONDS));
            var unsubscribe = executor.submit(() -> this.assertUnsubscribeAcknowledged(this.subscribedId));
            awaitState(() -> !HgStoreStateSubject.subObserverHolder.containsKey(id));
            assertFalse(unsubscribe.isDone());
            assertEquals(0, observer.completions.get());

            observer.release.countDown();
            publication.get(5, TimeUnit.SECONDS);
            unsubscribe.get(5, TimeUnit.SECONDS);
            HgStoreStateSubject.notifyAll(NodeStateType.STOPPING);
            assertEquals(1, observer.notifications.get());
            assertEquals(1, observer.completions.get());
        } finally {
            observer.release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 10000)
    public void oldNotificationFailureCannotRemoveReplacement() throws Exception {
        String id = this.subscribedId.getSubId();
        PausedObserver previous = new PausedObserver(true);
        HgStoreStateSubject.addObserver(id, previous);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            var publication = executor.submit(() -> HgStoreStateSubject.notifyAll(NodeStateType.ONLINE));
            assertTrue(previous.entered.await(5, TimeUnit.SECONDS));
            var register = executor.submit(() -> this.subscribe(this.channel, this.subscribedId));
            awaitState(() -> {
                var registered = HgStoreStateSubject.subObserverHolder.get(id);
                return registered != null && registered != previous;
            });
            previous.release.countDown();
            publication.get(5, TimeUnit.SECONDS);
            Subscription replacement = register.get(5, TimeUnit.SECONDS);

            HgStoreStateSubject.notifyAll(NodeStateType.STOPPING);
            assertEquals(1, previous.completions.get());
            assertEquals(List.of(NodeStateType.STOPPING), replacement.states);
            assertNull(replacement.error);
            this.assertUnsubscribeAcknowledged(this.subscribedId);
            assertTrue(replacement.completed);
        } finally {
            previous.release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void awaitState(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void assertUnsubscribeAcknowledged(SubStateReq request) {
        assertEquals(Empty.getDefaultInstance(), HgStoreStateGrpc.newBlockingStub(this.channel)
                                                                .withDeadlineAfter(1, TimeUnit.SECONDS)
                                                                .unsubState(request));
    }

    private Subscription subscribe(ManagedChannel channel, SubStateReq request) {
        Subscription subscription = new Subscription();
        HgStoreStateGrpc.newStub(channel).subState(request, subscription);
        return subscription;
    }

    private static SubStateReq request() {
        return SubStateReq.newBuilder().setSubId(UUID.randomUUID().toString()).build();
    }

    private static final class PausedObserver implements StreamObserver<NodeStateRes> {

        private final boolean failPublication;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger notifications = new AtomicInteger();
        private final AtomicInteger completions = new AtomicInteger();

        private PausedObserver(boolean failPublication) {
            this.failPublication = failPublication;
        }

        @Override
        public void onNext(NodeStateRes response) {
            this.notifications.incrementAndGet();
            this.entered.countDown();
            awaitLatch(this.release);
            if (this.failPublication) {
                throw new IllegalStateException("simulated notification failure");
            }
        }

        @Override
        public void onError(Throwable error) {
            throw new AssertionError(error);
        }

        @Override
        public void onCompleted() {
            this.completions.incrementAndGet();
        }
    }

    private static final class Subscription implements ClientResponseObserver<SubStateReq, NodeStateRes> {

        private final List<NodeStateType> states = new ArrayList<>();
        private final CompletableFuture<NodeStateType> firstState = new CompletableFuture<>();
        private ClientCallStreamObserver<SubStateReq> call;
        private Throwable error;
        private boolean completed;

        @Override
        public void beforeStart(ClientCallStreamObserver<SubStateReq> call) {
            this.call = call;
        }

        @Override
        public void onNext(NodeStateRes state) {
            this.states.add(state.getState());
            this.firstState.complete(state.getState());
        }

        @Override
        public void onError(Throwable error) {
            this.error = error;
            this.firstState.completeExceptionally(error);
        }

        @Override
        public void onCompleted() {
            this.completed = true;
        }
    }
}
