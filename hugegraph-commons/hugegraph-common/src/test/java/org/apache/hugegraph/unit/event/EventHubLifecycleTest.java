/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.unit.event;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class EventHubLifecycleTest {

    private ExecutorService previous;
    private ThreadPoolExecutor previousPending;

    @Before
    public void isolateExecutor() {
        this.previous = executor();
        this.previousPending = Whitebox.getInternalState(EventHub.class, "pendingExecutor");
        Whitebox.setInternalState(EventHub.class, "executor", null);
        Whitebox.setInternalState(EventHub.class, "pendingExecutor", null);
    }

    @After
    public void restoreExecutor() throws InterruptedException {
        try {
            if (executor() != null) {
                Assert.assertTrue(EventHub.destroy(5));
            }
        } finally {
            Whitebox.setInternalState(EventHub.class, "executor", this.previous);
            Whitebox.setInternalState(EventHub.class, "pendingExecutor", this.previousPending);
        }
    }

    @Test
    public void testFixedPoolCanRestart() throws Exception {
        this.assertCanRestart(() -> EventHub.init(2));
    }

    @Test
    public void testDefaultPoolCanRestart() throws Exception {
        this.assertCanRestart(() -> new EventHub("default"));
    }

    @Test
    public void testFixedWorkerRequestsShutdownWithoutWaitingOnItself() throws Exception {
        this.assertWorkerCanRequestShutdown(() -> EventHub.init(1));
    }

    @Test
    public void testDynamicWorkerRequestsShutdownWithoutWaitingOnItself() throws Exception {
        this.assertWorkerCanRequestShutdown(() -> EventHub.init(1, 2));
    }

    @Test
    public void testDefaultPoolRejectsLateNotification() throws Exception {
        EventHub hub = new EventHub("default");
        hub.listen("event", event -> true);
        Assert.assertTrue(EventHub.destroy(5));

        Assert.assertThrows(RejectedExecutionException.class,
                            () -> hub.notify("event").get(1, TimeUnit.SECONDS));
        Assert.assertEquals(Integer.valueOf(0), hub.notify("no-listeners").get(1, TimeUnit.SECONDS));
        Assert.assertEquals(1, hub.notifySync("event").succeeded());
    }

    @Test
    public void testDestroyLetsRunningListenerInitializeAnotherHub() throws Exception {
        EventHub hub = new EventHub("draining", 1);
        ExecutorService firstPool = executor();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<EventHub> created = new CompletableFuture<>();
        ExecutorService shutdownCaller = Executors.newSingleThreadExecutor();
        hub.listen("event", event -> {
            entered.complete(null);
            release.join();
            EventHub next = new EventHub("constructed-by-listener", 2);
            next.listen("event", ignored -> true);
            EventHub.init(4);
            Assert.assertSame(firstPool, executor());
            Assert.assertThrows(RejectedExecutionException.class, () -> next.notify("event"));
            created.complete(next);
            return true;
        });

        try {
            Future<Integer> pending = hub.notify("event");
            entered.get(5, TimeUnit.SECONDS);
            Future<Boolean> shutdown = shutdownCaller.submit(() -> EventHub.destroy(5));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!firstPool.isShutdown() && System.nanoTime() - deadline < 0) {
                TimeUnit.MILLISECONDS.sleep(1);
            }
            Assert.assertTrue(firstPool.isShutdown());
            release.complete(null);

            Assert.assertEquals(Integer.valueOf(1), pending.get(5, TimeUnit.SECONDS));
            Assert.assertTrue(shutdown.get(5, TimeUnit.SECONDS));
            EventHub next = created.get(5, TimeUnit.SECONDS);
            Assert.assertEquals(Integer.valueOf(1), next.notify("event").get(5, TimeUnit.SECONDS));
            Assert.assertNotSame(firstPool, executor());
            Assert.assertEquals(2, ((ThreadPoolExecutor) executor()).getCorePoolSize());
        } finally {
            release.complete(null);
            shutdownCaller.shutdownNow();
            Assert.assertTrue(shutdownCaller.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testTimedOutDestroyRetainsDrainingPoolUntilTermination() throws Exception {
        EventHub hub = new EventHub("timed-out", 1);
        ExecutorService firstPool = executor();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        hub.listen("event", event -> {
            entered.complete(null);
            release.join();
            return true;
        });

        try {
            Future<Integer> pending = hub.notify("event");
            entered.get(5, TimeUnit.SECONDS);
            Assert.assertFalse(EventHub.destroy(0));

            EventHub.init(1, 2);
            EventHub.init(2);
            Assert.assertSame(firstPool, executor());
            Assert.assertThrows(RejectedExecutionException.class,
                                () -> hub.notify("event"));
            release.complete(null);

            Assert.assertEquals(Integer.valueOf(1), pending.get(5, TimeUnit.SECONDS));
            Assert.assertTrue(EventHub.destroy(5));
            Assert.assertThrows(RejectedExecutionException.class, () -> hub.notify("event"));

            EventHub.init(1, 2);
            Assert.assertNotSame(firstPool, executor());
            Assert.assertEquals(Integer.valueOf(1), hub.notify("event").get(5, TimeUnit.SECONDS));
        } finally {
            release.complete(null);
        }
    }

    @Test
    public void testDestroyWaitsForCallerRunsAfterPoolTerminates() throws Exception {
        EventHub.init(1, 1);
        EventHub hub = new EventHub("caller-runs");
        ThreadPoolExecutor firstPool = (ThreadPoolExecutor) executor();
        ExecutorService beforeGrowth = Executors.newFixedThreadPool(1);
        ExecutorService callers = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> workerStarted = new CompletableFuture<>();
        CompletableFuture<Void> inlineStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseWorker = new CompletableFuture<>();
        CompletableFuture<Void> releaseInline = new CompletableFuture<>();
        CompletableFuture<EventHub> created = new CompletableFuture<>();
        hub.listen("worker", event -> {
            workerStarted.complete(null);
            releaseWorker.join();
            return true;
        });
        hub.listen("inline", event -> {
            inlineStarted.complete(null);
            releaseInline.join();
            EventHub next = new EventHub("constructed-inline");
            next.listen("event", ignored -> true);
            Assert.assertSame(firstPool, executor());
            Assert.assertThrows(RejectedExecutionException.class, () -> next.notify("event"));
            created.complete(next);
            return true;
        });

        try {
            Future<Integer> worker = hub.notify("worker");
            workerStarted.get(5, TimeUnit.SECONDS);
            // Model the queue seeing room for another worker before expansion,
            // while the real executor has already reached its maximum size.
            Whitebox.setInternalState(firstPool.getQueue(), "threadPoolExecutor", beforeGrowth);
            Future<Future<Integer>> inline = callers.submit(() -> hub.notify("inline"));
            inlineStarted.get(5, TimeUnit.SECONDS);

            Assert.assertFalse(EventHub.destroy(0));
            releaseWorker.complete(null);
            Assert.assertEquals(Integer.valueOf(1), worker.get(5, TimeUnit.SECONDS));
            Assert.assertTrue(firstPool.awaitTermination(5, TimeUnit.SECONDS));
            Assert.assertFalse(EventHub.destroy(0));
            EventHub.init(2);
            Assert.assertSame(firstPool, executor());

            CompletableFuture<Thread> waiting = new CompletableFuture<>();
            Future<Boolean> shutdown = callers.submit(() -> {
                waiting.complete(Thread.currentThread());
                return EventHub.destroy(10);
            });
            Thread thread = waiting.get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (thread.getState() != Thread.State.TIMED_WAITING &&
                   !shutdown.isDone() && System.nanoTime() - deadline < 0) {
                TimeUnit.MILLISECONDS.sleep(1);
            }
            Assert.assertFalse(shutdown.isDone());
            Assert.assertEquals(Thread.State.TIMED_WAITING, thread.getState());
            releaseInline.complete(null);
            Assert.assertEquals(Integer.valueOf(1),
                                inline.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS));
            Assert.assertTrue(shutdown.get(5, TimeUnit.SECONDS));
            EventHub next = created.get(5, TimeUnit.SECONDS);
            Assert.assertEquals(Integer.valueOf(1), next.notify("event").get(5, TimeUnit.SECONDS));
            Assert.assertNotSame(firstPool, executor());
        } finally {
            releaseWorker.complete(null);
            releaseInline.complete(null);
            Whitebox.setInternalState(firstPool.getQueue(), "threadPoolExecutor", firstPool);
            beforeGrowth.shutdownNow();
            callers.shutdownNow();
            Assert.assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testNestedCallerRunsRequestsShutdownWithoutWaitingOnItself() throws Exception {
        EventHub.init(1, 1);
        EventHub hub = new EventHub("inline-self-shutdown");
        ThreadPoolExecutor firstPool = (ThreadPoolExecutor) executor();
        ExecutorService beforeGrowth = Executors.newFixedThreadPool(1);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> workerStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseWorker = new CompletableFuture<>();
        CompletableFuture<Void> nestedRan = new CompletableFuture<>();
        hub.listen("worker", event -> {
            workerStarted.complete(null);
            releaseWorker.join();
            return true;
        });
        hub.listen("nested", event -> {
            nestedRan.complete(null);
            return true;
        });
        hub.listen("inline", event -> {
            Assert.assertTrue(hub.notify("nested").isDone());
            Assert.assertTrue(nestedRan.isDone());
            try {
                Assert.assertFalse(EventHub.destroy(30));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return true;
        });

        try {
            Future<Integer> worker = hub.notify("worker");
            workerStarted.get(5, TimeUnit.SECONDS);
            // Report room for growth while the real pool has reached its maximum.
            Whitebox.setInternalState(firstPool.getQueue(), "threadPoolExecutor", beforeGrowth);
            Future<Future<Integer>> inline = caller.submit(() -> hub.notify("inline"));
            Assert.assertEquals(Integer.valueOf(1),
                                inline.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS));
            Assert.assertTrue(firstPool.isShutdown());
            Assert.assertFalse(firstPool.isTerminated());

            releaseWorker.complete(null);
            Assert.assertEquals(Integer.valueOf(1), worker.get(5, TimeUnit.SECONDS));
            Assert.assertTrue(caller.submit(() -> EventHub.destroy(5)).get(5, TimeUnit.SECONDS));

            EventHub.init(2);
            Assert.assertNotSame(firstPool, executor());
            Assert.assertEquals(Integer.valueOf(1), hub.notify("nested").get(5, TimeUnit.SECONDS));
        } finally {
            releaseWorker.complete(null);
            Whitebox.setInternalState(firstPool.getQueue(), "threadPoolExecutor", firstPool);
            beforeGrowth.shutdownNow();
            caller.shutdownNow();
            Assert.assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void assertWorkerCanRequestShutdown(Runnable init) throws Exception {
        init.run();
        ExecutorService pool = executor();
        EventHub hub = new EventHub("worker-self-shutdown");
        CompletableFuture<Void> entered = new CompletableFuture<>();
        hub.listen("shutdown", event -> {
            entered.complete(null);
            Assert.assertTrue(Thread.currentThread().getName().startsWith("event-worker-"));
            try {
                Assert.assertFalse(EventHub.destroy(30));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return true;
        });

        Future<Integer> pending = hub.notify("shutdown");
        try {
            entered.get(5, TimeUnit.SECONDS);
            Assert.assertEquals(Integer.valueOf(1), pending.get(5, TimeUnit.SECONDS));
            Assert.assertTrue(pool.isShutdown());
            Assert.assertTrue(EventHub.destroy(5));
        } finally {
            pending.cancel(true);
        }
    }

    private void assertCanRestart(Runnable init) throws Exception {
        init.run();
        ExecutorService firstPool = executor();
        EventHub first = new EventHub("first");
        EventHub.init(3);
        EventHub.init(1, 3);
        Assert.assertSame(firstPool, executor());
        first.listen("event", event -> true);
        Assert.assertEquals(Integer.valueOf(1), first.notify("event").get(1, TimeUnit.SECONDS));
        Assert.assertTrue(EventHub.destroy(5));

        init.run();
        EventHub second = new EventHub("second");
        second.listen("event", event -> {
            throw new IllegalStateException("test listener failure");
        });
        second.listen("event", event -> true);
        Assert.assertEquals(Integer.valueOf(1), second.notify("event").get(1, TimeUnit.SECONDS));
        Assert.assertNotSame(firstPool, executor());
    }

    private static ExecutorService executor() {
        return Whitebox.getInternalState(EventHub.class, "executor");
    }
}
