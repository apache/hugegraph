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

package org.apache.hugegraph.store.client;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;

import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgStoreSession;
import org.apache.hugegraph.store.client.type.HgNodeStatus;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.term.HgPair;
import org.apache.hugegraph.store.term.HgTriple;
import org.junit.Test;

import io.grpc.Status;

public class NodeTxExecutorTest {

    @Test
    public void testRollbackDiscardsQueuedActions() {
        assertRollbackDiscardsQueuedActions(false);
    }

    @Test
    public void testFailedRollbackDiscardsQueuedActions() {
        assertRollbackDiscardsQueuedActions(true);
    }

    private static void assertRollbackDiscardsQueuedActions(boolean rollbackFails) {
        NodeTxSessionProxy proxy = mock(NodeTxSessionProxy.class);
        HgStoreNode node = mock(HgStoreNode.class);
        HgStoreNodeSession session = mock(HgStoreNodeSession.class);
        when(node.getNodeId()).thenReturn(1L);
        when(node.openSession("graph")).thenReturn(session);
        when(session.getStoreNode()).thenReturn(node);
        when(session.isTx()).thenReturn(true);
        when(session.put(anyString(), any(HgOwnerKey.class), any(byte[].class))).thenReturn(true);
        when(proxy.doAction(anyString(), any(HgOwnerKey.class), any(HgOwnerKey.class),
                            any())).thenAnswer(invocation -> {
                                Function<NodeTkv, Boolean> action = invocation.getArgument(3);
                                return action.apply(null);
                            });
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", proxy);
        HgOwnerKey key = HgOwnerKey.of(new byte[]{1}, new byte[]{2});
        byte[] abandonedValue = new byte[]{3};
        byte[] currentValue = new byte[]{4};
        executor.setTx(true);
        executor.prepareTx(new HgTriple<>("ap", key, null),
                           ignored -> executor.openNodeSession(node).put("ap", key, abandonedValue));
        // A read can open a node session before the queued writes are sent.
        executor.openNodeSession(node);
        if (rollbackFails) {
            RuntimeException failure = new RuntimeException("rollback transport failure");
            doThrow(failure).doNothing().when(session).rollback();
            assertSame(failure, assertThrows(RuntimeException.class, executor::rollbackTx));
        } else {
            executor.rollbackTx();
        }
        assertFalse(executor.isTx());
        verify(session).rollback();

        executor.setTx(true);
        executor.prepareTx(new HgTriple<>("ap", key, null),
                           ignored -> executor.openNodeSession(node).put("ap", key, currentValue));
        executor.commitTx();
        assertFalse(executor.isTx());
        verify(session, never()).put("ap", key, abandonedValue);
        verify(session).put("ap", key, currentValue);
        verify(node, times(2)).openSession("graph");
        verify(session).commit();
    }

    @Test
    public void testRetryReplacesSessionFromEvictedNode() {
        long nodeId = 1L;
        HgStoreNode oldNode = mock(HgStoreNode.class);
        HgStoreNode currentNode = mock(HgStoreNode.class);
        HgStoreNodeSession oldSession = mock(HgStoreNodeSession.class);
        HgStoreNodeSession currentSession = mock(HgStoreNodeSession.class);

        when(oldNode.getNodeId()).thenReturn(nodeId);
        when(currentNode.getNodeId()).thenReturn(nodeId);
        when(oldNode.openSession("graph")).thenReturn(oldSession);
        when(currentNode.openSession("graph")).thenReturn(currentSession);
        when(oldSession.getStoreNode()).thenReturn(oldNode);
        when(currentSession.getStoreNode()).thenReturn(currentNode);

        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        executor.setTx(true);
        AtomicInteger attempts = new AtomicInteger();
        Optional<HgStoreSession> result = executor.retryingInvoke(() -> {
            HgStoreNode node = attempts.getAndIncrement() == 0 ? oldNode : currentNode;
            HgStoreSession session = executor.openNodeSession(node);
            if (node == oldNode) {
                throw new RuntimeException("simulated transport failure");
            }
            return session;
        });

        assertSame(currentSession, result.get());
        verify(oldSession).beginTx();
        verify(currentSession).beginTx();
    }

    @Test
    public void testParallelReplacementUsesOneCurrentSession() throws Exception {
        long nodeId = 2L;
        HgStoreNode oldNode = mock(HgStoreNode.class);
        HgStoreNode currentNode = mock(HgStoreNode.class);
        HgStoreNodeSession oldSession = mock(HgStoreNodeSession.class);
        HgStoreNodeSession firstCurrentSession = mock(HgStoreNodeSession.class);
        HgStoreNodeSession secondCurrentSession = mock(HgStoreNodeSession.class);

        when(oldNode.getNodeId()).thenReturn(nodeId);
        when(currentNode.getNodeId()).thenReturn(nodeId);
        when(oldNode.openSession("graph")).thenReturn(oldSession);
        when(oldSession.getStoreNode()).thenReturn(oldNode);
        when(firstCurrentSession.getStoreNode()).thenReturn(currentNode);
        when(secondCurrentSession.getStoreNode()).thenReturn(currentNode);

        CountDownLatch concurrentCreations = new CountDownLatch(2);
        AtomicInteger creations = new AtomicInteger();
        when(currentNode.openSession("graph")).thenAnswer(invocation -> {
            int creation = creations.getAndIncrement();
            concurrentCreations.countDown();
            concurrentCreations.await(1, TimeUnit.SECONDS);
            return creation == 0 ? firstCurrentSession : secondCurrentSession;
        });

        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        executor.openNodeSession(oldNode);

        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        Future<HgStoreSession> first = workers.submit(() -> {
            start.await();
            return executor.openNodeSession(currentNode);
        });
        Future<HgStoreSession> second = workers.submit(() -> {
            start.await();
            return executor.openNodeSession(currentNode);
        });
        try {
            start.countDown();
            assertSame(first.get(3, TimeUnit.SECONDS),
                       second.get(3, TimeUnit.SECONDS));
            verify(currentNode, times(1)).openSession("graph");
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    public void testParallelFirstLookupsShareOneNode() throws Exception {
        long nodeId = 3L;
        HgStoreNodeManager manager = newNodeManager();
        // Both callers find no node and build their own before either of them adds it
        CyclicBarrier bothBuilt = new CyclicBarrier(2);
        manager.setNodeProvider((graph, id) -> {
            HgStoreNode node = mockNode(id, "127.0.0.1:8500");
            try {
                bothBuilt.await(3, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            return node;
        });

        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<HgStoreNode> first = workers.submit(() -> manager.applyNode("graph", nodeId));
            Future<HgStoreNode> second = workers.submit(() -> manager.applyNode("graph", nodeId));
            HgStoreNode registered = first.get(5, TimeUnit.SECONDS);
            assertSame(registered, second.get(5, TimeUnit.SECONDS));
            assertSame(registered, manager.getStoreNode(nodeId));
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    public void testLateLookupKeepsNodeWithNewAddress() throws Exception {
        HgStoreNodeManager manager = newNodeManager();
        HgStoreNode moved = mockNode(4L, "127.0.0.1:8501");
        manager.setNodeProvider((graph, id) -> {
            // The Store is registered with its new address while this lookup is running
            manager.addNode(graph, moved);
            return mockNode(id, "127.0.0.1:8500");
        });

        assertSame(moved, manager.applyNode("graph", 4L));
        assertSame(moved, manager.getStoreNode(4L));
    }

    @Test
    public void testCommitKeepsAllWritesWhenNodeIsEvictedWhileStaging() throws Exception {
        long nodeId = 5L;
        HgStoreNode evicted = mockNode(nodeId, "127.0.0.1:8500");
        HgStoreNode current = mockNode(nodeId, "127.0.0.1:8500");
        List<Integer> evictedPuts = new ArrayList<>();
        List<Integer> currentPuts = new ArrayList<>();
        HgStoreNodeSession evictedSession = mockTxSession(evicted, evictedPuts);
        HgStoreNodeSession currentSession = mockTxSession(current, currentPuts);

        HgStoreNodeManager manager = newNodeManager();
        manager.addNode("graph", evicted);
        manager.setNodeProvider((graph, id) -> current);
        AtomicInteger lookups = new AtomicInteger();
        manager.setNodePartitioner((builder, graph, start, end) -> {
            if (lookups.incrementAndGet() == 2) {
                // Another request reports the Store as down after the first write is staged
                manager.notifying(graph, HgStoreNotice.of(nodeId, HgNodeStatus.NOT_WORK), evicted);
            }
            builder.setPartitions(Set.of(HgNodePartition.of(nodeId, 0)));
            return 0;
        });

        NodeTxSessionProxy proxy = new NodeTxSessionProxy("graph", manager);
        proxy.beginTx();
        proxy.put("ap", HgOwnerKey.of(new byte[]{1}, new byte[]{1}), new byte[]{9});
        proxy.put("ap", HgOwnerKey.of(new byte[]{1}, new byte[]{2}), new byte[]{9});
        proxy.commit();

        assertEquals(List.of(1), evictedPuts);
        verify(evictedSession, never()).commit();
        assertEquals(List.of(1, 2), currentPuts);
        verify(currentSession).commit();
    }

    private static HgStoreNodeManager newNodeManager() throws Exception {
        var constructor = HgStoreNodeManager.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        return constructor.newInstance();
    }

    private static HgStoreNode mockNode(long nodeId, String address) {
        HgStoreNode node = mock(HgStoreNode.class);
        when(node.getNodeId()).thenReturn(nodeId);
        when(node.getAddress()).thenReturn(address);
        return node;
    }

    private static HgStoreNodeSession mockTxSession(HgStoreNode node, List<Integer> puts) {
        HgStoreNodeSession session = mock(HgStoreNodeSession.class);
        when(node.openSession("graph")).thenReturn(session);
        when(session.getStoreNode()).thenReturn(node);
        when(session.isTx()).thenReturn(true);
        when(session.put(anyString(), any(HgOwnerKey.class), any(byte[].class)))
                .thenAnswer(invocation -> {
                    HgOwnerKey key = invocation.getArgument(1);
                    return puts.add((int) key.getKey()[0]);
                });
        return session;
    }

    @Test
    public void testClassifyFailures() {
        assertEquals(NodeTxExecutor.Failure.DEADLINE,
                     NodeTxExecutor.classify(Status.DEADLINE_EXCEEDED.asRuntimeException()));
        assertEquals(NodeTxExecutor.Failure.FATAL,
                     NodeTxExecutor.classify(Status.CANCELLED.asRuntimeException()));
        assertEquals(NodeTxExecutor.Failure.FATAL,
                     NodeTxExecutor.classify(new InterruptedException("interrupted")));
        // The status is usually wrapped by the time it reaches the retry loop
        assertEquals(NodeTxExecutor.Failure.DEADLINE, NodeTxExecutor.classify(
                HgStoreClientException.of("commit", new RuntimeException(
                        Status.DEADLINE_EXCEEDED.asRuntimeException()))));
        // The most severe class among the suppressed failures of a parallel commit wins
        HgStoreClientException mixed = HgStoreClientException.of(
                Status.UNAVAILABLE.asRuntimeException());
        mixed.addSuppressed(Status.DEADLINE_EXCEEDED.asRuntimeException());
        assertEquals(NodeTxExecutor.Failure.DEADLINE, NodeTxExecutor.classify(mixed));
        mixed.addSuppressed(Status.CANCELLED.asRuntimeException());
        assertEquals(NodeTxExecutor.Failure.FATAL, NodeTxExecutor.classify(mixed));
        assertEquals(NodeTxExecutor.Failure.RETRYABLE,
                     NodeTxExecutor.classify(Status.UNAVAILABLE.asRuntimeException()));
        assertEquals(NodeTxExecutor.Failure.RETRYABLE,
                     NodeTxExecutor.classify(new RuntimeException("simulated transport failure")));
    }

    @Test
    public void testDeadlineExceededIsRetriedExactlyOnce() {
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        HgStoreClientException e = assertThrows(HgStoreClientException.class, () ->
                executor.retryingInvoke(() -> {
                    attempts.incrementAndGet();
                    throw Status.DEADLINE_EXCEEDED.withDescription("deadline exceeded after 20s")
                                                  .asRuntimeException();
                }));
        assertEquals(2, attempts.get());
        assertTrue(e.getMessage(), e.getMessage().contains("DEADLINE_EXCEEDED"));
    }

    @Test
    public void testDeadlineOfWriteIsNotRetried() {
        // One partition is applied, the other one times out: a second attempt would write both
        HgStoreNode node = mock(HgStoreNode.class);
        HgStoreNode stalledNode = mock(HgStoreNode.class);
        HgStoreNodeSession applied = mock(HgStoreNodeSession.class);
        HgStoreNodeSession stalled = mock(HgStoreNodeSession.class);
        when(node.getNodeId()).thenReturn(1L);
        when(stalledNode.getNodeId()).thenReturn(2L);
        when(node.openSession("graph")).thenReturn(applied);
        when(stalledNode.openSession("graph")).thenReturn(stalled);
        when(applied.getStoreNode()).thenReturn(node);
        when(stalled.getStoreNode()).thenReturn(stalledNode);
        when(applied.isTx()).thenReturn(true);
        when(stalled.isTx()).thenReturn(true);
        doThrow(new RuntimeException(Status.DEADLINE_EXCEEDED.asRuntimeException()))
                .when(stalled).commit();
        NodeTxSessionProxy proxy = mock(NodeTxSessionProxy.class);
        when(proxy.doAction(anyString(), any(HgOwnerKey.class), any(HgOwnerKey.class), any()))
                .thenAnswer(call -> {
                    Function<NodeTkv, Boolean> action = call.getArgument(3);
                    return action.apply(null);
                });
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", proxy);
        HgOwnerKey key = HgOwnerKey.of(new byte[]{1}, new byte[]{2});
        executor.setTx(true);
        for (HgStoreNode target : Arrays.asList(node, stalledNode)) {
            executor.prepareTx(new HgTriple<>("ap", key, null), ignored -> {
                executor.openNodeSession(target);
                return true;
            });
        }

        HgStoreClientException e = assertThrows(HgStoreClientException.class, executor::commitTx);
        assertEquals(NodeTxExecutor.Failure.DEADLINE, NodeTxExecutor.classify(e));
        verify(applied, times(1)).commit();
        verify(stalled, times(1)).commit();
        assertFalse(executor.isTx());
    }

    @Test
    public void testDeadlineOfTableOperationIsNotRetried() {
        // Another Store fails at the same time with an error that is worth a retry
        HgStoreNode stalled = mock(HgStoreNode.class);
        HgStoreNode replaced = mock(HgStoreNode.class);
        HgStoreSession stalledSession = mock(HgStoreSession.class);
        when(stalled.getNodeId()).thenReturn(1L);
        when(replaced.getNodeId()).thenReturn(2L);
        when(stalled.openSession("graph")).thenReturn(stalledSession);
        when(replaced.openSession("graph")).thenReturn(mock(HgStoreSession.class));
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger stalledCalls = new AtomicInteger();
        CountDownLatch stalledCall = new CountDownLatch(1);
        CountDownLatch replacedCall = new CountDownLatch(1);
        HgStoreClientException e = assertThrows(HgStoreClientException.class, () ->
                executor.isAllTrue(() -> Stream.of(new HgPair<>(stalled, null),
                                                   new HgPair<>(replaced, null)), data -> {
                    if (data.session == stalledSession) {
                        stalledCalls.incrementAndGet();
                        stalledCall.countDown();
                        await(replacedCall);
                        throw Status.DEADLINE_EXCEEDED.asRuntimeException();
                    }
                    await(stalledCall);
                    replacedCall.countDown();
                    throw Status.UNAVAILABLE.asRuntimeException();
                }));
        assertEquals(NodeTxExecutor.Failure.DEADLINE, NodeTxExecutor.classify(e));
        assertEquals(1, stalledCalls.get());
    }

    @Test
    public void testFailedNodeLookupSendsNothing() {
        // The second node can't be looked up, so the first one must not get a request either
        HgStoreNode node = mock(HgStoreNode.class);
        when(node.openSession("graph")).thenReturn(mock(HgStoreSession.class));
        AtomicInteger lookups = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        assertTrue(NodeTxExecutor.graphOf("graph", null).isAllTrue(
                () -> Stream.of(1, 2).map(id -> {
                    if (id == 2 && lookups.incrementAndGet() == 1) {
                        throw Status.UNAVAILABLE.asRuntimeException();
                    }
                    return new HgPair<>(node, null);
                }), data -> calls.incrementAndGet() > 0));
        assertEquals(2, lookups.get());
        assertEquals(2, calls.get());
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testDeadlineThenNewLeaderSucceeds() {
        // the failed RPC invalidates the partition cache; the single retry reaches the new leader
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        Optional<String> result = executor.retryingInvoke(() -> {
            if (attempts.getAndIncrement() == 0) {
                throw Status.DEADLINE_EXCEEDED.asRuntimeException();
            }
            return "ok";
        });
        assertEquals("ok", result.get());
        assertEquals(2, attempts.get());
    }

    @Test
    public void testInterruptStopsRetrying() {
        // A REST worker hitting restserver.request_timeout (or a Gremlin evaluationTimeout)
        // interrupts the calling thread while the store call is failing; the loop must
        // stop instead of sleeping and retrying with the interrupt swallowed.
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        try {
            HgStoreClientException e = assertThrows(HgStoreClientException.class, () ->
                    executor.retryingInvoke(() -> {
                        attempts.incrementAndGet();
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("simulated transport failure");
                    }));
            assertEquals(1, attempts.get());
            assertTrue("interrupt flag must be restored for the caller",
                       Thread.currentThread().isInterrupted());
            // HugeException.isInterrupted() looks at the root cause
            assertTrue(rootCause(e) instanceof InterruptedException);
            assertEquals("simulated transport failure",
                         rootCause(e).getSuppressed()[0].getMessage());
        } finally {
            // clear the flag so the test runner thread is not left interrupted
            Thread.interrupted();
        }
    }

    private static Throwable rootCause(Throwable t) {
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t;
    }

    @Test
    public void testTransientFailureIsStillRetried() {
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        Optional<String> result = executor.retryingInvoke(() -> {
            if (attempts.getAndIncrement() == 0) {
                throw Status.UNAVAILABLE.withDescription("store replaced").asRuntimeException();
            }
            return "ok";
        });
        assertEquals("ok", result.get());
        assertEquals(2, attempts.get());
    }

    @Test
    public void testInterruptBeforeCallSkipsTheAttempt() {
        // restserver.request_timeout expired between two store calls of one request
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        try {
            Thread.currentThread().interrupt();
            HgStoreClientException e = assertThrows(HgStoreClientException.class, () ->
                    executor.retryingInvoke(() -> {
                        attempts.incrementAndGet();
                        return "ok";
                    }));
            assertEquals(0, attempts.get());
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(rootCause(e) instanceof InterruptedException);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testMixedCommitFailuresAreClassifiedAsDeadline() {
        // One partition on a store being replaced (UNAVAILABLE, retryable), one on a stalled
        // store (DEADLINE_EXCEEDED). Whichever finishes first, the deadline decides.
        HgStoreSession unavailable = mock(HgStoreSession.class);
        HgStoreSession stalled = mock(HgStoreSession.class);
        when(unavailable.isTx()).thenReturn(true);
        when(stalled.isTx()).thenReturn(true);
        // fresh exceptions on every attempt, as the real gRPC calls produce them
        org.mockito.Mockito.doAnswer(i -> {
            throw new RuntimeException(HgStoreClientException.of(
                    "commit", Status.UNAVAILABLE.asRuntimeException()));
        }).when(unavailable).commit();
        org.mockito.Mockito.doAnswer(i -> {
            throw new RuntimeException(HgStoreClientException.of(
                    "commit", Status.DEADLINE_EXCEEDED.asRuntimeException()));
        }).when(stalled).commit();
        List<HgStoreSession> sessions = Arrays.asList(unavailable, stalled);

        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        executor.setTx(true);
        HgStoreClientException e = assertThrows(HgStoreClientException.class,
                                                () -> executor.commitSessions(sessions));
        assertEquals(1, e.getSuppressed().length);
        assertEquals(NodeTxExecutor.Failure.DEADLINE, NodeTxExecutor.classify(e));
        verify(unavailable).rollback();
        verify(stalled).rollback();
    }

    @Test
    public void testAllRetryableCommitFailuresAreRetried() {
        HgStoreSession a = mock(HgStoreSession.class);
        HgStoreSession b = mock(HgStoreSession.class);
        when(a.isTx()).thenReturn(true);
        when(b.isTx()).thenReturn(true);
        org.mockito.Mockito.doThrow(new RuntimeException(Status.UNAVAILABLE.asRuntimeException()))
                .when(a).commit();
        org.mockito.Mockito.doThrow(new RuntimeException(Status.UNAVAILABLE.asRuntimeException()))
                .when(b).commit();
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        HgStoreClientException e = assertThrows(HgStoreClientException.class,
                                                () -> executor.commitSessions(Arrays.asList(a, b)));
        assertEquals(1, e.getSuppressed().length);
        assertEquals(NodeTxExecutor.Failure.RETRYABLE, NodeTxExecutor.classify(e));
    }

    @Test
    public void testSecondDeadlineFailsEvenWithAnotherFailureInBetween() {
        // deadline, then a fast transport error (raft still electing), then a deadline on
        // the same stalled store: the budget is per call, so the third attempt is the last
        // one and the call has waited on exactly two deadlines
        NodeTxExecutor executor = NodeTxExecutor.graphOf("graph", null);
        AtomicInteger attempts = new AtomicInteger();
        HgStoreClientException e = assertThrows(HgStoreClientException.class, () ->
                executor.retryingInvoke(() -> {
                    return switch (attempts.getAndIncrement()) {
                        case 0, 2 -> throw Status.DEADLINE_EXCEEDED.asRuntimeException();
                        case 1 -> throw Status.UNAVAILABLE.asRuntimeException();
                        default -> "ok";
                    };
                }));
        assertEquals(3, attempts.get());
        assertTrue(e.getMessage(), e.getMessage().contains("DEADLINE_EXCEEDED"));
    }
}
