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

package org.apache.hugegraph.unit.api.graph;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.graph.BatchAPI;
import org.apache.hugegraph.api.graph.EdgeAPI;
import org.apache.hugegraph.api.graph.VertexAPI;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.ServerOptions;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.id.IdUtil;
import org.apache.hugegraph.serializer.JsonSerializer;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeElement;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.define.Frequency;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.structure.Transaction;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import jakarta.ws.rs.ServiceUnavailableException;

/**
 * Two REST updates of one element at the same time. A read returns a copy of the stored
 * properties and a commit stores the whole copy, as in a graph without a shared cache.
 */
public class SingleUpdateLockTest {

    private static final String VERTEX = "\"1\"";
    private static final String EDGE = "S1>1>1>>S2";
    private static final String EDGE_OUT = "S1>O>1>1>>S2";
    private static final String EDGE_IN = "S2>I>1>1>>S1";

    private final Map<String, Map<String, Object>> stored = new ConcurrentHashMap<>();
    private final CountDownLatch committing = new CountDownLatch(1);
    private final CountDownLatch commit = new CountDownLatch(1);
    private final ThreadLocal<Runnable> store = new ThreadLocal<>();

    private HugeConfig config;
    private GraphManager manager;
    private Transaction tx;

    @Before
    public void setup() {
        this.tx = Mockito.mock(Transaction.class);
        // The first commit tells the test that it's there, all wait for the test
        Mockito.doAnswer(call -> {
            this.committing.countDown();
            this.commit.await();
            this.store.get().run();
            return null;
        }).when(this.tx).commit();
        this.config = Mockito.mock(HugeConfig.class);
        Mockito.when(this.config.get(ServerOptions.MAX_WORKER_THREADS)).thenReturn(16);
        this.manager = Mockito.mock(GraphManager.class);
        Mockito.when(this.manager.serializer()).thenReturn(Mockito.mock(JsonSerializer.class));
        this.mockGraph("space1");
        this.mockGraph("space2");
    }

    @After
    public void teardown() {
        // Don't leave a thread behind that holds a lock
        this.commit.countDown();
    }

    @Test
    public void testVertexUpdatesKeepBothValues() throws Exception {
        this.updateTwice(() -> this.updateVertex("space1", VERTEX, "a"),
                         () -> this.updateVertex("space1", VERTEX, "b"));
        Assert.assertEquals(Map.of("space1/S1", Map.of("a", "new", "b", "new")), this.stored);
    }

    @Test
    public void testEdgeUpdatesKeepBothValues() throws Exception {
        this.updateTwice(() -> this.updateEdge("space1", EDGE, "a"),
                         () -> this.updateEdge("space1", EDGE, "b"));
        Assert.assertEquals(Map.of("space1/" + EDGE, Map.of("a", "new", "b", "new")), this.stored);
    }

    @Test
    public void testAllFormsOfEdgeIdShareOneLock() throws Exception {
        this.updateTwice(() -> this.updateEdge("space1", EDGE_IN, "a"),
                         () -> this.updateEdge("space1", EDGE_OUT, "b"),
                         () -> this.updateEdge("space1", EDGE, "c"));
        Assert.assertEquals(Map.of("space1/" + EDGE, Map.of("a", "new", "b", "new", "c", "new")),
                            this.stored);
    }

    @Test
    public void testOtherElementsDoNotWait() throws Exception {
        FutureTask<?> first = this.start(() -> this.updateVertex("space1", VERTEX, "a"));
        Assert.assertTrue(this.committing.await(10, TimeUnit.SECONDS));
        try {
            this.commitAtOnce();
            this.run(() -> this.updateVertex("space1", "\"2\"", "b"));
            this.run(() -> this.updateVertex("space1", "1", "b"));
            this.run(() -> this.updateVertex("space2", VERTEX, "b"));
            this.run(() -> this.updateEdge("space1", EDGE, "b"));
            Assert.assertFalse(first.isDone());
        } finally {
            this.commit.countDown();
        }
        first.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testFailedUpdatesFreeTheElement() throws Exception {
        this.commit.countDown();
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> this.updateVertex("space1", VERTEX, "unknown"));
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> this.updateEdge("space1", EDGE, "unknown"));
        Assert.assertThrows(NotFoundException.class,
                            () -> this.updateVertex("space1", "\"missing\"", "a"));
        Mockito.doThrow(new IllegalStateException("commit")).when(this.tx).commit();
        Assert.assertThrows(IllegalStateException.class,
                            () -> this.updateVertex("space1", VERTEX, "a"));
        Assert.assertThrows(IllegalStateException.class,
                            () -> this.updateEdge("space1", EDGE, "a"));

        // The lock is reentrant, so only another thread can show that it's free
        this.commitAtOnce();
        this.run(() -> this.updateVertex("space1", VERTEX, "a"));
        this.run(() -> this.updateEdge("space1", EDGE, "a"));
        Object locks = Whitebox.getInternalState(BatchAPI.class, "ROW_LOCKS");
        Assert.assertEquals(Map.of(), Whitebox.getInternalState(locks, "locks"));
    }

    @Test
    public void testInterruptEndsTheWait() throws Exception {
        FutureTask<?> first = this.start(() -> this.updateVertex("space1", VERTEX, "a"));
        Assert.assertTrue(this.committing.await(10, TimeUnit.SECONDS));
        FutureTask<?> second = new FutureTask<>(() -> {
            Assert.assertThrows(ServiceUnavailableException.class,
                                () -> this.updateVertex("space1", VERTEX, "b"));
            // The flag must not reach the code that writes the answer
            Assert.assertFalse(Thread.currentThread().isInterrupted());
            return null;
        });
        Thread thread = new Thread(second);
        thread.start();
        try {
            awaitWaiting(thread);
            thread.interrupt();
            second.get(10, TimeUnit.SECONDS);
        } finally {
            this.commit.countDown();
        }
        first.get(10, TimeUnit.SECONDS);
        Assert.assertEquals(Map.of("space1/S1", Map.of("a", "new")), this.stored);
    }

    @Test
    public void testTooManyWaitingUpdatesAreRefused() throws Exception {
        // Three requests are admitted: one works, one waits, one is for other elements
        Mockito.when(this.config.get(ServerOptions.MAX_WORKER_THREADS)).thenReturn(4);
        FutureTask<?> first = this.start(() -> this.updateVertex("space1", VERTEX, "a"));
        Assert.assertTrue(this.committing.await(10, TimeUnit.SECONDS));
        FutureTask<?> second = new FutureTask<>(() -> this.updateVertex("space1", VERTEX, "b"));
        Thread thread = new Thread(second);
        thread.start();
        try {
            awaitWaiting(thread);
            FutureTask<?> third = this.start(() -> this.updateVertex("space1", VERTEX, "c"));
            Throwable refused = Assert.assertThrows(ExecutionException.class,
                                                    () -> third.get(10, TimeUnit.SECONDS));
            Assert.assertEquals(ServiceUnavailableException.class, refused.getCause().getClass());
            Assert.assertFalse(first.isDone() || second.isDone());
        } finally {
            this.commit.countDown();
        }
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        Assert.assertEquals(Map.of("space1/S1", Map.of("a", "new", "b", "new")), this.stored);

        this.run(() -> this.updateVertex("space1", VERTEX, "c"));
        Assert.assertEquals(Map.of("space1/S1", Map.of("a", "new", "b", "new", "c", "new")),
                            this.stored);
    }

    /**
     * Start the other updates while the first one is in its commit.
     */
    private void updateTwice(Callable<?> first, Callable<?>... others) throws Exception {
        FutureTask<?> task = this.start(first);
        Assert.assertTrue(this.committing.await(10, TimeUnit.SECONDS));
        FutureTask<?>[] tasks = new FutureTask<?>[others.length];
        try {
            for (int i = 0; i < others.length; i++) {
                tasks[i] = new FutureTask<>(others[i]);
                Thread thread = new Thread(tasks[i]);
                thread.start();
                awaitWaiting(thread);
            }
        } finally {
            this.commit.countDown();
        }
        task.get(10, TimeUnit.SECONDS);
        for (FutureTask<?> other : tasks) {
            other.get(10, TimeUnit.SECONDS);
        }
    }

    private FutureTask<?> start(Callable<?> update) {
        FutureTask<?> task = new FutureTask<>(update);
        new Thread(task).start();
        return task;
    }

    private void commitAtOnce() {
        Mockito.doNothing().when(this.tx).commit();
    }

    private void run(Callable<?> update) throws Exception {
        this.start(update).get(10, TimeUnit.SECONDS);
    }

    private static void awaitWaiting(Thread thread) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (thread.getState() != Thread.State.WAITING && System.nanoTime() < end) {
            Thread.onSpinWait();
        }
        Assert.assertEquals(Thread.State.WAITING, thread.getState());
    }

    private Object updateVertex(String space, String id, String key) throws Exception {
        return this.update(new VertexAPI(), space, id, key);
    }

    private Object updateEdge(String space, String id, String key) throws Exception {
        return this.update(new EdgeAPI(), space, id, key);
    }

    private Object update(BatchAPI api, String space, String id, String key) throws Exception {
        for (Method method : api.getClass().getDeclaredMethods()) {
            // The batch update has the same name and five parameters
            if (method.getName().equals("update") && method.getParameterCount() == 7) {
                String body = "{\"properties\":{\"" + key + "\":\"new\"}}";
                Object element = JsonUtil.fromJson(body, method.getParameterTypes()[6]);
                try {
                    return method.invoke(api, this.config, this.manager, space, "graph", id,
                                         "append", element);
                } catch (InvocationTargetException e) {
                    throw (Exception) e.getCause();
                }
            }
        }
        throw new AssertionError("No single update in " + api.getClass());
    }

    private void mockGraph(String space) {
        FakeObjects objects = new FakeObjects();
        Id[] keys = {IdGenerator.of(1), IdGenerator.of(2), IdGenerator.of(3)};
        objects.newPropertyKey(keys[0], "a");
        objects.newPropertyKey(keys[1], "b");
        objects.newPropertyKey(keys[2], "c");
        objects.newPropertyKey(IdGenerator.of(4), "unknown");
        VertexLabel person = objects.newVertexLabel(IdGenerator.of(1), "person",
                                                    IdStrategy.CUSTOMIZE_STRING, keys);
        EdgeLabel knows = objects.newEdgeLabel(IdGenerator.of(1), "knows", Frequency.SINGLE,
                                               person.id(), person.id(), keys);

        HugeGraph graph = objects.graph();
        Mockito.when(this.manager.graph(space, "graph")).thenReturn(graph);
        Mockito.when(graph.spaceGraphName()).thenReturn(space + "-graph");
        Mockito.when(graph.tx()).thenReturn(this.tx);
        Mockito.when(graph.vertex(Mockito.any())).thenAnswer(call -> {
            Id id = call.getArgument(0);
            if (id.asString().equals("missing")) {
                throw new NotFoundException("Vertex '%s' does not exist", id);
            }
            HugeVertex vertex = this.read(HugeVertex.class, space + "/" + IdUtil.writeString(id));
            Mockito.doReturn(person).when(vertex).schemaLabel();
            return vertex;
        });
        Mockito.when(graph.edge(Mockito.any())).thenAnswer(call -> {
            Id id = HugeEdge.getIdValue(call.getArgument(0), false);
            HugeEdge edge = this.read(HugeEdge.class, space + "/" + id);
            Mockito.doReturn(knows).when(edge).schemaLabel();
            return edge;
        });
    }

    private <T extends HugeElement> T read(Class<T> type, String row) {
        Map<String, Object> copy = new TreeMap<>(this.stored.getOrDefault(row, Map.of()));
        this.store.set(() -> this.stored.put(row, copy));
        return Mockito.mock(type, call -> {
            if (call.getMethod().getName().equals("property")) {
                copy.put(call.getArgument(0), call.getArgument(1));
            }
            return null;
        });
    }
}
