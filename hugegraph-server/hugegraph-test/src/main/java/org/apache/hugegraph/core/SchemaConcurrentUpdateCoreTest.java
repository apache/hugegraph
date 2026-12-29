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

package org.apache.hugegraph.core;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.SchemaElement;
import org.apache.hugegraph.struct.schema.SchemaLabel;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.util.Events;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.hugegraph.util.LockUtil;
import org.junit.Before;
import org.junit.Test;

/**
 * Schema updates of the same element from several threads. Each test either
 * races some updates and checks that none is lost, or holds the lock of the
 * element to check that an update does nothing until it gets it.
 */
public class SchemaConcurrentUpdateCoreTest extends BaseCoreTest {

    private static final int THREADS = 8;
    private static final int ROUNDS = 20;
    private static final long TIMEOUT_SECONDS = 60L;

    @Before
    public void initSchema() {
        SchemaManager schema = graph().schema();
        for (int i = 0; i < THREADS; i++) {
            schema.propertyKey("p" + i).asText().create();
        }
        schema.propertyKey("name").asText().create();
        schema.vertexLabel("person").properties("name").create();
        schema.vertexLabel("software").properties("name").create();
        schema.edgeLabel("knows").link("person", "person")
              .properties("name").create();
        schema.indexLabel("personByName").onV("person").by("name")
              .secondary().create();
    }

    @Test
    public void testAppendVertexLabelConcurrently() throws Exception {
        for (int round = 0; round < ROUNDS; round++) {
            String label = "vl" + round;
            graph().schema().vertexLabel(label).properties("name").create();

            this.runConcurrently(i -> {
                VertexLabel appended = graph().schema().vertexLabel(label)
                                              .properties("p" + i)
                                              .nullableKeys("p" + i)
                                              .userdata("u" + i, i).append();
                // Like the REST API, read it while others may update it
                JsonUtil.toJson(appended);
            });

            this.clearSchemaCache();
            this.assertAllAppended(graph().vertexLabel(label));
        }
    }

    @Test
    public void testAppendEdgeLabelConcurrently() throws Exception {
        for (int round = 0; round < ROUNDS; round++) {
            String label = "el" + round;
            graph().schema().edgeLabel(label).link("person", "person")
                   .properties("name").create();

            this.runConcurrently(i -> {
                EdgeLabel appended = graph().schema().edgeLabel(label)
                                            .properties("p" + i)
                                            .nullableKeys("p" + i)
                                            .userdata("u" + i, i).append();
                JsonUtil.toJson(appended);
            });

            this.clearSchemaCache();
            this.assertAllAppended(graph().edgeLabel(label));
        }
    }

    @Test
    public void testCreateSubEdgeLabelsConcurrently() throws Exception {
        SchemaManager schema = graph().schema();
        Set<Pair<Id, Id>> links = new HashSet<>();
        for (int i = 0; i < THREADS; i++) {
            Id id = schema.vertexLabel("v" + i).properties("name")
                          .create().id();
            links.add(Pair.of(id, id));
        }

        for (int round = 0; round < ROUNDS; round++) {
            String father = "father" + round;
            schema.edgeLabel(father).asBase().create();

            this.runConcurrently(i -> {
                graph().schema().edgeLabel(father + "-" + i).withBase(father)
                       .link("v" + i, "v" + i).create();
            });

            if (!"memory".equals(graph().backend())) {
                // The memory store keeps one link at most
                this.clearSchemaCache();
            }
            Assert.assertEquals(links, graph().edgeLabel(father).links());
        }
    }

    @Test
    public void testUpdateVertexLabelInLock() throws Exception {
        this.assertUpdateInLock(() -> graph().vertexLabel("person"), () -> {
            graph().schema().vertexLabel("person").userdata("k", "v").append();
        }, () -> {
            graph().schema().vertexLabel("person").userdata("k", "").eliminate();
        });
    }

    @Test
    public void testUpdateEdgeLabelInLock() throws Exception {
        this.assertUpdateInLock(() -> graph().edgeLabel("knows"), () -> {
            graph().schema().edgeLabel("knows").userdata("k", "v").append();
        }, () -> {
            graph().schema().edgeLabel("knows").userdata("k", "").eliminate();
        });
    }

    @Test
    public void testUpdatePropertyKeyInLock() throws Exception {
        this.assertUpdateInLock(() -> graph().propertyKey("name"), () -> {
            graph().schema().propertyKey("name").userdata("k", "v").append();
        }, () -> {
            graph().schema().propertyKey("name").userdata("k", "").eliminate();
        });
    }

    @Test
    public void testUpdateIndexLabelInLock() throws Exception {
        this.assertUpdateInLock(() -> graph().indexLabel("personByName"), () -> {
            graph().schema().indexLabel("personByName")
                   .userdata("k", "v").append();
        }, () -> {
            graph().schema().indexLabel("personByName")
                   .userdata("k", "").eliminate();
        });
    }

    @Test
    public void testUpdateFatherOfNewSubEdgeLabelInLock() throws Exception {
        graph().schema().edgeLabel("father").asBase().create();

        this.runWhileLocked(graph().edgeLabel("father"), () -> {
            graph().schema().edgeLabel("sub").withBase("father")
                   .link("person", "software").create();
        }, () -> {
            Assert.assertEquals(0, graph().edgeLabel("father").links().size());
        });

        Assert.assertEquals(1, graph().edgeLabel("father").links().size());
    }

    @Test
    public void testAppendToReloadedVertexLabel() throws Exception {
        this.runWhileLocked(graph().vertexLabel("software"), () -> {
            graph().schema().vertexLabel("software")
                   .userdata("k1", "v1").append();
        }, () -> {
            // Let the cache hold another object, and change that one
            this.clearSchemaCache();
            graph().schema().vertexLabel("software")
                   .userdata("k2", "v2").append();
        });

        this.clearSchemaCache();
        VertexLabel label = graph().vertexLabel("software");
        Assert.assertEquals("v1", label.userdata().get("k1"));
        Assert.assertEquals("v2", label.userdata().get("k2"));
    }

    @Test
    public void testAppendToRecreatedVertexLabel() throws Exception {
        VertexLabel old = graph().vertexLabel("software");
        this.runWhileLocked(old, () -> {
            graph().schema().vertexLabel("software")
                   .userdata("k", "v").append();
        }, () -> {
            params().schemaTransaction().removeSchema(old);
            graph().schema().vertexLabel("software").properties("name").create();
        });

        this.clearSchemaCache();
        VertexLabel label = graph().vertexLabel("software");
        Assert.assertNotEquals(old.id(), label.id());
        Assert.assertEquals("v", label.userdata().get("k"));
    }

    @Test
    public void testAppendToRemovedVertexLabel() {
        VertexLabel old = graph().vertexLabel("software");
        Assert.assertThrows(ExecutionException.class, () -> {
            this.runWhileLocked(old, () -> {
                graph().schema().vertexLabel("software")
                       .userdata("k", "v").append();
            }, () -> {
                params().schemaTransaction().removeSchema(old);
            });
        }, e -> {
            Assert.assertInstanceOf(NotFoundException.class, e.getCause());
            Assert.assertContains("Can't update vertex label 'software' " +
                                  "since it doesn't exist",
                                  e.getCause().getMessage());
        });
        Assert.assertFalse(graph().existsVertexLabel("software"));
    }

    private void assertAllAppended(SchemaLabel label) {
        Assert.assertEquals(THREADS + 1, label.properties().size());
        Assert.assertEquals(THREADS, label.nullableKeys().size());
        for (int i = 0; i < THREADS; i++) {
            Id key = graph().propertyKey("p" + i).id();
            Assert.assertTrue(label.properties().contains(key));
            Assert.assertTrue(label.nullableKeys().contains(key));
            Assert.assertEquals(i, label.userdata().get("u" + i));
        }
    }

    private void assertUpdateInLock(Supplier<SchemaElement> schema,
                                    Runnable append,
                                    Runnable eliminate) throws Exception {
        // Get it each time, since the schema cache may be cleared at any time
        this.runWhileLocked(schema.get(), append, () -> {
            Assert.assertFalse(schema.get().userdata().containsKey("k"));
        });
        Assert.assertEquals("v", schema.get().userdata().get("k"));

        this.runWhileLocked(schema.get(), eliminate, () -> {
            Assert.assertEquals("v", schema.get().userdata().get("k"));
        });
        Assert.assertFalse(schema.get().userdata().containsKey("k"));
    }

    /**
     * Start the update in another thread while this thread holds the lock of
     * the schema, call whileWaiting once the update waits for that lock, then
     * release the lock and let the update finish.
     */
    private void runWhileLocked(SchemaElement schema, Runnable update,
                                Runnable whileWaiting) throws Exception {
        FutureTask<Void> task;
        LockUtil.Locks locks = new LockUtil.Locks(graph().spaceGraphName());
        try {
            locks.lockWrites(LockUtil.hugeType2Group(schema.type()),
                             schema.id());
            task = this.taskOf(update);
            Thread thread = new Thread(task);
            thread.start();
            this.waitUntilLocking(thread);
            whileWaiting.run();
        } finally {
            locks.unlock();
        }
        task.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private void waitUntilLocking(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() +
                        TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (thread.getState() != Thread.State.TIMED_WAITING ||
               Arrays.stream(thread.getStackTrace()).noneMatch(
                       e -> e.getClassName().equals(LockUtil.class.getName()))) {
            Assert.assertTrue("The update should wait for the lock",
                              thread.isAlive() && System.nanoTime() < deadline);
            Thread.sleep(1L);
        }
    }

    private void runConcurrently(IntConsumer update) throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(THREADS);
        List<FutureTask<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < THREADS; i++) {
            int index = i;
            FutureTask<Void> task = this.taskOf(() -> {
                try {
                    barrier.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                update.accept(index);
            });
            tasks.add(task);
            new Thread(task).start();
        }
        for (FutureTask<Void> task : tasks) {
            task.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private FutureTask<Void> taskOf(Runnable update) {
        return new FutureTask<>(() -> {
            try {
                update.run();
            } finally {
                params().closeTx();
            }
        }, null);
    }

    private void clearSchemaCache() {
        params().schemaEventHub().call(Events.CACHE, "clear", null);
    }
}
