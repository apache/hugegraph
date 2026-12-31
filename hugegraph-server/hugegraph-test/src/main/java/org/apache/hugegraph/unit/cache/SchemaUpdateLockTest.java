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

package org.apache.hugegraph.unit.cache;

import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.CachedSchemaTransactionV2;
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.backend.tx.IdCounter;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.exception.ExistedException;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.exception.NotAllowException;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.PdMetaDriver;
import org.apache.hugegraph.meta.managers.GraphMetaManager;
import org.apache.hugegraph.meta.managers.SchemaMetaManager;
import org.apache.hugegraph.schema.builder.EdgeLabelBuilder;
import org.apache.hugegraph.schema.builder.IndexLabelBuilder;
import org.apache.hugegraph.schema.builder.PropertyKeyBuilder;
import org.apache.hugegraph.schema.builder.VertexLabelBuilder;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaElement;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.Frequency;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.type.define.IndexType;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.hugegraph.util.LockUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

/**
 * Two Servers that change the same schema element one after the other. This
 * Server has the element in its cache. The other Server is a second schema
 * manager that writes to the same store, and its clear event never arrives.
 */
public class SchemaUpdateLockTest extends BaseUnitTest {

    private static final String GRAPH_SPACE = "DEFAULT";
    private static final String CLUSTER = "hg";
    private static final long WAIT_SECONDS = 20L;
    private static final AtomicInteger GRAPHS = new AtomicInteger();

    private static final Id A = IdGenerator.of(1);
    private static final Id B = IdGenerator.of(2);
    private static final Id C = IdGenerator.of(3);
    private static final Id LABEL = IdGenerator.of(11);
    private static final Id EDGE_LABEL = IdGenerator.of(12);
    private static final Id INDEX_1 = IdGenerator.of(21);
    private static final Id INDEX_2 = IdGenerator.of(22);

    private String graphName;
    private String spaceGraph;
    private FakeObjects objects;
    private HugeGraph graph;
    private HugeGraphParams params;
    private Object originalPublisher;
    private Object originalGraphMeta;
    private boolean originalRegistered;
    private ExecutorService executor;
    private SharedStore store;
    private SchemaMetaManager otherServer;
    private CachedSchemaTransactionV2 tx;

    @Before
    public void setup() {
        this.graphName = "v2lock" + GRAPHS.incrementAndGet();
        this.spaceGraph = GRAPH_SPACE + "-" + this.graphName;
        this.objects = new FakeObjects(this.graphName);
        this.graph = this.objects.graph();
        Mockito.doReturn(GRAPH_SPACE).when(this.graph).graphSpace();
        Mockito.doReturn(this.spaceGraph).when(this.graph).spaceGraphName();

        BackendStore backendStore = Mockito.mock(BackendStore.class);
        Mockito.doReturn(Mockito.mock(BackendStoreProvider.class))
               .when(backendStore).provider();
        this.params = Mockito.mock(HugeGraphParams.class);
        Mockito.doReturn(this.graph).when(this.params).graph();
        Mockito.doReturn(this.graphName).when(this.params).name();
        Mockito.doReturn(this.spaceGraph).when(this.params).spaceGraphName();
        Mockito.doReturn(this.graph.configuration()).when(this.params).configuration();
        Mockito.doReturn(new EventHub("schema-" + this.graphName))
               .when(this.params).schemaEventHub();
        Mockito.doReturn(backendStore).when(this.params).loadGraphStore();

        LockUtil.init(this.spaceGraph);
        this.executor = Executors.newCachedThreadPool();
        this.store = new SharedStore();
        this.otherServer = new SchemaMetaManager(this.store.driver, CLUSTER, this.graph);

        // There is no PD: don't register the meta watch, and drop all events
        this.originalGraphMeta = Whitebox.getInternalState(MetaManager.instance(),
                                                           "graphMetaManager");
        Whitebox.setInternalState(MetaManager.instance(), "graphMetaManager",
                                  Mockito.mock(GraphMetaManager.class));
        this.originalRegistered = registeredFlag().getAndSet(true);
        this.originalPublisher = Whitebox.getInternalState(
                CachedSchemaTransactionV2.class, "clearEventPublisher");
        BiConsumer<String, String> publisher = (graphSpace, graph) -> { };
        Whitebox.setInternalState(CachedSchemaTransactionV2.class,
                                  "clearEventPublisher", publisher);

        this.tx = new CachedSchemaTransactionV2(this.store.driver, CLUSTER, this.params);
        this.saveThroughTx();

        this.tx.addPropertyKey(this.objects.newPropertyKey(A, "a"));
        this.tx.addPropertyKey(this.objects.newPropertyKey(B, "b"));
        this.tx.addPropertyKey(this.objects.newPropertyKey(C, "c"));
        this.tx.addVertexLabel(this.objects.newVertexLabel(
                LABEL, "person", IdStrategy.CUSTOMIZE_STRING, A));
        this.tx.addEdgeLabel(this.objects.newEdgeLabel(
                EDGE_LABEL, "knows", Frequency.SINGLE, LABEL, LABEL, A));
        this.tx.addIndexLabel(this.tx.getVertexLabel(LABEL), this.indexLabel(INDEX_1, "i1"));
    }

    @After
    public void teardown() throws Exception {
        try {
            this.executor.shutdownNow();
            Assert.assertTrue(this.executor.awaitTermination(WAIT_SECONDS,
                                                             TimeUnit.SECONDS));
            this.tx.close();
            CachedSchemaTransactionV2.closeGraph(this.params);
        } finally {
            Whitebox.setInternalState(CachedSchemaTransactionV2.class,
                                      "clearEventPublisher", this.originalPublisher);
            registeredFlag().set(this.originalRegistered);
            Whitebox.setInternalState(MetaManager.instance(), "graphMetaManager",
                                      this.originalGraphMeta);
            LockUtil.destroy(this.spaceGraph);
        }
    }

    @Test
    public void testAppendKeepsThePropertyOfAnotherServer() {
        VertexLabel other = this.storedVertexLabel();
        other.nullableKey(B);
        other.property(B);
        this.otherServer.addVertexLabel(GRAPH_SPACE, this.graphName, other);

        new VertexLabelBuilder(this.tx, this.graph, "person")
                .properties("c").nullableKeys("c").append();

        Assert.assertEquals(ImmutableSet.of(A, B, C),
                            this.storedVertexLabel().properties());
        Assert.assertEquals(ImmutableSet.of(B, C),
                            this.storedVertexLabel().nullableKeys());
        // This Server also uses the new version from now on
        Assert.assertEquals(ImmutableSet.of(A, B, C),
                            this.tx.getVertexLabel(LABEL).properties());
        Assert.assertEquals(ImmutableSet.of(A, B, C),
                            this.tx.getVertexLabel("person").properties());

        EdgeLabel otherEdge = this.otherServer.getEdgeLabel(GRAPH_SPACE, this.graphName,
                                                            EDGE_LABEL);
        otherEdge.nullableKey(B);
        otherEdge.property(B);
        this.otherServer.addEdgeLabel(GRAPH_SPACE, this.graphName, otherEdge);

        new EdgeLabelBuilder(this.tx, this.graph, "knows")
                .properties("c").nullableKeys("c").append();

        Assert.assertEquals(ImmutableSet.of(A, B, C),
                            this.otherServer.getEdgeLabel(GRAPH_SPACE, this.graphName,
                                                          EDGE_LABEL).properties());
    }

    @Test
    public void testNullableKeyOfAPropertyThatAnotherServerAdded() {
        VertexLabel other = this.storedVertexLabel();
        other.property(B);
        this.otherServer.addVertexLabel(GRAPH_SPACE, this.graphName, other);

        // The checks of the update must see the new property too
        new VertexLabelBuilder(this.tx, this.graph, "person").nullableKeys("b").append();

        Assert.assertEquals(ImmutableSet.of(B), this.storedVertexLabel().nullableKeys());
    }

    @Test
    public void testUserdataKeepsTheChangeOfAnotherServer() {
        for (HugeType type : new HugeType[]{HugeType.PROPERTY_KEY, HugeType.VERTEX_LABEL,
                                            HugeType.EDGE_LABEL, HugeType.INDEX_LABEL}) {
            this.changeOnOtherServer(type, element -> element.userdata("other", 1));
            this.update(type, "mine", 2, true);
            Map<String, Object> userdata = this.stored(type).userdata();
            Assert.assertEquals(type.name(), 1, userdata.get("other"));
            Assert.assertEquals(type.name(), 2, userdata.get("mine"));

            this.changeOnOtherServer(type, element -> element.userdata("other", 3));
            this.update(type, "mine", 2, false);
            userdata = this.stored(type).userdata();
            Assert.assertEquals(type.name(), 3, userdata.get("other"));
            Assert.assertFalse(type.name(), userdata.containsKey("mine"));
        }
    }

    @Test
    public void testObjectInUseGetsTheChangeOfItsOwnServer() {
        for (HugeType type : new HugeType[]{HugeType.PROPERTY_KEY, HugeType.VERTEX_LABEL,
                                            HugeType.EDGE_LABEL, HugeType.INDEX_LABEL}) {
            // A cached vertex or edge, for example, goes on with this object
            SchemaElement inUse = this.cached(type);
            this.update(type, "one", 1, true);
            // PD gives these back as other types
            this.update(type, "long", 1L, true);
            this.update(type, "decimal", new BigDecimal("1.5"), true);
            this.update(type, "date", new Date(), true);
            this.update(type, "two", 2, true);
            Assert.assertEquals(type.name(), 1, inUse.userdata().get("one"));
            Assert.assertEquals(type.name(), 2, inUse.userdata().get("two"));
            Assert.assertSame(type.name(), inUse, this.cached(type));
        }

        VertexLabel inUse = this.tx.getVertexLabel(LABEL);
        new VertexLabelBuilder(this.tx, this.graph, "person")
                .properties("c").nullableKeys("c").append();
        Assert.assertEquals(ImmutableSet.of(A, C), inUse.properties());
    }

    @Test
    public void testIndexListAndStatusKeepTheChangeOfAnotherServer() {
        VertexLabel old = this.tx.getVertexLabel(LABEL);
        IndexLabel index1 = this.tx.getIndexLabel(INDEX_1);
        IndexLabel index2 = this.indexLabel(INDEX_2, "i2");

        // Another Server adds an index, this Server adds one from its old copy
        this.changeOnOtherServer(HugeType.VERTEX_LABEL, label -> {
            ((VertexLabel) label).addIndexLabel(IdGenerator.of(23));
        });
        this.tx.addIndexLabel(old, index2);
        Assert.assertEquals(ImmutableSet.of(INDEX_1, INDEX_2, IdGenerator.of(23)),
                            this.storedVertexLabel().indexLabels());

        this.changeOnOtherServer(HugeType.VERTEX_LABEL, label -> {
            ((VertexLabel) label).property(B);
        });
        this.tx.removeIndexLabelFromBaseLabel(index1);
        Assert.assertEquals(ImmutableSet.of(INDEX_2, IdGenerator.of(23)),
                            this.storedVertexLabel().indexLabels());
        Assert.assertEquals(ImmutableSet.of(A, B), this.storedVertexLabel().properties());

        this.changeOnOtherServer(HugeType.VERTEX_LABEL, label -> label.userdata("other", 1));
        this.tx.updateSchemaStatus(old, SchemaStatus.DELETING);
        Assert.assertEquals(SchemaStatus.DELETING, this.storedVertexLabel().status());
        Assert.assertEquals(1, this.storedVertexLabel().userdata().get("other"));
        // The job that asked for it goes on with its own copy
        Assert.assertEquals(SchemaStatus.DELETING, old.status());
    }

    @Test
    public void testIndexIsNotSavedIfItsLabelCanNotBeLocked() {
        VertexLabel label = this.tx.getVertexLabel(LABEL);
        this.store.failLock = true;
        Assert.assertThrows(HugeException.class, () -> {
            this.tx.addIndexLabel(label, this.indexLabel(INDEX_2, "i2"));
        });
        this.store.failLock = false;
        Assert.assertNull(this.otherServer.getIndexLabel(GRAPH_SPACE, this.graphName,
                                                         INDEX_2));
        Assert.assertNull(this.tx.getIndexLabel("i2"));

        // So it can be created again
        this.tx.addIndexLabel(label, this.indexLabel(INDEX_2, "i2"));
        Assert.assertEquals(ImmutableSet.of(INDEX_1, INDEX_2),
                            this.storedVertexLabel().indexLabels());

        // Another Server removes the label and has read its index list already
        this.changeOnOtherServer(HugeType.VERTEX_LABEL,
                                 stored -> stored.status(SchemaStatus.DELETING));
        Id index3 = IdGenerator.of(23);
        Assert.assertThrows(NotAllowException.class, () -> {
            this.tx.addIndexLabel(label, this.indexLabel(index3, "i3"));
        });
        Assert.assertNull(this.otherServer.getIndexLabel(GRAPH_SPACE, this.graphName,
                                                         index3));
    }

    @Test
    public void testIndexIsReplacedOnlyAfterTheNewOneIsSaved() throws Exception {
        IndexLabel.Builder builder = this.indexThatReplacesTheFirst(this.tx).rebuild(false);
        // The indexes of the label at the moment of each removal
        List<Set<Id>> atRemoval = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(invocation -> {
            Assert.assertEquals(INDEX_1, invocation.getArgument(0));
            atRemoval.add(this.storedVertexLabel().indexLabels());
            return IdGenerator.of(1);
        }).when(this.graph).removeIndexLabel(Mockito.any());

        // The label stays locked by another Server until this one gives up
        String key = "VERTEX_LABEL/ID/" + LABEL.asString();
        this.store.lockByOtherServer(key);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                builder.createWithTask();
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        thread.start();
        this.store.awaitRefusedLock(key);
        thread.interrupt();
        thread.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        this.store.unlockByOtherServer();
        Assert.assertContains("Interrupted while waiting", failure.get().getMessage());
        Assert.assertEquals(ImmutableList.of(), atRemoval);
        Assert.assertEquals(ImmutableSet.of(INDEX_1), this.storedVertexLabel().indexLabels());

        Assert.assertEquals(IdGenerator.ZERO, builder.createWithTask().task());
        Assert.assertEquals(ImmutableList.of(ImmutableSet.of(INDEX_1, INDEX_2)), atRemoval);
    }

    @Test
    public void testNewIndexStaysIfTheOldOneCanNotBeRemoved() {
        // For example because another Server has removed it by now
        Mockito.doThrow(new IllegalArgumentException("Schema can't be null"))
               .when(this.graph).removeIndexLabel(Mockito.any());

        this.indexThatReplacesTheFirst(this.tx).rebuild(false).createWithTask();

        Assert.assertEquals(ImmutableSet.of(INDEX_1, INDEX_2),
                            this.storedVertexLabel().indexLabels());
        Assert.assertEquals(SchemaStatus.CREATED, this.tx.getIndexLabel("i2").status());
    }

    @Test
    public void testRebuildWaitsForTheRemovalOfTheReplacedIndex() {
        Mockito.doAnswer(invocation -> {
            Assert.assertEquals(ImmutableSet.of(INDEX_1, INDEX_2),
                                this.storedVertexLabel().indexLabels());
            return IdGenerator.of(1);
        }).when(this.graph).removeIndexLabel(INDEX_1);

        this.checkRebuildDependsOn(ImmutableSet.of(IdGenerator.of(1)));
    }

    @Test
    public void testRebuildStartsIfTheOldIndexCanNotBeRemoved() {
        Mockito.doThrow(new IllegalArgumentException("Schema can't be null"))
               .when(this.graph).removeIndexLabel(Mockito.any());

        this.checkRebuildDependsOn(ImmutableSet.of());
        Assert.assertEquals(SchemaStatus.CREATING, this.tx.getIndexLabel("i2").status());
    }

    @Test
    public void testUpdateWaitsForTheServerThatHasTheLock() throws Exception {
        String key = "VERTEX_LABEL/ID/" + LABEL.asString();
        this.store.lockByOtherServer(key);
        Future<?> append = this.executor.submit(() -> {
            new VertexLabelBuilder(this.tx, this.graph, "person")
                    .properties("c").nullableKeys("c").append();
        });
        this.store.awaitRefusedLock(key);

        // Another element isn't blocked
        this.update(HugeType.EDGE_LABEL, "mine", 2, true);

        // The other Server saves its change and unlocks
        Assert.assertFalse(append.isDone());
        this.changeOnOtherServer(HugeType.VERTEX_LABEL, label -> {
            ((VertexLabel) label).property(B);
        });
        this.store.unlockByOtherServer();

        append.get(WAIT_SECONDS, TimeUnit.SECONDS);
        Assert.assertEquals(ImmutableSet.of(A, B, C),
                            this.storedVertexLabel().properties());
        Assert.assertTrue(this.store.locks.isEmpty());
    }

    @Test
    public void testWaitForTheLockCanBeInterrupted() throws Exception {
        String key = "VERTEX_LABEL/ID/" + LABEL.asString();
        this.store.lockByOtherServer(key);
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread thread = new Thread(() -> {
            try {
                this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
            } catch (HugeException e) {
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        thread.start();
        this.store.awaitRefusedLock(key);
        thread.interrupt();
        thread.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        Assert.assertTrue(interrupted.get());
        this.store.unlockByOtherServer();

        // The lock inside this Server is free again
        this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
        Assert.assertEquals(2, this.storedVertexLabel().userdata().get("mine"));
    }

    @Test
    public void testElementThatAnotherServerRemovedIsNotSavedAgain() {
        VertexLabel old = this.tx.getVertexLabel(LABEL);
        this.otherServer.removeVertexLabel(GRAPH_SPACE, this.graphName, LABEL);

        Assert.assertThrows(NotFoundException.class, () -> {
            this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
        });
        this.tx.updateSchemaStatus(old, SchemaStatus.DELETING);
        Assert.assertThrows(NotFoundException.class, () -> {
            this.tx.addIndexLabel(old, this.indexLabel(INDEX_2, "i2"));
        });
        this.tx.removeSchema(old);

        Assert.assertNull(this.storedVertexLabel());
        Assert.assertNull(this.tx.getVertexLabel("person"));
        // No index label is left without its base label
        Assert.assertNull(this.otherServer.getIndexLabel(GRAPH_SPACE, this.graphName,
                                                         INDEX_2));
        Assert.assertTrue(this.store.locks.isEmpty());
    }

    @Test
    public void testNameThatAnotherServerCreatesOrRemoves() throws Exception {
        String key = "VERTEX_LABEL/NAME/city";
        this.store.lockByOtherServer(key);
        Future<?> create = this.executor.submit(() -> {
            new VertexLabelBuilder(this.tx, this.graph, "city")
                    .useCustomizeStringId().create();
        });
        this.store.awaitRefusedLock(key);
        VertexLabel other = new VertexLabel(this.graph, IdGenerator.of(13), "city");
        this.otherServer.addVertexLabel(GRAPH_SPACE, this.graphName, other);
        this.store.unlockByOtherServer();
        Assert.assertThrows(ExistedException.class, () -> {
            try {
                create.get(WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw e.getCause();
            }
        });

        // Removed by the other Server: the cached copy doesn't count
        Assert.assertNotNull(this.tx.getVertexLabel("city"));
        this.otherServer.removeVertexLabel(GRAPH_SPACE, this.graphName, IdGenerator.of(13));
        Supplier<VertexLabel> lookup = () -> this.tx.getVertexLabel("city");
        Assert.assertNull(this.tx.createLocked(HugeType.VERTEX_LABEL, "city", lookup));

        // PD splits lock keys at '@', which a name can contain
        Assert.assertTrue(this.tx.createLocked(HugeType.VERTEX_LABEL, "a@b", () -> {
            return this.store.locks.keySet().stream().allMatch(
                   lock -> lock.endsWith("/VERTEX_LABEL/NAME/a#b"));
        }));
    }

    @Test
    public void testFailedOrLateChangeIsNotSaved() throws Exception {
        // PD can't be reached
        this.store.failLock = true;
        Assert.assertThrows(HugeException.class, () -> {
            this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
        });
        this.store.failLock = false;
        Assert.assertFalse(this.storedVertexLabel().userdata().containsKey("mine"));

        // This Server stopped for longer than it may use the lock
        Class<?> lock = Class.forName("org.apache.hugegraph.backend.tx.SchemaLock");
        ThreadLocal<Long> deadline = Whitebox.getInternalState(lock, "UPDATE_DEADLINE");
        ThreadLocal<Long> createDeadline = Whitebox.getInternalState(lock,
                                                                     "CREATE_DEADLINE");
        VertexLabel label = this.tx.getVertexLabel(LABEL);
        Assert.assertThrows(HugeException.class, () -> {
            this.tx.updateLocked(label, () -> {
                deadline.set(System.nanoTime() - 1L);
                VertexLabel late = this.tx.getVertexLabel(LABEL);
                late.userdata("mine", 2);
                this.tx.updateVertexLabel(late);
                return null;
            });
        }, e -> Assert.assertContains("was not saved", e.getMessage()));
        Assert.assertFalse(this.storedVertexLabel().userdata().containsKey("mine"));
        Assert.assertFalse(this.tx.getVertexLabel(LABEL).userdata().containsKey("mine"));

        // The same for a creation, also when it changes another element
        Id city = IdGenerator.of(13);
        Assert.assertThrows(HugeException.class, () -> {
            this.tx.createLocked(HugeType.VERTEX_LABEL, "city", () -> {
                createDeadline.set(System.nanoTime() - 1L);
                this.tx.addVertexLabel(new VertexLabel(this.graph, city, "city"));
                return null;
            });
        }, e -> Assert.assertContains("was not saved", e.getMessage()));
        Assert.assertNull(this.otherServer.getVertexLabel(GRAPH_SPACE, this.graphName, city));
        Assert.assertThrows(HugeException.class, () -> {
            this.tx.createLocked(HugeType.INDEX_LABEL, "i2", () -> {
                createDeadline.set(System.nanoTime() - 1L);
                // The status of an index whose rebuild task can't be started
                this.tx.updateSchemaStatus(this.tx.getIndexLabel(INDEX_1),
                                           SchemaStatus.INVALID);
                this.tx.addIndexLabel(this.tx.getVertexLabel(LABEL),
                                      this.indexLabel(INDEX_2, "i2"));
                return null;
            });
        }, e -> Assert.assertContains("was not saved", e.getMessage()));
        Assert.assertNull(this.otherServer.getIndexLabel(GRAPH_SPACE, this.graphName,
                                                         INDEX_2));
        Assert.assertEquals(SchemaStatus.INVALID,
                            this.stored(HugeType.INDEX_LABEL).status());
        Assert.assertEquals(ImmutableSet.of(INDEX_1), this.storedVertexLabel().indexLabels());
        Assert.assertNull(deadline.get());
        Assert.assertNull(createDeadline.get());

        // None of them blocks the next update
        Assert.assertTrue(this.store.locks.isEmpty());
        this.store.failUnlock = true;
        this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
        this.store.failUnlock = false;
        this.update(HugeType.VERTEX_LABEL, "more", 3, true);
        Assert.assertEquals(2, this.storedVertexLabel().userdata().get("mine"));
        Assert.assertEquals(3, this.storedVertexLabel().userdata().get("more"));
    }

    @Test
    public void testReadsTakeNoLock() {
        this.store.acquired.set(0);
        this.tx.getVertexLabel(LABEL);
        this.tx.getVertexLabel("person");
        this.tx.getVertexLabels();
        this.tx.clearCache(false);
        this.tx.getVertexLabel("person");
        Assert.assertEquals(0, this.store.acquired.get());

        this.update(HugeType.VERTEX_LABEL, "mine", 2, true);
        Assert.assertEquals(1, this.store.acquired.get());
    }

    // ------------------------------------------------------------ helpers

    private static AtomicBoolean registeredFlag() {
        return Whitebox.getInternalState(CachedSchemaTransactionV2.class,
                                         "metaEventListenerRegistered");
    }

    // The builders save through the graph
    private void saveThroughTx() {
        Mockito.doAnswer(invocation -> {
            this.tx.updatePropertyKey(invocation.getArgument(0));
            return null;
        }).when(this.graph).updatePropertyKey(Mockito.any());
        Mockito.doAnswer(invocation -> {
            this.tx.updateVertexLabel(invocation.getArgument(0));
            return null;
        }).when(this.graph).updateVertexLabel(Mockito.any());
        Mockito.doAnswer(invocation -> {
            this.tx.updateEdgeLabel(invocation.getArgument(0));
            return null;
        }).when(this.graph).updateEdgeLabel(Mockito.any());
        Mockito.doAnswer(invocation -> {
            this.tx.updateIndexLabel(invocation.getArgument(0));
            return null;
        }).when(this.graph).updateIndexLabel(Mockito.any());
        Mockito.doAnswer(invocation -> {
            this.tx.addIndexLabel(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(this.graph).addIndexLabel(Mockito.any(), Mockito.any());
        Mockito.doAnswer(invocation -> this.tx.getIndexLabel(invocation.<Id>getArgument(0)))
               .when(this.graph).indexLabel(Mockito.any(Id.class));
        Mockito.doAnswer(invocation -> this.tx.getVertexLabel(invocation.<String>getArgument(0)))
               .when(this.graph).vertexLabel(Mockito.anyString());
        Mockito.doAnswer(invocation -> this.tx.getPropertyKey(invocation.<String>getArgument(0)))
               .when(this.graph).propertyKey(Mockito.anyString());
        Mockito.doCallRealMethod().when(this.graph).mapPkId2Name(Mockito.anyCollection());
    }

    private IndexLabel indexLabel(Id id, String name) {
        return this.objects.newIndexLabel(id, name, HugeType.VERTEX_LABEL, LABEL,
                                          IndexType.SECONDARY, A);
    }

    // An index on (a, b) replaces the one on (a)
    private IndexLabel.Builder indexThatReplacesTheFirst(CachedSchemaTransactionV2 tx) {
        this.changeOnOtherServer(HugeType.VERTEX_LABEL,
                                 label -> ((VertexLabel) label).property(B));
        this.tx.clearCache(false);
        IdCounter ids = Mockito.mock(IdCounter.class);
        Mockito.doReturn(INDEX_2).when(ids).nextId(HugeType.INDEX_LABEL);
        Whitebox.setInternalState(tx, "idCounter", ids);
        return new IndexLabelBuilder(tx, this.graph, "i2")
                .onV("person").by("a", "b").secondary();
    }

    private void checkRebuildDependsOn(Set<Id> removeTasks) {
        Id rebuildTask = IdGenerator.of(2);
        CachedSchemaTransactionV2 spy = Mockito.spy(this.tx);
        Mockito.doReturn(rebuildTask).when(spy).rebuildIndex(Mockito.any(), Mockito.any());

        Assert.assertEquals(rebuildTask,
                            this.indexThatReplacesTheFirst(spy).createWithTask().task());
        Mockito.verify(spy).rebuildIndex(Mockito.any(), Mockito.eq(removeTasks));
    }

    private void update(HugeType type, String key, Object value, boolean append) {
        switch (type) {
            case PROPERTY_KEY: {
                PropertyKey.Builder builder = new PropertyKeyBuilder(this.tx, this.graph, "a")
                        .userdata(key, value);
                Object ignored = append ? builder.append() : builder.eliminate();
                break;
            }
            case VERTEX_LABEL: {
                VertexLabel.Builder builder = new VertexLabelBuilder(
                        this.tx, this.graph, "person").userdata(key, value);
                Object ignored = append ? builder.append() : builder.eliminate();
                break;
            }
            case EDGE_LABEL: {
                EdgeLabel.Builder builder = new EdgeLabelBuilder(
                        this.tx, this.graph, "knows").userdata(key, value);
                Object ignored = append ? builder.append() : builder.eliminate();
                break;
            }
            default: {
                IndexLabel.Builder builder = new IndexLabelBuilder(
                        this.tx, this.graph, "i1").userdata(key, value);
                Object ignored = append ? builder.append() : builder.eliminate();
                break;
            }
        }
    }

    private VertexLabel storedVertexLabel() {
        return (VertexLabel) this.stored(HugeType.VERTEX_LABEL);
    }

    private SchemaElement cached(HugeType type) {
        return switch (type) {
            case PROPERTY_KEY -> this.tx.getPropertyKey(A);
            case VERTEX_LABEL -> this.tx.getVertexLabel(LABEL);
            case EDGE_LABEL -> this.tx.getEdgeLabel(EDGE_LABEL);
            default -> this.tx.getIndexLabel(INDEX_1);
        };
    }

    private SchemaElement stored(HugeType type) {
        return switch (type) {
            case PROPERTY_KEY -> this.otherServer.getPropertyKey(GRAPH_SPACE, this.graphName, A);
            case VERTEX_LABEL -> this.otherServer.getVertexLabel(GRAPH_SPACE, this.graphName,
                                                                 LABEL);
            case EDGE_LABEL -> this.otherServer.getEdgeLabel(GRAPH_SPACE, this.graphName,
                                                             EDGE_LABEL);
            default -> this.otherServer.getIndexLabel(GRAPH_SPACE, this.graphName, INDEX_1);
        };
    }

    private void changeOnOtherServer(HugeType type, Consumer<SchemaElement> change) {
        SchemaElement element = this.stored(type);
        change.accept(element);
        switch (type) {
            case PROPERTY_KEY:
                this.otherServer.addPropertyKey(GRAPH_SPACE, this.graphName,
                                                (PropertyKey) element);
                break;
            case VERTEX_LABEL:
                this.otherServer.addVertexLabel(GRAPH_SPACE, this.graphName,
                                                (VertexLabel) element);
                break;
            case EDGE_LABEL:
                this.otherServer.addEdgeLabel(GRAPH_SPACE, this.graphName,
                                              (EdgeLabel) element);
                break;
            default:
                this.otherServer.addIndexLabel(GRAPH_SPACE, this.graphName,
                                               (IndexLabel) element);
                break;
        }
    }

    /** The keys and the locks that the Servers share in PD */
    private static final class SharedStore {

        private static final String THIS = "this";

        private final Map<String, String> data = new ConcurrentSkipListMap<>();
        private final Map<String, String> locks = new ConcurrentHashMap<>();
        private final AtomicInteger acquired = new AtomicInteger();
        private final Map<String, Boolean> refused = new ConcurrentHashMap<>();
        private final PdMetaDriver driver = Mockito.mock(PdMetaDriver.class);
        private volatile String lockedByOther;
        private volatile boolean failLock;
        private volatile boolean failUnlock;

        SharedStore() {
            Mockito.doAnswer(invocation -> {
                this.data.put(invocation.getArgument(0), invocation.getArgument(1));
                return null;
            }).when(this.driver).put(Mockito.anyString(), Mockito.anyString());
            Mockito.doAnswer(invocation -> this.data.get(invocation.<String>getArgument(0)))
                   .when(this.driver).get(Mockito.anyString());
            Mockito.doAnswer(invocation -> this.data.remove(invocation.<String>getArgument(0)))
                   .when(this.driver).delete(Mockito.anyString());
            Mockito.doAnswer(invocation -> {
                String prefix = invocation.getArgument(0);
                Map<String, String> result = new TreeMap<>();
                this.data.forEach((key, value) -> {
                    if (key.startsWith(prefix)) {
                        result.put(key, value);
                    }
                });
                return result;
            }).when(this.driver).scanWithPrefix(Mockito.anyString());
            Mockito.doAnswer(invocation -> {
                if (this.failLock) {
                    throw new HugeException("PD is unreachable");
                }
                String key = invocation.getArgument(0);
                String other = this.lockedByOther;
                if (other != null && key.endsWith(other)) {
                    this.refused.put(other, true);
                    return false;
                }
                this.acquired.incrementAndGet();
                // PD gives a lock again to the Server that has it
                return THIS.equals(this.locks.merge(key, THIS, (old, own) -> old));
            }).when(this.driver).acquireLease(Mockito.anyString(), Mockito.anyLong());
            Mockito.doAnswer(invocation -> {
                if (this.failUnlock) {
                    throw new HugeException("PD is unreachable");
                }
                return this.locks.remove(invocation.<String>getArgument(0), THIS);
            }).when(this.driver).releaseLease(Mockito.anyString());
        }

        void lockByOtherServer(String key) {
            this.lockedByOther = key;
        }

        void unlockByOtherServer() {
            this.lockedByOther = null;
        }

        void awaitRefusedLock(String key) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (!this.refused.containsKey(key)) {
                Assert.assertTrue("timed out", System.nanoTime() < deadline);
                Thread.sleep(5L);
            }
        }
    }
}
