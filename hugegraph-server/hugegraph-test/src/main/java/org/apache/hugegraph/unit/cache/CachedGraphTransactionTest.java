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

package org.apache.hugegraph.unit.cache;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CachedBackendStore.QueryId;
import org.apache.hugegraph.backend.cache.CachedGraphTransaction;
import org.apache.hugegraph.backend.cache.OffheapCache;
import org.apache.hugegraph.backend.serializer.TextBackendEntry;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.id.EdgeId;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery.OptimizedType;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.IdQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.backend.query.QueryResultContext;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.backend.store.BackendEntry;
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.backend.store.ram.RamTable;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.event.EventListener;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeElement;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.structure.HugeVertexProperty;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.Directions;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.hugegraph.util.Events;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableSet;

public class CachedGraphTransactionTest extends BaseUnitTest {

    private CachedGraphTransaction cache;
    private HugeGraphParams params;
    private HugeGraph graph;

    @Before
    public void setup() {
        this.graph = HugeFactory.open(FakeObjects.newConfig());
        this.params = Whitebox.getInternalState(this.graph, "params");
        this.cache = new CachedGraphTransaction(this.params,
                                                this.params.loadGraphStore());
    }

    @After
    public void teardown() throws Exception {
        try {
            if (this.cache != null) {
                this.cache.close();
            }
        } finally {
            this.cache = null;
            if (this.graph != null) {
                this.graph.clearBackend();
                this.graph.close();
                this.graph = null;
            }
        }
    }

    private CachedGraphTransaction cache() {
        Assert.assertNotNull(this.cache);
        return this.cache;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentMap<String, Object> graphCacheEventListeners()
            throws Exception {
        Field field = CachedGraphTransaction.class
                                            .getDeclaredField(
                                                    "GRAPH_CACHE_EVENT_LISTENERS");
        field.setAccessible(true);
        return (ConcurrentMap<String, Object>) field.get(null);
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentMap<String, Object> storeEventListeners()
            throws Exception {
        Field field = CachedGraphTransaction.class
                                            .getDeclaredField(
                                                    "STORE_EVENT_LISTENERS");
        field.setAccessible(true);
        return (ConcurrentMap<String, Object>) field.get(null);
    }

    private static EventListener holderListener(Object holder) {
        return Whitebox.getInternalState(holder, "listener");
    }

    private static int holderRefCount(Object holder) {
        Integer refCount = Whitebox.getInternalState(holder, "refCount");
        return refCount;
    }

    private static BackendStoreProvider holderProvider(Object holder) {
        return Whitebox.getInternalState(holder, "provider");
    }

    private HugeVertex newVertex(Id id) {
        HugeGraph graph = this.cache().graph();
        graph.schema().propertyKey("name").asText()
             .checkExist(false).create();
        graph.schema().vertexLabel("person")
             .idStrategy(IdStrategy.CUSTOMIZE_NUMBER)
             .properties("name").nullableKeys("name")
             .checkExist(false)
             .create();
        VertexLabel vl = graph.vertexLabel("person");
        return new HugeVertex(graph, id, vl);
    }

    private HugeEdge newEdge(HugeVertex out, HugeVertex in) {
        HugeGraph graph = this.cache().graph();
        graph.schema().edgeLabel("person_know_person")
             .sourceLabel("person")
             .targetLabel("person")
             .checkExist(false)
             .create();
        return out.addEdge("person_know_person", in);
    }

    @Test
    public void testMissingVertexDoesNotCreateAnEmptyBatch() {
        Query query = new IdQuery(HugeType.VERTEX, IdGenerator.of(999L));
        QueryResults<HugeVertex> results = Whitebox.invoke(
                CachedGraphTransaction.class, new Class<?>[]{Query.class},
                "fetchVertexBatch", this.cache, query);
        Assert.assertFalse(results.batches().hasNext());
    }

    @Test
    public void testExpiredVertexKeepsItsBatchAfterCacheMaterialization() throws InterruptedException {
        this.graph.schema().vertexLabel("expiring").useCustomizeNumberId()
                  .ttl(1000L).create();
        Vertex vertex = this.graph.addVertex(T.label, "expiring", T.id, 1L);
        this.graph.tx().commit();
        Thread.sleep(1100L);
        // TTL is evaluated at transaction opening time, including internal fetches.
        this.graph.tx().open();
        Assert.assertTrue(((HugeVertex) vertex).expired());
        Query query = new IdQuery(HugeType.VERTEX, (Id) vertex.id());
        QueryResults<HugeVertex> results = Whitebox.invoke(
                CachedGraphTransaction.class, new Class<?>[]{Query.class},
                "fetchVertexBatch", this.cache, query);
        Assert.assertTrue(results.batches().hasNext());
        Assert.assertFalse(results.batches().next().results().hasNext());
        Assert.assertFalse(results.batches().hasNext());
    }

    @Test
    public void testEventClear() throws Exception {
        CachedGraphTransaction cache = this.cache();

        cache.addVertex(this.newVertex(IdGenerator.of(1)));
        cache.addVertex(this.newVertex(IdGenerator.of(2)));
        cache.commit();

        Assert.assertTrue(cache.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "verticesCache", "size"));

        this.params.graphEventHub().notify(Events.CACHE, "clear", null).get();

        Assert.assertEquals(0L,
                            Whitebox.invoke(cache, "verticesCache", "size"));

        Assert.assertTrue(cache.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertEquals(1L,
                            Whitebox.invoke(cache, "verticesCache", "size"));
        Assert.assertTrue(cache.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "verticesCache", "size"));
    }

    @Test
    public void testEventInvalid() throws Exception {
        CachedGraphTransaction cache = this.cache();

        cache.addVertex(this.newVertex(IdGenerator.of(1)));
        cache.addVertex(this.newVertex(IdGenerator.of(2)));
        cache.commit();

        Assert.assertTrue(cache.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "verticesCache", "size"));

        this.params.graphEventHub().notify(Events.CACHE, "invalid",
                                           HugeType.VERTEX, IdGenerator.of(1))
                   .get();

        Assert.assertEquals(1L,
                            Whitebox.invoke(cache, "verticesCache", "size"));
        Assert.assertTrue(cache.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(1L,
                            Whitebox.invoke(cache, "verticesCache", "size"));
        Assert.assertTrue(cache.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "verticesCache", "size"));
    }

    @Test
    public void testClearCacheEmitsActionClear() throws Exception {
        // Producers must emit the present-tense ACTION_CLEAR / ACTION_INVALID,
        // not the legacy past-tense variants - otherwise local listeners that
        // match only the present-tense actions silently drop the event.
        CachedGraphTransaction cache = this.cache();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> action = new AtomicReference<>();
        EventListener listener = event -> {
            Object[] args = event.args();
            if (args.length > 0 && args[0] instanceof String) {
                action.set((String) args[0]);
                latch.countDown();
            }
            return true;
        };
        this.params.graphEventHub().listen(Events.CACHE, listener);
        try {
            cache.clearCache(HugeType.VERTEX, true);

            Assert.assertTrue(latch.await(1L, TimeUnit.SECONDS));
            Assert.assertEquals(Cache.ACTION_CLEAR, action.get());
        } finally {
            this.params.graphEventHub().unlisten(Events.CACHE, listener);
        }
    }

    @Test
    public void testVertexMutationEmitsActionInvalid() throws Exception {
        CachedGraphTransaction cache = this.cache();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> action = new AtomicReference<>();
        EventListener listener = event -> {
            Object[] args = event.args();
            if (args.length > 0 && Cache.ACTION_INVALID.equals(args[0])) {
                action.set((String) args[0]);
                latch.countDown();
            }
            return true;
        };
        this.params.graphEventHub().listen(Events.CACHE, listener);
        try {
            cache.addVertex(this.newVertex(IdGenerator.of(1)));
            cache.commit();

            Assert.assertTrue(latch.await(1L, TimeUnit.SECONDS));
            Assert.assertEquals(Cache.ACTION_INVALID, action.get());
        } finally {
            this.params.graphEventHub().unlisten(Events.CACHE, listener);
        }
    }

    @Test
    public void testClosingNonOwnerKeepsGraphCacheListenerRegistered()
            throws Exception {
        ConcurrentMap<String, Object> cacheListeners =
                graphCacheEventListeners();

        String graphName = this.params.spaceGraphName();
        Object holder = cacheListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        int refCount = holderRefCount(holder);

        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());
        Assert.assertSame(holder, cacheListeners.get(graphName));
        Assert.assertEquals(refCount + 1, holderRefCount(holder));

        second.close();

        Assert.assertSame(holder, cacheListeners.get(graphName));
        Assert.assertEquals(refCount, holderRefCount(holder));
        Assert.assertTrue(this.params.graphEventHub()
                                     .listeners(Events.CACHE)
                                     .contains(registered));
    }

    @Test
    public void testClosingNonOwnerKeepsStoreListenerRegistered()
            throws Exception {
        ConcurrentMap<String, Object> storeListeners = storeEventListeners();

        String graphName = this.params.spaceGraphName();
        Object holder = storeListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        int refCount = holderRefCount(holder);

        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());
        Assert.assertSame(holder, storeListeners.get(graphName));
        Assert.assertEquals(refCount + 1, holderRefCount(holder));

        second.close();

        // Non-owner close must decrement the refcount, not drop the entry
        Assert.assertSame(holder, storeListeners.get(graphName));
        Assert.assertEquals(refCount, holderRefCount(holder));
        Assert.assertSame(registered, holderListener(holder));
    }

    @Test
    public void testGraphCloseRemovesStoreListenerWithoutCacheHolder() throws Exception {
        String name = this.params.spaceGraphName();
        Object cacheHolder = graphCacheEventListeners().remove(name);
        Assert.assertNotNull(cacheHolder);
        Whitebox.invoke(cacheHolder.getClass(), "close", cacheHolder);
        Object storeHolder = storeEventListeners().get(name);
        EventListener listener = holderListener(storeHolder);
        BackendStoreProvider provider = holderProvider(storeHolder);
        CachedGraphTransaction.closeGraph(this.params);
        Assert.assertFalse(storeEventListeners().containsKey(name));
        Assert.assertFalse(provider.storeEventHub().listeners(EventHub.ANY_EVENT).contains(listener));
    }

    @Test
    public void testGraphCloseCleansStoreAfterCacheRegistrationFailure() throws Exception {
        String name = this.params.spaceGraphName();
        EventHub hub = Mockito.spy(new EventHub("cache-registration-failure"));
        RuntimeException failure = new IllegalStateException("injected cache registration failure");
        Mockito.doThrow(failure).when(hub).listen(Mockito.eq(Events.CACHE), Mockito.any(EventListener.class));
        HugeGraphParams failedParams = Mockito.spy(this.params);
        Mockito.doReturn(hub).when(failedParams).graphEventHub();
        try {
            new CachedGraphTransaction(failedParams, this.params.loadGraphStore());
            Assert.fail("Cache registration must reach the injected failure");
        } catch (RuntimeException expected) {
            Assert.assertSame(failure, expected);
        }
        Object storeHolder = storeEventListeners().get(name);
        Assert.assertSame(hub, Whitebox.getInternalState(storeHolder, "hub"));
        BackendStoreProvider provider = holderProvider(storeHolder);
        EventListener listener = holderListener(storeHolder);
        Assert.assertTrue(provider.storeEventHub().listeners(EventHub.ANY_EVENT).contains(listener));
        CachedGraphTransaction.closeGraph(failedParams);
        Assert.assertFalse(storeEventListeners().containsKey(name));
        Assert.assertFalse(provider.storeEventHub().listeners(EventHub.ANY_EVENT).contains(listener));
    }

    @Test
    public void testOldGraphCloseKeepsReopenedStoreGeneration() throws Exception {
        HugeGraphParams oldParams = this.params;
        this.cache.close();
        this.cache = null;
        this.graph.clearBackend();
        this.graph.close();
        this.graph = HugeFactory.open(FakeObjects.newConfig());
        this.params = Whitebox.getInternalState(this.graph, "params");
        this.cache = new CachedGraphTransaction(this.params, this.params.loadGraphStore());
        String name = this.params.spaceGraphName();
        Object cacheHolder = graphCacheEventListeners().get(name);
        Object storeHolder = storeEventListeners().get(name);
        CachedGraphTransaction.closeGraph(oldParams);
        Assert.assertSame(cacheHolder, graphCacheEventListeners().get(name));
        Assert.assertSame(storeHolder, storeEventListeners().get(name));
        Assert.assertTrue(holderProvider(storeHolder).storeEventHub().listeners(EventHub.ANY_EVENT)
                             .contains(holderListener(storeHolder)));
    }

    @Test
    public void testGraphCloseRemovesStoreListener() throws Exception {
        ConcurrentMap<String, Object> storeListeners = storeEventListeners();

        String graphName = this.params.spaceGraphName();
        CachedGraphTransaction owner = this.cache();
        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());

        Object holder = storeListeners.get(graphName);
        Assert.assertNotNull(holder);
        Assert.assertTrue(holderRefCount(holder) >= 2);

        owner.close();
        second.close();
        this.cache = null;
        this.params.graphTransaction().close();

        Assert.assertSame(holder, storeListeners.get(graphName));
        Assert.assertEquals(0, holderRefCount(holder));
        this.graph.clearBackend();
        this.graph.close();
        this.graph = null;
        Assert.assertFalse(storeListeners.containsKey(graphName));
    }

    @Test
    public void testCacheListenerSurvivesOwnerClose() throws Exception {
        ConcurrentMap<String, Object> cacheListeners =
                graphCacheEventListeners();
        String graphName = this.params.spaceGraphName();
        CachedGraphTransaction owner = this.cache();
        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());

        Object holder = cacheListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        int refCount = holderRefCount(holder);
        Assert.assertTrue(refCount >= 2);

        owner.close();
        this.cache = second;

        Assert.assertSame(holder, cacheListeners.get(graphName));
        Assert.assertEquals(refCount - 1, holderRefCount(holder));
        Assert.assertTrue(this.params.graphEventHub()
                                     .listeners(Events.CACHE)
                                     .contains(registered));

        second.addVertex(this.newVertex(IdGenerator.of(1)));
        second.addVertex(this.newVertex(IdGenerator.of(2)));
        second.commit();
        Assert.assertTrue(second.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(second.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(second, "verticesCache", "size"));

        this.params.graphEventHub().notify(Events.CACHE, Cache.ACTION_INVALID,
                                           HugeType.VERTEX, IdGenerator.of(1))
                   .get();

        Assert.assertEquals(1L,
                            Whitebox.invoke(second, "verticesCache", "size"));
    }

    @Test
    public void testStoreListenerSurvivesOwnerClose() throws Exception {
        ConcurrentMap<String, Object> storeListeners = storeEventListeners();
        String graphName = this.params.spaceGraphName();
        CachedGraphTransaction owner = this.cache();
        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());

        Object holder = storeListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        BackendStoreProvider provider = holderProvider(holder);
        int refCount = holderRefCount(holder);
        Assert.assertTrue(refCount >= 2);

        owner.close();
        this.cache = second;

        Assert.assertSame(holder, storeListeners.get(graphName));
        Assert.assertEquals(refCount - 1, holderRefCount(holder));
        Assert.assertTrue(provider.storeEventHub()
                                  .listeners(EventHub.ANY_EVENT)
                                  .contains(registered));

        second.addVertex(this.newVertex(IdGenerator.of(1)));
        second.addVertex(this.newVertex(IdGenerator.of(2)));
        second.commit();
        Assert.assertTrue(second.queryVertices(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(second.queryVertices(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(second, "verticesCache", "size"));

        // Owner is closed first; the surviving transaction must still observe
        // the store event through the ref-counted provider listener and clear
        // its cache.
        provider.storeEventHub().notify(Events.STORE_CLEAR, provider).get();

        Assert.assertEquals(0L,
                            Whitebox.invoke(second, "verticesCache", "size"));
    }

    @Test
    public void testReopenGraphReRegistersStoreListener() throws Exception {
        ConcurrentMap<String, Object> storeListeners = storeEventListeners();
        String graphName = this.params.spaceGraphName();
        CachedGraphTransaction owner = this.cache();

        Object holder = storeListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        BackendStoreProvider provider = holderProvider(holder);

        owner.close();
        this.cache = null;
        this.params.graphTransaction().close();

        // Request leases may end while the graph caches remain warm.
        Assert.assertTrue(storeListeners.containsKey(graphName));
        Assert.assertTrue(provider.storeEventHub().listeners(EventHub.ANY_EVENT).contains(registered));

        this.graph.clearBackend();
        this.graph.close();
        Assert.assertFalse(storeListeners.containsKey(graphName));
        Assert.assertFalse(provider.storeEventHub()
                                   .listeners(EventHub.ANY_EVENT)
                                   .contains(registered));
        this.graph = null;

        HugeGraph reopened = HugeFactory.open(FakeObjects.newConfig());
        this.graph = reopened;
        this.params = Whitebox.getInternalState(reopened, "params");
        CachedGraphTransaction third = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());
        this.cache = third;

        // Reopen registers a fresh holder for the same graph name, and its
        // listener is wired to the store provider again (no stale leftover).
        // The provider instance is pooled and reused across reopen, so the
        // provider-replacement branch is not exercised here.
        Object reopenedHolder = storeListeners.get(graphName);
        Assert.assertNotNull(reopenedHolder);
        Assert.assertNotSame(holder, reopenedHolder);
        EventListener reopenedListener = holderListener(reopenedHolder);
        Assert.assertNotSame(registered, reopenedListener);
        Assert.assertTrue(holderProvider(reopenedHolder).storeEventHub()
                                       .listeners(EventHub.ANY_EVENT)
                                       .contains(reopenedListener));
    }

    @Test
    public void testGraphCloseRemovesGraphCacheListener() throws Exception {
        ConcurrentMap<String, Object> cacheListeners =
                graphCacheEventListeners();
        String graphName = this.params.spaceGraphName();
        CachedGraphTransaction owner = this.cache();
        CachedGraphTransaction second = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());

        Object holder = cacheListeners.get(graphName);
        Assert.assertNotNull(holder);
        EventListener registered = holderListener(holder);
        Assert.assertTrue(holderRefCount(holder) >= 2);

        owner.close();
        second.close();
        this.cache = null;
        this.params.graphTransaction().close();

        Assert.assertTrue(cacheListeners.containsKey(graphName));
        Assert.assertTrue(this.params.graphEventHub().listeners(Events.CACHE).contains(registered));

        this.graph.clearBackend();
        this.graph.close();
        Assert.assertFalse(cacheListeners.containsKey(graphName));
        Assert.assertFalse(this.params.graphEventHub()
                                      .listeners(Events.CACHE)
                                      .contains(registered));
        this.graph = null;

        HugeGraph reopened = HugeFactory.open(FakeObjects.newConfig());
        this.graph = reopened;
        this.params = Whitebox.getInternalState(reopened, "params");
        Object reopenedHolder = cacheListeners.get(graphName);
        Assert.assertNotNull(reopenedHolder);
        Assert.assertNotSame(holder, reopenedHolder);
        int reopenedRefCount = holderRefCount(reopenedHolder);
        CachedGraphTransaction third = new CachedGraphTransaction(
                this.params, this.params.loadGraphStore());
        this.cache = third;
        Object newHolder = cacheListeners.get(graphName);
        Assert.assertSame(reopenedHolder, newHolder);
        Assert.assertEquals(reopenedRefCount + 1, holderRefCount(newHolder));
    }

    @Test
    public void testEdgeCacheClearWhenDeleteVertex() {
        CachedGraphTransaction cache = this.cache();
        HugeVertex v1 = this.newVertex(IdGenerator.of(1));
        HugeVertex v2 = this.newVertex(IdGenerator.of(2));
        HugeVertex v3 = this.newVertex(IdGenerator.of(3));

        cache.addVertex(v1);
        cache.addVertex(v2);
        cache.commit();
        HugeEdge edge = this.newEdge(v1, v2);
        cache.addEdge(edge);
        cache.commit();
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(2)).hasNext());

        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "edgesCache", "size"));
        cache.removeVertex(v3);
        cache.commit();
        Assert.assertEquals(0L,
                            Whitebox.invoke(cache, "edgesCache", "size"));

        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "edgesCache", "size"));

        cache.removeVertex(v1);
        cache.commit();

        Assert.assertEquals(0L,
                            Whitebox.invoke(cache, "edgesCache", "size"));
        Assert.assertFalse(cache.queryEdgesByVertex(IdGenerator.of(2)).hasNext());
    }

    @Test
    public void testWarmPrimaryKeyCandidatesAreFilteredForEachQuery() {
        this.graph.schema().propertyKey("key").asText().create();
        this.graph.schema().propertyKey("age").asInt().create();
        this.graph.schema().vertexLabel("primary").properties("key", "age")
                  .primaryKeys("key").create();
        Vertex vertex = this.graph.addVertex(T.label, "primary", "key", "marko", "age", 20);
        this.graph.tx().commit();
        this.cache.clearCache(null, false);
        Cache<Id, Object> vertices = Whitebox.getInternalState(this.cache, "verticesCache");
        ConditionQuery miss = this.primaryQuery(21);
        Assert.assertFalse(this.cache.queryVertices(miss).hasNext());
        Assert.assertEquals(1L, vertices.size());
        long hits = vertices.hits();
        Vertex found = QueryResults.one(this.cache.queryVertices(this.primaryQuery(20)));
        Assert.assertEquals(vertex.id(), found.id());
        Assert.assertEquals(hits + 1L, vertices.hits());
        Assert.assertFalse(this.cache.queryVertices(this.primaryQuery(21)).hasNext());
        Assert.assertEquals(hits + 2L, vertices.hits());
    }

    private ConditionQuery primaryQuery(int age) {
        ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
        query.eq(HugeKeys.LABEL, this.graph.vertexLabel("primary").id());
        query.query(Condition.eq(this.graph.propertyKey("key").id(), "marko"));
        query.query(Condition.eq(this.graph.propertyKey("age").id(), age));
        return query;
    }

    @Test
    public void testMixedVertexCacheHitsRetainInputOrder() {
        HugeVertex first = this.newVertex(IdGenerator.of(1L));
        HugeVertex second = this.newVertex(IdGenerator.of(2L));
        HugeVertex third = this.newVertex(IdGenerator.of(3L));
        for (HugeVertex vertex : Arrays.asList(first, second, third)) {
            this.cache.addVertex(vertex);
        }
        this.cache.commit();
        this.cache.clearCache(null, false);
        QueryResults.one(this.cache.queryVertices(second.id()));
        Cache<Id, Object> vertices = Whitebox.getInternalState(this.cache, "verticesCache");
        long hits = vertices.hits();
        IdQuery query = new IdQuery(HugeType.VERTEX);
        query.query(third.id()).query(second.id()).query(first.id());
        List<Object> ids = new ArrayList<>();
        this.cache.queryVertices(query).forEachRemaining(vertex -> ids.add(vertex.id()));
        Assert.assertEquals(Arrays.asList(third.id(), second.id(), first.id()), ids);
        Assert.assertEquals(hits + 1L, vertices.hits());
    }

    @Test
    public void testColdSpecialVertexQueryRetainsResultType() {
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        try {
            transaction.clearCache(null, false);
            for (HugeType type : Arrays.asList(HugeType.TASK, HugeType.SERVER)) {
                IdQuery query = new IdQuery(type);
                query.query(IdGenerator.of(999L));
                Mockito.doAnswer(invocation -> {
                    Query fetched = invocation.getArgument(0);
                    Assert.assertEquals(type, fetched.resultType());
                    Assert.assertEquals(1, fetched.idsSize());
                    return Collections.emptyIterator();
                }).when(store).query(Mockito.any(Query.class));
                Assert.assertFalse(transaction.queryVertices(query).hasNext());
            }
            Mockito.verify(store, Mockito.times(2)).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testEdgeBatchCacheRoundTripsThroughOffheap() throws Exception {
        HugeVertex first = this.newVertex(IdGenerator.of(1L));
        HugeVertex second = this.newVertex(IdGenerator.of(2L));
        this.cache.addVertex(first);
        this.cache.addVertex(second);
        this.cache.commit();
        HugeEdge edge = this.newEdge(first, second);
        this.cache.addEdge(edge);
        this.cache.commit();
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        OffheapCache offheap = new OffheapCache(this.graph, 100, 1024, 1);
        offheap.enableMetrics(true);
        Whitebox.setInternalState(transaction, "edgesCache", offheap);
        try {
            Edge cold = QueryResults.one(transaction.queryEdgesByVertex(first.id()));
            Assert.assertEquals(edge.id(), cold.id());
            Assert.assertEquals(1L, offheap.size());
            long hits = offheap.hits();
            Mockito.clearInvocations(store);
            Edge warm = QueryResults.one(transaction.queryEdgesByVertex(first.id()));
            Assert.assertEquals(edge.id(), warm.id());
            Assert.assertTrue(offheap.hits() > hits);
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
            AutoCloseable nativeCache = Whitebox.getInternalState(offheap, "cache");
            nativeCache.close();
        }
    }

    @Test
    public void testRootEdgeBatchUsesCompactLabelAndCopyOnWrite() {
        List<Id> ids = this.persistEdges(2);
        IdQuery root = new IdQuery(HugeType.EDGE, new LinkedHashSet<>(ids.subList(0, 1)));
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        try {
            transaction.clearCache(null, false);
            this.assertEdgeIds(ids.subList(0, 1), this.fetchEdgeIds(transaction, root));
            Cache<Id, Object> cache = Whitebox.getInternalState(transaction, "edgesCache");
            Id key = new QueryId(root);
            List<?> original = (List<?>) cache.get(key);
            Assert.assertEquals("", original.get(0));
            Assert.assertEquals(2, original.size());
            IdQuery sibling = new IdQuery(root, new LinkedHashSet<>(ids.subList(1, 2)));
            this.assertEdgeIds(ids.subList(1, 2), this.fetchEdgeIds(transaction, sibling));
            Assert.assertEquals(2, original.size());
            Assert.assertEquals(4, ((List<?>) cache.get(key)).size());
            Mockito.clearInvocations(store);
            this.assertEdgeIds(ids.subList(0, 1), this.fetchEdgeIds(transaction, root));
            this.assertEdgeIds(ids.subList(1, 2), this.fetchEdgeIds(transaction, sibling));
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testEdgeCacheKeepsDistinctBatchesWithinTotalCandidateLimit() {
        List<Id> ids = this.persistEdges(101);
        ConditionQuery root = this.edgeCacheRequest();
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        try {
            transaction.clearCache(null, false);
            for (int start : new int[]{0, 50}) {
                List<Id> batch = ids.subList(start, start + 50);
                IdQuery query = new IdQuery(root, new LinkedHashSet<>(batch));
                this.assertEdgeIds(batch, this.fetchEdgeIds(transaction, query));
            }
            Mockito.clearInvocations(store);
            for (int start : new int[]{50, 0}) {
                List<Id> batch = ids.subList(start, start + 50);
                IdQuery query = new IdQuery(root, new LinkedHashSet<>(batch));
                this.assertEdgeIds(batch, this.fetchEdgeIds(transaction, query));
            }
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));

            List<Id> overflow = ids.subList(100, 101);
            for (int i = 0; i < 2; i++) {
                IdQuery query = new IdQuery(root, new LinkedHashSet<>(overflow));
                this.assertEdgeIds(overflow, this.fetchEdgeIds(transaction, query));
            }
            Mockito.verify(store, Mockito.times(2)).query(Mockito.any(Query.class));
            Mockito.clearInvocations(store);
            IdQuery cached = new IdQuery(root, new LinkedHashSet<>(ids.subList(0, 50)));
            this.assertEdgeIds(ids.subList(0, 50), this.fetchEdgeIds(transaction, cached));
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testOversizedEdgeBatchReturnsEveryCandidateWithoutCaching() {
        List<Id> all = this.persistEdges(102);
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        try {
            transaction.clearCache(null, false);
            for (int size : new int[]{101, 102}) {
                List<Id> ids = all.subList(0, size);
                IdQuery query = new IdQuery(this.edgeCacheRequest(), new LinkedHashSet<>(ids));
                this.assertEdgeIds(ids, this.fetchEdgeIds(transaction, query));
                Mockito.clearInvocations(store);
                this.assertEdgeIds(ids, this.fetchEdgeIds(transaction, query));
                Mockito.verify(store, Mockito.times(1)).query(Mockito.any(Query.class));
            }
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testEmptyEdgeBatchesRespectBatchCountLimit() {
        this.persistEdges(1);
        ConditionQuery root = this.edgeCacheRequest();
        Id label = this.graph.edgeLabel("person_know_person").id();
        List<IdQuery> batches = new ArrayList<>();
        for (long id = 1000L; id <= 1100L; id++) {
            Id edge = new EdgeId(IdGenerator.of(1L), Directions.OUT, label, label,
                                 "", IdGenerator.of(id));
            batches.add(new IdQuery(root, edge));
        }
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params, store);
        try {
            transaction.clearCache(null, false);
            for (IdQuery batch : batches) {
                Assert.assertTrue(this.fetchEdgeIds(transaction, batch).isEmpty());
            }
            Mockito.clearInvocations(store);
            for (int i = 0; i < 100; i++) {
                Assert.assertTrue(this.fetchEdgeIds(transaction, batches.get(i)).isEmpty());
            }
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));
            Assert.assertTrue(this.fetchEdgeIds(transaction, batches.get(100)).isEmpty());
            Mockito.verify(store, Mockito.times(1)).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testHstoreIndexReadsIgnoreStaleElementCaches() {
        var schema = this.graph.schema();
        schema.propertyKey("age").asInt().create();
        schema.propertyKey("tag").asText().create();
        schema.vertexLabel("person").useCustomizeNumberId().properties("age", "tag").create();
        schema.edgeLabel("knows").sourceLabel("person").targetLabel("person")
              .properties("age", "tag").create();
        schema.indexLabel("personByAge").onV("person").range().by("age").rebuild(false).create();
        schema.indexLabel("personByTag").onV("person").secondary().by("tag").rebuild(false).create();
        schema.indexLabel("knowsByAge").onE("knows").range().by("age").rebuild(false).create();
        schema.indexLabel("knowsByTag").onE("knows").secondary().by("tag").rebuild(false).create();
        Vertex out = this.graph.addVertex(T.label, "person", T.id, 1L, "age", 25, "tag", "rookie");
        Vertex in = this.graph.addVertex(T.label, "person", T.id, 2L, "age", 10, "tag", "other");
        Edge edge = out.addEdge("knows", in, "age", 25, "tag", "rookie");
        this.graph.tx().commit();

        // Share the store, but give the reader its own caches and invalidation events.
        HugeGraphParams params = Mockito.spy(this.params);
        Mockito.doReturn(this.params.spaceGraphName() + "-reader").when(params).spaceGraphName();
        Mockito.doReturn(new EventHub("reader")).when(params).graphEventHub();
        Mockito.doNothing().when(params).submitEphemeralJob(Mockito.any());
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        this.markAsHstore(store);
        CachedGraphTransaction reader = new CachedGraphTransaction(params, store);
        try {
            // Warm both caches using the local policy to simulate pre-existing entries.
            BackendStoreProvider provider = store.provider();
            Mockito.doReturn(false).when(provider).isHstore();
            this.assertIndexedValues(reader, 25, "rookie");
            Mockito.doReturn(true).when(provider).isHstore();
            Cache<Id, Object> vertices = Whitebox.getInternalState(reader, "verticesCache");
            Cache<Id, Object> edges = Whitebox.getInternalState(reader, "edgesCache");
            Assert.assertTrue(vertices.size() > 0L);
            Assert.assertTrue(edges.size() > 0L);

            // Direct ID and adjacency reads should still hit the local caches.
            Id id = (Id) out.id();
            Assert.assertEquals(edge.id(), QueryResults.one(reader.queryEdgesByVertex(id)).id());
            long vertexHits = vertices.hits();
            long edgeHits = edges.hits();
            Assert.assertEquals(id, reader.queryVertex(id).id());
            Assert.assertEquals(edge.id(), QueryResults.one(reader.queryEdgesByVertex(id)).id());
            Assert.assertTrue(vertices.hits() > vertexHits);
            Assert.assertTrue(edges.hits() > edgeHits);

            Vertex changed = this.graph.vertices(out.id()).next();
            changed.property("age", 26);
            changed.property("tag", "veteran");
            Edge updated = this.graph.edges(edge.id()).next();
            updated.property("age", 26);
            updated.property("tag", "veteran");
            this.graph.tx().commit();

            vertexHits = vertices.hits();
            edgeHits = edges.hits();
            this.assertIndexedValues(reader, 26, "veteran");
            ConditionQuery filtered = this.ageQuery(HugeType.VERTEX);
            filtered.optimized(OptimizedType.INDEX_FILTER);
            Vertex candidate = QueryResults.one(reader.queryVertices(new IdQuery(filtered, id)));
            Assert.assertEquals(26, (int) candidate.value("age"));
            Assert.assertEquals(vertexHits, vertices.hits());
            Assert.assertEquals(edgeHits, edges.hits());
            Mockito.verify(params, Mockito.never()).submitEphemeralJob(Mockito.any());
            this.cache.clearCache(null, false);
            this.assertIndexedValues(this.cache, 26, "veteran");

            this.graph.edges(edge.id()).next().remove();
            this.graph.vertices(out.id()).next().remove();
            this.graph.tx().commit();
            for (CachedGraphTransaction tx : List.of(reader, this.cache)) {
                Assert.assertFalse(tx.queryVertices(this.ageQuery(HugeType.VERTEX)).hasNext());
                Assert.assertFalse(tx.queryEdges(this.ageQuery(HugeType.EDGE)).hasNext());
                Assert.assertFalse(tx.queryVertices(this.tagQuery(HugeType.VERTEX, "veteran")).hasNext());
                Assert.assertFalse(tx.queryEdges(this.tagQuery(HugeType.EDGE, "veteran")).hasNext());
            }
            Mockito.verify(params, Mockito.never()).submitEphemeralJob(Mockito.any());
        } finally {
            reader.close();
            CachedGraphTransaction.closeGraph(params);
        }
    }

    private void assertIndexedValues(CachedGraphTransaction tx, int age, String tag) {
        Vertex v = QueryResults.one(tx.queryVertices(this.tagQuery(HugeType.VERTEX, tag)));
        Edge e = QueryResults.one(tx.queryEdges(this.tagQuery(HugeType.EDGE, tag)));
        Assert.assertNotNull(v);
        Assert.assertNotNull(e);
        Assert.assertEquals(age, (int) v.value("age"));
        Assert.assertEquals(age, (int) e.value("age"));
        Vertex byAge = QueryResults.one(tx.queryVertices(this.ageQuery(HugeType.VERTEX)));
        Edge edgeByAge = QueryResults.one(tx.queryEdges(this.ageQuery(HugeType.EDGE)));
        Assert.assertNotNull(byAge);
        Assert.assertNotNull(edgeByAge);
        Assert.assertEquals(tag, byAge.value("tag"));
        Assert.assertEquals(tag, edgeByAge.value("tag"));

        ConditionQuery labeled = this.ageQuery(HugeType.EDGE);
        labeled.eq(HugeKeys.LABEL, this.graph.edgeLabel("knows").id());
        labeled.limit(500L);
        Edge byLabelAndAge = QueryResults.one(tx.queryEdges(labeled));
        Assert.assertNotNull(byLabelAndAge);
        Assert.assertEquals(tag, byLabelAndAge.value("tag"));
    }

    private ConditionQuery ageQuery(HugeType type) {
        ConditionQuery query = new ConditionQuery(type);
        query.query(Condition.gt(this.graph.propertyKey("age").id(), 20));
        return query;
    }

    private ConditionQuery tagQuery(HugeType type, String tag) {
        ConditionQuery query = new ConditionQuery(type);
        query.query(Condition.eq(this.graph.propertyKey("tag").id(), tag));
        return query;
    }

    @Test
    public void testTransientEmptyEdgeBatchIsNotReusedOnHstore() {
        List<Id> ids = this.persistEdges(1);
        ConditionQuery root = this.edgeCacheRequest();
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        this.markAsHstore(store);
        CachedGraphTransaction transaction = new CachedGraphTransaction(this.params,
                                                                         store);
        try {
            transaction.clearCache(null, false);
            Mockito.doReturn(Collections.emptyIterator())
                   .when(store).query(Mockito.any(Query.class));
            Assert.assertTrue(this.fetchEdgeIds(transaction, root).isEmpty());

            Mockito.clearInvocations(store);
            Mockito.doCallRealMethod().when(store).query(Mockito.any(Query.class));
            this.assertEdgeIds(ids, this.fetchEdgeIds(transaction, root));
            Mockito.verify(store).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testRepeatedEmptyEdgeCostDiffersByBackendType() {
        this.persistEdges(1);
        ConditionQuery root = this.edgeCacheRequest();
        BackendStore local = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction localTransaction = new CachedGraphTransaction(
                this.params, local);
        BackendStore distributed = Mockito.spy(this.params.loadGraphStore());
        this.markAsHstore(distributed);
        CachedGraphTransaction distributedTransaction = new CachedGraphTransaction(
                this.params, distributed);
        try {
            localTransaction.clearCache(null, false);
            distributedTransaction.clearCache(null, false);
            Mockito.doReturn(Collections.emptyIterator())
                   .when(local).query(Mockito.any(Query.class));
            Mockito.doReturn(Collections.emptyIterator())
                   .when(distributed).query(Mockito.any(Query.class));
            Mockito.clearInvocations(local, distributed);

            for (int i = 0; i < 100; i++) {
                Assert.assertTrue(this.fetchEdgeIds(localTransaction, root).isEmpty());
            }
            Mockito.verify(local, Mockito.times(1)).query(Mockito.any(Query.class));

            // Both transactions use the graph-level cache. Clear the local
            // negative entry before measuring distributed reads.
            distributedTransaction.clearCache(null, false);
            Mockito.clearInvocations(distributed);
            for (int i = 0; i < 100; i++) {
                Assert.assertTrue(this.fetchEdgeIds(distributedTransaction, root).isEmpty());
            }
            Mockito.verify(distributed, Mockito.times(100))
                   .query(Mockito.any(Query.class));
        } finally {
            localTransaction.close();
            distributedTransaction.close();
        }
    }

    private void markAsHstore(BackendStore store) {
        BackendStoreProvider provider = Mockito.spy(store.provider());
        Mockito.doReturn(true).when(provider).isHstore();
        Whitebox.setInternalState(store, "provider", provider);
    }

    private List<Id> persistEdges(int count) {
        HugeVertex first = this.newVertex(IdGenerator.of(1L));
        this.cache.addVertex(first);
        List<HugeVertex> targets = new ArrayList<>();
        for (long id = 2L; id < count + 2L; id++) {
            HugeVertex vertex = new HugeVertex(this.graph, IdGenerator.of(id), first.schemaLabel());
            this.cache.addVertex(vertex);
            targets.add(vertex);
        }
        this.cache.commit();
        List<Id> ids = new ArrayList<>();
        for (HugeVertex target : targets) {
            HugeEdge edge = this.newEdge(first, target);
            this.cache.addEdge(edge);
            ids.add(edge.id());
        }
        this.cache.commit();
        return ids;
    }

    private ConditionQuery edgeCacheRequest() {
        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.eq(HugeKeys.OWNER_VERTEX, IdGenerator.of(1L));
        query.eq(HugeKeys.DIRECTION, Directions.OUT);
        return query;
    }

    private void assertEdgeIds(List<Id> expected, List<Id> actual) {
        // Candidate-cache tests protect membership and cardinality, independent of backend ordering.
        Assert.assertEquals(expected.size(), actual.size());
        Assert.assertEquals(new LinkedHashSet<>(expected), new LinkedHashSet<>(actual));
    }

    private List<Id> fetchEdgeIds(CachedGraphTransaction transaction, Query query) {
        QueryResults<HugeEdge> results = Whitebox.invoke(
                CachedGraphTransaction.class, new Class<?>[]{Query.class},
                "fetchEdgeBatch", transaction, query);
        List<Id> ids = new ArrayList<>();
        results.iterator().forEachRemaining(edge -> ids.add(edge.id()));
        return ids;
    }

    @Test
    public void testReadDoesNotCacheVertexUpdatedMeanwhile() {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        this.readDuring(() -> this.writeName(this.cache, id, "new"), reader -> {
            Assert.assertTrue(reader.queryVertices(id).hasNext());
        });
        Assert.assertEquals("new", this.cache.queryVertices(id).next().value("name"));
    }

    @Test
    public void testReadDoesNotCacheVertexDeletedMeanwhile() {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        this.readDuring(() -> {
            this.cache.removeVertex(this.newVertex(id));
            this.cache.commit();
        }, reader -> {
            Assert.assertTrue(reader.queryVertices(id).hasNext());
        });
        Assert.assertFalse(this.cache.queryVertices(id).hasNext());
    }

    @Test
    public void testReadDoesNotCacheVertexInvalidatedMeanwhile() {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        EventHub hub = this.params.graphEventHub();
        List<Object[]> events = Arrays.asList(
                new Object[]{Cache.ACTION_INVALID, HugeType.VERTEX, id},
                new Object[]{Cache.ACTION_INVALID, HugeType.VERTEX, new Id[]{id}},
                new Object[]{Cache.ACTION_CLEAR, HugeType.VERTEX});
        for (Object[] event : events) {
            this.readDuring(() -> {
                try {
                    hub.notify(Events.CACHE, event).get();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }, reader -> {
                Assert.assertTrue(reader.queryVertices(id).hasNext());
            });
            Assert.assertEquals(0L, Whitebox.invoke(this.cache, "verticesCache", "size"));
        }
        // Without a change the same read fills the cache
        this.readDuring(() -> { }, reader -> {
            Assert.assertTrue(reader.queryVertices(id).hasNext());
        });
        Assert.assertEquals(1L, Whitebox.invoke(this.cache, "verticesCache", "size"));
    }

    @Test
    public void testReadDoesNotCacheEdgesChangedMeanwhile() {
        ConditionQuery root = this.edgeCacheRequest();
        List<Id> ids = new ArrayList<>(this.persistEdges(0));
        HugeVertex source = this.newVertex(IdGenerator.of(1L));
        for (long i = 2L; i < 4L; i++) {
            HugeVertex target = this.newVertex(IdGenerator.of(i));
            HugeEdge edge = this.newEdge(source, target);
            this.readDuring(() -> {
                this.cache.addVertex(target);
                this.cache.addEdge(edge);
                this.cache.commit();
            }, reader -> this.assertEdgeIds(ids, this.fetchEdgeIds(reader, root)));
            ids.add(edge.id());
            this.assertEdgeIds(ids, this.fetchEdgeIds(this.cache, root));
        }

        this.readDuring(() -> {
            this.cache.removeEdge((HugeEdge) this.cache.queryEdges(ids.get(0)).next());
            this.cache.commit();
        }, reader -> this.assertEdgeIds(ids, this.fetchEdgeIds(reader, root)));
        this.assertEdgeIds(ids.subList(1, 2), this.fetchEdgeIds(this.cache, root));
    }

    @Test
    public void testCommitDoesNotCacheVertexUpdatedMeanwhile() {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        Assert.assertTrue(this.cache.queryVertices(id).hasNext());

        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        Mockito.doAnswer(invocation -> {
            invocation.callRealMethod();
            // Another commit is faster with the same vertex
            this.writeName(this.cache, id, "last");
            return null;
        }).when(store).commitTx();
        CachedGraphTransaction writer = new CachedGraphTransaction(this.params, store);
        try {
            this.writeName(writer, id, "first");
        } finally {
            writer.close();
        }
        Assert.assertEquals("last", this.cache.queryVertices(id).next().value("name"));
    }

    @Test
    public void testUpdatesOfSameVertexKeepEachOther() throws Exception {
        this.graph.schema().propertyKey("tags").asText().valueSet().create();
        for (int i = 0; i < 3; i++) {
            this.graph.schema().propertyKey("p" + i).asInt().create();
        }
        this.graph.schema().vertexLabel("shared").useCustomizeNumberId()
                  .properties("p0", "p1", "p2", "tags")
                  .nullableKeys("p0", "p1", "p2", "tags").create();
        this.graph.addVertex(T.label, "shared", T.id, 1L);
        this.graph.tx().commit();

        // Three clients, each one with a thread and a transaction of its own
        List<ExecutorService> clients = new ArrayList<>();
        Vertex[] vertices = new Vertex[3];
        IntConsumer read = i -> vertices[i] = this.graph.vertices(1L).next();
        IntConsumer update = i -> {
            vertices[i].property("p" + i, i);
            vertices[i].property("tags", "t" + i);
            this.graph.tx().commit();
        };
        try {
            for (int i = 0; i < 3; i++) {
                clients.add(Executors.newSingleThreadExecutor());
            }
            // Client 1 commits after client 0 has read the vertex, client 2 reads it then
            this.runAs(clients, 0, read);
            this.runAs(clients, 1, read);
            this.runAs(clients, 1, update);
            this.runAs(clients, 2, read);
            this.runAs(clients, 0, update);
            this.runAs(clients, 2, update);
            for (int i = 0; i < 3; i++) {
                this.runAs(clients, i, client -> this.params.closeTx());
            }
        } finally {
            clients.forEach(ExecutorService::shutdownNow);
        }

        this.cache.clearCache(null, false);
        Vertex stored = this.cache.queryVertices(IdGenerator.of(1L)).next();
        for (int i = 0; i < 3; i++) {
            Assert.assertTrue("p" + i, stored.property("p" + i).isPresent());
        }
        Assert.assertEquals(ImmutableSet.of("t0", "t1", "t2"), stored.value("tags"));
    }

    @Test
    public void testUpdateTooLargeForOffheapDoesNotKeepOldVertex() throws Exception {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        OffheapCache offheap = new OffheapCache(this.graph, 100, 1024, 1);
        this.withOffheapLevel(offheap, memory -> {
            // Both levels hold the vertex
            Vertex vertex = this.graph.vertices(1L).next();
            Assert.assertEquals("old", ((HugeVertex) offheap.get(id)).value("name"));

            // Then it grows over the size limit of the off-heap level
            String large = "x".repeat(200 * 1024);
            vertex.property("name", large);
            this.graph.tx().commit();
            Assert.assertSame(vertex, memory.get(id));
            Assert.assertFalse(offheap.containsKey(id));

            // The memory level drops it, the next read must not find the old one
            memory.invalidate(id);
            String name = this.graph.vertices(1L).next().value("name");
            Assert.assertEquals(large.length(), name.length());
        });
    }

    @Test
    public void testErrorInOffheapLevelDoesNotKeepOldCache() throws Exception {
        List<Id> edges = this.persistEdges(3);
        AtomicBoolean broken = new AtomicBoolean();
        OffheapCache offheap = new OffheapCache(this.graph, 100, 1024, 1) {
            @Override
            protected boolean write(Id id, Object value, long timeOffset) {
                if (broken.get()) {
                    throw new OutOfMemoryError("No native memory");
                }
                return super.write(id, value, timeOffset);
            }
        };
        this.withOffheapLevel(offheap, memory -> {
            // One commit updates two cached vertices and deletes a third one
            Vertex first = this.graph.vertices(1L).next();
            Vertex second = this.graph.vertices(2L).next();
            Vertex deleted = this.graph.vertices(4L).next();
            this.assertEdgeIds(edges, this.fetchEdgeIds(this.cache, this.edgeCacheRequest()));
            Assert.assertEquals(3L, offheap.size());
            Assert.assertEquals(1L, Whitebox.invoke(this.cache, "edgesCache", "size"));

            first.property("name", "new");
            second.property("name", "new");
            deleted.remove();
            broken.set(true);
            this.graph.tx().commit();
            broken.set(false);

            Assert.assertEquals(0L, memory.size());
            Assert.assertEquals(0L, offheap.size());
            Assert.assertEquals(0L, Whitebox.invoke(this.cache, "edgesCache", "size"));
            Assert.assertEquals("new", this.graph.vertices(1L).next().value("name"));
            Assert.assertEquals("new", this.graph.vertices(2L).next().value("name"));
            Assert.assertFalse(this.cache.queryVertices(IdGenerator.of(4L)).hasNext());
        });
    }

    @Test
    public void testCommitWithErrorRemovesVertexFromCache() {
        Id id = IdGenerator.of(1L);
        this.writeName(this.cache, id, "old");
        Assert.assertTrue(this.cache.queryVertices(id).hasNext());

        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        Mockito.doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new BackendException("Stored, but the answer got lost");
        }).when(store).commitTx();
        CachedGraphTransaction writer = new CachedGraphTransaction(this.params, store);
        try {
            Assert.assertThrows(BackendException.class, () -> {
                this.writeName(writer, id, "new");
            });
        } finally {
            writer.close();
        }
        Assert.assertEquals("new", this.cache.queryVertices(id).next().value("name"));
    }

    @Test
    public void testReadDoesNotKeepOldEdgesWhileCacheIsCleared() throws Exception {
        List<Id> ids = this.persistEdges(2);
        // Two batches of one request share an entry in the cache
        ConditionQuery root = this.edgeCacheRequest();
        IdQuery first = new IdQuery(root, ids.get(0));
        IdQuery second = new IdQuery(root, ids.get(1));
        this.cache.clearCache(null, false);
        this.assertEdgeIds(ids.subList(0, 1), this.fetchEdgeIds(this.cache, first));

        // The reader adds the second batch, but waits before it stores the entry
        Cache<Id, Object> edges = Whitebox.getInternalState(this.cache, "edgesCache");
        CountDownLatch filling = new CountDownLatch(1);
        CountDownLatch committed = new CountDownLatch(1);
        Cache<Id, Object> readerCache = Mockito.spy(edges);
        Mockito.doAnswer(invocation -> {
            filling.countDown();
            Assert.assertTrue(committed.await(10L, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(readerCache).update(Mockito.any(), Mockito.any());
        FutureTask<List<Id>> reading = new FutureTask<>(() -> {
            CachedGraphTransaction transaction = new CachedGraphTransaction(
                    this.params, this.params.loadGraphStore());
            try {
                Whitebox.setInternalState(transaction, "edgesCache", readerCache);
                return this.fetchEdgeIds(transaction, second);
            } finally {
                transaction.close();
            }
        });
        Thread reader = new Thread(reading);
        reader.setDaemon(true);

        // It starts when the commit is about to clear the cache. Then it either fills
        // the cache, or waits for the lock that the commit holds around the clear.
        Object guard = Whitebox.getInternalState(this.cache, "edgesGuard");
        AtomicLong[] locks = Whitebox.getInternalState(guard, "slots");
        Assert.assertEquals(1, locks.length);
        Cache<Id, Object> writerCache = Mockito.spy(edges);
        Mockito.doAnswer(invocation -> {
            reader.start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
            while (filling.getCount() > 0L && !waitsFor(reader, locks[0])) {
                Assert.assertFalse("The reader ended before it filled the cache",
                                   reading.isDone());
                Assert.assertTrue("The reader does not come to the cache",
                                  System.nanoTime() < end);
                Thread.sleep(1L);
            }
            return invocation.callRealMethod();
        }).when(writerCache).clear();
        Whitebox.setInternalState(guard, "cache", writerCache);
        try {
            this.cache.removeEdge((HugeEdge) this.cache.queryEdges(ids.get(0)).next());
            this.cache.commit();
        } finally {
            Whitebox.setInternalState(guard, "cache", edges);
            committed.countDown();
        }
        this.assertEdgeIds(ids.subList(1, 2), reading.get(10L, TimeUnit.SECONDS));
        Assert.assertTrue(this.fetchEdgeIds(this.cache, first).isEmpty());
    }

    private static boolean waitsFor(Thread thread, Object lock) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId());
        return info != null && info.getThreadState() == Thread.State.BLOCKED &&
               info.getLockInfo() != null &&
               info.getLockInfo().getIdentityHashCode() == System.identityHashCode(lock);
    }

    /**
     * Run a test with its own off-heap level for the vertices, as the shared one
     * can belong to the graph of another test. The test gets the memory level.
     */
    private void withOffheapLevel(OffheapCache offheap, Consumer<Cache<Id, Object>> test)
            throws Exception {
        Cache<Id, Object> vertices = Whitebox.getInternalState(this.cache, "verticesCache");
        Cache<Id, Object>[] levels = Whitebox.getInternalState(vertices, "caches");
        Cache<Id, Object> shared = levels[1];
        vertices.clear();
        levels[1] = offheap;
        try {
            test.accept(levels[0]);
        } finally {
            levels[1] = shared;
            AutoCloseable nativeCache = Whitebox.getInternalState(offheap, "cache");
            nativeCache.close();
        }
    }

    private void runAs(List<ExecutorService> clients, int client, IntConsumer step)
            throws Exception {
        clients.get(client).submit(() -> step.accept(client)).get(10L, TimeUnit.SECONDS);
    }

    private void writeName(CachedGraphTransaction transaction, Id id, String name) {
        // Create the schema if needed
        this.newVertex(id);
        transaction.addVertex(T.label, "person", T.id, id.asLong(), "name", name);
        transaction.commit();
    }

    /**
     * Read with an empty cache, and make a change after the backend returned the
     * rows and before the read fills the cache.
     */
    @SuppressWarnings("unchecked")
    private void readDuring(Runnable change, Consumer<CachedGraphTransaction> read) {
        this.cache.clearCache(null, false);
        AtomicReference<Runnable> pending = new AtomicReference<>(change);
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        Mockito.doAnswer(invocation -> {
            List<BackendEntry> rows = new ArrayList<>();
            // The memory store changes its entries in place
            ((Iterator<BackendEntry>) invocation.callRealMethod()).forEachRemaining(
                    row -> rows.add(((TextBackendEntry) row).copy()));
            Runnable next = pending.getAndSet(null);
            if (next != null) {
                next.run();
            }
            return rows.iterator();
        }).when(store).query(Mockito.any(Query.class));
        CachedGraphTransaction reader = new CachedGraphTransaction(this.params, store);
        try {
            read.accept(reader);
        } finally {
            reader.close();
        }
        Assert.assertNull(pending.get());
    }

    @Test
    public void testRamTableHitDoesNotReadBackendBeforeOptimization() {
        HugeVertex first = this.newVertex(IdGenerator.of(1L));
        HugeVertex second = this.newVertex(IdGenerator.of(2L));
        HugeEdge edge = this.newEdge(first, second);
        RamTable table = new RamTable(this.graph, 16, 16);
        table.addEdge(true, 1L, 2L, Directions.OUT, (int) edge.schemaLabel().id().asLong());
        HugeGraphParams params = Mockito.spy(this.params);
        Mockito.doReturn(table).when(params).ramtable();
        BackendStore store = Mockito.spy(this.params.loadGraphStore());
        CachedGraphTransaction transaction = new CachedGraphTransaction(params, store);
        try {
            transaction.clearCache(null, false);
            ConditionQuery query = new ConditionQuery(HugeType.EDGE);
            query.eq(HugeKeys.OWNER_VERTEX, first.id());
            query.eq(HugeKeys.DIRECTION, Directions.OUT);
            query.eq(HugeKeys.LABEL, edge.schemaLabel().id());
            Mockito.clearInvocations(store);
            Edge found =
                    QueryResults.one(transaction.queryEdges(query));
            Assert.assertEquals(edge.id(), found.id());
            Mockito.verify(store, Mockito.never()).query(Mockito.any(Query.class));
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testRejectedUndefinedRecordWarnsOnceForPublicAndRawQueries() {
        this.newVertex(IdGenerator.of(1L));
        Id id = IdGenerator.of(999L);
        Cache<Id, Object> vertices = Whitebox.getInternalState(this.cache, "verticesCache");
        vertices.update(id, HugeVertex.undefined(this.graph, id));
        ConditionQuery origin = new ConditionQuery(HugeType.VERTEX);
        origin.query(Condition.eq(this.graph.propertyKey("name").id(), "absent"));
        origin.optimized(OptimizedType.PRIMARY_KEY);
        origin.showHidden(true);
        String loggerName = "org.apache.hugegraph.backend.tx.AbstractTransaction";
        LoggerContext logging = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = logging.getConfiguration();
        LoggerConfig previous = configuration.getLoggers().get(loggerName);
        WarningCounter counter = new WarningCounter();
        counter.start();
        LoggerConfig logger = new LoggerConfig(loggerName, Level.WARN, false);
        logger.addAppender(counter, Level.WARN, null);
        configuration.removeLogger(loggerName);
        configuration.addLogger(loggerName, logger);
        logging.updateLoggers();
        try {
            Assert.assertFalse(this.cache.queryVertices(new IdQuery(origin, id)).hasNext());
            Assert.assertEquals(1, counter.count);
            Iterator<HugeVertex> raw = Whitebox.invoke(
                    CachedGraphTransaction.class, new Class<?>[]{Query.class},
                    "queryVerticesFromBackend", this.cache, new IdQuery(origin, id));
            Assert.assertFalse(raw.hasNext());
            Assert.assertEquals(2, counter.count);
        } finally {
            configuration.removeLogger(loggerName);
            if (previous != null) {
                configuration.addLogger(loggerName, previous);
            }
            logging.updateLoggers();
            counter.stop();
        }
    }

    private static final class WarningCounter extends AbstractAppender {

        private int count;

        private WarningCounter() {
            super("BatchWarningCounter", null, null, false, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            if (event.getMessage().getFormattedMessage().startsWith("Left record is found:")) {
                this.count++;
            }
        }
    }

    @Test
    public void testPostFilterDefersDeletingLabelToInvalidFilter() {
        HugeVertex vertex = this.newVertex(IdGenerator.of(1));
        vertex.schemaLabel().status(SchemaStatus.DELETING);

        Id name = this.graph.propertyKey("name").id();
        ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
        query.query(Condition.eq(name, "marko"));
        query.optimized(OptimizedType.INDEX);

        Class<?>[] classes = new Class<?>[]{QueryResultContext.class, HugeElement.class};
        QueryResultContext context = new QueryResultContext(query);
        boolean unmatched = Whitebox.invoke(
                CachedGraphTransaction.class, classes,
                "filterUnmatchedRecord", this.cache, context, vertex);
        Assert.assertTrue(unmatched);
        boolean invalid = Whitebox.invoke(
                CachedGraphTransaction.class, classes,
                "filterInvalidRecord", this.cache, context, vertex);
        Assert.assertFalse(invalid);
    }

    @Test
    public void testQueryVertexByIdKeepsDeletingLabel() {
        CachedGraphTransaction cache = this.cache();
        HugeVertex v1 = this.newVertex(IdGenerator.of(1));
        cache.addVertex(v1);
        cache.commit();

        v1.schemaLabel().status(SchemaStatus.DELETING);

        Assert.assertTrue(cache.queryVertices(v1.id()).hasNext());
        // Re-query to exercise cached records too
        Assert.assertTrue(cache.queryVertices(v1.id()).hasNext());
    }

    @Test
    public void testQueryEdgeByIdKeepsDeletingLabel() {
        CachedGraphTransaction cache = this.cache();
        HugeVertex v1 = this.newVertex(IdGenerator.of(1));
        HugeVertex v2 = this.newVertex(IdGenerator.of(2));
        cache.addVertex(v1);
        cache.addVertex(v2);
        cache.commit();

        HugeEdge edge = this.newEdge(v1, v2);
        cache.addEdge(edge);
        cache.commit();

        edge.schemaLabel().status(SchemaStatus.DELETING);

        Assert.assertTrue(cache.queryEdges(edge.id()).hasNext());
        // Re-query to exercise cached records too
        Assert.assertTrue(cache.queryEdges(edge.id()).hasNext());
    }

    @Test
    public void testEdgeCacheClearWhenUpdateVertex() {
        CachedGraphTransaction cache = this.cache();
        HugeVertex v1 = this.newVertex(IdGenerator.of(1));
        HugeVertex v2 = this.newVertex(IdGenerator.of(2));
        HugeVertex v3 = this.newVertex(IdGenerator.of(3));

        cache.addVertex(v1);
        cache.addVertex(v2);
        cache.commit();
        HugeEdge edge = this.newEdge(v1, v2);
        cache.addEdge(edge);
        cache.commit();
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(2)).hasNext());

        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "edgesCache", "size"));

        cache.addVertexProperty(new HugeVertexProperty<>(v3,
                                                         cache.graph().schema()
                                                              .getPropertyKey("name"),
                                                         "test-name"));
        cache.commit();
        Assert.assertEquals(0L,
                            Whitebox.invoke(cache, "edgesCache", "size"));

        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(1)).hasNext());
        Assert.assertTrue(cache.queryEdgesByVertex(IdGenerator.of(2)).hasNext());
        Assert.assertEquals(2L,
                            Whitebox.invoke(cache, "edgesCache", "size"));

        cache.addVertexProperty(new HugeVertexProperty<>(v1,
                                                         cache.graph().schema()
                                                              .getPropertyKey("name"),
                                                         "test-name"));
        cache.commit();

        Assert.assertEquals(0L,
                            Whitebox.invoke(cache, "edgesCache", "size"));
        String name = cache.queryEdgesByVertex(IdGenerator.of(1)).next().outVertex()
                           .value("name");
        Assert.assertEquals("test-name", name);
    }
}
