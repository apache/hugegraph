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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CachedBackendStore.QueryId;
import org.apache.hugegraph.backend.cache.CachedGraphTransaction;
import org.apache.hugegraph.backend.cache.OffheapCache;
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
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.backend.store.ram.RamTable;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.event.EventListener;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeEdgeProperty;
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
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.mockito.Mockito;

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

    @Test
    public void testRefusedChangeIsNotVisible() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            // A property that the element has, a new one, and collections
            Object[][] changes = {{"text", "new"}, {"note", "new"},
                                  {"tags", "b"}, {"numbers", 2}};
            for (Object[] change : changes) {
                Object id = this.addCachedElement(isVertex);
                String old = this.stored(isVertex, id);

                Element element = this.element(isVertex, id);
                property(element, (String) change[0], change[1]);
                Assert.assertThrows(IllegalArgumentException.class, () -> {
                    property(element, "number", "not a number");
                });
                this.graph.tx().rollback();
                Assert.assertEquals(old, this.stored(isVertex, id));
            }
        }
    }

    @Test
    public void testRefusedFirstValueLeavesNoEmptyCollection() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);
            String old = this.stored(isVertex, id);

            Element element = this.element(isVertex, id);
            Assert.assertThrows(IllegalArgumentException.class, () -> {
                property(element, "numbers", "not a number");
            });
            this.graph.tx().rollback();
            Assert.assertEquals(old, this.stored(isVertex, id));
        }
    }

    @Test
    public void testChangeOfFailedCommitIsNotVisible() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);
            String old = this.stored(isVertex, id);

            Element element = this.element(isVertex, id);
            property(element, "note", "new");
            // Refused by the commit because it has no text
            this.graph.addVertex(T.label, "refused", T.id, 100L);
            Assert.assertThrows(IllegalArgumentException.class, () -> {
                this.graph.tx().commit();
            });
            this.graph.tx().rollback();
            Assert.assertEquals(old, this.stored(isVertex, id));
            if (isVertex) {
                // Nothing was written, so it's still the one that transactions share
                Assert.assertSame(element, this.element(true, id));
            }
        }
    }

    @Test
    public void testRefusedChangeOfEdgeIsNotInOffheap() throws Exception {
        this.initRefusedSchema();
        this.addCachedElement(false);
        this.runWithOffheap("edgesCache", new ArrayList<>(), () -> {
            for (boolean isCommit : new boolean[]{true, false}) {
                // The other direction is added to the cached edges after the first has changed
                this.cache.clearCache(HugeType.EDGE, false);
                this.graph.traversal().V(1L).bothE().property("note", "new").iterate();
                if (isCommit) {
                    this.graph.addVertex(T.label, "refused", T.id, 100L);
                    Assert.assertThrows(IllegalArgumentException.class, () -> {
                        this.graph.tx().commit();
                    });
                }
                this.graph.tx().rollback();
                this.cacheLevels("edgesCache")[0].clear();
                List<Edge> edges = this.graph.traversal().V(1L).bothE().toList();
                Assert.assertEquals(2, edges.size());
                for (Edge edge : edges) {
                    Assert.assertFalse(edge.property("note").isPresent());
                }
                this.graph.tx().commit();
            }
        });
    }

    @Test
    public void testRefusedChangeOfEdgeReadByOthersIsNotInOffheap() throws Exception {
        this.initRefusedSchema();
        this.addCachedElement(false);
        this.runWithOffheap("edgesCache", new ArrayList<>(), () -> {
            for (boolean isCommit : new boolean[]{true, false}) {
                // Only the first direction is cached when its edge changes
                this.cache.clearCache(HugeType.EDGE, false);
                this.graph.traversal().V(1L).bothE().next().property("note", "refused");
                // Another transaction adds the other direction to the cached edges
                runWithThreads(1, () -> {
                    this.graph.traversal().V(1L).bothE().toList();
                    this.graph.tx().commit();
                });
                if (isCommit) {
                    this.graph.addVertex(T.label, "refused", T.id, 100L);
                    Assert.assertThrows(IllegalArgumentException.class, () -> {
                        this.graph.tx().commit();
                    });
                }
                this.graph.tx().rollback();
                this.cacheLevels("edgesCache")[0].clear();
                List<Edge> edges = this.graph.traversal().V(1L).bothE().toList();
                Assert.assertEquals(2, edges.size());
                for (Edge edge : edges) {
                    Assert.assertFalse(edge.property("note").isPresent());
                }
                this.graph.tx().commit();
            }
        });
    }

    @Test
    public void testCollectionAddedToItself() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);
            property(this.element(isVertex, id), "numbers", ImmutableList.of(1, 2));
            this.graph.tx().commit();

            // The value that was read is the collection of the element in the cache
            for (String key : new String[]{"numbers", "tags"}) {
                String old = this.stored(isVertex, id);
                Element element = this.element(isVertex, id);
                property(element, key, element.value(key));
                this.graph.tx().rollback();
                Assert.assertEquals(old, this.stored(isVertex, id));

                property(element, key, element.value(key));
                this.graph.tx().commit();
            }
            Element element = this.element(isVertex, id);
            Assert.assertEquals(ImmutableList.of(1, 2, 1, 2), element.value("numbers"));
            Assert.assertEquals(ImmutableSet.of("a"), element.value("tags"));
        }
    }

    @Test
    public void testErrorOfStoreInCommit() throws Exception {
        this.initRefusedSchema();
        // Other Servers must drop the vertex too
        CountDownLatch invalidated = new CountDownLatch(2);
        EventListener listener = event -> {
            Object[] args = event.args();
            if (Cache.ACTION_INVALID.equals(args[0]) && args[1] == HugeType.VERTEX) {
                invalidated.countDown();
            }
            return true;
        };
        PropertyKey note = this.graph.propertyKey("note");
        for (boolean isVertex : new boolean[]{true, false}) {
            for (boolean isStored : new boolean[]{false, true}) {
                Object id = this.addCachedElement(isVertex);
                String old = this.stored(isVertex, id);

                BackendStore store = Mockito.spy(this.params.loadGraphStore());
                BackendException error = new BackendException("Error of the store");
                if (isStored) {
                    // Only the answer is lost
                    Mockito.doAnswer(call -> {
                        call.callRealMethod();
                        throw error;
                    }).when(store).commitTx();
                } else {
                    Mockito.doThrow(error).when(store).beginTx();
                }
                HugeElement element = (HugeElement) this.element(isVertex, id);
                CachedGraphTransaction writer = new CachedGraphTransaction(this.params, store);
                this.params.graphEventHub().listen(Events.CACHE, listener);
                try {
                    if (isVertex) {
                        writer.addVertexProperty(new HugeVertexProperty<>(element, note, "new"));
                    } else {
                        writer.addEdgeProperty(new HugeEdgeProperty<>(element, note, "new"));
                    }
                    Assert.assertThrows(BackendException.class, writer::commit);
                    Assert.assertTrue(!isVertex || !isStored ||
                                      invalidated.await(5L, TimeUnit.SECONDS));
                } finally {
                    this.params.graphEventHub().unlisten(Events.CACHE, listener);
                    writer.close();
                }
                // The next read finds what is stored
                String expected = isStored ? old.replace("{", "{note=new, ") : old;
                Assert.assertEquals(expected, this.stored(isVertex, id));
            }
        }
    }

    @Test
    public void testErrorOfCacheAfterCommitKeepsStoredChange() throws Exception {
        this.initRefusedSchema();
        this.graph.addVertex(T.label, "refused", T.id, 2L, "text", "old");
        Object[] ids = {this.addCachedElement(true), 2L};
        List<Error> errors = new ArrayList<>();
        this.runWithOffheap("verticesCache", errors, () -> {
            Element[] elements = new Element[ids.length];
            for (int i = 0; i < ids.length; i++) {
                elements[i] = this.element(true, ids[i]);
                property(elements[i], "note", "new");
            }
            // The JVM can throw the same object again, here by the write and the removal
            errors.addAll(Collections.nCopies(2, new OutOfMemoryError("No native memory")));
            try {
                this.graph.tx().commit();
            } catch (Throwable e) {
                // The answer may be an error, but the change is stored
                Assert.assertContains("No native memory", e.toString());
            }

            // Other transactions can share these elements and store them again
            for (Element element : elements) {
                Assert.assertEquals("new", element.value("note"));
            }
            for (Object id : ids) {
                Assert.assertEquals("new", this.element(true, id).value("note"));
            }
            // The off-heap level must not have an old value either
            this.cacheLevels("verticesCache")[0].clear();
            for (Object id : ids) {
                Vertex vertex = (Vertex) this.element(true, id);
                Assert.assertEquals("new", vertex.value("note"));
                vertex.property("text", "last");
            }
            this.graph.tx().commit();
            this.cache.clearCache(null, false);
            for (Object id : ids) {
                Assert.assertEquals("new", this.element(true, id).value("note"));
            }
        });
    }

    @Test
    public void testErrorOfCacheAfterDeletion() throws Exception {
        this.initRefusedSchema();
        Vertex other = this.graph.addVertex(T.label, "refused", T.id, 2L, "text", "old");
        Object id = this.addCachedElement(true);
        ((Vertex) this.element(true, id)).addEdge("refused_edge", other, "text", "old");
        List<Error> errors = new ArrayList<>();
        this.runWithOffheap("verticesCache", errors, () -> {
            Assert.assertTrue(this.graph.traversal().V(2L).inE().hasNext());
            this.graph.vertices(id).next().remove();
            errors.add(new OutOfMemoryError("No native memory"));
            try {
                this.graph.tx().commit();
            } catch (Throwable e) {
                Assert.assertContains("No native memory", e.toString());
            }
            Assert.assertFalse(this.graph.vertices(id).hasNext());
            Assert.assertFalse(this.graph.traversal().V(2L).inE().hasNext());
        });
    }

    @Test
    public void testFailedCommitAfterDeletionOfEdgesInParts() throws Exception {
        this.initRefusedSchema();
        Vertex deleted = this.graph.addVertex(T.label, "refused", T.id, 2L, "text", "old");
        deleted.addEdge("refused_edge", deleted, "text", "old");
        Object id = this.addCachedElement(true);
        this.runWithOffheap("verticesCache", new ArrayList<>(), () -> {
            String old = this.stored(true, id);
            Object transaction = this.params.graphTransaction();
            Integer parts = Whitebox.getInternalState(transaction, "commitPartOfAdjacentEdges");
            Whitebox.setInternalState(transaction, "commitPartOfAdjacentEdges", 1);
            Element element = this.element(true, id);
            try {
                property(element, "note", "new");
                this.graph.vertices(2L).next().remove();
                // The edges are deleted first, then the commit refuses this vertex
                this.graph.addVertex(T.label, "refused", T.id, 100L);
                Assert.assertThrows(IllegalArgumentException.class, () -> {
                    this.graph.tx().commit();
                });
                this.graph.tx().rollback();
            } finally {
                Whitebox.setInternalState(transaction, "commitPartOfAdjacentEdges", parts);
            }
            Assert.assertFalse(this.graph.traversal().V(2L).outE().hasNext());
            Assert.assertFalse(element.property("note").isPresent());
            Assert.assertEquals(old, this.stored(true, id));
            this.cacheLevels("verticesCache")[0].clear();
            Assert.assertEquals(old, this.stored(true, id));
        });
    }

    @Test
    public void testOldVertexIsNotReadAfterFailedRemoval() throws Exception {
        this.initRefusedSchema();
        Object id = this.addCachedElement(true);
        List<Error> errors = new ArrayList<>();
        for (int errorCount : new int[]{2, 3}) {
            for (boolean removed : new boolean[]{false, true}) {
                this.graph.addVertex(T.label, "refused", T.id, id, "text", "old");
                this.runWithOffheap("verticesCache", errors, () -> {
                    Assert.assertEquals("old", this.element(true, id).value("text"));
                    if (removed) {
                        this.element(true, id).remove();
                    } else {
                        // An insert, so the transaction has the id only once
                        this.graph.addVertex(T.label, "refused", T.id, id, "text", "new");
                    }
                    addErrors(errors, errorCount);
                    this.assertCommitFailsTwice();
                    Assert.assertEquals(errorCount - 2, errors.size());

                    // With three errors the first read can't clear the cache
                    for (int i = 0; i < 2; i++) {
                        List<Vertex> vertices = this.graph.traversal().V(id).toList();
                        Assert.assertEquals(removed ? 0 : 1, vertices.size());
                        for (Vertex vertex : vertices) {
                            Assert.assertEquals("new", vertex.value("text"));
                        }
                        this.graph.tx().commit();
                        Assert.assertEquals(0, errors.size());
                    }
                    // And the cache is used again
                    if (!removed) {
                        Assert.assertSame(this.element(true, id), this.element(true, id));
                    }
                    Assert.assertEquals(removed ? 0L : 1L,
                                        this.cacheLevels("verticesCache")[1].size());
                });
            }
        }
    }

    @Test
    public void testOldEdgesAreNotReadAfterFailedClear() throws Exception {
        this.initRefusedSchema();
        Object id = this.addCachedElement(false);
        List<Error> errors = new ArrayList<>();
        this.runWithOffheap("edgesCache", errors, () -> {
            Assert.assertEquals(2, this.graph.traversal().V(1L).bothE().toList().size());
            this.element(false, id).property("note", "new");
            addErrors(errors, 2);
            this.assertCommitFailsTwice();
            this.assertNotesOfEdges("new");

            for (boolean isCommit : new boolean[]{true, false}) {
                // This caches the edges again after the first one has changed
                this.graph.traversal().V(1L).bothE().property("note", "refused").iterate();
                addErrors(errors, 1);
                if (isCommit) {
                    this.graph.addVertex(T.label, "refused", T.id, 100L);
                    Assert.assertThrows(IllegalArgumentException.class, () -> {
                        this.graph.tx().commit();
                    });
                    this.graph.tx().rollback();
                } else {
                    Assert.assertThrows(OutOfMemoryError.class, () -> {
                        this.graph.tx().rollback();
                    });
                }
                Assert.assertEquals(0, errors.size());
                this.assertNotesOfEdges("new");
            }
        });
    }

    @Test
    public void testOldVertexIsNotReadAfterTooBigUpdate() throws Exception {
        this.initRefusedSchema();
        Object id = this.addCachedElement(true);
        this.runWithOffheap("verticesCache", new ArrayList<>(), () -> {
            Assert.assertEquals("old", this.element(true, id).value("text"));
            // The off-heap level doesn't take it
            String big = "x".repeat(150 * 1024);
            this.graph.addVertex(T.label, "refused", T.id, id, "text", big);
            this.graph.tx().commit();
            // The heap level drops its copy at any time
            this.cacheLevels("verticesCache")[0].clear();
            Assert.assertEquals(big, this.element(true, id).value("text"));
        });
    }

    @Test
    public void testOldEdgesAreNotReadAfterFailedNotify() throws Exception {
        this.initRefusedSchema();
        Object id = this.addCachedElement(false);
        this.runWithOffheap("edgesCache", new ArrayList<>(), () -> {
            Assert.assertEquals(2, this.graph.traversal().V(1L).bothE().toList().size());
            this.element(false, id).property("note", "new");
            this.graph.addVertex(T.label, "refused", T.id, 7L, "text", "new");

            // Every notify fails without it
            Object executor = Whitebox.getInternalState(EventHub.class, "executor");
            Whitebox.setInternalState(EventHub.class, "executor", null);
            try {
                Assert.assertThrows(IllegalStateException.class, () -> {
                    this.graph.tx().commit();
                });
            } finally {
                Whitebox.setInternalState(EventHub.class, "executor", executor);
            }
            this.assertNotesOfEdges("new");
        });
    }

    @Test
    public void testRefusedChangeIsNotReadAfterFailedUndo() {
        this.initRefusedSchema();
        Object id = this.addCachedElement(true);
        this.element(true, id).property("text", "refused");
        List<Runnable> undos = Whitebox.getInternalState(this.params.graphTransaction(),
                                                         "propertyUndos");
        undos.add(() -> {
            throw new OutOfMemoryError("No memory for the undo");
        });
        Assert.assertThrows(OutOfMemoryError.class, () -> {
            this.graph.tx().rollback();
        });
        Assert.assertEquals("old", this.element(true, id).value("text"));
    }

    private void assertCommitFailsTwice() {
        Throwable error = Assert.assertThrows(OutOfMemoryError.class, () -> {
            this.graph.tx().commit();
        });
        Assert.assertEquals("No native memory 0", error.getMessage());
        Assert.assertEquals("No native memory 1", error.getSuppressed()[0].getMessage());
    }

    private void assertNotesOfEdges(String note) {
        for (int i = 0; i < 2; i++) {
            List<Edge> edges = this.graph.traversal().V(1L).bothE().toList();
            Assert.assertEquals(2, edges.size());
            for (Edge edge : edges) {
                Assert.assertEquals(note, edge.value("note"));
            }
            this.graph.tx().commit();
        }
    }

    private static void addErrors(List<Error> errors, int count) {
        for (int i = 0; i < count; i++) {
            errors.add(new OutOfMemoryError("No native memory " + i));
        }
    }

    @Test
    public void testRefusedCollectionUpdateIsUndone() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);
            String old = this.stored(isVertex, id);

            // The transaction refuses it after the collection was changed
            Element element = this.element(isVertex, id);
            element.remove();
            for (Object[] change : new Object[][]{{"tags", "b"}, {"numbers", 2}}) {
                Assert.assertThrows(IllegalArgumentException.class, () -> {
                    property(element, (String) change[0], change[1]);
                });
            }
            this.graph.tx().rollback();
            Assert.assertEquals(old, this.stored(isVertex, id));
        }
    }

    @Test
    public void testRollbackKeepsUpdatesOfOthers() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);

            // Both transactions get the same element from the cache
            Element element = this.element(isVertex, id);
            property(element, "text", "refused");
            property(element, "note", "refused");
            property(element, "tags", "refused");
            property(element, "numbers", 1);
            runWithThreads(1, () -> {
                Element other = this.element(isVertex, id);
                property(other, "text", "good");
                property(other, "note", "good");
                property(other, "tags", "good");
                property(other, "numbers", 2);
                this.graph.tx().commit();
            });
            this.graph.tx().rollback();

            Assert.assertEquals("good", element.value("text"));
            Assert.assertEquals("good", element.value("note"));
            Assert.assertEquals(ImmutableSet.of("a", "good"), element.value("tags"));
            Assert.assertEquals(ImmutableList.of(2), element.value("numbers"));
        }
    }

    @Test
    public void testRollbackKeepsCollectionOfOthers() {
        this.initRefusedSchema();
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);

            Element element = this.element(isVertex, id);
            property(element, "numbers", 1);
            runWithThreads(1, () -> {
                // Now it is another collection than the one that has the 1
                Element other = this.element(isVertex, id);
                other.property("numbers").remove();
                this.graph.tx().commit();
                property(other, "numbers", 2);
                this.graph.tx().commit();
            });
            this.graph.tx().rollback();
            Assert.assertEquals(ImmutableList.of(2), element.value("numbers"));
        }
    }

    @Test
    public void testRemovePropertyRemovedByOthersKeepsIndex() {
        this.initRefusedSchema();
        SchemaManager schema = this.graph.schema();
        schema.indexLabel("refusedByText").onV("refused").by("text")
              .secondary().rebuild(false).create();
        schema.indexLabel("refusedEdgeByText").onE("refused_edge").by("text")
              .secondary().rebuild(false).create();
        PropertyKey note = this.graph.propertyKey("note");
        for (boolean isVertex : new boolean[]{true, false}) {
            Object id = this.addCachedElement(isVertex);
            property(this.element(isVertex, id), "note", "n");
            this.graph.tx().commit();
            this.stored(isVertex, id);

            // Another transaction removes the property right after the check for it
            HugeElement element = Mockito.spy((HugeElement) this.element(isVertex, id));
            Mockito.doAnswer(call -> {
                Object found = call.callRealMethod();
                runWithThreads(1, () -> {
                    this.element(isVertex, id).property("note").remove();
                    this.graph.tx().commit();
                });
                return found;
            }).doCallRealMethod().when(element).hasProperty(note.id());
            if (isVertex) {
                this.graph.removeVertexProperty(
                        new HugeVertexProperty<>(element, note, "n"));
            } else {
                this.graph.removeEdgeProperty(new HugeEdgeProperty<>(element, note, "n"));
            }
            this.graph.tx().commit();

            Assert.assertFalse(this.stored(isVertex, id).contains("note"));
            long count = isVertex ?
                         this.graph.traversal().V().has("refused", "text", "old")
                                   .count().next() :
                         this.graph.traversal().E().has("refused_edge", "text", "old")
                                   .count().next();
            Assert.assertEquals(1L, count);
        }
    }

    private Cache<Id, Object>[] cacheLevels(String name) {
        Cache<Id, Object> cache = Whitebox.getInternalState(this.cache, name);
        return Whitebox.getInternalState(cache, "caches");
    }

    /** Run with an empty cache that has its own off-heap level, which throws the errors first */
    private void runWithOffheap(String name, List<Error> errors, Runnable test) throws Exception {
        OffheapCache offheap = new OffheapCache(this.graph, 100, 1024, 1) {
            @Override
            protected boolean write(Id id, Object value, long timeOffset) {
                this.fail();
                return super.write(id, value, timeOffset);
            }

            @Override
            protected void remove(Id id) {
                this.fail();
                super.remove(id);
            }

            @Override
            public void clear() {
                this.fail();
                super.clear();
            }

            private void fail() {
                if (!errors.isEmpty()) {
                    throw errors.remove(0);
                }
            }
        };
        this.graph.tx().commit();
        this.cache.clearCache(null, false);
        Cache<Id, Object>[] levels = this.cacheLevels(name);
        Cache<Id, Object> shared = levels[1];
        levels[1] = offheap;
        try {
            test.run();
        } finally {
            levels[1] = shared;
            AutoCloseable nativeCache = Whitebox.getInternalState(offheap, "cache");
            nativeCache.close();
        }
    }

    private void initRefusedSchema() {
        SchemaManager schema = this.graph.schema();
        schema.propertyKey("text").asText().create();
        schema.propertyKey("note").asText().create();
        schema.propertyKey("number").asInt().create();
        schema.propertyKey("tags").asText().valueSet().create();
        schema.propertyKey("numbers").asInt().valueList().create();
        String[] all = {"text", "note", "number", "tags", "numbers"};
        String[] nullable = {"note", "number", "tags", "numbers"};
        schema.vertexLabel("refused").useCustomizeNumberId()
              .properties(all).nullableKeys(nullable).create();
        schema.edgeLabel("refused_edge")
              .sourceLabel("refused").targetLabel("refused")
              .properties(all).nullableKeys(nullable).create();
    }

    private Object addCachedElement(boolean isVertex) {
        Object[] values = {T.label, "refused", T.id, 1L, "text", "old", "tags", "a"};
        Vertex vertex = this.graph.addVertex(values);
        Object id = vertex.id();
        if (!isVertex) {
            id = vertex.addEdge("refused_edge", vertex, "text", "old", "tags", "a").id();
        }
        this.graph.tx().commit();
        // The first read fills the cache
        this.stored(isVertex, id);
        return id;
    }

    private Element element(boolean isVertex, Object id) {
        return isVertex ? this.graph.vertices(id).next() : this.graph.edges(id).next();
    }

    private String stored(boolean isVertex, Object id) {
        Map<String, Object> values = new TreeMap<>();
        this.element(isVertex, id).properties().forEachRemaining(property -> {
            values.put(property.key(), property.value());
        });
        this.graph.tx().commit();
        return values.toString();
    }

    private static void property(Element element, String key, Object value) {
        if (element instanceof Vertex vertex) {
            vertex.property(key, value);
        } else {
            element.property(key, value);
        }
    }
}
