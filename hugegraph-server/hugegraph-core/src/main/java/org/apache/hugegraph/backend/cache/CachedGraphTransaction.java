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

package org.apache.hugegraph.backend.cache;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.CachedBackendStore.QueryId;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.query.ConditionQuery.OptimizedType;
import org.apache.hugegraph.query.IdQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.backend.query.QueryBatch;
import org.apache.hugegraph.backend.query.QueryResultContext;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.backend.store.BackendMutation;
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.backend.store.ram.RamTable;
import org.apache.hugegraph.backend.tx.GraphTransaction;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.event.EventListener;
import org.apache.hugegraph.exception.NotSupportException;
import org.apache.hugegraph.iterator.ExtendableIterator;
import org.apache.hugegraph.iterator.ListIterator;
import org.apache.hugegraph.perf.PerfUtil.Watched;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.Events;

import com.google.common.collect.ImmutableSet;

public final class CachedGraphTransaction extends GraphTransaction {

    private static final int MAX_CACHE_PROPS_PER_VERTEX = 10000;
    private static final int MAX_CACHE_EDGES_PER_QUERY = 100;
    private static final float DEFAULT_LEVEL_RATIO = 0.001f;
    private static final long AVG_VERTEX_ENTRY_SIZE = 40L;
    private static final long AVG_EDGE_ENTRY_SIZE = 100L;
    private static final int VERTEX_CACHE_SLOTS = 1024;
    // The edge cache is always cleared as a whole
    private static final int EDGE_CACHE_SLOTS = 1;

    /*
     * Retain graph caches and invalidation listeners between request leases.
     * Only graph close disposes the holder.
     */
    private static final ConcurrentMap<String, CacheListenerHolder>
            GRAPH_CACHE_EVENT_LISTENERS = new ConcurrentHashMap<>();

    /*
     * Same ref-counted lifecycle for the store event listener registered
     * on the BackendStoreProvider; see StoreListenerHolder.
     *
     * Replaces the removed protected static storeEventListenStatus field
     * that previously tracked store-listen state on GraphTransaction.
     */
    private static final ConcurrentMap<String, StoreListenerHolder>
            STORE_EVENT_LISTENERS = new ConcurrentHashMap<>();

    private final Cache<Id, Object> verticesCache;
    private final Cache<Id, Object> edgesCache;
    private final CacheGuard verticesGuard;
    private final CacheGuard edgesGuard;

    private EventListener cacheEventListener;
    private CacheListenerHolder holder;
    private StoreListenerHolder storeHolder;

    public CachedGraphTransaction(HugeGraphParams graph, BackendStore store) {
        super(graph, store);

        HugeConfig conf = graph.configuration();

        String type = conf.get(CoreOptions.VERTEX_CACHE_TYPE);
        long capacity = conf.get(CoreOptions.VERTEX_CACHE_CAPACITY);
        int expire = conf.get(CoreOptions.VERTEX_CACHE_EXPIRE);
        this.verticesCache = this.cache("vertex", type, capacity,
                                        AVG_VERTEX_ENTRY_SIZE, expire);

        type = conf.get(CoreOptions.EDGE_CACHE_TYPE);
        capacity = conf.get(CoreOptions.EDGE_CACHE_CAPACITY);
        expire = conf.get(CoreOptions.EDGE_CACHE_EXPIRE);
        this.edgesCache = this.cache("edge", type, capacity,
                                     AVG_EDGE_ENTRY_SIZE, expire);

        this.verticesGuard = CacheGuard.of(this.verticesCache, VERTEX_CACHE_SLOTS);
        this.edgesGuard = CacheGuard.of(this.edgesCache, EDGE_CACHE_SLOTS);

        this.listenChanges();
    }

    @Override
    public void close() {
        try {
            super.close();
        } finally {
            this.unlistenChanges();
        }
    }

    private Cache<Id, Object> cache(String prefix, String type, long capacity,
                                    long entrySize, long expire) {
        String name = prefix + "-" + this.params().spaceGraphName();
        Cache<Id, Object> cache;
        switch (type) {
            case "l1":
                cache = CacheManager.instance().cache(name, capacity);
                break;
            case "l2":
                long heapCapacity = (long) (DEFAULT_LEVEL_RATIO * capacity);
                cache = CacheManager.instance().levelCache(super.graph(),
                                                           name, heapCapacity,
                                                           capacity, entrySize);
                break;
            default:
                throw new NotSupportException("cache type '%s'", type);
        }
        // Convert the unit from seconds to milliseconds
        cache.expire(expire * 1000L);
        // Enable metrics for graph cache by default
        cache.enableMetrics(true);
        return cache;
    }

    private void listenChanges() {
        // Listen store event: "store.init", "store.clear", ...
        Set<String> storeEvents = ImmutableSet.of(Events.STORE_INIT,
                                                  Events.STORE_CLEAR,
                                                  Events.STORE_TRUNCATE);
        EventListener storeListener = event -> {
            if (storeEvents.contains(event.name())) {
                LOG.debug("Graph {} clear graph cache on event '{}'",
                          this.graph(), event.name());
                this.clearCache(null, true);
                return true;
            }
            return false;
        };
        BackendStoreProvider provider = this.store().provider();
        EventHub graphEventHub = this.params().graphEventHub();
        String graphName = this.params().spaceGraphName();
        StoreListenerHolder storeAcquired = STORE_EVENT_LISTENERS.compute(
                graphName, (key, existing) -> {
                    if (existing == null || existing.provider != provider || existing.hub != graphEventHub) {
                        // Graph close/reopen creates a new provider for the
                        // same graph name; replace the stale holder. Old
                        // transactions skip decrement via identity check.
                        if (existing != null) {
                            existing.provider.unlisten(existing.listener);
                        }
                        provider.listen(storeListener);
                        return new StoreListenerHolder(storeListener, provider, graphEventHub);
                    }
                    existing.refCount++;
                    return existing;
                });
        this.storeHolder = storeAcquired;

        // Listen cache event: "cache"(invalid cache item)
        EventListener listener = event -> {
            LOG.debug("Graph {} received graph cache event: {}",
                      this.graph(), event);
            Object[] args = event.args();
            E.checkArgument(args.length > 0 && args[0] instanceof String,
                            "Expect event action argument");
            if (Cache.ACTION_INVALID.equals(args[0])) {
                event.checkArgs(String.class, HugeType.class, Object.class);
                HugeType type = (HugeType) args[1];
                if (type.isVertex()) {
                    // Invalidate vertex cache
                    Object arg2 = args[2];
                    if (arg2 instanceof Id id) {
                        this.verticesGuard.invalidate(id);
                    } else if (arg2 != null && arg2.getClass().isArray()) {
                        int size = Array.getLength(arg2);
                        for (int i = 0; i < size; i++) {
                            Object id = Array.get(arg2, i);
                            E.checkArgument(id instanceof Id,
                                            "Expect instance of Id in array, " +
                                            "but got '%s'", id.getClass());
                            this.verticesGuard.invalidate((Id) id);
                        }
                    } else {
                        E.checkArgument(false,
                                        "Expect Id or Id[], but got: %s",
                                        arg2);
                    }
                } else if (type.isEdge()) {
                    /*
                     * Invalidate edge cache via clear instead of invalidate
                     * because of the cacheKey is QueryId not EdgeId
                     */
                    // this.edgesCache.invalidate(id);
                    this.edgesGuard.clear();
                }
                return true;
            } else if (Cache.ACTION_CLEAR.equals(args[0])) {
                event.checkArgs(String.class, HugeType.class);
                HugeType type = (HugeType) args[1];
                this.clearCache(type, false);
                return true;
            }
            return false;
        };
        CacheListenerHolder acquired = GRAPH_CACHE_EVENT_LISTENERS.compute(
                graphName, (key, existing) -> {
                    if (existing == null || existing.hub != graphEventHub) {
                        // Graph close/reopen creates a new EventHub for the
                        // same graph name; replace the stale holder. Old
                        // transactions skip decrement via identity check.
                        if (existing != null) {
                            existing.close();
                        }
                        graphEventHub.listen(Events.CACHE, listener);
                        return new CacheListenerHolder(listener, graphEventHub, () -> this.clearCache(null, false));
                    }
                    existing.refCount++;
                    return existing;
                });
        this.holder = acquired;
        this.cacheEventListener = acquired.listener;
    }

    private void unlistenChanges() {
        String graphName = this.params().spaceGraphName();
        CacheListenerHolder ours = this.holder;
        if (ours != null) {
            GRAPH_CACHE_EVENT_LISTENERS.compute(graphName, (key, existing) -> {
                if (existing == null || existing != ours) {
                    return existing;
                }
                existing.refCount--;
                return existing;
            });
            this.holder = null;
            this.cacheEventListener = null;
        }
        StoreListenerHolder storeOurs = this.storeHolder;
        if (storeOurs != null) {
            STORE_EVENT_LISTENERS.compute(graphName, (key, existing) -> {
                if (existing == null || existing != storeOurs) {
                    return existing;
                }
                existing.refCount--;
                return existing;
            });
            this.storeHolder = null;
        }
    }

    public static void closeGraph(HugeGraphParams params) {
        String graphName = params.spaceGraphName();
        EventHub graphEventHub = params.graphEventHub();
        try {
            GRAPH_CACHE_EVENT_LISTENERS.computeIfPresent(graphName, (key, existing) -> {
                if (existing.hub != graphEventHub) {
                    return existing;
                }
                existing.close();
                return null;
            });
        } finally {
            STORE_EVENT_LISTENERS.computeIfPresent(graphName, (key, storeHolder) -> {
                // The hub owns this graph generation even if the provider is pooled.
                if (storeHolder.hub != graphEventHub) {
                    return storeHolder;
                }
                storeHolder.provider.unlisten(storeHolder.listener);
                return null;
            });
        }
    }

    private void notifyChanges(String action, HugeType type, Id[] ids) {
        EventHub graphEventHub = this.params().graphEventHub();
        graphEventHub.notifyExcept(Events.CACHE, this.cacheEventListener,
                                   action, type, ids);
    }

    private void notifyChanges(String action, HugeType type) {
        EventHub graphEventHub = this.params().graphEventHub();
        graphEventHub.notifyExcept(Events.CACHE, this.cacheEventListener,
                                   action, type);
    }

    public void clearCache(HugeType type, boolean notify) {
        if (type == null || type == HugeType.VERTEX) {
            this.verticesGuard.clear();
        }
        if (type == null || type == HugeType.EDGE) {
            this.edgesGuard.clear();
        }

        if (notify) {
            this.notifyChanges(Cache.ACTION_CLEAR, null);
        }
    }

    private boolean enableCacheVertex() {
        return this.verticesCache.capacity() > 0L;
    }

    private boolean enableCacheEdge() {
        return this.edgesCache.capacity() > 0L;
    }

    private boolean bypassIndexCache(QueryResultContext context) {
        // Other HStore servers cannot invalidate these local caches. A stale
        // candidate can make index cleanup remove a valid shared entry.
        OptimizedType type = context.optimizedType();
        return (type == OptimizedType.INDEX || type == OptimizedType.INDEX_FILTER) &&
               this.store().provider().isHstore();
    }

    private boolean needCacheVertex(HugeVertex vertex) {
        return vertex.sizeOfSubProperties() <= MAX_CACHE_PROPS_PER_VERTEX;
    }

    @Override
    @Watched(prefix = "graphcache")
    protected QueryResults<HugeVertex> fetchVertexBatch(Query query) {
        // Direct paging needs backend metadata. Index paging gets its cursor from the IdHolder.
        if (!this.enableCacheVertex() || query.paging() ||
            query.idsSize() == 0 || query.conditionsSize() != 0) {
            return super.fetchVertexBatch(query);
        }
        QueryResultContext context = new QueryResultContext(query);
        if (this.bypassIndexCache(context)) {
            return super.fetchVertexBatch(query);
        }
        IdQuery missing = new IdQuery(query.resultType(), query);
        List<HugeVertex> vertices = new ArrayList<>();
        for (Id id : query.ids()) {
            HugeVertex vertex = (HugeVertex) this.verticesCache.get(id);
            if (vertex == null || vertex.expired()) {
                missing.query(id);
                if (vertex != null) {
                    this.verticesCache.invalidate(id);
                }
            } else {
                vertices.add(vertex);
            }
        }
        if (!missing.empty()) {
            long begin = this.verticesGuard.now();
            QueryResults<HugeVertex> fetched = super.fetchVertexBatch(vertices.isEmpty() ? query : missing);
            if (vertices.isEmpty() && !fetched.batches().hasNext()) {
                return fetched;
            }
            ListIterator<HugeVertex> candidates = QueryResults.toList(fetched.iterator());
            for (HugeVertex vertex : candidates.list()) {
                if (this.needCacheVertex(vertex)) {
                    this.verticesGuard.fill(vertex.id(), begin, () -> {
                        this.verticesCache.update(vertex.id(), vertex);
                    });
                }
                vertices.add(vertex);
            }
        }
        // Keep hits and misses in one logical batch for filtering and ID ordering.
        return this.filterExpiredBatches(new QueryResults<>(vertices.iterator(), context));
    }

    @Override
    protected QueryResults<HugeEdge> queryEdgesFromMemory(Query query) {
        RamTable ramtable = this.params().ramtable();
        if (ramtable != null && ramtable.matched(query)) {
            return new QueryResults<>(ramtable.query(query), query);
        }
        return null;
    }

    @Override
    @Watched(prefix = "graphcache")
    protected QueryResults<HugeEdge> fetchEdgeBatch(Query query) {
        QueryResultContext context = new QueryResultContext(query);
        List<Query> chain = context.queries();
        Query request = chain.get(chain.size() - 1);
        if (!this.enableCacheEdge() || request.empty() || request.paging() || request.bigCapacity() ||
            this.bypassIndexCache(context)) {
            return super.fetchEdgeBatch(query);
        }
        Id cacheKey = new QueryId(request);
        Id batchKey = new QueryId(query);
        // An empty label denotes the outer request itself without duplicating its text.
        String batchLabel = batchKey.equals(cacheKey) ? "" : batchKey.asString();
        CachedEdgeQuery group = new CachedEdgeQuery(this.edgesCache.get(cacheKey));
        Collection<HugeEdge> cached = group.get(batchLabel);
        if (cached != null) {
            for (HugeEdge edge : cached) {
                if (edge.expired()) {
                    this.edgesCache.invalidate(cacheKey);
                    cached = null;
                    break;
                }
            }
        }
        if (cached != null) {
            return this.filterExpiredBatches(new QueryResults<>(cached.iterator(), context));
        }
        long begin = this.edgesGuard.now();
        QueryResults<HugeEdge> fetched = super.fetchEdgeBatch(query);
        if (!fetched.batches().hasNext()) {
            // A distributed backend can transiently return an empty batch
            // while an owner or partition leader is being refreshed. Do not
            // turn that response into a negative cache entry. Local backends
            // retain the existing negative cache for stable empty queries.
            if (!this.store().provider().isHstore()) {
                this.cacheEdgeBatch(cacheKey, batchLabel, Collections.emptyList(), begin);
            }
            return fetched;
        }
        return fetched.mapBatches(batch -> {
            Iterator<HugeEdge> source = batch.results();
            List<HugeEdge> candidates = new ArrayList<>(MAX_CACHE_EDGES_PER_QUERY + 1);
            // Limit probing to this batch; never request another batch to fill the cache.
            while (candidates.size() <= MAX_CACHE_EDGES_PER_QUERY && source.hasNext()) {
                candidates.add(source.next());
            }
            if (candidates.size() <= MAX_CACHE_EDGES_PER_QUERY) {
                this.cacheEdgeBatch(cacheKey, batchLabel, candidates, begin);
            }
            return new QueryBatch<>(
                    new ExtendableIterator<>(candidates.iterator(), source), batch.context());
        });
    }

    private void cacheEdgeBatch(Id cacheKey, String batchLabel, List<HugeEdge> candidates,
                                long begin) {
        this.edgesGuard.fill(cacheKey, begin, () -> {
            CachedEdgeQuery existing = new CachedEdgeQuery(this.edgesCache.get(cacheKey)).copy();
            if (existing.put(batchLabel, candidates)) {
                this.edgesCache.update(cacheKey, existing.values);
            }
        });
    }

    /**
     * Keeps old values out of a cache that all transactions of a graph share. A
     * read can load a value, then a commit changes it, then the read fills the
     * cache. So each change is noted after its commit, and a read only fills the
     * cache if no change was noted since it began. Cache hits take no lock.
     */
    private static final class CacheGuard {

        private final Cache<Id, Object> cache;
        private final AtomicLong clock;
        // Time of the last change of any id in the slot, also its lock
        private final AtomicLong[] slots;

        private CacheGuard(Cache<Id, Object> cache, int slots) {
            this.cache = cache;
            this.clock = new AtomicLong();
            this.slots = new AtomicLong[slots];
            Arrays.setAll(this.slots, i -> new AtomicLong());
        }

        public static CacheGuard of(Cache<Id, Object> cache, int slots) {
            CacheGuard guard = cache.attachment();
            return guard != null ? guard : cache.attachment(new CacheGuard(cache, slots));
        }

        public long now() {
            return this.clock.get();
        }

        public void fill(Id id, long begin, Runnable update) {
            AtomicLong slot = this.slot(id);
            synchronized (slot) {
                if (slot.get() <= begin) {
                    update.run();
                }
            }
        }

        public void invalidate(Id id) {
            AtomicLong slot = this.slot(id);
            synchronized (slot) {
                slot.set(this.clock.incrementAndGet());
                this.cache.invalidate(id);
            }
        }

        /**
         * Note a commit of the value. It stays in the cache only if the cache
         * holds this very object, as updates change a cached vertex in place
         * and updates at the same moment share it. Any other object may be old.
         */
        public void commit(Id id, Object value) {
            AtomicLong slot = this.slot(id);
            synchronized (slot) {
                slot.set(this.clock.incrementAndGet());
                boolean kept = false;
                try {
                    kept = this.cache.get(id) == value &&
                           this.cache.updateIfPresent(id, value);
                } catch (Throwable e) {
                    // The value is stored, go on with the other changes of the commit
                    LOG.warn("Can't keep '{}' in cache", id, e);
                } finally {
                    if (!kept) {
                        this.cache.invalidate(id);
                    }
                }
            }
        }

        public void clear() {
            AtomicLong last = this.slots[this.slots.length - 1];
            for (AtomicLong slot : this.slots) {
                synchronized (slot) {
                    slot.set(this.clock.incrementAndGet());
                    if (slot == last) {
                        // With one slot no fill can add to an old value meanwhile
                        this.cache.clear();
                    }
                }
            }
        }

        private AtomicLong slot(Id id) {
            return this.slots[Math.floorMod(id.hashCode(), this.slots.length)];
        }
    }

    /** Nested lists retain the existing off-heap cache's serialization support. */
    private static final class CachedEdgeQuery {

        // Alternating batch query strings and raw candidate lists; never store filter closures.
        private final List<Object> values;

        @SuppressWarnings("unchecked")
        private CachedEdgeQuery(Object cached) {
            this.values = cached == null ? new ArrayList<>() :
                          (List<Object>) cached;
        }

        private CachedEdgeQuery copy() {
            return new CachedEdgeQuery(new ArrayList<>(this.values));
        }

        @SuppressWarnings("unchecked")
        public Collection<HugeEdge> get(String batch) {
            for (int i = 0; i < this.values.size(); i += 2) {
                if (this.values.get(i).equals(batch)) {
                    return (List<HugeEdge>) this.values.get(i + 1);
                }
            }
            return null;
        }

        public boolean put(String batch, List<HugeEdge> candidates) {
            if (this.get(batch) != null) {
                return false;
            }
            int size = candidates.size();
            for (int i = 1; i < this.values.size(); i += 2) {
                size += ((List<?>) this.values.get(i)).size();
            }
            if (size > MAX_CACHE_EDGES_PER_QUERY ||
                this.values.size() / 2 >= MAX_CACHE_EDGES_PER_QUERY) {
                return false;
            }
            this.values.add(batch);
            this.values.add(new ArrayList<>(candidates));
            return true;
        }
    }

    @Override
    @Watched(prefix = "graphcache")
    protected void commitMutation2Backend(BackendMutation... mutations) {
        // Collect changes before commit
        Collection<HugeVertex> updates = this.verticesInTxUpdated();
        Collection<HugeVertex> deletions = this.verticesInTxRemoved();
        Id[] vertexIds = new Id[updates.size() + deletions.size()];
        int vertexOffset = 0;

        int edgesInTxSize = this.edgesInTxSize();

        boolean stored = false;
        try {
            super.commitMutation2Backend(mutations);
            stored = true;
        } finally {
            /*
             * Remove changed vertices from cache whatever success or fail, except
             * a stored one that was changed in the cache. Don't put the new ones,
             * a later commit may have replaced them already.
             */
            if (this.enableCacheVertex()) {
                for (HugeVertex vertex : updates) {
                    vertexIds[vertexOffset++] = vertex.id();
                    if (stored && this.needCacheVertex(vertex)) {
                        this.verticesGuard.commit(vertex.id(), vertex);
                    } else {
                        this.verticesGuard.invalidate(vertex.id());
                    }
                }
                for (HugeVertex vertex : deletions) {
                    vertexIds[vertexOffset++] = vertex.id();
                    this.verticesGuard.invalidate(vertex.id());
                }
                if (vertexOffset > 0) {
                    this.notifyChanges(Cache.ACTION_INVALID,
                                       HugeType.VERTEX, vertexIds);
                }
            }

            /*
             * Update edge cache if any vertex or edge changed
             * For vertex change, the edges linked with should also be updated
             * Before we find a more precise strategy, just clear all the edge cache now
             */
            boolean invalidEdgesCache = (edgesInTxSize + updates.size() + deletions.size()) > 0;
            if (invalidEdgesCache && this.enableCacheEdge()) {
                // TODO: Use a more precise strategy to update the edge cache
                this.edgesGuard.clear();
                this.notifyChanges(Cache.ACTION_CLEAR, HugeType.EDGE);
            }
        }
    }

    @Override
    public void removeIndex(IndexLabel indexLabel) {
        try {
            super.removeIndex(indexLabel);
        } finally {
            // Update edge cache if needed (any edge-index is deleted)
            if (indexLabel.baseType() == HugeType.EDGE_LABEL) {
                // TODO: Use a more precise strategy to update the edge cache
                this.edgesGuard.clear();
                this.notifyChanges(Cache.ACTION_CLEAR, HugeType.EDGE);
            }
        }
    }

    /*
     * Store invalidation outlives request leases just like the graph cache.
     * The hub identifies the graph generation even when a provider is pooled.
     */
    private static final class StoreListenerHolder {

        final EventListener listener;
        final BackendStoreProvider provider;
        final EventHub hub;
        // Must only be read or written inside ConcurrentMap.compute() for the
        // enclosing registry; ConcurrentHashMap.compute() serialises per-key
        // access.
        int refCount;

        StoreListenerHolder(EventListener listener,
                            BackendStoreProvider provider, EventHub hub) {
            this.listener = listener;
            this.provider = provider;
            this.hub = hub;
            this.refCount = 1;
        }
    }
}
