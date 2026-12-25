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

package org.apache.hugegraph.auth;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.serializer.AbstractSerializer;
import org.apache.hugegraph.backend.store.BackendEntry;
import org.apache.hugegraph.backend.tx.GraphTransaction;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.DataType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.util.Log;
import org.apache.tinkerpop.gremlin.structure.Graph.Hidden;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.slf4j.Logger;

/**
 * Tokens revoked by logout, stored in the auth graph so that they stay revoked
 * after a restart and on every Server sharing the backend. A record is keyed by
 * {@link TokenGenerator#fingerprint} and is removed once its token has expired.
 */
class RevokedTokens extends SchemaDefine {

    private static final Logger LOG = Log.logger(RevokedTokens.class);

    static final String REVOKED_TOKEN = Hidden.hide("revoked_token");
    private static final String EXPIRE = hideField(REVOKED_TOKEN, "expire");

    /*
     * System schema ids normally come from a counter in creation order, and the
     * stored vertices refer to them. Take fixed ids from the other end of the
     * range, so that the ids of the schema created after this one don't move and
     * the data of existing stores stays readable.
     */
    private static final long REVOKED_TOKEN_ID = -127L;
    private static final long EXPIRE_ID = -126L;

    // Outlive the token itself, the clocks of the Servers may differ
    private static final long EXPIRE_MARGIN = TimeUnit.MINUTES.toMillis(10L);
    private static final long CLEAN_INTERVAL = TimeUnit.HOURS.toMillis(1L);
    // Max records to remove in one logout, each removal is a commit
    private static final int CLEAN_LIMIT = 100;
    // About twice raft.election_timeout, a follower needs that long to notice a dead leader
    private static final int RESTORE_ATTEMPTS = 9;
    private static final long RESTORE_PAUSE = TimeUnit.SECONDS.toMillis(3L);

    private final AtomicLong lastClean = new AtomicLong(0L);
    // Held for writing while the auth graph is cleared
    private final ReadWriteLock clearLock = new ReentrantReadWriteLock();

    RevokedTokens(HugeGraphParams graph) {
        super(graph, REVOKED_TOKEN);
    }

    @Override
    public void initSchemaIfNeeded() {
        if (this.existVertexLabel(this.label)) {
            return;
        }
        PropertyKey expire = this.schema().propertyKey(EXPIRE)
                                 .dataType(DataType.DATE)
                                 .id(EXPIRE_ID)
                                 .build();
        this.graph.schemaTransaction().addPropertyKey(expire);
        VertexLabel label = this.schema().vertexLabel(this.label)
                                .properties(EXPIRE)
                                .useCustomizeStringId()
                                .enableLabelIndex(true)
                                .id(REVOKED_TOKEN_ID)
                                .build();
        this.graph.schemaTransaction().addVertexLabel(label);
    }

    void add(String fingerprint, long expireAt) {
        this.clearLock.readLock().lock();
        try {
            this.save(fingerprint, new Date(expireAt));
        } finally {
            this.clearLock.readLock().unlock();
        }
        this.cleanIfNeeded();
    }

    boolean contains(String fingerprint) {
        this.clearLock.readLock().lock();
        try {
            GraphTransaction tx = this.graph.systemTransaction();
            tx.waitLatest();
            // Any entry counts, even one that can't be parsed
            return tx.query(HugeType.VERTEX, IdGenerator.of(fingerprint)) != null;
        } finally {
            this.clearLock.readLock().unlock();
        }
    }

    /**
     * Run an action that clears the auth graph, and write the records of the
     * tokens that haven't expired back. An unreadable record is kept for
     * unreadableTtl. Lookups and logouts on this Server wait meanwhile. Other
     * Servers don't see the records until they are written back, and a logout
     * on them in that time may be lost.
     */
    void keep(Runnable clear, long unreadableTtl) {
        this.clearLock.writeLock().lock();
        try {
            Map<String, Date> records = this.unexpired(unreadableTtl);
            try {
                clear.run();
            } catch (Throwable e) {
                // It may have removed the records before it failed
                try {
                    records.forEach(this::restore);
                } catch (Throwable suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            }
            records.forEach(this::restore);
        } finally {
            this.clearLock.writeLock().unlock();
        }
    }

    private Map<String, Date> unexpired(long unreadableTtl) {
        Map<String, Date> unexpired = new HashMap<>();
        if (!this.existVertexLabel(this.label)) {
            return unexpired;
        }
        long now = System.currentTimeMillis();
        GraphTransaction tx = this.graph.systemTransaction();
        tx.waitLatest();
        AbstractSerializer serializer = this.graph.serializer();
        // Entries instead of vertices, which leave out the unreadable ones
        Iterator<BackendEntry> entries = tx.query(this.queryAll()).iterator();
        try {
            while (entries.hasNext()) {
                BackendEntry entry = entries.next();
                Id id;
                Date expire;
                try {
                    HugeVertex record = serializer.readVertex(this.graph.graph(), entry);
                    id = record.id();
                    expire = record.value(EXPIRE);
                } catch (Throwable e) {
                    id = entry.originId();
                    expire = new Date(now + unreadableTtl);
                    LOG.warn("Keep the unreadable token record '{}'", id, e);
                }
                if (expire.getTime() + EXPIRE_MARGIN > now) {
                    unexpired.put(id.asString(), expire);
                }
            }
        } finally {
            CloseableIterator.closeIterator(entries);
        }
        return unexpired;
    }

    private void restore(String fingerprint, Date expire) {
        for (int i = 1; ; i++) {
            try {
                this.save(fingerprint, expire);
                return;
            } catch (RuntimeException e) {
                // The record is only in memory now, so don't give up at once
                LOG.warn("Failed to write a token record back, attempt {}", i, e);
                if (i >= RESTORE_ATTEMPTS) {
                    throw e;
                }
                try {
                    Thread.sleep(RESTORE_PAUSE);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private void save(String fingerprint, Date expire) {
        GraphTransaction tx = this.graph.systemTransaction();
        tx.addVertex(tx.constructVertex(false, T.label, this.label, T.id, fingerprint,
                                        EXPIRE, expire));
        tx.commitOrRollback();
    }

    private void cleanIfNeeded() {
        long now = System.currentTimeMillis();
        long last = this.lastClean.get();
        if (now - last < CLEAN_INTERVAL || !this.lastClean.compareAndSet(last, now)) {
            return;
        }
        try {
            if (this.clean(now - EXPIRE_MARGIN) >= CLEAN_LIMIT) {
                // Go on with the rest in the next logout
                this.lastClean.set(0L);
            }
        } catch (Throwable e) {
            // The logout itself has succeeded
            LOG.warn("Failed to clean expired token records", e);
        }
    }

    private int clean(long expiredBefore) {
        GraphTransaction tx = this.graph.systemTransaction();
        List<HugeVertex> expired = new ArrayList<>();
        Iterator<Vertex> records = tx.queryVertices(this.queryAll());
        try {
            while (expired.size() < CLEAN_LIMIT && records.hasNext()) {
                HugeVertex record = (HugeVertex) records.next();
                if (record.<Date>value(EXPIRE).getTime() < expiredBefore) {
                    expired.add(record);
                }
            }
        } finally {
            CloseableIterator.closeIterator(records);
        }
        expired.forEach(tx::removeVertex);
        tx.commitOrRollback();
        LOG.debug("Cleaned {} expired token records", expired.size());
        return expired.size();
    }

    private Query queryAll() {
        ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
        query.eq(HugeKeys.LABEL, this.graph.graph().vertexLabel(this.label).id());
        query.showHidden(true);
        query.capacity(Query.NO_CAPACITY);
        return query;
    }
}
