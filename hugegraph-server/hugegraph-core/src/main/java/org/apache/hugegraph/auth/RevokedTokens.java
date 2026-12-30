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
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.tx.GraphTransaction;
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

    private final AtomicLong lastClean = new AtomicLong(0L);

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
        GraphTransaction tx = this.graph.systemTransaction();
        tx.addVertex(tx.constructVertex(false, T.label, this.label, T.id, fingerprint,
                                        EXPIRE, new Date(expireAt)));
        tx.commitOrRollback();

        this.cleanIfNeeded();
    }

    boolean contains(String fingerprint) {
        // An existing record counts even if its properties can't be decoded.
        GraphTransaction tx = this.graph.systemTransaction();
        return tx.query(HugeType.VERTEX, IdGenerator.of(fingerprint)) != null;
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
        ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
        query.eq(HugeKeys.LABEL, this.graph.graph().vertexLabel(this.label).id());
        query.showHidden(true);
        query.capacity(Query.NO_CAPACITY);

        GraphTransaction tx = this.graph.systemTransaction();
        List<HugeVertex> expired = new ArrayList<>();
        Iterator<Vertex> records = tx.queryVertices(query);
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
}
