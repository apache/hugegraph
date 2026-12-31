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

package org.apache.hugegraph.schema.builder;

import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.backend.tx.ISchemaTransaction;
import org.apache.hugegraph.exception.ExistedException;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaElement;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.GraphMode;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.LockUtil;

public abstract class AbstractBuilder {

    private final ISchemaTransaction transaction;
    private final HugeGraph graph;

    public AbstractBuilder(ISchemaTransaction transaction, HugeGraph graph) {
        E.checkNotNull(transaction, "transaction");
        E.checkNotNull(graph, "graph");
        this.transaction = transaction;
        this.graph = graph;
    }

    protected HugeGraph graph() {
        return this.graph;
    }

    protected Id validOrGenerateId(HugeType type, Id id, String name) {
        return this.transaction.validOrGenerateId(type, id, name);
    }

    protected void checkSchemaName(String name) {
        this.transaction.checkSchemaName(name);
    }

    protected Id rebuildIndex(IndexLabel indexLabel, Set<Id> dependencies) {
        return this.transaction.rebuildIndex(indexLabel, dependencies);
    }

    protected <V> V lockCheckAndCreateSchema(HugeType type, String name,
                                             Function<String, V> callback) {
        String spaceGraph = this.graph.spaceGraphName();
        LockUtil.Locks locks = new LockUtil.Locks(spaceGraph);
        try {
            locks.lockWrites(LockUtil.hugeType2Group(type),
                             IdGenerator.of(name));
            return this.transaction.createLocked(type, name,
                                                 () -> callback.apply(name));
        } finally {
            locks.unlock();
        }
    }

    /**
     * Update an existing schema element while holding the write lock of its
     * id, which is also the lock that the schema transaction saves it under.
     * The element comes from the schema cache and is shared by all threads,
     * so the checks, the changes and the save must all be done in the lock.
     * Servers that share the schema also lock the element between each other.
     *
     * @param type    the schema type
     * @param name    the schema name
     * @param loader  returns the current element by name, or null
     * @param updater checks, changes and saves the element
     * @return the updated element
     */
    protected <V extends SchemaElement> V lockCheckAndUpdateSchema(
            HugeType type, String name, Function<String, V> loader,
            Consumer<V> updater) {
        String spaceGraph = this.graph.spaceGraphName();
        LockUtil.Locks locks = new LockUtil.Locks(spaceGraph);
        V schema = loadSchema(type, name, loader);
        while (true) {
            V locked = schema;
            try {
                locks.lockWrites(LockUtil.hugeType2Group(type), locked.id());
                V current = this.transaction.updateLocked(locked, () -> {
                    // It may have been changed or replaced while waiting
                    V latest = loadSchema(type, name, loader);
                    if (latest.id().equals(locked.id())) {
                        updater.accept(latest);
                    }
                    return latest;
                });
                if (current.id().equals(locked.id())) {
                    return current;
                }
                // Recreated with another id, so another lock is needed
                schema = current;
            } finally {
                locks.unlock();
            }
        }
    }

    private static <V extends SchemaElement> V loadSchema(
            HugeType type, String name, Function<String, V> loader) {
        V schema = loader.apply(name);
        if (schema == null) {
            throw new NotFoundException("Can't update %s '%s' " +
                                        "since it doesn't exist",
                                        type.readableName(), name);
        }
        return schema;
    }

    protected void updateSchemaStatus(SchemaElement element,
                                      SchemaStatus status) {
        this.transaction.updateSchemaStatus(element, status);
    }

    protected void checkSchemaIdIfRestoringMode(HugeType type, Id id) {
        if (this.transaction.graphMode() == GraphMode.RESTORING) {
            E.checkArgument(id != null,
                            "Must provide schema id if in RESTORING mode");
            if (this.transaction.existsSchemaId(type, id)) {
                throw new ExistedException(type.readableName() + " id", id);
            }
        }
    }

    protected PropertyKey propertyKeyOrNull(String name) {
        return this.transaction.getPropertyKey(name);
    }

    protected VertexLabel vertexLabelOrNull(String name) {
        return this.transaction.getVertexLabel(name);
    }

    protected EdgeLabel edgeLabelOrNull(String name) {
        return this.transaction.getEdgeLabel(name);
    }

    protected IndexLabel indexLabelOrNull(String name) {
        return this.transaction.getIndexLabel(name);
    }
}
