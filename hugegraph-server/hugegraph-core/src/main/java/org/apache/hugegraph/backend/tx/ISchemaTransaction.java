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

package org.apache.hugegraph.backend.tx;

import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaElement;
import org.apache.hugegraph.struct.schema.SchemaLabel;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.GraphMode;
import org.apache.hugegraph.type.define.SchemaStatus;

public interface ISchemaTransaction {
    List<PropertyKey> getPropertyKeys();

    Id removePropertyKey(Id pkey);

    PropertyKey getPropertyKey(Id id);

    PropertyKey getPropertyKey(String name);

    Id clearOlapPk(PropertyKey propertyKey);

    void addVertexLabel(VertexLabel label);

    void updateVertexLabel(VertexLabel label);

    Id removeVertexLabel(Id label);

    List<VertexLabel> getVertexLabels();

    VertexLabel getVertexLabel(Id id);

    VertexLabel getVertexLabel(String name);

    List<EdgeLabel> getEdgeLabels();

    Id addPropertyKey(PropertyKey pkey);

    void updatePropertyKey(PropertyKey pkey);

    void updateEdgeLabel(EdgeLabel label);

    void addEdgeLabel(EdgeLabel label);

    Id removeEdgeLabel(Id id);

    EdgeLabel getEdgeLabel(Id id);

    EdgeLabel getEdgeLabel(String name);

    void addIndexLabel(SchemaLabel schemaLabel, IndexLabel indexLabel);

    void updateIndexLabel(IndexLabel label);

    Id removeIndexLabel(Id id);

    Id rebuildIndex(SchemaElement schema);

    Id rebuildIndex(SchemaElement schema, Set<Id> dependencies);

    List<IndexLabel> getIndexLabels();

    IndexLabel getIndexLabel(Id id);

    IndexLabel getIndexLabel(String name);

    void close();

    Id getNextId(HugeType type);

    Id validOrGenerateId(HugeType type, Id id, String name);

    void checkSchemaName(String name);

    String graphName();

    String spaceGraphName();

    void updateSchemaStatus(SchemaElement element, SchemaStatus status);

    GraphMode graphMode();

    boolean existsSchemaId(HugeType type, Id id);

    void removeIndexLabelFromBaseLabel(IndexLabel indexLabel);

    void createIndexLabelForOlapPk(PropertyKey propertyKey);

    void removeSchema(SchemaElement schema);

    /**
     * Run an update or the removal of a schema element while no other Server
     * changes the element. If Servers share the schema, 'update' then gets the
     * element from this transaction as it is stored, not an older copy.
     * The caller holds the LockUtil lock of the element.
     */
    default <V> V updateLocked(SchemaElement schema, Supplier<V> update) {
        return update.get();
    }

    /**
     * Run the creation of a schema element while no other Server creates one
     * with the same type and name.
     * The caller holds the LockUtil lock of the name.
     */
    default <V> V createLocked(HugeType type, String name, Supplier<V> create) {
        return create.get();
    }
}
