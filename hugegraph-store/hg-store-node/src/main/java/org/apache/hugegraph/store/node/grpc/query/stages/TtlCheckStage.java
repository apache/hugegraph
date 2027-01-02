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

package org.apache.hugegraph.store.node.grpc.query.stages;

import static org.apache.hugegraph.store.business.BusinessHandlerImpl.isIndexExpire;

import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.serializer.DirectBinarySerializer;
import org.apache.hugegraph.store.node.grpc.query.QueryStage;
import org.apache.hugegraph.store.node.grpc.query.model.PipelineResult;
import org.apache.hugegraph.store.node.grpc.query.model.PipelineResultType;

import lombok.extern.slf4j.Slf4j;

/**
 * check element ttl
 */
@Slf4j
public class TtlCheckStage implements QueryStage {

    public enum Mode {
        ELEMENT,
        ELEMENT_COUNT,
        RAW_INDEX_COUNT
    }

    private final Mode mode;
    private boolean isVertex;
    private HugeGraphSupplier graph;

    private final DirectBinarySerializer serializer = new DirectBinarySerializer();
    private long now;

    public TtlCheckStage() {
        this(Mode.ELEMENT);
    }

    public TtlCheckStage(Mode mode) {
        this.mode = mode;
    }

    @Override
    public void init(Object... objects) {
        this.isVertex = (boolean) objects[0];
        this.graph = (HugeGraphSupplier) objects[1];
        now = System.currentTimeMillis();
    }

    @Override
    public PipelineResult handle(PipelineResult result) {
        if (result.getResultType() != PipelineResultType.BACKEND_COLUMN) {
            return result;
        }
        var column = result.getColumn();
        try {
            if (this.mode == Mode.RAW_INDEX_COUNT) {
                return isIndexExpire(this.graph, column, this.now) ? null : result;
            }
            var element = this.isVertex ? this.serializer.parseSchemaVertex(this.graph, column.name, column.value) :
                          this.serializer.parseSchemaEdge(this.graph, column.name, column.value);
            return element.expiredTime() > 0 && element.expiredTime() < this.now ? null : result;
        } catch (Exception e) {
            if (this.mode != Mode.ELEMENT) {
                throw new IllegalStateException("Failed to read row TTL for COUNT", e);
            }
            log.error("parse element error", e);
            return null;
        }
    }

    @Override
    public String getName() {
        return "TTL_CHECK_STAGE";
    }
}
