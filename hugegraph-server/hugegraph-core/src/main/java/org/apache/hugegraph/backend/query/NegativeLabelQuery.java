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

package org.apache.hugegraph.backend.query;

import java.util.Set;

import org.apache.hugegraph.exception.NoIndexException;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.struct.schema.SchemaLabel;

/**
 * A graph scan with an optional property-index plan. Gremlin keeps the
 * original filters, including the label tests, on the traversal.
 */
public final class NegativeLabelQuery extends Query {

    private final Set<Object> excluded;
    private final ConditionQuery properties;

    public NegativeLabelQuery(Set<Object> excluded, ConditionQuery properties) {
        super(properties.resultType());
        this.excluded = Set.copyOf(excluded);
        this.properties = properties;
    }

    public boolean excludes(SchemaLabel label) {
        return this.excluded.contains(label.name()) || this.excluded.contains(label.id());
    }

    public Query boundedScan() {
        // An index cursor cannot resume a scan. Guard every fallback here,
        // including inherited edge labels and uncommitted changes.
        if (this.paging() || this.capacity() == NO_CAPACITY) {
            throw new NoIndexException("Negative label filters require complete index coverage " +
                                       "for paging or when query capacity is disabled");
        }
        Query scan = new Query(this.resultType());
        scan.copyBasic(this);
        // The retained Gremlin steps apply range after the local filters.
        // The raw scan is bounded by capacity alone.
        scan.offset(0L);
        scan.limit(NO_LIMIT);
        return scan;
    }

    public ConditionQuery properties() {
        return this.properties;
    }
}
