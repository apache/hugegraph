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

package org.apache.hugegraph.traversal.algorithm.records.record;

import org.apache.hugegraph.util.collection.IntIterator;
import org.eclipse.collections.impl.map.mutable.primitive.IntIntHashMap;

public final class Int2IntHashRecord implements Record {

    private final IntIntHashMap parents = new IntIntHashMap();

    @Override
    public IntIterator keys() {
        return IntIterator.wrap(this.parents.keySet().intIterator());
    }

    @Override
    public boolean containsKey(int node) {
        return this.parents.containsKey(node);
    }

    @Override
    public IntIterator get(int node) {
        int parent = this.parents.getIfAbsent(node, Integer.MIN_VALUE);
        if (parent == Integer.MIN_VALUE && !this.parents.containsKey(node)) {
            return IntIterator.EMPTY;
        }
        return IntIterator.wrap(parent);
    }

    @Override
    public void addPath(int node, int parent) {
        this.parents.put(node, parent);
    }

    @Override
    public int size() {
        return this.parents.size();
    }

    @Override
    public boolean concurrent() {
        return false;
    }
}
