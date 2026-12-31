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

package org.apache.hugegraph.store.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.business.itrv2.MapLimitIterator;
import org.apache.hugegraph.structure.BaseElement;
import org.apache.hugegraph.structure.BaseVertex;
import org.junit.Test;

public class MapLimitIteratorBaseElementTest {

    @Test
    public void testLimitDedupKeepsOneVertexPerId() {
        BaseVertex first = vertex("v1");
        BaseVertex duplicate = vertex("v1");
        BaseVertex second = vertex("v2");

        ScanIterator iterator = new MapLimitIterator<BaseElement>(
                new ListScanIterator<>(List.of(first, duplicate, second)),
                BaseElement::id);

        List<BaseElement> result = drain(iterator);

        assertEquals(2, result.size());
        assertSame(first, result.get(0));
        assertSame(second, result.get(1));
    }

    private static BaseVertex vertex(String id) {
        return new BaseVertex(IdGenerator.of(id));
    }

    private static <T> List<T> drain(ScanIterator iterator) {
        List<T> result = new ArrayList<>();
        try {
            while (iterator.hasNext()) {
                result.add(iterator.next());
            }
        } finally {
            iterator.close();
        }
        return result;
    }

    private static class ListScanIterator<T> implements ScanIterator {

        private final Iterator<T> rows;

        private ListScanIterator(List<T> rows) {
            this.rows = rows.iterator();
        }

        @Override
        public boolean hasNext() {
            return this.rows.hasNext();
        }

        @Override
        public boolean isValid() {
            return this.rows.hasNext();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T1> T1 next() {
            return (T1) this.rows.next();
        }

        @Override
        public void close() {
        }
    }
}
