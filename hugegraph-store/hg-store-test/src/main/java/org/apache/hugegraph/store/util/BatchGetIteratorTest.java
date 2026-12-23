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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.NoSuchElementException;

import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.business.itrv2.BatchGetIterator;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.junit.Test;

public class BatchGetIteratorTest {

    private static QueryTypeParam idParam(int id) {
        return QueryTypeParam.ofIdScanParam(new byte[]{(byte) id}, -1);
    }

    /**
     * Only the ids 2 and 4 have a stored value.
     */
    private static BatchGetIterator iterator(int... ids) {
        QueryTypeParam[] params = new QueryTypeParam[ids.length];
        for (int i = 0; i < ids.length; i++) {
            params[i] = idParam(ids[i]);
        }
        return new BatchGetIterator(List.of(params).iterator(), param -> {
            byte id = param.getStart()[0];
            return id == 2 || id == 4 ? new byte[]{id} : null;
        });
    }

    @Test
    public void testAbsentKeysAreSkipped() {
        BatchGetIterator iterator = iterator(1, 2, 3, 4, 5);

        for (byte expected : new byte[]{2, 4}) {
            assertTrue(iterator.hasNext());
            assertTrue(iterator.hasNext());
            RocksDBSession.BackendColumn column = iterator.next();
            assertArrayEquals(new byte[]{expected}, column.name);
            assertArrayEquals(new byte[]{expected}, iterator.position());
        }
        assertFalse(iterator.hasNext());
        assertFalse(iterator.isValid());
        assertThrows(NoSuchElementException.class, iterator::next);
    }

    @Test
    public void testOnlyAbsentKeys() {
        BatchGetIterator iterator = iterator(1, 3);

        assertFalse(iterator.hasNext());
        assertThrows(NoSuchElementException.class, iterator::next);
    }

    @Test
    public void testCountIgnoresAbsentKeys() {
        assertEquals(2L, iterator(1, 2, 3, 4).count());
    }
}
