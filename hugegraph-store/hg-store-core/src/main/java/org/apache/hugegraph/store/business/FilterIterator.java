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

package org.apache.hugegraph.store.business;

import java.util.NoSuchElementException;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.backend.BackendColumn;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class FilterIterator<T extends RocksDBSession.BackendColumn> extends
                                                                    AbstractSelectIterator
        implements ScanIterator {

    private final ConditionQuery query;
    private T nextColumn;

    public FilterIterator(ScanIterator iterator, ConditionQuery query, HugeGraphSupplier graph) {
        super(graph);
        this.iterator = iterator;
        this.query = query;
        // log.info("operator sinking is used to filter data:{}",
        //         query.toString());
    }

    public static ScanIterator of(ScanIterator it, byte[] conditionQuery, String graph) {
        if (ArrayUtils.isEmpty(conditionQuery)) {
            return it;
        }
        try {
            ConditionQuery query = ConditionQuery.fromBytes(conditionQuery);
            if (!query.resultType().isVertex() && !query.resultType().isEdge()) {
                return it;
            }
            return new FilterIterator<>(it, query, BusinessHandlerImpl.getGraphSupplier(graph));
        } catch (RuntimeException failure) {
            try {
                it.close();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    @Override
    public boolean hasNext() {
        if (this.nextColumn != null) {
            return true;
        }
        boolean isVertex = this.query.resultType().isVertex();
        boolean filtered = isVertex || this.query.resultType().isEdge();
        while (this.iterator.hasNext()) {
            T column = this.iterator.next();
            if (!filtered || this.query.test(this.parseEntry(
                    BackendColumn.of(column.name, column.value), isVertex))) {
                this.nextColumn = column;
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isValid() {
        return false;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <E> E next() {
        if (!this.hasNext()) {
            throw new NoSuchElementException();
        }
        T column = this.nextColumn;
        this.nextColumn = null;
        return (E) column;
    }

    @Override
    public long count() {
        return iterator.count();
    }

    @Override
    public byte[] position() {
        return iterator.position();
    }

    @Override
    public void seek(byte[] position) {
        this.nextColumn = null;
        this.iterator.seek(position);
    }

    @Override
    public void close() {
        this.nextColumn = null;
        this.iterator.close();
    }
}
