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

package org.apache.hugegraph.store.business.itrv2;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Function;

import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.query.QueryTypeParam;

/**
 * Query data by multiple ids, return an iterator
 * ID query
 */
public class BatchGetIterator implements ScanIterator {

    private final Iterator<QueryTypeParam> iterator;

    private final Function<QueryTypeParam, byte[]> retriveFunction;

    /**
     * Checked before every id lookup, so a long run of absent ids inside one
     * hasNext() call stays responsive to cancellation and the execution
     * deadline. Throws to abort the iteration.
     */
    private final Runnable attemptCheck;

    private byte[] pos;

    /**
     * the record hasNext() has read and next() has not returned yet
     */
    private RocksDBSession.BackendColumn nextColumn;

    public BatchGetIterator(Iterator<QueryTypeParam> iterator,
                            Function<QueryTypeParam, byte[]> retriveFunction) {
        this(iterator, retriveFunction, () -> {
        });
    }

    public BatchGetIterator(Iterator<QueryTypeParam> iterator,
                            Function<QueryTypeParam, byte[]> retriveFunction,
                            Runnable attemptCheck) {
        this.iterator = iterator;
        this.retriveFunction = retriveFunction;
        this.attemptCheck = attemptCheck;
    }

    @Override
    public boolean hasNext() {
        // ids without a stored value are skipped, so next() never returns null
        while (this.nextColumn == null && this.iterator.hasNext()) {
            // absent ids do not return control to the caller, so cancellation
            // and the execution deadline are checked between attempts here
            this.attemptCheck.run();
            var param = this.iterator.next();
            byte[] key = param.getStart();
            var value = this.retriveFunction.apply(param);
            if (value != null) {
                this.nextColumn = RocksDBSession.BackendColumn.of(key, value);
            }
        }
        return this.nextColumn != null;
    }

    @Override
    public boolean isValid() {
        return hasNext();
    }

    @Override
    public RocksDBSession.BackendColumn next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        var column = this.nextColumn;
        this.nextColumn = null;
        this.pos = column.name;
        return column;
    }

    @Override
    public void close() {

    }

    @Override
    public byte[] position() {
        return this.pos;
    }

    @Override
    public long count() {
        long count = 0L;
        while (hasNext()) {
            next();
            count += 1;
        }
        return count;
    }

    @Override
    public void seek(byte[] position) {
        // not supported
    }
}
