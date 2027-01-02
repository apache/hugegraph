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

package org.apache.hugegraph.store.client;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgKvOrderedIterator;

import lombok.extern.slf4j.Slf4j;

/**
 * Proxy iterator orderly, to switch next one will happen when the current one is empty.
 * <p>
 * created on 2022/03/10
 *
 * @version 0.1.0
 */
@Slf4j
public class SequencedIterator implements HgKvIterator {

    private static final byte[] EMPTY_BYTES = new byte[0];
    private final List<HgKvOrderedIterator> sources;
    // The reader and a concurrent close claim disjoint sources before calling child code.
    private final AtomicInteger index = new AtomicInteger();
    private final long limit;
    private int lastSought = -1;
    private HgKvEntry entry;
    private long count;
    private byte[] position = EMPTY_BYTES;
    private byte[] position4Seeking = EMPTY_BYTES;

    SequencedIterator(List<HgKvOrderedIterator> iterators, long limit) {
        this.sources = new ArrayList<>(iterators);
        Collections.sort(this.sources);
        this.limit = limit <= 0 ? Long.MAX_VALUE : limit;
    }

    @Override
    public byte[] key() {
        if (this.entry != null) {
            return this.entry.key();
        }
        return null;
    }

    @Override
    public byte[] value() {
        if (this.entry != null) {
            return this.entry.value();
        }
        return null;
    }

    @Override
    public byte[] position() {
        return this.position;
    }

    @Override
    public void seek(byte[] pos) {
        if (pos != null) {
            this.position4Seeking = pos;
        }
    }

    @Override
    public boolean hasNext() {
        return this.nextSource() != null;
    }

    private HgKvOrderedIterator<HgKvEntry> nextSource() {
        try {
            int current = this.index.get();
            while (current < this.sources.size()) {
                HgKvOrderedIterator<HgKvEntry> source = this.sources.get(current);
                if (this.lastSought != current) {
                    source.seek(this.position4Seeking);
                    this.lastSought = current;
                }
                if (source.hasNext()) {
                    return this.index.get() == current ? source : null;
                }
                if (!this.index.compareAndSet(current, current + 1)) {
                    return null;
                }
                source.close();
                current = this.index.get();
            }
            return null;
        } catch (RuntimeException | Error failure) {
            this.closeRemaining(failure);
            throw failure;
        }
    }

    @Override
    public Object next() {
        HgKvOrderedIterator<HgKvEntry> source = this.nextSource();
        if (source == null) {
            throw new NoSuchElementException();
        }
        HgKvEntry next;
        byte[] position;
        try {
            next = source.next();
            position = source.position();
        } catch (RuntimeException | Error failure) {
            this.closeRemaining(failure);
            throw failure;
        }
        if (++this.count >= this.limit && !this.closeRemaining(null)) {
            throw new NoSuchElementException();
        }
        this.entry = next;
        this.position = position;
        return this.entry;
    }

    @Override
    public void close() {
        this.closeRemaining(null);
    }

    private boolean closeRemaining(Throwable readFailure) {
        int first = this.index.getAndSet(this.sources.size());
        if (first == this.sources.size()) {
            return false;
        }
        Throwable failure = readFailure;
        for (int i = first; i < this.sources.size(); i++) {
            try {
                this.sources.get(i).close();
            } catch (RuntimeException | Error e) {
                if (failure == null) {
                    failure = e;
                } else if (failure != e) {
                    failure.addSuppressed(e);
                }
            }
        }
        if (readFailure == null && failure instanceof RuntimeException e) {
            throw e;
        }
        if (readFailure == null && failure instanceof Error e) {
            throw e;
        }
        return true;
    }
}
