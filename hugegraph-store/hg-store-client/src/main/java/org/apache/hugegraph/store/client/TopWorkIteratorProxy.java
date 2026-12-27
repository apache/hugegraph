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

import java.util.ArrayDeque;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;

/**
 * created on 2021/10/21
 *
 * @version 0.1.0
 */
class TopWorkIteratorProxy implements HgKvIterator {

    private static final byte[] EMPTY_BYTES = new byte[0];
    private final long limit;
    private Queue<HgKvIterator> queue;
    private volatile HgKvIterator<HgKvEntry> iterator;
    private HgKvEntry entry;
    private long count;

    TopWorkIteratorProxy(List<HgKvIterator> iterators, long limit) {
        this.queue = new ArrayDeque<>(iterators);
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
        HgKvIterator<HgKvEntry> current = this.iterator;
        return current != null ? current.position() : EMPTY_BYTES;
    }

    @Override
    public void seek(byte[] position) {
        HgKvIterator<HgKvEntry> current = this.iterator;
        if (current != null) {
            current.seek(position);
        }
    }

    @Override
    public boolean hasNext() {
        return this.nextSource() != null;
    }

    private HgKvIterator<HgKvEntry> nextSource() {
        try {
            while (true) {
                HgKvIterator<HgKvEntry> source;
                synchronized (this) {
                    if (this.iterator != null || this.queue.isEmpty()) {
                        return this.iterator;
                    }
                    source = this.queue.element();
                }
                // A concurrent close must be able to release a blocked source.
                boolean available = source.hasNext();
                synchronized (this) {
                    if (this.queue.isEmpty()) {
                        return null;
                    }
                    this.queue.remove();
                    if (available) {
                        this.queue.add(source);
                        this.iterator = source;
                        return source;
                    }
                }
                source.close();
            }
        } catch (RuntimeException | Error failure) {
            this.closeRemaining(failure);
            throw failure;
        }
    }

    @Override
    public Object next() {
        HgKvIterator<HgKvEntry> source = this.nextSource();
        if (source == null) {
            throw new NoSuchElementException();
        }
        HgKvEntry next;
        try {
            next = source.next();
        } catch (RuntimeException | Error failure) {
            this.closeRemaining(failure);
            throw failure;
        }
        this.iterator = null;
        if (++this.count >= this.limit && !this.closeRemaining(null)) {
            throw new NoSuchElementException();
        }
        this.entry = next;
        return this.entry;
    }

    @Override
    public void close() {
        this.closeRemaining(null);
    }

    private boolean closeRemaining(Throwable readFailure) {
        Queue<HgKvIterator> remaining;
        synchronized (this) {
            if (this.queue.isEmpty()) {
                return false;
            }
            remaining = this.queue;
            this.queue = new ArrayDeque<>();
            this.iterator = null;
        }
        Throwable failure = readFailure;
        for (HgKvIterator source : remaining) {
            try {
                source.close();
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
