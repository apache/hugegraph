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

package org.apache.hugegraph.concurrent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.hugegraph.util.E;

public class RowLock<K extends Comparable<K>> {

    private final ConcurrentHashMap<K, LockEntry> locks = new ConcurrentHashMap<>();

    public void lock(K key) {
        LockEntry entry = this.reserveEntry(key);
        try {
            entry.lock.lock();
        } catch (Error e) {
            this.releaseReference(key);
            throw e;
        }
    }

    /**
     * Like {@link #lock}, but an interrupt ends the wait. The key isn't locked then.
     */
    public void lockInterruptibly(K key) throws InterruptedException {
        LockEntry entry = this.reserveEntry(key);
        try {
            entry.lock.lockInterruptibly();
        } catch (InterruptedException | Error e) {
            this.releaseReference(key);
            throw e;
        }
    }

    public void unlock(K key) {
        E.checkArgument(key != null, "Unlock key can't be null");
        LockEntry entry = this.locks.get(key);
        if (entry == null || !entry.lock.isHeldByCurrentThread()) {
            return;
        }
        entry.lock.unlock();
        this.releaseReference(key);
    }

    public void lockAll(Set<K> keys) {
        E.checkArgument(keys != null && keys.size() > 0,
                        "Lock keys can't be null or empty");
        List<K> list = new ArrayList<>(keys);
        Collections.sort(list);
        for (K key : list) {
            this.lock(key);
        }
    }

    public void unlockAll(Set<K> keys) {
        E.checkArgument(keys != null && keys.size() > 0,
                        "Unlock keys can't be null or empty");
        for (K key : keys) {
            this.unlock(key);
        }
    }

    private LockEntry reserveEntry(K key) {
        E.checkArgument(key != null, "Lock key can't be null");
        // Reserve the entry before waiting, so an unlock cannot remove a waiter's lock.
        return this.locks.compute(key, (ignored, current) -> {
            LockEntry shared = current == null ? new LockEntry() : current;
            shared.references++;
            return shared;
        });
    }

    private void releaseReference(K key) {
        this.locks.computeIfPresent(key, (ignored, entry) -> --entry.references == 0 ? null : entry);
    }

    private static final class LockEntry {

        private final ReentrantLock lock = new ReentrantLock();

        // Updated only in atomic map operations for this key.
        private long references;
    }
}
