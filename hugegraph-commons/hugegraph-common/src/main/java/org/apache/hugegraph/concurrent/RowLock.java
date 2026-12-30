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
        LockEntry entry = this.reserveEntry(key, Long.MAX_VALUE);
        try {
            entry.lock.lock();
        } catch (Error e) {
            this.releaseReference(key);
            throw e;
        }
    }

    /**
     * Like {@link #lock}, but an interrupt ends the wait, and it returns false at once
     * if the key is locked and maxWaiters threads wait already. The key isn't locked by
     * this call in both cases. A repeated call of the holder counts as a waiter.
     */
    public boolean tryLock(K key, int maxWaiters) throws InterruptedException {
        E.checkArgument(maxWaiters >= 0, "Max waiters can't be negative");
        // One reference more for the thread that holds the lock
        LockEntry entry = this.reserveEntry(key, maxWaiters + 1L);
        if (entry == null) {
            return false;
        }
        try {
            entry.lock.lockInterruptibly();
            return true;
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

    private LockEntry reserveEntry(K key, long maxReferences) {
        E.checkArgument(key != null, "Lock key can't be null");
        boolean[] reserved = {false};
        // Reserve the entry before waiting, so an unlock cannot remove a waiter's lock.
        LockEntry entry = this.locks.compute(key, (ignored, current) -> {
            LockEntry shared = current == null ? new LockEntry() : current;
            if (shared.references < maxReferences) {
                shared.references++;
                reserved[0] = true;
            }
            return shared;
        });
        return reserved[0] ? entry : null;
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
