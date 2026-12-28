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

package org.apache.hugegraph.backend.tx;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.PdMetaDriver;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.util.LockUtil;
import org.apache.hugegraph.util.Log;
import org.slf4j.Logger;

/**
 * Locks in PD that let one Server at a time change a schema element of a
 * graph. LockUtil only excludes the other threads of the same Server.
 * <p>
 * The caller holds the LockUtil lock of the same element and takes it first.
 * So one thread per Server asks for a key, and PD can give the lock again to
 * the Server that has it, for example after an answer got lost.
 * <p>
 * Nothing renews a lock, since a change takes milliseconds. If a Server dies
 * while it has one, the other Servers wait for the rest of the lease.
 */
class SchemaLock {

    private static final Logger LOG = Log.logger(SchemaLock.class);

    private static final String META_PATH_SCHEMA_LOCK = "SCHEMA_LOCK";

    private static final long LEASE_MS = 15000L;
    /*
     * A change must be written before the lease ends. The rest of the lease
     * is for the write itself and for clocks that differ between PD nodes.
     */
    private static final long WRITE_LIMIT_MS = 10000L;
    private static final long WAIT_LIMIT_MS =
            TimeUnit.SECONDS.toMillis(LockUtil.WRITE_WAIT_TIMEOUT);
    /*
     * Short, because the Server that has the lock can ask for it again as
     * soon as it is free. Asking writes nothing in PD while it is taken.
     */
    private static final long RETRY_INTERVAL_MS = 5L;

    /*
     * When the current thread must have written the new element or the update,
     * in System.nanoTime(). They are separate because a creation can update
     * another element too: the parent of an edge label, the label of an index.
     */
    private static final ThreadLocal<Long> CREATE_DEADLINE = new ThreadLocal<>();
    private static final ThreadLocal<Long> UPDATE_DEADLINE = new ThreadLocal<>();

    private final PdMetaDriver driver;
    private final String prefix;

    SchemaLock(PdMetaDriver driver, String cluster, String graphSpace,
               String graph) {
        this.driver = driver;
        this.prefix = String.join(MetaManager.META_PATH_DELIMITER,
                                  MetaManager.META_PATH_HUGEGRAPH, cluster,
                                  META_PATH_SCHEMA_LOCK, graphSpace, graph);
    }

    <V> V update(HugeType type, Id id, Supplier<V> update) {
        return this.run(this.key(type, MetaManager.META_PATH_ID, id.asString()),
                        UPDATE_DEADLINE, update);
    }

    <V> V create(HugeType type, String name, Supplier<V> create) {
        /*
         * PD separates the parts of a lock key with '@', which a name can
         * contain. It can't contain '#', see checkSchemaName().
         */
        return this.run(this.key(type, MetaManager.META_PATH_NAME,
                                 name.replace('@', '#')),
                        CREATE_DEADLINE, create);
    }

    private <V> V run(String key, ThreadLocal<Long> deadline, Supplier<V> change) {
        long lockedAt = this.lock(key);
        Long outer = deadline.get();
        deadline.set(lockedAt + TimeUnit.MILLISECONDS.toNanos(WRITE_LIMIT_MS));
        try {
            return change.get();
        } finally {
            if (outer == null) {
                deadline.remove();
            } else {
                deadline.set(outer);
            }
            this.unlock(key);
        }
    }

    /**
     * Refuse to write a change that took so long that another Server may
     * have the lock by now, for example after a long pause of this Server.
     */
    static void checkUpdateInTime() {
        checkInTime(UPDATE_DEADLINE.get());
    }

    static void checkCreateInTime() {
        checkInTime(CREATE_DEADLINE.get());
    }

    private static void checkInTime(Long deadline) {
        if (deadline != null && System.nanoTime() - deadline > 0L) {
            throw new HugeException("The schema change was not saved because it " +
                                    "took more than %sms, please try again",
                                    WRITE_LIMIT_MS);
        }
    }

    private String key(HugeType type, String kind, String element) {
        return String.join(MetaManager.META_PATH_DELIMITER, this.prefix,
                           type.name(), kind, element);
    }

    /**
     * @return a time in System.nanoTime() that is not after the start of the lease
     */
    private long lock(String key) {
        long start = System.nanoTime();
        long waitLimit = TimeUnit.MILLISECONDS.toNanos(WAIT_LIMIT_MS);
        while (true) {
            long now = System.nanoTime();
            if (this.driver.acquireLease(key, LEASE_MS)) {
                return now;
            }
            // The new element that needs this update can't be saved any more
            checkCreateInTime();
            if (now - start > waitLimit) {
                throw new HugeException("Lock '%s' is held by another Server for " +
                                        "more than %sms", key, WAIT_LIMIT_MS);
            }
            try {
                Thread.sleep(RETRY_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new HugeException("Interrupted while waiting for the lock '%s'",
                                        e, key);
            }
        }
    }

    private void unlock(String key) {
        try {
            if (!this.driver.releaseLease(key)) {
                LOG.warn("The lock '{}' ended before the schema change was done", key);
            }
        } catch (Throwable e) {
            // The change is done or has failed already, don't hide its result
            LOG.warn("Failed to release the lock '{}', it ends within {}ms",
                     key, LEASE_MS, e);
        }
    }
}
