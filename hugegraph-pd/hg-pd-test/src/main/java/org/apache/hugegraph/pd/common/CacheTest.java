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

package org.apache.hugegraph.pd.common;

import java.lang.reflect.Field;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Test;

public class CacheTest {

    private static final String KEY = "key";
    private static final String FIRST = "first";
    private static final String REPLACEMENT = "replacement";
    private static final long TTL = TimeUnit.MINUTES.toMillis(1);

    @Test
    public void readDoesNotRemoveReplacement() throws Exception {
        checkRefreshRace(false, false);
    }

    @Test
    public void readDoesNotRemoveRenewedEntry() throws Exception {
        checkRefreshRace(false, true);
    }

    @Test
    public void sweepDoesNotRemoveReplacement() throws Exception {
        checkRefreshRace(true, false);
    }

    @Test
    public void sweepDoesNotRemoveRenewedEntry() throws Exception {
        checkRefreshRace(true, true);
    }

    @Test
    public void sweepStillRemovesExpiredEntries() throws Exception {
        try (Cache<String> cache = new Cache<>()) {
            cache.close();
            cache.put(KEY, FIRST, 0);
            cache.put("live", REPLACEMENT, TTL);
            checker(cache).run();
            Assert.assertFalse(cache.keepAlive(KEY, TTL));
            Assert.assertEquals(REPLACEMENT, cache.get("live"));
        }
    }

    private static void checkRefreshRace(boolean sweep, boolean renew) throws Exception {
        try (Cache<String> cache = new Cache<>()) {
            // Invoke the scheduled action directly so wall-clock scheduling stays out of the test.
            cache.close();
            CountDownLatch observed = new CountDownLatch(1);
            CountDownLatch refreshed = new CountDownLatch(1);
            AtomicBoolean firstRead = new AtomicBoolean(true);
            entries(cache).put(KEY, cache.new CacheValue(FIRST, 0) {

                @Override
                protected String getValue() {
                    String value = super.getValue();
                    if (firstRead.compareAndSet(true, false)) {
                        observed.countDown();
                        try {
                            Assert.assertTrue(refreshed.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                    return value;
                }
            });

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<?> pending = sweep ? executor.submit(checker(cache)) :
                                    executor.submit(() -> cache.get(KEY));
                Assert.assertTrue(observed.await(5, TimeUnit.SECONDS));
                if (renew) {
                    Assert.assertTrue(cache.keepAlive(KEY, TTL));
                } else {
                    cache.put(KEY, REPLACEMENT, TTL);
                }
                refreshed.countDown();
                Assert.assertNull(pending.get(5, TimeUnit.SECONDS));
                Assert.assertEquals(renew ? FIRST : REPLACEMENT, cache.get(KEY));
            } finally {
                refreshed.countDown();
                executor.shutdownNow();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentMap<String, Cache<String>.CacheValue> entries(Cache<String> cache)
            throws ReflectiveOperationException {
        Field field = Cache.class.getDeclaredField("map");
        field.setAccessible(true);
        return (ConcurrentMap<String, Cache<String>.CacheValue>) field.get(cache);
    }

    private static Runnable checker(Cache<String> cache) throws ReflectiveOperationException {
        Field field = Cache.class.getDeclaredField("checker");
        field.setAccessible(true);
        return (Runnable) field.get(cache);
    }
}
