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

package org.apache.hugegraph.unit.util;

import java.lang.reflect.Constructor;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.FixedTimerWindowRateLimiter;
import org.apache.hugegraph.util.FixedWatchWindowRateLimiter;
import org.apache.hugegraph.util.RateLimiter;
import org.junit.Before;
import org.junit.Test;

public abstract class RateLimiterTest {

    @Before
    public void setup() {
        // pass
    }

    protected abstract RateLimiter newRateLimiter(int rate);

    @Test
    public void testDefaultRateLimiterCreate() {
        int rateLimit = 500;
        RateLimiter limiter = RateLimiter.create(rateLimit);
        Assert.assertInstanceOf(FixedTimerWindowRateLimiter.class, limiter);

        Object limit = Whitebox.getInternalState(limiter, "limit");
        Assert.assertEquals(rateLimit, limit);
    }

    @Test
    public void testTryAcquire() {
        int rateLimit = 400;
        RateLimiter limiter = this.newRateLimiter(rateLimit);

        for (int i = 0; i < rateLimit; i++) {
            Assert.assertTrue(limiter.tryAcquire());
        }

        Assert.assertFalse(limiter.tryAcquire());
    }

    public static class FixedTimerWindowRateLimiterTest extends
                                                        RateLimiterTest {

        @Override
        public RateLimiter newRateLimiter(int rate) {
            return new FixedTimerWindowRateLimiter(rate);
        }

        @Test
        public void testZeroAndLegacyRates() {
            double defaultRate = AuthOptions.AUTH_AUDIT_LOG_RATE.defaultValue();
            Assert.assertEquals(1000.0, defaultRate, 0.0);
            for (double rate : new double[]{0.0, 1.0, 1.75, defaultRate}) {
                RateLimiter limiter = RateLimiter.create(rate);
                Assert.assertInstanceOf(FixedTimerWindowRateLimiter.class, limiter);
                for (int i = 0; i < (int) rate; i++) {
                    Assert.assertTrue(limiter.tryAcquire());
                }
                Assert.assertFalse(limiter.tryAcquire());
            }
        }

        @Test
        public void testFullCountClearsAtNextBoundary() throws Exception {
            AtomicLong now = new AtomicLong(123);
            RateLimiter limiter = newLimiter(2, now::get);

            Assert.assertTrue(limiter.tryAcquire());
            Assert.assertTrue(limiter.tryAcquire());
            now.addAndGet(TimeUnit.SECONDS.toNanos(1) - 1);
            Assert.assertFalse(limiter.tryAcquire());

            now.incrementAndGet();
            Assert.assertTrue(limiter.tryAcquire());
            Assert.assertTrue(limiter.tryAcquire());
            Assert.assertFalse(limiter.tryAcquire());
        }

        @Test
        public void testPartialCountCarriesAcrossIdleWindows() throws Exception {
            AtomicLong now = new AtomicLong();
            RateLimiter limiter = newLimiter(3, now::get);
            Assert.assertTrue(limiter.tryAcquire());

            now.set(TimeUnit.MILLISECONDS.toNanos(2500));
            Assert.assertTrue(limiter.tryAcquire());
            Assert.assertTrue(limiter.tryAcquire());
            Assert.assertFalse(limiter.tryAcquire());

            now.set(TimeUnit.SECONDS.toNanos(3));
            Assert.assertTrue(limiter.tryAcquire());
        }

        @Test
        public void testConcurrentRequestsRespectLimit() throws Exception {
            RateLimiter limiter = newLimiter(32, () -> 0L);
            var pool = Executors.newFixedThreadPool(8);
            try {
                List<Callable<Boolean>> requests = Collections.nCopies(128, limiter::tryAcquire);
                int permits = 0;
                for (var result : pool.invokeAll(requests, 5, TimeUnit.SECONDS)) {
                    if (result.get()) {
                        permits++;
                    }
                }
                Assert.assertEquals(32, permits);
                Assert.assertFalse(limiter.tryAcquire());
            } finally {
                pool.shutdownNow();
            }
        }

        private static RateLimiter newLimiter(int limit, LongSupplier clock) throws Exception {
            Constructor<FixedTimerWindowRateLimiter> constructor =
                    FixedTimerWindowRateLimiter.class.getDeclaredConstructor(int.class, LongSupplier.class);
            constructor.setAccessible(true);
            return constructor.newInstance(limit, clock);
        }
    }

    public static class FixedWatchWindowRateLimiterTest extends
                                                        RateLimiterTest {

        @Override
        public RateLimiter newRateLimiter(int rate) {
            return new FixedWatchWindowRateLimiter(rate);
        }

        @Test
        public void testTryAcquireAfterPeriod() throws Exception {
            int rateLimit = 300;
            RateLimiter limiter = this.newRateLimiter(rateLimit);

            for (int i = 0; i < rateLimit; i++) {
                Assert.assertTrue(limiter.tryAcquire());
            }

            // Reset count after period
            Thread.sleep(RateLimiter.RESET_PERIOD);
            Assert.assertTrue(limiter.tryAcquire());
            LongAdder count = Whitebox.getInternalState(limiter, "count");
            Assert.assertEquals(1, count.intValue());
        }

        @Test
        public void testStopWatchRateLimiterWithIdle() throws Exception {
            int rateLimit = 100;
            RateLimiter limiter = this.newRateLimiter(rateLimit);

            LongAdder count = Whitebox.getInternalState(limiter, "count");
            Assert.assertEquals(0, count.intValue());

            for (int i = 0; i < rateLimit; i++) {
                Assert.assertTrue(limiter.tryAcquire());
            }
            count = Whitebox.getInternalState(limiter, "count");
            Assert.assertEquals(rateLimit, count.intValue());

            // Count will not be reset if tryAcquire() is not called
            Thread.sleep(RateLimiter.RESET_PERIOD);
            count = Whitebox.getInternalState(limiter, "count");
            Assert.assertEquals(rateLimit, count.intValue());

            // Reset when method call
            Assert.assertTrue(limiter.tryAcquire());
            count = Whitebox.getInternalState(limiter, "count");
            Assert.assertEquals(1, count.intValue());
        }
    }
}
