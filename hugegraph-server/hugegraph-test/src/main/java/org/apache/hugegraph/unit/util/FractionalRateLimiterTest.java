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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.RateLimiter;
import org.junit.Test;

import com.google.common.base.Ticker;

public class FractionalRateLimiterTest {

    @Test
    public void testFractionalRateAllowsTheFirstPermit() {
        Assert.assertTrue(RateLimiter.create(0.5).tryAcquire());
    }

    @Test
    public void testFractionalRateUsesWholeIntervalWithoutAccumulatingPermits() {
        AtomicLong time = new AtomicLong(-TimeUnit.SECONDS.toNanos(1));
        RateLimiter limiter = fractionalLimiter(0.5, time);
        long interval = TimeUnit.SECONDS.toNanos(2);

        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertFalse(limiter.tryAcquire());
        time.addAndGet(interval - 1);
        Assert.assertFalse(limiter.tryAcquire());
        time.incrementAndGet();
        Assert.assertTrue(limiter.tryAcquire());

        time.addAndGet(TimeUnit.DAYS.toNanos(1));
        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertFalse(limiter.tryAcquire());
    }

    @Test
    public void testSmallestPositiveRateCannotOverflowIntoAnImmediatePermit() {
        AtomicLong time = new AtomicLong();
        RateLimiter limiter = fractionalLimiter(Double.MIN_VALUE, time);

        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertFalse(limiter.tryAcquire());
        time.set(Long.MAX_VALUE);
        Assert.assertFalse(limiter.tryAcquire());
    }

    @Test
    public void testFractionalRateExposesOnlyOnePermitToConcurrentRequests() throws Exception {
        AtomicLong time = new AtomicLong();
        RateLimiter limiter = fractionalLimiter(0.5, time);
        int threads = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            this.assertConcurrentPermits(executor, limiter, threads, 1);
            time.addAndGet(TimeUnit.SECONDS.toNanos(2) - 1);
            this.assertConcurrentPermits(executor, limiter, threads, 0);
            time.incrementAndGet();
            this.assertConcurrentPermits(executor, limiter, threads, 1);
        } finally {
            executor.shutdownNow();
        }
    }

    private static RateLimiter fractionalLimiter(double rate, AtomicLong time) {
        RateLimiter limiter = RateLimiter.create(rate);
        Whitebox.setInternalState(limiter, "ticker", new Ticker() {
            @Override
            public long read() {
                return time.get();
            }
        });
        return limiter;
    }

    private void assertConcurrentPermits(ExecutorService executor, RateLimiter limiter,
                                         int threads, int expected) throws Exception {
        CyclicBarrier start = new CyclicBarrier(threads);
        List<Future<Boolean>> results = new ArrayList<>(threads);
        for (int i = 0; i < threads; i++) {
            results.add(executor.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                return limiter.tryAcquire();
            }));
        }
        int permits = 0;
        for (Future<Boolean> result : results) {
            if (result.get(10, TimeUnit.SECONDS)) {
                permits++;
            }
        }
        Assert.assertEquals(expected, permits);
    }
}
