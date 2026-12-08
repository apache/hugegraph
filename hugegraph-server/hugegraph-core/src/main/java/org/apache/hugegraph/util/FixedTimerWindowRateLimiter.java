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

package org.apache.hugegraph.util;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Fixed one-second windows anchored at construction. A partial count carries
 * forward until it reaches the limit, and a full count clears at the next boundary.
 * <p>
 * TODO: Move to common module
 */
public class FixedTimerWindowRateLimiter implements RateLimiter {

    private static final long WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(RESET_PERIOD);

    private final int limit;
    private final LongSupplier clock;
    private final long startNanos;
    private int count;
    private long fullWindow;

    public FixedTimerWindowRateLimiter(int limitPerSecond) {
        this(limitPerSecond, System::nanoTime);
    }

    FixedTimerWindowRateLimiter(int limitPerSecond, LongSupplier clock) {
        this.limit = limitPerSecond;
        this.clock = clock;
        this.startNanos = clock.getAsLong();
    }

    @Override
    public synchronized boolean tryAcquire() {
        if (this.limit <= 0) {
            return false;
        }

        long window = (this.clock.getAsLong() - this.startNanos) / WINDOW_NANOS;
        if (this.count == this.limit) {
            if (window == this.fullWindow) {
                return false;
            }
            this.count = 0;
        }
        if (++this.count == this.limit) {
            this.fullWindow = window;
        }
        return true;
    }
}
