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

import com.google.common.base.Ticker;

final class FractionalRateLimiter implements RateLimiter {

    private final Ticker ticker;
    private final double intervalNanos;
    private long lastPermit;
    private boolean issued;

    FractionalRateLimiter(double permitsPerSecond, Ticker ticker) {
        this.ticker = ticker;
        this.intervalNanos = Math.ceil(TimeUnit.SECONDS.toNanos(1) / permitsPerSecond);
    }

    @Override
    public synchronized boolean tryAcquire() {
        long now = this.ticker.read();
        if (this.issued && now - this.lastPermit < this.intervalNanos) {
            return false;
        }
        this.lastPermit = now;
        this.issued = true;
        return true;
    }
}
