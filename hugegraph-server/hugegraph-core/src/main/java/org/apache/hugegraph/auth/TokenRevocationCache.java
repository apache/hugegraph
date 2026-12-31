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

package org.apache.hugegraph.auth;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;

/** Cache only the shared logout decision, after signature and expiry verification. */
final class TokenRevocationCache {

    private static final long MAX_SECONDS = 30L;

    private final Cache<String, AtomicBoolean> checks;
    private final Predicate<String> revoked;

    TokenRevocationCache(long capacity, long seconds, Predicate<String> revoked) {
        this(capacity, seconds, revoked, Ticker.systemTicker());
    }

    TokenRevocationCache(long capacity, long seconds, Predicate<String> revoked, Ticker ticker) {
        this.revoked = revoked;
        this.checks = CacheBuilder.newBuilder().maximumSize(capacity)
                                  .expireAfterWrite(Math.min(seconds, MAX_SECONDS), TimeUnit.SECONDS)
                                  .ticker(ticker).build();
    }

    boolean isRevoked(String fingerprint) {
        AtomicBoolean checked = this.checks.getIfPresent(fingerprint);
        if (checked == null) {
            // Start the window before I/O. A concurrent logout detaches this marker,
            // so a late result cannot repopulate the cache or extend the window.
            checked = new AtomicBoolean();
            AtomicBoolean existing = this.checks.asMap().putIfAbsent(fingerprint, checked);
            if (existing != null) {
                checked = existing;
            }
        }
        if (!checked.get()) {
            if (this.revoked.test(fingerprint)) {
                this.invalidate(fingerprint);
                return true;
            }
            checked.set(true);
        }
        return false;
    }

    void invalidate(String fingerprint) {
        this.checks.invalidate(fingerprint);
    }
}
