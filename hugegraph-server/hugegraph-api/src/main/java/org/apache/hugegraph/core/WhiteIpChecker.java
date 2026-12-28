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

package org.apache.hugegraph.core;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.util.ExecutorUtil;
import org.apache.hugegraph.util.Log;
import org.slf4j.Logger;

/**
 * Checks remote addresses against a copy of the white ip list, so that a request doesn't read
 * the storage. A change made on this server applies at once, one made on another server within
 * about {@link #REFRESH_SECONDS} seconds.
 */
public class WhiteIpChecker {

    private static final Logger LOG = Log.logger(WhiteIpChecker.class);

    private static final long REFRESH_SECONDS = 5L;

    private final AuthManager authManager;
    // The permitted addresses, or null if the list is disabled
    private volatile Set<String> permitted;
    // Runs since the list was read for the first time
    private volatile ScheduledExecutorService refresher;

    public WhiteIpChecker(AuthManager authManager) {
        this.authManager = authManager;
    }

    public boolean permits(String ip) {
        if (this.refresher == null) {
            this.start();
        }
        Set<String> ips = this.permitted;
        return ips == null || ips.contains(ip);
    }

    public synchronized void refresh() {
        this.permitted = this.authManager.getWhiteIpStatus() ?
                         new HashSet<>(this.authManager.listWhiteIPs()) : null;
        if (this.refresher == null) {
            ScheduledExecutorService executor = ExecutorUtil.newScheduledThreadPool("white-ip-%d");
            executor.scheduleWithFixedDelay(this::tryRefresh, REFRESH_SECONDS, REFRESH_SECONDS,
                                            TimeUnit.SECONDS);
            this.refresher = executor;
        }
    }

    public void close() {
        // Not synchronized, a refresh may be waiting for the storage
        if (this.refresher != null) {
            this.refresher.shutdownNow();
        }
    }

    private synchronized void start() {
        if (this.refresher == null) {
            // No list is known yet, so the request fails if this does
            this.refresh();
        }
    }

    private void tryRefresh() {
        try {
            this.refresh();
        } catch (Throwable e) {
            LOG.warn("Failed to refresh the white ip list, keep the last one: {}", e.toString());
        }
    }
}
