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

package org.apache.hugegraph.meta;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.constant.ServiceConstant;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.lock.PdDistributedLock;
import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.client.PDClient;
import org.apache.hugegraph.pd.client.PDConfig;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.kv.KResponse;
import org.apache.hugegraph.pd.grpc.kv.LockResponse;
import org.apache.hugegraph.pd.grpc.kv.ScanPrefixResponse;
import org.apache.hugegraph.pd.grpc.kv.TTLResponse;
import org.apache.hugegraph.pd.grpc.kv.WatchEvent;
import org.apache.hugegraph.pd.grpc.kv.WatchResponse;
import org.apache.hugegraph.pd.grpc.kv.WatchType;
import org.apache.hugegraph.util.Log;
import org.slf4j.Logger;

import com.google.common.base.Strings;

public class PdMetaDriver implements MetaDriver {

    private static final Logger LOG = Log.logger(PdMetaDriver.class);
    private static final long WATCH_RESTART_DELAY_MS = 30_000L;

    private final KvClient<WatchResponse> client;
    private final PDClient pdClient;
    private final PdDistributedLock lock;
    private ScheduledExecutorService watchRestartScheduler =
            newWatchRestartScheduler();

    private static ScheduledExecutorService newWatchRestartScheduler() {
        return Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "pd-meta-watch-restart");
            thread.setDaemon(true);
            return thread;
        });
    }

    public PdMetaDriver(String pdPeer) {
        PDConfig pdConfig =
                PDConfig.of(pdPeer)
                        .setAuthority(ServiceConstant.SERVICE_NAME, ServiceConstant.AUTHORITY);
        this.client = new KvClient<>(pdConfig);
        this.pdClient = PDClient.create(pdConfig);
        this.lock = new PdDistributedLock(this.client);
    }

    public PDClient pdClient() {
        return this.pdClient;
    }

    public void close() {
        this.watchRestartScheduler.shutdownNow();
    }

    @Override
    public void put(String key, String value) {
        try {
            this.client.put(key, value);
        } catch (PDException e) {
            throw new HugeException("Failed to put '%s' to pd", e, key);
        }
    }

    @Override
    public void put(String key, String value, long ttl) {
        if (!this.putTTL(key, value, ttl)) {
            throw new HugeException("Failed to put '%s' to pd", key);
        }
    }

    @Override
    public String get(String key) {
        try {
            KResponse response = this.client.get(key);
            return response.getValue();
        } catch (PDException e) {
            throw new HugeException("Failed to get '%s' from pd", e, key);
        }
    }

    @Override
    public void delete(String key) {
        try {
            this.client.delete(key);
        } catch (PDException e) {
            throw new HugeException("Failed to delete '%s' from pd", e, key);
        }
    }

    @Override
    public void deleteWithPrefix(String prefix) {
        try {
            this.client.deletePrefix(prefix);
        } catch (PDException e) {
            throw new HugeException("Failed to deleteWithPrefix '%s' from pd", e, prefix);
        }
    }

    @Override
    public Map<String, String> scanWithPrefix(String prefix) {
        try {
            ScanPrefixResponse response = this.client.scanPrefix(prefix);
            return response.getKvsMap();
        } catch (PDException e) {
            throw new HugeException("Failed to scanWithPrefix '%s' from pd", e, prefix);
        }
    }

    @Override
    public <T> void listen(String key, Consumer<T> consumer) {
        this.listen(key, consumer, null, false, true);
    }

    @Override
    public <T> void listen(String key, Consumer<T> consumer,
                           Runnable onStarted) {
        this.listen(key, consumer, onStarted, false, true);
    }

    @Override
    public <T> void listenPrefix(String prefix, Consumer<T> consumer) {
        this.listen(prefix, consumer, null, true, true);
    }

    @SuppressWarnings("unchecked")
    private <T> void listen(String key, Consumer<T> consumer, Runnable onStarted,
                            boolean prefix, boolean throwOnStart) {
        Consumer<Throwable> onStopped = throwable -> {
            LOG.warn("PD watch for '{}' stopped; restarting in {} ms",
                     key, WATCH_RESTART_DELAY_MS, throwable);
            this.scheduleWatchRestart(key, consumer, onStarted, prefix);
        };
        try {
            if (prefix) {
                this.client.listenPrefix(key, (Consumer<WatchResponse>) consumer,
                                         onStopped);
            } else if (onStarted != null) {
                this.client.listen(key, (Consumer<WatchResponse>) consumer,
                                   onStopped, onStarted);
            } else {
                this.client.listen(key, (Consumer<WatchResponse>) consumer,
                                   onStopped);
            }
        } catch (PDException e) {
            if (throwOnStart) {
                throw new HugeException("Failed to listen '%s' to pd", e, key);
            }
            LOG.warn("Failed to restart PD watch for '{}'; retrying in {} ms",
                     key, WATCH_RESTART_DELAY_MS, e);
            this.scheduleWatchRestart(key, consumer, onStarted, prefix);
        }
    }

    private <T> void scheduleWatchRestart(String key, Consumer<T> consumer,
                                          Runnable onStarted, boolean prefix) {
        try {
            this.watchRestartScheduler.schedule(
                    () -> this.listen(key, consumer, onStarted, prefix, false),
                    WATCH_RESTART_DELAY_MS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            LOG.warn("Failed to schedule PD watch restart for '{}'", key, e);
        }
    }

    @Override
    public <T> List<String> extractValuesFromResponse(T response) {
        List<String> values = new ArrayList<>();
        WatchResponse res = (WatchResponse) response;
        for (WatchEvent event : res.getEventsList()) {
            // Skip if not PUT event
            if (!event.getType().equals(WatchType.Put)) {
                return null;
            }
            String value = event.getCurrent().getValue();
            values.add(value);
        }
        return values;
    }

    @Override
    public <T> Map<String, String> extractKVFromResponse(T response) {
        Map<String, String> resultMap = new HashMap<>();
        WatchResponse res = (WatchResponse) response;
        for (WatchEvent event : res.getEventsList()) {
            // Skip if not etcd PUT event
            if (!event.getType().equals(WatchType.Put)) {
                continue;
            }

            String key = event.getCurrent().getKey();
            String value = event.getCurrent().getValue();
            if (Strings.isNullOrEmpty(key)) {
                continue;
            }
            resultMap.put(key, value);
        }
        return resultMap;
    }

    @Override
    public LockResult tryLock(String key, long ttl, long timeout) {
        return this.lock.lock(key, ttl);
    }

    @Override
    public boolean isLocked(String key) {
        LockResponse locked;
        try {
            locked = this.client.isLocked(key);
        } catch (PDException e) {
            throw new HugeException("Failed to get isLocked '%s' from pd", key);
        }
        return locked.getSucceed();
    }

    @Override
    public void unlock(String key, LockResult lockResult) {
        this.lock.unLock(key, lockResult);
    }

    @Override
    public long keepAlive(String key, long lease) {
        try {
            LockResponse lockResponse = this.client.keepAlive(key);
            boolean succeed = lockResponse.getSucceed();
            if (!succeed) {
                throw new HugeException("Failed to keepAlive '%s' to pd", key);
            }
            return lockResponse.getClientId();
        } catch (PDException e) {
            throw new HugeException("Failed to keepAlive '%s' to pd", e, key);
        }
    }

    public boolean keepTTLAlive(String key) {
        try {
            TTLResponse response = this.client.keepTTLAlive(key);
            return response.getSucceed();
        } catch (PDException e) {
            throw new HugeException("Failed to keepTTLAlive '%s' to pd", e, key);
        }
    }

    public boolean putTTL(String key, String value, long ttl) {
        try {
            TTLResponse response = this.client.putTTL(key, value, ttl);
            return response.getSucceed();
        } catch (PDException e) {
            throw new HugeException("Failed to keepTTLAlive '%s' to pd", e, key);
        }
    }

    public static class PDAuthConfig {

        private static String service;
        private static String token;

        public static void setAuthority(String service, String token) {
            PDAuthConfig.service = service;
            PDAuthConfig.token = token;
        }

        public static String service() {
            return service;
        }

        public static String token() {
            return token;
        }
    }
}
