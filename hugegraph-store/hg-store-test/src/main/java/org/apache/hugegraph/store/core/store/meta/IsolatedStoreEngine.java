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

package org.apache.hugegraph.store.core.store.meta;

import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.JobOptions;
import org.apache.hugegraph.store.options.RaftRocksdbOptions;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.rules.TemporaryFolder;

final class IsolatedStoreEngine {

    private IsolatedStoreEngine() {
    }

    static HgStoreEngine start(TemporaryFolder storage, int partitionCount) throws IOException {
        HgStoreEngineOptions options = new HgStoreEngineOptions();
        options.setDataPath(storage.newFolder("data").getAbsolutePath());
        options.setRaftPath(storage.newFolder("raft").getAbsolutePath());
        options.getRaftOptions().setMaxSegmentFileSize(4 * 1024 * 1024);
        try (ServerSocket raft = reservePort();
             ServerSocket grpc = reservePort()) {
            options.setRaftAddress("127.0.0.1:" + raft.getLocalPort());
            options.setGrpcAddress("127.0.0.1:" + grpc.getLocalPort());
        }

        HgStoreEngineOptions.FakePdOptions topology = new HgStoreEngineOptions.FakePdOptions();
        topology.setStoreList(options.getGrpcAddress());
        topology.setPeersList(options.getRaftAddress());
        topology.setPartitionCount(partitionCount);
        topology.setShardCount(1);
        options.setFakePD(true);
        options.setFakePdOptions(topology);

        JobOptions jobs = new JobOptions();
        jobs.setUninterruptibleCore(2);
        jobs.setUninterruptibleMax(8);
        jobs.setUninterruptibleQueueSize(1024);
        options.setJobConfig(jobs);

        options.setRocksdbConfig(new HashMap<>());
        options.getRocksdbConfig().put("rocksdb.write_buffer_size", "1048576");
        RaftRocksdbOptions.initRocksdbGlobalConfig(options.getRocksdbConfig());

        HgStoreEngine store = HgStoreEngine.getInstance();
        try {
            assertTrue(store.init(options));
            awaitRegistration(store);
            return store;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                stop(store);
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private static void awaitRegistration(HgStoreEngine store) throws IOException {
        var heartbeat = store.getHeartbeatService();
        CompletableFuture<Void> registered = new CompletableFuture<>();
        startDaemon("test-store-registration", () -> {
            try {
                // The engine restores partitions under this monitor before our listener runs.
                synchronized (Whitebox.getInternalState(heartbeat, "stateChangeLock")) {
                    if (heartbeat.getStoreInfo().getState() == Metapb.StoreState.Up) {
                        registered.complete(null);
                        return;
                    }
                    heartbeat.addStateListener((node, previous, current) -> {
                        if (current == Metapb.StoreState.Up) {
                            registered.complete(null);
                        }
                    });
                }
            } catch (RuntimeException | Error e) {
                registered.completeExceptionally(e);
            }
        });
        try {
            registered.get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for Store registration", e);
        } catch (TimeoutException e) {
            throw new IOException("Store registration and recovery did not finish", e);
        } catch (ExecutionException e) {
            throw new IOException("Could not observe Store registration", e.getCause());
        }
    }

    static void stop(HgStoreEngine store) throws IOException {
        FutureTask<Void> shutdown = new FutureTask<>(store::shutdown, null);
        startDaemon("test-store-cleanup", shutdown);
        // Shutdown can wait for the heartbeat and Raft workers.
        try {
            shutdown.get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while shutting down Store", e);
        } catch (ExecutionException e) {
            throw new IOException("Store shutdown failed", e.getCause());
        } catch (TimeoutException e) {
            throw new IOException("Store shutdown did not finish", e);
        }
    }

    private static void startDaemon(String name, Runnable action) {
        Thread worker = new Thread(action, name);
        worker.setDaemon(true);
        worker.start();
    }

    private static ServerSocket reservePort() throws IOException {
        return new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
    }
}
