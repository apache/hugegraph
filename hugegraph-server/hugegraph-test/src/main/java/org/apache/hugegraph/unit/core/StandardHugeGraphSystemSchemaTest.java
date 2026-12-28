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

package org.apache.hugegraph.unit.core;

import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.StandardHugeGraph;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.managers.LockMetaManager;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.task.TaskAndResultTransaction;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.hugegraph.variables.HugeVariables;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The first start of a cluster: every server finds no system schema and wants
 * to create it.
 */
public class StandardHugeGraphSystemSchemaTest extends BaseUnitTest {

    private static final String LAST_LABEL = "~taskresult";
    private static final String LOCK = "hg/space-graph/SYSTEM_SCHEMA";
    private static final long BARRIER_SECONDS = 1L;

    // The state in PD that all servers share
    private final Set<String> labels = ConcurrentHashMap.newKeySet();
    private final Set<String> locks = ConcurrentHashMap.newKeySet();
    private final AtomicInteger lockCalls = new AtomicInteger();
    private final AtomicInteger creations = new AtomicInteger();
    private final CyclicBarrier bothCreate = new CyclicBarrier(2);
    // Renews the lock as long as the server lives, also if it hangs
    private final ScheduledFuture<?> background = Mockito.mock(ScheduledFuture.class);

    private Object oldLockManager;
    private Object oldCluster;

    @Before
    public void setup() {
        MetaDriver driver = Mockito.mock(MetaDriver.class);
        Mockito.doAnswer(call -> {
            this.lockCalls.incrementAndGet();
            LockResult result = new LockResult();
            result.lockSuccess(this.locks.add(call.getArgument(0)));
            result.setFuture(this.background);
            return result;
        }).when(driver).tryLock(Mockito.anyString(), Mockito.anyLong(),
                                Mockito.anyLong());
        Mockito.doAnswer(call -> {
            this.locks.remove(call.<String>getArgument(0));
            return null;
        }).when(driver).unlock(Mockito.anyString(), Mockito.any());

        MetaManager meta = MetaManager.instance();
        this.oldLockManager = Whitebox.getInternalState(meta, "lockMetaManager");
        this.oldCluster = Whitebox.getInternalState(meta, "cluster");
        Whitebox.setInternalState(meta, "lockMetaManager",
                                  new LockMetaManager(driver, "hg"));
        Whitebox.setInternalState(meta, "cluster", "hg");
    }

    @After
    public void teardown() {
        MetaManager meta = MetaManager.instance();
        Whitebox.setInternalState(meta, "lockMetaManager", this.oldLockManager);
        Whitebox.setInternalState(meta, "cluster", this.oldCluster);
    }

    @Test
    public void testOnlyOneServerCreatesSystemSchema() throws Exception {
        StandardHugeGraph server0 = this.newServer();
        StandardHugeGraph server1 = this.newServer();

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> start0 = executor.submit(server0::initSystemInfo);
            Future<?> start1 = executor.submit(server1::initSystemInfo);
            start0.get(30, TimeUnit.SECONDS);
            start1.get(30, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        Assert.assertEquals(1, this.creations.get());
        Assert.assertTrue(this.locks.isEmpty());
        // Only the writes renew the lock
        Mockito.verify(this.background).cancel(false);
    }

    @Test
    public void testWaitForLockOfStoppedServer() throws Exception {
        // The lock of a server that was killed, until it expires in PD
        this.locks.add(LOCK);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> start = executor.submit(this.newServer()::initSystemInfo);
            Assert.assertThrows(TimeoutException.class, () -> {
                start.get(1, TimeUnit.SECONDS);
            });
            Assert.assertEquals(0, this.creations.get());

            this.locks.remove(LOCK);
            start.get(30, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        Assert.assertEquals(1, this.creations.get());
    }

    @Test
    public void testUnlockAfterFailedCreation() {
        StandardHugeGraph server = this.newServer();
        TaskScheduler scheduler = server.taskScheduler();
        Mockito.doThrow(new IllegalStateException("no store")).when(scheduler).init();

        Assert.assertThrows(IllegalStateException.class, server::initSystemInfo);
        Assert.assertTrue(this.locks.isEmpty());
    }

    @Test
    public void testExistingSystemSchemaNeedsNoLock() {
        this.labels.add(LAST_LABEL);

        this.newServer().initSystemInfo();

        Assert.assertEquals(0, this.creations.get());
        Assert.assertEquals(0, this.lockCalls.get());
    }

    @Test
    public void testAskAgainAfterLateRenewal() {
        AtomicInteger renewals = new AtomicInteger();
        MetaDriver driver = Mockito.mock(MetaDriver.class);
        Mockito.doAnswer(call -> {
            if (renewals.incrementAndGet() == 1) {
                // The server is paused, and the lock ends in this time
                Thread.sleep(50L);
                return 1L;
            }
            throw new IllegalStateException("The lock has ended");
        }).when(driver).keepAlive(Mockito.anyString(), Mockito.anyLong());

        LockMetaManager locks = new LockMetaManager(driver, "hg");
        LockResult lock = new LockResult();
        lock.renewedAt(System.nanoTime(), System.currentTimeMillis());
        locks.keepAlive(LOCK, lock, 30_000L);
        Assert.assertEquals(0, renewals.get());

        // One clock is enough to see that the lock is old, or the time was set back
        long minute = TimeUnit.MINUTES.toNanos(1L);
        for (long[] old : new long[][]{{minute, 0L}, {0L, 60_000L}, {0L, -60_000L}}) {
            renewals.set(0);
            lock.renewedAt(System.nanoTime() - old[0], System.currentTimeMillis() - old[1]);
            locks.keepAlive(LOCK, lock, 30_000L);
            Assert.assertEquals(1, renewals.get());
            Assert.assertFalse(lock.olderThan(30_000L));
        }

        renewals.set(0);
        lock.renewedAt(System.nanoTime() - minute, System.currentTimeMillis());
        Assert.assertThrows(IllegalStateException.class, () -> {
            locks.keepAlive(LOCK, lock, 10L);
        });
        Assert.assertEquals(2, renewals.get());
    }

    @Test
    public void testVariablesSchemaIsCreatedUnderLock() {
        StandardHugeGraph server = this.newServer();
        HugeVariables variables = Mockito.mock(HugeVariables.class);
        Whitebox.setInternalState(server, "variables", variables);
        Mockito.doAnswer(call -> {
            Assert.assertTrue(this.locks.contains(LOCK));
            this.creations.incrementAndGet();
            return this.labels.add("~variables");
        }).when(variables).initSchemaIfNeeded();

        server.variables();
        server.variables();

        Assert.assertEquals(1, this.creations.get());
        Assert.assertEquals(1, this.lockCalls.get());
        Assert.assertTrue(this.locks.isEmpty());
    }

    @Test
    public void testCreateMissingIndexOfTaskLabel() throws Exception {
        StandardHugeGraph graph = (StandardHugeGraph)
                                  HugeFactory.open(FakeObjects.newConfig());
        try {
            graph.initBackend();
            Assert.assertEquals(1, graph.vertexLabel("~task").indexLabels().size());

            // As left by a server that stopped before it linked the index
            IndexLabel index = graph.indexLabel("~task-index-by-~task_status");
            graph.schemaTransaction().removeIndexLabelFromBaseLabel(index);
            Assert.assertEquals(0, graph.vertexLabel("~task").indexLabels().size());

            HugeGraphParams params = Whitebox.getInternalState(graph, "params");
            TaskAndResultTransaction tx = new TaskAndResultTransaction(
                                          params, params.loadSystemStore());
            tx.initSchema();
            Assert.assertEquals(1, graph.vertexLabel("~task").indexLabels().size());
            tx.initSchema();
            Assert.assertEquals(1, graph.vertexLabel("~task").indexLabels().size());
            tx.close();
        } finally {
            graph.clearBackend();
            graph.close();
        }
    }

    private StandardHugeGraph newServer() {
        StandardHugeGraph graph = Mockito.mock(StandardHugeGraph.class,
                                               Mockito.CALLS_REAL_METHODS);
        BackendStoreProvider provider = Mockito.mock(BackendStoreProvider.class);
        Mockito.when(provider.isHstore()).thenReturn(true);
        Whitebox.setInternalState(graph, "storeProvider", provider);
        Whitebox.setInternalState(graph, "name", "graph");
        Whitebox.setInternalState(graph, "graphSpace", "space");
        Whitebox.setInternalState(graph, "tx", newTx());

        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);
        Mockito.doAnswer(call -> {
            this.createSchemaIfAbsent();
            return null;
        }).when(scheduler).init();

        Mockito.doReturn(scheduler).when(graph).taskScheduler();
        Mockito.doReturn(Mockito.mock(AuthManager.class)).when(graph).authManager();
        Mockito.doAnswer(call -> this.labels.contains(call.<String>getArgument(0)))
               .when(graph).existsVertexLabel(Mockito.anyString());
        return graph;
    }

    private static Object newTx() {
        Class<?> clazz = Arrays.stream(StandardHugeGraph.class.getDeclaredClasses())
                               .filter(c -> c.getSimpleName()
                                             .equals("TinkerPopTransaction"))
                               .findFirst().orElseThrow();
        Object tx = Mockito.mock(clazz);
        Whitebox.setInternalState(tx, "transactions", new ThreadLocal<>());
        return tx;
    }

    private void createSchemaIfAbsent() throws Exception {
        if (this.labels.contains(LAST_LABEL)) {
            return;
        }
        this.creations.incrementAndGet();
        try {
            // Passes at once if another server is creating the schema too
            this.bothCreate.await(BARRIER_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException ignored) {
            // This server is alone
        }
        this.labels.add(LAST_LABEL);
    }
}
