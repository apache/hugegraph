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

import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.StandardHugeGraph;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.backend.tx.SchemaTransactionV2;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.PdMetaDriver;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.lock.PdDistributedLock;
import org.apache.hugegraph.meta.managers.GraphMetaManager;
import org.apache.hugegraph.meta.managers.LockMetaManager;
import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.client.PDClient;
import org.apache.hugegraph.pd.grpc.Pdpb.GetIdResponse;
import org.apache.hugegraph.pd.grpc.kv.KResponse;
import org.apache.hugegraph.pd.grpc.kv.LockResponse;
import org.apache.hugegraph.pd.grpc.kv.ScanPrefixResponse;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.task.DistributedTaskScheduler;
import org.apache.hugegraph.task.TaskAndResultTransaction;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.hugegraph.util.LockUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;

/**
 * Two servers create the system schema of one graph, and the first one is
 * stopped in the middle. The PD client is a fake, all code above it is real.
 */
public class SystemSchemaLockTest extends BaseUnitTest {

    private static final long WAIT_SECONDS = 30L;

    private FakePd pd;
    private Map<String, Object> oldMetaManager;

    @Before
    public void setup() throws Exception {
        this.pd = new FakePd();

        MetaManager meta = MetaManager.instance();
        this.oldMetaManager = new TreeMap<>();
        for (String field : Arrays.asList("cluster", "lockMetaManager",
                                          "graphMetaManager")) {
            Object value = Whitebox.getInternalState(meta, field);
            this.oldMetaManager.put(field, value);
        }
        Whitebox.setInternalState(meta, "cluster", "hg");
        Whitebox.setInternalState(meta, "lockMetaManager",
                                  new LockMetaManager(this.pd.driver, "hg"));
        Whitebox.setInternalState(meta, "graphMetaManager",
                                  new GraphMetaManager(this.pd.driver, "hg"));
    }

    @After
    public void teardown() {
        this.oldMetaManager.forEach((field, value) -> {
            Whitebox.setInternalState(MetaManager.instance(), field, value);
        });
    }

    @Test
    public void testInterruptWaiterWhileWriteIsOutstanding() throws Exception {
        try (Server server0 = new Server(this.pd);
             Server server1 = new Server(this.pd)) {
            // PD has the id of '~task_status', the write of its name takes long
            Gate write = this.pd.stopAt(12, true);
            Future<?> start0 = server0.start(StandardHugeGraph::initSystemInfo);
            write.await();
            server0.caller.interrupt();

            Future<Map<String, Id>> start1 = server1.start(
                                             StandardHugeGraph::initSystemInfo);
            try {
                start1.get(1L, TimeUnit.SECONDS);
            } catch (TimeoutException ignored) {
                // Server 0 still has the lock
            }
            write.open();
            server0.finishWrites();
            Map<String, Id> loaded = start1.get(WAIT_SECONDS, TimeUnit.SECONDS);

            Assert.assertEquals(server1.schemaIds(), loaded);
            this.checkTaskSchema(server1);
            start0.get(WAIT_SECONDS, TimeUnit.SECONDS);
            Assert.assertEquals(1, this.pd.locked.get());
            Assert.assertTrue(this.pd.locks.isEmpty());
        }
    }

    @Test
    public void testLoseLockDuringTaskSchemaCreation() throws Exception {
        int writes = this.loseLockAfterEachWrite(StandardHugeGraph::initSystemInfo,
                                                 this::checkTaskSchema);
        // 15 property keys, 2 labels, 1 index and the update of its label
        Assert.assertEquals(2 * 19, writes);
    }

    @Test
    public void testLoseLockDuringVariablesSchemaCreation() throws Exception {
        int writes = this.loseLockAfterEachWrite(StandardHugeGraph::variables,
                                                 server -> {
            this.checkLabel(server, "~variables", 23, false);
        });
        Assert.assertEquals(2 * 24, writes);
    }

    @Test
    public void testRequestsOfFirstStart() throws Exception {
        // A server that takes no lock sends 69 and 95 requests to PD
        this.checkRequests(StandardHugeGraph::initSystemInfo, 69);
        this.checkRequests(StandardHugeGraph::variables, 95);
    }

    /**
     * Each request takes long if the network is slow, so the lock can only add a few.
     */
    private void checkRequests(Consumer<StandardHugeGraph> create,
                               int withoutLock) throws Exception {
        this.pd.clear();
        Map<String, Integer> requests = new TreeMap<>();
        try (Server server = new Server(this.pd)) {
            server.start(graph -> {
                create.accept(graph);
                requests.putAll(this.pd.requests);
            }).get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
        int sum = requests.values().stream().mapToInt(Integer::intValue).sum();
        Assert.assertTrue(requests.toString(), sum <= withoutLock * 1.1);
        Assert.assertEquals(1, requests.get("lockWithoutReentrant"));
        Assert.assertEquals(1, requests.get("unlock"));
        Assert.assertNull(requests.get("keepAlive"));
    }

    @Test
    public void testRenewOldLock() throws Exception {
        // At least 20 of 30 seconds are left for a write
        Assert.assertEquals(0, this.renewalsOfOldLock(5L));
        Assert.assertEquals(1, this.renewalsOfOldLock(11L));
    }

    private int renewalsOfOldLock(long seconds) throws Exception {
        this.pd.clear();
        try (Server server = new Server(this.pd)) {
            Gate write = this.pd.stopAt(10, false);
            Future<?> start = server.start(StandardHugeGraph::variables);
            write.await();
            server.setLockAge(seconds);
            write.open();
            start.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
        return this.pd.requests.getOrDefault("keepAlive", 0);
    }

    @Test
    public void testSecondThreadOfServerWaitsForFirst() throws Exception {
        try (Server server = new Server(this.pd)) {
            Gate write = this.pd.stopAt(10, false);
            Future<?> first = server.start(StandardHugeGraph::variables);
            write.await();
            // The first thread hangs until the lock has ended
            this.pd.locks.clear();
            server.setLockAge(11L);

            ExecutorService executor = server.newExecutor();
            try {
                // Not variables(), its calls wait for each other anyway
                Future<?> second = executor.submit(server.graph::initSystemInfo);
                Assert.assertThrows(TimeoutException.class, () -> {
                    second.get(1L, TimeUnit.SECONDS);
                });
                Assert.assertEquals(1, this.pd.locked.get());

                write.open();
                Assert.assertThrows(ExecutionException.class, () -> {
                    first.get(WAIT_SECONDS, TimeUnit.SECONDS);
                });
                second.get(WAIT_SECONDS, TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
            }
            Assert.assertEquals(2, this.pd.locked.get());
            this.checkTaskSchema(server);
        }
    }

    @Test
    public void testUserSchemaWriteDuringVariablesSchemaCreation() throws Exception {
        // The property key of the user has two writes, one of its id and one of its name
        this.unlockBeforeRenewalOfUser(1);
        this.unlockBeforeRenewalOfUser(2);
    }

    /**
     * A user creates a property key while the same server creates '~variables'.
     * If the user renews the lock too, the server unlocks it just before that.
     */
    private void unlockBeforeRenewalOfUser(int number) throws Exception {
        this.pd.clear();
        try (Server server = new Server(this.pd)) {
            Gate write = this.pd.stopAt(10, false);
            Future<?> start = server.start(StandardHugeGraph::variables);
            write.await();
            // The next write of the system schema has to renew the lock
            server.setLockAge(11L);

            Thread user = Thread.currentThread();
            AtomicInteger renewals = new AtomicInteger();
            this.pd.beforeRenewal = () -> {
                if (Thread.currentThread() == user &&
                    renewals.incrementAndGet() == number) {
                    write.open();
                    start.get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
                return null;
            };
            Server.CURRENT.set(server.id);
            try {
                server.schema.addPropertyKey(server.graph.schema().propertyKey("age")
                                                         .asInt().build());
            } finally {
                Server.CURRENT.remove();
                this.pd.beforeRenewal = () -> null;
                write.open();
            }
            start.get(WAIT_SECONDS, TimeUnit.SECONDS);

            PropertyKey age = server.schema.getPropertyKey("age");
            Assert.assertNotNull(age);
            Assert.assertEquals(age.asMap(),
                                server.schema.getPropertyKey(age.id()).asMap());
            Assert.assertEquals(0, renewals.get());
            this.checkLabel(server, "~variables", 23, false);
            Assert.assertTrue(this.pd.locks.isEmpty());
        }
    }

    /**
     * Stop server 0 after its first, second, ... write until its lock has ended
     * and server 1 is done, then let server 0 go on.
     */
    private int loseLockAfterEachWrite(Consumer<StandardHugeGraph> create,
                                       Consumer<Server> check) throws Exception {
        for (int i = 1; ; i++) {
            this.pd.clear();
            try (Server server0 = new Server(this.pd);
                 Server server1 = new Server(this.pd)) {
                Gate write = this.pd.stopAt(i, false);
                Future<?> start0 = server0.start(create);
                if (!write.await(start0)) {
                    // Server 0 has less writes
                    start0.get();
                    return i - 1;
                }

                this.pd.locks.clear();
                server0.setLockAge(11L);
                Map<String, Id> loaded = server1.start(create)
                                                .get(WAIT_SECONDS, TimeUnit.SECONDS);
                int writes = write.writes.get();
                write.open();
                try {
                    start0.get(WAIT_SECONDS, TimeUnit.SECONDS);
                } catch (ExecutionException ignored) {
                    // It had more to write, but the lock has ended
                }

                Assert.assertEquals("After write " + i, server1.schemaIds(), loaded);
                Assert.assertEquals("After write " + i, writes, write.writes.get());
                check.accept(server1);
            }
        }
    }

    private void checkTaskSchema(Server server) {
        this.checkLabel(server, "~task", 14, true);
        this.checkLabel(server, "~taskresult", 1, false);
    }

    private void checkLabel(Server server, String name, int properties, boolean indexed) {
        SchemaTransactionV2 schema = server.schema;
        VertexLabel label = schema.getVertexLabel(name);
        Assert.assertNotNull(name, label);
        Assert.assertEquals(label.asMap(), schema.getVertexLabel(label.id()).asMap());

        Assert.assertEquals(properties, label.properties().size());
        for (Id id : label.properties()) {
            PropertyKey key = schema.getPropertyKey(id);
            Assert.assertNotNull(key);
            Assert.assertEquals("Id of " + key.name(), id,
                                schema.getPropertyKey(key.name()).id());
        }

        // Can be two, if the first server stops after it wrote only the id key of the
        // label with its index, and the next one adds its own index to this stored copy
        Assert.assertEquals(indexed, !label.indexLabels().isEmpty());
        for (Id id : label.indexLabels()) {
            IndexLabel index = schema.getIndexLabel(id);
            Assert.assertNotNull(index);
            Id named = schema.getIndexLabel(index.name()).id();
            Assert.assertTrue("Id of " + index.name(), label.indexLabels().contains(named));
            Assert.assertEquals(label.id(), index.baseValue());
            Assert.assertTrue(label.properties().containsAll(index.indexFields()));
        }
    }

    /**
     * A graph on one server: only its stores and its users are fake.
     */
    private static class Server implements AutoCloseable {

        private static final AtomicLong IDS = new AtomicLong();
        // The server that the current thread belongs to
        private static final ThreadLocal<Long> CURRENT = new ThreadLocal<>();

        private final long id = IDS.incrementAndGet();
        private final ExecutorService startExecutor = this.newExecutor();
        private final ExecutorService taskDbExecutor = this.newExecutor();
        private final StandardHugeGraph graph;
        private final SchemaTransactionV2 schema;
        private volatile Thread caller;

        Server(FakePd pd) throws Exception {
            this.graph = Mockito.mock(StandardHugeGraph.class,
                                      Mockito.CALLS_REAL_METHODS);
            BackendStoreProvider provider = Mockito.mock(BackendStoreProvider.class);
            Mockito.when(provider.isHstore()).thenReturn(true);
            Object tx = Mockito.mock(innerClass("TinkerPopTransaction"));
            Whitebox.setInternalState(tx, "transactions", new ThreadLocal<>());
            Whitebox.setInternalState(this.graph, "name", "graph");
            Whitebox.setInternalState(this.graph, "graphSpace", "space");
            Whitebox.setInternalState(this.graph, "storeProvider", provider);
            Whitebox.setInternalState(this.graph, "configuration",
                                      FakeObjects.newConfig());
            Whitebox.setInternalState(this.graph, "tx", tx);
            HugeGraphParams params = this.newParams();
            Whitebox.setInternalState(this.graph, "params", params);

            // Local locks of its own, although both servers run in one JVM
            HugeGraph view = Mockito.mock(HugeGraph.class,
                                          AdditionalAnswers.delegatesTo(this.graph));
            Mockito.doReturn(this.localName()).when(view).spaceGraphName();
            Whitebox.setInternalState(params, "graph", view);
            LockUtil.init(this.localName());

            // It has no cache, so it reads what is stored in PD
            this.schema = new SchemaTransactionV2(pd.driver, "hg", params);
            Mockito.doReturn(this.schema).when(this.graph).schemaTransaction();
            Mockito.doReturn(this.newScheduler(params)).when(this.graph).taskScheduler();
            Mockito.doReturn(Mockito.mock(AuthManager.class))
                   .when(this.graph).authManager();
        }

        private String localName() {
            return "space-graph-of-server-" + this.id;
        }

        private static Class<?> innerClass(String name) {
            return Arrays.stream(StandardHugeGraph.class.getDeclaredClasses())
                         .filter(clazz -> clazz.getSimpleName().equals(name))
                         .findFirst().orElseThrow();
        }

        private HugeGraphParams newParams() throws Exception {
            Constructor<?> constructor = innerClass("StandardHugeGraphParams")
                                         .getDeclaredConstructor(StandardHugeGraph.class);
            constructor.setAccessible(true);
            return (HugeGraphParams) constructor.newInstance(this.graph);
        }

        private DistributedTaskScheduler newScheduler(HugeGraphParams params) {
            ScheduledThreadPoolExecutor cron = Mockito.mock(
                                               ScheduledThreadPoolExecutor.class);
            DistributedTaskScheduler scheduler = new DistributedTaskScheduler(
                    params, cron, this.taskDbExecutor, null, null, null, null);
            TaskAndResultTransaction tx = Mockito.mock(TaskAndResultTransaction.class,
                                                       Mockito.CALLS_REAL_METHODS);
            Whitebox.setInternalState(tx, "graph", params);
            Whitebox.setInternalState(scheduler, "taskTx", tx);
            return scheduler;
        }

        private ExecutorService newExecutor() {
            return Executors.newSingleThreadExecutor(task -> new Thread(() -> {
                CURRENT.set(this.id);
                task.run();
            }));
        }

        /**
         * Let this server see that it locked or renewed its lock 'seconds' ago.
         */
        void setLockAge(long seconds) {
            LockResult lock = Whitebox.getInternalState(this.graph, "systemSchemaLock");
            lock.renewedAt(System.nanoTime() - TimeUnit.SECONDS.toNanos(seconds),
                           System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(seconds));
        }

        /**
         * @return the ids of the schema names, as this server reads them then
         */
        Future<Map<String, Id>> start(Consumer<StandardHugeGraph> create) {
            return this.startExecutor.submit(() -> {
                this.caller = Thread.currentThread();
                create.accept(this.graph);
                return this.schemaIds();
            });
        }

        Map<String, Id> schemaIds() {
            Map<String, Id> ids = new TreeMap<>();
            this.schema.getPropertyKeys().forEach(key -> ids.put(key.name(), key.id()));
            this.schema.getVertexLabels().forEach(label -> ids.put(label.name(), label.id()));
            this.schema.getIndexLabels().forEach(index -> ids.put(index.name(), index.id()));
            return ids;
        }

        void finishWrites() throws InterruptedException {
            this.taskDbExecutor.shutdown();
            Assert.assertTrue(this.taskDbExecutor.awaitTermination(
                              WAIT_SECONDS, TimeUnit.SECONDS));
        }

        @Override
        public void close() {
            this.startExecutor.shutdownNow();
            this.taskDbExecutor.shutdownNow();
            LockUtil.destroy(this.localName());
        }
    }

    /**
     * PD without its clock: a lock ends when the test removes it.
     */
    private static class FakePd {

        private final PdMetaDriver driver;
        private final Map<String, String> data = new ConcurrentSkipListMap<>();
        private final Map<String, Long> locks = new ConcurrentHashMap<>();
        private final AtomicInteger locked = new AtomicInteger();
        private final AtomicLong ids = new AtomicLong(1L);
        private volatile Gate gate;
        private volatile Callable<?> beforeRenewal = () -> null;
        // How often each request was made
        private final Map<String, Integer> requests = new ConcurrentSkipListMap<>();

        FakePd() throws Exception {
            KvClient<?> client = Mockito.mock(KvClient.class);
            Mockito.doAnswer(call -> {
                this.count(call);
                this.put(call.getArgument(0), call.getArgument(1));
                return null;
            }).when(client).put(Mockito.anyString(), Mockito.anyString());
            Mockito.doAnswer(call -> {
                this.count(call);
                String value = this.data.getOrDefault(call.<String>getArgument(0), "");
                return KResponse.newBuilder().setValue(value).build();
            }).when(client).get(Mockito.anyString());
            Mockito.doAnswer(call -> {
                this.count(call);
                Map<String, String> found = this.scan(call.getArgument(0));
                return ScanPrefixResponse.newBuilder().putAllKvs(found).build();
            }).when(client).scanPrefix(Mockito.anyString());

            Mockito.doAnswer(call -> {
                this.count(call);
                Long owner = this.locks.putIfAbsent(call.getArgument(0),
                                                    Server.CURRENT.get());
                if (owner == null) {
                    this.locked.incrementAndGet();
                }
                return response(owner == null);
            }).when(client).lockWithoutReentrant(Mockito.anyString(), Mockito.anyLong());
            Mockito.doAnswer(call -> {
                this.count(call);
                // Here the server that has the lock gets it again
                Long server = Server.CURRENT.get();
                Long owner = this.locks.putIfAbsent(call.getArgument(0), server);
                return response(owner == null || owner.equals(server));
            }).when(client).lock(Mockito.anyString(), Mockito.anyLong());
            Mockito.doAnswer(call -> {
                this.count(call);
                this.beforeRenewal.call();
                Long owner = this.locks.get(call.<String>getArgument(0));
                return response(Server.CURRENT.get().equals(owner));
            }).when(client).keepAlive(Mockito.anyString());
            Mockito.doAnswer(call -> {
                this.count(call);
                return response(this.locks.remove(call.<String>getArgument(0),
                                                  Server.CURRENT.get()));
            }).when(client).unlock(Mockito.anyString());

            PDClient pdClient = Mockito.mock(PDClient.class);
            Mockito.doAnswer(call -> {
                this.count(call);
                int delta = call.getArgument(1);
                return GetIdResponse.newBuilder().setId(this.ids.getAndAdd(delta))
                                    .setDelta(delta).build();
            }).when(pdClient).getIdByKey(Mockito.anyString(), Mockito.anyInt());

            this.driver = Mockito.mock(PdMetaDriver.class, Mockito.CALLS_REAL_METHODS);
            Whitebox.setInternalState(this.driver, "client", client);
            Whitebox.setInternalState(this.driver, "pdClient", pdClient);
            Whitebox.setInternalState(this.driver, "lock",
                                      new PdDistributedLock(client));
        }

        private void count(InvocationOnMock call) {
            this.requests.merge(call.getMethod().getName(), 1, Integer::sum);
        }

        private static LockResponse response(boolean succeed) {
            return LockResponse.newBuilder().setSucceed(succeed)
                               .setClientId(Server.CURRENT.get()).build();
        }

        private Map<String, String> scan(String prefix) {
            Map<String, String> found = new TreeMap<>(this.data);
            found.keySet().removeIf(key -> !key.startsWith(prefix));
            return found;
        }

        private void put(String key, String value) {
            Gate current = key.contains("/SCHEMA/") ? this.gate : null;
            boolean stop = current != null &&
                           current.writes.incrementAndGet() == current.number;
            if (stop && current.beforeWrite) {
                current.stop();
            }
            this.data.put(key, value);
            if (stop && !current.beforeWrite) {
                current.stop();
            }
        }

        /** Stop the server that makes this write of the schema, counted from now. */
        Gate stopAt(int number, boolean beforeWrite) {
            this.gate = new Gate(number, beforeWrite);
            return this.gate;
        }

        void clear() {
            this.data.clear();
            this.locks.clear();
            this.locked.set(0);
            this.requests.clear();
        }
    }

    private static class Gate {

        private final int number;
        private final boolean beforeWrite;
        private final AtomicInteger writes = new AtomicInteger();
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch opened = new CountDownLatch(1);

        Gate(int number, boolean beforeWrite) {
            this.number = number;
            this.beforeWrite = beforeWrite;
        }

        void stop() {
            this.reached.countDown();
            try {
                Assert.assertTrue(this.opened.await(WAIT_SECONDS, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        void open() {
            this.opened.countDown();
        }

        void await() throws InterruptedException {
            Assert.assertTrue(this.reached.await(WAIT_SECONDS, TimeUnit.SECONDS));
        }

        /**
         * @return false if the server finished without this write
         */
        boolean await(Future<?> server) throws InterruptedException {
            while (!this.reached.await(5L, TimeUnit.MILLISECONDS)) {
                if (server.isDone()) {
                    return this.reached.getCount() == 0L;
                }
            }
            return true;
        }
    }
}
