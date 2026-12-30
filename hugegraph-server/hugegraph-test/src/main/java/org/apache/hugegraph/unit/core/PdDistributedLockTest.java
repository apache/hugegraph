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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import javax.script.SimpleBindings;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.lock.PdDistributedLock;
import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.kv.LockResponse;
import org.apache.hugegraph.security.HugeSecurityManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

public class PdDistributedLockTest {

    private static final long LEASE = 30L;

    private KvClient<?> client;
    private AtomicInteger locks;

    @Before
    public void setup() throws PDException {
        this.locks = new AtomicInteger();
        this.client = Mockito.mock(KvClient.class);
        Mockito.doAnswer(call -> {
            this.locks.incrementAndGet();
            return LockResponse.newBuilder().setSucceed(true).setClientId(1L).build();
        }).when(this.client).lockWithoutReentrant(Mockito.anyString(),
                                                  Mockito.anyLong());
    }

    @Test
    public void testKeepAliveStopsIfUnlockFails() throws PDException {
        PdDistributedLock lock = new PdDistributedLock(this.client);
        Mockito.doThrow(new PDException(1, "no leader"))
               .when(this.client).unlock(Mockito.anyString());

        LockResult result = lock.lock("key", LEASE);
        Assert.assertFalse(result.getFuture().isCancelled());

        Assert.assertThrows(HugeException.class, () -> lock.unLock("key", result));
        Assert.assertTrue(result.getFuture().isCancelled());
    }

    @Test
    public void testKeepAliveGoesOnAfterError() throws Exception {
        CountDownLatch renewals = new CountDownLatch(3);
        Mockito.doAnswer(call -> {
            renewals.countDown();
            throw new PDException(1, "no leader");
        }).when(this.client).keepAlive(Mockito.anyString());

        PdDistributedLock lock = new PdDistributedLock(this.client);
        LockResult result = lock.lock("key", 1L);
        try {
            Assert.assertTrue(renewals.await(30L, TimeUnit.SECONDS));
            Assert.assertFalse(result.getFuture().isDone());
        } finally {
            result.getFuture().cancel(true);
        }
    }

    @Test
    public void testNoKeepAliveAfterCancel() throws Exception {
        PdDistributedLock lock = new PdDistributedLock(this.client);
        Mockito.doReturn(LockResponse.newBuilder().setSucceed(true).build())
               .when(this.client).unlock(Mockito.anyString());
        ThreadPoolExecutor service = Whitebox.getInternalState(lock, "service");

        LockResult result = lock.lock("key", 1L);
        synchronized (result) {
            // The first renewal waits for this lock while it is cancelled
            waitUntil(() -> service.getActiveCount() == 1);
            lock.unLock("key", result);
        }
        waitUntil(() -> service.getActiveCount() == 0);

        Mockito.verify(this.client, Mockito.never()).keepAlive(Mockito.anyString());
    }

    @Test
    public void testLockFromGremlinThread() throws Exception {
        String script = "lock.lock('key', 30L).lockSuccess()";
        GremlinGroovyScriptEngine engine = new GremlinGroovyScriptEngine();
        SimpleBindings bindings = new SimpleBindings();
        // Load the classes before the security manager restricts file access
        bindings.put("lock", new PdDistributedLock(this.client));
        Assert.assertEquals(true, engine.eval(script, bindings));
        bindings.put("lock", new PdDistributedLock(this.client));

        SecurityManager previous = System.getSecurityManager();
        String name = Thread.currentThread().getName();
        Thread.currentThread().setName("gremlin-server-exec-lock-test");
        System.setSecurityManager(new HugeSecurityManager());
        try {
            Assert.assertEquals(true, engine.eval(script, bindings));
        } finally {
            System.setSecurityManager(previous);
            Thread.currentThread().setName(name);
        }
        Assert.assertEquals(2, this.locks.get());
    }

    private static void waitUntil(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
        while (!condition.getAsBoolean()) {
            Assert.assertTrue(System.nanoTime() - end < 0L);
            Thread.sleep(5L);
        }
    }
}
