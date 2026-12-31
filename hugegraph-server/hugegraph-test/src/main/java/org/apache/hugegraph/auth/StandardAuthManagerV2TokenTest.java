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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.managers.AuthMetaManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.StringEncoding;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.google.common.base.Ticker;

public class StandardAuthManagerV2TokenTest {

    private final Map<String, String> store = new HashMap<>();
    private MetaDriver driver;
    private Object originManager;
    private AtomicBoolean listening;
    private boolean wasListening;

    @Before
    public void setup() throws Exception {
        this.listening = Whitebox.getInternalState(StandardAuthManagerV2.class, "LISTENING");
        this.wasListening = this.listening.get();
        this.driver = Mockito.mock(MetaDriver.class);
        Mockito.when(this.driver.get(Mockito.anyString()))
               .thenAnswer(call -> this.store.getOrDefault(call.getArgument(0), ""));
        Mockito.doAnswer(call -> this.store.put(call.getArgument(0), call.getArgument(1)))
               .when(this.driver).put(Mockito.anyString(), Mockito.anyString());
        Mockito.doAnswer(call -> this.store.put(call.getArgument(0), call.getArgument(1)))
               .when(this.driver)
               .put(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong());

        this.originManager = Whitebox.getInternalState(MetaManager.instance(), "authMetaManager");
        AuthMetaManager manager = new AuthMetaManager(this.driver, "cluster");
        Whitebox.setInternalState(MetaManager.instance(), "authMetaManager", manager);

        // The admin role needs no graph space listing
        HugeUser user = new HugeUser("admin");
        user.password(StringEncoding.hashPassword("pass"));
        user.creator("system");
        manager.createUser(user);
    }

    @After
    public void teardown() {
        this.listening.set(this.wasListening);
        Whitebox.setInternalState(MetaManager.instance(), "authMetaManager", this.originManager);
    }

    @Test
    public void testLogoutRejectsReusedToken() throws Exception {
        AuthManager auth = authManager();
        String token = auth.loginUser("admin", "pass");
        Assert.assertNotNull(auth.validateUser(token).role());
        Assert.assertTrue(auth.isTokenValid(token));

        auth.logoutUser(token);
        assertTokenRejected(auth, token);
        // Another Server on the same PD
        assertTokenRejected(authManager(), token);
    }

    @Test
    public void testOtherServerRechecksWithoutSlidingTheWindow() throws Exception {
        AuthManager first = authManager();
        AuthManager second = authManager();
        Ticker ticker = Mockito.mock(Ticker.class);
        AtomicInteger reads = new AtomicInteger();
        TokenRevocationCache checks = new TokenRevocationCache(10, 600, key -> {
            reads.incrementAndGet();
            return MetaManager.instance().tokenRevoked(key);
        }, ticker);
        Whitebox.setInternalState(second, "tokenChecks", checks);

        String token = first.loginUser("admin", "pass");
        Assert.assertTrue(second.isTokenValid(token));
        first.logoutUser(token);
        Mockito.when(ticker.read()).thenReturn(TimeUnit.SECONDS.toNanos(29));
        Assert.assertTrue(second.isTokenValid(token));
        Assert.assertEquals(1, reads.get());
        Mockito.when(ticker.read()).thenReturn(TimeUnit.SECONDS.toNanos(30));
        Assert.assertFalse(second.isTokenValid(token));
        Assert.assertEquals(2, reads.get());
    }

    @Test
    public void testLogoutDuringLookupCannotRefillTheCache() throws Exception {
        AuthManager auth = authManager();
        String token = auth.loginUser("admin", "pass");
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        TokenRevocationCache checks = new TokenRevocationCache(10, 30, key -> {
            boolean revoked = MetaManager.instance().tokenRevoked(key);
            read.countDown();
            try {
                Assert.assertTrue(resume.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return revoked;
        });
        Whitebox.setInternalState(auth, "tokenChecks", checks);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var pending = executor.submit(() -> auth.isTokenValid(token));
            Assert.assertTrue(read.await(5, TimeUnit.SECONDS));
            auth.logoutUser(token);
            resume.countDown();
            pending.get(5, TimeUnit.SECONDS);
            Assert.assertFalse(auth.isTokenValid(token));
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testShortWindowIncludesLookupTime() {
        Ticker ticker = Mockito.mock(Ticker.class);
        AtomicInteger reads = new AtomicInteger();
        TokenRevocationCache checks = new TokenRevocationCache(10, 2, key -> {
            Mockito.when(ticker.read()).thenReturn(TimeUnit.SECONDS.toNanos(2));
            return reads.incrementAndGet() > 1;
        }, ticker);
        Assert.assertFalse(checks.isRevoked("slow"));
        Assert.assertTrue(checks.isRevoked("slow"));
    }

    @Test
    public void testFailedLookupIsRetriedAndZeroCapacityBypassesCache() {
        AtomicInteger reads = new AtomicInteger();
        TokenRevocationCache checks = new TokenRevocationCache(10, 30, key -> {
            if (reads.incrementAndGet() == 1) {
                throw new HugeException("Unavailable");
            }
            return false;
        });
        Assert.assertThrows(HugeException.class, () -> checks.isRevoked("first"));
        Assert.assertFalse(checks.isRevoked("first"));
        Assert.assertFalse(checks.isRevoked("first"));
        Assert.assertEquals(2, reads.get());

        TokenRevocationCache disabled = new TokenRevocationCache(0, 30, key -> {
            reads.incrementAndGet();
            return false;
        });
        Assert.assertFalse(disabled.isRevoked("second"));
        Assert.assertFalse(disabled.isRevoked("second"));
        Assert.assertEquals(4, reads.get());

        TokenRevocationCache noReuse = new TokenRevocationCache(10, 0, key -> {
            reads.incrementAndGet();
            return false;
        });
        Assert.assertFalse(noReuse.isRevoked("third"));
        Assert.assertFalse(noReuse.isRevoked("third"));
        Assert.assertEquals(6, reads.get());
    }

    @Test
    public void testLogoutKeepsOtherLoginsOfSameUser() throws Exception {
        AuthManager auth = authManager();
        String first = auth.loginUser("admin", "pass");
        String second = auth.loginUser("admin", "pass", -1L);
        auth.logoutUser(first);
        String third = auth.loginUser("admin", "pass");

        assertTokenRejected(auth, first);
        Assert.assertNotNull(auth.validateUser(second).role());
        Assert.assertNotNull(auth.validateUser(third).role());
    }

    @Test
    public void testLogoutStoresFingerprintUntilTokenExpires() throws Exception {
        AuthManager auth = authManager();
        String token = auth.loginUser("admin", "pass");
        auth.logoutUser(token);

        ArgumentCaptor<String> key = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Long> ttl = ArgumentCaptor.forClass(Long.class);
        Mockito.verify(this.driver).put(key.capture(), value.capture(), ttl.capture());
        Assert.assertTrue(key.getValue().matches(
                "HUGEGRAPH/cluster/AUTH/REVOKED_TOKEN/[0-9a-f]{64}"));
        for (String part : token.split("\\.")) {
            Assert.assertFalse(key.getValue().contains(part));
            Assert.assertFalse(value.getValue().contains(part));
        }
        long expire = AuthOptions.AUTH_TOKEN_EXPIRE.defaultValue() * 1000L;
        Assert.assertTrue(ttl.getValue() > expire);
        Assert.assertTrue(ttl.getValue() <= expire + 10 * 60 * 1000L);
    }

    @Test
    public void testLogoutRecordsTokenThatJustExpired() {
        AuthManager auth = authManager();
        TokenGenerator generator = Whitebox.getInternalState(auth, "tokenGenerator");
        // Still valid on a Server whose clock is behind
        String token = generator.create(Map.of(AuthConstant.TOKEN_USER_NAME, "admin"), -1000L);
        String fingerprint = TokenGenerator.fingerprint(generator.verifySignature(token));
        // The same claims without a signature are ignored
        auth.logoutUser(token.substring(0, token.lastIndexOf('.') + 1));
        Assert.assertFalse(MetaManager.instance().tokenRevoked(fingerprint));

        auth.logoutUser(token);
        Assert.assertTrue(MetaManager.instance().tokenRevoked(fingerprint));
    }

    @Test
    public void testUnreachableStoreFailsLogoutAndValidation() throws Exception {
        AuthManager auth = authManager();
        String token = auth.loginUser("admin", "pass");
        Assert.assertNotNull(auth.validateUser(token).role());

        HugeException down = new HugeException("PD is down");
        Mockito.doThrow(down).when(this.driver)
               .put(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong());
        Assert.assertThrows(HugeException.class, () -> auth.logoutUser(token));
        Mockito.doThrow(down).when(this.driver).get(Mockito.anyString());
        Assert.assertThrows(HugeException.class, () -> auth.validateUser(token));
        Assert.assertThrows(HugeException.class, () -> auth.isTokenValid(token));
    }

    private static void assertTokenRejected(AuthManager auth, String token) {
        UserWithRole rejected = auth.validateUser(token);
        Assert.assertEquals("", rejected.username());
        Assert.assertNull(rejected.userId());
        Assert.assertNull(rejected.role());
        Assert.assertFalse(auth.isTokenValid(token));
    }

    private static AuthManager authManager() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        HugeGraphParams params = Mockito.mock(HugeGraphParams.class);
        Mockito.when(params.graph()).thenReturn(graph);
        Mockito.when(params.configuration())
               .thenReturn(new HugeConfig(new PropertiesConfiguration()));
        AuthManager auth = new StandardAuthManagerV2(params);
        auth.init();
        return auth;
    }
}
