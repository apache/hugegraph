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

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Date;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.security.script.ScriptPolicyRuntime;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.exception.ResponseException;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.auth.AuthenticationException;
import org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.server.op.session.SessionOpProcessor;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;

public class GremlinConnectionAuthTest {

    private final AuthManager manager = Mockito.mock(AuthManager.class);
    private final Queue<Runnable> tasks = new ArrayDeque<>();
    private final HugeUser account = new HugeUser("reader");
    private final RolePermission role = RolePermission.role("g", HugePermission.READ);
    private final AtomicLong now = new AtomicLong();
    private final AtomicLong version = new AtomicLong();
    private EmbeddedChannel channel;
    private StandardAuthenticator authenticator;

    @Before
    public void setup() {
        this.authenticator = new StandardAuthenticator() {
            @Override
            public AuthManager authManager() {
                return manager;
            }

            @Override
            LongSupplier roleCacheVersion(AuthManager manager) {
                return version::get;
            }
        };
        Mockito.doCallRealMethod().when(this.manager).currentRole(Mockito.anyString(),
                                                                Mockito.anyLong(), Mockito.anyLong());
        UserWithRole login = new UserWithRole(this.account.id(), "reader", this.role);
        Mockito.when(this.manager.validateUser("reader", "secret")).thenReturn(login);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(login);
        Mockito.when(this.manager.findUser("reader")).thenReturn(this.account);
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(this.role);
        this.channel = new EmbeddedChannel(new WsAndHttpBasicAuthHandler(this.authenticator, new Settings()),
                                           new GremlinConnectionAuth(this.tasks::add, 2, 0L, this.now::get));
    }

    @After
    public void close() {
        this.channel.finishAndReleaseAll();
        HugeGraphAuthProxy.resetContext();
    }

    @Test
    public void testDeferredRequestsStayOrderedAndBounded() {
        RequestMessage first = request(Tokens.OPS_EVAL);
        RequestMessage second = request(Tokens.OPS_BYTECODE);
        challenge(first);
        this.channel.writeInbound(second);
        authenticate("reader", "secret");
        Assert.assertEquals(1, this.tasks.size());
        this.channel.writeInbound(request(Tokens.OPS_EVAL));
        ResponseMessage busy = this.channel.readOutbound();
        Assert.assertEquals(ResponseStatusCode.TOO_MANY_REQUESTS, busy.getStatus().getCode());
        check();
        Assert.assertSame(first, this.channel.readInbound());
        Assert.assertSame(second, this.channel.readInbound());
        Assert.assertTrue(this.tasks.isEmpty());
        Mockito.verify(this.manager).currentRole("reader", this.account.create().getTime(),
                                                this.account.update().getTime());
        Assert.assertTrue(this.channel.isActive());
        Assert.assertNull(HugeGraphAuthProxy.getContext());
    }

    @Test
    public void testFailedLoginDiscardsCredentials() throws Exception {
        StandardAuthenticator.TokenSaslAuthenticator login = (StandardAuthenticator.TokenSaslAuthenticator)
                this.authenticator.newSaslNegotiator(null);
        Mockito.when(this.manager.findUser("reader")).thenReturn(null);
        login.evaluateResponse(credentials("reader", "secret"));
        Assert.assertThrows(AuthenticationException.class, login::getAuthenticatedUser);
        Assert.assertNull(Whitebox.getInternalState(login, "password"));
        Assert.assertNull(HugeGraphAuthProxy.getContext());
        IllegalStateException unavailable = new IllegalStateException("backend unavailable");
        Mockito.when(this.manager.findUser("reader")).thenThrow(unavailable);
        login.evaluateResponse(credentials("ticket", ""));
        AuthenticationException failure = Assert.assertThrows(AuthenticationException.class,
                                                              login::getAuthenticatedUser);
        Assert.assertEquals("Account unavailable", failure.getMessage());
        Assert.assertSame(unavailable, failure.getCause());
        Assert.assertNull(Whitebox.getInternalState(login, "token"));
        Assert.assertFalse(login.isComplete());
    }

    @Test
    public void testPasswordLookupContextEndsBeforeValidation() throws Exception {
        Mockito.when(this.manager.findUser("reader")).thenAnswer(call -> {
            Assert.assertSame(HugeGraphAuthProxy.Context.admin(), HugeGraphAuthProxy.getContext());
            return this.account;
        }).thenAnswer(call -> {
            Assert.assertEquals("reader", HugeGraphAuthProxy.getContext().user().username());
            return this.account;
        });
        Mockito.when(this.manager.validateUser("reader", "secret")).thenAnswer(call -> {
            Assert.assertNull(HugeGraphAuthProxy.getContext());
            return new UserWithRole(this.account.id(), "reader", this.role);
        });
        StandardAuthenticator.TokenSaslAuthenticator login = (StandardAuthenticator.TokenSaslAuthenticator)
                this.authenticator.newSaslNegotiator(null);
        login.evaluateResponse(credentials("reader", "secret"));
        Assert.assertEquals("reader", login.getAuthenticatedUser().getName());
        Assert.assertEquals(this.role, HugeGraphAuthProxy.getContext().user().role());
        Mockito.verify(this.manager, Mockito.times(2)).findUser("reader");
    }

    @Test
    public void testPasswordLoginRejectsAccountChangedDuringValidation() throws Exception {
        StandardAuthenticator.TokenSaslAuthenticator login = (StandardAuthenticator.TokenSaslAuthenticator)
                this.authenticator.newSaslNegotiator(null);
        Mockito.when(this.manager.validateUser("reader", "secret")).thenAnswer(call -> {
            // A cache may return the same mutable object on both reads.
            this.account.update(new Date(this.account.update().getTime() + 1L));
            return new UserWithRole(this.account.id(), "reader", this.role);
        });
        login.evaluateResponse(credentials("reader", "secret"));
        Assert.assertThrows(AuthenticationException.class, login::getAuthenticatedUser);
        Assert.assertNull(Whitebox.getInternalState(login, "owner"));
        Assert.assertNull(Whitebox.getInternalState(login, "password"));
        Assert.assertNull(HugeGraphAuthProxy.getContext());
        Assert.assertFalse(login.isComplete());
    }

    @Test
    public void testWorkerOverloadKeepsSessionAndRechecksNextRequest() {
        login(false);
        AtomicBoolean overloaded = new AtomicBoolean(true);
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "busy", new GremlinConnectionAuth(task -> {
            if (overloaded.get()) {
                throw new RejectedExecutionException();
            }
            this.tasks.add(task);
        }, 2));
        RequestMessage request = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(request);
        ResponseMessage busy = this.channel.readOutbound();
        Assert.assertEquals(request.getRequestId(), busy.getRequestId());
        Assert.assertEquals(ResponseStatusCode.TOO_MANY_REQUESTS, busy.getStatus().getCode());
        Assert.assertTrue(this.channel.isActive());
        Assert.assertNull(this.channel.readInbound());
        Assert.assertNotNull(this.channel.attr(StateKey.NEGOTIATOR).get());

        overloaded.set(false);
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        rejectNext();
    }

    @Test
    public void testOverloadAfterDispatchRepliesToAllPendingRequests() {
        // Token checks still need a worker on a grant hit.
        login(true);
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "saturated", new GremlinConnectionAuth(task -> {
            if (!this.tasks.isEmpty()) {
                throw new RejectedExecutionException();
            }
            this.tasks.add(task);
        }, 3));
        RequestMessage first = request(Tokens.OPS_EVAL);
        RequestMessage second = request(Tokens.OPS_BYTECODE);
        RequestMessage third = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(first, second, third);
        // Keep the worker occupied as the server tries to submit the next check.
        this.tasks.element().run();
        this.channel.runPendingTasks();
        this.tasks.remove();
        Assert.assertSame(first, this.channel.readInbound());
        Assert.assertNull(this.channel.readInbound());
        for (RequestMessage pending : new RequestMessage[]{second, third}) {
            ResponseMessage response = this.channel.readOutbound();
            Assert.assertEquals(pending.getRequestId(), response.getRequestId());
            Assert.assertEquals(ResponseStatusCode.TOO_MANY_REQUESTS, response.getStatus().getCode());
        }
        Assert.assertNull(this.channel.readOutbound());
        this.channel.writeInbound(third);
        check();
        Assert.assertSame(third, this.channel.readInbound());
    }

    @Test
    public void testBoundedAuthExecutorRejectsInsteadOfRunningOnCaller() throws Exception {
        ExecutorService workers = GremlinConnectionAuth.newExecutor(1, 1);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            workers.execute(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
            workers.execute(release::countDown);
            Assert.assertThrows(RejectedExecutionException.class, () -> workers.execute(Assert::fail));
        } finally {
            release.countDown();
            workers.shutdownNow();
            Assert.assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testExpiredCheckCannotDispatchOrReviveTheConnection() {
        login(false);
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "timed",
                                        new GremlinConnectionAuth(this.tasks::add, 2, 5000L));
        RequestMessage first = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(first, request(Tokens.OPS_EVAL));
        Runnable delayed = this.tasks.remove();
        this.channel.advanceTimeBy(6, TimeUnit.SECONDS);
        this.channel.runScheduledPendingTasks();
        assertRejected(first, ResponseStatusCode.SERVER_ERROR_TIMEOUT);
        delayed.run();
        this.channel.runPendingTasks();
        Assert.assertNull(this.channel.readInbound());
        Assert.assertNull(this.channel.readOutbound());
    }

    @Test
    public void testCompletedCheckCancelsItsDeadline() {
        login(false);
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "timed",
                                        new GremlinConnectionAuth(this.tasks::add, 2, 5000L));
        RequestMessage request = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(request);
        check();
        Assert.assertSame(request, this.channel.readInbound());
        this.channel.advanceTimeBy(6, TimeUnit.SECONDS);
        this.channel.runScheduledPendingTasks();
        Assert.assertTrue(this.channel.isActive());
        Assert.assertNull(this.channel.readOutbound());
    }

    @Test
    public void testUnchangedVersionSkipsWorkersRegardlessOfElapsedTime() {
        login(false);
        Mockito.clearInvocations(this.manager);
        for (int second : new int[]{1, 10, 60, 3600}) {
            this.now.set(TimeUnit.SECONDS.toNanos(second));
            RequestMessage message = request(Tokens.OPS_BYTECODE);
            this.channel.writeInbound(message);
            Assert.assertSame(message, this.channel.readInbound());
            Assert.assertTrue(this.tasks.isEmpty());
            Assert.assertNull(HugeGraphAuthProxy.getContext());
        }
        Mockito.verifyNoInteractions(this.manager);
        this.version.incrementAndGet();
        RequestMessage next = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(next);
        Assert.assertNull(this.channel.readInbound());
        check();
        Assert.assertSame(next, this.channel.readInbound());
        Mockito.verify(this.manager).currentRole("reader", this.account.create().getTime(),
                                                this.account.update().getTime());
        this.version.incrementAndGet();
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        rejectNext();
    }

    @Test
    public void testLocalInvalidationForcesRecheck() {
        login(false);
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        this.version.incrementAndGet();
        rejectNext();
    }

    @Test
    public void testLookupRacingInvalidationCannotCacheStaleGrant() {
        RequestMessage first = request(Tokens.OPS_EVAL);
        challenge(first);
        authenticate("reader", "secret");
        this.tasks.remove().run();
        this.version.incrementAndGet();
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        this.channel.runPendingTasks();
        Assert.assertNull(this.channel.readInbound());
        reject(first);
    }

    @Test
    public void testUnversionedProviderRechecksEveryRequest() {
        this.version.set(new StandardAuthenticator().roleCacheVersion(this.manager).getAsLong());
        login(false);
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        rejectNext();
        Mockito.verify(this.manager, Mockito.times(2)).currentRole("reader", this.account.create().getTime(),
                                                                  this.account.update().getTime());
    }

    @Test
    public void testSlowLookupWithinRequestDeadlineCanDispatch() {
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "timed",
                                        new GremlinConnectionAuth(this.tasks::add, 2, 15000L, this.now::get));
        RequestMessage first = request(Tokens.OPS_EVAL);
        challenge(first);
        authenticate("reader", "secret");
        this.tasks.remove().run();
        this.now.set(TimeUnit.SECONDS.toNanos(11));
        this.channel.runPendingTasks();
        Assert.assertSame(first, this.channel.readInbound());
        Assert.assertTrue(this.channel.isActive());
        Assert.assertTrue(this.tasks.isEmpty());
    }

    @Test
    public void testLookupRetainsRequestDeadlineAcrossInvalidations() {
        this.channel.pipeline().replace(GremlinConnectionAuth.class, "timed",
                                        new GremlinConnectionAuth(this.tasks::add, 2, 5000L, this.now::get));
        RequestMessage first = request(Tokens.OPS_EVAL);
        challenge(first);
        authenticate("reader", "secret");
        this.tasks.remove().run();
        this.version.incrementAndGet();
        this.now.set(TimeUnit.SECONDS.toNanos(4));
        this.channel.runPendingTasks();
        Assert.assertNull(this.channel.readInbound());
        this.tasks.remove().run();
        this.now.set(TimeUnit.SECONDS.toNanos(5));
        this.channel.runPendingTasks();
        assertRejected(first, ResponseStatusCode.SERVER_ERROR_TIMEOUT);
    }

    @Test
    public void testTokenValidationDoesNotReplaceVersionCheck() {
        login(true);
        this.now.set(TimeUnit.HOURS.toNanos(1));
        RequestMessage next = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(next);
        check();
        Assert.assertSame(next, this.channel.readInbound());
        this.version.incrementAndGet();
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        rejectNext();
    }

    @Test
    public void testQueuedRequestRechecksAfterRevocation() {
        login(true);
        Mockito.clearInvocations(this.manager);
        RequestMessage first = request(Tokens.OPS_EVAL);
        RequestMessage second = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(first, second);
        check();
        Assert.assertSame(first, this.channel.readInbound());
        Mockito.verify(this.manager).validateUser("ticket");
        Mockito.verify(this.manager, Mockito.never()).currentRole(Mockito.anyString(),
                                                                Mockito.anyLong(), Mockito.anyLong());
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        this.version.incrementAndGet();
        check();
        Assert.assertNull(this.channel.readInbound());
        reject(second);
        Mockito.verify(this.manager).currentRole("reader", this.account.create().getTime(),
                                                this.account.update().getTime());
    }

    @Test
    public void testReplacedNegotiatorCannotUseOrPublishAnotherLoginGrant() {
        login(false);
        this.version.incrementAndGet();
        RequestMessage request = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(request);
        this.channel.attr(StateKey.NEGOTIATOR).set(this.authenticator.newSaslNegotiator(null));
        reject(request);
    }

    @Test
    public void testTokenMatchDoesNotHideRevokedGrant() {
        login(true);
        this.version.incrementAndGet();
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        rejectNext();
    }

    @Test
    public void testChangedOwnerWhileCheckingDropsRequest() {
        login(false);
        this.version.incrementAndGet();
        RequestMessage request = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(request);
        this.channel.attr(StateKey.AUTHENTICATED_USER).set(new HugeAuthenticator.User("other", this.role));
        reject(request);
    }

    @Test
    public void testDifferentAccountCannotReuseGrant() {
        login(false);
        this.channel.attr(StateKey.AUTHENTICATED_USER).set(new HugeAuthenticator.User("other", this.role));
        RequestMessage request = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(request);
        assertRejected(request);
    }

    @Test
    public void testRecreatedAccountRequiresNewLogin() {
        login(false);
        this.version.incrementAndGet();
        this.account.create(new Date(this.account.create().getTime() + 1L));
        rejectNext();
    }

    @Test
    public void testMissingTokenOwnerClosesConnection() {
        login(true);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(null);
        rejectNext();
    }

    @Test
    public void testTokenOwnerMustMatchLogin() {
        login(true);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(
                new UserWithRole(new HugeUser("other").id(), "other", this.role));
        rejectNext();
    }

    @Test
    public void testMissingAuthenticatedUserCannotDispatch() {
        login(false);
        this.channel.attr(StateKey.AUTHENTICATED_USER).set(null);
        RequestMessage request = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(request);
        assertRejected(request);
    }

    @Test
    public void testNonRequestMessagesPassThroughWithoutSaslState() {
        EmbeddedChannel http = new EmbeddedChannel(new GremlinConnectionAuth(this.tasks::add, 1));
        try {
            Object message = new Object();
            Assert.assertTrue(http.writeInbound(message));
            Assert.assertSame(message, http.readInbound());
            Assert.assertTrue(this.tasks.isEmpty());
        } finally {
            http.finishAndReleaseAll();
        }
    }

    @Test
    public void testSessionIsClosedOnPermissionChange() {
        login(false);
        this.version.incrementAndGet();
        Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
        RequestMessage session = RequestMessage.build(Tokens.OPS_EVAL).processor("session")
                                               .addArg(Tokens.ARGS_SESSION, "test").create();
        this.channel.writeInbound(session);
        this.channel.writeInbound(request(Tokens.OPS_BYTECODE));
        reject(session);
    }

    @Test
    public void testAdminTokenStillRequiresValidation() {
        HugeUser admin = new HugeUser("admin");
        Mockito.when(this.manager.findUser("admin")).thenReturn(admin);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(
                new UserWithRole(admin.id(), "admin", RolePermission.admin()));
        login(true);
        Mockito.verify(this.manager, Mockito.never()).rolePermission(admin);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(
                new UserWithRole(admin.id(), "admin", RolePermission.none()));
        rejectNext();
    }

    @Test
    public void testRevokedTokenClosesConnection() {
        login(true);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(new UserWithRole("reader"));
        rejectNext();
    }

    @Test
    public void testChangedTokenGrantClosesConnection() {
        login(true);
        Mockito.when(this.manager.validateUser("ticket")).thenReturn(
                new UserWithRole(this.account.id(), "reader", RolePermission.role("other", HugePermission.READ)));
        rejectNext();
    }

    @Test
    public void testMissingLoginCannotDispatch() {
        login(false);
        this.channel.attr(StateKey.NEGOTIATOR).set(null);
        RequestMessage request = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(request);
        assertRejected(request);
    }

    @Test
    public void testUpdatedAccountRequiresNewLogin() {
        login(false);
        this.version.incrementAndGet();
        this.account.update(new Date(this.account.update().getTime() + 1L));
        rejectNext();
    }

    @Test
    public void testDeletedAccountCannotContinue() {
        login(false);
        this.version.incrementAndGet();
        Mockito.when(this.manager.findUser("reader")).thenReturn(null);
        rejectNext();
    }

    @Test
    public void testUnavailableStoreFailsClosed() {
        login(false);
        this.version.incrementAndGet();
        Mockito.when(this.manager.findUser("reader")).thenThrow(new IllegalStateException());
        RequestMessage next = request(Tokens.OPS_EVAL);
        this.channel.writeInbound(next);
        check();
        assertRejected(next, ResponseStatusCode.SERVER_ERROR);
    }

    @Test
    public void testDisconnectWhileCheckingDropsPendingRequests() {
        login(false);
        this.version.incrementAndGet();
        this.channel.writeInbound(request(Tokens.OPS_BYTECODE));
        this.channel.close();
        check();
        Assert.assertNull(this.channel.readInbound());
        Assert.assertNull(this.channel.readOutbound());
    }

    @Test
    public void testLateFailureAndQueuedRequestAfterDisconnect() {
        login(false);
        this.version.incrementAndGet();
        this.channel.writeInbound(request(Tokens.OPS_EVAL));
        Mockito.when(this.manager.findUser("reader")).thenThrow(new IllegalStateException());
        // An inactive channel may still have queued callbacks until its pipeline is removed.
        this.channel.pipeline().fireChannelInactive();
        this.channel.pipeline().fireChannelRead(request(Tokens.OPS_BYTECODE));
        check();
        Assert.assertTrue(this.tasks.isEmpty());
        Assert.assertNull(this.channel.readInbound());
        Assert.assertNull(this.channel.readOutbound());
        Assert.assertNull(this.channel.attr(StateKey.NEGOTIATOR).get());
    }

    @Test
    public void testSessionRechecksPermissionsOnRunningServer() throws Exception {
        Settings settings = new Settings();
        settings.port = 0;
        settings.host = "127.0.0.1";
        settings.gremlinPool = 1;
        settings.threadPoolWorker = 1;
        settings.threadPoolBoss = 1;
        settings.channelizer = WsAndHttpChannelizer.class.getName();
        settings.scriptEngines.clear();
        settings.scriptEngines.put("gremlin-groovy", new Settings.ScriptEngineSettings());
        settings.authentication.authenticator = TestAuthenticator.class.getName();
        settings.authentication.authenticationHandler = WsAndHttpBasicAuthHandler.class.getName();
        TestAuthenticator.MANAGER.set(this.manager);
        ContextGremlinServer server = new ContextGremlinServer(settings, new EventHub("session-auth", 1));
        ExecutorService authWorkers;
        try {
            RolePermission grant = RolePermission.role("g", HugePermission.EXECUTE);
            Mockito.when(this.manager.validateUser("reader", "secret"))
                   .thenReturn(new UserWithRole(this.account.id(), "reader", grant));
            Mockito.when(this.manager.rolePermission(this.account)).thenReturn(grant);
            if (ScriptPolicyRuntime.enabled()) {
                // The policy guard checks every registered graph for unaliased requests.
                HugeGraph graph = Mockito.mock(HugeGraph.class);
                HugeGraphAuthProxy proxy = Mockito.mock(HugeGraphAuthProxy.class);
                Mockito.when(graph.name()).thenReturn("g");
                Mockito.when(proxy.graphSpace()).thenReturn("DEFAULT");
                Mockito.when(proxy.originGraph()).thenReturn(graph);
                server.getServerGremlinExecutor().getGraphManager().putGraph("graph", proxy);
            }
            server.start().get(30, TimeUnit.SECONDS);
            authWorkers = Whitebox.getInternalState(server.getChannelizer(), "authWorkers");
            Assert.assertNotSame(server.getServerGremlinExecutor().getGremlinExecutorService(), authWorkers);
            Channel socket = Whitebox.getInternalState(server, "serverSocketChannel");
            int port = ((InetSocketAddress) socket.localAddress()).getPort();
            HugeUser other = new HugeUser("other");
            Mockito.when(this.manager.findUser("other")).thenReturn(other);
            Mockito.when(this.manager.validateUser("other", "secret"))
                   .thenReturn(new UserWithRole(other.id(), "other", grant));
            Mockito.when(this.manager.rolePermission(other)).thenReturn(grant);
            Cluster cluster = Cluster.build(settings.host).port(port)
                                     .credentials("reader", "secret").create();
            Cluster unaffected = Cluster.build(settings.host).port(port)
                                        .credentials("other", "secret").create();
            try {
                Client peer = unaffected.connect("unaffected-session");
                Assert.assertEquals(3, evaluate(peer, "marker = 3"));
                String id = "connection-auth-test";
                Client session = cluster.connect(id);
                Assert.assertEquals(2, evaluate(session, "marker = 2"));
                Assert.assertEquals(2, evaluate(session, "marker"));
                Map<?, ?> sessions = Whitebox.getInternalState(SessionOpProcessor.class, "sessions");
                Assert.assertTrue(sessions.containsKey(id));
                Mockito.when(this.manager.rolePermission(this.account)).thenReturn(RolePermission.NONE);
                TestAuthenticator.VERSION.incrementAndGet();
                Assert.assertEquals(3, evaluate(peer, "marker"));
                Assert.assertTrue("Invalidation alone should leave idle sessions open", sessions.containsKey(id));
                ExecutionException failure = Assert.assertThrows(ExecutionException.class,
                        () -> evaluate(session, "marker = 4"));
                Assert.assertTrue(failure.toString(), failure.getCause() instanceof ResponseException);
                Assert.assertEquals(ResponseStatusCode.UNAUTHORIZED,
                                    ((ResponseException) failure.getCause()).getResponseStatusCode());

                // The server closes the channel asynchronously after flushing the rejection.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (sessions.containsKey(id) && System.nanoTime() < deadline) {
                    Thread.sleep(20L);
                }
                Assert.assertFalse("Rejected session was retained", sessions.containsKey(id));
                Mockito.when(this.manager.rolePermission(this.account)).thenReturn(grant);
                Cluster fresh = Cluster.build(settings.host).port(port)
                                       .credentials("reader", "secret").create();
                try {
                    Client reconnected = fresh.connect(id);
                    if (ScriptPolicyRuntime.enabled()) {
                        ExecutionException missing = Assert.assertThrows(ExecutionException.class,
                                () -> evaluate(reconnected, "marker"));
                        Assert.assertTrue(missing.toString(), missing.toString().contains("SCRIPT_COMPILE_DENIED"));
                        Assert.assertEquals(5, evaluate(reconnected, "marker = 5"));
                    } else {
                        Assert.assertEquals(0, evaluate(reconnected, "binding.hasVariable('marker') ? 1 : 0"));
                    }
                } finally {
                    fresh.close();
                }
                Assert.assertEquals(3, evaluate(peer, "marker"));
            } finally {
                unaffected.close();
                cluster.close();
            }
        } finally {
            server.stop().get(30, TimeUnit.SECONDS);
            TestAuthenticator.MANAGER.set(null);
        }
        Assert.assertTrue(authWorkers.awaitTermination(5, TimeUnit.SECONDS));
    }

    private static int evaluate(Client client, String script) throws Exception {
        return client.submit(script).all().get(15, TimeUnit.SECONDS).get(0).getInt();
    }

    public static class TestAuthenticator extends StandardAuthenticator {

        private static final AtomicReference<AuthManager> MANAGER = new AtomicReference<>();
        private static final AtomicLong VERSION = new AtomicLong();

        @Override
        LongSupplier roleCacheVersion(AuthManager manager) {
            return VERSION::get;
        }

        @Override
        public void setup(Map<String, Object> config) {
            // The test installs its auth manager before the server creates a listener.
        }

        @Override
        public AuthManager authManager() {
            return MANAGER.get();
        }
    }

    private void login(boolean token) {
        RequestMessage first = request(Tokens.OPS_EVAL);
        challenge(first);
        authenticate(token ? "ticket" : "reader", token ? "" : "secret");
        check();
        Assert.assertSame(first, this.channel.readInbound());
    }

    private void challenge(RequestMessage first) {
        this.channel.writeInbound(first);
        ResponseMessage challenge = this.channel.readOutbound();
        Assert.assertEquals(ResponseStatusCode.AUTHENTICATE, challenge.getStatus().getCode());
    }

    private static byte[] credentials(String name, String password) {
        return ("\0" + name + "\0" + password).getBytes(StandardCharsets.UTF_8);
    }

    private void authenticate(String name, String password) {
        byte[] bytes = credentials(name, password);
        this.channel.writeInbound(RequestMessage.build(Tokens.OPS_AUTHENTICATION)
                                                .addArg(Tokens.ARGS_SASL,
                                                        Base64.getEncoder().encodeToString(bytes))
                                                .create());
        Assert.assertNull(HugeGraphAuthProxy.getContext());
    }

    private void check() {
        this.tasks.remove().run();
        this.channel.runPendingTasks();
    }

    private void rejectNext() {
        RequestMessage next = request(Tokens.OPS_BYTECODE);
        this.channel.writeInbound(next);
        reject(next);
    }

    private void reject(RequestMessage request) {
        check();
        assertRejected(request);
    }

    private void assertRejected(RequestMessage request) {
        assertRejected(request, ResponseStatusCode.UNAUTHORIZED);
    }

    private void assertRejected(RequestMessage request, ResponseStatusCode status) {
        ResponseMessage denied = this.channel.readOutbound();
        Assert.assertEquals(request.getRequestId(), denied.getRequestId());
        Assert.assertEquals(status, denied.getStatus().getCode());
        Assert.assertNull(this.channel.readInbound());
        Assert.assertNull(this.channel.attr(StateKey.AUTHENTICATED_USER).get());
        Assert.assertNull(this.channel.attr(StateKey.NEGOTIATOR).get());
        Assert.assertTrue(this.tasks.isEmpty());
        Assert.assertFalse(this.channel.isActive());
    }

    private static RequestMessage request(String op) {
        return RequestMessage.build(op).create();
    }
}
