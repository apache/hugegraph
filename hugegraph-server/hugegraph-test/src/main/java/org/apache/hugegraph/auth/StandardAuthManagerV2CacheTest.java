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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CacheManager;
import org.apache.hugegraph.backend.cache.RamCache;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.managers.AuthMetaManager;
import org.apache.hugegraph.meta.managers.SpaceMetaManager;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.StringEncoding;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The caches of one Server while another Server on the same PD changes a user.
 */
public class StandardAuthManagerV2CacheTest {

    private static final String NAME = "admin";
    private static final Id ID = IdGenerator.of(NAME);

    private final Map<String, String> store = new HashMap<>();
    private final Map<String, Consumer<Object>> listeners = new HashMap<>();
    private Runnable onStarted;
    private boolean watchLive = true;
    private boolean eventFails;
    private Runnable afterRead;
    private Runnable beforeDelete;

    private AtomicBoolean listening;
    private boolean originListening;
    private Object originMetaManager;
    private Object originSpaceManager;

    // Writes to PD like another Server does
    private AuthMetaManager otherServer;
    // The one that the requests to this Server use
    private AuthManager auth;

    @Before
    public void setup() throws Exception {
        MetaDriver driver = Mockito.mock(MetaDriver.class);
        Mockito.when(driver.get(Mockito.anyString())).thenAnswer(call -> {
            String value = this.store.getOrDefault(call.getArgument(0), "");
            Runnable action = this.afterRead;
            this.afterRead = null;
            if (action != null) {
                action.run();
            }
            return value;
        });
        Mockito.doAnswer(call -> {
            Consumer<Object> listener = this.listeners.get(call.<String>getArgument(0));
            if (listener != null && this.eventFails) {
                throw new IllegalStateException("PD is not reachable");
            }
            this.store.put(call.getArgument(0), call.getArgument(1));
            if (listener != null && this.watchLive) {
                listener.accept(new Object());
            }
            return null;
        }).when(driver).put(Mockito.anyString(), Mockito.anyString());
        Mockito.when(driver.scanWithPrefix(Mockito.anyString())).thenAnswer(call -> {
            String prefix = call.getArgument(0);
            Map<String, String> entries = new HashMap<>();
            this.store.forEach((key, value) -> {
                if (key.startsWith(prefix)) {
                    entries.put(key, value);
                }
            });
            return entries;
        });
        Mockito.doAnswer(call -> {
            Runnable action = this.beforeDelete;
            this.beforeDelete = null;
            if (action != null) {
                action.run();
            }
            return this.store.remove(call.<String>getArgument(0));
        }).when(driver).delete(Mockito.anyString());
        Mockito.doAnswer(call -> {
            this.listeners.put(call.getArgument(0), call.getArgument(1));
            this.onStarted = call.getArgument(2);
            return null;
        }).when(driver).listen(Mockito.anyString(), Mockito.any(), Mockito.any());

        this.originMetaManager = Whitebox.getInternalState(MetaManager.instance(),
                                                           "authMetaManager");
        this.otherServer = new AuthMetaManager(driver, "cluster");
        Whitebox.setInternalState(MetaManager.instance(), "authMetaManager", this.otherServer);
        this.originSpaceManager = Whitebox.getInternalState(MetaManager.instance(),
                                                            "spaceMetaManager");
        Whitebox.setInternalState(MetaManager.instance(), "spaceMetaManager",
                                  new SpaceMetaManager(driver, "cluster"));
        this.listening = Whitebox.getInternalState(StandardAuthManagerV2.class, "LISTENING");
        this.originListening = this.listening.getAndSet(false);

        HugeUser user = new HugeUser(NAME);
        user.password(StringEncoding.hashPassword("old"));
        user.creator("system");
        this.otherServer.createUser(user);
        this.auth = authManager(AuthOptions.AUTH_CACHE_CAPACITY.defaultValue());
        CacheManager.instance().caches().values().forEach(cache -> cache.clear());
    }

    @After
    public void teardown() {
        HugeGraphAuthProxy.resetContext();
        CacheManager.instance().caches().values().forEach(cache -> cache.clear());
        this.listening.set(this.originListening);
        Whitebox.setInternalState(MetaManager.instance(), "authMetaManager",
                                  this.originMetaManager);
        Whitebox.setInternalState(MetaManager.instance(), "spaceMetaManager",
                                  this.originSpaceManager);
    }

    @Test
    public void testConnectionObservesRoleCacheInvalidation() {
        var version = new StandardAuthenticator().roleCacheVersion(this.auth);
        long initial = version.getAsLong();
        this.changePassword("new");
        Assert.assertTrue(version.getAsLong() > initial);

        long afterWrite = version.getAsLong();
        this.onStarted.run();
        Assert.assertTrue(version.getAsLong() > afterWrite);
    }

    @Test
    public void testLocalRevocationWhileWatchIsDown() {
        this.checkLocalRevocation(false);
    }

    @Test
    public void testLocalRevocationWhenPublishingFails() {
        this.checkLocalRevocation(true);
    }

    private void checkLocalRevocation(boolean failEvent) {
        HugeUser user = new HugeUser("alice");
        user.creator(NAME);
        user.password(StringEncoding.hashPassword("pass"));
        this.auth.createUser(user);
        this.auth.createAdminManager(user.name());
        var version = new StandardAuthenticator().roleCacheVersion(this.auth);
        this.watchLive = false;
        this.eventFails = failEvent;
        // A concurrent request can refill the cache after a pre-write clear.
        AtomicLong duringWrite = new AtomicLong(-1L);
        this.beforeDelete = () -> {
            Assert.assertEquals(RolePermission.admin(),
                                this.auth.rolePermission(this.auth.findUser(user.name())));
            duringWrite.set(version.getAsLong());
        };
        if (failEvent) {
            Assert.assertThrows(HugeException.class, () -> this.auth.deleteAdminManager(user.name()));
        } else {
            this.auth.deleteAdminManager(user.name());
        }
        Assert.assertTrue(duringWrite.get() >= 0L);
        Assert.assertTrue(version.getAsLong() > duringWrite.get());
        Assert.assertFalse(this.auth.isAdminManager(user.name()));
        Assert.assertEquals(RolePermission.none(),
                            this.auth.rolePermission(this.auth.findUser(user.name())));
    }

    @Test
    public void testProjectDeletionWithoutWatch() {
        HugeProject project = new HugeProject("sample", "project");
        project.creator(NAME);
        Id id = this.auth.createProject(project);
        var version = new StandardAuthenticator().roleCacheVersion(this.auth);
        this.watchLive = false;
        long initial = version.getAsLong();
        this.auth.deleteProject(id);
        Assert.assertTrue(version.getAsLong() > initial);
    }

    @Test
    public void testRemoteProviderCannotReuseLocalCacheVersion() {
        HugeGraphAuthProxy graph = authProxy(AuthOptions.AUTH_CACHE_CAPACITY.defaultValue(), "REMOTE");
        var version = new StandardAuthenticator().roleCacheVersion(graph.authManager());
        Assert.assertTrue(version.getAsLong() >= 0L);
        AuthManager remote = Mockito.mock(AuthManager.class);
        graph.switchAuthManager(remote);
        Assert.assertEquals(StandardAuthenticator.UNVERSIONED, version.getAsLong());
        Mockito.verifyNoInteractions(remote);
    }

    @Test
    public void testPasswordChangedByOtherServer() throws Exception {
        Assert.assertTrue(this.accepts("old"));
        Assert.assertFalse(this.accepts("new"));

        this.changePassword("new");
        Assert.assertFalse(this.accepts("old"));
        Assert.assertTrue(this.accepts("new"));
    }

    @Test
    public void testUserDeletedAndCreatedByOtherServer() throws Exception {
        String token = this.auth.loginUser(NAME, "old");
        Assert.assertTrue(this.accepts("old"));
        Assert.assertNotNull(this.auth.validateUser(token).role());

        HugeUser user = this.otherServer.deleteUser(ID);
        Assert.assertFalse(this.accepts("old"));
        Assert.assertNull(this.auth.validateUser(token).role());

        this.otherServer.createUser(user);
        Assert.assertTrue(this.accepts("old"));
    }

    @Test
    public void testChangeWhileWatchIsDown() throws Exception {
        Assert.assertTrue(this.accepts("old"));
        this.watchLive = false;
        this.changePassword("new");
        Assert.assertTrue(this.accepts("old"));

        this.watchLive = true;
        this.onStarted.run();
        Assert.assertFalse(this.accepts("old"));
        Assert.assertTrue(this.accepts("new"));
    }

    @Test
    public void testChangeWhileUserIsLoaded() {
        // This login has read the user, but not cached anything yet
        this.afterRead = () -> this.changePassword("new");
        Assert.assertTrue(this.accepts("old"));

        Assert.assertFalse(this.accepts("old"));
        Assert.assertTrue(this.accepts("new"));
    }

    @Test
    public void testTwoRequestsWhileUserIsChanged() {
        Thread first = Thread.currentThread();
        RamCache users = new RamCache(AuthOptions.AUTH_CACHE_CAPACITY.defaultValue()) {
            @Override
            public boolean update(Id id, Object value, long timeOffset) {
                boolean updated = super.update(id, value, timeOffset);
                if (updated && Thread.currentThread() == first) {
                    // The second request comes right after this write
                    CompletableFuture.supplyAsync(() -> accepts("old"))
                                     .orTimeout(30, TimeUnit.SECONDS).join();
                }
                return updated;
            }
        };
        Map<String, Cache<Id, ?>> caches =
                Whitebox.getInternalState(CacheManager.instance(), "caches");
        Cache<Id, ?> origin = caches.put("users-auth", users);
        try {
            this.auth = authManager(users.capacity());
            // The first request has read the user, but not cached it yet
            this.afterRead = () -> this.changePassword("new");
            Assert.assertFalse(this.accepts("wrong"));

            Assert.assertFalse(this.accepts("old"));
            Assert.assertTrue(this.accepts("new"));
        } finally {
            caches.put("users-auth", origin);
        }
    }

    @Test
    public void testEditedUserIsNotCached() {
        Assert.assertTrue(this.accepts("old"));
        // An edit that is never saved
        this.auth.getUser(ID).nickname("unsaved");
        Assert.assertNull(this.auth.findUser(NAME).nickname());
    }

    @Test
    public void testOwnChangeWithoutEvent() {
        Assert.assertTrue(this.accepts("old"));
        this.eventFails = true;
        HugeUser user = this.auth.getUser(ID);
        user.password(StringEncoding.hashPassword("new"));
        Assert.assertThrows(IllegalStateException.class, () -> this.auth.updateUser(user));

        // The user is stored, only the event is missing
        Assert.assertFalse(this.accepts("old"));
        Assert.assertTrue(this.accepts("new"));
    }

    @Test
    public void testUserToEditIsNotOutdated() {
        Assert.assertTrue(this.accepts("old"));
        this.watchLive = false;
        this.changePassword("new");
        // The copy to edit is read from PD, not from the cache
        Assert.assertTrue(StringEncoding.checkPassword("new",
                                                       this.auth.getUser(ID).password()));
    }

    @Test
    public void testCreatedUserIsNotOutdated() throws Exception {
        HugeUser guest = new HugeUser("guest");
        guest.password(StringEncoding.hashPassword("old"));
        guest.creator(NAME);
        // Another Server changes the new user before createUser() returns
        this.listeners.replaceAll((key, listener) -> event -> {
            listener.accept(event);
            this.listeners.put(key, listener);
            try {
                HugeUser user = this.otherServer.findUser("guest");
                user.password(StringEncoding.hashPassword("new"));
                this.otherServer.updateUser(user);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
        this.auth.createUser(guest);
        Assert.assertTrue(StringEncoding.checkPassword(
                          "new", this.auth.findUser("guest").password()));
    }

    @Test
    public void testChangeThroughOtherGraphSpace() {
        long capacity = AuthOptions.AUTH_CACHE_CAPACITY.defaultValue();
        HugeGraph withoutProxy = Mockito.mock(HugeGraph.class);
        Mockito.when(withoutProxy.graphSpace()).thenReturn("SPACE_B");
        this.onStarted = null;
        HugeGraphAuthProxy server = authProxy(capacity, "DEFAULT");
        // The last one has a role cache of its own
        List<AuthManager> managers = List.of(server.authManager(),
                                             server.authManagerFor(withoutProxy),
                                             authProxy(capacity, "SPACE_C").authManager());
        // The caches are shared, the listener of setup() is enough
        Assert.assertNull(this.onStarted);

        // Only the changes themselves can clear the caches
        this.watchLive = false;
        String password = "old";
        for (int i = 0; i < managers.size(); i++) {
            assertAccepted(managers, password, true);
            HugeUser user = managers.get(i).getUser(ID);
            user.password(StringEncoding.hashPassword("new" + i));
            managers.get(i).updateUser(user);
            assertAccepted(managers, password, false);
            password = "new" + i;
        }

        // The same for a change made by the other Server
        this.watchLive = true;
        assertAccepted(managers, password, true);
        this.changePassword("last");
        assertAccepted(managers, password, false);
        assertAccepted(managers, "last", true);
    }

    @Test
    public void testFindAndDeleteUserWithZeroCapacity() throws Exception {
        Id id = IdGenerator.of("guest");
        HugeUser guest = new HugeUser("guest");
        guest.password(StringEncoding.hashPassword("guest"));
        guest.creator(NAME);
        this.otherServer.createUser(guest);

        // The caches keep the capacity they were created with
        Map<String, Cache<Id, ?>> caches =
                Whitebox.getInternalState(CacheManager.instance(), "caches");
        Map<String, Cache<Id, ?>> origin = new HashMap<>(caches);
        caches.clear();
        try {
            this.auth = authManager(0L);
            Assert.assertEquals("guest", this.auth.findUser("guest").name());
            Assert.assertEquals(id, this.auth.deleteUser(id).id());
            Assert.assertNull(this.auth.findUser("guest"));
            Assert.assertNull(this.otherServer.findUser("guest"));
        } finally {
            caches.clear();
            caches.putAll(origin);
        }
    }

    private void changePassword(String password) {
        try {
            HugeUser user = this.otherServer.findUser(NAME);
            user.password(StringEncoding.hashPassword(password));
            this.otherServer.updateUser(user);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private boolean accepts(String password) {
        return this.auth.validateUser(NAME, password).role() != null;
    }

    private static void assertAccepted(List<AuthManager> managers, String password,
                                       boolean expected) {
        for (AuthManager manager : managers) {
            Assert.assertEquals(expected, manager.validateUser(NAME, password).role() != null);
            // The role cache may be shared, so look at the user too
            Assert.assertEquals(expected, StringEncoding.checkPassword(
                                password, manager.findUser(NAME).password()));
        }
    }

    private static AuthManager authManager(long capacity) {
        return authProxy(capacity, "DEFAULT").authManager();
    }

    private static HugeGraphAuthProxy authProxy(long capacity, String graphSpace) {
        PropertiesConfiguration options = new PropertiesConfiguration();
        options.setProperty(AuthOptions.AUTH_CACHE_CAPACITY.name(), capacity);
        HugeConfig config = new HugeConfig(options);
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.graphSpace()).thenReturn(graphSpace);
        Mockito.when(graph.name()).thenReturn("auth_cache_test");
        Mockito.when(graph.spaceGraphName()).thenReturn(graphSpace + "-auth_cache_test");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        HugeGraphParams params = Mockito.mock(HugeGraphParams.class);
        Mockito.when(params.graph()).thenReturn(graph);
        Mockito.when(params.configuration()).thenReturn(config);
        AuthManager manager = new StandardAuthManagerV2(params);
        Mockito.when(graph.authManager()).thenReturn(manager);
        HugeGraphAuthProxy.setContext(HugeGraphAuthProxy.Context.admin());
        return new HugeGraphAuthProxy(graph);
    }
}
