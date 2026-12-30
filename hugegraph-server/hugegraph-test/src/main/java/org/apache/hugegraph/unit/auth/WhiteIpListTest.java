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

package org.apache.hugegraph.unit.auth;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.api.filter.AuthenticationFilter;
import org.apache.hugegraph.api.profile.WhiteIpListAPI;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.StandardAuthManagerV2;
import org.apache.hugegraph.auth.StandardAuthenticator;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.config.ServerOptions;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.core.WhiteIpChecker;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.managers.AuthMetaManager;
import org.apache.hugegraph.meta.managers.LockMetaManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.glassfish.grizzly.http.server.Request;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import jakarta.inject.Provider;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.UriInfo;

public class WhiteIpListTest {

    private static final String IP1 = "10.0.0.1";
    private static final String IP2 = "10.0.0.2";
    private static final String IP3 = "10.0.0.3";
    private static final String GRAPHS = "graphspaces/DEFAULT/graphs";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final AuthManager auth = Mockito.mock(AuthManager.class);
    private final WhiteIpChecker checker = new WhiteIpChecker(this.auth);
    private final AuthenticationFilter filter = new AuthenticationFilter();
    private volatile String listedIp = IP1;
    private volatile boolean status = true;

    private final MetaManager meta = MetaManager.instance();
    private final Object originDriver = Whitebox.getInternalState(this.meta, "metaDriver");
    private final Object originLocks = Whitebox.getInternalState(this.meta, "lockMetaManager");
    private final Object originAuth = Whitebox.getInternalState(this.meta, "authMetaManager");
    // The values and the locked key in PD, shared by all servers
    private final Map<String, String> store = new ConcurrentHashMap<>();
    private final AtomicReference<String> locked = new AtomicReference<>();
    private final ScheduledFuture<?> renewal = Mockito.mock(ScheduledFuture.class);

    @Before
    public void setup() {
        GraphManager manager = Mockito.mock(GraphManager.class);
        Mockito.when(manager.requireAuthentication()).thenReturn(true);
        Mockito.when(manager.whiteIpChecker()).thenReturn(this.checker);
        this.inject("managerProvider", manager);
        this.whiteIpStatus("enable");
        Mockito.when(this.auth.getWhiteIpStatus()).thenAnswer(call -> this.status);
        Mockito.when(this.auth.listWhiteIPs())
               .thenAnswer(call -> ImmutableSet.of(this.listedIp));
    }

    @After
    public void teardown() {
        this.checker.close();
        Whitebox.setInternalState(this.meta, "metaDriver", this.originDriver);
        Whitebox.setInternalState(this.meta, "lockMetaManager", this.originLocks);
        Whitebox.setInternalState(this.meta, "authMetaManager", this.originAuth);
        Whitebox.setInternalState(AuthenticationFilter.class, "enabledWhiteIpCheck", null);
    }

    @Test
    public void testOnlyListedIpIsPermitted() throws IOException {
        Assert.assertEquals(401, this.request(IP1, GRAPHS));
        Assert.assertEquals(403, this.request(IP2, GRAPHS));
        Assert.assertEquals(403, this.request(IP2, "gremlin"));
        Assert.assertEquals(403, this.request(IP2, "whiteiplist/any"));
        // Open for every address
        Assert.assertEquals(401, this.request(IP2, "whiteiplist"));
        Assert.assertEquals(200, this.request(IP2, "versions"));

        this.status = false;
        this.checker.refresh();
        Assert.assertEquals(401, this.request(IP2, GRAPHS));
    }

    @Test
    public void testListIsNotUsedByDefault() throws IOException {
        this.whiteIpStatus(ServerOptions.WHITE_IP_STATUS.defaultValue());
        Assert.assertEquals(401, this.request(IP2, GRAPHS));
        Mockito.verifyNoInteractions(this.auth);
    }

    @Test
    public void testListIsReadInBackground() throws Exception {
        for (int i = 0; i < 10; i++) {
            Assert.assertEquals(403, this.request(IP2, GRAPHS));
        }
        Mockito.verify(this.auth, Mockito.times(1)).listWhiteIPs();

        this.listedIp = IP2;
        for (int i = 0; i < 300 && this.request(IP2, GRAPHS) == 403; i++) {
            Thread.sleep(100L);
        }
        Assert.assertEquals(401, this.request(IP2, GRAPHS));
        Assert.assertEquals(403, this.request(IP1, GRAPHS));
    }

    @Test
    public void testLastListIsUsedIfStorageFails() throws IOException {
        Mockito.when(this.auth.listWhiteIPs()).thenThrow(new HugeException("unavailable"))
               .thenReturn(ImmutableSet.of(IP1)).thenThrow(new HugeException("unavailable"));
        // No list is known yet
        Assert.assertThrows(HugeException.class, () -> this.request(IP1, GRAPHS));
        Assert.assertEquals(401, this.request(IP1, GRAPHS));

        Whitebox.invoke(WhiteIpChecker.class, "tryRefresh", this.checker);
        Assert.assertEquals(401, this.request(IP1, GRAPHS));
        Assert.assertEquals(403, this.request(IP2, GRAPHS));
    }

    @Test
    public void testListLoadedByApiIsUsedIfStorageFails() throws Exception {
        change(server("", this.auth), "load", IP1);
        // Reading the list fails from now on, before the first request comes
        this.listedIp = null;
        Assert.assertEquals(401, this.request(IP1, GRAPHS));
        Assert.assertEquals(403, this.request(IP2, GRAPHS));

        // The list is read again in the background
        this.listedIp = IP2;
        for (int i = 0; i < 300 && this.request(IP2, GRAPHS) == 403; i++) {
            Thread.sleep(100L);
        }
        Assert.assertEquals(401, this.request(IP2, GRAPHS));
        Assert.assertEquals(403, this.request(IP1, GRAPHS));
    }

    @Test
    public void testStartWithWhiteIpList() throws Exception {
        OptionSpace.register("server", ServerOptions.instance());
        AuthManager auth = this.start("10.0.0.1, 10.0.0.2");
        Assert.assertEquals(ImmutableSet.of("10.0.0.1", "10.0.0.2"), auth.listWhiteIPs());
        Assert.assertTrue(auth.getWhiteIpStatus());

        Assert.assertFalse(this.start(" ").getWhiteIpStatus());
        Assert.assertThrows(IllegalArgumentException.class, () -> this.start("10.0.0.0/8"));
        Assert.assertThrows(IllegalArgumentException.class, () -> this.start(","));
    }

    @Test
    public void testChangesOfTwoServersAtTheSameTime() throws Exception {
        MetaDriver pd = this.connectPD();
        this.meta.setWhiteIpList(ImmutableList.of(IP1, IP2));
        // Both servers read the list before one writes it, unless a lock prevents it
        CountDownLatch reads = new CountDownLatch(2);
        Mockito.when(pd.get(Mockito.anyString())).thenAnswer(call -> {
            String value = this.store.getOrDefault(call.<String>getArgument(0), "");
            reads.countDown();
            reads.await(1L, TimeUnit.SECONDS);
            return value;
        });
        GraphManager server1 = server("", authManagerV2());
        GraphManager server2 = server("", authManagerV2());

        CompletableFuture<Map<String, Object>> load = CompletableFuture.supplyAsync(
                () -> change(server1, "load", IP3));
        Map<String, Object> removed = change(server2, "remove", IP2);

        Assert.assertEquals(ImmutableSet.of(IP3), load.get().get("added_ips"));
        Assert.assertEquals(ImmutableSet.of(IP2), removed.get("removed_ips"));
        Assert.assertEquals(ImmutableSet.of(IP1, IP3),
                            ImmutableSet.copyOf(this.meta.getWhiteIpList()));
        Assert.assertNull(this.locked.get());
        Mockito.verify(this.renewal, Mockito.times(2)).cancel(false);
    }

    @Test
    public void testNoChangeWithoutLock() {
        MetaDriver pd = this.connectPD();
        GraphManager server = server("", authManagerV2());

        // The lock ends after the list was read, and another server takes it
        Mockito.when(pd.get(Mockito.anyString())).thenAnswer(call -> {
            this.locked.set("other");
            return "";
        });
        Assert.assertThrows(HugeException.class, () -> change(server, "load", IP1), e -> {
            Assert.assertContains("Failed to keepAlive", e.getMessage());
        });
        // The other server keeps it
        Assert.assertThrows(HugeException.class, () -> change(server, "load", IP1), e -> {
            Assert.assertContains("Nothing was changed", e.getMessage());
        });
        Mockito.verify(pd, Mockito.never()).put(Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testLockIsLostWhileListIsWritten() {
        MetaDriver pd = this.connectPD();
        Mockito.doAnswer(call -> this.locked.getAndSet("other"))
               .when(pd).put(Mockito.anyString(), Mockito.anyString());
        Assert.assertThrows(HugeException.class,
                            () -> change(server("", authManagerV2()), "load", IP1), e -> {
            Assert.assertContains("Failed to unlock", e.getMessage());
        });
    }

    @Test
    public void testChangeWithoutPD() {
        MetaDriver pd = this.connectPD();
        // The list of the auth server, which can have PD itself
        Mockito.when(this.auth.supportsGraphSpaceAuth()).thenReturn(true);
        change(server("127.0.0.1:8899", this.auth), "load", IP2);
        Mockito.verify(this.auth).setWhiteIPs(ImmutableSet.of(IP1, IP2));
        // The list of this server
        Mockito.when(this.auth.supportsGraphSpaceAuth()).thenReturn(false);
        change(server("", this.auth), "load", IP3);
        Mockito.verify(this.auth).setWhiteIPs(ImmutableSet.of(IP1, IP3));
        Mockito.verifyNoInteractions(pd);
    }

    private MetaDriver connectPD() {
        MetaDriver pd = Mockito.mock(MetaDriver.class);
        Mockito.when(pd.get(Mockito.anyString())).thenAnswer(
                call -> this.store.getOrDefault(call.<String>getArgument(0), ""));
        Mockito.doAnswer(call -> this.store.put(call.getArgument(0), call.getArgument(1)))
               .when(pd).put(Mockito.anyString(), Mockito.anyString());
        Mockito.when(pd.tryLock(Mockito.anyString(), Mockito.anyLong(), Mockito.anyLong()))
               .thenAnswer(call -> {
                   LockResult result = new LockResult();
                   result.lockSuccess(this.locked.compareAndSet(null, call.getArgument(0)));
                   result.setFuture(this.renewal);
                   return result;
               });
        Mockito.when(pd.keepAlive(Mockito.anyString(), Mockito.anyLong())).thenAnswer(call -> {
            if (!call.getArgument(0).equals(this.locked.get())) {
                throw new HugeException("Failed to keepAlive");
            }
            return 1L;
        });
        Mockito.doAnswer(call -> {
            if (!this.locked.compareAndSet(call.getArgument(0), null)) {
                throw new HugeException("Failed to unlock");
            }
            return null;
        }).when(pd).unlock(Mockito.anyString(), Mockito.any());
        Whitebox.setInternalState(this.meta, "metaDriver", pd);
        Whitebox.setInternalState(this.meta, "lockMetaManager", new LockMetaManager(pd, "hg"));
        Whitebox.setInternalState(this.meta, "authMetaManager", new AuthMetaManager(pd, "hg"));
        return pd;
    }

    private static AuthManager authManagerV2() {
        HugeGraphParams params = Mockito.mock(HugeGraphParams.class);
        Mockito.when(params.graph()).thenReturn(Mockito.mock(HugeGraph.class));
        Mockito.when(params.configuration())
               .thenReturn(new HugeConfig(new PropertiesConfiguration()));
        return new StandardAuthManagerV2(params);
    }

    private GraphManager server(String authRemoteUrl, AuthManager auth) {
        GraphManager server = Mockito.mock(GraphManager.class, Mockito.CALLS_REAL_METHODS);
        PropertiesConfiguration conf = new PropertiesConfiguration();
        conf.setProperty(ServerOptions.AUTH_REMOTE_URL.name(), authRemoteUrl);
        Whitebox.setInternalState(server, "conf", new HugeConfig(conf));
        Whitebox.setInternalState(server, "metaManager", MetaManager.instance());
        Mockito.doReturn(auth).when(server).authManager();
        Mockito.doReturn(this.checker).when(server).whiteIpChecker();
        return server;
    }

    private static Map<String, Object> change(GraphManager server, String action, String ip) {
        List<String> ips = ImmutableList.of(ip);
        return new WhiteIpListAPI().updateWhiteIPs(server, ImmutableMap.of("action", action,
                                                                           "ips", ips));
    }

    private AuthManager start(String whiteIpList) throws Exception {
        String name = "white_ip_" + System.nanoTime();
        String options = "gremlin.graph=" + HugeFactory.class.getName() +
                         "\nbackend=memory\nstore=" + name;
        Files.write(this.folder.newFile(name + ".properties").toPath(),
                    options.getBytes(StandardCharsets.UTF_8));

        PropertiesConfiguration conf = new PropertiesConfiguration();
        conf.setProperty(ServerOptions.GRAPHS.name(), this.folder.getRoot().getPath());
        conf.setProperty(ServerOptions.AUTH_GRAPH_STORE.name(), name);
        conf.setProperty(ServerOptions.WHITE_IP_LIST.name(), whiteIpList);
        StandardAuthenticator authenticator = new StandardAuthenticator();
        try {
            authenticator.setup(new HugeConfig(conf));
            return authenticator.authManager();
        } finally {
            authenticator.graph().close();
        }
    }

    /** Sends no credentials, so a request from a permitted address gets 401 */
    private int request(String ip, String path) throws IOException {
        Request request = Mockito.mock(Request.class);
        Mockito.when(request.getRemoteAddr()).thenReturn(ip);
        this.inject("requestProvider", request);
        UriInfo uriInfo = Mockito.mock(UriInfo.class);
        Mockito.when(uriInfo.getPath()).thenReturn(path);
        ContainerRequestContext context = Mockito.mock(ContainerRequestContext.class);
        Mockito.when(context.getUriInfo()).thenReturn(uriInfo);
        try {
            this.filter.filter(context);
            return 200;
        } catch (WebApplicationException e) {
            return e.getResponse().getStatus();
        }
    }

    private void whiteIpStatus(String status) {
        PropertiesConfiguration conf = new PropertiesConfiguration();
        conf.setProperty(ServerOptions.WHITE_IP_STATUS.name(), status);
        this.inject("configProvider", new HugeConfig(conf));
        // The filter reads the option once, another test may have used it before
        Whitebox.setInternalState(AuthenticationFilter.class, "enabledWhiteIpCheck", null);
    }

    private <T> void inject(String field, T value) {
        Provider<T> provider = () -> value;
        Whitebox.setInternalState(this.filter, field, provider);
    }
}
