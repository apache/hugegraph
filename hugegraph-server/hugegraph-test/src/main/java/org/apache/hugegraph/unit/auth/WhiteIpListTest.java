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

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.api.filter.AuthenticationFilter;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.StandardAuthenticator;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.config.ServerOptions;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.core.WhiteIpChecker;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.glassfish.grizzly.http.server.Request;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableSet;

import jakarta.inject.Provider;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.UriInfo;

public class WhiteIpListTest {

    private static final String IP1 = "10.0.0.1";
    private static final String IP2 = "10.0.0.2";
    private static final String GRAPHS = "graphspaces/DEFAULT/graphs";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final AuthManager auth = Mockito.mock(AuthManager.class);
    private final WhiteIpChecker checker = new WhiteIpChecker(this.auth);
    private final AuthenticationFilter filter = new AuthenticationFilter();
    private volatile String listedIp = IP1;
    private volatile boolean status = true;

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
    public void testStartWithWhiteIpList() throws Exception {
        OptionSpace.register("server", ServerOptions.instance());
        AuthManager auth = this.start("10.0.0.1, 10.0.0.2");
        Assert.assertEquals(ImmutableSet.of("10.0.0.1", "10.0.0.2"), auth.listWhiteIPs());
        Assert.assertTrue(auth.getWhiteIpStatus());

        Assert.assertFalse(this.start(" ").getWhiteIpStatus());
        Assert.assertThrows(IllegalArgumentException.class, () -> this.start("10.0.0.0/8"));
        Assert.assertThrows(IllegalArgumentException.class, () -> this.start(","));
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
