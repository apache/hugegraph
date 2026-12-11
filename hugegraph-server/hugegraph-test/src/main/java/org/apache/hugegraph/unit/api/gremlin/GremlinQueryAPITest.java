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

package org.apache.hugegraph.unit.api.gremlin;

import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.URI;

import org.apache.hugegraph.api.gremlin.GremlinQueryAPI;
import org.apache.hugegraph.api.gremlin.GremlinRestExecutorFactory;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.junit.Test;

public class GremlinQueryAPITest extends BaseUnitTest {

    private static boolean matchBadRequest(String exClass) throws Exception {
        Method m = GremlinQueryAPI.class.getDeclaredMethod(
                "matchBadRequestException", String.class);
        m.setAccessible(true);
        return (boolean) m.invoke(null, exClass);
    }

    private static boolean isSameProcessTarget(
            InetAddress[] targetAddresses,
            InetAddress bindAddress) throws Exception {
        Method m = GremlinRestExecutorFactory.class.getDeclaredMethod(
                "isSameProcessTarget", InetAddress[].class, InetAddress.class);
        m.setAccessible(true);
        return (boolean) m.invoke(null, (Object) targetAddresses, bindAddress);
    }

    @Test
    public void testMatchBadRequestExceptionWithTinkerpop() throws Exception {
        Assert.assertTrue(matchBadRequest(
                "org.apache.tinkerpop.gremlin.process.traversal.util.FastNoSuchElementException"));
    }

    @Test
    public void testMatchBadRequestExceptionWithAuthExceptions() throws Exception {
        Assert.assertFalse(matchBadRequest(
                "org.apache.tinkerpop.gremlin.server.auth.AuthenticationException"));
        Assert.assertFalse(matchBadRequest(
                "org.apache.tinkerpop.gremlin.server.authz.AuthorizationException"));
    }

    @Test
    public void testMatchBadRequestExceptionWithHugegraph() throws Exception {
        Assert.assertTrue(matchBadRequest("org.apache.hugegraph.exception.NotFoundException"));
        Assert.assertTrue(matchBadRequest("java.lang.IllegalArgumentException"));
        Assert.assertTrue(matchBadRequest("groovy.lang.MissingPropertyException"));
    }

    @Test
    public void testMatchBadRequestExceptionWithOther() throws Exception {
        Assert.assertFalse(matchBadRequest(null));
        Assert.assertFalse(matchBadRequest("java.lang.NullPointerException"));
        Assert.assertFalse(matchBadRequest("java.io.IOException"));
    }

    @Test
    public void testLiteralTargetsMayEmbedButLocalHostnamesForward() throws Exception {
        Settings settings = new Settings();
        settings.host = "127.0.0.1";
        settings.port = 8182;
        Method method = GremlinRestExecutorFactory.class.getDeclaredMethod(
                "targetsLocalServer", URI.class, Settings.class);
        method.setAccessible(true);

        Assert.assertTrue((boolean) method.invoke(null, URI.create("http://127.0.0.1:8182"), settings));
        Assert.assertFalse((boolean) method.invoke(null, URI.create("http://localhost:8182"), settings));

        settings.host = "::1";
        Assert.assertTrue((boolean) method.invoke(null, URI.create("http://[::1]:8182"), settings));
    }

    @Test
    public void testSameProcessTargetRequiresEveryAddressToMatchBind() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
        InetAddress ipv6 = InetAddress.getByName("::1");
        InetAddress other = InetAddress.getByName("127.0.0.2");
        InetAddress alias = InetAddress.getByAddress("gremlin.local", ipv4.getAddress());

        Assert.assertTrue(isSameProcessTarget(new InetAddress[]{ipv4, alias}, ipv4));
        Assert.assertTrue(isSameProcessTarget(new InetAddress[]{ipv6}, ipv6));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{other}, ipv4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv6}, ipv4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4}, ipv6));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv6, ipv4}, ipv4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4, ipv6}, ipv4));
    }

    @Test
    public void testSameProcessTargetRejectsMixedOrRemoteAddresses() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
        InetAddress remote = InetAddress.getByName("192.0.2.1");

        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4, remote}, ipv4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[0], ipv4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4}, remote));
    }

    @Test
    public void testSameProcessTargetWithWildcardBind() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
        InetAddress ipv6 = InetAddress.getByName("::1");
        InetAddress remote = InetAddress.getByName("192.0.2.1");
        InetAddress wildcard4 = InetAddress.getByName("0.0.0.0");
        InetAddress wildcard6 = InetAddress.getByName("::");

        Assert.assertTrue(isSameProcessTarget(new InetAddress[]{ipv4}, wildcard4));
        Assert.assertTrue(isSameProcessTarget(new InetAddress[]{ipv6}, wildcard6));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv6}, wildcard4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4}, wildcard6));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4, ipv6}, wildcard4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{ipv4, remote}, wildcard4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{wildcard4}, wildcard4));
        Assert.assertFalse(isSameProcessTarget(new InetAddress[]{wildcard6}, wildcard6));
    }
}
