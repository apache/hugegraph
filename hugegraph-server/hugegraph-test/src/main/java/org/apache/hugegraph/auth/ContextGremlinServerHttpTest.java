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

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.auth.HugeAuthenticator.User;
import org.apache.hugegraph.dist.HugeGremlinServer;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.server.HugeGraphWsAndHttpChannelizer;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.channel.WebSocketChannelizer;
import org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerFactory;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;
import org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV3;
import org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV1;
import org.junit.Test;
import org.mockito.Mockito;

import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import jakarta.ws.rs.ForbiddenException;

public class ContextGremlinServerHttpTest {

    @Test
    public void testExecutionScopeBeforeDispatch() {
        Settings settings = new Settings();
        settings.authentication.authenticator = StandardAuthenticator.class.getName();
        var graphs = Mockito.mock(org.apache.tinkerpop.gremlin.server.GraphManager.class);
        HugeGraphAuthProxy first = graphBinding("one");
        Mockito.when(graphs.getGraphNames()).thenReturn(Set.of("one", "two"));
        Mockito.when(graphs.getGraph("one")).thenReturn(first);
        HugeGraphAuthProxy second = graphBinding("two");
        Mockito.when(graphs.getGraph("two")).thenReturn(second);
        Mockito.when(graphs.getTraversalSource("source")).thenReturn(first.new GraphTraversalSourceProxy(first));
        ScriptRequestGuard guard = new ScriptRequestGuard(5000L, graphs, settings);
        User analyst = new User("analyst", RolePermission.role("DEFAULT", "one", HugePermission.EXECUTE));
        User reader = new User("reader", RolePermission.role("DEFAULT", "one", HugePermission.READ));
        User member = new User("member", RolePermission.role("DEFAULT", "one", HugePermission.SPACE_MEMBER));
        Assert.assertThrows(ForbiddenException.class, () -> ScriptRequestGuard.requireExecute(member, "DEFAULT", "one"));
        RequestMessage query = scalar(Map.of("g", "source"));
        guard.authorize(query, analyst);
        guard.authorize(scalar(Map.of()), User.ADMIN);
        Assert.assertThrows(ForbiddenException.class, () -> guard.authorize(query, null));
        Assert.assertThrows(ForbiddenException.class, () -> guard.authorize(query, User.ANONYMOUS));
        Assert.assertThrows(ForbiddenException.class, () -> guard.authorize(query, reader));
        Assert.assertThrows(ForbiddenException.class, () -> guard.authorize(scalar(Map.of()), analyst));
        Assert.assertThrows(ForbiddenException.class,
                () -> guard.authorize(scalar(Map.of("g", "source", "h", "two")), analyst));
        Assert.assertThrows(ForbiddenException.class,
                () -> guard.authorize(scalar(Map.of("g", "unknown")), analyst));

        EmbeddedChannel channel = new EmbeddedChannel(guard);
        try {
            channel.attr(StateKey.AUTHENTICATED_USER).set(reader);
            Assert.assertFalse(channel.writeInbound(query));
            ResponseMessage denial = channel.readOutbound();
            Assert.assertEquals(ResponseStatusCode.FORBIDDEN, denial.getStatus().getCode());
            Assert.assertEquals(query.getRequestId(), denial.getRequestId());
            RequestMessage bytecode = RequestMessage.build(Tokens.OPS_BYTECODE).processor("traversal")
                    .addArg(Tokens.ARGS_GREMLIN, new Bytecode())
                    .addArg(Tokens.ARGS_ALIASES, Map.of("g", "source")).create();
            Assert.assertFalse(channel.writeInbound(bytecode));
            ResponseMessage blocked = channel.readOutbound();
            Assert.assertEquals(ResponseStatusCode.FORBIDDEN, blocked.getStatus().getCode());
            channel.attr(StateKey.AUTHENTICATED_USER).set(analyst);
            Assert.assertTrue(channel.writeInbound(query));
            RequestMessage accepted = channel.readInbound();
            Assert.assertEquals(query.getRequestId(), accepted.getRequestId());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static RequestMessage scalar(Map<String, String> aliases) {
        return RequestMessage.build(Tokens.OPS_EVAL).addArg(Tokens.ARGS_GREMLIN, "1+1")
                             .addArg(Tokens.ARGS_ALIASES, aliases).create();
    }

    private static HugeGraphAuthProxy graphBinding(String name) {
        HugeGraphAuthProxy proxy = Mockito.mock(HugeGraphAuthProxy.class);
        HugeGraph origin = Mockito.mock(HugeGraph.class);
        Mockito.when(proxy.originGraph()).thenReturn(origin);
        Mockito.when(proxy.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(origin.name()).thenReturn(name);
        return proxy;
    }

    @Test
    public void testAuthenticatedHostBindingsRequireProxyGraphAndTraversalOrigin() throws Exception {
        Settings settings = new Settings();
        HugeGraphAuthProxy.Context previous = HugeGraphAuthProxy.setContext(null);
        try (TinkerGraph graph = TinkerFactory.createModern()) {
            ContextGremlinServer.validatePolicyBinding(graph, settings);
            ContextGremlinServer.validatePolicyBinding(graph.traversal(), settings);
            settings.authentication.authenticator = StandardAuthenticator.class.getName();
            for (Object raw : List.of(graph, graph.traversal())) {
                IllegalArgumentException denied = Assert.assertThrows(IllegalArgumentException.class,
                        () -> ContextGremlinServer.validatePolicyBinding(raw, settings));
                Assert.assertEquals("SCRIPT_AUTH_GRAPH_BINDING_DENIED", denied.getMessage());
            }
            HugeGraphAuthProxy proxy = Mockito.mock(HugeGraphAuthProxy.class);
            ContextGremlinServer.validatePolicyBinding(proxy, settings);
            Assert.assertThrows(IllegalArgumentException.class,
                    () -> ContextGremlinServer.validatePolicyBinding(new GraphTraversalSource(proxy), settings));
            ContextGremlinServer.validatePolicyBinding(proxy.new GraphTraversalSourceProxy(proxy), settings);
            ContextGremlinServer.validatePolicyBinding("ordinary data", settings);
        } finally {
            HugeGraphAuthProxy.setContext(previous);
        }
    }

    @Test
    public void testStartFailureKeepsCause() throws Exception {
        GremlinServer server = Mockito.mock(GremlinServer.class);
        RuntimeException failure = new RuntimeException("Address already in use");
        Mockito.when(server.start())
               .thenReturn(CompletableFuture.failedFuture(failure));
        Mockito.when(server.stop())
               .thenReturn(CompletableFuture.completedFuture(null));

        Assert.assertThrows(CompletionException.class, () -> {
            HugeGremlinServer.startPrepared(server);
        }, e -> {
            Assert.assertInstanceOf(HugeException.class, e.getCause());
            Assert.assertEquals("Failed to start Gremlin Server",
                                e.getCause().getMessage());
            Assert.assertSame(failure, e.getCause().getCause());
        });
        Mockito.verify(server).stop();
    }

    @Test
    public void testStartAndStopFailureKeepBothCauses() throws Exception {
        GremlinServer server = Mockito.mock(GremlinServer.class);
        RuntimeException startFailure = new RuntimeException("Start failure");
        RuntimeException stopFailure = new RuntimeException("Stop failure");
        Mockito.when(server.start())
               .thenReturn(CompletableFuture.failedFuture(startFailure));
        Mockito.when(server.stop())
               .thenReturn(CompletableFuture.failedFuture(stopFailure));

        Assert.assertThrows(CompletionException.class, () -> {
            HugeGremlinServer.startPrepared(server);
        }, e -> {
            Assert.assertInstanceOf(HugeException.class, e.getCause());
            Assert.assertSame(startFailure, e.getCause().getCause());
            Assert.assertEquals(1, e.getCause().getSuppressed().length);
            Assert.assertSame(stopFailure, e.getCause().getSuppressed()[0].getCause());
        });
        Mockito.verify(server).stop();
    }

    @Test
    public void testStartAndSynchronousStopFailureKeepBothCauses() throws Exception {
        GremlinServer server = Mockito.mock(GremlinServer.class);
        RuntimeException startFailure = new RuntimeException("Start failure");
        RuntimeException stopFailure = new RuntimeException("Stop failure");
        Mockito.when(server.start())
               .thenReturn(CompletableFuture.failedFuture(startFailure));
        Mockito.when(server.stop()).thenThrow(stopFailure);

        Assert.assertThrows(CompletionException.class, () -> {
            HugeGremlinServer.startPrepared(server);
        }, e -> {
            Assert.assertInstanceOf(HugeException.class, e.getCause());
            Assert.assertSame(startFailure, e.getCause().getCause());
            Assert.assertEquals(1, e.getCause().getSuppressed().length);
            Assert.assertSame(stopFailure, e.getCause().getSuppressed()[0]);
        });
        Mockito.verify(server).stop();
    }

    @Test
    public void testPolicyEvaluationTimeout() {
        for (long configured : new long[]{1L, 29999L, 30000L}) {
            Assert.assertEquals(configured, ContextGremlinServer.policyEvaluationTimeout(configured));
        }
        for (long configured : new long[]{-1L, 0L, 30001L, 60000L}) {
            Assert.assertEquals(30000L, ContextGremlinServer.policyEvaluationTimeout(configured));
        }
    }

    @Test
    public void testOnlyStandardChannelizerIsAdapted() {
        try {
            Settings settings = new Settings();
            settings.channelizer = WsAndHttpChannelizer.class.getName();
            Assert.assertSame(settings,
                              ContextGremlinServer.configureChannelizer(settings));
            Assert.assertEquals(HugeGraphWsAndHttpChannelizer.class.getName(),
                                settings.channelizer);
            settings.channelizer = "example.CustomChannelizer";
            ContextGremlinServer.configureChannelizer(settings);
            Assert.assertEquals("example.CustomChannelizer", settings.channelizer);
            settings.channelizer = WebSocketChannelizer.class.getName();
            ContextGremlinServer.configureChannelizer(settings);
            Assert.assertEquals(WebSocketChannelizer.class.getName(),
                                settings.channelizer);
        } finally {
            HugeGraphAuthProxy.resetContext();
        }
    }

    @Test
    public void testUnknownAliasThenValidQueriesOnSameTcpConnection()
            throws Exception {
        Settings settings = new Settings();
        settings.host = "127.0.0.1";
        settings.port = 0;
        settings.gremlinPool = 1;
        settings.threadPoolBoss = 1;
        settings.threadPoolWorker = 1;
        settings.channelizer = WsAndHttpChannelizer.class.getName();
        Settings.SerializerSettings serializer = new Settings.SerializerSettings();
        serializer.className = GraphSONUntypedMessageSerializerV1.class.getName();
        Settings.SerializerSettings webSocketSerializer = new Settings.SerializerSettings();
        webSocketSerializer.className = GraphSONMessageSerializerV3.class.getName();
        settings.serializers = Arrays.asList(serializer, webSocketSerializer);
        ContextGremlinServer server = new ContextGremlinServer(
                settings, new EventHub("http-lifecycle-test", 1));
        try {
            server.getServerGremlinExecutor().getGraphManager()
                  .putTraversalSource("known", EmptyGraph.instance().traversal());
            server.start().get(30, TimeUnit.SECONDS);
            Assert.assertTrue(server.getChannelizer() instanceof
                              HugeGraphWsAndHttpChannelizer);
            Channel listening = Whitebox.getInternalState(server,
                                                         "serverSocketChannel");
            int port = ((InetSocketAddress) listening.localAddress()).getPort();
            assertAliasRecovery(port, "known");
            Cluster cluster = Cluster.build().addContactPoint("127.0.0.1")
                                     .port(port)
                                     .serializer(new GraphSONMessageSerializerV3())
                                     .create();
            try {
                Client client = cluster.connect();
                try {
                    Assert.assertEquals(404, client.submit("404").all()
                                                   .get(10, TimeUnit.SECONDS)
                                                   .get(0).getInt());
                } finally {
                    client.close();
                }
            } finally {
                cluster.close();
            }
        } finally {
            server.stop().get(30, TimeUnit.SECONDS);
            HugeGraphAuthProxy.resetContext();
        }
    }

    /** Exercise HTTP response framing after an alias error on the same TCP connection. */
    public static void assertAliasRecovery(int port, String alias) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10000);
            InputStream input = new BufferedInputStream(socket.getInputStream());
            send(socket, "missing", "101");
            Map<?, ?> rejected = read(input, 400);
            Assert.assertTrue(rejected.get("message").toString()
                                      .contains("Could not rebind"));
            send(socket, alias, "202");
            Map<?, ?> accepted = read(input, 200);
            Assert.assertEquals(Map.of("@type", "g:List", "@value",
                                List.of(Map.of("@type", "g:Int32", "@value", 202))),
                                ((Map<?, ?>) accepted.get("result")).get("data"));
            send(socket, alias, "303");
            Map<?, ?> next = read(input, 200);
            Assert.assertEquals(Map.of("@type", "g:List", "@value",
                                List.of(Map.of("@type", "g:Int32", "@value", 303))),
                                ((Map<?, ?>) next.get("result")).get("data"));
        }
    }

    private static void send(Socket socket, String alias, String script)
            throws IOException {
        String body = "{\"gremlin\":\"" + script + "\",\"language\":" +
                      "\"gremlin-groovy\",\"aliases\":{\"g\":\"" + alias + "\"}}";
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        String headers = "POST /gremlin HTTP/1.1\r\n" +
                         "Host: 127.0.0.1\r\n" +
                         "Content-Type: application/json\r\n" +
                         "Accept: application/vnd.gremlin-v3.0+json\r\n" +
                         "Connection: keep-alive\r\n" +
                         "Content-Length: " + bytes.length + "\r\n\r\n";
        socket.getOutputStream().write(headers.getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().write(bytes);
        socket.getOutputStream().flush();
    }

    private static Map<?, ?> read(InputStream input, int expectedStatus)
            throws IOException {
        String status = line(input);
        Assert.assertTrue(status, status.startsWith("HTTP/1.1 " + expectedStatus + " "));
        int length = -1;
        String header;
        while (!(header = line(input)).isEmpty()) {
            if (header.toLowerCase(Locale.ROOT).startsWith("content-length:")) {
                length = Integer.parseInt(header.substring(header.indexOf(':') + 1).trim());
            }
        }
        Assert.assertTrue("Expected a bounded response body", length >= 0 && length < 65536);
        byte[] bytes = input.readNBytes(length);
        Assert.assertEquals(length, bytes.length);
        return JsonUtil.fromJson(new String(bytes, StandardCharsets.UTF_8), Map.class);
    }

    private static String line(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int value;
        while ((value = input.read()) != '\n') {
            if (value < 0 || bytes.size() >= 8192) {
                throw new IOException("Incomplete or excessive HTTP header");
            }
            if (value != '\r') {
                bytes.write(value);
            }
        }
        return bytes.toString(StandardCharsets.US_ASCII);
    }
}
