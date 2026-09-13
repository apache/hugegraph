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

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.script.ScriptException;
import javax.script.SimpleBindings;

import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.auth.AuthContext;
import org.apache.hugegraph.auth.ContextGremlinServer;
import org.apache.hugegraph.auth.HugeAuthenticator;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.PolicyGremlinScriptEngineManager;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.RolePermission;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.dist.HugeGremlinServer;
import org.apache.hugegraph.dist.RegisterUtil;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.job.GremlinJob;
import org.apache.hugegraph.security.script.PolicyScriptEngine;
import org.apache.hugegraph.security.script.PolicyScriptEngines;
import org.apache.hugegraph.security.script.ScriptExecutionProfile;
import org.apache.hugegraph.security.script.ScriptExecutionBudget;
import org.apache.hugegraph.security.script.ScriptPolicyRuntime;
import org.apache.hugegraph.security.script.ScriptSecurityMode;
import org.apache.hugegraph.task.HugeTask;
import org.apache.hugegraph.task.TaskManager;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.traversal.optimize.HugeScriptTraversal;
import org.apache.hugegraph.util.Events;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.RequestOptions;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.process.traversal.GraphOp;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.junit.Assert;

public final class PolicyGraphModeProbe {

    public static void main(String[] args) throws Exception {
        RegisterUtil.registerBackends();
        BaseConfiguration config = new BaseConfiguration();
        String backend = args.length == 0 ? "memory" : args[0];
        Path directory = Files.createTempDirectory("hg-policy-graph-");
        config.setProperty("backend", backend);
        config.setProperty("rocksdb.data_path", directory.resolve("data").toString());
        config.setProperty("rocksdb.wal_path", directory.resolve("wal").toString());
        config.setProperty("serializer", backend.equals("memory") ? "text" : "binary");
        config.setProperty("store", "policy_graph");
        config.setProperty("query.ignore_invalid_data", false);
        HugeGraph graph = HugeFactory.open(new HugeConfig(config));
        try {
            graph.initBackend();
            // Match GraphManager startup: restore task metadata before accepting script workers.
            graph.serverStarted(null);
            // Initialize the deployment engine before accepting script workers.
            new GremlinGroovyScriptEngine().eval("1 + 1");
            Assert.assertEquals(ScriptSecurityMode.POLICY, ScriptPolicyRuntime.mode());
            Assert.assertNull(System.getSecurityManager());
            PolicyScriptEngines.initializeServer();
            runOnWorker(() -> {
                HugeException denied = Assert.assertThrows(HugeException.class, () -> GraphManager.prepareSchema(graph,
                        "schema.propertyKey('discarded').asText().create(); Thread.sleep(1)"));
                Assert.assertTrue(denied.getMessage(), denied.getMessage().contains("SCRIPT_COMPILE_DENIED"));
                Assert.assertTrue(graph.schema().getPropertyKeys().stream()
                                       .noneMatch(key -> "discarded".equals(key.name())));
                GraphManager.prepareSchema(graph,
                        "schema.propertyKey('name').asText().ifNotExist().create(); " +
                        "schema.vertexLabel('person').properties('name').useCustomizeStringId().ifNotExist().create()");
                graph.tx().commit();
                return null;
            });
            try (HugeScriptTraversal<?, ?> traversal = new HugeScriptTraversal<>(graph.traversal(),
                    "gremlin-groovy", "g.addV('person').property(T.id, 'v1').property('name', 'alice')",
                    Map.of(), Map.of())) {
                Assert.assertTrue(traversal.hasNext());
                traversal.next();
            }
            graph.tx().commit();
            try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
                Assert.assertEquals(1L, engine.eval("g.V().count().next()",
                        new SimpleBindings(Map.of("g", graph.traversal()))));
                SimpleBindings results = new SimpleBindings(Map.of("g", graph.traversal()));
                Assert.assertNotNull(engine.eval("g.V().path().next()", results));
                Assert.assertNotNull(engine.eval("g.V().properties('name').next()", results));
                Assert.assertNotNull(engine.eval("g.V().id().next()", results));
                Assert.assertNotNull(engine.eval("g.V().profile().next()", results));
                if (backend.equals("rocksdb")) {
                    graph.schema().indexLabel("personByName").onV("person").by("name").search().create();
                    graph.tx().commit();
                    Assert.assertEquals(1L, engine.eval(
                            "g.V().hasLabel('person').has('name', Text.contains('alice')).count().next()", results));
                }
                ScriptException deniedTextMethod = Assert.assertThrows(ScriptException.class,
                        () -> engine.compile("Text.uuid('00000000-0000-0000-0000-000000000000')", results));
                Assert.assertTrue(deniedTextMethod.getMessage().contains("SCRIPT_METHOD_DENIED"));
                Object explanation = graph.traversal().V().explain();
                Assert.assertSame(explanation, PolicyScriptEngines.prepareResult(explanation,
                        ScriptExecutionBudget.deadline()));
                Assert.assertEquals(true, engine.eval(
                        "graph.schema().propertyKey('policy_extra').asText().ifNotExist().create(); true",
                        new SimpleBindings(Map.of("graph", graph))));
                Assert.assertThrows(ScriptException.class, () -> engine.eval("graph.schema()",
                        new SimpleBindings(Map.of("graph", graph))));
                SimpleBindings schemaBindings = new SimpleBindings(Map.of("graph", graph));
                Assert.assertEquals(true, engine.eval(
                        "def schema = graph.schema(); " +
                        "schema.propertyKey('export_total').asLong().calcSum().create(); " +
                        "schema.edgeLabel('export_link').asGeneral().link('person', 'person').create(); " +
                        "schema.indexLabel('export_index').onV('person').by('name')" +
                        ".secondary().rebuild(false).create(); true", schemaBindings));
                Assert.assertTrue(graph.schema().getEdgeLabel("export_link").general());
                for (String source : List.of("graph.schema().vertexLabel('boundary')",
                        "[builder: graph.schema().vertexLabel('boundary')]",
                        "graph.schema().vertexLabel('boundary').userdata('payload', graph); 1",
                        "graph.schema().vertexLabel('boundary').userdata([payload: graph]); 1",
                        "graph.schema().vertexLabel('boundary').userdata('payload', { 1 }); 1",
                        "graph.schema().vertexLabel('boundary').userdata('payload', \"${ -> 1}\"); 1",
                        "def out=[:]; out[graph.schema().vertexLabel('boundary').userdata('payload', graph)] = 1; 1",
                        "[graph.schema().vertexLabel('boundary').userdata('payload', graph)][0] = 1; 1",
                        "graph.schema().vertexLabel('boundary').userdata('payload', graph).ttl = 1L; 1")) {
                    Assert.assertThrows(source, ScriptException.class, () -> engine.eval(source, schemaBindings));
                }
                Assert.assertEquals(true, engine.eval(
                        "Map<String, Object> data = [value: 1]; " +
                        "def builder = graph.schema().vertexLabel('data_boundary').userdata('payload', data); " +
                        "data.put('unsafe', { 1 }); builder.create(); true", schemaBindings));
                Assert.assertEquals(Map.of("value", 1),
                        graph.schema().getVertexLabel("data_boundary").userdata().get("payload"));
                Assert.assertNotNull(engine.eval("graph.schema().vertexLabel('data_result').userdata(" +
                        "[payload: [value: 2]]).create()", schemaBindings));
            }
            TestJob job = new TestJob(graph,
                    "g.addV('person').property(T.id, 'rollback').property('name', 'bob').iterate(); " +
                    "int x = 0; 1 / x");
            Assert.assertThrows(Exception.class, job::execute);
            Assert.assertFalse(graph.vertices("rollback").hasNext());
            TestJob iteratorJob = new TestJob(graph,
                    "g.addV('person').property(T.id, 'iterator-rollback').property('name', 'bob').iterate(); " +
                    "[g].iterator()");
            Exception deniedResult = Assert.assertThrows(Exception.class, iteratorJob::execute);
            Assert.assertTrue(deniedResult.toString(), deniedResult.toString().contains("SCRIPT_RESULT_DENIED"));
            Assert.assertFalse(graph.vertices("iterator-rollback").hasNext());
            int resultIndex = 0;
            for (String result : List.of(
                    "g.inject(1).map { g }.map { it }.next()",
                    "[g.inject(1).map { g }.map { it }.next()]",
                    "g.inject(1).map { g }.map { it }",
                    "[g.inject(1).map { g }.map { it }.next()].iterator()")) {
                String id = "traverser-rollback-" + resultIndex++;
                TestJob traverserJob = new TestJob(graph,
                        "g.addV('person').property(T.id, '" + id + "').property('name', 'bob').iterate(); " + result);
                Exception error = Assert.assertThrows(Exception.class, traverserJob::execute);
                Throwable cause = error;
                while (cause.getCause() != null) {
                    cause = cause.getCause();
                }
                Assert.assertTrue(error.toString(), cause.getMessage().contains("SCRIPT_RESULT_DENIED"));
                assertVertexVisible(graph, id, false);
            }
            Assert.assertEquals(List.of(1, 2, 3),
                                new TestJob(graph, "[1, 2, 3].iterator()").execute());
            new TestJob(graph,
                    "g.addV('person').property(T.id, 'committed').property('name', 'bob').iterate(); " +
                    "gremlinJob.progress()").execute();
            Assert.assertTrue(graph.vertices("committed").hasNext());
            graph.tx().rollback();

            HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
            try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
                String source = "g.V().count().next()";
                SimpleBindings bindings = new SimpleBindings(Map.of("g", proxy.traversal()));
                TaskManager.setContext(new HugeAuthenticator.User("admin", RolePermission.admin()).toJson());
                Assert.assertEquals(2L, engine.eval(source, bindings));
                TaskManager.setContext(new HugeAuthenticator.User("denied", RolePermission.none()).toJson());
                Assert.assertThrows(ScriptException.class, () -> engine.eval(source, bindings));
                Assert.assertThrows("Pure data traversals still require GREMLIN EXECUTE", ScriptException.class,
                        () -> engine.eval("g.inject(1).next()", bindings));
                TaskManager.setContext(new HugeAuthenticator.User("admin", RolePermission.admin()).toJson());
                Assert.assertEquals(2L, engine.eval(source, bindings));
                Assert.assertEquals(0L, engine.compilationCount());
                Assert.assertEquals(2L, (long) engine.metrics().get("gremlinParseMisses"));

                RolePermission reader = RolePermission.role("DEFAULT", "policy_graph", HugePermission.READ);
                TaskManager.setContext(new HugeAuthenticator.User("data_reader", reader).toJson());
                Assert.assertThrows(ScriptException.class, () -> engine.eval(source, bindings));
                // Changing the requesting user must not reuse the previous traversal's permissions.
                RolePermission readOnly = RolePermission.fromJson("""
                        {"roles":{"DEFAULT":{"policy_graph":{
                          "READ":{"ALL":[{"type":"ALL"}]},
                          "EXECUTE":{"ALL":[{"type":"ALL"}]}
                        }}}}
                        """);
                TaskManager.setContext(new HugeAuthenticator.User("reader", readOnly).toJson());
                Assert.assertEquals(2L, engine.eval(source, bindings));
                Assert.assertThrows(ScriptException.class, () -> engine.eval(
                        "g.addV('person').property(T.id, 'denied').property('name','denied').iterate()", bindings));
                TaskManager.setContext(new HugeAuthenticator.User("admin", RolePermission.admin()).toJson());
                Assert.assertEquals(2L, engine.eval(source, bindings));
                SimpleBindings management = new SimpleBindings(Map.of("graph", proxy));
                ScriptException denied = Assert.assertThrows(ScriptException.class,
                        () -> engine.compile("graph.authManager(); 1", management));
                Assert.assertTrue(denied.getMessage(), denied.getMessage().contains("SCRIPT_METHOD_DENIED"));
            } finally {
                TaskManager.resetContext();
                HugeGraphAuthProxy.resetContext();
            }
            runOnTaskWorker(graph, "g.V().count().next()");
            AtomicReference<Throwable> denied = new AtomicReference<>();
            Thread worker = new Thread(() -> {
                try {
                    new TestJob(graph, "System.exit(0)").execute();
                } catch (Throwable error) {
                    denied.set(error);
                }
            }, "task-worker-policy-deny");
            worker.setDaemon(true);
            worker.start();
            worker.join(TimeUnit.SECONDS.toMillis(30));
            Assert.assertFalse(worker.isAlive());
            Assert.assertNotNull(denied.get());
            verifyDynamicGraphDrop(graph);
            verifyAuthenticatedStartup(directory);
            System.out.println("GRAPH_POLICY_VERIFIED " +
                               ScriptPolicyRuntime.mode().configValue() +
                               " manager=" + (System.getSecurityManager() == null ?
                                              "none" : "installed"));
        } finally {
            PolicyScriptEngines.close();
            graph.close();
            HugeFactory.shutdown(10L);
            FileUtils.deleteDirectory(directory.toFile());
        }
    }

    private static void runOnTaskWorker(HugeGraph graph, String source) throws Exception {
        runOnWorker(() -> new TestJob(graph, source).execute());
    }

    private static void runOnWorker(Callable<?> action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                action.call();
            } catch (Throwable error) {
                failure.set(error);
            }
        }, "task-worker-policy-graph");
        worker.setDaemon(true);
        worker.start();
        worker.join(TimeUnit.SECONDS.toMillis(30));
        Assert.assertFalse(worker.isAlive());
        if (failure.get() != null) {
            throw new AssertionError("Task worker failed", failure.get());
        }
    }

    private static void verifyAuthenticatedStartup(Path directory) throws Exception {
        Path configs = Files.createDirectory(directory.resolve("authenticated-graphs"));
        Path graphConfig = Files.writeString(configs.resolve("auth_start.properties"), """
                gremlin.graph=org.apache.hugegraph.HugeFactory
                backend=memory
                serializer=text
                store=auth_start
                """);
        Path tokens = Files.writeString(directory.resolve("tokens.properties"),
                "graphs=" + configs + "\nauth.graph_store=auth_start\n");
        Path gremlin = Files.writeString(directory.resolve("authenticated-gremlin.yaml"), """
                host: 127.0.0.1
                port: 0
                gremlinPool: 1
                threadPoolBoss: 1
                threadPoolWorker: 1
                channelizer: org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer
                graphs: { auth_start: '%s' }
                scriptEngines: { gremlin-groovy: {} }
                authentication:
                  authenticator: org.apache.hugegraph.auth.StandardAuthenticator
                  config: { tokens: '%s' }
                """.formatted(graphConfig, tokens));
        EventHub hub = new EventHub("script-policy-auth-startup");
        GremlinServer server = HugeGremlinServer.prepare(gremlin.toString(), null, hub);
        HugeGraph original = HugeFactory.open(graphConfig.toString());
        BaseConfiguration dynamicConfig = new BaseConfiguration();
        dynamicConfig.setProperty("backend", "memory");
        dynamicConfig.setProperty("serializer", "text");
        dynamicConfig.setProperty("store", "auth_dynamic");
        try (HugeGraph dynamic = HugeFactory.open(dynamicConfig)) {
            dynamic.initBackend();
            dynamic.serverStarted(null);
            var manager = server.getServerGremlinExecutor().getGraphManager();
            Graph configured = manager.getGraph("auth_start");
            Assert.assertTrue(configured instanceof HugeGraphAuthProxy);
            Assert.assertSame(configured, manager.getTraversalSource("__g_auth_start").getGraph());
            hub.notify(Events.GRAPH_CREATE, dynamic).get(10, TimeUnit.SECONDS);
            String name = dynamic.spaceGraphName();
            Graph added = manager.getGraph(name);
            Assert.assertTrue(added instanceof HugeGraphAuthProxy);
            Assert.assertSame(added, manager.getTraversalSource("__g_" + name).getGraph());
            HugeGremlinServer.startPrepared(server);
            if (dynamic.tx().isOpen()) {
                dynamic.tx().close();
            }
            hub.notify(Events.GRAPH_DROP, dynamic).get(10, TimeUnit.SECONDS);
            Assert.assertNull(manager.getGraph(name));
            Assert.assertTrue("Removed graph should close", dynamic.closed());
        } finally {
            if (original.tx().isOpen()) {
                original.tx().close();
            }
            HugeGraphAuthProxy.resetContext();
            server.stop().get(20, TimeUnit.SECONDS);
            Assert.assertTrue("Configured graph should close on server shutdown", original.closed());
        }
    }

    private static void verifyDynamicGraphDrop(HugeGraph graph) throws Exception {
        int port;
        try (ServerSocket reservation = new ServerSocket(0)) {
            port = reservation.getLocalPort();
        }
        Settings settings = new Settings();
        settings.host = "127.0.0.1";
        settings.port = port;
        settings.gremlinPool = 1;
        settings.threadPoolWorker = 1;
        settings.threadPoolBoss = 1;
        settings.channelizer = "org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer";
        settings.scriptEngines.clear();
        settings.scriptEngines.put("gremlin-groovy", new Settings.ScriptEngineSettings());
        EventHub hub = new EventHub("script-policy-graph-lifecycle");
        ContextGremlinServer server = new ContextGremlinServer(settings, hub);
        try {
            String name = graph.spaceGraphName();
            server.getServerGremlinExecutor().getGraphManager().putGraph(name, graph);
            server.injectTraversalSource();
            PolicyGremlinScriptEngineManager policies =
                    Whitebox.getInternalState(server, "policyManager");
            Assert.assertSame(graph, policies.get(name));
            Assert.assertNotNull(policies.get("__g_" + name));
            server.injectAuthGraph();
            Graph registered = server.getServerGremlinExecutor().getGraphManager().getGraph(name);
            Assert.assertTrue(registered instanceof HugeGraphAuthProxy);
            Assert.assertSame(registered, policies.get(name));
            Path extraDir = Files.createTempDirectory("hg-policy-graph-extra-");
            HugeGraph extra = null;
            try {
                BaseConfiguration extraConfig = new BaseConfiguration();
                extraConfig.setProperty("backend", "memory");
                extraConfig.setProperty("serializer", "text");
                extraConfig.setProperty("store", "policy_graph_dynamic");
                extra = HugeFactory.open(new HugeConfig(extraConfig));
                extra.initBackend();
                extra.serverStarted(null);
                String extraName = extra.spaceGraphName();
                hub.notify(Events.GRAPH_CREATE, extra).get(10, TimeUnit.SECONDS);
                Object bound = policies.get(extraName);
                Assert.assertTrue(bound instanceof HugeGraphAuthProxy);
                Assert.assertSame(bound, server.getServerGremlinExecutor().getGraphManager()
                        .getGraph(extraName));
                Assert.assertNotNull(policies.get("__g_" + extraName));
                hub.notify(Events.GRAPH_DROP, extra).get(10, TimeUnit.SECONDS);
                Assert.assertNull(policies.get(extraName));
                Assert.assertNull(policies.get("__g_" + extraName));
                Assert.assertFalse(server.getServerGremlinExecutor().getGraphManager()
                        .getGraphNames().contains(extraName));
            } finally {
                if (extra != null) {
                    extra.close();
                }
                FileUtils.deleteDirectory(extraDir.toFile());
            }
            // AllowAll skips validateUser(), which normally prepares this user's audit limiter.
            // Verify the fixture's existing data under its owner before dispatching session work.
            assertVertexVisible(graph, "v1", true);
            HugeGraphAuthProxy.resetContext();
            TaskManager.resetContext();
            server.start().get(20, TimeUnit.SECONDS);
            Cluster cluster = Cluster.build("127.0.0.1").port(port).create();
            try {
                String sessionId = UUID.randomUUID().toString();
                Client session = cluster.connect(sessionId);
                RequestOptions aliases = RequestOptions.build().addAlias("g", "__g_" + name).create();
                try {
                    session.submit("g.addV('person').property(T.id, 'session-commit')" +
                                   ".property('name', 'session').iterate(); 1", aliases)
                           .all().get(10, TimeUnit.SECONDS);
                    assertVertexVisible(graph, "session-commit", false);
                    sessionTransaction(session, sessionId, "__g_" + name, GraphOp.TX_COMMIT);
                    assertVertexVisible(graph, "session-commit", true);
                    session.submit("g.addV('person').property(T.id, 'session-rollback')" +
                                   ".property('name', 'session').iterate(); 1", aliases)
                           .all().get(10, TimeUnit.SECONDS);
                    sessionTransaction(session, sessionId, "__g_" + name, GraphOp.TX_ROLLBACK);
                    assertVertexVisible(graph, "session-rollback", false);
                    session.submit("g.addV('person').property(T.id, 'session-script-commit')" +
                                   ".property('name', 'session').iterate(); 1", aliases)
                           .all().get(10, TimeUnit.SECONDS);
                    assertVertexVisible(graph, "session-script-commit", false);
                    session.submit("g.tx().commit()").all().get(10, TimeUnit.SECONDS);
                    assertVertexVisible(graph, "session-script-commit", true);
                    session.submit("g.addV('person').property(T.id, 'session-script-rollback')" +
                                   ".property('name', 'session').iterate(); 1", aliases)
                           .all().get(10, TimeUnit.SECONDS);
                    session.submit("g.tx().rollback(); 1").all().get(10, TimeUnit.SECONDS);
                    assertVertexVisible(graph, "session-script-rollback", false);
                    Assert.assertThrows(ExecutionException.class,
                            () -> session.submit("g.tx()").all().get(10, TimeUnit.SECONDS));
                    Assert.assertThrows(ExecutionException.class,
                            () -> session.submit("savedTx = g.tx(); 1").all().get(10, TimeUnit.SECONDS));
                    hub.notify(Events.GRAPH_DROP, graph).get(10, TimeUnit.SECONDS);
                    Assert.assertFalse(server.getServerGremlinExecutor().getGraphManager()
                            .getGraphNames().contains(name));
                    ExecutionException removed = Assert.assertThrows(ExecutionException.class,
                            () -> session.submit("g.V().count().next()").all().get(10, TimeUnit.SECONDS));
                    Assert.assertTrue(removed.getCause().getMessage(),
                                      removed.getCause().getMessage().contains("SCRIPT_SESSION_ALIAS_UNAVAILABLE"));
                } finally {
                    session.close();
                }
            } finally {
                cluster.close();
            }
        } finally {
            server.stop().get(20, TimeUnit.SECONDS);
        }
    }

    private static void assertVertexVisible(HugeGraph graph, String id, boolean visible) {
        HugeGraphAuthProxy.resetContext();
        AuthContext.setContext(HugeAuthenticator.User.ANONYMOUS.toJson());
        try {
            graph.tx().rollback();
            java.util.Iterator<?> vertices = graph.vertices(id);
            try {
                Assert.assertEquals(id, visible, vertices.hasNext());
            } finally {
                org.apache.tinkerpop.gremlin.structure.util.CloseableIterator.closeIterator(vertices);
            }
        } finally {
            try {
                graph.tx().rollback();
            } finally {
                HugeGraphAuthProxy.resetContext();
            }
        }
    }

    private static void sessionTransaction(Client session, String id, String alias, GraphOp operation)
            throws Exception {
        RequestMessage request = RequestMessage.build("bytecode").processor("session")
                .addArg("session", id).addArg("gremlin", operation.getBytecode())
                .addArg("aliases", Map.of("g", alias)).create();
        session.submitAsync(request).get(10, TimeUnit.SECONDS).all().get(10, TimeUnit.SECONDS);
    }

    private static final class TestJob extends GremlinJob {
        TestJob(HugeGraph graph, String source) {
            HugeTask<Object> task = new HugeTask<>(IdGenerator.of(1L), null, this);
            task.input(JsonUtil.toJson(Map.of("gremlin", source, "bindings", Map.of(),
                                             "language", "gremlin-groovy", "aliases", Map.of())));
            this.graph(graph);
            this.task(task);
        }
    }
}
