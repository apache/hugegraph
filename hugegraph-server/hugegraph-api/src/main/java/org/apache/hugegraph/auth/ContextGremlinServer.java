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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.auth.HugeGraphAuthProxy.Context;
import org.apache.hugegraph.auth.HugeGraphAuthProxy.ContextThreadPoolExecutor;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.event.EventHub;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.security.script.PolicyScriptEngines;
import org.apache.hugegraph.security.script.ScriptExecutionBudget;
import org.apache.hugegraph.security.script.ScriptPolicyMonitor;
import org.apache.hugegraph.security.script.ScriptPolicyRuntime;
import org.apache.hugegraph.server.HugeGraphWsAndHttpChannelizer;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.Events;
import org.apache.hugegraph.util.Log;
import org.apache.tinkerpop.gremlin.groovy.engine.GremlinExecutor;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.GraphManager;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.auth.AllowAllAuthenticator;
import org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer;
import org.apache.tinkerpop.gremlin.server.util.ServerGremlinExecutor;
import org.apache.tinkerpop.gremlin.server.util.ThreadFactoryUtil;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.slf4j.Logger;

/**
 * GremlinServer with custom ServerGremlinExecutor, which can pass Context
 */
public class ContextGremlinServer extends GremlinServer {

    private static final Logger LOG = Log.logger(ContextGremlinServer.class);

    private static final String G_PREFIX = "__g_";

    private final EventHub eventHub;
    private PolicyGremlinScriptEngineManager policyManager;
    private boolean authGraphs;
    private final Settings policySettings;

    static {
        HugeGraphAuthProxy.setContext(Context.admin());
    }

    public ContextGremlinServer(final Settings settings, EventHub eventHub) {
        /*
         * pass custom Executor https://github.com/apache/tinkerpop/pull/813
         */
        super(policySettings(settings), newGremlinExecutorService(settings));
        if (ScriptPolicyRuntime.enabled()) {
            GremlinExecutor executor = this.getServerGremlinExecutor().getGremlinExecutor();
            try {
                this.policyManager = new PolicyGremlinScriptEngineManager(
                        executor.getScriptEngineManager().getBindings());
                Whitebox.setInternalState(executor, "gremlinScriptEngineManager", this.policyManager);
            } catch (Exception e) {
                super.stop().join();
                throw new HugeException("Failed to initialize script policy", e);
            }
            LOG.info("Script security mode={}, policy={}, securityManager={}",
                     ScriptPolicyRuntime.mode().configValue(),
                     ScriptPolicyMonitor.VERSION,
                     System.getSecurityManager() == null ? "none" :
                     System.getSecurityManager().getClass().getName());
        }
        this.policySettings = settings;
        this.authGraphs = this.policyManager != null && requiresAuthGraph(settings);
        this.eventHub = eventHub;
        this.listenChanges();
    }

    static Settings configureChannelizer(Settings settings) {
        if (WsAndHttpChannelizer.class.getName().equals(settings.channelizer)) {
            settings.channelizer = HugeGraphWsAndHttpChannelizer.class.getName();
        }
        return settings;
    }

    private void listenChanges() {
        this.eventHub.listen(Events.GRAPH_CREATE, event -> {
            LOG.debug("GremlinServer accepts event '{}'", event.name());
            event.checkArgs(HugeGraph.class);
            HugeGraph graph = (HugeGraph) event.args()[0];
            this.injectGraph(graph);
            return null;
        });
        this.eventHub.listen(Events.GRAPH_DROP, event -> {
            LOG.debug("GremlinServer accepts event '{}'", event.name());
            event.checkArgs(HugeGraph.class);
            HugeGraph graph = (HugeGraph) event.args()[0];
            this.removeGraph(graph);
            return null;
        });
    }

    private void unlistenChanges() {
        if (this.eventHub == null) {
            return;
        }
        this.eventHub.unlisten(Events.GRAPH_CREATE);
        this.eventHub.unlisten(Events.GRAPH_DROP);
    }

    @Override
    public synchronized CompletableFuture<ServerGremlinExecutor> start() throws Exception {
        if (this.policyManager != null) {
            GraphManager graphs = this.getServerGremlinExecutor().getGraphManager();
            try {
                graphs.getAsBindings().values().forEach(value -> validatePolicyBinding(value, this.policySettings));
            } catch (RuntimeException failure) {
                try {
                    this.stop().join();
                } catch (RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw failure;
            }
        }
        return super.start();
    }

    /** Host graphs must preserve the deployment's authorization boundary. */
    public static void validatePolicyBinding(Object value, Settings settings) {
        if (!requiresAuthGraph(settings)) {
            return;
        }
        if (value instanceof TraversalSource &&
            value.getClass() != HugeGraphAuthProxy.GraphTraversalSourceProxy.class) {
            throw new IllegalArgumentException("SCRIPT_AUTH_GRAPH_BINDING_DENIED");
        }
        Object graph = value instanceof TraversalSource ? ((TraversalSource) value).getGraph() : value;
        if ((value instanceof Graph || value instanceof TraversalSource) && !(graph instanceof HugeGraphAuthProxy)) {
            throw new IllegalArgumentException("SCRIPT_AUTH_GRAPH_BINDING_DENIED");
        }
    }

    static boolean requiresAuthGraph(Settings settings) {
        return !AllowAllAuthenticator.class.getName().equals(settings.authentication.authenticator);
    }

    @Override
    public synchronized CompletableFuture<Void> stop() {
        // TinkerPop creates a shutdown thread that inherits the caller's graph context.
        boolean authorizedGraphs = this.policyManager != null && this.authGraphs;
        Context previous = authorizedGraphs ? HugeGraphAuthProxy.setContext(Context.admin()) : null;
        try {
            return super.stop().whenComplete((value, error) -> {
                if (this.policyManager != null) {
                    this.policyManager.close();
                }
                PolicyScriptEngines.close();
            });
        } finally {
            if (authorizedGraphs) {
                HugeGraphAuthProxy.setContext(previous);
            }
            this.unlistenChanges();
        }
    }

    public synchronized void injectAuthGraph() {
        this.authGraphs = true;
        GraphManager manager = this.getServerGremlinExecutor()
                                   .getGraphManager();
        for (String name : manager.getGraphNames()) {
            Graph graph = manager.getGraph(name);
            graph = this.authorizedGraph(graph);
            manager.putGraph(name, graph);
            if (this.policyManager != null) {
                GraphTraversalSource g = graph.traversal();
                manager.putTraversalSource(G_PREFIX + name, g);
                this.bindPolicyGraph(name, graph, g);
            }
        }
    }

    public synchronized void injectTraversalSource() {
        GraphManager manager = this.getServerGremlinExecutor()
                                   .getGraphManager();
        for (String graph : manager.getGraphNames()) {
            String gName = G_PREFIX + graph;
            if (manager.getTraversalSource(gName) != null) {
                throw new HugeException(
                        "Found existing name '%s' in global bindings, " +
                        "it may lead to gremlin query error.", gName);
            }
            Graph original = manager.getGraph(graph);
            Graph registered = this.authorizedGraph(original);
            GraphTraversalSource g = registered.traversal();
            if (registered != original) {
                manager.putGraph(graph, registered);
            }
            // Add a traversal source for each configured graph.
            manager.putTraversalSource(gName, g);
            this.bindPolicyGraph(graph, registered, g);
        }
    }

    private Graph authorizedGraph(Graph graph) {
        if (this.authGraphs && graph instanceof HugeGraph && !(graph instanceof HugeGraphAuthProxy)) {
            return new HugeGraphAuthProxy((HugeGraph) graph);
        }
        return graph;
    }

    private synchronized void injectGraph(HugeGraph graph) {
        String name = graph.spaceGraphName();
        GraphManager manager = this.getServerGremlinExecutor()
                                   .getGraphManager();
        GremlinExecutor executor = this.getServerGremlinExecutor()
                                       .getGremlinExecutor();

        Graph registered = graph;
        if (this.policyManager != null) {
            Graph existing = manager.getGraph(name);
            registered = sameOriginGraph(existing, graph) ? existing : this.authorizedGraph(graph);
            validatePolicyBinding(registered, this.policySettings);
        }
        manager.putGraph(name, registered);

        GraphTraversalSource g = manager.getGraph(name).traversal();
        manager.putTraversalSource(G_PREFIX + name, g);

        Whitebox.invoke(executor, "globalBindings",
                        new Class<?>[]{String.class, Object.class},
                        "put", name, registered);
        this.bindPolicyGraph(name, registered, g);
    }

    private synchronized void removeGraph(HugeGraph graph) {
        String name = graph.spaceGraphName();
        GraphManager manager = this.getServerGremlinExecutor()
                                   .getGraphManager();
        GremlinExecutor executor = this.getServerGremlinExecutor()
                                       .getGremlinExecutor();
        try {
            Graph registered = manager.getGraph(name);
            if (registered != graph && !sameOriginGraph(registered, graph)) {
                return;
            }
            if (manager.getTraversalSource(G_PREFIX + name) != null) {
                manager.removeTraversalSource(G_PREFIX + name);
            }
            Whitebox.invoke(executor, "globalBindings",
                            new Class<?>[]{Object.class},
                            "remove", name);
            this.unbindPolicyGraph(name);
            if (registered != null) {
                // GraphManager also closes the graph on this trusted lifecycle event.
                boolean authorizeClose = this.policyManager != null && registered instanceof HugeGraphAuthProxy;
                Context previous = authorizeClose ? HugeGraphAuthProxy.setContext(Context.admin()) : null;
                try {
                    manager.removeGraph(name);
                } finally {
                    if (authorizeClose) {
                        HugeGraphAuthProxy.setContext(previous);
                    }
                }
            }
        } catch (Exception e) {
            throw new HugeException("Failed to remove graph '%s' from " +
                                    "gremlin server context", e, name);
        }
    }

    private void bindPolicyGraph(String name, Graph graph, GraphTraversalSource g) {
        if (this.policyManager == null) {
            return;
        }
        this.policyManager.put(name, graph);
        this.policyManager.put(G_PREFIX + name, g);
    }

    private void unbindPolicyGraph(String name) {
        if (this.policyManager == null) {
            return;
        }
        this.policyManager.getBindings().remove(name);
        this.policyManager.getBindings().remove(G_PREFIX + name);
    }

    private static boolean sameOriginGraph(Graph registered, HugeGraph graph) {
        return registered instanceof HugeGraphAuthProxy &&
               ((HugeGraphAuthProxy) registered).originGraph() == graph;
    }

    private static Settings policySettings(Settings settings) {
        if (!ScriptPolicyRuntime.enabled()) {
            return configureChannelizer(settings);
        }
        ScriptPolicyRuntime.validateSecurityManager();
        validatePolicySerializers(settings);
        if (!"org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer".equals(settings.channelizer)) {
            throw new IllegalArgumentException("Script policy requires WsAndHttpChannelizer");
        }
        if (!settings.scriptEngines.keySet().equals(Set.of("gremlin-groovy"))) {
            throw new IllegalArgumentException("Script policy requires only gremlin-groovy");
        }
        PolicyScriptEngines.initializeServer();
        settings.channelizer = PolicyWsAndHttpChannelizer.class.getName();
        settings.evaluationTimeout = policyEvaluationTimeout(settings.evaluationTimeout);
        return settings;
    }

    static long policyEvaluationTimeout(long configured) {
        long limit = ScriptExecutionBudget.TIMEOUT_MILLIS;
        if (configured <= 0 || configured > limit) {
            LOG.warn("Gremlin policy clamped synchronous evaluationTimeout from {} ms to {} ms", configured, limit);
            return limit;
        }
        return configured;
    }

    private static void validatePolicySerializers(Settings settings) {
        Set<String> serializers = Set.of(
                "org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1",
                "org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV1",
                "org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV2",
                "org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV3",
                "org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV2",
                "org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV3");
        Set<String> registries = Set.of("org.apache.hugegraph.io.HugeGraphIoRegistry",
                                      "org.apache.hugegraph.io.HugeGraphSONV1MessageIoRegistry");
        if (settings.serializers == null) {
            return;
        }
        for (Settings.SerializerSettings serializer : settings.serializers) {
            if (!serializers.contains(serializer.className)) {
                throw new IllegalArgumentException("SCRIPT_SERIALIZER_CONFIG_DENIED");
            }
            Map<String, Object> config = serializer.config;
            if (config == null) {
                continue;
            }
            Object builder = config.get("builder");
            if (builder != null && !Set.of("org.apache.hugegraph.io.HugeGraphTypeSerializerRegistryBuilder",
                    "org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry$Builder")
                    .contains(builder)) {
                throw new IllegalArgumentException("SCRIPT_SERIALIZER_CONFIG_DENIED");
            }
            for (String option : new String[]{"ioRegistries", "custom"}) {
                Object values = config.get(option);
                if (values != null && (!(values instanceof List) ||
                    ((List<?>) values).stream().anyMatch(value -> !option.equals("ioRegistries") ||
                                                                  !registries.contains(value)))) {
                    throw new IllegalArgumentException("SCRIPT_SERIALIZER_CONFIG_DENIED");
                }
            }
        }
    }

    static ExecutorService newGremlinExecutorService(Settings settings) {
        if (settings.gremlinPool == 0) {
            settings.gremlinPool = CoreOptions.CPUS;
        }
        int size = settings.gremlinPool;
        ThreadFactory factory = ThreadFactoryUtil.create("exec-%d");
        return new ContextThreadPoolExecutor(size, size, factory);
    }
}
