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

import java.util.Map;

import org.apache.hugegraph.auth.HugeAuthenticator.RolePerm;
import org.apache.hugegraph.auth.HugeAuthenticator.User;
import org.apache.hugegraph.security.script.ScriptBindings;
import org.apache.hugegraph.security.script.ScriptBytecodePolicy;
import org.apache.hugegraph.security.script.ScriptExecutionBudget;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.GraphOp;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalSource;
import org.apache.tinkerpop.gremlin.server.GraphManager;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.auth.AuthenticatedUser;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import jakarta.ws.rs.ForbiddenException;

public final class ScriptRequestGuard extends ChannelInboundHandlerAdapter {

    public static final String ACCESS_DENIED = "Permission denied for Gremlin execution";

    private final long timeout;
    private final GraphManager graphs;
    private final Settings settings;

    public ScriptRequestGuard(long timeout) {
        this(timeout, null, null);
    }

    public ScriptRequestGuard(long timeout, GraphManager graphs, Settings settings) {
        this.graphs = graphs;
        this.settings = settings;
        this.timeout = timeout > 0 ? Math.min(timeout, ScriptExecutionBudget.TIMEOUT_MILLIS) :
                       ScriptExecutionBudget.TIMEOUT_MILLIS;
    }

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) throws Exception {
        if (!(message instanceof RequestMessage)) {
            context.fireChannelRead(message);
            return;
        }
        RequestMessage request = (RequestMessage) message;
        try {
            RequestMessage checked = this.validate(request);
            if (Tokens.OPS_EVAL.equals(request.getOp()) || Tokens.OPS_BYTECODE.equals(request.getOp())) {
                this.authorize(checked, context.channel().attr(StateKey.AUTHENTICATED_USER).get());
            }
            context.fireChannelRead(checked);
        } catch (ForbiddenException denied) {
            context.writeAndFlush(ResponseMessage.build(request).code(ResponseStatusCode.FORBIDDEN)
                                                 .statusMessage(ACCESS_DENIED).create());
        } catch (IllegalArgumentException error) {
            context.writeAndFlush(ResponseMessage.build(request)
                    .code(ResponseStatusCode.REQUEST_ERROR_INVALID_REQUEST_ARGUMENTS)
                    .statusMessage(error.getMessage()).create());
        }
    }

    /**
     * Require an execution grant even for expressions that never create a traversal.
     * Resolve the actual server bindings on each request. Traversal and element
     * permissions are still enforced when the script uses a graph.
     */
    public void authorize(RequestMessage request, AuthenticatedUser principal) {
        if (this.settings == null || !ContextGremlinServer.requiresAuthGraph(this.settings)) {
            return;
        }
        if (!(principal instanceof User user) || HugeAuthenticator.USER_ANONY.equals(user.username())) {
            throw denied();
        }
        if (RolePermission.isAdmin(user.role())) {
            return;
        }
        Object aliases = request.getArgs().get(Tokens.ARGS_ALIASES);
        if (aliases instanceof Map<?, ?> targets && !targets.isEmpty()) {
            for (Object target : targets.values()) {
                if (!(target instanceof String name)) {
                    throw denied();
                }
                this.authorizeBinding(user, name);
            }
            return;
        }
        // Without aliases a script can use the server's global graph names.
        // Do not pick an arbitrary graph as its permission scope.
        var names = this.graphs.getGraphNames();
        if (names.isEmpty()) {
            throw denied();
        }
        for (String name : names) {
            this.authorizeBinding(user, name);
        }
    }

    private void authorizeBinding(User user, String name) {
        Object graph = this.graphs.getGraph(name);
        if (graph == null) {
            TraversalSource source = this.graphs.getTraversalSource(name);
            graph = source == null ? null : source.getGraph();
        }
        if (!(graph instanceof HugeGraphAuthProxy proxy)) {
            throw denied();
        }
        requireExecute(user, proxy.graphSpace(), proxy.originGraph().name());
    }

    public static void requireExecute(User user, String space, String graph) {
        ResourceObject<?> resource = ResourceObject.of(space, graph, ResourceType.GREMLIN,
                                                       HugeResource.NameObject.ANY);
        if (!RolePerm.canExecute(user, resource)) {
            throw denied();
        }
    }

    private static ForbiddenException denied() {
        return new ForbiddenException(ACCESS_DENIED);
    }

    /** Apply the same contract to the listener and in-process REST requests. */
    public RequestMessage validateHttp(RequestMessage decoded) {
        if ("session".equals(decoded.getProcessor())) {
            throw new IllegalArgumentException("SCRIPT_HTTP_SESSION_UNSUPPORTED");
        }
        // The HTTP endpoint evaluates Gremlin directly, without OpProcessor routing.
        RequestMessage checked = this.validate(decoded, false);
        rejectTimeoutOverride(decoded, checked);
        return checked;
    }

    public static String httpError(Exception error) {
        String message = error.getMessage();
        return error instanceof IllegalArgumentException && message != null &&
               message.startsWith("SCRIPT_") ? message : "SCRIPT_REQUEST_DENIED";
    }

    private static void rejectTimeoutOverride(RequestMessage decoded,
                                              RequestMessage checked) {
        Object timeout = decoded.getArgs().get(Tokens.ARGS_EVAL_TIMEOUT);
        if (timeout == null) {
            return;
        }
        Object limited = checked.getArgs().get(Tokens.ARGS_EVAL_TIMEOUT);
        if (!(timeout instanceof Number) || !(limited instanceof Number) ||
            ((Number) timeout).longValue() <= 0 ||
            ((Number) timeout).longValue() > ((Number) limited).longValue()) {
            throw new IllegalArgumentException("SCRIPT_TIMEOUT_OVERRIDE_DENIED");
        }
    }

    RequestMessage validate(RequestMessage request) {
        return this.validate(request, "cypher".equals(request.getProcessor()));
    }

    private RequestMessage validate(RequestMessage request, boolean cypher) {
        boolean session = "session".equals(request.getProcessor());
        if (!request.getProcessor().isEmpty() && !"traversal".equals(request.getProcessor()) &&
            !"cypher".equals(request.getProcessor()) && !session) {
            throw new IllegalArgumentException("SCRIPT_SESSION_OR_PROCESSOR_DENIED");
        }
        if (session) {
            Object id = request.getArgs().get(Tokens.ARGS_SESSION);
            if (!(id instanceof String) || ((String) id).isEmpty() || ((String) id).length() > 256) {
                throw new IllegalArgumentException("SCRIPT_SESSION_ID_DENIED");
            }
            if (!Tokens.OPS_EVAL.equals(request.getOp()) && !Tokens.OPS_BYTECODE.equals(request.getOp()) &&
                !Tokens.OPS_CLOSE.equals(request.getOp())) {
                throw new IllegalArgumentException("SCRIPT_SESSION_OPERATION_DENIED");
            }
        }
        Object aliases = request.getArgs().get(Tokens.ARGS_ALIASES);
        if (this.graphs != null && aliases instanceof Map) {
            for (Object name : ((Map<?, ?>) aliases).values()) {
                if (name instanceof String) {
                    Object graph = this.graphs.getGraph((String) name);
                    if (graph == null) {
                        graph = this.graphs.getTraversalSource((String) name);
                    }
                    ContextGremlinServer.validatePolicyBinding(graph, this.settings);
                }
            }
        }
        Object data = request.getArgs().get(Tokens.ARGS_BINDINGS);
        if (data != null) {
            if (!(data instanceof Map)) {
                throw new IllegalArgumentException("SCRIPT_BINDING_DENIED");
            }
            if (cypher) {
                ScriptBindings.validateCypherParameters((Map<?, ?>) data);
            } else {
                ScriptBindings.validateClient((Map<?, ?>) data);
            }
        }
        Object script = request.getArgs().get(Tokens.ARGS_GREMLIN);
        if (session && ((Tokens.OPS_EVAL.equals(request.getOp()) && !(script instanceof String)) ||
                        (Tokens.OPS_BYTECODE.equals(request.getOp()) && !(script instanceof Bytecode)))) {
            throw new IllegalArgumentException("SCRIPT_SESSION_SCRIPT_FORMAT_DENIED");
        }
        if ("traversal".equals(request.getProcessor()) && !(script instanceof Bytecode)) {
            throw new IllegalArgumentException("SCRIPT_BYTECODE_FORMAT_DENIED");
        }
        if (script instanceof Bytecode) {
            if (!session || (!GraphOp.TX_COMMIT.equals((Bytecode) script) &&
                             !GraphOp.TX_ROLLBACK.equals((Bytecode) script))) {
                ScriptBytecodePolicy.validate((Bytecode) script);
            }
        }
        Object requestedTimeout = request.getArgs().get(Tokens.ARGS_EVAL_TIMEOUT);
        long limit = this.timeout;
        if (requestedTimeout instanceof Number && ((Number) requestedTimeout).longValue() > 0) {
            limit = Math.min(limit, ((Number) requestedTimeout).longValue());
        }
        return RequestMessage.from(request)
                .processor(session ? "policy-session" : request.getProcessor())
                .addArg(Tokens.ARGS_EVAL_TIMEOUT, limit).create();
    }
}
