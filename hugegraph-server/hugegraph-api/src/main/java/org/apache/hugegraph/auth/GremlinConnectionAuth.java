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

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

import org.apache.hugegraph.auth.HugeAuthenticator.User;
import org.apache.hugegraph.auth.StandardAuthenticator.TokenSaslAuthenticator;
import org.apache.hugegraph.util.Log;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.server.util.ThreadFactoryUtil;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;
import org.slf4j.Logger;

import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

/**
 * Recheck each standard SASL connection before dispatch, including session and
 * bytecode requests. Only the event loop owns the queue. A single outstanding
 * lookup preserves request order without blocking the Netty thread on storage.
 */
public final class GremlinConnectionAuth extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = Log.logger(GremlinConnectionAuth.class);

    private final Executor workers;
    private final int limit;
    private final Queue<RequestMessage> pending = new ArrayDeque<>();
    private boolean closed;

    public GremlinConnectionAuth(Executor workers, int limit) {
        this.workers = workers;
        this.limit = Math.max(1, limit);
    }

    public static ExecutorService newExecutor(int threads, int capacity) {
        int size = Math.max(1, threads);
        return new HugeGraphAuthProxy.ContextThreadPoolExecutor(
                size, size, ThreadFactoryUtil.create("auth-%d"), Math.max(1, capacity));
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object message) {
        if (!(message instanceof RequestMessage request)) {
            ctx.fireChannelRead(message);
            return;
        }
        if (this.closed) {
            return;
        }
        if (this.pending.size() >= this.limit) {
            busy(ctx, request);
            return;
        }
        this.pending.add(request);
        if (this.pending.size() == 1) {
            this.checkNext(ctx);
        }
    }

    private void checkNext(ChannelHandlerContext ctx) {
        if (!(ctx.channel().attr(StateKey.AUTHENTICATED_USER).get() instanceof User user) ||
            !(ctx.channel().attr(StateKey.NEGOTIATOR).get() instanceof TokenSaslAuthenticator login)) {
            this.reject(ctx);
            return;
        }
        HugeGraphAuthProxy.Context owner = new HugeGraphAuthProxy.Context(user);
        try {
            this.workers.execute(() -> {
                try {
                    HugeGraphAuthProxy.runWithContext(owner, () -> {
                        boolean current = login.isCurrent(user);
                        ctx.executor().execute(() -> this.complete(ctx, owner, current));
                    });
                } catch (RuntimeException unavailable) {
                    logStoreFailure("revalidation", unavailable);
                    ctx.executor().execute(() -> this.close(ctx, ResponseStatusCode.SERVER_ERROR,
                                                           "Authentication service unavailable."));
                }
            });
        } catch (RejectedExecutionException busy) {
            // Nothing in this queue was dispatched. Report each request
            // once and leave the connection ready for a fresh check.
            while (!this.pending.isEmpty()) {
                busy(ctx, this.pending.remove());
            }
        }
    }

    private static void busy(ChannelHandlerContext ctx, RequestMessage request) {
        ctx.writeAndFlush(ResponseMessage.build(request).code(ResponseStatusCode.TOO_MANY_REQUESTS).create());
    }

    static void logStoreFailure(String operation, RuntimeException failure) {
        // Store messages may contain sensitive lookup values. Only record
        // the exception type and call site, never credentials or messages.
        StackTraceElement[] trace = failure.getStackTrace();
        LOG.warn("Gremlin authentication {} failed with {} at {}", operation,
                 failure.getClass().getName(), trace.length == 0 ? "unknown" : trace[0]);
    }

    private void complete(ChannelHandlerContext ctx, HugeGraphAuthProxy.Context owner, boolean current) {
        if (this.closed || !ctx.channel().isActive()) {
            return;
        }
        if (!current || ctx.channel().attr(StateKey.AUTHENTICATED_USER).get() != owner.user()) {
            this.reject(ctx);
            return;
        }
        RequestMessage request = this.pending.remove();
        HugeGraphAuthProxy.runWithContext(owner, () -> ctx.fireChannelRead(request));
        if (!this.pending.isEmpty()) {
            this.checkNext(ctx);
        }
    }

    private void reject(ChannelHandlerContext ctx) {
        this.close(ctx, ResponseStatusCode.UNAUTHORIZED, "Authentication changed. Reconnect to Gremlin Server.");
    }

    private void close(ChannelHandlerContext ctx, ResponseStatusCode status, String message) {
        if (this.closed || !ctx.channel().isActive()) {
            return;
        }
        RequestMessage request = this.pending.element();
        this.clear(ctx);
        // Closing the bound channel also retires its TinkerPop sessions.
        ctx.writeAndFlush(ResponseMessage.build(request).code(status).statusMessage(message).create())
           .addListener(ChannelFutureListener.CLOSE);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        this.clear(ctx);
        ctx.fireChannelInactive();
    }

    private void clear(ChannelHandlerContext ctx) {
        this.closed = true;
        this.pending.clear();
        ctx.channel().attr(StateKey.NEGOTIATOR).set(null);
        ctx.channel().attr(StateKey.AUTHENTICATED_USER).set(null);
    }
}
