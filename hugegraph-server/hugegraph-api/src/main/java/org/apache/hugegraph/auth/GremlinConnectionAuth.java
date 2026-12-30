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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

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
 * One handler per SASL connection. Only the event loop owns the pending queue
 * and the last verified grant. A single outstanding lookup preserves request
 * order without blocking the Netty thread on storage.
 */
public final class GremlinConnectionAuth extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = Log.logger(GremlinConnectionAuth.class);

    private static final long RECHECK_NANOS = TimeUnit.SECONDS.toNanos(10L);

    private final LongSupplier clock;
    private final Executor workers;
    private final int limit;
    private final long timeoutNanos;
    private final Queue<Pending> pending = new ArrayDeque<>();
    private CheckedGrant grant;
    private ScheduledFuture<?> timer;
    private boolean closed;

    public GremlinConnectionAuth(Executor workers, int limit) {
        this(workers, limit, 0L);
    }

    public GremlinConnectionAuth(Executor workers, int limit, long timeoutMillis) {
        this(workers, limit, timeoutMillis, System::nanoTime);
    }

    GremlinConnectionAuth(Executor workers, int limit, long timeoutMillis, LongSupplier clock) {
        this.clock = clock;
        this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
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
        this.pending.add(new Pending(request, this.clock.getAsLong() + this.timeoutNanos));
        if (this.pending.size() == 1) {
            this.checkNext(ctx);
        }
    }

    private void checkNext(ChannelHandlerContext ctx) {
        // Drain hits iteratively. A pipelined connection can have many queued requests.
        while (!this.pending.isEmpty() && !this.closed && ctx.channel().isActive()) {
            if (!(ctx.channel().attr(StateKey.AUTHENTICATED_USER).get() instanceof User user) ||
                !(ctx.channel().attr(StateKey.NEGOTIATOR).get() instanceof TokenSaslAuthenticator login) ||
                !login.owns(user)) {
                this.reject(ctx);
                return;
            }
            Pending head = this.pending.element();
            if (this.expired(head)) {
                this.timeout(ctx);
                return;
            }
            HugeGraphAuthProxy.Context owner = new HugeGraphAuthProxy.Context(user);
            if (this.grant != null && (this.grant.login() != login || this.grant.user() != user ||
                                       !this.grant.valid(this.clock.getAsLong()))) {
                this.grant = null;
            }
            if (this.grant == null || login.hasToken()) {
                this.submit(ctx, owner, login, head, this.grant);
                return;
            }
            this.dispatch(ctx, owner);
        }
    }

    private void submit(ChannelHandlerContext ctx, HugeGraphAuthProxy.Context owner,
                        TokenSaslAuthenticator login, Pending head, CheckedGrant cached) {
        // Every request gets the same budget from arrival. Only the earliest
        // deadline needs a timer, including while the worker pool is busy.
        if (this.timeoutNanos > 0L) {
            long remaining = head.deadline() - this.clock.getAsLong();
            if (remaining <= 0L) {
                this.timeout(ctx);
                return;
            }
            this.timer = ctx.executor().schedule(() -> this.timeout(ctx), remaining, TimeUnit.NANOSECONDS);
        }
        try {
            this.workers.execute(() -> {
                if (this.expired(head)) {
                    ctx.executor().execute(() -> this.timeout(ctx));
                    return;
                }
                try {
                    HugeGraphAuthProxy.runWithContext(owner, () -> {
                        // Start the window before the lookup. A slow RPC must not extend it.
                        CheckedGrant checked = cached != null ? cached :
                                               new CheckedGrant(login, owner.user(), login.grantVersion(),
                                                                this.clock.getAsLong() + RECHECK_NANOS);
                        boolean current = login.tokenValid(owner.user()) &&
                                          (cached != null || login.grantCurrent(owner.user()));
                        ctx.executor().execute(() -> this.complete(ctx, owner, checked, current));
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
            this.cancelTimer();
            while (!this.pending.isEmpty()) {
                busy(ctx, this.pending.remove().request());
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

    private void complete(ChannelHandlerContext ctx, HugeGraphAuthProxy.Context owner,
                          CheckedGrant checked, boolean current) {
        if (this.closed || !ctx.channel().isActive()) {
            return;
        }
        // An overdue completion can run before the event loop processes its timer.
        if (this.expired(this.pending.element())) {
            this.timeout(ctx);
            return;
        }
        this.cancelTimer();
        if (!current || ctx.channel().attr(StateKey.AUTHENTICATED_USER).get() != owner.user() ||
            ctx.channel().attr(StateKey.NEGOTIATOR).get() != checked.login() ||
            !checked.login().owns(owner.user())) {
            this.reject(ctx);
            return;
        }
        long now = this.clock.getAsLong();
        if (checked != this.grant && now - checked.deadline() >= 0L) {
            // A fresh lookup that exhausted its own window must not retry indefinitely.
            this.timeout(ctx);
            return;
        }
        if (!checked.valid(now)) {
            // A token check may outlive the window, or a write may race a lookup.
            // Recheck the same head without resetting its original queue deadline.
            this.grant = null;
            this.checkNext(ctx);
            return;
        }
        this.grant = checked;
        this.dispatch(ctx, owner);
        this.checkNext(ctx);
    }

    private void dispatch(ChannelHandlerContext ctx, HugeGraphAuthProxy.Context owner) {
        RequestMessage request = this.pending.remove().request();
        HugeGraphAuthProxy.runWithContext(owner, () -> ctx.fireChannelRead(request));
    }

    private boolean expired(Pending request) {
        return this.timeoutNanos > 0L && this.clock.getAsLong() - request.deadline() >= 0L;
    }

    private void timeout(ChannelHandlerContext ctx) {
        this.close(ctx, ResponseStatusCode.SERVER_ERROR_TIMEOUT, "Authentication check timed out.");
    }

    private void cancelTimer() {
        if (this.timer != null) {
            this.timer.cancel(false);
            this.timer = null;
        }
    }

    private void reject(ChannelHandlerContext ctx) {
        this.close(ctx, ResponseStatusCode.UNAUTHORIZED, "Authentication changed. Reconnect to Gremlin Server.");
    }

    private void close(ChannelHandlerContext ctx, ResponseStatusCode status, String message) {
        if (this.closed || !ctx.channel().isActive()) {
            return;
        }
        RequestMessage request = this.pending.element().request();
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
        this.grant = null;
        this.cancelTimer();
        this.pending.clear();
        ctx.channel().attr(StateKey.NEGOTIATOR).set(null);
        ctx.channel().attr(StateKey.AUTHENTICATED_USER).set(null);
    }

    private record CheckedGrant(TokenSaslAuthenticator login, User user, long version, long deadline) {

        boolean valid(long now) {
            return now - this.deadline < 0L && this.version == this.login.grantVersion();
        }
    }

    private record Pending(RequestMessage request, long deadline) {
    }
}
