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
import java.util.Map;
import java.util.UUID;

import org.apache.hugegraph.server.HttpGremlinRequestHandler;
import org.apache.tinkerpop.gremlin.groovy.engine.GremlinExecutor;
import org.apache.tinkerpop.gremlin.server.GraphManager;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.handler.HttpHandlerUtil;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.util.MessageSerializer;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.CharsetUtil;
import io.netty.util.ReferenceCountUtil;
import jakarta.ws.rs.ForbiddenException;

/** Validate HTTP before the standard endpoint consumes the request directly. */
@ChannelHandler.Sharable
public final class PolicyHttpGremlinEndpointHandler extends HttpGremlinRequestHandler {

    private static final String DECODED_REQUEST = "application/x-hugegraph-decoded-request";

    private final Map<String, MessageSerializer<?>> serializers;
    private final GremlinExecutor executor;
    private final GraphManager graphs;
    private final Settings settings;
    private final ScriptRequestGuard guard;

    public PolicyHttpGremlinEndpointHandler(Map<String, MessageSerializer<?>> serializers,
                                            GremlinExecutor executor,
                                            GraphManager graphs,
                                            Settings settings) {
        super(serializers, executor, graphs, settings);
        this.serializers = serializers;
        this.executor = executor;
        this.graphs = graphs;
        this.settings = settings;
        this.guard = new ScriptRequestGuard(settings.evaluationTimeout, graphs, settings);
    }

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (message instanceof FullHttpRequest) {
            FullHttpRequest request = (FullHttpRequest) message;
            if ((request.method().equals(HttpMethod.GET) ||
                 request.method().equals(HttpMethod.POST)) &&
                !"/favicon.ico".equals(request.uri())) {
                RequestMessage decoded = null;
                RequestMessage checked;
                try {
                    // A duplicate has independent reader/mark indices; the
                    // endpoint still owns the original reference count.
                    decoded = HttpHandlerUtil.getRequestMessageFromHttpRequest(
                            request.duplicate(), this.serializers);
                    checked = this.guard.validateHttp(decoded);
                    this.guard.authorize(checked, context.channel().attr(StateKey.AUTHENTICATED_USER).get());
                } catch (ForbiddenException denied) {
                    UUID id = decoded == null ? UUID.randomUUID() : decoded.getRequestId();
                    sendDenied(context, request, id, HttpResponseStatus.FORBIDDEN,
                               ScriptRequestGuard.ACCESS_DENIED);
                    ReferenceCountUtil.release(message);
                    return;
                } catch (Exception error) {
                    String reason = ScriptRequestGuard.httpError(error);
                    UUID requestId = decoded == null ?
                                     UUID.randomUUID() : decoded.getRequestId();
                    sendDenied(context, request, requestId, HttpResponseStatus.BAD_REQUEST, reason);
                    ReferenceCountUtil.release(message);
                    return;
                }
                try {
                    this.dispatch(context, request, checked);
                } finally {
                    ReferenceCountUtil.release(message);
                }
                return;
            }
        }
        super.channelRead(context, message);
    }

    private void dispatch(ChannelHandlerContext context, FullHttpRequest original, RequestMessage checked) {
        // TP 3.8.1 has no parse hook. Hand the checked object to its endpoint through
        // a request-local serializer instead of decoding the client payload again.
        // No state is shared across requests; TP still owns negotiation, evaluation,
        // transaction handling and response serialization.
        Map<String, MessageSerializer<?>> local = new HashMap<>(this.serializers);
        local.put(DECODED_REQUEST, new DecodedRequest(checked, local));
        FullHttpRequest request = original.replace(Unpooled.wrappedBuffer(new byte[]{'{'}));
        request.setMethod(HttpMethod.POST);
        request.headers().set(HttpHeaderNames.CONTENT_TYPE, DECODED_REQUEST);
        HttpUtil.setContentLength(request, 1);
        new HttpGremlinRequestHandler(local, this.executor, this.graphs, this.settings).channelRead(context, request);
    }

    private static final class DecodedRequest implements MessageSerializer<Object> {

        private final RequestMessage request;
        private final Map<String, MessageSerializer<?>> serializers;

        private DecodedRequest(RequestMessage request, Map<String, MessageSerializer<?>> serializers) {
            this.request = request;
            this.serializers = serializers;
        }

        @Override
        public RequestMessage deserializeRequest(ByteBuf ignored) {
            // Remove the private handoff before TP negotiates the response serializer.
            this.serializers.remove(DECODED_REQUEST);
            return this.request;
        }

        @Override
        public String[] mimeTypesSupported() {
            return new String[]{DECODED_REQUEST};
        }

        @Override
        public Object getMapper() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuf serializeResponseAsBinary(ResponseMessage response, ByteBufAllocator allocator) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuf serializeRequestAsBinary(RequestMessage request, ByteBufAllocator allocator) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ResponseMessage deserializeResponse(ByteBuf response) {
            throw new UnsupportedOperationException();
        }
    }

    private static void sendDenied(ChannelHandlerContext context,
                                   FullHttpRequest request,
                                   UUID requestId, HttpResponseStatus status,
                                   String reason) {
        boolean keepAlive = HttpUtil.isKeepAlive(request);
        String body = "{\"message\":\"" + reason + "\",\"requestId\":\"" +
                      requestId + "\"}";
        FullHttpResponse response = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1, status,
                Unpooled.copiedBuffer(body, CharsetUtil.UTF_8));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
        HttpUtil.setKeepAlive(response, keepAlive);
        HttpUtil.setContentLength(response, response.content().readableBytes());
        if (!keepAlive) {
            context.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        } else {
            context.writeAndFlush(response);
        }
    }
}
