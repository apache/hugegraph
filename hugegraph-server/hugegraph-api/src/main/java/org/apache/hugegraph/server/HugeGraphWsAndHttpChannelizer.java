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

package org.apache.hugegraph.server;

import java.util.concurrent.ExecutorService;

import org.apache.hugegraph.auth.GremlinConnectionAuth;
import org.apache.hugegraph.auth.StandardAuthenticator;
import org.apache.tinkerpop.gremlin.server.AbstractChannelizer;
import org.apache.tinkerpop.gremlin.server.handler.SaslAuthenticationHandler;
import org.apache.tinkerpop.gremlin.server.handler.WsAndHttpChannelizerHandler;
import org.apache.tinkerpop.gremlin.server.util.LifeCycleHook;
import org.apache.tinkerpop.gremlin.server.util.ServerGremlinExecutor;
import org.apache.tinkerpop.gremlin.util.MessageSerializer;
import org.apache.tinkerpop.gremlin.util.ser.MessageTextSerializer;

import io.netty.channel.ChannelPipeline;

public class HugeGraphWsAndHttpChannelizer extends AbstractChannelizer {

    private WsAndHttpChannelizerHandler handler;
    private ExecutorService authWorkers;

    @Override
    public void init(ServerGremlinExecutor executor) {
        super.init(executor);
        this.handler = new WsAndHttpChannelizerHandler();
        this.handler.init(executor, this.httpHandler());
        if (this.authenticator instanceof StandardAuthenticator) {
            // Share one bounded pool across channels, independent of query workers.
            this.authWorkers = GremlinConnectionAuth.newExecutor(this.settings.gremlinPool,
                                                                 this.settings.maxWorkQueueSize);
            executor.getHooks().add(new LifeCycleHook() {
                @Override
                public void onStartUp(Context context) {
                    // Threads start on demand.
                }

                @Override
                public void onShutDown(Context context) {
                    authWorkers.shutdownNow();
                }
            });
        }
    }

    protected HttpGremlinRequestHandler httpHandler() {
        return new HttpGremlinRequestHandler(this.serializers, this.gremlinExecutor,
                                             this.graphManager, this.settings);
    }

    /** Returns the initialized JSON text serializer, or null when it is unavailable. */
    public MessageTextSerializer<?> jsonSerializer() {
        MessageSerializer<?> serializer =
                this.serializers.get("application/json");
        return serializer instanceof MessageTextSerializer ? (MessageTextSerializer<?>) serializer : null;
    }

    @Override
    public void configure(ChannelPipeline pipeline) {
        this.handler.configure(pipeline);
        if (this.authenticator instanceof StandardAuthenticator &&
            pipeline.get(PIPELINE_AUTHENTICATOR) instanceof SaslAuthenticationHandler) {
            // SASL removes itself and replays pending requests through this handler.
            pipeline.addAfter(PIPELINE_AUTHENTICATOR, "hugegraph-connection-auth",
                              new GremlinConnectionAuth(this.authWorkers,
                                                        this.settings.maxWorkQueueSize,
                                                        this.settings.evaluationTimeout));
        }
        pipeline.addAfter(PIPELINE_HTTP_REQUEST_DECODER,
                          "WsAndHttpChannelizerHandler", this.handler);
    }

    @Override
    public boolean supportsIdleMonitor() {
        return true;
    }

    @Override
    public Object createIdleDetectionMessage() {
        return this.handler.getWsChannelizer().createIdleDetectionMessage();
    }
}
