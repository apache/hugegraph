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

package org.apache.hugegraph.pd.common;

import java.util.concurrent.TimeUnit;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ConnectivityState;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;

public final class PdChannels {

    public static final long DISCOVERY_TIMEOUT_MS = 3000L;

    private PdChannels() {
    }

    // UNAVAILABLE may arrive before shutdown or through a decorated Channel.
    // A deadline alone does not establish that a healthy transport failed.
    public static boolean retryable(StatusRuntimeException failure, Channel channel) {
        Status.Code code = failure.getStatus().getCode();
        return code == Status.Code.UNAVAILABLE ||
               (code == Status.Code.DEADLINE_EXCEEDED &&
                channel instanceof ManagedChannel managed && managed.isShutdown());
    }

    public static ManagedChannel open(String target, int inboundBytes) {
        RetireOnFailure interceptor = new RetireOnFailure();
        ManagedChannel channel = NettyChannelBuilder.forTarget(target)
                .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, 2000)
                .keepAliveTime(5, TimeUnit.MINUTES)
                .keepAliveTimeout(10, TimeUnit.SECONDS)
                .idleTimeout(5, TimeUnit.MINUTES)
                .maxInboundMessageSize(inboundBytes)
                .intercept(interceptor)
                .usePlaintext().build();
        interceptor.owner = channel;
        return channel;
    }

    // Retire only the generation that failed. Existing calls may drain, while the
    // next cache lookup gets a new resolver even if the old transport is in backoff.
    private static final class RetireOnFailure implements ClientInterceptor {

        private volatile ManagedChannel owner;

        @Override
        public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method,
                                                      CallOptions options, Channel next) {
            return new ForwardingClientCall.SimpleForwardingClientCall<Q, R>(
                    next.newCall(method, options)) {
                @Override
                public void start(Listener<R> listener, Metadata headers) {
                    super.start(new ForwardingClientCallListener
                            .SimpleForwardingClientCallListener<R>(listener) {
                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            // A slow RPC on a ready connection must not disrupt other clients.
                            if (status.getCode() == Status.Code.UNAVAILABLE ||
                                (status.getCode() == Status.Code.DEADLINE_EXCEEDED &&
                                 owner.getState(false) != ConnectivityState.READY)) {
                                owner.shutdown();
                            }
                            super.onClose(status, trailers);
                        }
                    }, headers);
                }
            };
        }
    }
}
