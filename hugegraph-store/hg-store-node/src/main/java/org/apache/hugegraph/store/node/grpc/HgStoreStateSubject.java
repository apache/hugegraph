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

package org.apache.hugegraph.store.node.grpc;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.store.grpc.state.NodeStateRes;
import org.apache.hugegraph.store.grpc.state.NodeStateType;
import org.apache.hugegraph.store.node.util.HgAssert;

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;

/**
 * created on 2021/11/3
 */
@Slf4j
public final class HgStoreStateSubject {

    public final static Map<String, StreamObserver<NodeStateRes>> subObserverHolder =
            new ConcurrentHashMap<>();

    public static void addObserver(String subId, StreamObserver<NodeStateRes> observer) {
        HgAssert.isArgumentValid(subId, "subId");
        HgAssert.isArgumentNotNull(observer, "observer");

        var call = observer instanceof ServerCallStreamObserver<?> serverCall ? serverCall : null;
        if (call != null) {
            call.setOnCancelHandler(() -> subObserverHolder.remove(subId, observer));
        }
        var replaced = new AtomicReference<StreamObserver<NodeStateRes>>();
        subObserverHolder.compute(subId, (id, registered) -> {
            if (call != null && call.isCancelled()) {
                return registered;
            }
            replaced.set(registered);
            return observer;
        });
        var previous = replaced.get();
        if (previous != null && previous != observer) {
            completeObserver(subId, previous);
        }
    }

    public static void removeObserver(String subId) {
        HgAssert.isArgumentValid(subId, "subId");
        var observer = subObserverHolder.remove(subId);
        if (observer != null) {
            completeObserver(subId, observer);
        }
    }

    public static void notifyAll(NodeStateType nodeState) {

        HgAssert.isArgumentNotNull(nodeState, "nodeState");
        NodeStateRes response = NodeStateRes.newBuilder().setState(nodeState).build();
        subObserverHolder.forEach((subId, observer) -> publish(subId, observer, response));
    }

    private static void publish(String subId, StreamObserver<NodeStateRes> observer,
                                NodeStateRes response) {
        // StreamObserver callbacks must not overlap with other publishers or stream completion.
        synchronized (observer) {
            if (subObserverHolder.get(subId) != observer) {
                return;
            }
            if (observer instanceof ServerCallStreamObserver<?> call && call.isCancelled()) {
                subObserverHolder.remove(subId, observer);
                return;
            }
            try {
                observer.onNext(response);
            } catch (RuntimeException e) {
                log.warn("Failed to publish Store node state to subscriber {}", subId, e);
                if (subObserverHolder.remove(subId, observer)) {
                    try {
                        observer.onError(Status.INTERNAL.withDescription(
                                "Failed to publish Store node state").asRuntimeException());
                    } catch (RuntimeException closeFailure) {
                        log.debug("Failed to close Store state subscription {}", subId, closeFailure);
                    }
                }
            }
        }
    }

    private static void completeObserver(String subId, StreamObserver<NodeStateRes> observer) {
        synchronized (observer) {
            if (observer instanceof ServerCallStreamObserver<?> call && call.isCancelled()) {
                return;
            }
            try {
                observer.onCompleted();
            } catch (RuntimeException e) {
                log.debug("Failed to close Store state subscription {}", subId, e);
            }
        }
    }
}
