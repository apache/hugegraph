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

package org.apache.hugegraph.ct.node;

import static org.apache.hugegraph.ct.base.ClusterConstant.LOCALHOST;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Assert;
import org.junit.Test;

import com.sun.net.httpserver.HttpServer;

public class StoreLifecycleProbeTest {

    private static final String STARTED = "{\"status\":0,\"text\":\"STARTED\"}";

    @Test
    public void testRequiresSuccessStatusAndStartedBody() throws Exception {
        AtomicReference<Reply> current = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress(LOCALHOST, 0), 0);
        server.createContext("/-/lifecycle", exchange -> {
            try (exchange) {
                Reply reply = current.get();
                byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(reply.code(), body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            for (Reply reply : List.of(
                    new Reply(200, "{\"text\": \"STARTED\", \"status\": 0}", true),
                    new Reply(200, "{\"status\":0,\"text\":\"STARTING\"}", false),
                    new Reply(200, "{\"status\":1,\"text\":\"STARTED\"}", false),
                    new Reply(200, "{\"status\":\"0\",\"text\":\"STARTED\"}", false),
                    new Reply(200, "{\"text\":\"STARTED\"}", false),
                    new Reply(200, STARTED + " true", false),
                    new Reply(200, "invalid JSON", false),
                    new Reply(503, STARTED, false))) {
                current.set(reply);
                Assert.assertEquals(reply.toString(), reply.started(),
                                    StoreLifecycleProbe.isStarted(port, Duration.ofSeconds(3)));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test(timeout = 10000)
    public void testProbeTimesOutWhileBodyIsStalled() throws Exception {
        CountDownLatch headersSent = new CountDownLatch(1);
        CountDownLatch releaseBody = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress(LOCALHOST, 0), 0);
        server.createContext("/-/lifecycle", exchange -> {
            try (exchange) {
                byte[] body = STARTED.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                headersSent.countDown();
                if (releaseBody.await(5, TimeUnit.SECONDS)) {
                    exchange.getResponseBody().write(body);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try {
            Assert.assertFalse(StoreLifecycleProbe.isStarted(server.getAddress().getPort(),
                                                            Duration.ofSeconds(2)));
            Assert.assertEquals("The server should have sent response headers", 0L, headersSent.getCount());
        } finally {
            releaseBody.countDown();
            server.stop(0);
        }
    }

    private record Reply(int code, String body, boolean started) {
    }
}
