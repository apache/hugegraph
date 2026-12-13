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

package org.apache.hugegraph.pd.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import javax.servlet.ServletRegistration;

import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.model.PeerRestRequest;
import org.apache.hugegraph.pd.service.PDService;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.springframework.boot.web.embedded.jetty.JettyServletWebServerFactory;
import org.springframework.boot.web.server.WebServer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.DispatcherServlet;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import io.grpc.stub.StreamObserver;

public class MemberApiDeadlineTest {

    private final HttpClient client = HttpClient.newHttpClient();
    private WebServer server;
    private AnnotationConfigWebApplicationContext application;

    @Before
    public void startServer() throws Exception {
        this.application = new AnnotationConfigWebApplicationContext();
        this.application.register(Config.class);
        this.application.addBeanFactoryPostProcessor(
                factory -> factory.registerSingleton("pdService", mock(PDService.class)));
        JettyServletWebServerFactory factory = new JettyServletWebServerFactory(0);
        factory.setAddress(InetAddress.getByName("127.0.0.1"));
        this.server = factory.getWebServer(context -> {
            ServletRegistration.Dynamic dispatcher =
                    context.addServlet("dispatcher", new DispatcherServlet(this.application));
            dispatcher.addMapping("/");
            dispatcher.setLoadOnStartup(1);
        });
        this.server.start();
    }

    @After
    public void stopServer() {
        try {
            if (this.server != null) {
                this.server.stop();
            }
        } finally {
            if (this.application != null) {
                this.application.close();
            }
        }
    }

    @Test(timeout = 10000)
    public void testDeadlineIncludesStalledSynchronousDispatch() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        PDService pd = this.application.getBean(PDService.class);
        doAnswer(invocation -> {
            if (calls.incrementAndGet() > 1) {
                completePeerChange(invocation.getArgument(1));
                return null;
            }
            started.countDown();
            // Keep dispatch blocked even after cancellation to verify the HTTP deadline.
            while (true) {
                try {
                    release.await();
                    return null;
                } catch (InterruptedException e) {
                    interrupted.countDown();
                }
            }
        }).when(pd).changePeerList(any(), any());
        try {
            var response = this.client.sendAsync(this.request(), HttpResponse.BodyHandlers.ofString());
            Assert.assertTrue(started.await(3, TimeUnit.SECONDS));
            HttpResponse<String> result = response.get(4, TimeUnit.SECONDS);
            Assert.assertEquals(200, result.statusCode());
            Assert.assertTrue(result.body(), result.body().contains("Timed out waiting for the PD peer change"));
            Assert.assertTrue(interrupted.await(1, TimeUnit.SECONDS));
            HttpResponse<String> queued = this.client.send(this.request(), HttpResponse.BodyHandlers.ofString());
            Assert.assertEquals(200, queued.statusCode());
            Assert.assertTrue(queued.body(), queued.body().contains("Timed out waiting for the PD peer change"));
            verify(pd, times(1)).changePeerList(any(), any());
        } finally {
            release.countDown();
        }
        assertSuccess(this.client.send(this.request(), HttpResponse.BodyHandlers.ofString()));
        verify(pd, times(2)).changePeerList(any(), any());
    }

    @Test
    public void testSuccessfulDispatchRetainsResponseShape() throws Exception {
        PDService pd = this.application.getBean(PDService.class);
        doAnswer(invocation -> {
            completePeerChange(invocation.getArgument(1));
            return null;
        }).when(pd).changePeerList(any(), any());

        assertSuccess(this.client.send(this.request(), HttpResponse.BodyHandlers.ofString()));
        MemberAPI api = this.application.getBean(MemberAPI.class);
        PeerRestRequest request = new PeerRestRequest();
        request.setPeerList("");
        for (int i = 0; i < 300; i++) {
            String body = api.changePeerList(request, null);
            Assert.assertTrue(body, body.contains("\"changeResult\""));
        }
    }

    @Test(timeout = 10000)
    public void testShutdownCancelsQueuedRequest() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        PDService pd = this.application.getBean(PDService.class);
        doAnswer(invocation -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return null;
        }).when(pd).changePeerList(any(), any());
        try {
            var running = this.client.sendAsync(this.request(), HttpResponse.BodyHandlers.ofString());
            Assert.assertTrue(started.await(3, TimeUnit.SECONDS));
            var queued = this.client.sendAsync(this.request(), HttpResponse.BodyHandlers.ofString());
            MemberAPI api = this.application.getBean(MemberAPI.class);
            ThreadPoolExecutor worker = Whitebox.getInternalState(api, "peerChanges");
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
            while (worker.getQueue().isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            Assert.assertEquals(1, worker.getQueue().size());
            HttpResponse<String> busy = this.client.send(this.request(), HttpResponse.BodyHandlers.ofString());
            Assert.assertTrue(busy.body(), busy.body().contains("REST PD peer change is busy"));
            api.stopPeerChanges();
            String cancelled = queued.get(3, TimeUnit.SECONDS).body();
            Assert.assertTrue(cancelled, cancelled.contains("REST PD peer change was cancelled"));
            running.get(3, TimeUnit.SECONDS);
            verify(pd, times(1)).changePeerList(any(), any());
        } finally {
            release.countDown();
        }
    }

    private static void assertSuccess(HttpResponse<String> result) {
        Assert.assertEquals(200, result.statusCode());
        Assert.assertTrue(result.body(), result.body().contains("\"changeResult\""));
    }

    private static void completePeerChange(StreamObserver<Pdpb.getChangePeerListResponse> observer) {
        observer.onNext(Pdpb.getChangePeerListResponse.newBuilder()
                                                     .setHeader(Pdpb.ResponseHeader.getDefaultInstance())
                                                     .build());
        observer.onCompleted();
    }

    private HttpRequest request() {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + this.server.getPort() +
                                                 "/v1/members/change"))
                          .timeout(Duration.ofSeconds(6))
                          .header("Content-Type", "application/json")
                          .POST(HttpRequest.BodyPublishers.ofString("{\"peerList\":\"\"}"))
                          .build();
    }

    @Configuration
    @EnableWebMvc
    static class Config {

        @Bean
        MemberAPI memberApi(PDService pdService) {
            return new MemberAPI(pdService, 1_000);
        }
    }
}
