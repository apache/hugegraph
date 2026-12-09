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

package org.apache.hugegraph.pd.cli;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.pd.cli.cmd.Config;
import org.apache.hugegraph.pd.client.PDClient;
import org.apache.hugegraph.pd.client.StubProxy;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

public class CliTest {

    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicReference<Metapb.PDConfig> updated = new AtomicReference<>();
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final ByteArrayOutputStream errors = new ByteArrayOutputStream();
    private final PrintStream originalOut = System.out;
    private final PrintStream originalErr = System.err;

    private Server server;
    private ManagedChannel channel;
    private Config command;

    @Before
    public void setUp() throws Exception {
        String name = InProcessServerBuilder.generateName();
        this.server = InProcessServerBuilder.forName(name).directExecutor()
                                            .addService(new TestPdService())
                                            .build().start();
        this.channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        this.command = new TestConfig(this.channel);
        System.setOut(new PrintStream(this.output, true, StandardCharsets.UTF_8));
        System.setErr(new PrintStream(this.errors, true, StandardCharsets.UTF_8));
    }

    @After
    public void tearDown() throws InterruptedException {
        System.setOut(this.originalOut);
        System.setErr(this.originalErr);
        if (this.channel != null) {
            this.channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        if (this.server != null) {
            this.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConfigHelpListsOnlyShardCount() throws Exception {
        this.command.action(new String[]{""});

        String usage = this.errors.toString(StandardCharsets.UTF_8);
        Assert.assertTrue(usage.contains("(keys: shardCount)"));
        Assert.assertFalse(usage.contains("enableBatchLoad"));
        Assert.assertEquals(0, this.reads.get());
        Assert.assertNull(this.updated.get());
    }

    @Test
    public void testUnsupportedKeysFailBeforeCallingPd() {
        for (String input : new String[]{"enableBatchLoad", "enableBatchLoad=true",
                                         "unknown", "unknown=1"}) {
            IllegalArgumentException error = Assert.assertThrows(
                    IllegalArgumentException.class, () -> this.command.action(new String[]{input}));
            Assert.assertTrue(error.getMessage().contains("supported: shardCount"));
        }
        Assert.assertEquals(0, this.reads.get());
        Assert.assertNull(this.updated.get());
    }

    @Test
    public void testInvalidShardCountDoesNotCallPd() {
        for (String input : new String[]{"shardCount=", "shardCount=three", "shardCount=3=5"}) {
            IllegalArgumentException error = Assert.assertThrows(
                    IllegalArgumentException.class, () -> this.command.action(new String[]{input}));
            Assert.assertTrue(error.getMessage().contains("Invalid integer for shardCount"));
        }
        Assert.assertEquals(0, this.reads.get());
        Assert.assertNull(this.updated.get());
    }

    @Test
    public void testShardCountReadAndWrite() throws Exception {
        this.command.action(new String[]{" shardCount  "});
        Assert.assertEquals(1, this.reads.get());
        Assert.assertTrue(this.output.toString(StandardCharsets.UTF_8).contains("Get config shardCount=3"));

        this.command.action(new String[]{" shardCount = 5 "});
        Assert.assertEquals(5, this.updated.get().getShardCount());
        Assert.assertTrue(this.output.toString(StandardCharsets.UTF_8).contains("Set config shardCount=5"));
        Assert.assertEquals(1, this.reads.get());
    }

    private static final class TestConfig extends Config {

        private TestConfig(ManagedChannel channel) throws ReflectiveOperationException {
            super("127.0.0.1:0");
            // Supply the in-process stub without invoking cluster discovery.
            Field field = PDClient.class.getDeclaredField("proxy");
            field.setAccessible(true);
            StubProxy proxy = (StubProxy) field.get(this.pdClient);
            proxy.set(PDGrpc.newBlockingStub(channel));
        }
    }

    private final class TestPdService extends PDGrpc.PDImplBase {

        @Override
        public void getPDConfig(Pdpb.GetPDConfigRequest request,
                                StreamObserver<Pdpb.GetPDConfigResponse> observer) {
            CliTest.this.reads.incrementAndGet();
            Metapb.PDConfig config = Metapb.PDConfig.newBuilder().setShardCount(3).build();
            observer.onNext(Pdpb.GetPDConfigResponse.newBuilder().setPdConfig(config).build());
            observer.onCompleted();
        }

        @Override
        public void setPDConfig(Pdpb.SetPDConfigRequest request,
                                StreamObserver<Pdpb.SetPDConfigResponse> observer) {
            CliTest.this.updated.set(request.getPdConfig());
            observer.onNext(Pdpb.SetPDConfigResponse.getDefaultInstance());
            observer.onCompleted();
        }
    }
}
