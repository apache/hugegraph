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

package org.apache.hugegraph.opencypher;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.testutil.Assert;
import org.apache.tinkerpop.gremlin.groovy.engine.GremlinExecutor;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.apache.tinkerpop.gremlin.server.Context;
import org.apache.tinkerpop.gremlin.server.GraphManager;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.handler.StateKey;
import org.apache.tinkerpop.gremlin.server.op.AbstractEvalOpProcessor;
import org.apache.tinkerpop.gremlin.server.op.OpProcessorException;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseMessage;
import org.apache.tinkerpop.gremlin.util.message.ResponseStatusCode;
import org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV1;
import org.junit.Test;
import org.opencypher.gremlin.traversal.ParameterNormalizer;
import org.mockito.Mockito;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;

public class CypherOpProcessorTest {

    private final CypherOpProcessor processor = new CypherOpProcessor();

    @Test
    public void testAcceptCypherParameterNamesAndNullValues() throws Exception {
        Map<String, Object> bindings = new HashMap<>();
        bindings.put("value", null);
        bindings.put("id", 1);
        bindings.put("label", "person");
        Assert.assertFalse(this.processor.validateEvalMessage(request("RETURN $value", bindings)).isPresent());
        Assert.assertFalse(this.processor.validateEvalMessage(RequestMessage.build(Tokens.OPS_EVAL)
                .addArg(Tokens.ARGS_GREMLIN, "RETURN 1").create()).isPresent());
    }

    @Test
    public void testRejectInvalidQuery() {
        assertInvalid(request(1, Collections.emptyMap()));
        assertInvalid(request(" \n", Collections.emptyMap()));
    }

    @Test
    public void testRejectInvalidBindingShapeAndKeys() {
        assertInvalid(request("RETURN 1", Collections.emptyList()));
        assertInvalid(request("RETURN 1", Collections.singletonMap(1, "value")));
        assertInvalid(request("RETURN 1", Collections.singletonMap(null, "value")));
    }

    @Test
    public void testRejectTranslatorNullSentinelInBindings() {
        Object reserved = ParameterNormalizer.normalize(Collections.singletonMap("value", null)).get("value");
        Assert.assertEquals("  cypher.null", reserved);
        assertInvalid(request("RETURN $value", Collections.singletonMap("value", reserved)));
        assertInvalid(request("RETURN $value", Collections.singletonMap("value",
                Collections.singleton(reserved))));
        assertInvalid(request("RETURN $value", Collections.singletonMap("value",
                Collections.singletonMap("nested", reserved))));
        assertInvalid(request("RETURN $value", Collections.singletonMap("value",
                Arrays.asList(null, Collections.singletonMap("nested", Collections.singletonList(reserved))))));
    }

    @Test
    public void testAcceptNullAndStringsNearTranslatorSentinel() throws Exception {
        Map<String, Object> bindings = Collections.singletonMap("value",
                Arrays.asList(null, "cypher.null", " cypher.null", "  cypher.null ",
                              Collections.singletonMap("nested", null)));
        Assert.assertFalse(this.processor.validateEvalMessage(request("RETURN $value", bindings)).isPresent());
    }

    @Test
    public void testEnforceParameterCountBoundary() throws Exception {
        Map<String, Object> bindings = new HashMap<>();
        for (int i = 0; i < AbstractEvalOpProcessor.DEFAULT_MAX_PARAMETERS; i++) {
            bindings.put("parameter" + i, i);
        }
        Assert.assertFalse(this.processor.validateEvalMessage(request("RETURN 1", bindings)).isPresent());
        bindings.put("oneTooMany", 1);
        assertInvalid(request("RETURN 1", bindings));
    }

    @Test
    public void testRollbackOnTraversalError() throws Exception {
        assertRollbackOnTraversalError(false);
    }

    @Test
    public void testRollbackFailureIsSuppressedOnTraversalError() throws Exception {
        assertRollbackOnTraversalError(true);
    }

    @Test
    public void testEvalErrorSendsTerminalServerErrorResponse() {
        Context context = Mockito.mock(Context.class);
        GraphManager manager = Mockito.mock(GraphManager.class);
        RequestMessage msg = request("RETURN 1", Collections.emptyMap());
        Mockito.when(context.getRequestMessage()).thenReturn(msg);
        Mockito.when(context.getGraphManager()).thenReturn(manager);
        NoClassDefFoundError failure = new NoClassDefFoundError(
                "org/apache/tinkerpop/gremlin/process/traversal/step/TraversalOptionParent$Pick");
        Mockito.when(manager.getGraphNames()).thenThrow(failure);

        AtomicReference<ResponseMessage> response = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            response.set(invocation.getArgument(0));
            return null;
        }).when(context).writeAndFlush(Mockito.any(ResponseMessage.class));

        NoClassDefFoundError thrown = Assert.assertThrows(NoClassDefFoundError.class,
                () -> this.processor.getEvalOp().accept(context));
        Assert.assertSame(failure, thrown);
        Assert.assertNotNull("Fatal errors during evalCypher must send a terminal response",
                             response.get());
        Assert.assertEquals(ResponseStatusCode.SERVER_ERROR, response.get().getStatus().getCode());
        Assert.assertEquals(failure.getMessage(), response.get().getStatus().getMessage());
        Assert.assertNull(response.get().getResult().getData());
    }

    @Test
    public void testEvalErrorWithNullMessageUsesFallbackStatusMessage() {
        Context context = Mockito.mock(Context.class);
        GraphManager manager = Mockito.mock(GraphManager.class);
        RequestMessage msg = request("RETURN 1", Collections.emptyMap());
        Mockito.when(context.getRequestMessage()).thenReturn(msg);
        Mockito.when(context.getGraphManager()).thenReturn(manager);
        AssertionError failure = new AssertionError();
        Mockito.when(manager.getGraphNames()).thenThrow(failure);

        AtomicReference<ResponseMessage> response = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            response.set(invocation.getArgument(0));
            return null;
        }).when(context).writeAndFlush(Mockito.any(ResponseMessage.class));

        AssertionError thrown = Assert.assertThrows(AssertionError.class,
                () -> this.processor.getEvalOp().accept(context));
        Assert.assertSame(failure, thrown);
        Assert.assertNotNull(response.get());
        Assert.assertEquals(ResponseStatusCode.SERVER_ERROR, response.get().getStatus().getCode());
        Assert.assertEquals(failure.toString(), response.get().getStatus().getMessage());
    }

    @Test
    public void testEvalSimpleCaseExecutesAndSendsSuccessResponse() throws Exception {
        TinkerGraph graph = TinkerGraph.open();
        graph.addVertex("T").property("uid", "x:1");
        graph.traversal().V().has("uid", "x:1").property("k", 1).iterate();
        graph.addVertex("T").property("uid", "x:2");
        graph.traversal().V().has("uid", "x:2").property("k", 5).iterate();

        Context context = Mockito.mock(Context.class);
        GraphManager manager = Mockito.mock(GraphManager.class);
        GremlinExecutor gremlinExecutor = Mockito.mock(GremlinExecutor.class);
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                                                             new LinkedBlockingQueue<>());
        ChannelHandlerContext channelContext = Mockito.mock(ChannelHandlerContext.class);
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.attr(StateKey.USE_BINARY).set(false);
        channel.attr(StateKey.SERIALIZER).set(new GraphSONUntypedMessageSerializerV1());
        Settings settings = new Settings();
        settings.evaluationTimeout = 0;
        settings.strictTransactionManagement = false;

        RequestMessage msg = request(
                "MATCH (a:T) WHERE CASE a.k WHEN 5 THEN false ELSE true END RETURN count(*) AS n",
                Collections.emptyMap());
        Mockito.when(context.getRequestMessage()).thenReturn(msg);
        Mockito.when(context.getSettings()).thenReturn(settings);
        Mockito.when(context.getGraphManager()).thenReturn(manager);
        Mockito.when(manager.getGraphNames()).thenReturn(Collections.singleton("g"));
        Mockito.when(manager.getGraph("g")).thenReturn(graph);
        Mockito.when(context.getGremlinExecutor()).thenReturn(gremlinExecutor);
        Mockito.when(gremlinExecutor.getExecutorService()).thenReturn(executor);
        Mockito.when(context.getChannelHandlerContext()).thenReturn(channelContext);
        Mockito.when(channelContext.channel()).thenReturn(channel);
        Mockito.when(channelContext.alloc()).thenReturn(channel.alloc());

        CountDownLatch responded = new CountDownLatch(1);
        AtomicReference<ResponseStatusCode> statusCode = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            ResponseStatusCode code = invocation.getArgument(0);
            statusCode.set(code);
            if (code.isFinalResponse()) {
                responded.countDown();
            }
            return null;
        }).when(context).writeAndFlush(Mockito.any(ResponseStatusCode.class), Mockito.any());
        Mockito.doAnswer(invocation -> {
            ResponseMessage current = invocation.getArgument(0);
            statusCode.set(current.getStatus().getCode());
            if (current.getStatus().getCode().isFinalResponse()) {
                responded.countDown();
            }
            return null;
        }).when(context).writeAndFlush(Mockito.any(ResponseMessage.class));

        try {
            this.processor.getEvalOp().accept(context);
            Assert.assertTrue("Simple CASE query must complete without hanging",
                              responded.await(5, TimeUnit.SECONDS));
            Assert.assertEquals(ResponseStatusCode.SUCCESS, statusCode.get());
        } finally {
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            channel.finishAndReleaseAll();
            graph.close();
        }
    }

    private void assertRollbackOnTraversalError(boolean failRollback) throws Exception {
        Context context = Mockito.mock(Context.class);
        GraphManager manager = Mockito.mock(GraphManager.class);
        GremlinExecutor gremlinExecutor = Mockito.mock(GremlinExecutor.class);
        AtomicReference<FutureTask<?>> submitted = new AtomicReference<>();
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                                                             new LinkedBlockingQueue<>()) {
            @Override
            public void execute(Runnable command) {
                submitted.set((FutureTask<?>) command);
                super.execute(command);
            }
        };
        ChannelHandlerContext channelContext = Mockito.mock(ChannelHandlerContext.class);
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.attr(StateKey.USE_BINARY).set(false);
        Settings settings = new Settings();
        settings.evaluationTimeout = 0;
        settings.strictTransactionManagement = false;
        Mockito.when(context.getRequestMessage()).thenReturn(request("RETURN 1", Collections.emptyMap()));
        Mockito.when(context.getSettings()).thenReturn(settings);
        Mockito.when(context.getGraphManager()).thenReturn(manager);
        Mockito.when(context.getGremlinExecutor()).thenReturn(gremlinExecutor);
        Mockito.when(gremlinExecutor.getExecutorService()).thenReturn(executor);
        Mockito.when(context.getChannelHandlerContext()).thenReturn(channelContext);
        Mockito.when(channelContext.channel()).thenReturn(channel);

        AssertionError failure = new AssertionError("fatal traversal failure");
        IllegalStateException rollbackFailure = new IllegalStateException("rollback failure");
        CountDownLatch responded = new CountDownLatch(1);
        AtomicReference<ResponseMessage> response = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            response.set(invocation.getArgument(0));
            responded.countDown();
            return null;
        }).when(context).writeAndFlush(Mockito.any(ResponseMessage.class));
        AtomicReference<Thread> iterationThread = new AtomicReference<>();
        AtomicReference<Thread> rollbackThread = new AtomicReference<>();
        Iterator<?> iterator = Mockito.mock(Iterator.class);
        Mockito.when(iterator.hasNext()).thenAnswer(invocation -> {
            iterationThread.set(Thread.currentThread());
            throw failure;
        });
        Mockito.doAnswer(invocation -> {
            rollbackThread.set(Thread.currentThread());
            if (failRollback) {
                throw rollbackFailure;
            }
            return null;
        }).when(manager).rollbackAll();
        GraphTraversal<?, ?> source = Mockito.mock(GraphTraversal.class);
        Method handleTraversal = CypherOpProcessor.class.getDeclaredMethod(
                "handleTraversal", Context.class, Iterator.class, GraphTraversal.class);
        handleTraversal.setAccessible(true);
        try {
            handleTraversal.invoke(this.processor, context, iterator, source);
            Assert.assertTrue("Fatal errors must send a terminal response",
                              responded.await(5, TimeUnit.SECONDS));
            FutureTask<?> task = submitted.get();
            ExecutionException result = Assert.assertThrows(ExecutionException.class,
                    () -> task.get(5, TimeUnit.SECONDS));
            Assert.assertSame(failure, result.getCause());
            Assert.assertNotNull(iterationThread.get());
            Assert.assertNotSame(Thread.currentThread(), iterationThread.get());
            Assert.assertSame(iterationThread.get(), rollbackThread.get());
            Mockito.verify(manager).rollbackAll();
            Mockito.verify(manager, Mockito.never()).commitAll();
            Mockito.verify(source).close();
            Mockito.verify(context).writeAndFlush(Mockito.any(ResponseMessage.class));
            Assert.assertEquals(ResponseStatusCode.SERVER_ERROR, response.get().getStatus().getCode());
            Assert.assertEquals(failure.getMessage(), response.get().getStatus().getMessage());
            Assert.assertNull(response.get().getResult().getData());
            Assert.assertEquals(failRollback ? 1 : 0, failure.getSuppressed().length);
            if (failRollback) {
                Assert.assertSame(rollbackFailure, failure.getSuppressed()[0]);
            }
        } finally {
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            channel.finishAndReleaseAll();
        }
    }

    private void assertInvalid(RequestMessage message) {
        OpProcessorException error = Assert.assertThrows(OpProcessorException.class,
                () -> this.processor.validateEvalMessage(message));
        Assert.assertEquals(ResponseStatusCode.REQUEST_ERROR_INVALID_REQUEST_ARGUMENTS,
                            error.getResponseMessage().getStatus().getCode());
    }

    private static RequestMessage request(Object query, Object bindings) {
        return RequestMessage.build(Tokens.OPS_EVAL)
                             .addArg(Tokens.ARGS_GREMLIN, query)
                             .addArg(Tokens.ARGS_BINDINGS, bindings).create();
    }
}
