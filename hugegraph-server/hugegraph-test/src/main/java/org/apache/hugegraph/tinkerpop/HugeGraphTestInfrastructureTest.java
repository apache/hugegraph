/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.apache.hugegraph.tinkerpop;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.tinkerpop.gremlin.GraphManager;
import org.apache.tinkerpop.gremlin.GraphProvider;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalEngine;
import org.junit.Test;
import org.junit.internal.builders.AllDefaultPossibilitiesBuilder;
import org.junit.runners.model.Statement;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import io.cucumber.core.eventbus.EventBus;
import io.cucumber.core.runtime.TimeServiceEventBus;
import io.cucumber.plugin.event.Result;
import io.cucumber.plugin.event.Status;
import io.cucumber.plugin.event.TestCase;
import io.cucumber.plugin.event.TestCaseStarted;
import io.cucumber.plugin.event.TestRunFinished;

public class HugeGraphTestInfrastructureTest {

    @Test
    public void testProviderContextLifecycle() {
        HugeGraphProviderContext context = new HugeGraphProviderContext();
        ProcessTestGraphProvider provider = context.provider();
        try {
            Assert.assertSame(provider, context.provider());

            context.clear();
            context.clear();

            Assert.assertNotSame(provider, context.provider());
        } finally {
            context.clear();
        }
    }

    @Test
    public void testProcessSuiteCleansAfterTestFailure() throws Exception {
        assertSuiteCleanup(true, new AssertionError("test failed"), null);
    }

    @Test
    public void testStructureSuiteRestoresProviderAfterCleanupFailure() throws Exception {
        assertSuiteCleanup(false, null, new IllegalStateException("cleanup failed"));
    }

    @Test
    public void testProcessSuiteSuppressesCleanupFailureAfterTestFailure() throws Exception {
        assertSuiteCleanup(true, new AssertionError("test failed"),
                           new IllegalStateException("cleanup failed"));
    }

    @Test
    public void testProviderAttemptsAllGraphCleanup() throws Exception {
        TestGraphProvider provider = new ProcessTestGraphProvider();
        TestGraph first = Mockito.mock(TestGraph.class);
        TestGraph second = Mockito.mock(TestGraph.class);
        Map<String, TestGraph> graphs = new LinkedHashMap<>();
        graphs.put("first", first);
        graphs.put("second", second);
        Whitebox.setInternalState(provider, "graphs", graphs);
        IllegalStateException clearFailure = new IllegalStateException("clear backend failed");
        Exception closeFailure = new Exception("close failed");
        Mockito.doThrow(clearFailure).when(first).clearBackend();
        Mockito.doThrow(closeFailure).when(first).close();

        Throwable failure = org.junit.Assert.assertThrows(IllegalStateException.class,
                                                         provider::clear);
        InOrder calls = Mockito.inOrder(first, second);
        calls.verify(first).clearBackend();
        calls.verify(second).clearBackend();
        calls.verify(first).close();
        calls.verify(second).close();
        Assert.assertTrue(graphs.isEmpty());
        Assert.assertSame(clearFailure, failure.getCause());
        Assert.assertArrayEquals(new Throwable[]{closeFailure}, failure.getSuppressed());
    }

    private static void assertSuiteCleanup(boolean process, AssertionError testFailure,
                                           RuntimeException cleanupFailure) throws Exception {
        GraphProvider previous = GraphManager.setGraphProvider(null);
        TraversalEngine.Type previousEngine = GraphManager.getTraversalEngineType();
        TestGraphProvider provider = Mockito.mock(TestGraphProvider.class);
        try {
            var builder = new AllDefaultPossibilitiesBuilder();
            Function<Statement, Statement> withCleanup =
                    process ? new ProcessBasicSuite(ProcessStandardTest.class, builder)::withAfterClasses :
                    new StructureBasicSuite(StructureStandardTest.class, builder)::withAfterClasses;
            GraphManager.setGraphProvider(provider);
            if (cleanupFailure != null) {
                Mockito.doThrow(cleanupFailure).when(provider).clear();
            }
            Statement body = new Statement() {
                @Override
                public void evaluate() {
                    if (testFailure != null) {
                        throw testFailure;
                    }
                }
            };

            Throwable expected = testFailure == null ? cleanupFailure : testFailure;
            Throwable failure = Assert.assertThrows(expected.getClass(),
                                                    withCleanup.apply(body)::evaluate);
            Assert.assertSame(expected, failure);
            Mockito.verify(provider).clear();
            Assert.assertSame(provider, GraphManager.setGraphProvider(null));
            if (testFailure != null && cleanupFailure != null) {
                Assert.assertArrayEquals(new Throwable[]{cleanupFailure}, failure.getSuppressed());
            }
        } finally {
            GraphManager.setGraphProvider(previous);
            GraphManager.setTraversalEngineType(previousEngine);
        }
    }

    @Test
    public void testExactScenarioCount() {
        HugeGraphScenarioCountPlugin.assertScenariosExecuted(361);

        Assert.assertThrows(AssertionError.class, () -> {
            HugeGraphScenarioCountPlugin.assertScenariosExecuted(360);
        }, e -> {
            Assert.assertContains("expected exactly 361", e.getMessage());
        });
        Assert.assertThrows(AssertionError.class, () -> {
            HugeGraphScenarioCountPlugin.assertScenariosExecuted(362);
        }, e -> {
            Assert.assertContains("expected exactly 361", e.getMessage());
        });
    }

    @Test
    public void testFinishedScenarioRunSuppressesCleanupFailureAfterCountMismatch() {
        IllegalStateException cleanupFailure = new IllegalStateException("cleanup failed");
        try (MockedStatic<HugeGraphWorld> world = Mockito.mockStatic(HugeGraphWorld.class)) {
            world.when(HugeGraphWorld::clearProvider).thenThrow(cleanupFailure);

            AssertionError failure = Assert.assertThrows(AssertionError.class,
                                                         () -> finishScenarioRun(360));
            Assert.assertContains("360 TinkerPop Gherkin scenarios", failure.getMessage());
            Assert.assertContains("expected exactly 361", failure.getMessage());
            Assert.assertArrayEquals(new Throwable[]{cleanupFailure}, failure.getSuppressed());
            world.verify(HugeGraphWorld::clearProvider);
        }
    }

    @Test
    public void testFinishedScenarioRunPropagatesCleanupFailureAfterExpectedCount() {
        IllegalStateException cleanupFailure = new IllegalStateException("cleanup failed");
        try (MockedStatic<HugeGraphWorld> world = Mockito.mockStatic(HugeGraphWorld.class)) {
            world.when(HugeGraphWorld::clearProvider).thenThrow(cleanupFailure);

            IllegalStateException failure = Assert.assertThrows(IllegalStateException.class,
                                                                 () -> finishScenarioRun(361));
            Assert.assertSame(cleanupFailure, failure);
            world.verify(HugeGraphWorld::clearProvider);
        }
    }

    private static void finishScenarioRun(int count) {
        EventBus events = new TimeServiceEventBus(Clock.systemUTC(), UUID::randomUUID);
        new HugeGraphScenarioCountPlugin().setEventPublisher(events);
        TestCaseStarted scenario = new TestCaseStarted(events.getInstant(), Mockito.mock(TestCase.class));
        for (int i = 0; i < count; i++) {
            events.send(scenario);
        }
        events.send(new TestRunFinished(events.getInstant(), new Result(Status.PASSED, Duration.ZERO, null)));
    }

    @Test
    public void testScenarioNameFilterExcludesUnsupportedLimitMerge() {
        Assert.assertFalse("g_V_limitX1X_mergeEXnullvarX"
                           .matches(HugeGraphFeatureTest.NAMES));
        Assert.assertTrue("g_mergeEXnullvarX"
                          .matches(HugeGraphFeatureTest.NAMES));
    }

    @Test
    public void testHStoreCleanupTruncatesDataBeforeClearingSchema() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        SchemaManager schema = Mockito.mock(SchemaManager.class);
        PropertyKey propertyKey = Mockito.mock(PropertyKey.class);
        Mockito.when(graph.schema()).thenReturn(schema);
        Mockito.when(schema.getPropertyKeys())
               .thenReturn(Collections.singletonList(propertyKey));
        Mockito.when(graph.backend()).thenReturn("hstore");

        CleanupTestGraph testGraph = new CleanupTestGraph(graph);
        testGraph.clearAll("");

        Assert.assertTrue(testGraph.backendTruncated);
        Assert.assertTrue(testGraph.schemaCleared);
        Assert.assertEquals(Arrays.asList("truncate", "schema"),
                            testGraph.cleanupSteps);
    }

    @Test
    public void testHStoreLoadCleanupDoesNotTruncateBackend() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.backend()).thenReturn("hstore");

        CleanupTestGraph testGraph = new CleanupTestGraph(graph);
        testGraph.clearForLoad();

        Assert.assertFalse(testGraph.backendTruncated);
        Assert.assertTrue(testGraph.schemaCleared);
        Assert.assertEquals(Collections.singletonList("schema"),
                            testGraph.cleanupSteps);
    }

    @Test
    public void testHStoreCleanupDoesNotSkipSchemaWithoutPropertyKeys() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        SchemaManager schema = Mockito.mock(SchemaManager.class);
        VertexLabel vertexLabel = Mockito.mock(VertexLabel.class);
        Mockito.when(graph.schema()).thenReturn(schema);
        Mockito.when(schema.getPropertyKeys())
               .thenReturn(Collections.emptyList());
        Mockito.when(schema.getVertexLabels())
               .thenReturn(Collections.singletonList(vertexLabel));
        Mockito.when(graph.backend()).thenReturn("hstore");

        CleanupTestGraph testGraph = new CleanupTestGraph(graph);
        testGraph.clearAll("");

        Assert.assertTrue(testGraph.backendTruncated);
        Assert.assertTrue(testGraph.schemaCleared);
    }

    private static class CleanupTestGraph extends TestGraph {

        private boolean backendTruncated;
        private boolean schemaCleared;
        private final List<String> cleanupSteps;

        private CleanupTestGraph(HugeGraph graph) {
            super(graph);
            this.cleanupSteps = new ArrayList<>();
        }

        @Override
        protected void truncateBackend() {
            this.backendTruncated = true;
            this.cleanupSteps.add("truncate");
        }

        @Override
        protected void clearSchema() {
            this.schemaCleared = true;
            this.cleanupSteps.add("schema");
        }
    }
}
