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

package org.apache.hugegraph.backend.tx;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CachedGraphTransaction;
import org.apache.hugegraph.backend.query.QueryResultContext;
import org.apache.hugegraph.backend.tx.GraphIndexTransaction.RemoveLeftIndexJob;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.job.EphemeralJob;
import org.apache.hugegraph.masterelection.GlobalMasterInfo;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery.OptimizedType;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.IdQuery;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.BaseEdge;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeElement;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.structure.Index;
import org.apache.hugegraph.task.EphemeralJobQueue;
import org.apache.hugegraph.task.EphemeralJobQueue.BatchEphemeralJob;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Test;
import org.mockito.Mockito;

public class GraphTransactionTest {

    @Test
    public void testBatchCleanupContinuesAfterDroppedVertexAndEdgeLabels() throws Exception {
        HugeGraph graph = openMemoryGraph("dropped_label_batch_cleanup_test");
        try {
            graph.schema().propertyKey("num").asInt().create();
            graph.schema().propertyKey("retiredEdgeNum").asInt().create();
            VertexLabel retired = graph.schema().vertexLabel("retired").useCustomizeNumberId()
                                       .properties("num").create();
            VertexLabel active = graph.schema().vertexLabel("active").useCustomizeNumberId()
                                      .properties("num").create();
            EdgeLabel retiredEdge = graph.schema().edgeLabel("retiredEdge")
                                         .sourceLabel("active").targetLabel("active")
                                         .properties("retiredEdgeNum").create();
            IndexLabel retiredByNum = graph.schema().indexLabel("retiredByNum")
                                           .onV("retired").by("num").range().create();
            IndexLabel activeByNum = graph.schema().indexLabel("activeByNum")
                                          .onV("active").by("num").range().create();
            graph.schema().indexLabel("retiredEdgeByNum").onE("retiredEdge")
                 .by("retiredEdgeNum").range().create();

            HugeVertex retiredVertex = (HugeVertex) graph.addVertex(T.label, "retired",
                                                                    T.id, 1L, "num", 5);
            HugeVertex activeVertex = (HugeVertex) graph.addVertex(T.label, "active",
                                                                   T.id, 2L, "num", 5);
            HugeEdge edge = (HugeEdge) activeVertex.addEdge("retiredEdge", activeVertex,
                                                            "retiredEdgeNum", 5);
            graph.tx().commit();

            Id numId = graph.propertyKey("num").id();
            Id retiredEdgeNumId = graph.propertyKey("retiredEdgeNum").id();
            HugeGraphParams params = Whitebox.getInternalState(graph, "params");

            // Snapshot the pre-drop label so indexLabels() remains populated after removal.
            HugeVertex staleRetiredVertex = snapshotVertexWithIndex(graph, retiredVertex, retired,
                                                                    numId, retiredByNum.id(), 5);

            // Persist a stale range index entry for the live label so commit verification is real.
            Index staleIndex = new Index(graph, activeByNum);
            staleIndex.elementIds(activeVertex.id());
            staleIndex.fieldValues(999);
            params.graphTransaction().indexTransaction()
                  .doAppend(params.serializer().writeIndex(staleIndex));
            graph.tx().commit();

            ConditionQuery retiredQuery = new ConditionQuery(HugeType.VERTEX);
            retiredQuery.eq(HugeKeys.LABEL, retired.id());
            retiredQuery.query(Condition.gte(numId, 0));
            retiredQuery.recordIndexValue(numId, staleRetiredVertex.id(), 999);
            retiredQuery.selectedIndexField(numId);
            retiredQuery.test(staleRetiredVertex.element());
            Assert.assertTrue(retiredQuery.existLeftIndex(staleRetiredVertex.id()));

            ConditionQuery retiredEdgeQuery = new ConditionQuery(HugeType.EDGE);
            retiredEdgeQuery.eq(HugeKeys.LABEL, retiredEdge.id());
            retiredEdgeQuery.query(Condition.gte(retiredEdgeNumId, 0));
            retiredEdgeQuery.recordIndexValue(retiredEdgeNumId, edge.id(), 999);
            retiredEdgeQuery.selectedIndexField(retiredEdgeNumId);
            retiredEdgeQuery.test(edge.element());
            Assert.assertTrue(retiredEdgeQuery.existLeftIndex(edge.id()));

            ConditionQuery activeQuery = new ConditionQuery(HugeType.VERTEX);
            activeQuery.eq(HugeKeys.LABEL, active.id());
            activeQuery.query(Condition.gte(numId, 0));
            activeQuery.recordIndexValue(numId, activeVertex.id(), 999);
            activeQuery.selectedIndexField(numId);
            activeQuery.test(activeVertex.element());
            Assert.assertTrue(activeQuery.existLeftIndex(activeVertex.id()));

            RemoveLeftIndexJob retiredJob = newRemoveLeftIndexJob(retiredQuery, staleRetiredVertex);
            RemoveLeftIndexJob retiredEdgeJob = newRemoveLeftIndexJob(retiredEdgeQuery, edge);
            RemoveLeftIndexJob activeJob = newRemoveLeftIndexJob(activeQuery, activeVertex);

            graph.taskScheduler().waitUntilTaskCompleted(graph.removeEdgeLabel(retiredEdge.id()), 30L);
            graph.removePropertyKey(retiredEdgeNumId);
            graph.taskScheduler().waitUntilTaskCompleted(graph.removeVertexLabel(retired.id()), 30L);

            EphemeralJobQueue queue = Mockito.spy(new EphemeralJobQueue(params));
            Mockito.doNothing().when(queue).reScheduleIfNeeded();
            queue.add(retiredJob);
            queue.add(retiredEdgeJob);
            queue.add(activeJob);

            BatchEphemeralJob batch = new BatchEphemeralJob(queue);
            Whitebox.setInternalState(batch, "graph", graph);
            Whitebox.setInternalState(batch, "params", params);
            Object removed = batch.call();

            Assert.assertEquals(2L, removed);
            Assert.assertFalse(retiredQuery.existLeftIndex(staleRetiredVertex.id()));
            Assert.assertFalse(retiredEdgeQuery.existLeftIndex(edge.id()));
            Assert.assertFalse(activeQuery.existLeftIndex(activeVertex.id()));
            Assert.assertFalse(graph.traversal().V().hasLabel("active").has("num", 999).hasNext());
            Assert.assertEquals(activeVertex.id(),
                                graph.traversal().V().hasLabel("active").has("num", 5).next().id());
        } finally {
            graph.clearBackend();
            graph.close();
        }
    }

    @Test
    public void testProcessSecondaryIndexLeftSkipsDroppedIndexLabel() throws Exception {
        HugeGraph graph = openMemoryGraph("dropped_index_label_cleanup_test");
        try {
            graph.schema().propertyKey("num").asInt().create();
            VertexLabel retired = graph.schema().vertexLabel("retired").useCustomizeNumberId()
                                       .properties("num").create();
            IndexLabel retiredByNum = graph.schema().indexLabel("retiredByNum")
                                           .onV("retired").by("num").range().create();
            HugeVertex retiredVertex = (HugeVertex) graph.addVertex(T.label, "retired",
                                                                    T.id, 1L, "num", 5);
            graph.tx().commit();

            Id numId = graph.propertyKey("num").id();
            HugeVertex staleRetiredVertex = snapshotVertexWithIndex(graph, retiredVertex, retired,
                                                                    numId, retiredByNum.id(), 5);
            ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
            query.eq(HugeKeys.LABEL, retired.id());
            query.query(Condition.gte(numId, 0));

            RemoveLeftIndexJob job = newRemoveLeftIndexJob(query, staleRetiredVertex);
            graph.taskScheduler().waitUntilTaskCompleted(graph.removeVertexLabel(retired.id()), 30L);

            HugeGraphParams params = Whitebox.getInternalState(graph, "params");
            Whitebox.setInternalState(job, "graph", graph);
            Whitebox.setInternalState(job, "params", params);
            Whitebox.setInternalState(job, "tx", params.graphTransaction().indexTransaction());

            Method process = RemoveLeftIndexJob.class.getDeclaredMethod(
                    "processSecondaryOrSearchIndexLeft", ConditionQuery.class, HugeElement.class);
            process.setAccessible(true);
            Assert.assertEquals(0L, process.invoke(job, query, staleRetiredVertex));
        } finally {
            graph.clearBackend();
            graph.close();
        }
    }

    private static HugeGraph openMemoryGraph(String store) {
        HugeConfig config = FakeObjects.newConfig();
        config.setProperty(CoreOptions.BACKEND.name(), "memory");
        config.setProperty(CoreOptions.SERIALIZER.name(), "text");
        config.setProperty(CoreOptions.STORE.name(), store);
        HugeGraph graph = HugeFactory.open(config);
        graph.initBackend();
        graph.serverStarted(GlobalMasterInfo.master(store));
        return graph;
    }

    private static HugeVertex snapshotVertexWithIndex(HugeGraph graph, HugeVertex source,
                                                      VertexLabel label, Id propId,
                                                      Id indexLabelId, Object propValue) {
        VertexLabel snapshot = new VertexLabel(graph, label.id(), label.name());
        snapshot.idStrategy(label.idStrategy());
        snapshot.properties(propId);
        snapshot.indexLabels(indexLabelId);
        HugeVertex vertex = new HugeVertex(graph, source.id(), snapshot);
        vertex.addProperty(graph.propertyKey(propId), propValue);
        return vertex;
    }

    private static RemoveLeftIndexJob newRemoveLeftIndexJob(ConditionQuery query,
                                                            HugeElement element) throws Exception {
        Constructor<RemoveLeftIndexJob> constructor =
                RemoveLeftIndexJob.class.getDeclaredConstructor(
                        ConditionQuery.class, HugeElement.class);
        constructor.setAccessible(true);
        return constructor.newInstance(query, element);
    }

    @Test
    public void testRangeIndexCleanupWithoutMatchingLabel() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            ConditionQuery query = Mockito.spy(new ConditionQuery(HugeType.VERTEX));
            query.eq(HugeKeys.LABEL, fixture.vertex.schemaLabel().id());
            query.eq(HugeKeys.LABEL, IdGenerator.of(Long.MAX_VALUE));
            Id field = fixture.graph.propertyKey("name").id();
            ConditionQuery.LeftIndex left = new ConditionQuery.LeftIndex(
                    Collections.singleton("stale"), field);
            Mockito.doReturn(Collections.singleton(left)).when(query)
                   .getLeftIndexOfElement(fixture.vertex.id());
            Constructor<RemoveLeftIndexJob> constructor =
                    RemoveLeftIndexJob.class.getDeclaredConstructor(
                            ConditionQuery.class, HugeElement.class);
            constructor.setAccessible(true);
            RemoveLeftIndexJob job = constructor.newInstance(query, fixture.vertex);
            Whitebox.setInternalState(job, "tx", fixture.transaction.indexTransaction());
            Method process = RemoveLeftIndexJob.class.getDeclaredMethod(
                    "processRangeIndexLeft", ConditionQuery.class, HugeElement.class);
            process.setAccessible(true);
            Assert.assertEquals(0L, process.invoke(job, query, fixture.vertex));
            Mockito.verify(query).removeElementLeftIndex(fixture.vertex.id());
        }
    }

    @Test
    public void testResolvedEdgeLabelsInBatchResultFilter() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            Method filter = GraphTransaction.class.getDeclaredMethod(
                    "rightResultFromIndexQuery", QueryResultContext.class, HugeElement.class);
            filter.setAccessible(true);
            HugeEdge edge = new FakeObjects().newEdge(123L, 456L);
            BaseEdge baseEdge = edge.element();
            Id first = edge.schemaLabel().id();
            Id second = IdGenerator.of(2L);
            ConditionQuery query = Mockito.spy(new ConditionQuery(HugeType.EDGE));
            query.optimized(OptimizedType.INDEX);
            Mockito.doReturn(false).when(query).test(Mockito.eq(baseEdge), Mockito.isNull());

            // A single label condition bypasses the predicate.
            query.eq(HugeKeys.LABEL, first);
            Assert.assertEquals(true, filter.invoke(fixture.transaction,
                               new QueryResultContext(query), edge));
            Mockito.verify(query, Mockito.never()).test(baseEdge, null);

            // Multi-label batches must not take the single-label fast path.
            query.unsetCondition(HugeKeys.LABEL);
            query.query(Condition.in(HugeKeys.LABEL, Arrays.asList(first, second)));
            Assert.assertEquals(false, filter.invoke(fixture.transaction,
                                new QueryResultContext(query), edge));
            Mockito.verify(query).test(baseEdge, null);

            // Resolving one label does not skip the other conditions.
            query.query(Condition.eq(HugeKeys.LABEL, first));
            Assert.assertEquals(false, filter.invoke(fixture.transaction,
                                new QueryResultContext(query), edge));
            Mockito.verify(query, Mockito.times(2)).test(baseEdge, null);

            // An empty intersection must be filtered, not accepted as one label.
            query.query(Condition.eq(HugeKeys.LABEL, second));
            Assert.assertEquals(false, filter.invoke(fixture.transaction,
                                new QueryResultContext(query), edge));
            Mockito.verify(query, Mockito.times(3)).test(baseEdge, null);
        }
    }

    @Test
    public void testOlapDeletionDoesNotScanBaseVertexEdges() {
        GraphTransaction transaction = Mockito.mock(GraphTransaction.class, Mockito.CALLS_REAL_METHODS);
        HugeVertex vertex = Mockito.mock(HugeVertex.class);
        Mockito.when(vertex.schemaLabel()).thenReturn(VertexLabel.OLAP_VL);
        Id id = IdGenerator.of(1L);
        Mockito.when(vertex.id()).thenReturn(id);

        // Preserve OLAP's original rejection before any ordinary edge scan.
        IllegalStateException error = Assert.assertThrows(IllegalStateException.class, () -> {
            transaction.prepareDeletions(Collections.singletonMap(id, vertex), Collections.emptyMap());
        });
        Assert.assertTrue(error.getMessage().startsWith("Graph is null of schema"));
        Mockito.verify(transaction, Mockito.never()).queryEdgesFromBackend(Mockito.any());
        Mockito.verify(transaction, Mockito.never()).doRemove(Mockito.any());
    }

    @Test
    public void testBatchDecisionsRemainFixedAfterOriginChanges() {
        ConditionQuery root = new ConditionQuery(HugeType.VERTEX);
        root.optimized(OptimizedType.PRIMARY_KEY);
        root.showHidden(true);
        root.showDeleting(true);
        root.showExpired(true);
        IdQuery query = new IdQuery(root, IdGenerator.of(1L));
        QueryResultContext context = new QueryResultContext(query);
        root.optimized(OptimizedType.INDEX_FILTER);
        root.showHidden(false);
        root.showDeleting(false);
        root.showExpired(false);
        query.resetIds();
        query.mustSortByInput(false);
        Assert.assertEquals(OptimizedType.PRIMARY_KEY, context.optimizedType());
        Assert.assertTrue(context.conditionFilterRequired());
        Assert.assertTrue(context.showHidden());
        Assert.assertTrue(context.showDeleting());
        Assert.assertTrue(context.showExpired());
        Assert.assertTrue(context.mustSortByInputIds());
        Assert.assertEquals(IdGenerator.of(1L), context.inputIds().get(0));
        Assert.assertEquals(1, context.inputIds().size());
        Assert.assertSame(root, context.matchQuery());
    }

    @Test
    public void testSiblingOptimizationDoesNotReplaceBatchDecision() {
        ConditionQuery root = new ConditionQuery(HugeType.EDGE);
        ConditionQuery first = root.copy();
        first.optimized(OptimizedType.INDEX_FILTER);
        ConditionQuery second = root.copy();
        second.optimized(OptimizedType.INDEX);
        Assert.assertEquals(OptimizedType.INDEX_FILTER, root.optimized());
        QueryResultContext context = new QueryResultContext(
                new IdQuery(second, IdGenerator.of(1L)));
        Assert.assertEquals(OptimizedType.INDEX, context.optimizedType());
        Assert.assertSame(root, context.matchQuery());
    }

    @Test
    public void testDirectIdsHaveNoConditionFilter() {
        IdQuery query = new IdQuery(HugeType.EDGE, IdGenerator.of(1L));
        QueryResultContext context = new QueryResultContext(query);
        Assert.assertNull(context.matchQuery());
        Assert.assertFalse(context.conditionFilterRequired());
        Assert.assertNull(context.resultsFilter());
        Assert.assertFalse(new QueryResultContext(query, true).mustSortByInputIds());
    }
    @Test
    public void testInvisibleCandidatesDoNotScheduleIndexCleanup() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            for (boolean hidden : new boolean[]{true, false}) {
                VertexLabel label = new VertexLabel(fixture.graph, fixture.vertex.schemaLabel().id(),
                                                    hidden ? "~hidden" : "person");
                if (!hidden) {
                    label.status(SchemaStatus.DELETING);
                }
                HugeVertex candidate = new HugeVertex(fixture.graph, fixture.vertex.id(), label);
                candidate.addProperty(fixture.graph.propertyKey("name"), "actual");
                fixture.vertices.update(candidate.id(), candidate);
                ConditionQuery query = fixture.query("absent", OptimizedType.INDEX);
                Assert.assertTrue(fixture.fetch(query).isEmpty());
                Assert.assertTrue(fixture.jobs.isEmpty());

                // Making the same candidate visible must reach residual filtering and cleanup.
                query.showHidden(hidden);
                query.showDeleting(!hidden);
                Assert.assertTrue(fixture.fetch(query).isEmpty());
                fixture.assertCleanup(query);
                fixture.jobs.clear();
            }
        }
    }

    @Test
    public void testResidualMismatchCleansOnlyIndexOptimizedQueries() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            for (OptimizedType type : Arrays.asList(OptimizedType.PRIMARY_KEY,
                                                    OptimizedType.INDEX_FILTER,
                                                    OptimizedType.INDEX)) {
                ConditionQuery query = fixture.query("absent", type);
                Assert.assertTrue(fixture.fetch(query).isEmpty());
                if (type == OptimizedType.INDEX) {
                    fixture.assertCleanup(query);
                } else {
                    Assert.assertTrue(fixture.jobs.isEmpty());
                }
                fixture.jobs.clear();
            }
        }
    }

    @Test
    public void testMatchingCandidateStillSchedulesItsStaleIndexCleanup() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            ConditionQuery query = fixture.query("actual", OptimizedType.INDEX);
            Id name = fixture.graph.propertyKey("name").id();
            query.recordIndexValue(name, fixture.vertex.id(), "actual");
            query.recordIndexValue(name, fixture.vertex.id(), "stale");
            query.selectedIndexField(name);
            List<Vertex> found = fixture.fetch(query);
            Assert.assertEquals(1, found.size());
            Assert.assertEquals(fixture.vertex.id(), found.get(0).id());
            Assert.assertTrue(query.existLeftIndex(fixture.vertex.id()));
            fixture.assertCleanup(query);
        }
    }

    private static final class FilterFixture implements AutoCloseable {

        private final HugeGraph graph;
        private final CachedGraphTransaction transaction;
        private final HugeVertex vertex;
        private final Cache<Id, Object> vertices;
        private final List<EphemeralJob<?>> jobs;

        private FilterFixture() {
            this.graph = HugeFactory.open(FakeObjects.newConfig());
            this.graph.schema().propertyKey("name").asText().create();
            this.graph.schema().vertexLabel("person").useCustomizeNumberId()
                      .properties("name").create();
            this.vertex = (HugeVertex) this.graph.addVertex(T.label, "person", T.id, 1L,
                                                           "name", "actual");
            this.graph.tx().commit();
            HugeGraphParams params = Whitebox.getInternalState(this.graph, "params");
            HugeGraphParams observed = Mockito.spy(params);
            this.jobs = new ArrayList<>();
            Mockito.doAnswer(invocation -> {
                this.jobs.add(invocation.getArgument(0));
                return null;
            }).when(observed).submitEphemeralJob(Mockito.any());
            this.transaction = new CachedGraphTransaction(observed, params.loadGraphStore());
            this.transaction.clearCache(null, false);
            this.vertices = Whitebox.getInternalState(this.transaction, "verticesCache");
        }

        private ConditionQuery query(String value, OptimizedType type) {
            ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
            query.query(Condition.eq(this.graph.propertyKey("name").id(), value));
            query.optimized(type);
            return query;
        }

        private List<Vertex> fetch(ConditionQuery query) {
            List<Vertex> found = new ArrayList<>();
            this.transaction.queryVertices(new IdQuery(query, this.vertex.id()))
                            .forEachRemaining(found::add);
            return found;
        }

        private void assertCleanup(ConditionQuery query) {
            Assert.assertEquals(1, this.jobs.size());
            Assert.assertTrue(this.jobs.get(0) instanceof RemoveLeftIndexJob);
            Assert.assertSame(query, Whitebox.getInternalState(this.jobs.get(0), "query"));
            HugeVertex cleaned = Whitebox.getInternalState(this.jobs.get(0), "element");
            Assert.assertEquals(this.vertex.id(), cleaned.id());
        }

        @Override
        public void close() throws Exception {
            try {
                this.transaction.close();
            } finally {
                this.graph.clearBackend();
                this.graph.close();
            }
        }
    }

}
