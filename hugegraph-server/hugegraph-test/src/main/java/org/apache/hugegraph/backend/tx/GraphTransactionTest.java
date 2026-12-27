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
import java.util.Queue;
import java.util.function.Function;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CachedGraphTransaction;
import org.apache.hugegraph.backend.query.QueryResultContext;
import org.apache.hugegraph.backend.tx.GraphIndexTransaction.RemoveLeftIndexJob;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.job.EphemeralJob;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery.OptimizedType;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.IdQuery;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.BaseEdge;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeElement;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.task.EphemeralJobQueue;
import org.apache.hugegraph.task.EphemeralJobQueue.BatchEphemeralJob;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Test;
import org.mockito.Mockito;

public class GraphTransactionTest {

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
    public void testRangeIndexCleanupKeepsValueOfNextBatch() throws Exception {
        try (RangeFixture fixture = new RangeFixture(true)) {
            fixture.write(1);
            fixture.write(5);
            RemoveLeftIndexJob job = fixture.jobForLeftValue(1);
            // The same query reads the correct entry in its next batch
            fixture.query.recordIndexValue(fixture.key, fixture.id, 5);
            fixture.run(job);
            fixture.assertIndexed(5);
        }
    }

    @Test
    public void testRangeIndexCleanupKeepsValueStoredAgain() throws Exception {
        try (RangeFixture fixture = new RangeFixture(true)) {
            fixture.write(1);
            fixture.write(5);
            RemoveLeftIndexJob job = fixture.jobForLeftValue(1);
            fixture.write(1);
            fixture.run(job);
            fixture.assertIndexed(1);
        }
    }

    @Test
    public void testRangeIndexCleanupRestoresValueStoredDuringBatch() throws Exception {
        for (boolean queryLabel : new boolean[]{true, false}) {
            try (RangeFixture fixture = new RangeFixture(queryLabel)) {
                fixture.write(1);
                fixture.write(5);
                RemoveLeftIndexJob job = fixture.jobForLeftValue(1);
                fixture.run(new EphemeralJob<Void>() {
                    @Override
                    public String type() {
                        return "failing";
                    }

                    @Override
                    public Void execute() {
                        return null;
                    }

                    @Override
                    public void committed() {
                        throw new IllegalStateException("Must not stop the next job");
                    }
                }, job, fixture.writerJob(1));
                fixture.assertIndexed(1);
            }
        }
    }

    @Test
    public void testRangeIndexCleanupRestoresBoundStoredDuringBatch() throws Exception {
        // The clean-up also removes the entry of the value in the condition
        try (RangeFixture fixture = new RangeFixture(true, key -> Condition.gt(key, 3))) {
            fixture.write(6);
            fixture.write(5);
            RemoveLeftIndexJob job = fixture.jobForLeftValue(6);
            fixture.run(job, fixture.writerJob(3));
            fixture.assertIndexed(3);
        }
    }

    @Test
    public void testNestedConditionWithOldVertexInCache() throws Exception {
        try (RangeFixture fixture = new RangeFixture(true)) {
            fixture.write(1);
            HugeVertex old = fixture.vertex();
            fixture.write(5);
            fixture.run(fixture.jobForLeftValue(1));
            fixture.cache().update(fixture.id, old);
            // Both the old and the new value match
            Assert.assertEquals(1, fixture.graph.traversal().V().hasLabel("row")
                                                .has("num", P.between(0, 10)).toList().size());
            fixture.cache().clear();
            fixture.assertIndexed(5);
        }
    }

    @Test
    public void testRangeIndexCleanupWithOldVertexInCache() throws Exception {
        try (RangeFixture fixture = new RangeFixture(true)) {
            fixture.write(1);
            HugeVertex old = fixture.vertex();
            fixture.write(5);
            fixture.cache().update(fixture.id, old);
            fixture.run(fixture.jobForLeftValue(5));
            fixture.cache().clear();
            fixture.assertIndexed(5);
        }
    }

    @Test
    public void testResolvedEdgeLabelsInBatchResultFilter() throws Exception {
        try (FilterFixture fixture = new FilterFixture()) {
            Method filter = GraphTransaction.class.getDeclaredMethod(
                    "rightResultFromIndexQuery", QueryResultContext.class, HugeElement.class);
            filter.setAccessible(true);
            HugeEdge edge = Mockito.mock(HugeEdge.class);
            BaseEdge baseEdge = Mockito.mock(BaseEdge.class);
            Mockito.when(edge.element()).thenReturn(baseEdge);
            Mockito.when(edge.type()).thenReturn(HugeType.EDGE);
            Id first = IdGenerator.of(1L);
            Id second = IdGenerator.of(2L);
            ConditionQuery query = Mockito.spy(new ConditionQuery(HugeType.EDGE));
            query.optimized(OptimizedType.INDEX);
            query.query(Condition.in(HugeKeys.LABEL, Arrays.asList(first, second)));
            Mockito.doReturn(false).when(query).test(Mockito.eq(baseEdge), Mockito.isNull());

            // Multi-label batches must not take the single-label fast path.
            Assert.assertEquals(false, filter.invoke(fixture.transaction,
                                new QueryResultContext(query), edge));
            Mockito.verify(query).test(baseEdge, null);

            // An intersection that resolves to one label can use the fast path.
            query.query(Condition.eq(HugeKeys.LABEL, first));
            Assert.assertEquals(true, filter.invoke(fixture.transaction,
                               new QueryResultContext(query), edge));
            Mockito.verify(query).test(baseEdge, null);

            // An empty intersection must be filtered, not accepted as one label.
            query.query(Condition.eq(HugeKeys.LABEL, second));
            Assert.assertEquals(false, filter.invoke(fixture.transaction,
                                new QueryResultContext(query), edge));
            Mockito.verify(query, Mockito.times(2)).test(baseEdge, null);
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

    private static final class RangeFixture implements AutoCloseable {

        private final HugeGraph graph;
        private final HugeGraphParams params;
        private final Id id;
        private final Id key;
        private final ConditionQuery query;

        private RangeFixture(boolean queryLabel) {
            this(queryLabel, key -> Condition.gte(key, 0));
        }

        private RangeFixture(boolean queryLabel, Function<Id, Condition> condition) {
            this.graph = HugeFactory.open(FakeObjects.newConfig());
            this.params = Whitebox.getInternalState(this.graph, "params");
            this.graph.schema().propertyKey("num").asInt().create();
            // A query without label takes the index of "other", it's the first
            for (String label : new String[]{"other", "row"}) {
                this.graph.schema().vertexLabel(label).useCustomizeNumberId()
                          .properties("num").create();
                // No rebuild, its task needs a schema that clearBackend() removed
                this.graph.schema().indexLabel(label + "ByNum").onV(label).range()
                          .by("num").rebuild(false).create();
            }
            this.id = IdGenerator.of(1L);
            this.key = this.graph.propertyKey("num").id();
            this.query = new ConditionQuery(HugeType.VERTEX);
            if (queryLabel) {
                this.query.eq(HugeKeys.LABEL, this.graph.vertexLabel("row").id());
            }
            this.query.query(condition.apply(this.key));
            this.query.optimized(OptimizedType.INDEX);
        }

        private void write(int num) {
            this.graph.addVertex(T.label, "row", T.id, 1L, "num", num);
            this.graph.tx().commit();
        }

        private HugeVertex vertex() {
            return (HugeVertex) this.graph.vertex(1L);
        }

        private Cache<Id, Object> cache() {
            return Whitebox.getInternalState(this.params.graphTransaction(),
                                             "verticesCache");
        }

        private RemoveLeftIndexJob jobForLeftValue(int num) throws Exception {
            HugeVertex vertex = this.vertex();
            this.query.recordIndexValue(this.key, this.id, num);
            Assert.assertFalse(this.query.test(vertex.element()));
            Constructor<RemoveLeftIndexJob> constructor =
                    RemoveLeftIndexJob.class.getDeclaredConstructor(
                            ConditionQuery.class, HugeElement.class);
            constructor.setAccessible(true);
            return constructor.newInstance(this.query, vertex);
        }

        private EphemeralJob<?> writerJob(int num) {
            return new EphemeralJob<Void>() {
                @Override
                public String type() {
                    return "writer";
                }

                @Override
                public Void execute() throws Exception {
                    // Another thread, the batch isn't committed yet
                    Thread thread = new Thread(() -> RangeFixture.this.write(num));
                    thread.start();
                    thread.join();
                    return null;
                }
            };
        }

        private void run(EphemeralJob<?>... jobs) throws Exception {
            EphemeralJobQueue queue = new EphemeralJobQueue(this.params);
            Queue<EphemeralJob<?>> pending = Whitebox.getInternalState(queue, "pendingQueue");
            pending.addAll(Arrays.asList(jobs));
            // Run the batch in this thread
            BatchEphemeralJob batch = new BatchEphemeralJob(queue);
            Whitebox.setInternalState(batch, "graph", this.graph);
            Whitebox.setInternalState(batch, "params", this.params);
            batch.execute();
        }

        private void assertIndexed(int num) {
            Assert.assertEquals(num, this.vertex().value("num"));
            Assert.assertEquals(1L, this.graph.traversal().V().hasLabel("row")
                                              .has("num", num).count().next());
            Assert.assertEquals(1, this.graph.traversal().V()
                                             .has("num", num).toList().size());
        }

        @Override
        public void close() throws Exception {
            this.graph.clearBackend();
            this.graph.close();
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
