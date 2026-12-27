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

package org.apache.hugegraph.core;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.iterator.MapperIterator;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.traversal.algorithm.SingleSourceShortestPathTraverser;
import org.apache.hugegraph.traversal.algorithm.SingleSourceShortestPathTraverser.NodeWithWeight;
import org.apache.hugegraph.traversal.algorithm.SingleSourceShortestPathTraverser.WeightedPaths;
import org.apache.hugegraph.type.define.Directions;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableSet;

public class SingleSourceShortestPathCoreTest extends BaseCoreTest {

    private static final String LABEL = "road";
    private static final String WEIGHT = "cost";
    private static final long DEGREE = 10000L;
    private static final long NO_SKIP = 0L;
    private static final long CAPACITY = 100000L;
    private static final long NO_LIMIT = -1L;

    @Before
    public void initSchema() {
        SchemaManager schema = graph().schema();
        schema.propertyKey("lane").asInt().create();
        schema.propertyKey(WEIGHT).asDouble().create();
        schema.vertexLabel("node").useCustomizeStringId().create();
        schema.edgeLabel(LABEL).sourceLabel("node").targetLabel("node")
              .properties("lane", WEIGHT).multiTimes().sortKeys("lane")
              .create();
    }

    @Test
    public void testZeroWeightEdge() {
        this.addEdge("A", "B", 0D);
        this.addEdge("A", "C", 5D);
        this.addEdge("B", "C", 1D);
        graph().tx().commit();

        this.assertPath("A", "B", 0D, "A", "B");
        this.assertPath("A", "C", 1D, "A", "B", "C");
    }

    @Test
    public void testZeroWeightEdgesInARow() {
        this.addEdge("A", "B", 0D);
        this.addEdge("B", "C", 0D);
        this.addEdge("C", "D", 2D);
        this.addEdge("D", "E", 0D);
        this.addEdge("A", "D", 3D);
        this.addEdge("A", "E", 4D);
        graph().tx().commit();

        this.assertPath("A", "C", 0D, "A", "B", "C");
        this.assertPath("A", "D", 2D, "A", "B", "C", "D");
        this.assertPath("A", "E", 2D, "A", "B", "C", "D", "E");
    }

    @Test
    public void testParallelEdges() {
        // The path must contain the edge that its weight was computed from
        this.addEdge("A", "B", 1, 3D);
        this.addEdge("A", "B", 2, 1D);
        this.addEdge("A", "B", 3, 2D);
        graph().tx().commit();

        NodeWithWeight path = this.shortestPath("A", "B", DEGREE, NO_SKIP);
        Assert.assertEquals(1D, path.weight(), 0D);
        Assert.assertEquals(ImmutableSet.of(2), lanes(path.getEdges()));

        WeightedPaths paths = this.shortestPaths("A", DEGREE, NO_SKIP);
        Assert.assertEquals(1D, paths.get(id("B")).weight(), 0D);
        Assert.assertEquals(ImmutableSet.of(2), lanes(paths.getEdges()));
    }

    @Test
    public void testOppositeEdges() {
        this.addEdge("A", "B", 1, 3D);
        this.addEdge("B", "A", 2, 1D);
        graph().tx().commit();

        NodeWithWeight path = this.traverser().weightedShortestPath(
                              id("A"), id("B"), Directions.BOTH, LABEL, WEIGHT,
                              DEGREE, NO_SKIP, CAPACITY);
        Assert.assertEquals(1D, path.weight(), 0D);
        Assert.assertEquals(ImmutableSet.of(2), lanes(path.getEdges()));

        path = this.traverser().weightedShortestPath(
                              id("B"), id("A"), Directions.BOTH, LABEL, WEIGHT,
                              DEGREE, NO_SKIP, CAPACITY);
        Assert.assertEquals(1D, path.weight(), 0D);
        Assert.assertEquals(ImmutableSet.of(2), lanes(path.getEdges()));
    }

    @Test
    public void testSkipDegree() {
        for (int i = 1; i <= 5; i++) {
            this.addEdge("A", "N" + i, 1D);
        }
        graph().tx().commit();

        // Not a super node: use max_degree edges, as if skip_degree isn't set
        Assert.assertEquals(2, this.shortestPaths("A", 2L, NO_SKIP).size());
        Assert.assertEquals(2, this.shortestPaths("A", 2L, 6L).size());
        Assert.assertEquals(5, this.shortestPaths("A", 6L, 6L).size());

        // Super node: use none of its edges
        Assert.assertEquals(0, this.shortestPaths("A", 2L, 5L).size());
        Assert.assertEquals(0, this.shortestPaths("A", 5L, 5L).size());
        Assert.assertEquals(0, this.shortestPaths("A", 3L, 3L).size());
        Assert.assertNull(this.shortestPath("A", "N1", 2L, 5L));
    }

    @Test
    public void testCloseEdgesOfSuperNode() {
        for (int i = 1; i <= 5; i++) {
            this.addEdge("A", "N" + i, 1D);
        }
        graph().tx().commit();

        // The edges of a super node aren't read to the end
        TrackingTraverser traverser = new TrackingTraverser(graph());
        WeightedPaths paths = traverser.singleSourceShortestPaths(
                              id("A"), Directions.OUT, LABEL, WEIGHT, 2L, 3L,
                              CAPACITY, NO_LIMIT);

        Assert.assertEquals(0, paths.size());
        Assert.assertEquals(1, traverser.opened);
        Assert.assertEquals(1, traverser.closed);
    }

    private void assertPath(String source, String target, double weight,
                            String... vertices) {
        List<Id> expected = new ArrayList<>();
        for (String vertex : vertices) {
            expected.add(id(vertex));
        }

        NodeWithWeight path = this.shortestPath(source, target, DEGREE,
                                                NO_SKIP);
        Assert.assertEquals(expected, path.node().path());
        Assert.assertEquals(weight, path.weight(), 0D);

        path = this.shortestPaths(source, DEGREE, NO_SKIP).get(id(target));
        Assert.assertEquals(expected, path.node().path());
        Assert.assertEquals(weight, path.weight(), 0D);
    }

    private NodeWithWeight shortestPath(String source, String target,
                                        long degree, long skipDegree) {
        return this.traverser()
                   .weightedShortestPath(id(source), id(target), Directions.OUT,
                                         LABEL, WEIGHT, degree, skipDegree,
                                         CAPACITY);
    }

    private WeightedPaths shortestPaths(String source, long degree,
                                        long skipDegree) {
        return this.traverser()
                   .singleSourceShortestPaths(id(source), Directions.OUT, LABEL,
                                              WEIGHT, degree, skipDegree,
                                              CAPACITY, NO_LIMIT);
    }

    private SingleSourceShortestPathTraverser traverser() {
        return new SingleSourceShortestPathTraverser(graph());
    }

    private void addEdge(String source, String target, double weight) {
        this.addEdge(source, target, 1, weight);
    }

    private void addEdge(String source, String target, int lane,
                         double weight) {
        Vertex sourceV = graph().addVertex(T.label, "node", T.id, source);
        Vertex targetV = graph().addVertex(T.label, "node", T.id, target);
        sourceV.addEdge(LABEL, targetV, "lane", lane, WEIGHT, weight);
    }

    private static Set<Integer> lanes(Set<Edge> edges) {
        Set<Integer> lanes = new HashSet<>();
        for (Edge edge : edges) {
            lanes.add(edge.<Integer>value("lane"));
        }
        return lanes;
    }

    private static Id id(String id) {
        return IdGenerator.of(id);
    }

    private static class TrackingTraverser
                   extends SingleSourceShortestPathTraverser {

        private int opened = 0;
        private int closed = 0;

        public TrackingTraverser(HugeGraph graph) {
            super(graph);
        }

        @Override
        protected Iterator<Edge> edgesOfVertex(Id source, Directions dir,
                                               Id label, long limit) {
            this.opened++;
            Iterator<Edge> edges = super.edgesOfVertex(source, dir, label,
                                                       limit);
            return new MapperIterator<>(edges, edge -> edge) {
                @Override
                public void close() throws Exception {
                    TrackingTraverser.this.closed++;
                    super.close();
                }
            };
        }
    }
}
