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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.traversal.algorithm.HugeTraverser;
import org.apache.hugegraph.traversal.algorithm.SubGraphTraverser;
import org.apache.hugegraph.type.define.Directions;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableSet;

public class SubGraphTraverserCoreTest extends BaseCoreTest {

    private static final String LABEL = "link";
    private static final int DEPTH = 5;
    private static final long DEGREE = 10000L;
    private static final long CAPACITY = 100000L;
    private static final long LIMIT = 100L;

    private static final Set<String> NONE = ImmutableSet.of();

    @Before
    public void initSchema() {
        SchemaManager schema = graph().schema();
        schema.vertexLabel("node").useCustomizeStringId().create();
        schema.edgeLabel(LABEL).sourceLabel("node").targetLabel("node").create();
    }

    @Test
    public void testSourceWithSelfLoopAndNeighbors() {
        // B->B, B->A, C->B, queried from B: the graph of issue #1863
        this.addEdges("B>B", "B>A", "C>B");

        Assert.assertEquals(ImmutableSet.of("B>A"),
                            this.rays("B", Directions.OUT));
        Assert.assertEquals(ImmutableSet.of("B>C"),
                            this.rays("B", Directions.IN));
        Assert.assertEquals(ImmutableSet.of("B>A", "B>C"),
                            this.rays("B", Directions.BOTH));

        for (Directions dir : Directions.values()) {
            Set<String> rings = ImmutableSet.of("B>B");
            Assert.assertEquals(rings, this.rings("B", dir, false));
            Assert.assertEquals(rings, this.rings("B", dir, true));
        }
    }

    @Test
    public void testSourceWithSelfLoopAndCycle() {
        // A->A, A->B, B->A
        this.addEdges("A>A", "A>B", "B>A");

        for (Directions dir : Directions.values()) {
            // Every path from A loops back to a visited vertex, no ray ends
            Assert.assertEquals(NONE, this.rays("A", dir));

            Set<String> rings = ImmutableSet.of("A>A", "A>B>A");
            Assert.assertEquals(rings, this.rings("A", dir, false));
            // Both rings start and end at the source
            Assert.assertEquals(rings, this.rings("A", dir, true));
        }
    }

    @Test
    public void testSourceWithSelfLoopAndBranches() {
        // A->A, A->B, B->C, D->A
        this.addEdges("A>A", "A>B", "B>C", "D>A");

        // The self-loop never extends a path, so the rays are the same as
        // without it
        Assert.assertEquals(ImmutableSet.of("A>B>C"),
                            this.rays("A", Directions.OUT));
        Assert.assertEquals(ImmutableSet.of("A>D"),
                            this.rays("A", Directions.IN));
        Assert.assertEquals(ImmutableSet.of("A>B>C", "A>D"),
                            this.rays("A", Directions.BOTH));

        for (Directions dir : Directions.values()) {
            Set<String> rings = ImmutableSet.of("A>A");
            Assert.assertEquals(rings, this.rings("A", dir, false));
            Assert.assertEquals(rings, this.rings("A", dir, true));
        }
    }

    @Test
    public void testSourceWithOnlySelfLoop() {
        this.addEdges("A>A");

        for (Directions dir : Directions.values()) {
            // Same as a self-loop on the last vertex of a path, see
            // testSelfLoopOnLeafVertex()
            Assert.assertEquals(NONE, this.rays("A", dir));

            Set<String> rings = ImmutableSet.of("A>A");
            Assert.assertEquals(rings, this.rings("A", dir, false));
            Assert.assertEquals(rings, this.rings("A", dir, true));
        }
    }

    @Test
    public void testSelfLoopOnNonSourceVertex() {
        // A->B, B->B, B->C
        this.addEdges("A>B", "B>B", "B>C");

        Assert.assertEquals(ImmutableSet.of("A>B>C"),
                            this.rays("A", Directions.OUT));
        Assert.assertEquals(ImmutableSet.of("A"),
                            this.rays("A", Directions.IN));
        Assert.assertEquals(ImmutableSet.of("A>B>C"),
                            this.rays("A", Directions.BOTH));

        Assert.assertEquals(ImmutableSet.of("A>B>B"),
                            this.rings("A", Directions.OUT, false));
        Assert.assertEquals(NONE, this.rings("A", Directions.IN, false));
        Assert.assertEquals(ImmutableSet.of("A>B>B"),
                            this.rings("A", Directions.BOTH, false));

        // The ring A->B->B does not end at the source
        for (Directions dir : Directions.values()) {
            Assert.assertEquals(NONE, this.rings("A", dir, true));
        }
    }

    @Test
    public void testSelfLoopOnLeafVertex() {
        // A->B, B->B
        this.addEdges("A>B", "B>B");

        Assert.assertEquals(NONE, this.rays("A", Directions.OUT));
        Assert.assertEquals(ImmutableSet.of("A>B>B"),
                            this.rings("A", Directions.OUT, false));
        Assert.assertEquals(NONE, this.rings("A", Directions.OUT, true));
    }

    @Test
    public void testWithoutSelfLoop() {
        // A->B, B->C, C->A, B->D
        this.addEdges("A>B", "B>C", "C>A", "B>D");

        Assert.assertEquals(ImmutableSet.of("A>B>D"),
                            this.rays("A", Directions.OUT));
        Assert.assertEquals(NONE, this.rays("A", Directions.IN));
        Assert.assertEquals(ImmutableSet.of("A>B>D", "A>C>B>D"),
                            this.rays("A", Directions.BOTH));

        for (Directions dir : Directions.values()) {
            Set<String> rings = ImmutableSet.of("A>B>C>A");
            Assert.assertEquals(rings, this.rings("A", dir, false));
            Assert.assertEquals(rings, this.rings("A", dir, true));
        }
    }

    private void addEdges(String... edges) {
        HugeGraph graph = graph();
        Map<String, Vertex> vertices = new HashMap<>();
        for (String edge : edges) {
            String[] ends = edge.split(">");
            Vertex source = vertices.computeIfAbsent(ends[0], this::addVertex);
            Vertex target = vertices.computeIfAbsent(ends[1], this::addVertex);
            source.addEdge(LABEL, target);
        }
        graph.tx().commit();
    }

    private Vertex addVertex(String id) {
        return graph().addVertex(T.label, "node", T.id, id);
    }

    private Set<String> rays(String source, Directions dir) {
        SubGraphTraverser traverser = new SubGraphTraverser(graph());
        HugeTraverser.PathSet paths = traverser.rays(IdGenerator.of(source),
                                                     dir, LABEL, DEPTH, DEGREE,
                                                     CAPACITY, LIMIT);
        Set<String> results = new HashSet<>();
        for (HugeTraverser.Path path : paths) {
            results.add(join(path.vertices()));
        }
        return results;
    }

    private Set<String> rings(String source, Directions dir,
                              boolean sourceInRing) {
        SubGraphTraverser traverser = new SubGraphTraverser(graph());
        HugeTraverser.PathSet paths = traverser.rings(IdGenerator.of(source),
                                                      dir, LABEL, DEPTH,
                                                      sourceInRing, DEGREE,
                                                      CAPACITY, LIMIT);
        Set<String> results = new HashSet<>();
        for (HugeTraverser.Path path : paths) {
            // A ring may be found in either direction, use the smaller one
            String forward = join(path.vertices());
            List<Id> reversed = new ArrayList<>(path.vertices());
            Collections.reverse(reversed);
            String backward = join(reversed);
            results.add(forward.compareTo(backward) <= 0 ? forward : backward);
        }
        return results;
    }

    private static String join(List<Id> ids) {
        List<String> names = new ArrayList<>(ids.size());
        for (Id id : ids) {
            names.add(id.asString());
        }
        return String.join(">", names);
    }
}
