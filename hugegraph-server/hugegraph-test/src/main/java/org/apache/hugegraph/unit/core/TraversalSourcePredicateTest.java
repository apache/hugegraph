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

package org.apache.hugegraph.unit.core;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.traversers.Vertices;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.masterelection.GlobalMasterInfo;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.traversal.algorithm.CustomizePathsTraverser;
import org.apache.hugegraph.traversal.algorithm.steps.WeightedEdgeStep;
import org.apache.hugegraph.type.define.Directions;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.junit.Test;

public class TraversalSourcePredicateTest {

    @Test
    public void testOutsideSelectsEachSourceOnce() throws Exception {
        HugeConfig config = FakeObjects.newConfig();
        config.setProperty(CoreOptions.BACKEND.name(), "memory");
        config.setProperty(CoreOptions.SERIALIZER.name(), "text");
        config.setProperty(CoreOptions.STORE.name(), "outside_paths_test");
        try (HugeGraph graph = HugeFactory.open(config)) {
            graph.initBackend();
            graph.serverStarted(GlobalMasterInfo.master("outside-paths-test"));
            graph.schema().propertyKey("age").asLong().create();
            graph.schema().propertyKey("birthday").asDate().create();
            graph.schema().propertyKey("score").asDouble().create();
            graph.schema().propertyKey("score_float").asFloat().create();
            graph.schema().vertexLabel("person").useCustomizeNumberId()
                 .properties("age", "birthday", "score", "score_float")
                 .nullableKeys("age", "birthday", "score", "score_float").create();
            graph.schema().indexLabel("byAge").onV("person").range().by("age").create();
            graph.schema().indexLabel("byBirthday").onV("person").range().by("birthday").create();
            graph.schema().indexLabel("byScore").onV("person").range().by("score").create();
            graph.schema().indexLabel("byFloat").onV("person").range().by("score_float").create();
            graph.schema().edgeLabel("knows").sourceLabel("person").targetLabel("person").create();

            Vertex missing = graph.addVertex(T.label, "person", T.id, 6L);
            Vertex nan = graph.addVertex(T.label, "person", T.id, 7L,
                                         "score", Double.NaN, "score_float", Float.NaN);
            missing.addEdge("knows", nan);
            nan.addEdge("knows", missing);
            graph.addVertex(T.label, "person", T.id, 8L, "score", -0.0D, "score_float", -0.0F)
                 .addEdge("knows", missing);
            graph.addVertex(T.label, "person", T.id, 9L, "score", 0.0D, "score_float", 0.0F)
                 .addEdge("knows", missing);
            long[] ages = {17L, 18L, 19L, 21L, 22L};
            double[] scores = {Double.NEGATIVE_INFINITY, 1.25D, 1.5D, 1.75D,
                               Double.POSITIVE_INFINITY};
            for (int i = 0; i < ages.length; i++) {
                Vertex source = graph.addVertex(T.label, "person", T.id, (long) i + 1,
                                                "age", ages[i], "score", scores[i],
                                                "score_float", (float) scores[i],
                                                "birthday", "2024-01-0" + (i + 1));
                source.addEdge("knows", missing);
            }
            graph.tx().commit();

            Assert.assertEquals(List.of(1L, 5L),
                                pathSourceIds(graph, "age", "P.outside(18, 21)"));
            Assert.assertEquals(List.of(1L, 2L, 4L, 5L),
                                pathSourceIds(graph, "age", "P.outside(19, 19)"));
            List<Long> allSources = List.of(1L, 2L, 3L, 4L, 5L);
            Assert.assertEquals(allSources, pathSourceIds(graph, "age", "P.outside(21, 18)"));
            Assert.assertEquals(allSources, pathSourceIds(graph, "birthday",
                                "P.outside(\"2024-01-04\", \"2024-01-02\")"));
            List<Long> comparableSources = List.of(1L, 2L, 3L, 4L, 5L, 8L, 9L);
            for (String key : List.of("score", "score_float")) {
                Assert.assertEquals(comparableSources,
                                    pathSourceIds(graph, key, "P.outside(1.75, 1.25)"));
                Assert.assertEquals(comparableSources,
                                    pathSourceIds(graph, key, "P.outside(1e999, -1e999)"));
                Assert.assertEquals(List.of(4L, 5L),
                                    pathSourceIds(graph, key, "P.outside(-1e999, 1.5)"));
                Assert.assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 8L),
                                    pathSourceIds(graph, key, "P.outside(0.0, 0.0)"));
                Assert.assertThrows(IllegalArgumentException.class,
                                    () -> pathSourceIds(graph, key, "P.outside(-1e999, 1e999)"),
                                    error -> Assert.assertTrue(error.getMessage()
                                                                   .startsWith("Not exist source vertex")));
            }
        }
    }

    private static List<Long> pathSourceIds(HugeGraph graph, String key, String predicate)
            throws Exception {
        Vertices selector = new Vertices();
        selector.label = "person";
        selector.properties = Map.of(key, predicate);
        Iterator<Vertex> sources = selector.vertices(graph);
        try {
            WeightedEdgeStep step = new WeightedEdgeStep(graph, Directions.OUT, List.of("knows"));
            return new CustomizePathsTraverser(graph)
                   .customizedPaths(sources, List.of(step), false, 100L, 10L).stream()
                   .map(path -> path.vertices().get(0).asLong()).sorted().toList();
        } finally {
            CloseableIterator.closeIterator(sources);
        }
    }
}
