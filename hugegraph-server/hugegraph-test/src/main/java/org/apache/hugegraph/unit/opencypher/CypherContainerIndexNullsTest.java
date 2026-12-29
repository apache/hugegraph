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

package org.apache.hugegraph.unit.opencypher;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherContainerIndexNulls;
import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.groovy.GroovyPredicate;
import org.opencypher.gremlin.translation.ir.TranslationWriter;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinBindings;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherContainerIndexNullsTest extends BaseUnitTest {

    private static final String TRANSLATOR_DEFINITION =
            "gremlin+cfog_server_extensions+inline_parameters";

    @Test
    public void testWhereFiltersMissingPropertiesAfterCollectUnwind() {
        TinkerGraph graph = buildFixtureGraph();
        List<Map<String, Object>> expectedOnlyP1P2 =
                Collections.singletonList(pair("p1", "p2"));

        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE a.f = b.f " +
                          "RETURN a.uid AS a, b.uid AS b",
                          expectedOnlyP1P2);
        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE b.s <= 'abc' " +
                          "RETURN a.uid AS a, b.uid AS b",
                          expectedOnlyP1P2);
        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE NOT (b.li = []) " +
                          "RETURN a.uid AS a, b.uid AS b",
                          expectedOnlyP1P2);
    }

    @Test
    public void testWhereOneSideMissingAndInequality() {
        TinkerGraph graph = buildFixtureGraph();
        Vertex p1 = graph.traversal().V().has("uid", "p1").next();
        Vertex p3 = graph.traversal().V().has("uid", "p3").next();
        p1.addEdge("R", p3);

        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE a.f = b.f " +
                          "RETURN a.uid AS a, b.uid AS b",
                          Collections.singletonList(pair("p1", "p2")));
        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE a.f <> b.f " +
                          "RETURN a.uid AS a, b.uid AS b",
                          Collections.emptyList());
    }

    @Test
    public void testIsNullAndProjectionUnchangedAfterCollectUnwind() {
        TinkerGraph graph = buildFixtureGraph();

        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE a.f IS NULL " +
                          "RETURN a.uid AS a, b.uid AS b",
                          Collections.singletonList(pair("p3", "p4")));
        assertQueryResult(graph,
                          "MATCH (a:T)-[:R]->(b:T) " +
                          "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                          "WITH r.a AS a, r.b AS b WHERE a.f IS NOT NULL " +
                          "RETURN a.uid AS a, b.uid AS b",
                          Collections.singletonList(pair("p1", "p2")));

        List<Object> rows = runCypher(graph,
                                      "MATCH (a:T)-[:R]->(b:T) " +
                                      "WITH collect({a:a, b:b}) AS rs UNWIND rs AS r " +
                                      "WITH r.a AS a, r.b AS b " +
                                      "RETURN a.uid AS a, a.f AS f ORDER BY a.uid");
        Map<String, Object> rowP1 = new HashMap<>();
        rowP1.put("a", "p1");
        rowP1.put("f", 1.5d);
        Map<String, Object> rowP3 = new HashMap<>();
        rowP3.put("a", "p3");
        rowP3.put("f", null);
        Assert.assertEquals(Arrays.asList(rowP1, rowP3), rows);
    }

    private static TinkerGraph buildFixtureGraph() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex p1 = graph.addVertex("T");
        p1.property("uid", "p1");
        p1.property("f", 1.5d);
        p1.property("s", "b");
        p1.property("li", Arrays.asList(1, 2));

        Vertex p2 = graph.addVertex("T");
        p2.property("uid", "p2");
        p2.property("f", 1.5d);
        p2.property("s", "a");
        p2.property("li", Collections.singletonList(3));

        Vertex p3 = graph.addVertex("T");
        p3.property("uid", "p3");
        p3.property("k", 1.0d);

        Vertex p4 = graph.addVertex("T");
        p4.property("uid", "p4");
        p4.property("k", 2.0d);

        p1.addEdge("R", p2);
        p3.addEdge("R", p4);
        return graph;
    }

    private static Map<String, Object> pair(String a, String b) {
        Map<String, Object> map = new HashMap<>();
        map.put("a", a);
        map.put("b", b);
        return map;
    }

    private static void assertQueryResult(TinkerGraph graph, String cypher,
                                          List<Map<String, Object>> expected) {
        Assert.assertEquals(expected, runCypher(graph, cypher));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static List<Object> runCypher(TinkerGraph graph, String cypher) {
        GraphTraversalSource gts = graph.traversal();
        DefaultGraphTraversal g = new DefaultGraphTraversal(gts.clone());
        CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(TRANSLATOR_DEFINITION);
        Translator<GraphTraversal, P> traversalTranslator =
                Translator.builder()
                          .custom(new TraversalGremlinSteps(g),
                                  new CypherGremlinPredicates(),
                                  new TraversalGremlinBindings())
                          .build(TRANSLATOR_DEFINITION);

        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            ProcedureContext.empty());
        ir = CypherContainerIndexNulls.guardComparisons(ir);

        GraphTraversal<?, ?> traversal = TranslationWriter.write(ir, traversalTranslator,
                                                                 Collections.emptyMap());
        ReturnNormalizer normalizer = ReturnNormalizer.create(ast.getReturnTypes());
        List<Object> results = new java.util.ArrayList<>();
        normalizer.normalize(traversal).forEachRemaining(results::add);
        return results;
    }
}
